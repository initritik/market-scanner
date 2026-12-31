"""Complete pre-market ingestion pipeline (expected runtime: 08:45 IST)."""

from __future__ import annotations

import json
import logging
import re
import time as time_mod
from collections.abc import Awaitable, Callable
from datetime import date, datetime, time, timedelta
from html import unescape
from pathlib import Path
from typing import Any
from urllib.parse import urljoin

import httpx

from common.clock import IST, current_trading_date, is_weekday, to_ist
from common.errors import DataValidationError, UpstoxAPIError
from common.models import Candle, Instrument
from config import PROJECT_ROOT, Settings
from data.universe import (
    build_target_universe,
    load_json_settings,
    persist_universe_instruments,
    refresh_nifty50_constituents,
    refresh_nifty500_constituents,
)
from indicators.technicals import (
    DEFAULT_DAILY_HISTORY_SESSIONS,
    calculate_tod_cumulative_rvol_baseline,
    compute_daily_baseline,
)
from storage.repositories import ScannerRepository
from upstox.candles import get_daily_candles, get_intraday_candles
from upstox.instruments import download_nse_bod_file, parse_nse_bod_file
from upstox.options import get_option_contracts
from upstox.rest_client import UpstoxRestClient

logger = logging.getLogger(__name__)

_TOKEN_EXPIRY_WARNING_DAYS = 7
_DAILY_CALENDAR_LOOKBACK_DAYS = int(DEFAULT_DAILY_HISTORY_SESSIONS * 1.55)  # ~387 calendar days
_MAX_1M_HISTORY_RANGE_DAYS = 27  # 28 inclusive days stays within Upstox V3 1-month limit even in February
_FUTURES_OI_LOOKBACK_DAYS = 15
DEFAULT_FNO_BAN_CSV_URL = "https://nsearchives.nseindia.com/content/fo/fo_secban.csv"
_SYMBOL_RE = re.compile(r"^[A-Z0-9&-]{1,20}$")
_BAN_DATE_RE = re.compile(r"(\d{1,2}-[A-Z]{3}-\d{4})", re.IGNORECASE)


def _looks_like_html(text: str, content_type: str = "") -> bool:
    if "text/html" in content_type.lower():
        return True
    prefix = text.lstrip()[:64].lower()
    return prefix.startswith(("<html", "<!doctype html", "<!doctype", "<head", "<body"))


def _write_json_atomic(path: Path, payload: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(f"{path.suffix}.tmp")
    tmp.write_text(json.dumps(payload, indent=2), encoding="utf-8")
    tmp.replace(path)


def _check_token_status(settings: Settings, trading_day: date) -> tuple[bool, bool, int]:
    """Return ``(is_expired, is_warning, calendar_days_left)`` without exposing token."""
    expires_at = settings.upstox_token_expires_at
    check_at = datetime.combine(trading_day, time(8, 45), tzinfo=IST)
    days_left = (expires_at.date() - trading_day).days
    is_expired = expires_at <= check_at or days_left < 0
    is_warning = is_expired or days_left <= _TOKEN_EXPIRY_WARNING_DAYS
    return is_expired, is_warning, days_left


async def _fetch_nse_holidays(
    rest_client: UpstoxRestClient,
    year: int,
    cache_path: Path,
) -> dict[str, str]:
    """Fetch current-year NSE trading holidays from Upstox and cache locally."""
    try:
        payload = await rest_client.get_json("/v2/market/holidays")
        data = payload.get("data")
        if not isinstance(data, list):
            raise UpstoxAPIError("Upstox holidays response is missing 'data' list.")

        holidays: dict[str, str] = {}
        for item in data:
            if not isinstance(item, dict):
                continue
            raw_date = item.get("date")
            if not isinstance(raw_date, str) or not raw_date.strip():
                continue
            day_iso = date.fromisoformat(raw_date.strip()).isoformat()
            if not day_iso.startswith(f"{year}-"):
                continue

            closed_exchanges = item.get("closed_exchanges")
            holiday_type = str(item.get("holiday_type") or "").upper()
            is_nse_closed = False
            if isinstance(closed_exchanges, list):
                is_nse_closed = any(str(ex).upper() == "NSE" for ex in closed_exchanges)
            elif holiday_type == "TRADING_HOLIDAY":
                is_nse_closed = True

            if is_nse_closed:
                holidays[day_iso] = str(item.get("description") or "NSE Holiday")

        _write_json_atomic(cache_path, {"year": year, "holidays": holidays})
        return holidays
    except (UpstoxAPIError, DataValidationError, ValueError) as exc:
        if cache_path.is_file():
            try:
                cached = json.loads(cache_path.read_text(encoding="utf-8"))
                if isinstance(cached, dict) and cached.get("year") == year and isinstance(cached.get("holidays"), dict):
                    logger.warning("Using cached holiday calendar for %d after fetch failure: %s", year, exc)
                    return {str(k): str(v) for k, v in cached["holidays"].items()}
            except (json.JSONDecodeError, OSError):
                pass
        raise


def _parse_ban_csv(csv_text: str, trading_day: date) -> list[str]:
    """Parse NSE 'F&O - Security in ban period' CSV, separating empty-valid from malformed."""
    if _looks_like_html(csv_text):
        raise DataValidationError("NSE ban list endpoint returned HTML instead of CSV.")

    lines = [line.strip() for line in csv_text.lstrip("\ufeff").splitlines() if line.strip()]
    if not lines:
        raise DataValidationError("NSE ban list CSV is empty (missing required header).")

    header = lines[0]
    if "ban" not in header.lower():
        raise DataValidationError("NSE ban list CSV is missing expected ban-period header.")

    # Never accept a ban list without a verified trade date matching today.
    date_match = _BAN_DATE_RE.search(header)
    if not date_match:
        raise DataValidationError("NSE ban list CSV header is missing trade date.")
    try:
        header_date = datetime.strptime(date_match.group(1).upper(), "%d-%b-%Y").date()
    except ValueError as exc:
        raise DataValidationError("NSE ban list CSV header date could not be parsed.") from exc
    if header_date != trading_day:
        raise DataValidationError(
            f"NSE ban list CSV date {header_date.isoformat()} does not match trading day {trading_day.isoformat()}."
        )

    if len(lines) == 1:
        # Valid empty ban list (header only).
        return []

    banned: set[str] = set()
    for line in lines[1:]:
        parts = [p.strip() for p in line.split(",") if p.strip()]
        if not parts:
            continue
        if len(parts) == 1 and parts[0].upper() in {"NIL", "NONE"}:
            return []
        candidate = parts[-1].upper()
        if candidate in {"NIL", "NONE"} and len(lines) == 2:
            return []
        if len(parts) > 2:
            raise DataValidationError(f"Malformed row in NSE ban list CSV: {line!r}")
        if len(parts) == 2 and not parts[0].isdigit():
            raise DataValidationError(f"Malformed row in NSE ban list CSV: {line!r}")
        if not _SYMBOL_RE.match(candidate):
            raise DataValidationError(f"Invalid symbol token in NSE ban list CSV: {candidate!r}")
        banned.add(candidate)

    return sorted(banned)


async def fetch_nse_fno_ban_list(
    ban_csv_url: str,
    *,
    trading_day: date,
    cache_path: Path | None = None,
    transport: httpx.AsyncBaseTransport | None = None,
    timeout_seconds: float = 20.0,
) -> list[str]:
    """Download, verify, and cache today's NSE F&O ban list CSV directly from nsearchives."""
    headers = {
        "User-Agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
            "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
        ),
        "Accept": "text/csv,text/plain;q=0.9,*/*;q=0.8",
        "Accept-Language": "en-US,en;q=0.9",
        "Referer": "https://www.nseindia.com/",
    }
    try:
        async with httpx.AsyncClient(
            timeout=httpx.Timeout(timeout_seconds),
            follow_redirects=True,
            headers=headers,
            transport=transport,
        ) as client:
            csv_resp = await client.get(ban_csv_url)
            if not (200 <= csv_resp.status_code < 300):
                raise UpstoxAPIError(
                    f"NSE ban list CSV download failed with HTTP {csv_resp.status_code}."
                )
            if _looks_like_html(csv_resp.text, csv_resp.headers.get("Content-Type", "")):
                raise DataValidationError("NSE ban list CSV endpoint returned HTML.")
            banned = _parse_ban_csv(csv_resp.text, trading_day)
    except (httpx.TimeoutException, httpx.TransportError) as exc:
        raise UpstoxAPIError(f"Network error fetching NSE ban list: {type(exc).__name__}.") from exc

    if cache_path is not None:
        _write_json_atomic(
            cache_path,
            {
                "trading_day": trading_day.isoformat(),
                "symbols": banned,
            },
        )
    return banned


async def retry_fno_ban_list(
    repository: ScannerRepository,
    notify: Callable[[str], Awaitable[None]],
    *,
    trading_date: date | None = None,
    cache_dir: Path | None = None,
    universe_config_path: Path | None = None,
    transport: httpx.AsyncBaseTransport | None = None,
    ban_list_fetcher: Callable[..., Awaitable[list[str]]] | None = None,
) -> dict[str, Any]:
    """Retry only today's NSE F&O ban list when previously unverified; sends one recovery notice."""
    effective_date = trading_date or current_trading_date()
    existing = await repository.get_fno_ban_status(effective_date)
    if existing["fetched_ok"]:
        return {
            "trading_date": effective_date.isoformat(),
            "retried": False,
            "fetched_ok": True,
            "banned_symbols": sorted(existing["banned_symbols"]),
        }

    effective_cache = cache_dir or (PROJECT_ROOT / "storage" / "cache")
    uni_path = universe_config_path or (PROJECT_ROOT / "settings" / "universe.json")
    universe_config = load_json_settings(uni_path)
    ban_csv_url = str(
        universe_config.get("derivatives", {}).get("nse_fno_ban_csv_url") or DEFAULT_FNO_BAN_CSV_URL
    )
    fetch_ban = ban_list_fetcher or fetch_nse_fno_ban_list
    try:
        banned_symbols = await fetch_ban(
            ban_csv_url,
            trading_day=effective_date,
            cache_path=effective_cache / f"fno_ban_{effective_date.isoformat()}.json",
            transport=transport,
        )
    except (UpstoxAPIError, DataValidationError) as exc:
        logger.warning("F&O ban list retry failed (%s): %s", effective_date.isoformat(), exc)
        await repository.save_fno_ban_status(
            effective_date,
            fetched_ok=False,
            banned_symbols=(),
            error_message=str(exc),
        )
        return {
            "trading_date": effective_date.isoformat(),
            "retried": True,
            "fetched_ok": False,
            "banned_symbols": [],
            "error": str(exc),
        }

    await repository.save_fno_ban_status(
        effective_date,
        fetched_ok=True,
        banned_symbols=banned_symbols,
    )
    msg = (
        f"F&O ban list recovered ({effective_date.isoformat()}): "
        f"{len(banned_symbols)} banned symbol(s). Stock F&O signals enabled."
    )
    logger.info(msg)
    await notify(msg)
    return {
        "trading_date": effective_date.isoformat(),
        "retried": True,
        "fetched_ok": True,
        "banned_symbols": banned_symbols,
    }


def _baseline_row_from_computed(
    computed: dict[str, Any],
    trade_date: date,
    *,
    instrument_key: str | None = None,
    rvol_baseline_volume: float | None = None,
) -> dict[str, Any]:
    return {
        "instrument_key": instrument_key or computed["instrument_key"],
        "trade_date": trade_date,
        "pdh": computed["pdh"],
        "pdl": computed["pdl"],
        "pdc": computed["pdc"],
        "sma20_volume": computed["sma20_volume"],
        "ema20": computed["ema20"],
        "ema50": computed["ema50"],
        "sma200": computed["sma200"],
        "atr14": computed["atr14"],
        "return20_pct": computed["return20_pct"],
        "rs_vs_nifty20_pct": computed["rs_vs_nifty20_pct"],
        "rs_vs_sector20_pct": computed["rs_vs_sector20_pct"],
        "previous_futures_oi": computed["previous_futures_oi"],
        "rvol_baseline_volume": rvol_baseline_volume,
        "is_complete": computed["is_complete"],
    }


async def run_premarket(
    settings: Settings,
    rest_client: UpstoxRestClient,
    repository: ScannerRepository,
    notify: Callable[[str], Awaitable[None]],
    *,
    trading_date: date | None = None,
    cache_dir: Path | None = None,
    universe_config_path: Path | None = None,
    sector_map_path: Path | None = None,
    transport: httpx.AsyncBaseTransport | None = None,
    bod_downloader: Callable[..., Awaitable[Path]] | None = None,
    nifty_fetcher: Callable[..., Awaitable[list[dict[str, str]]]] | None = None,
    nifty500_fetcher: Callable[..., Awaitable[list[dict[str, str]]]] | None = None,
    ban_list_fetcher: Callable[..., Awaitable[list[str]]] | None = None,
    daily_candles_fetcher: Callable[..., Awaitable[list[Candle]]] | None = None,
    intraday_candles_fetcher: Callable[..., Awaitable[list[Candle]]] | None = None,
    option_contracts_fetcher: Callable[..., Awaitable[list[dict[str, Any]]]] | None = None,
    extra_protected_keys: set[str] | frozenset[str] | None = None,
    force: bool = False,
) -> dict[str, Any]:
    """Execute the full pre-market ingestion pipeline for ``trading_date`` (IST)."""
    started_mono = time_mod.monotonic()
    effective_date = trading_date or current_trading_date()
    effective_cache = cache_dir or (PROJECT_ROOT / "storage" / "cache")
    effective_cache.mkdir(parents=True, exist_ok=True)
    uni_path = universe_config_path or (PROJECT_ROOT / "settings" / "universe.json")
    sec_path = sector_map_path or (PROJECT_ROOT / "settings" / "sector_map.json")

    fetch_bod = bod_downloader or download_nse_bod_file
    fetch_nifty = nifty_fetcher or refresh_nifty50_constituents
    fetch_nifty500 = nifty500_fetcher or refresh_nifty500_constituents
    fetch_ban = ban_list_fetcher or fetch_nse_fno_ban_list
    fetch_daily = daily_candles_fetcher or get_daily_candles
    fetch_intraday = intraday_candles_fetcher or get_intraday_candles
    fetch_contracts = option_contracts_fetcher or get_option_contracts

    result: dict[str, Any] = {
        "trading_date": effective_date.isoformat(),
        "market_open": False,
        "instrument_count": 0,
        "deactivated_count": 0,
        "baseline_count": 0,
        "tod_rvol_complete_count": 0,
        "mapped_sector_count": 0,
        "fallback_sector_count": 0,
        "unmapped_sector_count": 0,
        "banned_symbols": [],
        "token_expired": False,
        "token_expiry_warning": False,
        "fno_enabled": False,
        "elapsed_seconds": 0.0,
    }

    if not settings.needs_premarket:
        result["skipped_reason"] = "all_sections_disabled"
        logger.info("Pre-market (%s): skipped — all sections disabled.", effective_date.isoformat())
        return result

    retry_statuses = ("FAILED", "TOKEN_EXPIRED", "COMPLETED") if force else ("FAILED", "TOKEN_EXPIRED")
    job_id = await repository.start_job(
        "premarket",
        f"premarket:{effective_date.isoformat()}",
        retry_statuses=retry_statuses,
    )

    try:
        # 1. Validate authentication (never expose token, never refresh token).
        token_expired, token_warning, days_left = _check_token_status(settings, effective_date)
        result["token_expired"] = token_expired
        result["token_expiry_warning"] = token_warning
        if token_expired:
            await notify(
                f"Pre-market ({effective_date.isoformat()}): Upstox Analytics Token has expired. "
                "Market-data scanners are disabled. Renew token manually and restart."
            )
            if job_id is not None:
                await repository.finish_job(job_id, "TOKEN_EXPIRED", result)
            return result

        if token_warning:
            await notify(
                f"Warning ({effective_date.isoformat()}): Upstox Analytics Token expires in {days_left} day(s)."
            )

        # 2. Market calendar: skip weekends and NSE trading holidays.
        if not is_weekday(effective_date):
            await notify(f"Pre-market ({effective_date.isoformat()}): Weekend — skipping market ingestion.")
            if job_id is not None:
                await repository.finish_job(job_id, "SKIPPED_WEEKEND", result)
            return result

        holidays = await _fetch_nse_holidays(
            rest_client,
            effective_date.year,
            effective_cache / f"holidays_{effective_date.year}.json",
        )
        holiday_name = holidays.get(effective_date.isoformat())
        if holiday_name is not None:
            await notify(
                f"Pre-market ({effective_date.isoformat()}): NSE holiday ({holiday_name}) — skipping ingestion."
            )
            if job_id is not None:
                await repository.finish_job(job_id, "SKIPPED_HOLIDAY", {**result, "holiday": holiday_name})
            return result

        result["market_open"] = True

        # 3. BOD ingestion (never continue with a corrupted instrument file).
        bod_dest = effective_cache / "NSE.json.gz"
        bod_path = await fetch_bod(bod_dest, transport=transport)
        bod_instruments = parse_nse_bod_file(bod_path, as_of=effective_date)
        if not bod_instruments:
            raise DataValidationError("Parsed NSE BOD file contained zero valid instruments.")

        # 4. Universe ingestion.
        universe_config = load_json_settings(uni_path)
        sector_map = load_json_settings(sec_path)
        nifty_csv_url = universe_config["equities"]["nifty50"]["csv_url"]
        ban_csv_url = str(
            universe_config.get("derivatives", {}).get("nse_fno_ban_csv_url") or DEFAULT_FNO_BAN_CSV_URL
        )

        nifty_constituents = await fetch_nifty(
            nifty_csv_url,
            cache_path=effective_cache / "ind_nifty50list.csv",
            transport=transport,
        )
        industry_constituents: list[dict[str, str]] | None = None
        sector_cfg = universe_config.get("equities", {}).get("sector_classification")
        if isinstance(sector_cfg, dict) and sector_cfg.get("enabled") and sector_cfg.get("csv_url"):
            cache_name = str(sector_cfg.get("cache_filename") or "ind_nifty500list.csv")
            try:
                industry_constituents = await fetch_nifty500(
                    str(sector_cfg["csv_url"]),
                    cache_path=effective_cache / cache_name,
                    transport=transport,
                )
            except (UpstoxAPIError, DataValidationError) as exc:
                logger.warning(
                    "Nifty 500 industry CSV unavailable (%s); falling back to Nifty 50 industries and symbol overrides.",
                    exc,
                )
        universe = build_target_universe(
            bod_instruments,
            nifty_constituents,
            sector_map,
            industry_constituents=industry_constituents,
            universe_config=universe_config,
            as_of=effective_date,
            sector_fallback_to_benchmark=settings.sector_fallback_to_benchmark,
        )
        instrument_count = await persist_universe_instruments(repository, universe)
        sector_counts = universe.get("sector_counts") or {"mapped": 0, "fallback": 0, "unmapped": len(universe.get("unmapped_sectors", ()))}
        mapped_sector_count = int(sector_counts["mapped"])
        fallback_sector_count = int(sector_counts["fallback"])
        unmapped_sector_count = int(sector_counts["unmapped"])

        # 5. Historical daily candles & 1m time-of-day cumulative RVOL baselines.
        history_end = effective_date - timedelta(days=1)
        daily_start = history_end - timedelta(days=_DAILY_CALENDAR_LOOKBACK_DAYS)
        rvol_start = history_end - timedelta(days=_MAX_1M_HISTORY_RANGE_DAYS)
        rvol_lookback_sessions = settings.intraday_rvol_lookback_sessions
        tod_rvol_complete_count = 0
        baselines_by_eq_key: dict[str, dict[str, Any]] = {}
        baseline_count = 0

        if settings.needs_daily_baselines:
            benchmark_name = str(universe_config.get("indices", {}).get("benchmark", "Nifty 50")).casefold()
            nifty_inst = next(
                (i for i in universe["index_instruments"] if i.name.casefold() == benchmark_name),
                None,
            )
            nifty_candles: list[Candle] = []
            if nifty_inst is not None:
                nifty_candles = await fetch_daily(rest_client, nifty_inst.instrument_key, daily_start, history_end)

            sector_candles_cache: dict[str, list[Candle]] = {}
            index_keys_present = {i.instrument_key for i in universe["index_instruments"]}
            for idx_inst in universe["index_instruments"]:
                if nifty_inst is not None and idx_inst.instrument_key == nifty_inst.instrument_key:
                    sector_candles_cache[idx_inst.instrument_key] = nifty_candles
                else:
                    try:
                        sector_candles_cache[idx_inst.instrument_key] = await fetch_daily(
                            rest_client, idx_inst.instrument_key, daily_start, history_end
                        )
                    except (UpstoxAPIError, DataValidationError) as exc:
                        logger.warning("Sector daily candle fetch failed for %s: %s", idx_inst.instrument_key, exc)
                        sector_candles_cache[idx_inst.instrument_key] = []

            # Persist index baselines (previous-session close for live intraday index/sector state).
            for idx_inst in universe["index_instruments"]:
                idx_candles = sector_candles_cache.get(idx_inst.instrument_key) or []
                if not idx_candles:
                    continue
                idx_computed = compute_daily_baseline(idx_candles, nifty_candles, None)
                await repository.upsert_daily_baseline(
                    _baseline_row_from_computed(
                        idx_computed,
                        effective_date,
                        instrument_key=idx_inst.instrument_key,
                    )
                )

            for eq in universe["equity_instruments"]:
                try:
                    stock_daily = await fetch_daily(rest_client, eq.instrument_key, daily_start, history_end)
                except (UpstoxAPIError, DataValidationError) as exc:
                    logger.warning("Daily candle fetch failed for %s: %s", eq.trading_symbol, exc)
                    continue

                if settings.needs_tod_rvol_baselines:
                    try:
                        bars_1m = await fetch_intraday(
                            rest_client, eq.instrument_key, "minutes", 1, rvol_start, history_end
                        )
                        rvol_info = calculate_tod_cumulative_rvol_baseline(
                            bars_1m,
                            sessions=rvol_lookback_sessions,
                            market_open=settings.market_open,
                            market_close=settings.market_close,
                        )
                        await repository.upsert_intraday_volume_baseline(
                            eq.instrument_key,
                            effective_date,
                            rvol_info["baseline_by_minute"],
                            sessions_used=rvol_info["sessions_used"],
                            is_complete=rvol_info["is_complete"],
                        )
                        if rvol_info["is_complete"]:
                            tod_rvol_complete_count += 1
                        else:
                            logger.info(
                                "Insufficient 1m time-of-day RVOL history for %s (%d/%d sessions).",
                                eq.trading_symbol,
                                rvol_info["sessions_used"],
                                rvol_lookback_sessions,
                            )
                    except (UpstoxAPIError, DataValidationError) as exc:
                        logger.warning("1m RVOL candle fetch failed for %s: %s", eq.trading_symbol, exc)

                sector_candles = (
                    sector_candles_cache.get(eq.sector_index_key)
                    if eq.sector_index_key and eq.sector_index_key in index_keys_present
                    else None
                )
                computed = compute_daily_baseline(stock_daily, nifty_candles, sector_candles)
                baseline_row = _baseline_row_from_computed(
                    computed,
                    effective_date,
                    instrument_key=eq.instrument_key,
                    rvol_baseline_volume=None,
                )
                baselines_by_eq_key[eq.instrument_key] = baseline_row
                await repository.upsert_daily_baseline(baseline_row)
                baseline_count += 1
        else:
            logger.info("Skipping premarket step 5 (daily baselines & 1m RVOL): not required by active sections.")

        # 6. Historical futures OI (near + next month for combined expiry-roll continuity).
        if settings.needs_futures_oi:
            oi_start = history_end - timedelta(days=_FUTURES_OI_LOOKBACK_DAYS)
            near_fut_keys = {fut.instrument_key for fut in universe["nearest_futures"]}
            for fut in [*universe["nearest_futures"], *universe.get("next_futures", ())]:
                try:
                    fut_candles = await fetch_daily(rest_client, fut.instrument_key, oi_start, history_end)
                except (UpstoxAPIError, DataValidationError) as exc:
                    logger.warning("Futures daily candle fetch failed for %s: %s", fut.trading_symbol, exc)
                    continue

                last_oi: int | None = None
                for bar in fut_candles:
                    if bar.oi_close is None or fut.expiry_date is None:
                        continue
                    await repository.save_futures_oi(
                        instrument_key=fut.instrument_key,
                        symbol=fut.underlying_symbol or fut.trading_symbol,
                        expiry_date=fut.expiry_date,
                        trading_day=to_ist(bar.timestamp).date(),
                        closing_price=bar.close,
                        open_interest=bar.oi_close,
                    )
                    last_oi = bar.oi_close

                if fut.instrument_key in near_fut_keys and last_oi is not None and fut.underlying_key in baselines_by_eq_key:
                    baseline_row = baselines_by_eq_key[fut.underlying_key]
                    baseline_row["previous_futures_oi"] = last_oi
                    await repository.upsert_daily_baseline(baseline_row)
        else:
            logger.info("Skipping premarket step 6 (historical futures OI): not required by active sections.")

        # 7. F&O contract discovery (actual keys & lot sizes, no assumed expiry weekdays).
        all_option_underlyings = list(universe["option_chain_underlying_keys"])
        if settings.needs_all_option_contracts:
            target_option_underlyings = all_option_underlyings
        elif settings.expiry_active:
            index_key_set = {i.instrument_key for i in universe["index_instruments"]}
            target_option_underlyings = [k for k in all_option_underlyings if k in index_key_set]
        else:
            target_option_underlyings = []

        skip_option_deactivation_underlyings: set[str] = set(all_option_underlyings) - set(target_option_underlyings)
        discovered_options: dict[str, Instrument] = {}
        for underlying_key in target_option_underlyings:
            try:
                contracts = await fetch_contracts(rest_client, underlying_key)
            except (UpstoxAPIError, DataValidationError) as exc:
                logger.warning("Option contract discovery failed for %s: %s", underlying_key, exc)
                skip_option_deactivation_underlyings.add(underlying_key)
                continue

            for contract in contracts:
                expiry_dt = date.fromisoformat(contract["expiry"])
                if expiry_dt < effective_date:
                    continue
                discovered_options[contract["instrument_key"]] = Instrument(
                    instrument_key=contract["instrument_key"],
                    segment="NSE_FO",
                    instrument_type=contract["instrument_type"],
                    exchange="NSE",
                    trading_symbol=contract["trading_symbol"],
                    name=contract["trading_symbol"],
                    underlying_key=underlying_key,
                    expiry_date=expiry_dt,
                    lot_size=int(contract["lot_size"]),
                    active=True,
                )

        if not target_option_underlyings:
            logger.info("Skipping premarket step 7 (option contract discovery): not required by active sections.")
        elif discovered_options:
            instrument_count += await repository.upsert_instruments(list(discovered_options.values()))

        # Optional BSE SENSEX-only BOD ingestion for the isolated expiry-day module.
        from upstox.instruments import SENSEX_INDEX_KEY, download_bse_bod_file, parse_bse_sensex_bod_file

        bse_sensex_keys: set[str] = set()
        if settings.needs_bse_sensex:
            try:
                bse_dest = effective_cache / "BSE.json.gz"
                bse_path = await download_bse_bod_file(bse_dest, transport=transport)
                bse_sensex = parse_bse_sensex_bod_file(bse_path, as_of=effective_date)
                if bse_sensex:
                    await repository.upsert_instruments(bse_sensex)
                    bse_sensex_keys = {inst.instrument_key for inst in bse_sensex}
                    logger.info("Ingested %d BSE SENSEX instrument(s) for isolated expiry module.", len(bse_sensex))
            except (UpstoxAPIError, DataValidationError) as exc:
                skip_option_deactivation_underlyings.add(SENSEX_INDEX_KEY)
                existing_sensex_idx = await repository.get_instrument(SENSEX_INDEX_KEY)
                if existing_sensex_idx is not None and existing_sensex_idx.active:
                    bse_sensex_keys.add(SENSEX_INDEX_KEY)
                logger.warning("BSE SENSEX BOD ingestion failed (NSE premarket unaffected): %s", exc)
        else:
            # Never deactivate existing unexpired BSE SENSEX options simply because BSE ingestion was skipped.
            skip_option_deactivation_underlyings.add(SENSEX_INDEX_KEY)
            existing_sensex_idx = await repository.get_instrument(SENSEX_INDEX_KEY)
            if existing_sensex_idx is not None and existing_sensex_idx.active:
                bse_sensex_keys.add(SENSEX_INDEX_KEY)
            logger.info("Skipping BSE SENSEX BOD ingestion: expiry module is disabled.")

        # Reconcile active flags only after BOD, Nifty 50, and universe ingestion succeeded.
        keep_keys = {
            *(inst.instrument_key for inst in universe["index_instruments"]),
            *(inst.instrument_key for inst in universe["equity_instruments"]),
            *(inst.instrument_key for inst in universe["nearest_futures"]),
            *(inst.instrument_key for inst in universe.get("next_futures", ())),
            *discovered_options.keys(),
            *bse_sensex_keys,
        }
        protected_keys = await repository.get_open_trade_instrument_keys(include_underlyings=True)
        if extra_protected_keys is not None:
            protected_keys = protected_keys | set(extra_protected_keys)
        elif hasattr(repository, "_db"):
            try:
                from scanners.expiry.repository import ExpiryRepository

                for pos in await ExpiryRepository(repository._db).get_open_positions():
                    protected_keys.add(pos.index_key)
                    for leg in pos.legs:
                        if leg.status == "OPEN":
                            protected_keys.add(leg.instrument_key)
            except Exception as exc:
                logger.warning("Could not load open expiry position keys for protection: %s", exc)

        deactivated_count = await repository.deactivate_instruments(
            keep_keys=keep_keys,
            protected_keys=protected_keys,
            as_of=effective_date,
            skip_option_deactivation_for_underlyings=skip_option_deactivation_underlyings,
        )
        if deactivated_count:
            logger.info(
                "Marked %d expired/dropped instrument(s) inactive (protected=%d).",
                deactivated_count,
                len(protected_keys),
            )

        # 8. NSE F&O ban list (never reuse a previous day's list).
        banned_symbols: list[str] = []
        fno_enabled = False
        ban_warning: str | None = None
        if settings.needs_ban_list:
            fno_enabled = True
            try:
                banned_symbols = await fetch_ban(
                    ban_csv_url,
                    trading_day=effective_date,
                    cache_path=effective_cache / f"fno_ban_{effective_date.isoformat()}.json",
                    transport=transport,
                )
                await repository.save_fno_ban_status(
                    effective_date,
                    fetched_ok=True,
                    banned_symbols=banned_symbols,
                )
            except (UpstoxAPIError, DataValidationError) as exc:
                fno_enabled = False
                banned_symbols = []
                ban_warning = f"F&O ban list unverified ({exc}); fresh stock-F&O signals disabled."
                logger.error(ban_warning)
                await repository.save_fno_ban_status(
                    effective_date,
                    fetched_ok=False,
                    banned_symbols=(),
                    error_message=str(exc),
                )
        else:
            result["ban_list_skipped"] = True
            logger.info("Skipping premarket step 8 (F&O ban list): not required by active sections.")

        elapsed_seconds = round(time_mod.monotonic() - started_mono, 2)
        result["instrument_count"] = instrument_count
        result["deactivated_count"] = deactivated_count
        result["baseline_count"] = baseline_count
        result["tod_rvol_complete_count"] = tod_rvol_complete_count
        result["mapped_sector_count"] = mapped_sector_count
        result["fallback_sector_count"] = fallback_sector_count
        result["unmapped_sector_count"] = unmapped_sector_count
        result["banned_symbols"] = banned_symbols
        result["fno_enabled"] = fno_enabled
        result["elapsed_seconds"] = elapsed_seconds

        # 9. Completion notification.
        summary_msg = (
            f"Pre-market complete ({effective_date.isoformat()}): "
            f"instruments={instrument_count}, baselines={baseline_count}, "
            f"tod_rvol_complete={tod_rvol_complete_count}/{baseline_count}, "
            f"sectors_mapped={mapped_sector_count}, sectors_fallback={fallback_sector_count}, "
            f"sectors_unmapped={unmapped_sector_count}, "
            f"banned={len(banned_symbols)}, fno_enabled={fno_enabled}, "
            f"elapsed={elapsed_seconds:.1f}s."
        )
        if ban_warning:
            summary_msg = f"{summary_msg} {ban_warning}"
        logger.info(summary_msg)
        await notify(summary_msg)

        if job_id is not None:
            await repository.finish_job(job_id, "COMPLETED", result)
        return result

    except Exception as exc:
        await notify(
            f"Pre-market FAILED ({effective_date.isoformat()}): {type(exc).__name__}."
        )
        if job_id is not None:
            await repository.finish_job(job_id, "FAILED", {**result, "error": type(exc).__name__})
        raise
