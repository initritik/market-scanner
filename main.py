"""Single asynchronous entry point and lifecycle coordinator for market-scanner."""

from __future__ import annotations

import asyncio
import json
import logging
import os
import signal
import time as time_mod
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any

from urllib.parse import quote

from alerts.telegram_bot import ScannerTelegramBot
from common.clock import current_trading_date, now_ist, to_ist
from common.errors import DataValidationError, UpstoxAPIError, UpstoxAuthenticationError
from common.logging_config import configure_logging, redact_secrets
from common.models import Candle, Direction, Instrument, Section, Signal
from common.rate_limiter import AsyncRateLimiter
from config import PROJECT_ROOT, Settings, load_settings
from data.aggregator import CandleAggregator, _align_15m_start, _align_interval_start
from data.universe import _parse_constituents_csv, load_json_settings, select_stream_subscriptions
from jobs.grading import SignalGrader
from jobs.premarket import (
    _DAILY_CALENDAR_LOOKBACK_DAYS,
    _check_token_status,
    retry_fno_ban_list,
    run_premarket,
)
from jobs.recovery import run_startup_recovery
from jobs.scheduler import ScannerScheduler
from risk.portfolio import PortfolioRiskManager
from risk.ranking import build_top_opportunities_report
from scanners.expiry import ExpiryManager, ExpiryRepository
from scanners.fno import FNOScanner
from scanners.intraday import EvaluatedIntradaySignal, IntradayScanner
from scanners.intraday_gates import gate_modes_from_settings, load_event_blocklist_with_status
from scanners.preopen import PreopenService
from scanners.swing import SwingScanner
from storage.backup import backup_database
from storage.db import Database
from storage.repositories import ScannerRepository
from upstox.candles import _parse_candle_rows, get_current_day_candles, get_daily_candles, get_intraday_candles
from upstox.instruments import select_near_and_next_futures, select_nearest_futures
from upstox.quotes import get_ltp_quotes
from upstox.rest_client import UpstoxRestClient
from upstox.stream_manager import StreamManager

logger = logging.getLogger(__name__)
_MAX_FUTURES_OI_AGE_DAYS = 7


def _process_state_path(settings: Settings) -> Path:
    return settings.database_path.parent / ".runtime_state.json"


def _load_process_state(path: Path) -> dict[str, Any]:
    if not path.is_file():
        return {}
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        return data if isinstance(data, dict) else {}
    except (OSError, json.JSONDecodeError):
        return {}


def _write_process_state(path: Path, payload: dict[str, Any]) -> None:
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_suffix(".tmp")
        tmp.write_text(json.dumps(payload, indent=2), encoding="utf-8")
        tmp.replace(path)
    except OSError as exc:
        logger.warning("Failed to persist process state marker: %s", redact_secrets(str(exc)))


def _read_app_version() -> str:
    version_path = PROJECT_ROOT / "VERSION"
    if version_path.is_file():
        text = version_path.read_text(encoding="utf-8").strip()
        if text:
            return text
    return "unknown"


def format_readiness_message(
    *,
    trading_day: date,
    token_days_left: int,
    token_expired: bool,
    premarket_status: str,
    ban_status: dict[str, Any],
    baseline_count: int,
    stream_connected: bool,
    version: str = "unknown",
    active_config: dict[str, Any] | None = None,
    premarket_needed: bool = True,
    ban_list_needed: bool = True,
    baselines_needed: bool = True,
    stream_needed: bool = True,
    sections: dict[str, bool] | None = None,
    expiry_shadow: bool = False,
) -> str:
    """Format the 09:12 IST trading-day readiness summary (never includes tokens)."""
    issues: list[str] = []
    if token_expired:
        issues.append(f"Upstox token expired ({token_days_left} days left); renew manually.")
    elif token_days_left <= 7:
        issues.append(f"Upstox token expires soon ({token_days_left} day(s) left).")

    if not premarket_needed:
        pm_text = "disabled"
    else:
        pm_text = premarket_status
        if premarket_status != "COMPLETED":
            issues.append(f"Premarket status is {premarket_status} (expected COMPLETED).")

    if not ban_list_needed:
        ban_text = "disabled"
    else:
        ban_label = str(ban_status.get("status") or "MISSING")
        if not ban_status.get("fetched_ok"):
            issues.append(f"F&O ban list unavailable ({ban_label}); stock F&O signals disabled.")
            ban_text = f"{ban_label} (unverified)"
        else:
            ban_text = f"OK ({int(ban_status.get('count', 0))} banned)"

    if not baselines_needed:
        baseline_text = "disabled"
    else:
        baseline_text = str(baseline_count)
        if baseline_count <= 0:
            issues.append("No daily baselines stored for today.")

    if not stream_needed and not stream_connected:
        stream_text = "disabled"
    else:
        stream_text = str(stream_connected)
        if not stream_connected:
            issues.append("WebSocket stream is NOT connected.")

    lines = [
        f"READINESS CHECK ({trading_day.isoformat()} 09:12 IST)",
        f"Version: {version}",
        f"Token Days Left: {token_days_left}",
        f"Premarket Status: {pm_text}",
        f"F&O Ban List: {ban_text}",
        f"Daily Baselines: {baseline_text}",
        f"Stream Connected: {stream_text}",
    ]
    if isinstance(sections, dict) and sections:
        section_parts: list[str] = []
        for key, label in (
            ("intraday", "INTRADAY"),
            ("fno", "FNO"),
            ("option_chain", "OPTION_CHAIN"),
            ("swing", "SWING"),
            ("expiry", "EXPIRY"),
            ("preopen", "PREOPEN"),
        ):
            is_on = bool(sections.get(key))
            state_str = "ON (shadow)" if (key == "expiry" and is_on and expiry_shadow) else ("ON" if is_on else "OFF")
            section_parts.append(f"{label}={state_str}")
        lines.append(f"Sections: {', '.join(section_parts)}")
    if isinstance(active_config, dict):
        lines.append(
            f"Intraday Caps: max_day={active_config.get('max_day')}, "
            f"max_sector_dir={active_config.get('max_sector_dir')}, "
            f"max_pos=₹{active_config.get('max_pos')}, risk=₹{active_config.get('risk')}"
        )
        lines.append(
            f"Intraday Gates: enforce={active_config.get('gates_enforce', 0)}, "
            f"shadow={active_config.get('gates_shadow', 0)}, off={active_config.get('gates_off', 0)}"
        )
        lines.append(
            f"F&O / Expiry: fno_max_lot_risk=₹{active_config.get('fno_max_lot_risk')}, "
            f"expiry_enabled={active_config.get('expiry_enabled')}, "
            f"expiry_shadow={active_config.get('expiry_shadow')}"
        )
    if issues:
        lines.append("ISSUES:")
        for issue in issues:
            lines.append(f"- {issue}")
    else:
        lines.append("Status: OK — all checks passed.")
    return "\n".join(lines)


@dataclass
class ApplicationContext:
    """Container holding all wired runtime services for the scanner process."""

    settings: Settings
    database: Database
    repository: ScannerRepository
    upstox_client: UpstoxRestClient
    telegram_bot: ScannerTelegramBot
    aggregator: CandleAggregator
    stream_manager: StreamManager
    scheduler: ScannerScheduler
    intraday_scanner: IntradayScanner
    swing_scanner: SwingScanner
    fno_scanner: FNOScanner
    grader: SignalGrader
    expiry_manager: ExpiryManager | None = None
    preopen_service: PreopenService | None = None
    eval_queue: asyncio.Queue[Candle] | None = None
    fno_priority_queue: asyncio.Queue[tuple[Instrument, dict[str, Any]]] | None = None
    alert_queue: asyncio.Queue[tuple[str, Any, datetime | None]] | None = None
    drain_pipeline: Callable[[], Awaitable[None]] | None = None
    get_pipeline_stats: Callable[[], dict[str, Any]] | None = None
    recover_on_startup: Callable[[], Awaitable[dict[str, Any]]] | None = None
    _flush_intraday_summaries: Callable[[], None] | None = None
    _stop_workers: Callable[[], Awaitable[None]] | None = None


def _flush_log_handlers() -> None:
    root = logging.getLogger()
    for handler in list(root.handlers):
        try:
            handler.flush()
        except Exception:
            pass


def _register_signal_handlers(
    loop: asyncio.AbstractEventLoop,
    shutdown_event: asyncio.Event,
) -> list[tuple[signal.Signals, Any]]:
    """Register SIGINT and SIGTERM handlers safely across Unix and Windows."""
    previous: list[tuple[signal.Signals, Any]] = []

    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, shutdown_event.set)
        except (NotImplementedError, RuntimeError, ValueError):
            try:
                old_handler = signal.getsignal(sig)
                signal.signal(sig, lambda signum, frame, ev=shutdown_event: loop.call_soon_threadsafe(ev.set))
                previous.append((sig, old_handler))
            except (ValueError, OSError):
                # Not in main thread or signal unsupported on this platform.
                pass

    return previous


def _restore_signal_handlers(previous: list[tuple[signal.Signals, Any]]) -> None:
    for sig, handler in previous:
        try:
            signal.signal(sig, handler)
        except (ValueError, OSError):
            pass


def _load_cached_nifty50_isins(cache_dir: Path) -> set[str]:
    csv_path = cache_dir / "ind_nifty50list.csv"
    if not csv_path.is_file():
        logger.warning("Cached Nifty 50 CSV not found at %s; equities will share non-Nifty priority.", csv_path.name)
        return set()
    try:
        constituents = _parse_constituents_csv(csv_path.read_text(encoding="utf-8"), str(csv_path))
    except Exception as exc:
        logger.warning("Failed to parse cached Nifty 50 CSV (%s); using default equity priority.", exc)
        return set()
    return {item["isin"].strip().upper() for item in constituents if item.get("isin")}


def _resolve_index_by_name(indices: list[Instrument], target_name: str) -> Instrument | None:
    """Resolve an active NSE_INDEX instrument by name or trading_symbol (case-insensitive)."""
    norm_name = target_name.strip().casefold()
    if not norm_name:
        return None
    active_indices = [
        inst for inst in indices if inst.active and inst.segment == "NSE_INDEX" and inst.instrument_type == "INDEX"
    ]
    matched = next((inst for inst in active_indices if inst.name.strip().casefold() == norm_name), None)
    if matched is not None:
        return matched
    return next((inst for inst in active_indices if inst.trading_symbol.strip().casefold() == norm_name), None)


def _resolve_benchmark_index(indices: list[Instrument]) -> Instrument | None:
    """Resolve the benchmark index instrument using settings/universe.json."""
    universe_config = load_json_settings(PROJECT_ROOT / "settings" / "universe.json")
    benchmark_name = str(universe_config.get("indices", {}).get("benchmark", "Nifty 50"))
    return _resolve_index_by_name(indices, benchmark_name)


def _resolve_india_vix_index(indices: list[Instrument]) -> Instrument | None:
    """Resolve the India VIX index instrument using settings/universe.json (no hardcoded fallback)."""
    universe_config = load_json_settings(PROJECT_ROOT / "settings" / "universe.json")
    raw_name = universe_config.get("indices", {}).get("india_vix")
    if not isinstance(raw_name, str) or not raw_name.strip():
        return None
    return _resolve_index_by_name(indices, raw_name)


def _is_poll_quote_fresh(
    quote: dict[str, Any] | None,
    trading_day: date,
    now_ts: datetime,
    max_age_seconds: float,
) -> bool:
    if quote is None:
        return False
    quote_ts = quote.get("timestamp")
    quote_day = quote.get("trade_date")
    if quote_ts is None or quote_day != trading_day:
        return False
    age_seconds = (to_ist(now_ts) - to_ist(quote_ts)).total_seconds()
    return age_seconds <= max_age_seconds


async def _fetch_historical_1m_with_v2_fallback(
    upstox_client: UpstoxRestClient,
    instrument_key: str,
    day: date,
) -> list[Candle]:
    """Fetch historical 1m candles via Upstox V3, falling back to V2 when V3 lags overnight."""
    candles = await get_intraday_candles(upstox_client, instrument_key, "minutes", 1, day, day)
    if candles:
        return candles
    encoded_key = quote(instrument_key.strip(), safe="")
    path = f"/v2/historical-candle/{encoded_key}/1minute/{day.isoformat()}/{day.isoformat()}"
    payload = await upstox_client.get_json(path)
    return _parse_candle_rows(payload, instrument_key.strip(), "1m")


def _derive_fno_eligible_symbols(
    fo_instruments: list[Instrument],
    equity_instruments: list[Instrument],
    trading_day: date,
) -> frozenset[str]:
    """Derive F&O-eligible equity symbols from active unexpired stored stock futures."""
    eq_symbol_by_key = {
        eq.instrument_key: eq.trading_symbol.strip().upper()
        for eq in equity_instruments
        if eq.active and eq.segment == "NSE_EQ"
    }
    eq_symbols = set(eq_symbol_by_key.values())
    eligible: set[str] = set()
    for inst in fo_instruments:
        if not inst.active or inst.segment != "NSE_FO" or inst.instrument_type != "FUT":
            continue
        if inst.expiry_date is None or inst.expiry_date < trading_day:
            continue
        if inst.underlying_key and inst.underlying_key in eq_symbol_by_key:
            eligible.add(eq_symbol_by_key[inst.underlying_key])
        elif inst.underlying_symbol:
            symbol_upper = inst.underlying_symbol.strip().upper()
            if symbol_upper in eq_symbols:
                eligible.add(symbol_upper)
    return frozenset(eligible)


async def _fetch_daily_candles_through_today(
    upstox_client: UpstoxRestClient,
    instrument_key: str,
    trading_day: date,
) -> list[Candle]:
    """Fetch daily history plus today's intraday daily bar when missing, deduplicated by IST date."""
    history_end = trading_day - timedelta(days=1)
    start_date = history_end - timedelta(days=_DAILY_CALENDAR_LOOKBACK_DAYS)
    historical = await get_daily_candles(upstox_client, instrument_key, start_date, trading_day)

    by_day: dict[date, Candle] = {}
    for bar in sorted(historical, key=lambda c: c.timestamp):
        bar_day = to_ist(bar.timestamp).date()
        if bar_day <= trading_day:
            by_day[bar_day] = bar

    # Upstox V3 historical-candle may omit today's bar at 15:45 IST until EOD rollover.
    if trading_day not in by_day:
        today_bars = await get_current_day_candles(upstox_client, instrument_key, "days", 1)
        for bar in sorted(today_bars, key=lambda c: c.timestamp):
            bar_day = to_ist(bar.timestamp).date()
            if bar_day == trading_day:
                by_day[bar_day] = bar

    return [by_day[day] for day in sorted(by_day)]


def _is_quote_fresh(quote: dict[str, Any] | None, trading_day: date, candle_start: datetime) -> bool:
    """Return True only if ``quote`` is from ``trading_day`` and not older than ``candle_start``."""
    if quote is None:
        return False
    quote_ts = quote.get("timestamp")
    quote_day = quote.get("trade_date")
    if quote_ts is None or quote_day != trading_day:
        return False
    return to_ist(quote_ts) >= to_ist(candle_start)


def _is_cacheable_baseline(baseline: dict[str, Any] | None) -> bool:
    """Only cache daily baselines that have pdh, pdl, and atr14 populated."""
    return (
        baseline is not None
        and baseline.get("pdh") is not None
        and baseline.get("pdl") is not None
        and baseline.get("atr14") is not None
    )


async def _build_live_index_state(
    instrument_key: str | None,
    trading_day: date,
    candle_start: datetime,
    aggregator: CandleAggregator,
    repository: ScannerRepository,
    *,
    baseline_cache: dict[str, dict[str, Any] | None] | None = None,
) -> tuple[dict[str, Any], str | None]:
    """Build live index/sector state using stored premarket pdc (fallback: same-session feed cp)."""
    if not instrument_key:
        return {}, "missing"
    quote = aggregator.get_latest_quote(instrument_key)
    if quote is None:
        return {}, "missing"
    if not _is_quote_fresh(quote, trading_day, candle_start):
        return {}, "stale"
    ltp = quote.get("ltp")
    if ltp is None:
        return {}, "missing"

    if baseline_cache is not None and instrument_key in baseline_cache:
        baseline = baseline_cache[instrument_key]
    else:
        baseline = await repository.get_daily_baseline(instrument_key, trading_day)
        if baseline_cache is not None and _is_cacheable_baseline(baseline):
            baseline_cache[instrument_key] = baseline
    prev_close = baseline.get("pdc") if baseline is not None else None
    if prev_close is None or prev_close <= 0:
        feed_cp = quote.get("previous_close")
        prev_close = feed_cp if feed_cp is not None and feed_cp > 0 else None
    if prev_close is None:
        return {}, "missing_prev_close"

    state: dict[str, Any] = {"ltp": ltp, "previous_close": prev_close}
    opening_range = aggregator.get_opening_range(instrument_key)
    if opening_range is not None and opening_range.get("trading_day") == trading_day:
        state["open"] = opening_range["open"]
    return state, None


async def _build_live_futures_state(
    nearest_fut: Instrument | None,
    trading_day: date,
    candle_start: datetime,
    aggregator: CandleAggregator,
    repository: ScannerRepository,
    *,
    next_fut: Instrument | None = None,
    prev_futures_oi_cache: dict[str, dict[str, Any] | None] | None = None,
) -> tuple[dict[str, Any], str | None]:
    """Build futures state vs prior-session close and combined (near + next) OI when available."""
    if nearest_fut is None:
        return {}, "missing_contract"

    quote = aggregator.get_latest_quote(nearest_fut.instrument_key)
    if quote is None:
        return {}, "missing_quote"
    if not _is_quote_fresh(quote, trading_day, candle_start):
        return {}, "stale_quote"

    fut_key = nearest_fut.instrument_key
    if prev_futures_oi_cache is not None and fut_key in prev_futures_oi_cache:
        prev_fut = prev_futures_oi_cache[fut_key]
    else:
        prev_fut = await repository.get_latest_futures_oi(fut_key, before_date=trading_day)
        if prev_futures_oi_cache is not None and prev_fut is not None:
            prev_futures_oi_cache[fut_key] = prev_fut
    if prev_fut is None:
        return {}, "missing_prev_oi"
    prev_day = date.fromisoformat(str(prev_fut["trading_day"]))
    if (trading_day - prev_day).days > _MAX_FUTURES_OI_AGE_DAYS:
        return {}, "stale_prev_oi"

    state: dict[str, Any] = {
        "ltp": quote["ltp"],
        "previous_close": prev_fut["closing_price"],
    }
    if quote.get("oi") is None or prev_fut.get("open_interest") is None:
        return state, "missing_live_oi"

    near_oi = quote["oi"]
    near_prev_oi = prev_fut["open_interest"]
    if next_fut is not None:
        next_quote = aggregator.get_latest_quote(next_fut.instrument_key)
        if (
            next_quote is not None
            and _is_quote_fresh(next_quote, trading_day, candle_start)
            and next_quote.get("oi") is not None
        ):
            next_key = next_fut.instrument_key
            if prev_futures_oi_cache is not None and next_key in prev_futures_oi_cache:
                prev_next = prev_futures_oi_cache[next_key]
            else:
                prev_next = await repository.get_latest_futures_oi(next_key, before_date=trading_day)
                if prev_futures_oi_cache is not None and prev_next is not None:
                    prev_futures_oi_cache[next_key] = prev_next
            if (
                prev_next is not None
                and str(prev_next["trading_day"]) == str(prev_fut["trading_day"])
                and prev_next.get("open_interest") is not None
            ):
                state["oi"] = near_oi + next_quote["oi"]
                state["previous_oi"] = near_prev_oi + prev_next["open_interest"]
                state["oi_source"] = "near_plus_next"
                state["near_oi"] = near_oi
                state["next_oi"] = next_quote["oi"]
                state["near_prev_oi"] = near_prev_oi
                state["next_prev_oi"] = prev_next["open_interest"]
                return state, None

    state["oi"] = near_oi
    state["previous_oi"] = near_prev_oi
    state["oi_source"] = "near_only"
    return state, None


async def build_application(settings: Settings) -> ApplicationContext:
    """Initialize storage, clients, scanners, aggregator, bot, stream manager, and scheduler."""
    # 1. Ensure storage and cache directories exist.
    db_path = Path(settings.database_path)
    cache_dir = db_path.parent / "cache"
    db_path.parent.mkdir(parents=True, exist_ok=True)
    cache_dir.mkdir(parents=True, exist_ok=True)

    # 2. Initialize SQLite database and repository.
    database = Database(db_path)
    await database.initialize()
    repository = ScannerRepository(database)
    expiry_repo = ExpiryRepository(database)

    async def _get_open_expiry_keys() -> set[str]:
        keys: set[str] = set()
        for pos in await expiry_repo.get_open_positions():
            keys.add(pos.index_key)
            for leg in pos.legs:
                if leg.status == "OPEN":
                    keys.add(leg.instrument_key)
        return keys

    open_trade_keys_cache: set[str] = await repository.get_open_trade_instrument_keys(include_underlyings=True)
    open_expiry_keys_initial: set[str] = await _get_open_expiry_keys()

    async def _refresh_open_trade_keys_cache() -> None:
        fresh = await repository.get_open_trade_instrument_keys(include_underlyings=True)
        open_trade_keys_cache.clear()
        open_trade_keys_cache.update(fresh)

    async def _has_open_positions() -> bool:
        await _refresh_open_trade_keys_cache()
        if open_trade_keys_cache:
            return True
        return bool(await expiry_repo.get_open_positions())

    # 3. Shared rate limiter + Upstox REST client (Analytics Token, no OAuth).
    rate_limiter = AsyncRateLimiter(settings.api_min_interval_seconds)
    upstox_client = UpstoxRestClient(settings, rate_limiter=rate_limiter)

    scheduler_ref: dict[str, ScannerScheduler] = {}

    def _today() -> date:
        sched = scheduler_ref.get("scheduler")
        if sched is not None and sched._clock is not now_ist:
            return to_ist(sched._clock()).date()
        return current_trading_date()

    # 4. Risk manager & memory-efficient CandleAggregator.
    risk_manager = PortfolioRiskManager(repository, settings, trading_day_provider=_today)
    largest_gate_lookback = max(
        settings.intraday_stop_lookback_minutes,
        settings.intraday_breakout_vol_lookback + 1,
        settings.intraday_vwap_slope_minutes + 1,
        15,
    )
    aggregator = CandleAggregator(
        max_1m_bars=max(120, settings.intraday_interval_minutes + largest_gate_lookback),
        market_open=settings.market_open,
        market_close=settings.market_close,
    )
    if (
        settings.intraday_alert_active
        and settings.intraday_interval_minutes > 1
        and settings.intraday_allow_pre_or_signals
    ):
        enforced_gates = sorted(
            name for name, mode in gate_modes_from_settings(settings).items() if mode == "enforce"
        )
        logger.warning(
            "INTRADAY_ALLOW_PRE_OR_SIGNALS=true with INTRADAY_INTERVAL_MINUTES=%d: "
            "buckets ending at/before %s IST test PDH/PDL only and do not persist first breakouts. "
            "Gates lacking pre-OR data (e.g., CONFIRM_5M, MARKET_TREND, RELATIVE_STRENGTH) return None "
            "and will reject in enforce mode (currently enforced: %s).",
            settings.intraday_interval_minutes,
            (
                datetime.combine(date(2000, 1, 1), settings.market_open) + timedelta(minutes=15)
            ).strftime("%H:%M"),
            ", ".join(enforced_gates) if enforced_gates else "none",
        )

    def _intraday_summary_bucket(ts_ist: datetime) -> datetime:
        if settings.intraday_interval_minutes > 1:
            return _align_interval_start(ts_ist, settings.market_open, settings.intraday_interval_minutes)
        return _align_15m_start(ts_ist, settings.market_open)

    def _needs_1m_eval_queue() -> bool:
        if settings.fno_alert_active:
            return True
        if settings.intraday_alert_active and settings.intraday_interval_minutes == 1:
            return True
        return False

    # Shared runtime state updated by pre-market job and read by /status.
    token_expired, token_warning, _days_left = _check_token_status(settings, _today())
    initial_auth_status = (
        "EXPIRED" if token_expired else ("EXPIRING_SOON" if token_warning else "CONFIGURED")
    )
    app_version = _read_app_version()
    runtime_state: dict[str, Any] = {
        "premarket_status": "PENDING" if settings.needs_premarket else "DISABLED",
        "token_expiry_warning": token_warning,
        "upstox_auth_status": initial_auth_status,
        "fno_freshness": "PENDING" if settings.option_chain_alert_active else "DISABLED",
        "fno_enabled": (not token_expired) if settings.needs_ban_list else False,
        "banned_symbols": set(),
        "version": app_version,
        "sections": settings.section_states(),
        "expiry_shadow": settings.expiry_effective_shadow,
    }
    shutting_down = False
    pending_tasks: set[asyncio.Task[Any]] = set()

    def _track_task(coro: Awaitable[Any], *, name: str) -> None:
        if shutting_down:
            return
        task = asyncio.create_task(coro, name=name)  # type: ignore[arg-type]
        pending_tasks.add(task)
        task.add_done_callback(pending_tasks.discard)

    # 5. Telegram bot (wired before StreamManager so notify callback is available).
    telegram_bot = ScannerTelegramBot(
        settings,
        repository,
        risk_manager,
        status_provider=lambda: dict(runtime_state),
        price_provider=aggregator.get_latest_price,
        on_open_trades_changed=_refresh_open_trade_keys_cache,
        trading_day_provider=_today,
    )

    # 6. Decoupled bounded queues for Stage 2 (eval), F&O priority breakouts, and Stage 3 (Telegram alerts).
    eval_queue: asyncio.Queue[Candle] = asyncio.Queue(maxsize=settings.eval_queue_size)
    fno_priority_queue: asyncio.Queue[tuple[Instrument, dict[str, Any]]] = asyncio.Queue(
        maxsize=settings.fno_priority_queue_size
    )
    alert_queue: asyncio.Queue[tuple[str, Any, datetime | None]] = asyncio.Queue(maxsize=settings.alert_queue_size)
    pipeline_metrics: dict[str, int] = {
        "eval_max_depth": 0,
        "eval_dropped": 0,
        "eval_total_dropped": 0,
        "fno_priority_max_depth": 0,
        "fno_priority_dropped": 0,
        "alert_max_depth": 0,
        "alert_dropped_full": 0,
        "alert_total_dropped_full": 0,
        "alert_total_dropped_stale": 0,
    }
    worker_tasks: dict[str, asyncio.Task[None] | None] = {
        "eval": None,
        "fno_priority": None,
        "alert": None,
    }

    async def _eval_worker() -> None:
        while True:
            candle = await eval_queue.get()
            try:
                sched = scheduler_ref.get("scheduler")
                if sched is not None and not shutting_down:
                    await sched.on_completed_candle(candle)
            except Exception as exc:
                logger.exception("Eval worker error: %s", redact_secrets(str(exc)))
            finally:
                eval_queue.task_done()

    async def _alert_worker() -> None:
        while True:
            kind, payload, summary_bucket = await alert_queue.get()
            try:
                if kind == "trade_action":
                    try:
                        await telegram_bot.notify_trade_action(payload)
                    except Exception as exc:
                        logger.error("Trade action alert failed: %s", redact_secrets(str(exc)))
                elif kind == "signal":
                    sig: Signal = payload
                    stats_bucket = _get_interval_stats(summary_bucket) if summary_bucket is not None else None
                    if sig.section == Section.INTRADAY:
                        age = (to_ist(telegram_bot._clock()) - to_ist(sig.timestamp)).total_seconds()
                        if age > settings.intraday_max_alert_age_seconds:
                            logger.warning(
                                "Dropping stale intraday alert for %s (id=%s): age=%.1fs > max=%.1fs.",
                                sig.symbol,
                                sig.id,
                                age,
                                settings.intraday_max_alert_age_seconds,
                            )
                            pipeline_metrics["alert_total_dropped_stale"] += 1
                            if stats_bucket is not None:
                                stats_bucket["dropped_alert_stale"] += 1
                            continue
                    try:
                        delivered = await telegram_bot.send_signal(sig)
                    except Exception as exc:
                        logger.error("Alert worker send failed for %s: %s", sig.symbol, redact_secrets(str(exc)))
                        continue
                    if delivered is False:
                        if sig.section == Section.INTRADAY:
                            age_after = (to_ist(telegram_bot._clock()) - to_ist(sig.timestamp)).total_seconds()
                            if age_after > settings.intraday_max_alert_age_seconds:
                                pipeline_metrics["alert_total_dropped_stale"] += 1
                                if stats_bucket is not None:
                                    stats_bucket["dropped_alert_stale"] += 1
                    else:
                        accepted_at = to_ist(telegram_bot._clock())
                        delay_s = max(0.0, (accepted_at - to_ist(sig.timestamp)).total_seconds())
                        if stats_bucket is not None:
                            stats_bucket["alert_delays_seconds"].append(delay_s)
                        if sig.section == Section.FNO:
                            lat = sig.metadata.get("latency") if isinstance(sig.metadata.get("latency"), dict) else {}
                            first_raw = lat.get("first_triggered_at")
                            eval_raw = lat.get("evaluated_at")
                            candle_raw = lat.get("candle_closed_at")
                            trig_to_alert = (
                                round(max(0.0, (accepted_at - to_ist(datetime.fromisoformat(first_raw))).total_seconds()), 3)
                                if isinstance(first_raw, str)
                                else None
                            )
                            candle_to_alert = (
                                round(max(0.0, (accepted_at - to_ist(datetime.fromisoformat(candle_raw))).total_seconds()), 3)
                                if isinstance(candle_raw, str)
                                else None
                            )
                            logger.info(
                                "FNO alert accepted by Telegram: symbol=%s key=%s signal_id=%s source=%s "
                                "first_triggered_at=%s evaluated_at=%s telegram_accepted_at=%s "
                                "trigger_to_alert_s=%s candle_to_alert_s=%s.",
                                sig.symbol,
                                sig.instrument_key,
                                sig.id,
                                lat.get("source"),
                                first_raw,
                                eval_raw,
                                accepted_at.isoformat(),
                                trig_to_alert,
                                candle_to_alert,
                            )
            finally:
                alert_queue.task_done()

    async def _fno_priority_worker() -> None:
        while True:
            inst, trigger = await fno_priority_queue.get()
            try:
                if shutting_down:
                    fno_scanner.release_priority_inflight(inst.instrument_key)
                    continue
                trig_day: date = trigger["trading_day"]
                await _ensure_fno_context_loaded(trig_day)
                ban_status = await _load_ban_status_for_day(trig_day)
                try:
                    await fno_scanner.evaluate_priority_trigger(
                        inst,
                        trigger,
                        banned_symbols=ban_status["banned_symbols"],
                        fno_enabled=ban_status["fetched_ok"],
                        on_signal=_enqueue_fno_signal,
                    )
                except UpstoxAuthenticationError as exc:
                    runtime_state["upstox_auth_status"] = "EXPIRED"
                    logger.error(
                        "F&O priority worker aborted trigger for %s due to HTTP 401: %s",
                        inst.trading_symbol,
                        redact_secrets(str(exc)),
                    )
                    await telegram_bot.send_notification(
                        f"F&O priority evaluation aborted ({trig_day.isoformat()}): "
                        "Upstox authentication failed (HTTP 401). Renew token manually and restart."
                    )
                except Exception as exc:
                    logger.exception(
                        "F&O priority worker error for %s: %s",
                        inst.trading_symbol,
                        redact_secrets(str(exc)),
                    )
            finally:
                fno_priority_queue.task_done()

    def _ensure_eval_worker_started() -> None:
        if shutting_down:
            return
        if worker_tasks["eval"] is None or worker_tasks["eval"].done():
            worker_tasks["eval"] = asyncio.create_task(_eval_worker(), name="pipeline-eval-worker")

    def _ensure_fno_worker_started() -> None:
        if shutting_down or not settings.fno_alert_active:
            return
        if worker_tasks["fno_priority"] is None or worker_tasks["fno_priority"].done():
            worker_tasks["fno_priority"] = asyncio.create_task(_fno_priority_worker(), name="fno-priority-worker")

    def _ensure_alert_worker_started() -> None:
        if shutting_down:
            return
        if worker_tasks["alert"] is None or worker_tasks["alert"].done():
            worker_tasks["alert"] = asyncio.create_task(_alert_worker(), name="pipeline-alert-worker")

    def _ensure_workers_started() -> None:
        if shutting_down:
            return
        if _needs_1m_eval_queue() or open_trade_keys_cache:
            _ensure_eval_worker_started()
            _ensure_alert_worker_started()
        if settings.fno_alert_active:
            _ensure_fno_worker_started()

    async def _stop_workers() -> None:
        for key in ("eval", "fno_priority", "alert"):
            task = worker_tasks[key]
            worker_tasks[key] = None
            if task is not None and not task.done():
                task.cancel()
                try:
                    await task
                except asyncio.CancelledError:
                    pass

    async def _drain_pipeline() -> None:
        if not eval_queue.empty():
            _ensure_eval_worker_started()
            await eval_queue.join()
        elif worker_tasks["eval"] is not None and not worker_tasks["eval"].done():
            await eval_queue.join()

        if settings.fno_alert_active and not fno_priority_queue.empty():
            _ensure_fno_worker_started()
            await fno_priority_queue.join()
        elif worker_tasks["fno_priority"] is not None and not worker_tasks["fno_priority"].done():
            await fno_priority_queue.join()

        if not alert_queue.empty():
            _ensure_alert_worker_started()
            await alert_queue.join()
        elif worker_tasks["alert"] is not None and not worker_tasks["alert"].done():
            await alert_queue.join()

    def _enqueue_alert(kind: str, payload: Any, summary_bucket: datetime | None) -> None:
        if shutting_down:
            return
        _ensure_alert_worker_started()
        try:
            alert_queue.put_nowait((kind, payload, summary_bucket))
            depth = alert_queue.qsize()
            if depth > pipeline_metrics["alert_max_depth"]:
                pipeline_metrics["alert_max_depth"] = depth
            if summary_bucket is not None:
                stats_bucket = _get_interval_stats(summary_bucket)
                if depth > stats_bucket["max_alert_queue_depth"]:
                    stats_bucket["max_alert_queue_depth"] = depth
        except asyncio.QueueFull:
            pipeline_metrics["alert_dropped_full"] += 1
            pipeline_metrics["alert_total_dropped_full"] += 1
            if summary_bucket is not None:
                _get_interval_stats(summary_bucket)["dropped_alert_full"] += 1
            total = pipeline_metrics["alert_total_dropped_full"]
            if total == 1 or total % 100 == 0:
                logger.warning(
                    "Alert queue full (size=%d); dropped '%s' (total_dropped=%d).",
                    settings.alert_queue_size,
                    kind,
                    total,
                )

    def _get_pipeline_stats() -> dict[str, Any]:
        return {
            "stream": stream_manager.get_queue_stats(),
            "eval_queue_depth": eval_queue.qsize(),
            "eval_max_depth": pipeline_metrics["eval_max_depth"],
            "eval_total_dropped": pipeline_metrics["eval_total_dropped"],
            "fno_priority_queue_depth": fno_priority_queue.qsize(),
            "fno_priority_max_depth": pipeline_metrics["fno_priority_max_depth"],
            "fno_priority_dropped": pipeline_metrics["fno_priority_dropped"],
            "alert_queue_depth": alert_queue.qsize(),
            "alert_max_depth": pipeline_metrics["alert_max_depth"],
            "alert_total_dropped_full": pipeline_metrics["alert_total_dropped_full"],
            "alert_total_dropped_stale": pipeline_metrics["alert_total_dropped_stale"],
        }

    # Strictly non-blocking Stage 1 -> Stage 2 handoff (ingestion never waits for eval/Telegram).
    def _on_candles_emitted(candles: list[Candle]) -> None:
        if shutting_down:
            return
        needs_1m_eval = _needs_1m_eval_queue()
        if not needs_1m_eval and not open_trade_keys_cache:
            return
        for bar in candles:
            if bar.interval != "1m":
                continue
            if not needs_1m_eval and bar.instrument_key not in open_trade_keys_cache:
                continue
            _ensure_eval_worker_started()
            bar_bucket = _intraday_summary_bucket(to_ist(bar.timestamp))
            try:
                eval_queue.put_nowait(bar)
                depth = eval_queue.qsize()
                if depth > pipeline_metrics["eval_max_depth"]:
                    pipeline_metrics["eval_max_depth"] = depth
                stats_bucket = _get_interval_stats(bar_bucket)
                if depth > stats_bucket["max_eval_queue_depth"]:
                    stats_bucket["max_eval_queue_depth"] = depth
            except asyncio.QueueFull:
                pipeline_metrics["eval_dropped"] += 1
                pipeline_metrics["eval_total_dropped"] += 1
                _get_interval_stats(bar_bucket)["dropped_eval"] += 1
                total = pipeline_metrics["eval_total_dropped"]
                if total == 1 or total % 100 == 0:
                    logger.warning(
                        "Eval queue full (size=%d); dropped 1m candle for %s (total_dropped=%d).",
                        settings.eval_queue_size,
                        bar.instrument_key,
                        total,
                    )

    # 7. Real-time WebSocket StreamManager.
    stream_manager = StreamManager(
        settings,
        aggregator,
        notify=telegram_bot.send_notification,
        on_candles=_on_candles_emitted,
    )
    telegram_bot._stream_manager = stream_manager

    # 8. Scanner engines & grading engine.
    swing_scan_state: dict[str, date] = {}

    async def _fetch_swing_daily_candles(inst: Instrument) -> list[Candle]:
        trading_day = swing_scan_state.get("trading_day") or current_trading_date()
        return await _fetch_daily_candles_through_today(upstox_client, inst.instrument_key, trading_day)

    async def _fetch_swing_nifty_candles() -> list[Candle]:
        indices = await repository.get_active_instruments(segment="NSE_INDEX")
        nifty_inst = _resolve_benchmark_index(indices)
        if nifty_inst is None:
            logger.warning(
                "Benchmark index from settings/universe.json not found in active NSE_INDEX instruments."
            )
            return []
        trading_day = swing_scan_state.get("trading_day") or current_trading_date()
        return await _fetch_daily_candles_through_today(upstox_client, nifty_inst.instrument_key, trading_day)

    async def _fetch_swing_sector_candles(sector_key: str) -> list[Candle]:
        trading_day = swing_scan_state.get("trading_day") or current_trading_date()
        return await _fetch_daily_candles_through_today(upstox_client, sector_key, trading_day)

    intraday_scanner = IntradayScanner(
        settings,
        repository,
        risk_manager,
        feed_is_safe=stream_manager.is_intraday_safe,
    )
    swing_scanner = SwingScanner(
        settings,
        repository,
        risk_manager,
        daily_candles_fetcher=_fetch_swing_daily_candles,
        nifty_candles_fetcher=_fetch_swing_nifty_candles,
        sector_candles_fetcher=_fetch_swing_sector_candles,
    )
    fno_cycle_state: dict[str, Any] = {
        "trading_day": None,
        "vix_key": None,
        "underlyings": [],
        "underlyings_by_key": {},
        "baselines": {},
        "nearest_by_key": {},
        "nearest_by_symbol": {},
        "prev_futures_oi": {},
    }
    fno_vix_cache: dict[str, Any] = {
        "trading_day": None,
        "fetched_at": None,
        "value": None,
    }
    fno_vix_lock = asyncio.Lock()
    fno_context_lock = asyncio.Lock()

    async def _refresh_fno_context(trading_day: date) -> list[Instrument]:
        if not settings.needs_fno_context:
            return []
        async with fno_context_lock:
            active_eq = await repository.get_active_instruments(segment="NSE_EQ")
            active_idx = await repository.get_active_instruments(segment="NSE_INDEX")
            active_fo = await repository.get_active_instruments(segment="NSE_FO")
            underlyings = [*active_idx, *active_eq]

            nearest_futures = select_nearest_futures(active_fo, trading_day)
            nearest_by_key: dict[str, Instrument] = {}
            nearest_by_symbol: dict[str, Instrument] = {}
            prev_futures_oi: dict[str, dict[str, Any]] = {}
            for fut in nearest_futures:
                if fut.underlying_key:
                    nearest_by_key.setdefault(fut.underlying_key, fut)
                if fut.underlying_symbol:
                    nearest_by_symbol.setdefault(fut.underlying_symbol.strip().upper(), fut)
                prev_row = await repository.get_latest_futures_oi(fut.instrument_key, before_date=trading_day)
                if prev_row is not None:
                    prev_futures_oi[fut.instrument_key] = prev_row

            baselines: dict[str, dict[str, Any]] = {}
            for inst in underlyings:
                bl = await repository.get_daily_baseline(inst.instrument_key, trading_day)
                if bl is not None:
                    baselines[inst.instrument_key] = bl

            vix_inst = _resolve_india_vix_index(active_idx)
            fno_cycle_state["trading_day"] = trading_day
            fno_cycle_state["vix_key"] = vix_inst.instrument_key if vix_inst is not None else None
            fno_cycle_state["underlyings"] = underlyings
            fno_cycle_state["underlyings_by_key"] = {
                inst.instrument_key: inst
                for inst in underlyings
                if inst.instrument_key in nearest_by_key
                or inst.trading_symbol.strip().upper() in nearest_by_symbol
            }
            fno_cycle_state["baselines"] = baselines
            fno_cycle_state["nearest_by_key"] = nearest_by_key
            fno_cycle_state["nearest_by_symbol"] = nearest_by_symbol
            fno_cycle_state["prev_futures_oi"] = prev_futures_oi
            await _load_ban_status_for_day(trading_day, notify_on_missing=False)
            return underlyings

    async def _ensure_fno_context_loaded(trading_day: date) -> None:
        if not settings.needs_fno_context:
            return
        if fno_cycle_state["trading_day"] != trading_day:
            await _refresh_fno_context(trading_day)

    async def _fetch_fno_india_vix() -> float | None:
        if not settings.needs_india_vix:
            return None
        now_dt = to_ist(fno_scanner._clock())
        trading_day = now_dt.date()
        async with fno_vix_lock:
            cached_day = fno_vix_cache["trading_day"]
            cached_at = fno_vix_cache["fetched_at"]
            if (
                cached_day == trading_day
                and cached_at is not None
                and (now_dt - cached_at).total_seconds() < settings.fno_vix_cache_seconds
            ):
                return fno_vix_cache["value"]

            vix_key: str | None = fno_cycle_state.get("vix_key")
            if vix_key is None and fno_cycle_state.get("vix_key_day") != trading_day:
                # Resolve India VIX lazily so expiry-only mode does not need full F&O context loading.
                active_idx = await repository.get_active_instruments(segment="NSE_INDEX")
                vix_inst = _resolve_india_vix_index(active_idx)
                vix_key = vix_inst.instrument_key if vix_inst is not None else None
                fno_cycle_state["vix_key"] = vix_key
                fno_cycle_state["vix_key_day"] = trading_day
            if vix_key is None:
                logger.warning(
                    "India VIX instrument from settings/universe.json not found in active NSE_INDEX instruments; "
                    "breakout signals will be skipped."
                )
                fno_vix_cache.update({"trading_day": trading_day, "fetched_at": now_dt, "value": None})
                return None

            india_vix: float | None = None
            try:
                quotes = await get_ltp_quotes(upstox_client, [vix_key])
                india_vix = quotes.get(vix_key)
                if india_vix is None:
                    logger.warning(
                        "India VIX quote missing from /v3/market-quote/ltp response; breakout signals will be skipped."
                    )
            except UpstoxAuthenticationError as exc:
                runtime_state["upstox_auth_status"] = "EXPIRED"
                logger.error("F&O poll aborted due to authentication error fetching India VIX: %s", redact_secrets(str(exc)))
                await telegram_bot.send_notification(
                    f"F&O poll aborted ({trading_day.isoformat()}): Upstox authentication failed (HTTP 401). "
                    "Renew token manually and restart."
                )
                raise
            except (UpstoxAPIError, DataValidationError) as exc:
                logger.warning(
                    "Failed to fetch India VIX (%s); breakout signals will be skipped.",
                    redact_secrets(str(exc)),
                )
            fno_vix_cache.update({"trading_day": trading_day, "fetched_at": now_dt, "value": india_vix})
            return india_vix

    ban_warning_sent_days: set[date] = set()
    sent_signal_ids: set[str] = set()

    async def _send_signal_once(sig: Signal) -> None:
        if sig.id in sent_signal_ids:
            return
        sent_signal_ids.add(sig.id)
        try:
            await telegram_bot.send_signal(sig)
        except Exception as exc:
            logger.error(
                "Failed to send Telegram alert for %s (%s): %s",
                sig.symbol,
                sig.section.value,
                redact_secrets(str(exc)),
            )

    async def _enqueue_fno_signal(sig: Signal) -> None:
        if sig.id in sent_signal_ids:
            return
        sent_signal_ids.add(sig.id)
        _enqueue_alert("signal", sig, None)

    async def _load_ban_status_for_day(
        trading_day: date,
        *,
        notify_on_missing: bool = True,
    ) -> dict[str, Any]:
        ban_status = await repository.get_fno_ban_status(trading_day)
        runtime_state["fno_enabled"] = bool(ban_status["fetched_ok"])
        runtime_state["banned_symbols"] = set(ban_status["banned_symbols"])
        if notify_on_missing and not ban_status["fetched_ok"] and trading_day not in ban_warning_sent_days:
            ban_warning_sent_days.add(trading_day)
            detail = f" ({ban_status['error_message']})" if ban_status.get("error_message") else ""
            try:
                await telegram_bot.send_notification(
                    f"Warning ({trading_day.isoformat()}): F&O ban list status is {ban_status['status']}{detail}. "
                    "Stock F&O signals disabled; index options unaffected."
                )
            except Exception as exc:
                logger.error("Failed to send F&O ban list warning: %s", redact_secrets(str(exc)))
        return ban_status

    def _fno_market_context(underlying: Instrument) -> dict[str, Any]:
        trading_day: date | None = fno_cycle_state["trading_day"]
        if trading_day is None:
            return {}
        now_ts = to_ist(fno_scanner._clock())
        spot_quote = aggregator.get_latest_quote(underlying.instrument_key)
        if not _is_poll_quote_fresh(spot_quote, trading_day, now_ts, settings.fno_poll_interval_seconds):
            return {}
        assert spot_quote is not None
        spot = float(spot_quote["ltp"])

        baseline = fno_cycle_state["baselines"].get(underlying.instrument_key)
        pdh = baseline.get("pdh") if baseline is not None else None
        pdl = baseline.get("pdl") if baseline is not None else None
        opening_range = aggregator.get_opening_range(underlying.instrument_key)
        orh = opening_range.get("high") if (opening_range and opening_range.get("trading_day") == trading_day) else None
        orl = opening_range.get("low") if (opening_range and opening_range.get("trading_day") == trading_day) else None

        level_breakout = False
        breakout_direction: str | None = None
        if (
            pdh is not None
            and pdl is not None
            and orh is not None
            and orl is not None
            and pdh > 0
            and pdl > 0
            and orh > 0
            and orl > 0
        ):
            if spot > max(float(orh), float(pdh)):
                level_breakout = True
                breakout_direction = "BULLISH"
            elif spot < min(float(orl), float(pdl)):
                level_breakout = True
                breakout_direction = "BEARISH"

        return {
            "spot": spot,
            "spot_timestamp": to_ist(spot_quote["timestamp"]).isoformat(),
            "level_breakout": level_breakout,
            "breakout_direction": breakout_direction,
        }

    def _fno_futures_state(underlying: Instrument) -> dict[str, Any]:
        trading_day: date | None = fno_cycle_state["trading_day"]
        if trading_day is None:
            return {}
        fut: Instrument | None = fno_cycle_state["nearest_by_key"].get(underlying.instrument_key)
        if fut is None:
            fut = fno_cycle_state["nearest_by_symbol"].get(underlying.trading_symbol.strip().upper())
        if fut is None:
            return {}

        now_ts = to_ist(fno_scanner._clock())
        fut_quote = aggregator.get_latest_quote(fut.instrument_key)
        if not _is_poll_quote_fresh(fut_quote, trading_day, now_ts, settings.fno_poll_interval_seconds):
            return {}
        assert fut_quote is not None

        prev_fut = fno_cycle_state["prev_futures_oi"].get(fut.instrument_key)
        if prev_fut is None:
            return {}
        prev_day = date.fromisoformat(str(prev_fut["trading_day"]))
        if (trading_day - prev_day).days > _MAX_FUTURES_OI_AGE_DAYS:
            return {}

        state: dict[str, Any] = {
            "instrument_key": fut.instrument_key,
            "trading_symbol": fut.trading_symbol,
            "ltp": fut_quote["ltp"],
            "previous_close": prev_fut["closing_price"],
        }
        if fut_quote.get("oi") is not None and prev_fut.get("open_interest") is not None:
            state["oi"] = fut_quote["oi"]
            state["previous_oi"] = prev_fut["open_interest"]
        return state

    fno_scanner = FNOScanner(
        settings,
        repository,
        risk_manager,
        rest_client=upstox_client,
        india_vix_provider=_fetch_fno_india_vix,
        futures_state_provider=_fno_futures_state,
        market_context_provider=_fno_market_context,
    )
    async def _fetch_grading_1m_candles(sig: Signal, day: date) -> list[Candle]:
        # Upstox serves the current trading day only from the V3 intraday endpoint.
        if day == _today():
            return await get_current_day_candles(upstox_client, sig.instrument_key, "minutes", 1)
        return await _fetch_historical_1m_with_v2_fallback(upstox_client, sig.instrument_key, day)

    async def _fetch_grading_option_1m_candles(instrument_key: str, day: date) -> list[Candle]:
        if day == _today():
            return await get_current_day_candles(upstox_client, instrument_key, "minutes", 1)
        return await _fetch_historical_1m_with_v2_fallback(upstox_client, instrument_key, day)

    async def _fetch_grading_daily_candles(sig: Signal, start: date, end: date) -> list[Candle]:
        if end >= _today():
            return await _fetch_daily_candles_through_today(upstox_client, sig.instrument_key, end)
        return await get_daily_candles(upstox_client, sig.instrument_key, start, end)

    grader = SignalGrader(
        settings,
        repository,
        intraday_1m_fetcher=_fetch_grading_1m_candles,
        daily_candles_fetcher=_fetch_grading_daily_candles,
        option_candles_fetcher=_fetch_grading_option_1m_candles,
    )

    # 9. Scheduler job callbacks.
    async def _premarket_job() -> dict[str, Any]:
        if not settings.needs_premarket:
            return {"market_open": False, "skipped_reason": "all_sections_disabled"}
        open_expiry_keys = await _get_open_expiry_keys()
        result = await run_premarket(
            settings,
            upstox_client,
            repository,
            telegram_bot.send_notification,
            trading_date=_today(),
            cache_dir=cache_dir,
            extra_protected_keys=open_expiry_keys,
        )
        _clear_intraday_day_cache()
        runtime_state["premarket_status"] = "COMPLETED" if result.get("market_open") else "CLOSED"
        runtime_state["token_expiry_warning"] = bool(result.get("token_expiry_warning"))
        if result.get("token_expired"):
            runtime_state["upstox_auth_status"] = "EXPIRED"
        elif result.get("token_expiry_warning"):
            runtime_state["upstox_auth_status"] = "EXPIRING_SOON"
        else:
            runtime_state["upstox_auth_status"] = "OK"
        if settings.needs_ban_list:
            runtime_state["fno_enabled"] = bool(result.get("fno_enabled", False))
            runtime_state["banned_symbols"] = set(result.get("banned_symbols") or ())
        return result

    async def _start_stream_job() -> None:
        if shutting_down:
            return
        trading_day = _today()
        open_trade_keys_subs = await repository.get_open_trade_instrument_keys(include_underlyings=False)
        await _refresh_open_trade_keys_cache()
        open_expiry_keys = await _get_open_expiry_keys()

        if not settings.needs_stream and not open_trade_keys_subs and not open_expiry_keys:
            return

        if settings.needs_full_nse_stream:
            universe_config = load_json_settings(PROJECT_ROOT / "settings" / "universe.json")
            streaming_cfg = universe_config.get("streaming") or {}
            max_subscriptions = int(streaming_cfg.get("max_stream_subscriptions", 2000))
            benchmark_name = str(universe_config.get("indices", {}).get("benchmark", "Nifty 50"))

            active_instruments = await repository.get_active_instruments()
            nifty50_isins = _load_cached_nifty50_isins(cache_dir)

            plan = select_stream_subscriptions(
                active_instruments,
                as_of=trading_day,
                open_trade_keys=open_trade_keys_subs,
                nifty50_isins=nifty50_isins,
                max_subscriptions=max_subscriptions,
                benchmark_name=benchmark_name,
            )
            counts = plan["counts"]
            logger.info(
                "Starting WebSocket stream with %d/%d keys "
                "(open_trade_legs=%d, indices=%d, equities=%d, futures=%d, dropped=%d, next_futures=%d).",
                counts["total"],
                max_subscriptions,
                counts["open_trade_legs"],
                counts["indices"],
                counts["equities"],
                counts["futures"],
                counts["dropped"],
                counts.get("next_futures", 0),
            )
            if plan["dropped_open_trade_legs"]:
                logger.error(
                    "Dropped %d open trade leg subscription(s) due to limit %d: %s",
                    len(plan["dropped_open_trade_legs"]),
                    max_subscriptions,
                    plan["dropped_open_trade_legs"][:20],
                )
            if plan["dropped_keys"]:
                preview = plan["dropped_keys"][:20]
                suffix = f" (+{len(plan['dropped_keys']) - 20} more)" if len(plan["dropped_keys"]) > 20 else ""
                logger.warning(
                    "Dropped %d instrument(s) from stream subscription due to limit %d: %s%s",
                    len(plan["dropped_keys"]),
                    max_subscriptions,
                    preview,
                    suffix,
                )
            subscription_keys = list(plan["subscription_keys"])
            active_keys = sorted(set(open_trade_keys_subs) | set(open_expiry_keys))
        else:
            minimal_keys: set[str] = set(open_trade_keys_subs) | set(open_expiry_keys)
            if settings.swing_alert_active:
                swing_signals = await repository.get_ungraded_signals(Section.SWING)
                minimal_keys.update(sig.instrument_key for sig in swing_signals)
            if settings.expiry_active:
                from scanners.expiry.service import INDEX_SPECS

                expiring_today = await expiry_manager.get_expiring_indices(trading_day)
                minimal_keys.update(INDEX_SPECS[sym]["key"] for sym in expiring_today if sym in INDEX_SPECS)
            subscription_keys = sorted(minimal_keys)
            active_keys = sorted(set(open_trade_keys_subs) | set(open_expiry_keys))
            logger.info(
                "Starting minimal WebSocket stream with %d key(s) (open_trades=%d, open_expiry=%d).",
                len(subscription_keys),
                len(open_trade_keys_subs),
                len(open_expiry_keys),
            )

        if active_keys:
            await stream_manager.subscribe_active_trade_instruments(active_keys)
        if subscription_keys or active_keys:
            if _needs_1m_eval_queue() or open_trade_keys_cache:
                _ensure_workers_started()
            await stream_manager.start(subscription_keys)

    async def _stop_stream_job() -> None:
        await stream_manager.stop()
        await _drain_pipeline()
        await _stop_workers()
        _flush_intraday_summaries()

    async def _fno_contract_warmup_job() -> dict[str, Any]:
        if shutting_down or not settings.needs_fno_warmup:
            return {}
        trading_day = _today()
        underlyings = await _refresh_fno_context(trading_day)
        ban_status = await _load_ban_status_for_day(trading_day, notify_on_missing=False)
        try:
            return await fno_scanner.warmup_contracts_cache(
                underlyings,
                banned_symbols=ban_status["banned_symbols"],
                fno_enabled=ban_status["fetched_ok"],
            )
        except UpstoxAuthenticationError as exc:
            runtime_state["upstox_auth_status"] = "EXPIRED"
            logger.error("F&O contract warmup aborted due to HTTP 401: %s", redact_secrets(str(exc)))
            await telegram_bot.send_notification(
                f"F&O contract warmup aborted ({trading_day.isoformat()}): Upstox authentication failed (HTTP 401). "
                "Renew token manually and restart."
            )
            raise

    async def _fno_candle_handler(candle: Candle) -> None:
        if shutting_down or not settings.fno_alert_active:
            return
        candle_ts = to_ist(candle.timestamp)
        trading_day = candle_ts.date()
        await _ensure_fno_context_loaded(trading_day)

        inst: Instrument | None = fno_cycle_state["underlyings_by_key"].get(candle.instrument_key)
        if inst is None:
            return
        if fno_scanner.has_option_contracts(inst.instrument_key, trading_day) is False:
            return

        ctx = _fno_market_context(inst)
        if not ctx.get("level_breakout") or not ctx.get("breakout_direction"):
            return
        fut_state = _fno_futures_state(inst)
        fut_oi = fut_state.get("oi")
        prev_oi = fut_state.get("previous_oi")
        if fut_oi is None or prev_oi is None or float(fut_oi) <= float(prev_oi):
            return

        trigger = fno_scanner.try_register_breakout_trigger(
            inst,
            direction=str(ctx["breakout_direction"]),
            candle_closed_at=candle_ts + timedelta(minutes=1),
            now_ist_dt=to_ist(fno_scanner._clock()),
            banned_symbols=runtime_state.get("banned_symbols"),
            fno_enabled=runtime_state.get("fno_enabled"),
        )
        if trigger is None:
            return
        _ensure_fno_worker_started()
        try:
            fno_priority_queue.put_nowait((inst, trigger))
            depth = fno_priority_queue.qsize()
            if depth > pipeline_metrics["fno_priority_max_depth"]:
                pipeline_metrics["fno_priority_max_depth"] = depth
        except asyncio.QueueFull:
            fno_scanner.release_priority_inflight(inst.instrument_key)
            pipeline_metrics["fno_priority_dropped"] += 1
            logger.warning(
                "F&O priority queue full (size=%d); dropped trigger for %s.",
                settings.fno_priority_queue_size,
                inst.trading_symbol,
            )

    async def _fno_poll_job():
        if shutting_down or not settings.option_chain_alert_active:
            return []
        trading_day = to_ist(fno_scanner._clock()).date()
        underlyings = await _refresh_fno_context(trading_day)
        # Prime cached VIX once per minute (never clears shared fno_cycle_state out from under priority worker).
        await _fetch_fno_india_vix()
        ban_status = await _load_ban_status_for_day(trading_day)

        try:
            signals = await fno_scanner.poll_all(
                underlyings,
                banned_symbols=ban_status["banned_symbols"],
                fno_enabled=ban_status["fetched_ok"],
                on_signal=_enqueue_fno_signal,
            )
        except UpstoxAuthenticationError as exc:
            runtime_state["upstox_auth_status"] = "EXPIRED"
            logger.error("F&O poll aborted due to authentication error: %s", redact_secrets(str(exc)))
            await telegram_bot.send_notification(
                f"F&O poll aborted ({trading_day.isoformat()}): Upstox authentication failed (HTTP 401). "
                "Renew token manually and restart."
            )
            raise

        runtime_state["fno_freshness"] = "FRESH"
        return signals

    async def _swing_gap_job() -> None:
        if shutting_down or not settings.swing_alert_active:
            return
        trading_day = _today()
        swing_signals = await repository.get_ungraded_signals(Section.SWING)
        for sig in swing_signals:
            opening_range = aggregator.get_opening_range(sig.instrument_key)
            if opening_range is not None and opening_range.get("trading_day") == trading_day:
                open_price: float | None = float(opening_range["open"])
            else:
                open_price = aggregator.get_latest_price(sig.instrument_key)
            if open_price is not None:
                await swing_scanner.validate_morning_gap(sig, open_price)

    async def _swing_scan_job():
        if shutting_down or not settings.swing_alert_active:
            return []
        trading_day = _today()
        active_eq = await repository.get_active_instruments(segment="NSE_EQ")
        fo_instruments = await repository.get_active_instruments(segment="NSE_FO")
        ban_status = await _load_ban_status_for_day(trading_day)
        fno_eligible = (
            _derive_fno_eligible_symbols(fo_instruments, active_eq, trading_day)
            if ban_status["fetched_ok"]
            else frozenset()
        )
        swing_scan_state["trading_day"] = trading_day
        try:
            signals = await swing_scanner.scan_all(
                active_eq,
                expected_date=trading_day,
                fno_eligible_symbols=fno_eligible,
                banned_symbols=ban_status["banned_symbols"],
                on_signal=_send_signal_once,
            )
        except UpstoxAuthenticationError as exc:
            runtime_state["upstox_auth_status"] = "EXPIRED"
            logger.error("Swing EOD scan aborted due to authentication error: %s", redact_secrets(str(exc)))
            await telegram_bot.send_notification(
                f"Swing EOD scan aborted ({trading_day.isoformat()}): Upstox authentication failed (HTTP 401). "
                "Renew token manually and restart."
            )
            raise
        finally:
            swing_scan_state.pop("trading_day", None)

        summary = swing_scanner.last_scan_summary or {
            "scanned": 0,
            "skipped": 0,
            "signals": len(signals),
        }
        await telegram_bot.send_notification(
            f"Swing EOD scan complete ({trading_day.isoformat()}): "
            f"scanned={summary['scanned']}, skipped={summary['skipped']}, signals={summary['signals']}."
        )
        return signals

    interval_stats: dict[datetime, dict[str, Any]] = {}
    intraday_day_cache: dict[str, Any] = {
        "trading_day": None,
        "instruments": {},
        "baselines": {},
        "prev_futures_oi": {},
        "tod_rvol": {},
    }
    interval_context: dict[str, Any] = {
        "bucket_start": None,
        "nifty_key": None,
        "nearest_by_key": {},
        "nearest_by_symbol": {},
        "next_by_key": {},
        "next_by_symbol": {},
    }
    blocklist_cache: dict[str, Any] = {
        "trading_day": None,
        "mtime": None,
        "checked_mono": 0.0,
        "symbols": None,
        "warned_missing_days": set(),
    }

    def _get_event_blocked_symbols(trading_day: date) -> frozenset[str] | None:
        now_mono = time_mod.monotonic()
        if (
            blocklist_cache["trading_day"] == trading_day
            and (now_mono - float(blocklist_cache["checked_mono"])) < 1.0
        ):
            return blocklist_cache["symbols"]
        path = settings.event_blocklist_path
        try:
            mtime = path.stat().st_mtime_ns
        except OSError:
            blocklist_cache.update(
                {"trading_day": trading_day, "mtime": None, "checked_mono": now_mono, "symbols": None}
            )
            return None
        if blocklist_cache["trading_day"] != trading_day or blocklist_cache["mtime"] != mtime:
            symbols, bl_status = load_event_blocklist_with_status(path, trading_day)
            if (
                bl_status == "missing_date"
                and settings.intraday_gate_event_block != "off"
                and trading_day not in blocklist_cache["warned_missing_days"]
            ):
                blocklist_cache["warned_missing_days"].add(trading_day)
                logger.warning(
                    "Event blocklist %s has no entry for %s (EVENT_BLOCK=%s); treating as unknown (N/A). "
                    "Add '%s': [] if checked with no events; in enforce mode a missing date rejects every signal.",
                    path,
                    trading_day.isoformat(),
                    settings.intraday_gate_event_block,
                    trading_day.isoformat(),
                )
            blocklist_cache.update(
                {"trading_day": trading_day, "mtime": mtime, "checked_mono": now_mono, "symbols": symbols}
            )
        else:
            blocklist_cache["checked_mono"] = now_mono
        return blocklist_cache["symbols"]

    def _clear_intraday_day_cache() -> None:
        intraday_day_cache["trading_day"] = None
        intraday_day_cache["instruments"] = {}
        intraday_day_cache["baselines"] = {}
        intraday_day_cache["prev_futures_oi"] = {}
        intraday_day_cache["tod_rvol"] = {}
        interval_context["bucket_start"] = None

    def _get_intraday_day_cache(trading_day: date) -> dict[str, Any]:
        if intraday_day_cache["trading_day"] != trading_day:
            _clear_intraday_day_cache()
            intraday_day_cache["trading_day"] = trading_day
        return intraday_day_cache

    def _get_interval_stats(bucket_start: datetime) -> dict[str, Any]:
        stats = interval_stats.get(bucket_start)
        if stats is None:
            stats = {
                "evaluated": 0,
                "signals": 0,
                "skipped_by_reason": {},
                "degraded_inputs": {},
                "max_eval_queue_depth": 0,
                "dropped_eval": 0,
                "max_alert_queue_depth": 0,
                "dropped_alert_full": 0,
                "dropped_alert_stale": 0,
                "alert_delays_seconds": [],
            }
            interval_stats[bucket_start] = stats
        return stats

    def _inc_counter(bucket: dict[str, int], key: str) -> None:
        bucket[key] = bucket.get(key, 0) + 1

    def _flush_intraday_summaries(*, before: datetime | None = None) -> None:
        to_flush = sorted(
            ts for ts in interval_stats if before is None or ts < before
        )
        if not to_flush:
            return
        stream_interval = stream_manager.consume_interval_queue_stats()
        for idx, ts in enumerate(to_flush):
            stats = interval_stats.pop(ts)
            skipped_by_reason = dict(sorted(stats["skipped_by_reason"].items()))
            degraded_inputs = dict(sorted(stats["degraded_inputs"].items()))
            total_skipped = sum(skipped_by_reason.values())
            is_latest = idx == len(to_flush) - 1
            stream_max = stream_interval["max_depth"] if is_latest else 0
            stream_dropped = stream_interval["dropped"] if is_latest else 0
            delays = stats["alert_delays_seconds"]
            delay_summary = (
                {
                    "avg": round(sum(delays) / len(delays), 3),
                    "max": round(max(delays), 3),
                }
                if delays
                else None
            )
            max_queue_depth = {
                "stream": stream_max,
                "eval": stats["max_eval_queue_depth"],
                "alert": stats["max_alert_queue_depth"],
            }
            dropped = {
                "stream": stream_dropped,
                "eval": stats["dropped_eval"],
                "alert_full": stats["dropped_alert_full"],
                "alert_stale": stats["dropped_alert_stale"],
            }
            summary_label = (
                f"{settings.intraday_interval_minutes}m"
                if settings.intraday_interval_minutes > 1
                else "15m"
            )
            logger.info(
                "Intraday %s summary (%s): evaluated=%d, skipped=%d, signals=%d, "
                "skipped_by_reason=%s, degraded_inputs=%s, max_queue_depth=%s, "
                "dropped=%s, alert_delay_s=%s.",
                summary_label,
                ts.isoformat(),
                stats["evaluated"],
                total_skipped,
                stats["signals"],
                skipped_by_reason,
                degraded_inputs,
                max_queue_depth,
                dropped,
                delay_summary,
            )

    async def _get_interval_lookup(
        bucket_start: datetime,
        trading_day: date,
    ) -> tuple[str | None, dict[str, Instrument], dict[str, Instrument], dict[str, Instrument], dict[str, Instrument]]:
        if interval_context["bucket_start"] != bucket_start:
            indices = await repository.get_active_instruments(segment="NSE_INDEX")
            nifty_inst = _resolve_benchmark_index(indices)
            fo_instruments = await repository.get_active_instruments(segment="NSE_FO")
            near_and_next = select_near_and_next_futures(fo_instruments, trading_day)
            nearest_by_key: dict[str, Instrument] = {}
            nearest_by_symbol: dict[str, Instrument] = {}
            next_by_key: dict[str, Instrument] = {}
            next_by_symbol: dict[str, Instrument] = {}
            for contracts in near_and_next.values():
                near_fut = contracts[0]
                if near_fut.underlying_key:
                    nearest_by_key.setdefault(near_fut.underlying_key, near_fut)
                if near_fut.underlying_symbol:
                    nearest_by_symbol.setdefault(near_fut.underlying_symbol.strip().upper(), near_fut)
                if len(contracts) >= 2:
                    n_fut = contracts[1]
                    if n_fut.underlying_key:
                        next_by_key.setdefault(n_fut.underlying_key, n_fut)
                    if n_fut.underlying_symbol:
                        next_by_symbol.setdefault(n_fut.underlying_symbol.strip().upper(), n_fut)
            interval_context["bucket_start"] = bucket_start
            interval_context["nifty_key"] = nifty_inst.instrument_key if nifty_inst is not None else None
            interval_context["nearest_by_key"] = nearest_by_key
            interval_context["nearest_by_symbol"] = nearest_by_symbol
            interval_context["next_by_key"] = next_by_key
            interval_context["next_by_symbol"] = next_by_symbol
        return (
            interval_context["nifty_key"],
            interval_context["nearest_by_key"],
            interval_context["nearest_by_symbol"],
            interval_context["next_by_key"],
            interval_context["next_by_symbol"],
        )

    async def _trade_action_handler(candle: Candle) -> None:
        """Evaluate stop-loss / trail advisories for open trades (runs even if intraday is off)."""
        if shutting_down:
            return
        latest_price = aggregator.get_latest_price(candle.instrument_key)
        if latest_price is None:
            return
        summary_bucket = _intraday_summary_bucket(to_ist(candle.timestamp))
        actions = await risk_manager.evaluate_trade_actions({candle.instrument_key: latest_price})
        for action in actions:
            _enqueue_alert("trade_action", action, summary_bucket)

    async def _intraday_bucket_handler(bucket_start: datetime, bucket_end: datetime) -> dict[str, Any]:
        """Evaluate one clock-driven N-minute intraday bucket across all active NSE_EQ instruments."""
        if shutting_down or not settings.intraday_alert_active or settings.intraday_interval_minutes <= 1:
            return {"evaluated": 0, "signals": 0, "elapsed_seconds": 0.0}

        start_mono = time_mod.monotonic()
        bucket_start_ist = to_ist(bucket_start)
        bucket_end_ist = to_ist(bucket_end)
        trading_day = bucket_start_ist.date()
        bucket_end_time = bucket_end_ist.timetz().replace(tzinfo=None)
        or_end_dt = (
            datetime.combine(trading_day, settings.market_open, tzinfo=bucket_start_ist.tzinfo)
            + timedelta(minutes=15)
        )
        or_end_time = or_end_dt.timetz().replace(tzinfo=None)
        pre_or_bucket = bucket_end_time <= or_end_time
        pre_or_mode = settings.intraday_allow_pre_or_signals and pre_or_bucket
        in_emit_window = (
            settings.intraday_start <= bucket_end_time <= settings.intraday_end
            and (
                not settings.intraday_midday_pause_enabled
                or not (settings.midday_start <= bucket_end_time < settings.midday_end)
            )
            and (not pre_or_bucket or pre_or_mode)
        )

        summary_bucket = _intraday_summary_bucket(bucket_start_ist)
        _flush_intraday_summaries(before=summary_bucket)
        stats = _get_interval_stats(summary_bucket)

        day_cache = _get_intraday_day_cache(trading_day)
        inst_cache: dict[str, Instrument] = day_cache["instruments"]
        baseline_cache: dict[str, dict[str, Any] | None] = day_cache["baselines"]
        prev_fut_oi_cache: dict[str, dict[str, Any] | None] = day_cache["prev_futures_oi"]
        tod_rvol_cache: dict[str, dict[str, Any] | None] = day_cache["tod_rvol"]

        active_eq = await repository.get_active_instruments(segment="NSE_EQ")
        for inst in active_eq:
            inst_cache[inst.instrument_key] = inst

        stream_safe = stream_manager.is_intraday_safe()
        if in_emit_window and not stream_safe:
            _inc_counter(stats["skipped_by_reason"], "stale_feed")

        ban_status = await _load_ban_status_for_day(trading_day) if in_emit_window else None
        event_blocked = _get_event_blocked_symbols(trading_day) if in_emit_window else None
        nifty_key, nearest_by_key, nearest_by_symbol, next_by_key, next_by_symbol = (
            await _get_interval_lookup(summary_bucket, trading_day)
            if in_emit_window and stream_safe
            else (None, {}, {}, {}, {})
        )
        recent_1m_limit = settings.intraday_interval_minutes + largest_gate_lookback

        evaluated_count = 0
        signals_emitted = 0
        pending_candidates: list[EvaluatedIntradaySignal] = []

        for inst in active_eq:
            bars = aggregator.get_1m_bars_in_window(inst.instrument_key, bucket_start_ist, bucket_end_ist)
            if not bars:
                continue

            if inst.instrument_key in baseline_cache:
                stored_baseline = baseline_cache[inst.instrument_key]
            else:
                stored_baseline = await repository.get_daily_baseline(inst.instrument_key, trading_day)
                if _is_cacheable_baseline(stored_baseline):
                    baseline_cache[inst.instrument_key] = stored_baseline
            if (
                stored_baseline is None
                or stored_baseline.get("pdh") is None
                or stored_baseline.get("pdl") is None
            ):
                if in_emit_window:
                    _inc_counter(stats["skipped_by_reason"], "missing_baseline")
                continue

            pdh = float(stored_baseline["pdh"])
            pdl = float(stored_baseline["pdl"])
            opening_range = aggregator.get_opening_range(inst.instrument_key)
            has_valid_or = opening_range is not None and opening_range.get("trading_day") == trading_day

            first_bull_ts: datetime | None = None
            first_bear_ts: datetime | None = None
            if not pre_or_bucket and has_valid_or:
                assert opening_range is not None
                orh = float(opening_range["high"])
                orl = float(opening_range["low"])
                # Record first breakouts from every 1m bar in the bucket (including midday pause / pre-start).
                for bar in bars:
                    b_ts = to_ist(bar.timestamp)
                    if b_ts < or_end_dt:
                        continue
                    if bar.close > orh and bar.close > pdh:
                        rec_bull = await repository.record_first_breakout(
                            trading_day, inst.instrument_key, Direction.BULLISH, b_ts
                        )
                        if first_bull_ts is None:
                            first_bull_ts = rec_bull
                    if bar.close < orl and bar.close < pdl:
                        rec_bear = await repository.record_first_breakout(
                            trading_day, inst.instrument_key, Direction.BEARISH, b_ts
                        )
                        if first_bear_ts is None:
                            first_bear_ts = rec_bear

            if not in_emit_window or not stream_safe:
                continue

            if not pre_or_mode and not has_valid_or:
                _inc_counter(stats["skipped_by_reason"], "missing_opening_range")
                continue

            last_bar = bars[-1]
            last_bar_ts = to_ist(last_bar.timestamp)
            session_range = aggregator.get_session_range(inst.instrument_key, trading_day=trading_day)
            baseline = dict(stored_baseline)
            if pre_or_mode:
                resolved_open = float(session_range["open"]) if session_range is not None else float(bars[0].open)
                baseline["today_open"] = resolved_open
            else:
                assert opening_range is not None
                orh = float(opening_range["high"])
                orl = float(opening_range["low"])
                resolved_open = float(opening_range["open"])
                baseline["orh"] = orh
                baseline["orl"] = orl
                baseline["today_open"] = resolved_open

            if (
                ban_status is not None
                and ban_status["fetched_ok"]
                and inst.trading_symbol.strip().upper() in ban_status["banned_symbols"]
            ):
                baseline["is_banned"] = True

            if inst.instrument_key not in tod_rvol_cache:
                tod_rvol_cache[inst.instrument_key] = await repository.get_intraday_volume_baseline(
                    inst.instrument_key, trading_day
                )
            tod_row = tod_rvol_cache[inst.instrument_key]
            minute_key = last_bar_ts.strftime("%H:%M")
            tod_baseline: float | None = None
            if tod_row is not None and tod_row.get("is_complete"):
                tod_baseline = tod_row["cumulative_volume_by_minute"].get(minute_key)
            if tod_baseline is not None:
                baseline["tod_rvol_baseline_volume"] = tod_baseline
            else:
                _inc_counter(stats["degraded_inputs"], "missing_rvol_baseline")
            baseline["cumulative_volume"] = aggregator.get_cumulative_volume(inst.instrument_key, last_bar_ts)

            index_state, idx_issue = await _build_live_index_state(
                nifty_key, trading_day, last_bar_ts, aggregator, repository, baseline_cache=baseline_cache
            )
            if idx_issue is not None:
                _inc_counter(stats["degraded_inputs"], f"index_{idx_issue}")

            sector_state, sec_issue = await _build_live_index_state(
                inst.sector_index_key, trading_day, last_bar_ts, aggregator, repository, baseline_cache=baseline_cache
            )
            if sec_issue is not None:
                _inc_counter(stats["degraded_inputs"], f"sector_{sec_issue}")

            nearest_fut = nearest_by_key.get(inst.instrument_key) or nearest_by_symbol.get(
                inst.trading_symbol.strip().upper()
            )
            next_fut = next_by_key.get(inst.instrument_key) or next_by_symbol.get(
                inst.trading_symbol.strip().upper()
            )
            futures_state, fut_issue = await _build_live_futures_state(
                nearest_fut,
                trading_day,
                last_bar_ts,
                aggregator,
                repository,
                next_fut=next_fut,
                prev_futures_oi_cache=prev_fut_oi_cache,
            )
            if fut_issue is not None:
                _inc_counter(stats["degraded_inputs"], f"futures_{fut_issue}")

            # Select the first 1m bar in the bucket that broke out in the signal direction
            # (or last_bar if the breakout started in an earlier bucket).
            if pre_or_mode:
                last_dir: Direction | None = (
                    Direction.BULLISH if last_bar.close > pdh else (Direction.BEARISH if last_bar.close < pdl else None)
                )
                breakout_bar = last_bar
                if last_dir == Direction.BULLISH:
                    breakout_bar = next((b for b in bars if b.close > pdh), last_bar)
                elif last_dir == Direction.BEARISH:
                    breakout_bar = next((b for b in bars if b.close < pdl), last_bar)
                first_breakout_override: datetime | None = None
            else:
                assert opening_range is not None
                orh = float(opening_range["high"])
                orl = float(opening_range["low"])
                last_dir = (
                    Direction.BULLISH
                    if (last_bar.close > orh and last_bar.close > pdh)
                    else (Direction.BEARISH if (last_bar.close < orl and last_bar.close < pdl) else None)
                )
                breakout_bar = last_bar
                first_breakout_override = None
                if last_dir is not None:
                    persisted_first = first_bull_ts if last_dir == Direction.BULLISH else first_bear_ts
                    first_breakout_override = persisted_first
                    if persisted_first is not None and to_ist(persisted_first) < bucket_start_ist:
                        breakout_bar = last_bar
                    elif last_dir == Direction.BULLISH:
                        breakout_bar = next(
                            (b for b in bars if to_ist(b.timestamp) >= or_end_dt and b.close > orh and b.close > pdh),
                            last_bar,
                        )
                    else:
                        breakout_bar = next(
                            (b for b in bars if to_ist(b.timestamp) >= or_end_dt and b.close < orl and b.close < pdl),
                            last_bar,
                        )

            all_recent = aggregator.get_recent_1m(inst.instrument_key, limit=recent_1m_limit)
            recent_1m_bars = [b for b in all_recent if to_ist(b.timestamp) <= last_bar_ts]
            quote_state = aggregator.get_latest_quote(inst.instrument_key)
            latest_price = aggregator.get_latest_price(inst.instrument_key)
            skip_reasons: list[str] = []
            evaluated = await intraday_scanner.evaluate_candidate(
                instrument=inst,
                candle=last_bar,
                baseline=baseline,
                index_state=index_state,
                sector_state=sector_state,
                futures_state=futures_state,
                recent_1m_bars=recent_1m_bars,
                current_price=latest_price,
                today_open=resolved_open,
                day_low=session_range["low"] if session_range is not None else None,
                day_high=session_range["high"] if session_range is not None else None,
                quote_state=quote_state,
                event_blocked_symbols=event_blocked,
                on_skip=skip_reasons.append,
                alert_ts=bucket_end_ist,
                breakout_candle=breakout_bar,
                pre_or_mode=pre_or_mode,
                record_breakout=False,
                first_breakout_override=first_breakout_override,
            )
            evaluated_count += 1
            stats["evaluated"] += 1
            for reason in skip_reasons:
                _inc_counter(stats["skipped_by_reason"], reason)
            if evaluated is not None:
                pending_candidates.append(evaluated)

        # Rank before enforcing daily/sector caps: (|score|, gates passed, rvol) descending.
        pending_candidates.sort(
            key=lambda item: (-item.rank_key[0], -item.rank_key[1], -item.rank_key[2], item.symbol)
        )
        if pending_candidates and not stream_manager.is_intraday_safe():
            for _ in pending_candidates:
                _inc_counter(stats["skipped_by_reason"], "stale_feed")
        else:
            for cand in pending_candidates:
                cap_skips: list[str] = []
                signal = await intraday_scanner.persist_evaluated_signal(cand, on_skip=cap_skips.append)
                for reason in cap_skips:
                    _inc_counter(stats["skipped_by_reason"], reason)
                if signal is not None:
                    signals_emitted += 1
                    stats["signals"] += 1
                    _enqueue_alert("signal", signal, summary_bucket)

        elapsed_s = time_mod.monotonic() - start_mono
        bucket_age_s = (to_ist(scheduler._clock()) - bucket_end_ist).total_seconds()
        logger.info(
            "Intraday %dm bucket %s-%s processed: evaluated=%d, signals=%d, processing_s=%.3f, bucket_age_s=%.3f.",
            settings.intraday_interval_minutes,
            bucket_start_ist.strftime("%H:%M"),
            bucket_end_ist.strftime("%H:%M"),
            evaluated_count,
            signals_emitted,
            elapsed_s,
            bucket_age_s,
        )
        warn_threshold = 0.75 * settings.intraday_max_alert_age_seconds
        if elapsed_s >= warn_threshold or (in_emit_window and bucket_age_s >= warn_threshold):
            logger.warning(
                "Intraday %dm bucket %s-%s approaching INTRADAY_MAX_ALERT_AGE_SECONDS "
                "(processing_s=%.3f, bucket_age_s=%.3f, max_age_s=%.1f).",
                settings.intraday_interval_minutes,
                bucket_start_ist.strftime("%H:%M"),
                bucket_end_ist.strftime("%H:%M"),
                elapsed_s,
                bucket_age_s,
                settings.intraday_max_alert_age_seconds,
            )
        return {
            "evaluated": evaluated_count,
            "signals": signals_emitted,
            "elapsed_seconds": elapsed_s,
            "bucket_start": bucket_start_ist,
            "bucket_end": bucket_end_ist,
        }

    async def _intraday_candle_handler(candle: Candle):
        if shutting_down or not settings.intraday_alert_active:
            return None
        bucket_start = to_ist(candle.timestamp)
        trading_day = bucket_start.date()
        summary_bucket = _align_15m_start(bucket_start, settings.market_open)
        _flush_intraday_summaries(before=summary_bucket)
        stats = _get_interval_stats(summary_bucket)

        day_cache = _get_intraday_day_cache(trading_day)
        inst_cache: dict[str, Instrument] = day_cache["instruments"]
        baseline_cache: dict[str, dict[str, Any] | None] = day_cache["baselines"]
        prev_fut_oi_cache: dict[str, dict[str, Any] | None] = day_cache["prev_futures_oi"]
        tod_rvol_cache: dict[str, dict[str, Any] | None] = day_cache["tod_rvol"]

        inst = inst_cache.get(candle.instrument_key)
        if inst is None:
            inst = await repository.get_instrument(candle.instrument_key)
            if inst is not None:
                inst_cache[candle.instrument_key] = inst
        if inst is None:
            _inc_counter(stats["skipped_by_reason"], "missing_instrument")
            return None

        latest_price = aggregator.get_latest_price(inst.instrument_key)

        if inst.segment != "NSE_EQ":
            return None

        if inst.instrument_key in baseline_cache:
            stored_baseline = baseline_cache[inst.instrument_key]
        else:
            stored_baseline = await repository.get_daily_baseline(inst.instrument_key, trading_day)
            if _is_cacheable_baseline(stored_baseline):
                baseline_cache[inst.instrument_key] = stored_baseline
        if (
            stored_baseline is None
            or stored_baseline.get("pdh") is None
            or stored_baseline.get("pdl") is None
        ):
            _inc_counter(stats["skipped_by_reason"], "missing_baseline")
            return None

        opening_range = aggregator.get_opening_range(inst.instrument_key)
        if opening_range is None or opening_range.get("trading_day") != trading_day:
            _inc_counter(stats["skipped_by_reason"], "missing_opening_range")
            return None

        if not stream_manager.is_intraday_safe():
            _inc_counter(stats["skipped_by_reason"], "stale_feed")
            return None

        baseline = dict(stored_baseline)
        baseline["orh"] = opening_range["high"]
        baseline["orl"] = opening_range["low"]
        baseline["today_open"] = opening_range["open"]
        # Ban status can change during the day (09:00/09:10 retries), so always refresh it.
        ban_status = await _load_ban_status_for_day(trading_day)
        if ban_status["fetched_ok"] and inst.trading_symbol.strip().upper() in ban_status["banned_symbols"]:
            baseline["is_banned"] = True

        if inst.instrument_key not in tod_rvol_cache:
            tod_rvol_cache[inst.instrument_key] = await repository.get_intraday_volume_baseline(
                inst.instrument_key, trading_day
            )
        tod_row = tod_rvol_cache[inst.instrument_key]
        minute_key = bucket_start.strftime("%H:%M")
        tod_baseline: float | None = None
        if tod_row is not None and tod_row.get("is_complete"):
            tod_baseline = tod_row["cumulative_volume_by_minute"].get(minute_key)
        if tod_baseline is not None:
            baseline["tod_rvol_baseline_volume"] = tod_baseline
        else:
            _inc_counter(stats["degraded_inputs"], "missing_rvol_baseline")
        baseline["cumulative_volume"] = aggregator.get_cumulative_volume(inst.instrument_key, bucket_start)

        nifty_key, nearest_by_key, nearest_by_symbol, next_by_key, next_by_symbol = await _get_interval_lookup(
            summary_bucket, trading_day
        )
        index_state, idx_issue = await _build_live_index_state(
            nifty_key, trading_day, bucket_start, aggregator, repository, baseline_cache=baseline_cache
        )
        if idx_issue is not None:
            _inc_counter(stats["degraded_inputs"], f"index_{idx_issue}")

        sector_state, sec_issue = await _build_live_index_state(
            inst.sector_index_key, trading_day, bucket_start, aggregator, repository, baseline_cache=baseline_cache
        )
        if sec_issue is not None:
            _inc_counter(stats["degraded_inputs"], f"sector_{sec_issue}")

        nearest_fut = nearest_by_key.get(inst.instrument_key) or nearest_by_symbol.get(
            inst.trading_symbol.strip().upper()
        )
        next_fut = next_by_key.get(inst.instrument_key) or next_by_symbol.get(
            inst.trading_symbol.strip().upper()
        )
        futures_state, fut_issue = await _build_live_futures_state(
            nearest_fut,
            trading_day,
            bucket_start,
            aggregator,
            repository,
            next_fut=next_fut,
            prev_futures_oi_cache=prev_fut_oi_cache,
        )
        if fut_issue is not None:
            _inc_counter(stats["degraded_inputs"], f"futures_{fut_issue}")

        recent_1m_limit = max(
            settings.intraday_stop_lookback_minutes,
            settings.intraday_breakout_vol_lookback + 1,
            settings.intraday_vwap_slope_minutes + 1,
            10,
        )
        recent_1m_bars = aggregator.get_recent_1m(inst.instrument_key, limit=recent_1m_limit)
        session_range = aggregator.get_session_range(inst.instrument_key, trading_day=trading_day)
        quote_state = aggregator.get_latest_quote(inst.instrument_key)
        event_blocked = _get_event_blocked_symbols(trading_day)
        skip_reasons: list[str] = []
        signal = await intraday_scanner.evaluate_completed_candle(
            instrument=inst,
            candle=candle,
            baseline=baseline,
            index_state=index_state,
            sector_state=sector_state,
            futures_state=futures_state,
            recent_1m_bars=recent_1m_bars,
            current_price=latest_price,
            today_open=opening_range.get("open"),
            day_low=session_range["low"] if session_range is not None else None,
            day_high=session_range["high"] if session_range is not None else None,
            quote_state=quote_state,
            event_blocked_symbols=event_blocked,
            on_skip=skip_reasons.append,
        )
        stats["evaluated"] += 1
        for reason in skip_reasons:
            _inc_counter(stats["skipped_by_reason"], reason)
        if signal is not None:
            stats["signals"] += 1
            _enqueue_alert("signal", signal, summary_bucket)
        return signal

    async def _restore_state_for_day(trading_day: date) -> dict[str, Any]:
        todays_signals = await repository.get_signals(trading_day)
        existing_ids = {sig.id for sig in todays_signals}
        sent_signal_ids.update(existing_ids)
        telegram_bot._sent_signal_ids.update(existing_ids)

        daily_control = await repository.get_daily_control(trading_day)
        muted_by_section = await repository.get_muted_symbols(trading_day)
        muted_count = sum(len(syms) for syms in muted_by_section.values())
        loss_locked = await risk_manager.is_daily_loss_locked()

        open_trade_keys = await repository.get_open_trade_instrument_keys(include_underlyings=False)
        await _refresh_open_trade_keys_cache()
        if open_trade_keys:
            await stream_manager.subscribe_active_trade_instruments(sorted(open_trade_keys))

        if settings.needs_ban_list:
            ban_status = await _load_ban_status_for_day(trading_day, notify_on_missing=False)
            if not ban_status["fetched_ok"]:
                ban_warning_sent_days.add(trading_day)
            ban_status_label = ban_status["status"]
        else:
            ban_status_label = "DISABLED"
        runtime_state["mute_all"] = bool(daily_control["mute_all"])
        runtime_state["daily_loss_locked"] = bool(loss_locked)
        runtime_state["muted_symbol_count"] = muted_count
        return {
            "sent_alerts": len(existing_ids),
            "muted_symbols": muted_count,
            "mute_all": bool(daily_control["mute_all"]),
            "loss_locked": bool(loss_locked),
            "open_trade_keys": len(open_trade_keys),
            "ban_status": ban_status_label,
        }

    async def _backfill_intraday_for_day(trading_day: date, now_dt: datetime) -> dict[str, Any]:
        if not settings.needs_startup_backfill:
            return {
                "total": 0,
                "bars_seeded": 0,
                "or_rebuilt": 0,
                "breakouts_recorded": 0,
                "failed": 0,
                "auth_expired": False,
                "skipped": "disabled",
            }

        if settings.needs_full_nse_stream:
            universe_config = load_json_settings(PROJECT_ROOT / "settings" / "universe.json")
            streaming_cfg = universe_config.get("streaming") or {}
            max_subscriptions = int(streaming_cfg.get("max_stream_subscriptions", 2000))
            benchmark_name = str(universe_config.get("indices", {}).get("benchmark", "Nifty 50"))

            active_instruments = await repository.get_active_instruments()
            open_trade_keys = await repository.get_open_trade_instrument_keys(include_underlyings=True)
            nifty50_isins = _load_cached_nifty50_isins(cache_dir)
            plan = select_stream_subscriptions(
                active_instruments,
                as_of=trading_day,
                open_trade_keys=open_trade_keys,
                nifty50_isins=nifty50_isins,
                max_subscriptions=max_subscriptions,
                benchmark_name=benchmark_name,
            )
            inst_by_key = {inst.instrument_key: inst for inst in active_instruments}
            target_keys = [
                key
                for key in plan["subscription_keys"]
                if key in inst_by_key and inst_by_key[key].segment in ("NSE_INDEX", "NSE_EQ")
            ]
        else:
            # Expiry-only mode: backfill only today's expiring index keys.
            from scanners.expiry.service import INDEX_SPECS

            inst_by_key = {inst.instrument_key: inst for inst in await repository.get_active_instruments()}
            expiring_today = await expiry_manager.get_expiring_indices(trading_day)
            target_keys = [INDEX_SPECS[sym]["key"] for sym in expiring_today if sym in INDEX_SPECS]

        or_start = datetime.combine(trading_day, settings.market_open, tzinfo=to_ist(now_dt).tzinfo)
        or_end = or_start + timedelta(minutes=15)
        bars_seeded = 0
        or_rebuilt = 0
        breakouts_recorded = 0
        failed = 0
        auth_expired = False
        for key in target_keys:
            if shutting_down:
                break
            try:
                candles = await get_current_day_candles(upstox_client, key, "minutes", 1)
                seeded = aggregator.seed_intraday_candles(
                    key,
                    candles,
                    trading_day=trading_day,
                    now=now_dt,
                )
                bars_seeded += int(seeded["bars_seeded"])
                if seeded["opening_range_built"]:
                    or_rebuilt += 1

                # Rebuild full-day first breakout timestamps across ALL backfilled 1m bars
                # (not just the 120-bar aggregator deque) so pre-restart breakouts cannot re-alert.
                inst_obj = inst_by_key.get(key)
                if settings.intraday_alert_active and inst_obj is not None and inst_obj.segment == "NSE_EQ":
                    opening_range = aggregator.get_opening_range(key)
                    stored_bl = await repository.get_daily_baseline(key, trading_day)
                    if (
                        opening_range is not None
                        and opening_range.get("trading_day") == trading_day
                        and stored_bl is not None
                        and stored_bl.get("pdh") is not None
                        and stored_bl.get("pdl") is not None
                    ):
                        orh = float(opening_range["high"])
                        orl = float(opening_range["low"])
                        pdh = float(stored_bl["pdh"])
                        pdl = float(stored_bl["pdl"])
                        bull_first: datetime | None = None
                        bear_first: datetime | None = None
                        for bar in sorted(candles, key=lambda c: c.timestamp):
                            if bar.interval != "1m":
                                continue
                            bts = to_ist(bar.timestamp)
                            if bts.date() != trading_day or bts < or_end or bts + timedelta(minutes=1) > to_ist(now_dt):
                                continue
                            if bull_first is None and bar.close > orh and bar.close > pdh:
                                bull_first = bts
                            if bear_first is None and bar.close < orl and bar.close < pdl:
                                bear_first = bts
                        if bull_first is not None:
                            await repository.record_first_breakout(trading_day, key, "BULLISH", bull_first)
                            breakouts_recorded += 1
                        if bear_first is not None:
                            await repository.record_first_breakout(trading_day, key, "BEARISH", bear_first)
                            breakouts_recorded += 1
            except UpstoxAuthenticationError as exc:
                auth_expired = True
                runtime_state["upstox_auth_status"] = "EXPIRED"
                logger.error(
                    "Intraday backfill aborted due to authentication error (HTTP 401): %s",
                    redact_secrets(str(exc)),
                )
                break
            except (UpstoxAPIError, DataValidationError) as exc:
                failed += 1
                logger.warning("Intraday backfill failed for %s: %s", key, redact_secrets(str(exc)))

        return {
            "total": len(target_keys),
            "bars_seeded": bars_seeded,
            "or_rebuilt": or_rebuilt,
            "breakouts_recorded": breakouts_recorded,
            "failed": failed,
            "auth_expired": auth_expired,
        }

    async def _readiness_check_job() -> dict[str, Any]:
        trading_day = _today()
        token_expired, _token_warning, days_left = _check_token_status(settings, trading_day)
        premarket_needed = settings.needs_premarket
        ban_list_needed = settings.needs_ban_list
        baselines_needed = settings.needs_daily_baselines
        if premarket_needed:
            pm_sched = await repository.get_job_status(f"PREMARKET_INGESTION:{trading_day.isoformat()}")
            pm_inner = await repository.get_job_status(f"premarket:{trading_day.isoformat()}")
            premarket_status = pm_sched or pm_inner or str(runtime_state.get("premarket_status") or "MISSING")
        else:
            premarket_status = "DISABLED"
        ban_status = (
            await repository.get_fno_ban_status(trading_day)
            if ban_list_needed
            else {"status": "DISABLED", "fetched_ok": False, "count": 0}
        )
        baseline_count = await repository.count_daily_baselines(trading_day) if baselines_needed else 0
        stream_connected = stream_manager.is_connected()
        stream_needed = settings.needs_full_nse_stream or await _has_open_positions()
        if not stream_needed and settings.swing_alert_active:
            stream_needed = bool(await repository.get_ungraded_signals(Section.SWING))
        if not stream_needed and settings.expiry_active:
            stream_needed = bool(await expiry_manager.get_expiring_indices(trading_day))
        modes = gate_modes_from_settings(settings)
        active_config = {
            "max_day": settings.intraday_max_signals_per_day,
            "max_sector_dir": settings.intraday_max_signals_per_sector_direction,
            "max_pos": int(settings.intraday_max_position_value_inr),
            "risk": int(settings.intraday_risk_inr),
            "gates_enforce": sum(1 for m in modes.values() if m == "enforce"),
            "gates_shadow": sum(1 for m in modes.values() if m == "shadow"),
            "gates_off": sum(1 for m in modes.values() if m == "off"),
            "fno_max_lot_risk": int(settings.fno_max_lot_risk_inr),
            "expiry_enabled": settings.expiry_active,
            "expiry_shadow": settings.expiry_effective_shadow,
        }
        message = format_readiness_message(
            trading_day=trading_day,
            token_days_left=days_left,
            token_expired=token_expired,
            premarket_status=premarket_status,
            ban_status=ban_status,
            baseline_count=baseline_count,
            stream_connected=stream_connected,
            version=str(runtime_state.get("version") or "unknown"),
            active_config=active_config,
            premarket_needed=premarket_needed,
            ban_list_needed=ban_list_needed,
            baselines_needed=baselines_needed,
            stream_needed=stream_needed,
            sections=settings.section_states(),
            expiry_shadow=settings.expiry_effective_shadow,
        )
        logger.info(message.replace("\n", " | "))
        await telegram_bot.send_notification(message)
        return {
            "trading_day": trading_day.isoformat(),
            "token_days_left": days_left,
            "premarket_status": premarket_status,
            "ban_list_status": ban_status["status"],
            "baseline_count": baseline_count,
            "stream_connected": stream_connected,
            "sections": settings.section_states(),
            "message": message,
        }

    async def _daily_backup_job() -> dict[str, Any]:
        trading_day = _today()
        result = await backup_database(
            database,
            backup_dir=settings.backup_dir,  # type: ignore[arg-type]
            trading_day=trading_day,
            keep=settings.backup_retention_count,
            min_free_disk_mb=settings.min_free_disk_mb,
        )
        logger.info(
            "SQLite backup complete (%s): size=%.1fKB, integrity=%s, retained=%d, free_disk=%.1fMB.",
            result["backup_name"],
            result["size_kb"],
            result["integrity"],
            result["retained_count"],
            result["free_disk_mb"],
        )
        if result["low_disk_warning"]:
            await telegram_bot.send_notification(
                f"WARNING: Low free disk space after backup ({result['backup_name']}): "
                f"{result['free_disk_mb']:.1f} MB free (threshold {result['min_free_disk_mb']:.1f} MB)."
            )
        return result

    async def _ban_retry_job(target_day: date | None = None) -> dict[str, Any]:
        if not settings.needs_ban_list:
            return {"retried": False, "fetched_ok": False, "disabled": True}
        eff_day = target_day or _today()
        result = await retry_fno_ban_list(
            repository,
            telegram_bot.send_notification,
            trading_date=eff_day,
            cache_dir=cache_dir,
        )
        if result.get("fetched_ok"):
            runtime_state["fno_enabled"] = True
            runtime_state["banned_symbols"] = set(result.get("banned_symbols") or ())
        return result

    async def _recover_on_startup() -> dict[str, Any]:
        state_path = _process_state_path(settings)
        prior_state = _load_process_state(state_path)
        was_crash = bool(prior_state.get("running"))
        now_dt = to_ist(scheduler._clock())
        suppress_crash_alert = False
        last_alert_raw = prior_state.get("last_crash_alert_at")
        if was_crash and isinstance(last_alert_raw, str) and last_alert_raw.strip():
            try:
                last_alert_dt = to_ist(datetime.fromisoformat(last_alert_raw))
                if (now_dt - last_alert_dt).total_seconds() < settings.crash_alert_cooldown_seconds:
                    suppress_crash_alert = True
            except (ValueError, DataValidationError):
                pass

        def _record_crash_alert(alert_ts: datetime) -> None:
            latest = _load_process_state(state_path)
            latest["last_crash_alert_at"] = to_ist(alert_ts).isoformat()
            _write_process_state(state_path, latest)

        return await run_startup_recovery(
            settings=settings,
            repository=repository,
            scheduler=scheduler,
            telegram_bot=telegram_bot,
            restore_state_fn=_restore_state_for_day,
            backfill_fn=_backfill_intraday_for_day,
            clock=lambda: scheduler._clock(),
            holiday_checker=scheduler.is_holiday,
            ban_retry_fn=_ban_retry_job if settings.needs_ban_list else None,
            was_crash=was_crash,
            suppress_crash_alert=suppress_crash_alert,
            on_crash_alert_sent=_record_crash_alert,
        )

    async def _top_opportunities_job() -> dict[str, Any]:
        if shutting_down or not settings.intraday_alert_active:
            return {"has_new_signals": False, "items": []}
        now_dt = to_ist(scheduler._clock())
        report = await build_top_opportunities_report(
            trading_day=now_dt.date(),
            now_dt=now_dt,
            settings=settings,
            repository=repository,
            price_provider=aggregator.get_latest_price,
            only_if_new=True,
        )
        if report["has_new_signals"] and report["items"]:
            await telegram_bot.send_top_opportunities(report)
        return report

    scheduler = ScannerScheduler(
        settings,
        database,
        repository,
        premarket_job=_premarket_job if settings.needs_premarket else None,
        ban_retry_job=_ban_retry_job if settings.needs_ban_list else None,
        start_stream_job=_start_stream_job,
        stop_stream_job=_stop_stream_job,
        fno_contract_warmup_job=_fno_contract_warmup_job if settings.needs_fno_warmup else None,
        fno_poll_job=_fno_poll_job if settings.option_chain_alert_active else None,
        fno_candle_handler=_fno_candle_handler if settings.fno_alert_active else None,
        swing_gap_job=_swing_gap_job if settings.swing_alert_active else None,
        swing_scan_job=_swing_scan_job if settings.swing_alert_active else None,
        readiness_check_job=_readiness_check_job,
        backup_job=_daily_backup_job,
        top_opportunities_job=_top_opportunities_job if settings.intraday_alert_active else None,
        intraday_candle_handler=(
            _intraday_candle_handler
            if (settings.intraday_alert_active and settings.intraday_interval_minutes == 1)
            else None
        ),
        intraday_bucket_handler=(
            _intraday_bucket_handler
            if (settings.intraday_alert_active and settings.intraday_interval_minutes > 1)
            else None
        ),
        trade_action_handler=_trade_action_handler,
        has_open_positions_checker=_has_open_positions,
        stream_needed_for_open_positions=bool(open_trade_keys_cache or open_expiry_keys_initial),
        grader=grader,
        telegram_bot=telegram_bot,
        cache_dir=cache_dir,
    )
    scheduler.configure()
    scheduler_ref["scheduler"] = scheduler

    expiry_manager = ExpiryManager(
        settings,
        expiry_repo,
        repository,
        aggregator,
        rest_client=upstox_client,
        stream_manager=stream_manager,
        india_vix_provider=_fetch_fno_india_vix,
        send_recommendation=telegram_bot.send_expiry_recommendation,
        send_status=telegram_bot.send_expiry_status,
        send_alert=telegram_bot.send_notification,
        clock=lambda: scheduler._clock(),
    )
    telegram_bot._expiry_manager = expiry_manager

    preopen_service = (
        PreopenService(
            settings,
            upstox_client,
            send_digest=telegram_bot.send_preopen_digest,
            banned_symbols_provider=lambda: (
                frozenset(runtime_state["banned_symbols"])
                if runtime_state.get("fno_enabled")
                else None
            ),
            cache_dir=cache_dir,
            clock=lambda: scheduler._clock(),
        )
        if settings.preopen_active
        else None
    )

    return ApplicationContext(
        settings=settings,
        database=database,
        repository=repository,
        upstox_client=upstox_client,
        telegram_bot=telegram_bot,
        aggregator=aggregator,
        stream_manager=stream_manager,
        scheduler=scheduler,
        intraday_scanner=intraday_scanner,
        swing_scanner=swing_scanner,
        fno_scanner=fno_scanner,
        grader=grader,
        expiry_manager=expiry_manager,
        preopen_service=preopen_service,
        eval_queue=eval_queue,
        fno_priority_queue=fno_priority_queue,
        alert_queue=alert_queue,
        drain_pipeline=_drain_pipeline,
        get_pipeline_stats=_get_pipeline_stats,
        recover_on_startup=_recover_on_startup,
        _flush_intraday_summaries=_flush_intraday_summaries,
        _stop_workers=_stop_workers,
    )


async def _shutdown_application(
    ctx: ApplicationContext,
    *,
    send_notice: bool = True,
    clean_exit: bool = True,
) -> None:
    """Execute the deterministic shutdown sequence without leaving open resources."""
    # 1-3. Stop APScheduler and wait for any running jobs.
    try:
        await ctx.scheduler.shutdown()
    except Exception as exc:
        logger.error("Error shutting down scheduler: %s", redact_secrets(str(exc)))

    if ctx.expiry_manager is not None:
        try:
            await ctx.expiry_manager.stop()
        except Exception as exc:
            logger.error("Error stopping expiry manager: %s", redact_secrets(str(exc)))

    if ctx.preopen_service is not None:
        try:
            await ctx.preopen_service.stop()
        except Exception as exc:
            logger.error("Error stopping pre-open service: %s", redact_secrets(str(exc)))

    # 4. Disconnect MarketDataStreamerV3 and stop pipeline workers.
    try:
        await ctx.stream_manager.stop()
    except Exception as exc:
        logger.error("Error stopping stream manager: %s", redact_secrets(str(exc)))

    if ctx._stop_workers is not None:
        try:
            await ctx._stop_workers()
        except Exception as exc:
            logger.error("Error stopping pipeline workers: %s", redact_secrets(str(exc)))

    if ctx._flush_intraday_summaries is not None:
        try:
            ctx._flush_intraday_summaries()
        except Exception as exc:
            logger.error("Error flushing intraday summaries: %s", redact_secrets(str(exc)))

    # 5. Send optional Telegram shutdown notification.
    if send_notice:
        try:
            await ctx.telegram_bot.send_notification("market-scanner shutting down gracefully.")
        except Exception as exc:
            logger.error("Error sending shutdown notification: %s", redact_secrets(str(exc)))

    # 6-8. Stop Telegram polling, stop, and shut down Application.
    try:
        await ctx.telegram_bot.stop()
    except Exception as exc:
        logger.error("Error stopping Telegram bot: %s", redact_secrets(str(exc)))

    # 9. Close Upstox REST client.
    try:
        await ctx.upstox_client.close()
    except Exception as exc:
        logger.error("Error closing Upstox REST client: %s", redact_secrets(str(exc)))

    # 10-11. Checkpoint SQLite WAL and close SQLite connection.
    try:
        await ctx.database.checkpoint()
    except Exception as exc:
        logger.error("Error checkpointing SQLite WAL: %s", redact_secrets(str(exc)))
    try:
        await ctx.database.close()
    except Exception as exc:
        logger.error("Error closing SQLite database: %s", redact_secrets(str(exc)))

    # 12. Flush logging handlers & mark clean shutdown only on normal exit.
    if clean_exit:
        state_path = _process_state_path(ctx.settings)
        _write_process_state(
            state_path,
            {
                "running": False,
                "pid": os.getpid(),
                "last_crash_alert_at": None,
                "clean_shutdown_at": now_ist().isoformat(),
            },
        )
    _flush_log_handlers()


async def run_application(
    settings: Settings | None = None,
    *,
    shutdown_event: asyncio.Event | None = None,
    context_builder: Callable[[Settings], Awaitable[ApplicationContext]] | None = None,
) -> None:
    """Start, run, and gracefully tear down the scanner on a single asyncio event loop."""
    resolved_settings = settings or load_settings()
    configure_logging(resolved_settings.log_path, resolved_settings.log_level)

    event = shutdown_event or asyncio.Event()
    loop = asyncio.get_running_loop()
    prev_handlers = _register_signal_handlers(loop, event)

    builder = context_builder or build_application
    ctx: ApplicationContext | None = None
    fatal_error = False
    try:
        ctx = await builder(resolved_settings)
        await ctx.telegram_bot.start()
        ctx.scheduler.start()
        if ctx.expiry_manager is not None:
            if resolved_settings.expiry_active:
                ctx.expiry_manager.start()
            elif hasattr(ctx.expiry_manager, "has_open_positions") and await ctx.expiry_manager.has_open_positions():
                logger.warning(
                    "Expiry alerts are disabled, but open expiry positions exist; "
                    "starting ExpiryManager in monitor-only mode (no new scans or recommendations)."
                )
                ctx.expiry_manager.start(monitor_only=True)
        if ctx.preopen_service is not None:
            ctx.preopen_service.start()
        if ctx.recover_on_startup is not None:
            await ctx.recover_on_startup()
            state_path = _process_state_path(resolved_settings)
            marker = _load_process_state(state_path)
            marker.update({"running": True, "pid": os.getpid(), "started_at": now_ist().isoformat()})
            _write_process_state(state_path, marker)
        else:
            await ctx.telegram_bot.send_notification(
                "market-scanner online and ready (manual Kite execution only)."
            )
        await event.wait()
    except Exception as exc:
        fatal_error = True
        logger.exception("Fatal runtime error in market-scanner: %s", redact_secrets(str(exc)))
        raise
    finally:
        _restore_signal_handlers(prev_handlers)
        if ctx is not None:
            await _shutdown_application(ctx, send_notice=True, clean_exit=not fatal_error)
        else:
            _flush_log_handlers()


def main() -> None:
    """Application entry point — calls asyncio.run exactly once."""
    asyncio.run(run_application())


if __name__ == "__main__":
    main()
