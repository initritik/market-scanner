"""Dynamic Nifty 50 constituent refresh and target universe construction."""

from __future__ import annotations

import csv
import dataclasses
import io
import json
import logging
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any

import httpx

from common.clock import current_trading_date
from common.errors import DataValidationError, UpstoxAPIError
from common.models import Instrument
from storage.repositories import ScannerRepository
from upstox.instruments import select_near_and_next_futures, select_nearest_futures

logger = logging.getLogger(__name__)

_DEFAULT_BENCHMARK = "Nifty 50"
_DEFAULT_CORE_SECTOR_INDICES: tuple[str, ...] = ("Nifty Bank", "Nifty IT", "Nifty Auto")
_DEFAULT_MAX_SUBSCRIPTIONS = 2000
_REQUIRED_CSV_COLUMNS: tuple[str, ...] = ("Symbol", "Industry", "ISIN Code")


def _looks_like_html(text: str, content_type: str = "") -> bool:
    if "text/html" in content_type.lower():
        return True
    prefix = text.lstrip()[:64].lower()
    return prefix.startswith(("<html", "<!doctype html", "<!doctype", "<head", "<body"))


def _parse_constituents_csv(csv_text: str, source_label: str) -> list[dict[str, str]]:
    if _looks_like_html(csv_text):
        raise DataValidationError(f"{source_label} returned HTML instead of CSV.")

    reader = csv.DictReader(io.StringIO(csv_text.lstrip("\ufeff")))
    if not reader.fieldnames:
        raise DataValidationError(f"{source_label} is missing CSV header row.")

    normalized_headers = {name.strip() for name in reader.fieldnames if name}
    missing = [col for col in _REQUIRED_CSV_COLUMNS if col not in normalized_headers]
    if missing:
        raise DataValidationError(
            f"{source_label} is missing required CSV columns: {', '.join(missing)}."
        )

    constituents: list[dict[str, str]] = []
    seen_isins: set[str] = set()
    for row in reader:
        cleaned = {k.strip(): (v.strip() if isinstance(v, str) else "") for k, v in row.items() if k}
        symbol = cleaned.get("Symbol", "").upper()
        industry = cleaned.get("Industry", "")
        isin = cleaned.get("ISIN Code", "").upper()

        if not symbol or not isin:
            raise DataValidationError(f"Malformed constituent row in {source_label}: missing Symbol or ISIN Code.")
        if isin in seen_isins:
            continue
        seen_isins.add(isin)
        constituents.append({"symbol": symbol, "industry": industry, "isin": isin})

    if not constituents:
        raise DataValidationError(f"{source_label} contained no constituent rows.")
    return constituents


def _load_recent_cache(
    cache_path: Path,
    max_cache_age_hours: float,
    now_utc: datetime,
) -> list[dict[str, str]]:
    if not cache_path.is_file():
        raise DataValidationError("Failed to fetch Nifty 50 CSV and no cached copy exists.")

    modified_at = datetime.fromtimestamp(cache_path.stat().st_mtime, tz=timezone.utc)
    age_hours = (now_utc - modified_at).total_seconds() / 3600.0
    if age_hours > max_cache_age_hours:
        raise DataValidationError(
            f"Cached Nifty 50 CSV is stale ({age_hours:.1f}h old; max allowed {max_cache_age_hours:.1f}h)."
        )

    cached_text = cache_path.read_text(encoding="utf-8")
    constituents = _parse_constituents_csv(cached_text, str(cache_path))
    logger.warning(
        "Using recent cached Nifty 50 CSV (%s, age %.1fh) after remote fetch failure.",
        cache_path.name,
        age_hours,
    )
    return constituents


async def refresh_index_constituents_csv(
    url: str,
    *,
    label: str = "NSE index CSV",
    cache_path: Path | None = None,
    max_cache_age_hours: float = 24.0,
    transport: httpx.AsyncBaseTransport | None = None,
    timeout_seconds: float = 20.0,
    now: datetime | None = None,
) -> list[dict[str, str]]:
    """Fetch an NSE index constituents CSV with bounded-age verified cache fallback."""
    if not isinstance(url, str) or not url.strip():
        raise DataValidationError(f"{label} URL must be a non-empty string.")
    if max_cache_age_hours < 0:
        raise DataValidationError("max_cache_age_hours cannot be negative.")

    now_utc = now.astimezone(timezone.utc) if now and now.tzinfo else datetime.now(tz=timezone.utc)
    headers = {
        "Accept": "text/csv,text/plain;q=0.9,*/*;q=0.8",
        "User-Agent": "market-scanner/1.0",
    }

    try:
        async with httpx.AsyncClient(
            timeout=httpx.Timeout(timeout_seconds),
            follow_redirects=True,
            headers=headers,
            transport=transport,
        ) as client:
            response = await client.get(url.strip())
        if not (200 <= response.status_code < 300):
            raise UpstoxAPIError(f"{label} download failed with HTTP {response.status_code}.")
        if _looks_like_html(response.text, response.headers.get("Content-Type", "")):
            raise DataValidationError(f"{label} endpoint returned HTML instead of CSV.")
        constituents = _parse_constituents_csv(response.text, url)
    except (httpx.TimeoutException, httpx.TransportError, UpstoxAPIError, DataValidationError) as exc:
        if cache_path is None:
            raise
        logger.warning("%s refresh failed (%s); attempting recent verified cache.", label, exc)
        return _load_recent_cache(Path(cache_path), max_cache_age_hours, now_utc)

    if cache_path is not None:
        dest = Path(cache_path)
        dest.parent.mkdir(parents=True, exist_ok=True)
        tmp = dest.with_suffix(f"{dest.suffix}.tmp")
        tmp.write_text(response.text, encoding="utf-8")
        tmp.replace(dest)

    return constituents


async def refresh_nifty50_constituents(
    url: str,
    *,
    cache_path: Path | None = None,
    max_cache_age_hours: float = 24.0,
    transport: httpx.AsyncBaseTransport | None = None,
    timeout_seconds: float = 20.0,
    now: datetime | None = None,
) -> list[dict[str, str]]:
    """Fetch Nifty 50 constituents CSV with bounded-age verified cache fallback."""
    return await refresh_index_constituents_csv(
        url,
        label="Nifty 50 CSV",
        cache_path=cache_path,
        max_cache_age_hours=max_cache_age_hours,
        transport=transport,
        timeout_seconds=timeout_seconds,
        now=now,
    )


async def refresh_nifty500_constituents(
    url: str,
    *,
    cache_path: Path | None = None,
    max_cache_age_hours: float = 24.0,
    transport: httpx.AsyncBaseTransport | None = None,
    timeout_seconds: float = 20.0,
    now: datetime | None = None,
) -> list[dict[str, str]]:
    """Fetch Nifty 500 constituents CSV for official NSE industry/sector classification."""
    return await refresh_index_constituents_csv(
        url,
        label="Nifty 500 CSV",
        cache_path=cache_path,
        max_cache_age_hours=max_cache_age_hours,
        transport=transport,
        timeout_seconds=timeout_seconds,
        now=now,
    )


def load_json_settings(path: Path) -> dict[str, Any]:
    """Load a JSON settings file and validate top-level object structure."""
    data = json.loads(Path(path).read_text(encoding="utf-8"))
    if not isinstance(data, dict):
        raise DataValidationError(f"Expected JSON object in {path}.")
    return data


def _resolve_index_instrument(
    target_name: str | None,
    index_by_name: dict[str, Instrument],
    index_aliases: dict[str, str],
) -> Instrument | None:
    """Resolve an index name against Upstox NSE_INDEX records with alias support."""
    if not isinstance(target_name, str) or not target_name.strip():
        return None
    norm = target_name.strip().casefold()
    matched = index_by_name.get(norm)
    if matched is not None:
        return matched
    aliased = index_aliases.get(norm)
    if aliased:
        return index_by_name.get(aliased.strip().casefold())
    return None


def _resolve_sector(
    symbol: str,
    industry: str | None,
    industry_map: dict[str, str],
    symbol_overrides: dict[str, str],
    index_by_name: dict[str, Instrument],
    index_aliases: dict[str, str],
) -> tuple[str, str | None, str | None]:
    """Return ``(sector_label, sector_index_name, sector_index_key)``."""
    upper_symbol = symbol.strip().upper()
    target_index_name = symbol_overrides.get(upper_symbol)
    if target_index_name is None and industry:
        target_index_name = industry_map.get(industry.strip())

    if not target_index_name:
        return "UNKNOWN", None, None

    matched_index = _resolve_index_instrument(target_index_name, index_by_name, index_aliases)
    sector_index_key = matched_index.instrument_key if matched_index is not None else None
    return target_index_name, target_index_name, sector_index_key


def _match_future_for_equity(
    eq: Instrument,
    nearest_by_key: dict[str, Instrument],
    nearest_by_symbol: dict[str, Instrument],
) -> Instrument | None:
    matched = nearest_by_key.get(eq.instrument_key)
    if matched is not None:
        return matched
    return nearest_by_symbol.get(eq.trading_symbol.strip().upper())


def select_stream_subscriptions(
    instruments: list[Instrument],
    *,
    as_of: date,
    open_trade_keys: set[str] | frozenset[str] = frozenset(),
    nifty50_isins: set[str] | frozenset[str] = frozenset(),
    max_subscriptions: int = _DEFAULT_MAX_SUBSCRIPTIONS,
    benchmark_name: str = _DEFAULT_BENCHMARK,
) -> dict[str, Any]:
    """Select bounded WebSocket subscription keys (never the full option chain).

    Fixed priority:
    1. Open trade legs (option/future/equity keys of OPEN trades)
    2. Active NSE_INDEX instruments (benchmark first)
    3. Nifty 50 equities, each paired immediately with its nearest unexpired future
    4. Remaining active equities paired with their nearest unexpired futures, then orphan futures
    """
    if max_subscriptions <= 0:
        raise DataValidationError("max_subscriptions must be greater than zero.")

    norm_benchmark = benchmark_name.strip().casefold()
    norm_nifty_isins = {i.strip().upper() for i in nifty50_isins if isinstance(i, str) and i.strip()}
    active_by_key: dict[str, Instrument] = {}
    for inst in instruments:
        if inst.active and inst.instrument_key not in active_by_key:
            active_by_key[inst.instrument_key] = inst
    active_instruments = list(active_by_key.values())

    indices = sorted(
        (i for i in active_instruments if i.segment == "NSE_INDEX" and i.instrument_type == "INDEX"),
        key=lambda i: (
            0
            if (i.name.strip().casefold() == norm_benchmark or i.trading_symbol.strip().casefold() == norm_benchmark)
            else 1,
            i.instrument_key,
        ),
    )
    equities = [i for i in active_instruments if i.segment == "NSE_EQ" and i.instrument_type == "EQ"]
    nearest_futures = select_nearest_futures(active_instruments, as_of)
    near_and_next = select_near_and_next_futures(active_instruments, as_of)
    next_futures = sorted(
        (contracts[1] for contracts in near_and_next.values() if len(contracts) >= 2),
        key=lambda item: (item.underlying_symbol or item.underlying_key or "", item.expiry_date or as_of, item.instrument_key),
    )

    nearest_by_key: dict[str, Instrument] = {}
    nearest_by_symbol: dict[str, Instrument] = {}
    for fut in nearest_futures:
        if fut.underlying_key:
            nearest_by_key.setdefault(fut.underlying_key, fut)
        if fut.underlying_symbol:
            nearest_by_symbol.setdefault(fut.underlying_symbol.strip().upper(), fut)

    nifty_equities = sorted(
        (eq for eq in equities if eq.isin and eq.isin.strip().upper() in norm_nifty_isins),
        key=lambda i: i.instrument_key,
    )
    nifty_eq_keys = {eq.instrument_key for eq in nifty_equities}
    other_equities = sorted(
        (eq for eq in equities if eq.instrument_key not in nifty_eq_keys),
        key=lambda i: (i.trading_symbol.strip().upper(), i.instrument_key),
    )

    # Ordered unique candidate stream entries: (instrument_key, category).
    candidates: list[tuple[str, str]] = []
    queued: set[str] = set()

    def _queue(key: str, category: str) -> None:
        cleaned = key.strip() if isinstance(key, str) else ""
        if cleaned and cleaned not in queued:
            queued.add(cleaned)
            candidates.append((cleaned, category))

    for trade_key in sorted(open_trade_keys):
        _queue(trade_key, "open_trade_legs")

    for idx_inst in indices:
        _queue(idx_inst.instrument_key, "indices")
        idx_fut = nearest_by_key.get(idx_inst.instrument_key)
        if idx_fut is not None:
            _queue(idx_fut.instrument_key, "futures")

    for eq_group in (nifty_equities, other_equities):
        for eq in eq_group:
            _queue(eq.instrument_key, "equities")
            fut = _match_future_for_equity(eq, nearest_by_key, nearest_by_symbol)
            if fut is not None:
                _queue(fut.instrument_key, "futures")

    for fut in nearest_futures:
        _queue(fut.instrument_key, "futures")

    # Priority 5: next-month futures for combined (near + next) OI roll continuity.
    # Placed after all indices, equities, and near-month futures so tight caps never drop them.
    for next_fut in next_futures:
        _queue(next_fut.instrument_key, "next_futures")

    selected: list[str] = []
    dropped: list[str] = []
    counts = {
        "open_trade_legs": 0,
        "indices": 0,
        "equities": 0,
        "futures": 0,
        "next_futures": 0,
    }
    dropped_open_trade_legs: list[str] = []

    for key, category in candidates:
        if len(selected) < max_subscriptions:
            selected.append(key)
            if category == "next_futures":
                counts["futures"] += 1
                counts["next_futures"] += 1
            else:
                counts[category] += 1
        else:
            dropped.append(key)
            if category == "open_trade_legs":
                dropped_open_trade_legs.append(key)

    return {
        "subscription_keys": selected,
        "dropped_keys": dropped,
        "dropped_open_trade_legs": dropped_open_trade_legs,
        "truncated": bool(dropped),
        "counts": {
            **counts,
            "total": len(selected),
            "dropped": len(dropped),
        },
    }


def build_target_universe(
    instruments: list[Instrument],
    nifty50_constituents: list[dict[str, str]],
    sector_map: dict[str, Any],
    *,
    industry_constituents: list[dict[str, str]] | None = None,
    universe_config: dict[str, Any] | None = None,
    max_subscriptions: int | None = None,
    as_of: date | None = None,
    sector_fallback_to_benchmark: bool = True,
) -> dict[str, Any]:
    """Build the deduplicated target universe bounded by max_subscriptions."""
    effective_date = as_of or current_trading_date()

    # Deduplicate and exclude inactive/suspended instruments.
    active_by_key: dict[str, Instrument] = {}
    for inst in instruments:
        if not inst.active:
            continue
        if inst.instrument_key not in active_by_key:
            active_by_key[inst.instrument_key] = inst
    active_instruments = list(active_by_key.values())

    # Resolve configured subscription cap.
    configured_max = max_subscriptions
    if configured_max is None and universe_config is not None:
        streaming_cfg = universe_config.get("streaming")
        if isinstance(streaming_cfg, dict) and streaming_cfg.get("max_stream_subscriptions") is not None:
            configured_max = int(streaming_cfg["max_stream_subscriptions"])
    if configured_max is None:
        configured_max = _DEFAULT_MAX_SUBSCRIPTIONS
    if configured_max <= 0:
        raise DataValidationError("max_subscriptions must be greater than zero.")

    # Index lookup maps (active NSE_INDEX instruments from BOD file).
    index_by_name: dict[str, Instrument] = {}
    eq_by_isin: dict[str, Instrument] = {}
    eq_by_key: dict[str, Instrument] = {}
    eq_by_symbol: dict[str, Instrument] = {}
    option_underlyings: set[str] = set()

    for inst in active_instruments:
        if inst.segment == "NSE_INDEX" and inst.instrument_type == "INDEX":
            index_by_name.setdefault(inst.name.strip().casefold(), inst)
            index_by_name.setdefault(inst.trading_symbol.strip().casefold(), inst)
        elif inst.segment == "NSE_EQ" and inst.instrument_type == "EQ":
            eq_by_key[inst.instrument_key] = inst
            eq_by_symbol.setdefault(inst.trading_symbol.strip().upper(), inst)
            if inst.isin:
                eq_by_isin.setdefault(inst.isin.strip().upper(), inst)
        elif inst.segment == "NSE_FO" and inst.instrument_type in ("CE", "PE"):
            if inst.underlying_key:
                option_underlyings.add(inst.underlying_key)

    # Sector mapping configuration (case-normalized symbol overrides).
    raw_industry_map = sector_map.get("industry_to_sector_index", {})
    industry_map: dict[str, str] = {
        str(k).strip(): str(v).strip()
        for k, v in raw_industry_map.items()
        if isinstance(v, str) and v.strip()
    }
    raw_overrides = sector_map.get("fno_symbol_overrides", {})
    symbol_overrides: dict[str, str] = {
        str(k).strip().upper(): str(v).strip()
        for k, v in raw_overrides.items()
        if isinstance(v, str) and v.strip()
    }

    # Resolve Nifty 50, India VIX, and sector index instruments from actual BOD records (with aliases).
    indices_cfg = (universe_config or {}).get("indices", {}) if isinstance(universe_config, dict) else {}
    benchmark_name = str(indices_cfg.get("benchmark", _DEFAULT_BENCHMARK))
    india_vix_name = indices_cfg.get("india_vix")
    core_sectors = list(indices_cfg.get("core_sector_indices", _DEFAULT_CORE_SECTOR_INDICES))
    additional_sectors = list(indices_cfg.get("additional_sector_indices", []))

    index_aliases: dict[str, str] = {}
    for alias_source in (
        indices_cfg.get("index_aliases") if isinstance(indices_cfg, dict) else None,
        sector_map.get("index_aliases"),
    ):
        if isinstance(alias_source, dict):
            for k, v in alias_source.items():
                if isinstance(k, str) and isinstance(v, str) and k.strip() and v.strip():
                    index_aliases[k.strip().casefold()] = v.strip()

    desired_index_names = [
        benchmark_name,
        *([india_vix_name] if isinstance(india_vix_name, str) and india_vix_name.strip() else []),
        *core_sectors,
        *additional_sectors,
    ]
    index_instruments_by_key: dict[str, Instrument] = {}
    unresolved_indices: list[str] = []
    seen_unresolved: set[str] = set()
    for name in desired_index_names:
        if not isinstance(name, str) or not name.strip():
            continue
        matched = _resolve_index_instrument(name, index_by_name, index_aliases)
        if matched is not None:
            index_instruments_by_key.setdefault(matched.instrument_key, matched)
        elif name.strip().casefold() not in seen_unresolved:
            seen_unresolved.add(name.strip().casefold())
            unresolved_indices.append(name.strip())
            logger.warning("Configured index '%s' from universe.json did not resolve in Upstox master.", name)

    for map_label, mapping_dict in (
        ("industry_to_sector_index", industry_map),
        ("fno_symbol_overrides", symbol_overrides),
    ):
        for ref_name in sorted(set(mapping_dict.values())):
            matched = _resolve_index_instrument(ref_name, index_by_name, index_aliases)
            if matched is not None:
                index_instruments_by_key.setdefault(matched.instrument_key, matched)
            elif ref_name.strip().casefold() not in seen_unresolved:
                seen_unresolved.add(ref_name.strip().casefold())
                unresolved_indices.append(ref_name.strip())
                logger.warning("Sector map index '%s' (%s) did not resolve in Upstox master.", ref_name, map_label)

    benchmark_inst = _resolve_index_instrument(benchmark_name, index_by_name, index_aliases)

    # Select nearest valid futures and filter eligible stock-F&O and index-F&O underlyings.
    all_nearest_futures = select_nearest_futures(active_instruments, effective_date)
    near_and_next_map = select_near_and_next_futures(active_instruments, effective_date)
    all_next_futures = [
        contracts[1] for contracts in near_and_next_map.values() if len(contracts) >= 2
    ]
    stock_futures_raw: list[Instrument] = []
    index_futures_raw: list[Instrument] = []
    next_stock_futures_raw: list[Instrument] = []
    fno_underlyings_by_key: dict[str, Instrument] = {}

    for fut in all_nearest_futures:
        if fut.underlying_key and fut.underlying_key in index_instruments_by_key:
            index_futures_raw.append(fut)
            continue

        underlying_eq: Instrument | None = None
        if fut.underlying_key and fut.underlying_key in eq_by_key:
            underlying_eq = eq_by_key[fut.underlying_key]
        elif fut.underlying_symbol and fut.underlying_symbol.upper() in eq_by_symbol:
            underlying_eq = eq_by_symbol[fut.underlying_symbol.upper()]

        if underlying_eq is None:
            continue
        stock_futures_raw.append(fut)
        fno_underlyings_by_key.setdefault(underlying_eq.instrument_key, underlying_eq)

    for next_fut in all_next_futures:
        if next_fut.underlying_key and next_fut.underlying_key in index_instruments_by_key:
            continue
        underlying_eq = (
            eq_by_key.get(next_fut.underlying_key)
            if next_fut.underlying_key
            else None
        ) or (
            eq_by_symbol.get(next_fut.underlying_symbol.upper())
            if next_fut.underlying_symbol
            else None
        )
        if underlying_eq is not None:
            next_stock_futures_raw.append(next_fut)

    # Match Nifty 50 constituents strictly via ISIN (defines Nifty 50 membership & stream priority).
    industry_by_isin: dict[str, str] = {}
    industry_by_symbol: dict[str, str] = {}
    for source_list in (industry_constituents or (), nifty50_constituents):
        for item in source_list:
            isin = str(item.get("isin", "")).strip().upper()
            symbol = str(item.get("symbol", "")).strip().upper()
            industry = str(item.get("industry", "")).strip()
            if isin and industry:
                industry_by_isin.setdefault(isin, industry)
            if symbol and industry:
                industry_by_symbol.setdefault(symbol, industry)

    nifty_equities_by_key: dict[str, Instrument] = {}
    for item in nifty50_constituents:
        isin = str(item.get("isin", "")).strip().upper()
        matched_eq = eq_by_isin.get(isin)
        if matched_eq is not None:
            nifty_equities_by_key.setdefault(matched_eq.instrument_key, matched_eq)

    # Union Nifty 50 equities with all eligible NSE stock-F&O underlyings.
    equity_union_by_key: dict[str, Instrument] = {}
    for key, inst in nifty_equities_by_key.items():
        equity_union_by_key[key] = inst
    for key, inst in fno_underlyings_by_key.items():
        equity_union_by_key.setdefault(key, inst)

    # Apply sector mapping (with optional benchmark fallback) and enrich Instrument records.
    sector_mapping: dict[str, dict[str, str | None]] = {}
    unmapped_sectors: list[dict[str, str | None]] = []
    fallback_sectors: list[dict[str, str | None]] = []
    mapped_count = 0
    fallback_count = 0
    unmapped_count = 0
    enriched_equities_by_key: dict[str, Instrument] = {}
    for key, eq in sorted(equity_union_by_key.items(), key=lambda pair: pair[1].trading_symbol.upper()):
        symbol_upper = eq.trading_symbol.strip().upper()
        isin_upper = eq.isin.strip().upper() if eq.isin else None
        industry = (industry_by_isin.get(isin_upper) if isin_upper else None) or industry_by_symbol.get(symbol_upper)
        sector_label, sector_index_name, sector_index_key = _resolve_sector(
            eq.trading_symbol,
            industry,
            industry_map,
            symbol_overrides,
            index_by_name,
            index_aliases,
        )
        is_fno = key in fno_underlyings_by_key
        if sector_label != "UNKNOWN" and sector_index_key is not None:
            mapped_count += 1
        elif sector_fallback_to_benchmark and benchmark_inst is not None:
            sector_label = f"{benchmark_inst.name} (fallback)"
            sector_index_name = benchmark_inst.name
            sector_index_key = benchmark_inst.instrument_key
            fallback_count += 1
            fallback_sectors.append(
                {
                    "symbol": symbol_upper,
                    "isin": isin_upper,
                    "industry": industry,
                    "sector": sector_label,
                    "is_fno": "true" if is_fno else "false",
                }
            )
            logger.info(
                "Using benchmark fallback sector '%s' for %s (ISIN=%s, fno=%s, nse_industry=%r).",
                sector_label,
                symbol_upper,
                isin_upper or "N/A",
                is_fno,
                industry,
            )
        else:
            unmapped_count += 1
            unmapped_sectors.append(
                {
                    "symbol": symbol_upper,
                    "isin": isin_upper,
                    "industry": industry,
                    "sector": sector_label,
                    "is_fno": "true" if is_fno else "false",
                }
            )
            logger.warning(
                "Unmapped sector for %s (ISIN=%s, fno=%s, nse_industry=%r, resolved_sector=%s).",
                symbol_upper,
                isin_upper or "N/A",
                is_fno,
                industry,
                sector_label,
            )
        sector_mapping[symbol_upper] = {
            "sector": sector_label,
            "sector_index_name": sector_index_name,
            "sector_index_key": sector_index_key,
        }
        enriched_equities_by_key[key] = dataclasses.replace(
            eq,
            sector=sector_label,
            sector_index_key=sector_index_key,
        )

    enriched_fno_underlyings = [
        enriched_equities_by_key[key]
        for key in sorted(fno_underlyings_by_key, key=lambda k: enriched_equities_by_key[k].trading_symbol)
    ]

    enriched_futures: list[Instrument] = []
    for fut in index_futures_raw:
        enriched_futures.append(dataclasses.replace(fut, sector="INDEX", sector_index_key=fut.underlying_key))
    for fut in stock_futures_raw:
        underlying_key = fut.underlying_key
        if underlying_key not in enriched_equities_by_key and fut.underlying_symbol:
            eq_match = eq_by_symbol.get(fut.underlying_symbol.upper())
            underlying_key = eq_match.instrument_key if eq_match else None
        eq_info = enriched_equities_by_key.get(underlying_key) if underlying_key else None
        enriched_futures.append(
            dataclasses.replace(
                fut,
                sector=eq_info.sector if eq_info else "UNKNOWN",
                sector_index_key=eq_info.sector_index_key if eq_info else None,
            )
        )

    enriched_next_futures: list[Instrument] = []
    for next_fut in next_stock_futures_raw:
        underlying_key = next_fut.underlying_key
        if underlying_key not in enriched_equities_by_key and next_fut.underlying_symbol:
            eq_match = eq_by_symbol.get(next_fut.underlying_symbol.upper())
            underlying_key = eq_match.instrument_key if eq_match else None
        eq_info = enriched_equities_by_key.get(underlying_key) if underlying_key else None
        enriched_next_futures.append(
            dataclasses.replace(
                next_fut,
                sector=eq_info.sector if eq_info else "UNKNOWN",
                sector_index_key=eq_info.sector_index_key if eq_info else None,
            )
        )

    # Option-chain underlying keys: active stock-F&O underlyings + matched indices that have options.
    option_chain_keys_set: set[str] = {eq.instrument_key for eq in enriched_fno_underlyings}
    for idx_key in index_instruments_by_key:
        if idx_key in option_underlyings:
            option_chain_keys_set.add(idx_key)
    option_chain_underlying_keys = sorted(option_chain_keys_set)

    # Enforce maximum stream subscription count via the shared priority selector.
    index_instruments = list(index_instruments_by_key.values())
    nifty_priority = [enriched_equities_by_key[k] for k in sorted(nifty_equities_by_key)]
    other_equities = [
        inst
        for key, inst in sorted(enriched_equities_by_key.items(), key=lambda pair: pair[1].trading_symbol)
        if key not in nifty_equities_by_key
    ]
    prioritized_equities = [*nifty_priority, *other_equities]

    stream_plan = select_stream_subscriptions(
        [*index_instruments, *prioritized_equities, *enriched_futures, *enriched_next_futures],
        as_of=effective_date,
        nifty50_isins={str(item.get("isin", "")).strip().upper() for item in nifty50_constituents},
        max_subscriptions=configured_max,
        benchmark_name=benchmark_name,
    )
    selected_set = set(stream_plan["subscription_keys"])

    bounded_indices = [inst for inst in index_instruments if inst.instrument_key in selected_set]
    bounded_equities = [inst for inst in prioritized_equities if inst.instrument_key in selected_set]
    bounded_futures = [inst for inst in enriched_futures if inst.instrument_key in selected_set]
    bounded_next_futures = [inst for inst in enriched_next_futures if inst.instrument_key in selected_set]
    if len(bounded_next_futures) < len(enriched_next_futures):
        logger.warning(
            "Truncated %d next-month futures contract(s) due to stream limit %d.",
            len(enriched_next_futures) - len(bounded_next_futures),
            configured_max,
        )

    return {
        "equity_instruments": bounded_equities,
        "index_instruments": bounded_indices,
        "nearest_futures": bounded_futures,
        "next_futures": bounded_next_futures,
        "sector_mapping": sector_mapping,
        "sector_counts": {
            "mapped": mapped_count,
            "fallback": fallback_count,
            "unmapped": unmapped_count,
        },
        "fallback_sectors": fallback_sectors,
        "unmapped_sectors": unmapped_sectors,
        "unresolved_indices": unresolved_indices,
        "fno_underlyings": enriched_fno_underlyings,
        "option_chain_underlying_keys": option_chain_underlying_keys,
        "subscription_keys": stream_plan["subscription_keys"],
        "dropped_keys": stream_plan["dropped_keys"],
        "truncated": stream_plan["truncated"],
    }


async def persist_universe_instruments(
    repository: ScannerRepository,
    universe: dict[str, Any],
) -> int:
    """Persist deduplicated universe instruments through ScannerRepository."""
    deduped: dict[str, Instrument] = {}
    for group_key in ("index_instruments", "equity_instruments", "nearest_futures", "next_futures"):
        for inst in universe.get(group_key, ()):
            deduped.setdefault(inst.instrument_key, inst)
    return await repository.upsert_instruments(list(deduped.values()))
