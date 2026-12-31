"""Zero-lookahead intraday replay tool using live IntradayScanner and SignalGrader.

Writes exclusively to a separate SQLite database and never sends Telegram messages.
Run via:
    .venv\\Scripts\\python.exe tools\\replay.py --from 2026-12-15 --to 2026-12-22 --db storage\\replay.db
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import sys
from collections import deque
from collections.abc import Mapping, Sequence
from dataclasses import replace
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from common.clock import IST, is_weekday, to_ist
from common.errors import ConfigurationError, DataValidationError, UpstoxAPIError
from common.models import Candle, Instrument, Section
from common.rate_limiter import AsyncRateLimiter
from config import Settings, load_settings
from indicators.technicals import calculate_tod_cumulative_rvol_baseline, compute_daily_baseline
from jobs.grading import MIN_SIGNIFICANT_SAMPLE, SignalGrader, build_performance_stats
from jobs.premarket import (
    _DAILY_CALENDAR_LOOKBACK_DAYS,
    _FUTURES_OI_LOOKBACK_DAYS,
    _MAX_1M_HISTORY_RANGE_DAYS,
)
from risk.portfolio import PortfolioRiskManager
from scanners.intraday import (
    IntradayScanner,
    evaluate_and_persist_intraday_bucket,
    iter_intraday_buckets,
)
from scanners.intraday_gates import load_event_blocklist_with_status
from storage.db import Database
from storage.repositories import ScannerRepository
from upstox.candles import get_daily_candles, get_intraday_candles
from upstox.rest_client import UpstoxRestClient

logger = logging.getLogger(__name__)
_MAX_FUTURES_OI_AGE_DAYS = 7
_MAX_FUTURES_EXPIRY_DAYS = 35
_MAX_NEXT_FUTURES_EXPIRY_DAYS = 70
NON_REPLAYABLE_GATES: tuple[str, ...] = ("SPREAD",)

REPLAY_LIMITS: tuple[str, ...] = (
    "Upstox V3 historical 1m equity candles omit exchange-reported ATP/VWAP; replay computes causal cumulative typical-price VWAP from 09:15..t when vwap is missing.",
    "Upstox V3 /v3/historical-candle serves only active/unexpired futures contracts; expired futures contracts require Upstox's /v2/expired-instruments/* API (Plus Plan), so futures_oi_buildup scores 0 whenever futures data is unavailable.",
    "Historical NSE F&O ban list, mute_all overrides, live WebSocket stale skips, and intrabar tick chase past bar close are not reproduced; EVENT_BLOCK uses only entries present in the local event_blocklist.json.",
    "Gate SPREAD is not replayable from candles (historical bid/ask quotes are unavailable).",
    "Intrabar tick order inside a 1m OHLC bar is unknown; conservative stop-first resolution applies on same-bar conflicts.",
    "Upstox V3 1m history retention is limited to recent months and fetched in <= 27-day chunks under rate limits.",
    "Universe is today's active constituent list (survivorship bias) and historical bid/ask spread is unavailable.",
)


def _iter_trading_days(start_day: date, end_day: date) -> list[date]:
    days: list[date] = []
    cursor = start_day
    while cursor <= end_day:
        if is_weekday(cursor):
            days.append(cursor)
        cursor += timedelta(days=1)
    return days


async def _fetch_1m_chunked(
    client: UpstoxRestClient,
    instrument_key: str,
    start_day: date,
    end_day: date,
) -> list[Candle]:
    by_ts: dict[datetime, Candle] = {}
    cursor = start_day
    while cursor <= end_day:
        chunk_end = min(end_day, cursor + timedelta(days=_MAX_1M_HISTORY_RANGE_DAYS))
        bars = await get_intraday_candles(client, instrument_key, "minutes", 1, cursor, chunk_end)
        for bar in bars:
            by_ts[to_ist(bar.timestamp)] = bar
        cursor = chunk_end + timedelta(days=1)
    return [by_ts[ts] for ts in sorted(by_ts)]


def _validate_separate_db(settings: Settings, replay_db_path: Path) -> Path:
    resolved_replay = replay_db_path.expanduser().resolve()
    if resolved_replay == settings.database_path.resolve():
        raise ConfigurationError(
            f"Replay database path ({resolved_replay}) must differ from live database path ({settings.database_path.resolve()})."
        )
    return resolved_replay


def _select_near_and_next_fut_for_day(
    eq: Instrument,
    futures_instruments: Sequence[Instrument],
    day: date,
) -> tuple[Instrument | None, Instrument | None]:
    eq_symbol = eq.trading_symbol.strip().upper()
    matching = [
        fut
        for fut in futures_instruments
        if fut.active
        and fut.segment == "NSE_FO"
        and fut.instrument_type == "FUT"
        and fut.expiry_date is not None
        and fut.expiry_date >= day
        and (
            (fut.underlying_key is not None and fut.underlying_key == eq.instrument_key)
            or (fut.underlying_symbol is not None and fut.underlying_symbol.strip().upper() == eq_symbol)
        )
    ]
    if not matching:
        return None, None
    matching.sort(key=lambda f: (f.expiry_date or day, f.instrument_key))
    near_fut = matching[0]
    assert near_fut.expiry_date is not None
    if not (0 <= (near_fut.expiry_date - day).days <= _MAX_FUTURES_EXPIRY_DAYS):
        return None, None
    next_fut: Instrument | None = None
    if len(matching) >= 2 and matching[1].expiry_date is not None:
        if 0 <= (matching[1].expiry_date - day).days <= _MAX_NEXT_FUTURES_EXPIRY_DAYS:
            next_fut = matching[1]
    return near_fut, next_fut


def _select_nearest_fut_for_day(
    eq: Instrument,
    futures_instruments: Sequence[Instrument],
    day: date,
) -> Instrument | None:
    near_fut, _ = _select_near_and_next_fut_for_day(eq, futures_instruments, day)
    return near_fut


def _index_1m_bars(
    instruments: Sequence[Instrument],
    bars_by_key: Mapping[str, Sequence[Candle]] | None,
    settings: Settings,
) -> dict[str, dict[date, dict[datetime, Candle]]]:
    indexed: dict[str, dict[date, dict[datetime, Candle]]] = {}
    if not bars_by_key:
        return indexed
    for inst in instruments:
        per_day: dict[date, dict[datetime, Candle]] = {}
        for raw in bars_by_key.get(inst.instrument_key, ()):
            if raw.interval != "1m":
                continue
            ts_ist = to_ist(raw.timestamp)
            t_only = ts_ist.timetz().replace(tzinfo=None)
            if t_only < settings.market_open or t_only >= settings.market_close:
                continue
            per_day.setdefault(ts_ist.date(), {})[ts_ist] = raw
        indexed[inst.instrument_key] = per_day
    return indexed


async def replay_days(
    *,
    settings: Settings,
    replay_db_path: Path,
    instruments: Sequence[Instrument],
    trading_days: Sequence[date],
    daily_bars_by_key: Mapping[str, Sequence[Candle]],
    intraday_1m_by_key: Mapping[str, Sequence[Candle]],
    futures_instruments: Sequence[Instrument] = (),
    futures_daily_by_key: Mapping[str, Sequence[Candle]] | None = None,
    futures_1m_by_key: Mapping[str, Sequence[Candle]] | None = None,
    futures_fetch_failures: int = 0,
    benchmark_key: str | None = None,
    alert_delay_seconds: float = 3.0,
) -> dict[str, Any]:
    """Replay historical trading days strictly causally through IntradayScanner and SignalGrader."""
    replay_settings = settings
    spread_override_applied = settings.intraday_gate_spread == "enforce"
    if spread_override_applied:
        logger.warning(
            "Gate SPREAD is not replayable from candles; overriding enforce -> shadow for replay."
        )
        replay_settings = replace(settings, intraday_gate_spread="shadow")

    target_db = _validate_separate_db(replay_settings, replay_db_path)
    if target_db.exists():
        # Fresh replay DB avoids leaking signals across separate replay invocations.
        target_db.unlink()
    db = Database(target_db)
    await db.initialize()
    repo = ScannerRepository(db)

    try:
        all_inst = [*instruments, *futures_instruments]
        # Deduplicate while preserving order.
        seen_keys: set[str] = set()
        unique_inst: list[Instrument] = []
        for inst in all_inst:
            if inst.instrument_key not in seen_keys:
                seen_keys.add(inst.instrument_key)
                unique_inst.append(inst)
        await repo.upsert_instruments(unique_inst)

        equities = [i for i in instruments if i.active and i.segment == "NSE_EQ"]
        indices = [i for i in instruments if i.active and i.segment == "NSE_INDEX"]
        resolved_benchmark_key = benchmark_key or (indices[0].instrument_key if indices else None)

        # Pre-index 1m bars by (instrument_key, trading_day, timestamp_ist) without exposing future bars.
        bars_by_key_day = _index_1m_bars(instruments, intraday_1m_by_key, replay_settings)
        fut_bars_by_key_day = _index_1m_bars(futures_instruments, futures_1m_by_key, replay_settings)

        daily_reports: list[dict[str, Any]] = []
        all_replay_signals = []
        stock_day_futures_seen: dict[tuple[date, str], bool] = {}
        fut_evaluated = 0
        fut_available = 0
        fut_unavailable = 0
        fut_unavailable_by_reason: dict[str, int] = {}

        def _record_fut_unavailable(reason: str) -> None:
            nonlocal fut_unavailable
            fut_unavailable += 1
            fut_unavailable_by_reason[reason] = fut_unavailable_by_reason.get(reason, 0) + 1

        warned_missing_event_days: set[date] = set()
        for day in sorted(d for d in trading_days if is_weekday(d)):
            risk_mgr = PortfolioRiskManager(repo, replay_settings, trading_day_provider=lambda d=day: d)
            scanner = IntradayScanner(replay_settings, repo, risk_mgr, feed_is_safe=lambda: True)
            day_event_blocked, bl_status = load_event_blocklist_with_status(
                replay_settings.event_blocklist_path, day
            )
            if (
                bl_status == "missing_date"
                and replay_settings.intraday_gate_event_block != "off"
                and day not in warned_missing_event_days
            ):
                warned_missing_event_days.add(day)
                logger.warning(
                    "Event blocklist %s has no entry for %s (EVENT_BLOCK=%s); treating as unknown (N/A). "
                    "Add '%s': [] if checked with no events; in enforce mode a missing date rejects every signal.",
                    replay_settings.event_blocklist_path,
                    day.isoformat(),
                    replay_settings.intraday_gate_event_block,
                    day.isoformat(),
                )

            # 1. Baselines strictly from days < D (zero look-ahead).
            prev_daily_by_key: dict[str, list[Candle]] = {
                inst.instrument_key: sorted(
                    (b for b in daily_bars_by_key.get(inst.instrument_key, ()) if to_ist(b.timestamp).date() < day),
                    key=lambda b: b.timestamp,
                )
                for inst in instruments
            }
            nifty_prev_daily = prev_daily_by_key.get(resolved_benchmark_key or "", [])

            eq_stored_baselines: dict[str, dict[str, Any]] = {}
            eq_rvol_baselines: dict[str, dict[str, Any]] = {}
            idx_pdc: dict[str, float] = {}
            eq_nearest_fut: dict[str, Instrument | None] = {}
            eq_next_fut: dict[str, Instrument | None] = {}
            eq_prev_fut_daily: dict[str, Candle | None] = {}
            eq_prev_next_fut_daily: dict[str, Candle | None] = {}

            for idx_inst in indices:
                hist = prev_daily_by_key.get(idx_inst.instrument_key, [])
                if hist:
                    idx_pdc[idx_inst.instrument_key] = float(hist[-1].close)

            for eq in equities:
                hist = prev_daily_by_key.get(eq.instrument_key, [])
                if not hist:
                    continue
                sector_hist = prev_daily_by_key.get(eq.sector_index_key or "", []) or None
                computed = compute_daily_baseline(hist, nifty_prev_daily, sector_hist)
                if computed.get("pdh") is None or computed.get("pdl") is None:
                    continue

                nearest_fut, next_fut = _select_near_and_next_fut_for_day(eq, futures_instruments, day)
                eq_nearest_fut[eq.instrument_key] = nearest_fut
                eq_next_fut[eq.instrument_key] = next_fut
                prev_fut_bar: Candle | None = None
                if nearest_fut is not None and futures_daily_by_key:
                    fut_hist = sorted(
                        (
                            b
                            for b in futures_daily_by_key.get(nearest_fut.instrument_key, ())
                            if to_ist(b.timestamp).date() < day
                        ),
                        key=lambda b: b.timestamp,
                    )
                    if fut_hist:
                        prev_fut_bar = fut_hist[-1]
                eq_prev_fut_daily[eq.instrument_key] = prev_fut_bar
                prev_next_fut_bar: Candle | None = None
                if next_fut is not None and futures_daily_by_key:
                    next_hist = sorted(
                        (
                            b
                            for b in futures_daily_by_key.get(next_fut.instrument_key, ())
                            if to_ist(b.timestamp).date() < day
                        ),
                        key=lambda b: b.timestamp,
                    )
                    if next_hist:
                        prev_next_fut_bar = next_hist[-1]
                eq_prev_next_fut_daily[eq.instrument_key] = prev_next_fut_bar
                prev_fut_oi = (
                    prev_fut_bar.oi_close
                    if (
                        prev_fut_bar is not None
                        and prev_fut_bar.oi_close is not None
                        and (day - to_ist(prev_fut_bar.timestamp).date()).days <= _MAX_FUTURES_OI_AGE_DAYS
                    )
                    else None
                )

                # Upsert the exact same baseline fields that premarket stores for live.
                await repo.upsert_daily_baseline(
                    {
                        "instrument_key": eq.instrument_key,
                        "trade_date": day,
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
                        "previous_futures_oi": prev_fut_oi,
                        "is_complete": bool(computed.get("is_complete")),
                    }
                )
                stored = await repo.get_daily_baseline(eq.instrument_key, day)
                if stored is not None:
                    eq_stored_baselines[eq.instrument_key] = stored

                # Historical 1m bars strictly before day D for time-of-day cumulative RVOL.
                past_1m = [
                    bar
                    for prev_d, day_map in bars_by_key_day.get(eq.instrument_key, {}).items()
                    if prev_d < day
                    for bar in day_map.values()
                ]
                eq_rvol_baselines[eq.instrument_key] = calculate_tod_cumulative_rvol_baseline(
                    past_1m,
                    sessions=replay_settings.intraday_rvol_lookback_sessions,
                    market_open=replay_settings.market_open,
                    market_close=replay_settings.market_close,
                )

            # 2. Gather unique minute timestamps on day D across all equities/indices.
            timestamps = sorted(
                {
                    ts
                    for inst in instruments
                    for ts in bars_by_key_day.get(inst.instrument_key, {}).get(day, ())
                }
            )
            if not timestamps:
                continue

            or_start = datetime.combine(day, replay_settings.market_open, tzinfo=IST)
            or_end = or_start + timedelta(minutes=15)

            latest_idx_price: dict[str, float] = {}
            latest_idx_ts: dict[str, datetime] = {}
            latest_idx_open: dict[str, float] = {}
            latest_fut_bar: dict[str, Candle] = {}
            latest_fut_ts: dict[str, datetime] = {}
            cum_vol: dict[str, int] = {eq.instrument_key: 0 for eq in equities}
            cum_pv: dict[str, float] = {eq.instrument_key: 0.0 for eq in equities}
            or_bars: dict[str, list[Candle]] = {eq.instrument_key: [] for eq in equities}
            session_open_map: dict[str, float] = {}
            day_low_map: dict[str, float] = {}
            day_high_map: dict[str, float] = {}
            base_lookback = max(
                replay_settings.intraday_stop_lookback_minutes,
                replay_settings.intraday_breakout_vol_lookback + 1,
                replay_settings.intraday_vwap_slope_minutes + 1,
                10 if replay_settings.intraday_interval_minutes == 1 else 15,
            )
            recent_len = (
                replay_settings.intraday_interval_minutes + base_lookback
                if replay_settings.intraday_interval_minutes > 1
                else base_lookback
            )
            recent_1m: dict[str, deque[Candle]] = {
                eq.instrument_key: deque(maxlen=recent_len) for eq in equities
            }

            if replay_settings.intraday_interval_minutes > 1:
                # 3b. Strictly causal bucket replay reusing the exact live bucket engine.
                def _build_replay_futures_state(
                    key: str,
                    last_bar_ts: datetime,
                ) -> dict[str, Any]:
                    stock_day_key = (day, key)
                    stock_day_futures_seen.setdefault(stock_day_key, False)
                    nonlocal fut_evaluated, fut_available
                    fut_evaluated += 1
                    nearest_fut = eq_nearest_fut.get(key)
                    next_fut = eq_next_fut.get(key)
                    prev_fut_bar = eq_prev_fut_daily.get(key)
                    prev_next_bar = eq_prev_next_fut_daily.get(key)
                    if nearest_fut is None:
                        _record_fut_unavailable("expired_contract_unavailable")
                        return {}
                    if prev_fut_bar is None:
                        _record_fut_unavailable("missing_prev_daily")
                        return {}
                    if (day - to_ist(prev_fut_bar.timestamp).date()).days > _MAX_FUTURES_OI_AGE_DAYS:
                        _record_fut_unavailable("stale_prev_daily")
                        return {}
                    if nearest_fut.instrument_key not in latest_fut_bar:
                        _record_fut_unavailable("missing_bar")
                        return {}
                    cur_fut_bar = latest_fut_bar[nearest_fut.instrument_key]
                    if latest_fut_ts[nearest_fut.instrument_key] < last_bar_ts:
                        _record_fut_unavailable("stale_bar")
                        return {}
                    if prev_fut_bar.oi_close is None:
                        _record_fut_unavailable("missing_prev_oi")
                        return {}
                    if cur_fut_bar.oi_close is None:
                        _record_fut_unavailable("missing_bar_oi")
                        return {}
                    near_oi = int(cur_fut_bar.oi_close)
                    near_prev_oi = int(prev_fut_bar.oi_close)
                    oi_val = near_oi
                    prev_oi_val = near_prev_oi
                    oi_source = "near_only"
                    if (
                        next_fut is not None
                        and prev_next_bar is not None
                        and to_ist(prev_next_bar.timestamp).date() == to_ist(prev_fut_bar.timestamp).date()
                        and prev_next_bar.oi_close is not None
                        and next_fut.instrument_key in latest_fut_bar
                        and latest_fut_ts[next_fut.instrument_key] >= last_bar_ts
                    ):
                        cur_next_bar = latest_fut_bar[next_fut.instrument_key]
                        if cur_next_bar.oi_close is not None:
                            oi_val = near_oi + int(cur_next_bar.oi_close)
                            prev_oi_val = near_prev_oi + int(prev_next_bar.oi_close)
                            oi_source = "near_plus_next"
                    fut_available += 1
                    stock_day_futures_seen[stock_day_key] = True
                    return {
                        "ltp": float(cur_fut_bar.close),
                        "previous_close": float(prev_fut_bar.close),
                        "oi": oi_val,
                        "previous_oi": prev_oi_val,
                        "oi_source": oi_source,
                    }

                buckets = iter_intraday_buckets(
                    day,
                    replay_settings.market_open,
                    replay_settings.market_close,
                    replay_settings.intraday_interval_minutes,
                )
                ts_idx = 0
                for bucket_start, bucket_end in buckets:
                    bucket_bars: dict[str, list[Candle]] = {}
                    # Advance causal state strictly for bars with timestamp < bucket_end.
                    while ts_idx < len(timestamps) and timestamps[ts_idx] < bucket_end:
                        ts = timestamps[ts_idx]
                        ts_idx += 1
                        for idx_inst in indices:
                            idx_bar = bars_by_key_day.get(idx_inst.instrument_key, {}).get(day, {}).get(ts)
                            if idx_bar is not None:
                                latest_idx_price[idx_inst.instrument_key] = float(idx_bar.close)
                                latest_idx_ts[idx_inst.instrument_key] = ts
                                if idx_inst.instrument_key not in latest_idx_open and or_start <= ts < or_end:
                                    latest_idx_open[idx_inst.instrument_key] = float(idx_bar.open)
                        for fut_inst in futures_instruments:
                            fbar = fut_bars_by_key_day.get(fut_inst.instrument_key, {}).get(day, {}).get(ts)
                            if fbar is not None:
                                latest_fut_bar[fut_inst.instrument_key] = fbar
                                latest_fut_ts[fut_inst.instrument_key] = ts
                        for eq in equities:
                            bar = bars_by_key_day.get(eq.instrument_key, {}).get(day, {}).get(ts)
                            if bar is None:
                                continue
                            key = eq.instrument_key
                            cum_vol[key] += bar.volume
                            typical = (bar.high + bar.low + bar.close) / 3.0
                            cum_pv[key] += typical * bar.volume
                            causal_vwap = (
                                bar.vwap
                                if bar.vwap is not None
                                else ((cum_pv[key] / cum_vol[key]) if cum_vol[key] > 0 else bar.close)
                            )
                            causal_bar = Candle(
                                instrument_key=key,
                                timestamp=ts,
                                interval="1m",
                                open=bar.open,
                                high=bar.high,
                                low=bar.low,
                                close=bar.close,
                                volume=bar.volume,
                                vwap=causal_vwap,
                                oi_open=bar.oi_open,
                                oi_close=bar.oi_close,
                                oi_delta=bar.oi_delta,
                            )
                            if key not in session_open_map:
                                session_open_map[key] = causal_bar.open
                            if or_start <= ts < or_end:
                                or_bars[key].append(causal_bar)
                            day_low_map[key] = (
                                min(day_low_map[key], causal_bar.low) if key in day_low_map else causal_bar.low
                            )
                            day_high_map[key] = (
                                max(day_high_map[key], causal_bar.high) if key in day_high_map else causal_bar.high
                            )
                            recent_1m[key].append(causal_bar)
                            if bucket_start <= ts < bucket_end:
                                bucket_bars.setdefault(key, []).append(causal_bar)

                    if not bucket_bars:
                        continue

                    or_complete = bucket_end > or_end
                    sim_sent_at = bucket_end + timedelta(seconds=max(0.0, alert_delay_seconds))

                    async def _get_bl(eq: Instrument) -> dict[str, Any] | None:
                        return eq_stored_baselines.get(eq.instrument_key)

                    def _get_or(eq: Instrument, *, _or_ok: bool = or_complete) -> dict[str, Any] | None:
                        if not _or_ok:
                            return None
                        bars_or = or_bars.get(eq.instrument_key)
                        if not bars_or:
                            return None
                        return {
                            "trading_day": day,
                            "open": bars_or[0].open,
                            "high": max(b.high for b in bars_or),
                            "low": min(b.low for b in bars_or),
                        }

                    def _idx_state(idx_key: str | None, last_bar_ts: datetime, _or_ok: bool) -> dict[str, Any]:
                        if (
                            not idx_key
                            or idx_key not in latest_idx_price
                            or idx_key not in idx_pdc
                            or latest_idx_ts.get(idx_key) is None
                            or latest_idx_ts[idx_key] < last_bar_ts
                        ):
                            return {}
                        st: dict[str, Any] = {
                            "ltp": latest_idx_price[idx_key],
                            "previous_close": idx_pdc[idx_key],
                        }
                        # Match live _build_live_index_state: index "open" comes from completed OR (> 09:30).
                        if _or_ok and idx_key in latest_idx_open:
                            st["open"] = latest_idx_open[idx_key]
                        return st

                    async def _build_ctx(
                        eq: Instrument,
                        bars_in_b: Sequence[Candle],
                        last_bar: Candle,
                        pre_or_mode: bool,
                        *,
                        _or_ok: bool = or_complete,
                    ) -> dict[str, Any]:
                        key = eq.instrument_key
                        last_bar_ts = to_ist(last_bar.timestamp)
                        stored_bl = eq_stored_baselines[key]
                        baseline = dict(stored_bl)
                        resolved_open = (
                            session_open_map.get(key, bars_in_b[0].open)
                            if pre_or_mode
                            else or_bars[key][0].open
                        )
                        baseline["today_open"] = resolved_open
                        baseline["cumulative_volume"] = cum_vol[key]
                        rvol_info = eq_rvol_baselines.get(key)
                        if rvol_info is not None and rvol_info.get("is_complete"):
                            tod_val = rvol_info["baseline_by_minute"].get(last_bar_ts.strftime("%H:%M"))
                            if tod_val is not None:
                                baseline["tod_rvol_baseline_volume"] = tod_val
                        return {
                            "baseline": baseline,
                            "index_state": _idx_state(resolved_benchmark_key, last_bar_ts, _or_ok),
                            "sector_state": _idx_state(eq.sector_index_key, last_bar_ts, _or_ok),
                            "futures_state": _build_replay_futures_state(key, last_bar_ts),
                            "recent_1m_bars": list(recent_1m[key]),
                            "current_price": last_bar.close,
                            "today_open": resolved_open,
                            "day_low": day_low_map.get(key),
                            "day_high": day_high_map.get(key),
                            "quote_state": None,
                            "event_blocked_symbols": day_event_blocked,
                        }

                    async def _mark_sent(sig: Any, *, _sent_at: datetime = sim_sent_at) -> None:
                        await repo.record_signal_alert_sent(sig.id, _sent_at)

                    await evaluate_and_persist_intraday_bucket(
                        settings=replay_settings,
                        scanner=scanner,
                        repository=repo,
                        trading_day=day,
                        bucket_start=bucket_start,
                        bucket_end=bucket_end,
                        instruments=equities,
                        get_bars=lambda eq, _bb=bucket_bars: _bb.get(eq.instrument_key, ()),
                        get_baseline=_get_bl,
                        get_opening_range=_get_or,
                        build_eval_context=_build_ctx,
                        is_stream_safe=lambda: True,
                        on_signal=_mark_sent,
                    )
            else:
                # 3. Minute-by-minute causal replay (N=1 unchanged).
                for ts in timestamps:
                    alert_ts = ts + timedelta(minutes=1)
                    sim_sent_at = alert_ts + timedelta(seconds=max(0.0, alert_delay_seconds))

                    for idx_inst in indices:
                        idx_bar = bars_by_key_day.get(idx_inst.instrument_key, {}).get(day, {}).get(ts)
                        if idx_bar is not None:
                            latest_idx_price[idx_inst.instrument_key] = float(idx_bar.close)
                            if idx_inst.instrument_key not in latest_idx_open and or_start <= ts < or_end:
                                latest_idx_open[idx_inst.instrument_key] = float(idx_bar.open)

                    for fut_inst in futures_instruments:
                        fbar = fut_bars_by_key_day.get(fut_inst.instrument_key, {}).get(day, {}).get(ts)
                        if fbar is not None:
                            latest_fut_bar[fut_inst.instrument_key] = fbar

                    index_state: dict[str, Any] = {}
                    if resolved_benchmark_key and resolved_benchmark_key in latest_idx_price and resolved_benchmark_key in idx_pdc:
                        index_state = {
                            "ltp": latest_idx_price[resolved_benchmark_key],
                            "previous_close": idx_pdc[resolved_benchmark_key],
                        }
                        if resolved_benchmark_key in latest_idx_open:
                            index_state["open"] = latest_idx_open[resolved_benchmark_key]

                    for eq in equities:
                        bar = bars_by_key_day.get(eq.instrument_key, {}).get(day, {}).get(ts)
                        if bar is None:
                            continue
                        key = eq.instrument_key
                        cum_vol[key] += bar.volume
                        typical = (bar.high + bar.low + bar.close) / 3.0
                        cum_pv[key] += typical * bar.volume
                        causal_vwap = (
                            bar.vwap
                            if bar.vwap is not None
                            else ((cum_pv[key] / cum_vol[key]) if cum_vol[key] > 0 else bar.close)
                        )
                        causal_bar = Candle(
                            instrument_key=key,
                            timestamp=ts,
                            interval="1m",
                            open=bar.open,
                            high=bar.high,
                            low=bar.low,
                            close=bar.close,
                            volume=bar.volume,
                            vwap=causal_vwap,
                            oi_open=bar.oi_open,
                            oi_close=bar.oi_close,
                            oi_delta=bar.oi_delta,
                        )
                        if or_start <= ts < or_end:
                            or_bars[key].append(causal_bar)
                        day_low_map[key] = min(day_low_map[key], causal_bar.low) if key in day_low_map else causal_bar.low
                        day_high_map[key] = max(day_high_map[key], causal_bar.high) if key in day_high_map else causal_bar.high
                        recent_1m[key].append(causal_bar)

                        # Opening range is only visible after 09:30 IST.
                        if alert_ts < or_end or not or_bars[key]:
                            continue
                        stored_bl = eq_stored_baselines.get(key)
                        if stored_bl is None:
                            continue

                        rvol_info = eq_rvol_baselines.get(key)
                        tod_val: float | None = None
                        if rvol_info is not None and rvol_info.get("is_complete"):
                            tod_val = rvol_info["baseline_by_minute"].get(ts.strftime("%H:%M"))

                        # Pass the exact same baseline fields that live passes.
                        baseline = dict(stored_bl)
                        baseline["orh"] = max(b.high for b in or_bars[key])
                        baseline["orl"] = min(b.low for b in or_bars[key])
                        baseline["today_open"] = or_bars[key][0].open
                        baseline["cumulative_volume"] = cum_vol[key]
                        if tod_val is not None:
                            baseline["tod_rvol_baseline_volume"] = tod_val

                        sec_key = eq.sector_index_key
                        sector_state: dict[str, Any] = {}
                        if sec_key and sec_key in latest_idx_price and sec_key in idx_pdc:
                            sector_state = {
                                "ltp": latest_idx_price[sec_key],
                                "previous_close": idx_pdc[sec_key],
                            }
                            if sec_key in latest_idx_open:
                                sector_state["open"] = latest_idx_open[sec_key]

                        # Causal futures state (price + combined near+next OI when both exist).
                        stock_day_key = (day, key)
                        stock_day_futures_seen.setdefault(stock_day_key, False)
                        fut_evaluated += 1
                        futures_state: dict[str, Any] = {}
                        nearest_fut = eq_nearest_fut.get(key)
                        next_fut = eq_next_fut.get(key)
                        prev_fut_bar = eq_prev_fut_daily.get(key)
                        prev_next_bar = eq_prev_next_fut_daily.get(key)
                        if nearest_fut is None:
                            _record_fut_unavailable("expired_contract_unavailable")
                        elif prev_fut_bar is None:
                            _record_fut_unavailable("missing_prev_daily")
                        elif (day - to_ist(prev_fut_bar.timestamp).date()).days > _MAX_FUTURES_OI_AGE_DAYS:
                            _record_fut_unavailable("stale_prev_daily")
                        elif nearest_fut.instrument_key not in latest_fut_bar:
                            _record_fut_unavailable("missing_bar")
                        else:
                            cur_fut_bar = latest_fut_bar[nearest_fut.instrument_key]
                            if to_ist(cur_fut_bar.timestamp) < ts:
                                _record_fut_unavailable("stale_bar")
                            elif prev_fut_bar.oi_close is None:
                                _record_fut_unavailable("missing_prev_oi")
                            elif cur_fut_bar.oi_close is None:
                                _record_fut_unavailable("missing_bar_oi")
                            else:
                                near_oi = int(cur_fut_bar.oi_close)
                                near_prev_oi = int(prev_fut_bar.oi_close)
                                oi_val = near_oi
                                prev_oi_val = near_prev_oi
                                oi_source = "near_only"
                                if (
                                    next_fut is not None
                                    and prev_next_bar is not None
                                    and to_ist(prev_next_bar.timestamp).date() == to_ist(prev_fut_bar.timestamp).date()
                                    and prev_next_bar.oi_close is not None
                                    and next_fut.instrument_key in latest_fut_bar
                                ):
                                    cur_next_bar = latest_fut_bar[next_fut.instrument_key]
                                    if to_ist(cur_next_bar.timestamp) >= ts and cur_next_bar.oi_close is not None:
                                        oi_val = near_oi + int(cur_next_bar.oi_close)
                                        prev_oi_val = near_prev_oi + int(prev_next_bar.oi_close)
                                        oi_source = "near_plus_next"
                                futures_state = {
                                    "ltp": float(cur_fut_bar.close),
                                    "previous_close": float(prev_fut_bar.close),
                                    "oi": oi_val,
                                    "previous_oi": prev_oi_val,
                                    "oi_source": oi_source,
                                }
                                fut_available += 1
                                stock_day_futures_seen[stock_day_key] = True

                        sig = await scanner.evaluate_completed_candle(
                            instrument=eq,
                            candle=causal_bar,
                            baseline=baseline,
                            index_state=index_state,
                            sector_state=sector_state,
                            futures_state=futures_state,
                            recent_1m_bars=list(recent_1m[key]),
                            current_price=causal_bar.close,
                            today_open=or_bars[key][0].open,
                            day_low=day_low_map.get(key),
                            day_high=day_high_map.get(key),
                            quote_state=None,
                            event_blocked_symbols=day_event_blocked,
                        )
                        if sig is not None:
                            await repo.record_signal_alert_sent(sig.id, sim_sent_at)

            # 4. Grade day D's replay signals with the exact same SignalGrader (slippage + charges + rules).
            async def _fetch_day_1m(sig: Any, d: date) -> list[Candle]:
                return list(bars_by_key_day.get(sig.instrument_key, {}).get(d, {}).values())

            grader = SignalGrader(replay_settings, repo, intraday_1m_fetcher=_fetch_day_1m)
            grade_counts = await grader.grade_intraday_signals(day)
            day_signals = await repo.get_signals(day, section=Section.INTRADAY.value)
            all_replay_signals.extend(day_signals)
            daily_reports.append(
                {
                    "trading_day": day.isoformat(),
                    "grade_counts": grade_counts,
                    "stats": build_performance_stats(day_signals, market_open=replay_settings.market_open),
                }
            )

        signals_with_fut = [
            s for s in all_replay_signals if stock_day_futures_seen.get((s.trading_day, s.instrument_key), False)
        ]
        signals_without_fut = [
            s for s in all_replay_signals if not stock_day_futures_seen.get((s.trading_day, s.instrument_key), False)
        ]
        stock_days_with_fut = sum(1 for has_fut in stock_day_futures_seen.values() if has_fut)
        stock_days_without_fut = sum(1 for has_fut in stock_day_futures_seen.values() if not has_fut)

        unavail_pct = round((fut_unavailable / fut_evaluated) * 100.0, 2) if fut_evaluated > 0 else None
        return {
            "replay_db_path": str(target_db),
            "trading_days": [d.isoformat() for d in trading_days if is_weekday(d)],
            "interval_minutes": replay_settings.intraday_interval_minutes,
            "allow_pre_or_signals": replay_settings.intraday_allow_pre_or_signals,
            "midday_pause_enabled": replay_settings.intraday_midday_pause_enabled,
            "daily_reports": daily_reports,
            "overall_stats": build_performance_stats(all_replay_signals, market_open=replay_settings.market_open),
            "stats_by_futures_coverage": {
                "with_futures": {
                    "stock_days": stock_days_with_fut,
                    "stats": build_performance_stats(signals_with_fut, market_open=replay_settings.market_open),
                },
                "without_futures": {
                    "stock_days": stock_days_without_fut,
                    "stats": build_performance_stats(signals_without_fut, market_open=replay_settings.market_open),
                },
            },
            "futures_availability": {
                "evaluated": fut_evaluated,
                "available": fut_available,
                "unavailable": fut_unavailable,
                "unavailable_pct": unavail_pct,
                "fetch_failures": futures_fetch_failures,
                "by_reason": dict(sorted(fut_unavailable_by_reason.items())),
            },
            "non_replayable_gates": list(NON_REPLAYABLE_GATES),
            "spread_override_applied": spread_override_applied,
            "limits": list(REPLAY_LIMITS),
        }
    finally:
        await db.close()


async def run_replay_from_upstox(
    *,
    settings: Settings,
    source_db_path: Path,
    replay_db_path: Path,
    start_day: date,
    end_day: date,
    symbols: Sequence[str] | None = None,
    alert_delay_seconds: float = 3.0,
) -> dict[str, Any]:
    """Load instrument metadata read-only from ``source_db_path`` and replay from Upstox history."""
    _validate_separate_db(settings, replay_db_path)
    src_db = Database(source_db_path)
    await src_db.connect()
    try:
        src_repo = ScannerRepository(src_db)
        all_eq = await src_repo.get_active_instruments(segment="NSE_EQ")
        all_idx = await src_repo.get_active_instruments(segment="NSE_INDEX")
        all_fo = await src_repo.get_active_instruments(segment="NSE_FO")
    finally:
        await src_db.close()

    if symbols:
        wanted = {s.strip().upper() for s in symbols if s.strip()}
        selected_eq = [inst for inst in all_eq if inst.trading_symbol.strip().upper() in wanted]
    else:
        selected_eq = all_eq

    selected_eq_keys = {inst.instrument_key for inst in selected_eq}
    selected_eq_symbols = {inst.trading_symbol.strip().upper() for inst in selected_eq}
    futures_instruments = [
        inst
        for inst in all_fo
        if inst.active
        and inst.instrument_type == "FUT"
        and inst.expiry_date is not None
        and start_day <= inst.expiry_date <= end_day + timedelta(days=_MAX_NEXT_FUTURES_EXPIRY_DAYS)
        and (
            (inst.underlying_key is not None and inst.underlying_key in selected_eq_keys)
            or (inst.underlying_symbol is not None and inst.underlying_symbol.strip().upper() in selected_eq_symbols)
        )
    ]

    sector_keys = {inst.sector_index_key for inst in selected_eq if inst.sector_index_key}
    benchmark = next((i for i in all_idx if i.name.strip().casefold() == "nifty 50"), None)
    selected_idx = [
        i
        for i in all_idx
        if (benchmark is not None and i.instrument_key == benchmark.instrument_key) or i.instrument_key in sector_keys
    ]
    instruments = [*selected_idx, *selected_eq]

    daily_start = start_day - timedelta(days=_DAILY_CALENDAR_LOOKBACK_DAYS)
    minute_start = start_day - timedelta(days=max(20, settings.intraday_rvol_lookback_sessions * 2))
    fut_daily_start = start_day - timedelta(days=_FUTURES_OI_LOOKBACK_DAYS)

    rate_limiter = AsyncRateLimiter(settings.api_min_interval_seconds)
    client = UpstoxRestClient(settings, rate_limiter=rate_limiter)
    daily_bars_by_key: dict[str, list[Candle]] = {}
    intraday_1m_by_key: dict[str, list[Candle]] = {}
    futures_daily_by_key: dict[str, list[Candle]] = {}
    futures_1m_by_key: dict[str, list[Candle]] = {}
    futures_fetch_failures = 0

    try:
        for inst in instruments:
            daily_bars_by_key[inst.instrument_key] = await get_daily_candles(
                client, inst.instrument_key, daily_start, end_day
            )
            intraday_1m_by_key[inst.instrument_key] = await _fetch_1m_chunked(
                client, inst.instrument_key, minute_start, end_day
            )

        for fut in futures_instruments:
            try:
                futures_daily_by_key[fut.instrument_key] = await get_daily_candles(
                    client, fut.instrument_key, fut_daily_start, end_day
                )
                fut_end = min(end_day, fut.expiry_date) if fut.expiry_date is not None else end_day
                if fut_end >= start_day:
                    futures_1m_by_key[fut.instrument_key] = await _fetch_1m_chunked(
                        client, fut.instrument_key, start_day, fut_end
                    )
            except (UpstoxAPIError, DataValidationError) as exc:
                futures_fetch_failures += 1
                logger.warning("Futures candles unavailable for %s: %s", fut.trading_symbol, exc)
    finally:
        await client.close()

    return await replay_days(
        settings=settings,
        replay_db_path=replay_db_path,
        instruments=instruments,
        trading_days=_iter_trading_days(start_day, end_day),
        daily_bars_by_key=daily_bars_by_key,
        intraday_1m_by_key=intraday_1m_by_key,
        futures_instruments=futures_instruments,
        futures_daily_by_key=futures_daily_by_key,
        futures_1m_by_key=futures_1m_by_key,
        futures_fetch_failures=futures_fetch_failures,
        benchmark_key=benchmark.instrument_key if benchmark is not None else None,
        alert_delay_seconds=alert_delay_seconds,
    )


def _fmt_bucket_line(label: str, b: dict[str, Any]) -> str:
    b_wr = f"{b['win_rate_pct']:.1f}%" if b["win_rate_pct"] is not None else "N/A"
    b_r = f"{b['avg_r']:+.2f}R" if b["avg_r"] is not None else "N/A"
    b_pf = f"{b['profit_factor']:.2f}" if b["profit_factor"] is not None else "N/A"
    return (
        f"  {label}: sig={b['signals']} trig={b['triggered']} WR={b_wr} "
        f"expR={b_r} PF={b_pf} maxDD={b['max_drawdown_r']:.2f}R netR={b['total_net_r']:+.2f}R"
    )


def format_replay_report(report: dict[str, Any]) -> str:
    """Format replay output with statistical summary, splits, futures coverage, and limits."""
    stats = report["overall_stats"]
    ov = stats["overall"]
    wr = f"{ov['win_rate_pct']:.1f}%" if ov["win_rate_pct"] is not None else "N/A"
    exp_r = f"{ov['expectancy_net_r']:+.4f}R" if ov["expectancy_net_r"] is not None else "N/A"
    ci = ov.get("expectancy_ci_95")
    ci_str = f"[{ci[0]:+.4f}R, {ci[1]:+.4f}R]" if isinstance(ci, list) and len(ci) == 2 else "N/A"
    pf_str = f"{ov['profit_factor']:.2f}" if ov["profit_factor"] is not None else "N/A"

    lines = [
        f"Replay DB: {report['replay_db_path']}",
        f"Interval: {report.get('interval_minutes', 1)}m (pre_or={report.get('allow_pre_or_signals', False)}, midday_pause={report.get('midday_pause_enabled', True)})",
        f"Trading days: {', '.join(report['trading_days']) or 'none'}",
    ]
    if ov["triggered"] < MIN_SIGNIFICANT_SAMPLE:
        lines.append(f"SAMPLE TOO SMALL ({ov['triggered']} triggered trades < {MIN_SIGNIFICANT_SAMPLE})")
    lines.extend(
        [
            (
                f"Overall: signals={ov['signals']} triggered={ov['triggered']} "
                f"not_triggered={ov['not_triggered']} wins={ov['wins']} losses={ov['losses']} "
                f"expired={ov['expired']} WR={wr} expR={exp_r} CI95={ci_str} "
                f"PF={pf_str} maxDD={ov['max_drawdown_r']:.4f}R "
                f"netR={ov['total_net_r']:+.2f}R netPnL={ov['total_net_pnl_inr']:.2f} INR"
            ),
        ]
    )

    fut = report.get("futures_availability")
    if isinstance(fut, dict):
        unavail_pct = f"{fut['unavailable_pct']:.1f}%" if fut.get("unavailable_pct") is not None else "N/A"
        lines.append(
            f"Futures OI Availability: available={fut.get('available', 0)} "
            f"unavailable={fut.get('unavailable', 0)}/{fut.get('evaluated', 0)} ({unavail_pct}) "
            f"fetch_failures={fut.get('fetch_failures', 0)} reasons={fut.get('by_reason', {})}"
        )

    cov = report.get("stats_by_futures_coverage")
    if isinstance(cov, dict):
        for heading, bucket_key in (
            ("With Futures Data:", "with_futures"),
            ("Without Futures Data:", "without_futures"),
        ):
            entry = cov.get(bucket_key)
            if isinstance(entry, dict):
                s_ov = (entry.get("stats") or {}).get("overall") or {}
                small_tag = (
                    f" [SAMPLE TOO SMALL < {MIN_SIGNIFICANT_SAMPLE}]"
                    if int(s_ov.get("triggered", 0)) < MIN_SIGNIFICANT_SAMPLE
                    else ""
                )
                lines.append(f"{heading} (stock_days={entry.get('stock_days', 0)}){small_tag}")
                if s_ov:
                    lines.append(_fmt_bucket_line("overall", s_ov))

    for heading, key_name in (
        ("By Score:", "by_score"),
        ("By Month:", "by_month"),
        ("By Direction:", "by_direction"),
        ("By 15m Time:", "by_time_bucket"),
        ("By Sector:", "by_sector"),
    ):
        lines.append(heading)
        for label, b in stats.get(key_name, {}).items():
            lines.append(_fmt_bucket_line(label, b))

    non_replayable = report.get("non_replayable_gates")
    if isinstance(non_replayable, list) and non_replayable:
        lines.append(
            "Non-replayable gates: " + ", ".join(f"{g} (not replayable from candles)" for g in non_replayable)
        )

    lines.append("LIMITS:")
    for lim in report["limits"]:
        lines.append(f"  - {lim}")
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Causal intraday replay using Upstox 1m history (no Telegram).")
    parser.add_argument("--from", dest="from_date", required=True, help="Start trading date (YYYY-MM-DD).")
    parser.add_argument("--to", dest="to_date", required=True, help="End trading date (YYYY-MM-DD).")
    parser.add_argument("--symbols", default="", help="Comma-separated NSE equity symbols (default: all active).")
    parser.add_argument("--db", default="storage/replay.db", help="Separate replay SQLite database path.")
    parser.add_argument("--source-db", default="", help="Read-only source DB for instruments (default: DATABASE_PATH).")
    parser.add_argument("--alert-delay-seconds", type=float, default=3.0, help="Simulated delay after candle close.")
    args = parser.parse_args(argv)

    settings = load_settings()
    start_day = date.fromisoformat(args.from_date)
    end_day = date.fromisoformat(args.to_date)
    symbols = [s.strip() for s in args.symbols.split(",") if s.strip()] or None
    source_db = Path(args.source_db) if args.source_db.strip() else settings.database_path
    replay_db = Path(args.db)

    report = asyncio.run(
        run_replay_from_upstox(
            settings=settings,
            source_db_path=source_db,
            replay_db_path=replay_db,
            start_day=start_day,
            end_day=end_day,
            symbols=symbols,
            alert_delay_seconds=args.alert_delay_seconds,
        )
    )
    print(format_replay_report(report))
    return 0


if __name__ == "__main__":
    sys.exit(main())
