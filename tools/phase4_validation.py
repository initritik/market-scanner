"""Phase 4 walk-forward validation harness for intraday quality gates.

Fetches historical Upstox V3 1m & daily candles once into a separate SQLite cache
database (chunked in <= 27-day ranges), then runs:
  - Baseline (all 12 gates off) with high signal caps (10000/10000)
  - One run per testable gate in enforce mode (all others off) with high caps
  - Chosen combination (selected strictly on the older 2/3) with high caps
  - Chosen combination once with the real configured caps (default 5/2)

Never modifies live scanner DB, never sends Telegram alerts, and never changes
any gate default in config.py or .env.example.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import sys
import time as time_mod
import zlib
from collections import deque
from collections.abc import Mapping, Sequence
from dataclasses import replace
from datetime import date, datetime, time, timedelta
from pathlib import Path
from typing import Any

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

import aiosqlite

from common.clock import IST, is_weekday, to_ist
from common.errors import DataValidationError, UpstoxAPIError
from common.models import Candle, Direction, Instrument, Section, Signal
from common.rate_limiter import AsyncRateLimiter
from config import Settings, load_settings
from indicators.technicals import calculate_tod_cumulative_rvol_baseline, compute_daily_baseline
from jobs.grading import MIN_SIGNIFICANT_SAMPLE, build_performance_stats, grade_intraday_signal_bars
from jobs.premarket import (
    _DAILY_CALENDAR_LOOKBACK_DAYS,
    _FUTURES_OI_LOOKBACK_DAYS,
    _MAX_1M_HISTORY_RANGE_DAYS,
)
from risk.charges import charges_rates_from_settings
from scanners.intraday import (
    IntradayScanner,
    evaluate_and_persist_intraday_bucket,
    iter_intraday_buckets,
)
from scanners.intraday_gates import GATE_NAMES, load_event_blocklist_with_status
from storage.db import Database
from storage.repositories import ScannerRepository
from tools.replay import (
    NON_REPLAYABLE_GATES,
    REPLAY_LIMITS,
    _MAX_FUTURES_OI_AGE_DAYS,
    _MAX_NEXT_FUTURES_EXPIRY_DAYS,
    _index_1m_bars,
    _iter_trading_days,
    _select_near_and_next_fut_for_day,
)
from upstox.candles import get_daily_candles, get_intraday_candles
from upstox.rest_client import UpstoxRestClient

logger = logging.getLogger(__name__)
_HIGH_CAP = 10_000

_GATE_TO_SETTING_FIELD: dict[str, str] = {
    "MARKET_TREND": "intraday_gate_market_trend",
    "RELATIVE_STRENGTH": "intraday_gate_relative_strength",
    "DAILY_TREND": "intraday_gate_daily_trend",
    "GAP": "intraday_gate_gap",
    "STOP_ATR": "intraday_gate_stop_atr",
    "ATR_ROOM": "intraday_gate_atr_room",
    "CANDLE_QUALITY": "intraday_gate_candle_quality",
    "BREAKOUT_VOLUME": "intraday_gate_breakout_volume",
    "CONFIRM_5M": "intraday_gate_confirm_5m",
    "VWAP_SLOPE": "intraday_gate_vwap_slope",
    "SPREAD": "intraday_gate_spread",
    "EVENT_BLOCK": "intraday_gate_event_block",
}


class _FastInMemoryRepo:
    """Minimal in-memory repository matching ScannerRepository semantics for multi-config replay."""

    def __init__(self) -> None:
        self._first_breakouts: dict[tuple[date, str, str], datetime] = {}
        self._alert_keys: set[str] = set()
        self._signals_by_day: dict[date, list[Signal]] = {}
        self._daily_counts: dict[date, int] = {}
        self._sector_dir_counts: dict[tuple[date, str, str], int] = {}
        self.cap_rejections: dict[str, int] = {
            "daily_signal_cap": 0,
            "pre_midday_signal_cap": 0,
            "sector_direction_cap": 0,
        }

    async def record_first_breakout(
        self, trading_day: date, instrument_key: str, direction: Direction | str, breakout_ts: datetime
    ) -> datetime:
        d_val = direction.value if isinstance(direction, Direction) else str(direction)
        key = (trading_day, instrument_key, d_val)
        existing = self._first_breakouts.get(key)
        ts_ist = to_ist(breakout_ts)
        if existing is None or ts_ist < existing:
            self._first_breakouts[key] = ts_ist
            return ts_ist
        return existing

    async def get_first_breakout(
        self, trading_day: date, instrument_key: str, direction: Direction | str
    ) -> datetime | None:
        d_val = direction.value if isinstance(direction, Direction) else str(direction)
        return self._first_breakouts.get((trading_day, instrument_key, d_val))

    async def get_daily_control(self, trading_day: date) -> dict[str, Any]:
        return {"mute_all": False, "daily_loss_locked": False}

    async def is_symbol_muted(self, trading_day: date, section: str, symbol: str) -> bool:
        return False

    async def record_intraday_candidate(self, candidate: Mapping[str, Any]) -> bool:
        return True

    async def insert_intraday_signal_if_allowed(
        self,
        signal: Signal,
        *,
        max_per_day: int | None = None,
        max_per_sector_direction: int | None = None,
        max_before_midday: int | None = None,
        midday_start: time | None = None,
    ) -> tuple[Signal | None, str | None]:
        alert_key = str(signal.metadata.get("alert_key") or f"{signal.trading_day}:{signal.section.value}:{signal.symbol}")
        if alert_key in self._alert_keys:
            return None, "duplicate_alert"
        if max_per_day is not None and max_per_day > 0:
            if self._daily_counts.get(signal.trading_day, 0) >= max_per_day:
                self.cap_rejections["daily_signal_cap"] += 1
                return None, "daily_signal_cap"
        if (
            max_before_midday is not None
            and max_before_midday > 0
            and midday_start is not None
            and to_ist(signal.timestamp).timetz().replace(tzinfo=None) < midday_start
        ):
            existing_day = self._signals_by_day.get(signal.trading_day, [])
            pre_midday_count = sum(
                1 for s in existing_day if to_ist(s.timestamp).timetz().replace(tzinfo=None) < midday_start
            )
            if pre_midday_count >= max_before_midday:
                self.cap_rejections["pre_midday_signal_cap"] += 1
                return None, "pre_midday_signal_cap"
        sector_norm = ScannerRepository._extract_signal_sector(signal.metadata)
        if max_per_sector_direction is not None and max_per_sector_direction > 0 and sector_norm is not None:
            sd_key = (signal.trading_day, signal.direction.value, sector_norm)
            if self._sector_dir_counts.get(sd_key, 0) >= max_per_sector_direction:
                self.cap_rejections["sector_direction_cap"] += 1
                return None, "sector_direction_cap"
        self._alert_keys.add(alert_key)
        self._signals_by_day.setdefault(signal.trading_day, []).append(signal)
        self._daily_counts[signal.trading_day] = self._daily_counts.get(signal.trading_day, 0) + 1
        if sector_norm is not None:
            sd_key = (signal.trading_day, signal.direction.value, sector_norm)
            self._sector_dir_counts[sd_key] = self._sector_dir_counts.get(sd_key, 0) + 1
        return signal, None

    def all_signals(self) -> list[Signal]:
        out: list[Signal] = []
        for day in sorted(self._signals_by_day):
            out.extend(self._signals_by_day[day])
        return out


class _NoopRiskManager:
    async def should_suppress_signal(self, section: Section) -> bool:
        return False

    async def check_sector_concentration(self, sector: str | None) -> dict[str, Any] | None:
        return None


def _settings_with_gates(
    base: Settings,
    *,
    enforced_gates: Sequence[str],
    max_per_day: int,
    max_per_sector_direction: int,
) -> Settings:
    enforced_set = {g.upper() for g in enforced_gates}
    overrides: dict[str, Any] = {
        "intraday_max_signals_per_day": max_per_day,
        "intraday_max_signals_per_sector_direction": max_per_sector_direction,
    }
    for gate_name, field_name in _GATE_TO_SETTING_FIELD.items():
        if gate_name in enforced_set and gate_name == "SPREAD":
            overrides[field_name] = "shadow"  # non-replayable: never reject in replay
        elif gate_name in enforced_set:
            overrides[field_name] = "enforce"
        else:
            overrides[field_name] = "off"
    return replace(base, **overrides)


def _has_historical_event_blocklist_dates(path: Path, trading_days: Sequence[date]) -> bool:
    if not path.is_file():
        return False
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError, TypeError, ValueError):
        return False
    if not isinstance(raw, dict):
        return False
    events_map = raw.get("events") if "events" in raw else raw
    if not isinstance(events_map, dict):
        return False
    day_strs = {d.isoformat() for d in trading_days}
    for k, vals in events_map.items():
        if k in day_strs and isinstance(vals, list) and any(isinstance(v, str) and v.strip() for v in vals):
            return True
    return False


def _prepare_day_stream(
    *,
    settings: Settings,
    day: date,
    equities: Sequence[Instrument],
    indices: Sequence[Instrument],
    futures_instruments: Sequence[Instrument],
    resolved_benchmark_key: str | None,
    daily_bars_by_key: Mapping[str, Sequence[Candle]],
    bars_by_key_day: Mapping[str, Mapping[date, Mapping[datetime, Candle]]],
    sorted_days_by_key: Mapping[str, Sequence[date]],
    fut_daily_by_key: Mapping[str, Sequence[Candle]] | None,
    fut_bars_by_key_day: Mapping[str, Mapping[date, Mapping[datetime, Candle]]],
    fut_by_month: dict[str, dict[str, int]],
) -> dict[str, Any]:
    """Precompute strictly causal breakout events for a single trading day (shared across gate configs)."""
    prev_daily_by_key: dict[str, list[Candle]] = {
        inst.instrument_key: sorted(
            (b for b in daily_bars_by_key.get(inst.instrument_key, ()) if to_ist(b.timestamp).date() < day),
            key=lambda b: b.timestamp,
        )
        for inst in (*indices, *equities)
    }
    nifty_prev_daily = prev_daily_by_key.get(resolved_benchmark_key or "", [])

    idx_pdc: dict[str, float] = {}
    for idx_inst in indices:
        hist = prev_daily_by_key.get(idx_inst.instrument_key, [])
        if hist:
            idx_pdc[idx_inst.instrument_key] = float(hist[-1].close)

    eq_baselines: dict[str, dict[str, Any]] = {}
    eq_rvol: dict[str, dict[str, Any]] = {}
    eq_near_fut: dict[str, Instrument | None] = {}
    eq_next_fut: dict[str, Instrument | None] = {}
    eq_prev_fut_bar: dict[str, Candle | None] = {}
    eq_prev_next_bar: dict[str, Candle | None] = {}

    sessions_needed = settings.intraday_rvol_lookback_sessions
    for eq in equities:
        hist = prev_daily_by_key.get(eq.instrument_key, [])
        if not hist:
            continue
        sec_hist = prev_daily_by_key.get(eq.sector_index_key or "", []) or None
        computed = compute_daily_baseline(hist, nifty_prev_daily, sec_hist)
        if computed.get("pdh") is None or computed.get("pdl") is None:
            continue

        near_fut, next_fut = _select_near_and_next_fut_for_day(eq, futures_instruments, day)
        eq_near_fut[eq.instrument_key] = near_fut
        eq_next_fut[eq.instrument_key] = next_fut
        prev_fut_bar: Candle | None = None
        if near_fut is not None and fut_daily_by_key:
            fhist = sorted(
                (b for b in fut_daily_by_key.get(near_fut.instrument_key, ()) if to_ist(b.timestamp).date() < day),
                key=lambda b: b.timestamp,
            )
            if fhist:
                prev_fut_bar = fhist[-1]
        eq_prev_fut_bar[eq.instrument_key] = prev_fut_bar

        prev_next_bar: Candle | None = None
        if next_fut is not None and fut_daily_by_key:
            nhist = sorted(
                (b for b in fut_daily_by_key.get(next_fut.instrument_key, ()) if to_ist(b.timestamp).date() < day),
                key=lambda b: b.timestamp,
            )
            if nhist:
                prev_next_bar = nhist[-1]
        eq_prev_next_bar[eq.instrument_key] = prev_next_bar

        prev_fut_oi = (
            prev_fut_bar.oi_close
            if (
                prev_fut_bar is not None
                and prev_fut_bar.oi_close is not None
                and (day - to_ist(prev_fut_bar.timestamp).date()).days <= _MAX_FUTURES_OI_AGE_DAYS
            )
            else None
        )
        eq_baselines[eq.instrument_key] = {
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

        eq_days = [d for d in sorted_days_by_key.get(eq.instrument_key, ()) if d < day][-sessions_needed:]
        eq_day_bucket = bars_by_key_day.get(eq.instrument_key, {})
        past_1m = [bar for prev_d in eq_days for bar in eq_day_bucket[prev_d].values()]
        eq_rvol[eq.instrument_key] = calculate_tod_cumulative_rvol_baseline(
            past_1m,
            sessions=sessions_needed,
            market_open=settings.market_open,
            market_close=settings.market_close,
        )

    idx_day_maps = {i.instrument_key: bars_by_key_day.get(i.instrument_key, {}).get(day, {}) for i in indices}
    eq_day_maps = {e.instrument_key: bars_by_key_day.get(e.instrument_key, {}).get(day, {}) for e in equities}
    fut_day_maps = {f.instrument_key: fut_bars_by_key_day.get(f.instrument_key, {}).get(day, {}) for f in futures_instruments}
    timestamps = sorted({ts for m in (*idx_day_maps.values(), *eq_day_maps.values()) for ts in m})

    month_key = day.strftime("%Y-%m")
    if timestamps:
        fut_by_month.setdefault(month_key, {"available": 0, "unavailable": 0})

    or_start = datetime.combine(day, settings.market_open, tzinfo=IST)
    or_end = or_start + timedelta(minutes=15)
    recent_len = max(
        settings.intraday_stop_lookback_minutes,
        settings.intraday_breakout_vol_lookback + 1,
        settings.intraday_vwap_slope_minutes + 1,
        10,
    )

    latest_idx_price: dict[str, float] = {}
    latest_idx_open: dict[str, float] = {}
    latest_fut_bar: dict[str, Candle] = {}
    latest_fut_ts: dict[str, datetime] = {}
    cum_vol: dict[str, int] = {eq.instrument_key: 0 for eq in equities}
    cum_pv: dict[str, float] = {eq.instrument_key: 0.0 for eq in equities}
    or_open: dict[str, float] = {}
    or_high: dict[str, float] = {}
    or_low: dict[str, float] = {}
    day_low_map: dict[str, float] = {}
    day_high_map: dict[str, float] = {}
    recent_1m: dict[str, deque[Candle]] = {eq.instrument_key: deque(maxlen=recent_len) for eq in equities}
    events: list[tuple[datetime, Instrument, Candle, dict[str, Any], dict[str, Any], dict[str, Any], dict[str, Any], list[Candle], float, float, float]] = []

    for ts in timestamps:
        alert_ts = ts + timedelta(minutes=1)
        minute_str = ts.strftime("%H:%M")

        for idx_inst in indices:
            idx_bar = idx_day_maps[idx_inst.instrument_key].get(ts)
            if idx_bar is not None:
                latest_idx_price[idx_inst.instrument_key] = float(idx_bar.close)
                if idx_inst.instrument_key not in latest_idx_open and or_start <= ts < or_end:
                    latest_idx_open[idx_inst.instrument_key] = float(idx_bar.open)

        for fut_inst in futures_instruments:
            fbar = fut_day_maps[fut_inst.instrument_key].get(ts)
            if fbar is not None:
                latest_fut_bar[fut_inst.instrument_key] = fbar
                latest_fut_ts[fut_inst.instrument_key] = ts

        index_state: dict[str, Any] = {}
        if resolved_benchmark_key and resolved_benchmark_key in latest_idx_price and resolved_benchmark_key in idx_pdc:
            index_state = {
                "ltp": latest_idx_price[resolved_benchmark_key],
                "previous_close": idx_pdc[resolved_benchmark_key],
            }
            if resolved_benchmark_key in latest_idx_open:
                index_state["open"] = latest_idx_open[resolved_benchmark_key]

        for eq in equities:
            key = eq.instrument_key
            bar = eq_day_maps[key].get(ts)
            if bar is None:
                continue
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
                if key not in or_open:
                    or_open[key] = causal_bar.open
                    or_high[key] = causal_bar.high
                    or_low[key] = causal_bar.low
                else:
                    if causal_bar.high > or_high[key]:
                        or_high[key] = causal_bar.high
                    if causal_bar.low < or_low[key]:
                        or_low[key] = causal_bar.low
            if key not in day_low_map or causal_bar.low < day_low_map[key]:
                day_low_map[key] = causal_bar.low
            if key not in day_high_map or causal_bar.high > day_high_map[key]:
                day_high_map[key] = causal_bar.high
            recent_1m[key].append(causal_bar)

            if alert_ts < or_end or key not in or_open:
                continue
            stored_bl = eq_baselines.get(key)
            if stored_bl is None:
                continue

            nearest_fut = eq_near_fut.get(key)
            prev_fut_bar = eq_prev_fut_bar.get(key)
            has_fut = (
                nearest_fut is not None
                and prev_fut_bar is not None
                and (day - to_ist(prev_fut_bar.timestamp).date()).days <= _MAX_FUTURES_OI_AGE_DAYS
                and nearest_fut.instrument_key in latest_fut_ts
                and latest_fut_ts[nearest_fut.instrument_key] >= ts
                and prev_fut_bar.oi_close is not None
                and latest_fut_bar[nearest_fut.instrument_key].oi_close is not None
            )
            if has_fut:
                fut_by_month[month_key]["available"] += 1
            else:
                fut_by_month[month_key]["unavailable"] += 1

            orh = or_high[key]
            orl = or_low[key]
            pdh = stored_bl["pdh"]
            pdl = stored_bl["pdl"]
            if not ((causal_bar.close > orh and causal_bar.close > pdh) or (causal_bar.close < orl and causal_bar.close < pdl)):
                continue

            rvol_info = eq_rvol.get(key)
            tod_val: float | None = None
            if rvol_info is not None and rvol_info.get("is_complete"):
                tod_val = rvol_info["baseline_by_minute"].get(minute_str)

            baseline = dict(stored_bl)
            baseline["orh"] = orh
            baseline["orl"] = orl
            baseline["today_open"] = or_open[key]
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

            futures_state: dict[str, Any] = {}
            if has_fut:
                assert nearest_fut is not None and prev_fut_bar is not None
                cur_fut_bar = latest_fut_bar[nearest_fut.instrument_key]
                assert prev_fut_bar.oi_close is not None and cur_fut_bar.oi_close is not None
                near_oi = int(cur_fut_bar.oi_close)
                near_prev_oi = int(prev_fut_bar.oi_close)
                oi_val = near_oi
                prev_oi_val = near_prev_oi
                oi_source = "near_only"
                next_fut = eq_next_fut.get(key)
                prev_next_bar = eq_prev_next_bar.get(key)
                if (
                    next_fut is not None
                    and prev_next_bar is not None
                    and to_ist(prev_next_bar.timestamp).date() == to_ist(prev_fut_bar.timestamp).date()
                    and prev_next_bar.oi_close is not None
                    and next_fut.instrument_key in latest_fut_ts
                    and latest_fut_ts[next_fut.instrument_key] >= ts
                ):
                    cur_next_bar = latest_fut_bar[next_fut.instrument_key]
                    if cur_next_bar.oi_close is not None:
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

            events.append(
                (
                    alert_ts,
                    eq,
                    causal_bar,
                    baseline,
                    dict(index_state),
                    sector_state,
                    futures_state,
                    list(recent_1m[key]),
                    or_open[key],
                    day_low_map[key],
                    day_high_map[key],
                )
            )

    return {"day": day, "mode": "events", "events": events}


def _prepare_day_buckets(
    *,
    settings: Settings,
    day: date,
    equities: Sequence[Instrument],
    indices: Sequence[Instrument],
    futures_instruments: Sequence[Instrument],
    resolved_benchmark_key: str | None,
    daily_bars_by_key: Mapping[str, Sequence[Candle]],
    bars_by_key_day: Mapping[str, Mapping[date, Mapping[datetime, Candle]]],
    sorted_days_by_key: Mapping[str, Sequence[date]],
    fut_daily_by_key: Mapping[str, Sequence[Candle]] | None,
    fut_bars_by_key_day: Mapping[str, Mapping[date, Mapping[datetime, Candle]]],
    fut_by_month: dict[str, dict[str, int]],
) -> dict[str, Any]:
    """Precompute strictly causal N-minute bucket snapshots shared across gate configs."""
    prev_daily_by_key: dict[str, list[Candle]] = {
        inst.instrument_key: sorted(
            (b for b in daily_bars_by_key.get(inst.instrument_key, ()) if to_ist(b.timestamp).date() < day),
            key=lambda b: b.timestamp,
        )
        for inst in (*indices, *equities)
    }
    nifty_prev_daily = prev_daily_by_key.get(resolved_benchmark_key or "", [])

    idx_pdc: dict[str, float] = {}
    for idx_inst in indices:
        hist = prev_daily_by_key.get(idx_inst.instrument_key, [])
        if hist:
            idx_pdc[idx_inst.instrument_key] = float(hist[-1].close)

    eq_baselines: dict[str, dict[str, Any]] = {}
    eq_rvol: dict[str, dict[str, Any]] = {}
    eq_near_fut: dict[str, Instrument | None] = {}
    eq_next_fut: dict[str, Instrument | None] = {}
    eq_prev_fut_bar: dict[str, Candle | None] = {}
    eq_prev_next_bar: dict[str, Candle | None] = {}
    sessions_needed = settings.intraday_rvol_lookback_sessions

    for eq in equities:
        hist = prev_daily_by_key.get(eq.instrument_key, [])
        if not hist:
            continue
        sec_hist = prev_daily_by_key.get(eq.sector_index_key or "", []) or None
        computed = compute_daily_baseline(hist, nifty_prev_daily, sec_hist)
        if computed.get("pdh") is None or computed.get("pdl") is None:
            continue
        near_fut, next_fut = _select_near_and_next_fut_for_day(eq, futures_instruments, day)
        eq_near_fut[eq.instrument_key] = near_fut
        eq_next_fut[eq.instrument_key] = next_fut
        prev_fut_bar: Candle | None = None
        if near_fut is not None and fut_daily_by_key:
            fhist = sorted(
                (b for b in fut_daily_by_key.get(near_fut.instrument_key, ()) if to_ist(b.timestamp).date() < day),
                key=lambda b: b.timestamp,
            )
            if fhist:
                prev_fut_bar = fhist[-1]
        eq_prev_fut_bar[eq.instrument_key] = prev_fut_bar
        prev_next_bar: Candle | None = None
        if next_fut is not None and fut_daily_by_key:
            nhist = sorted(
                (b for b in fut_daily_by_key.get(next_fut.instrument_key, ()) if to_ist(b.timestamp).date() < day),
                key=lambda b: b.timestamp,
            )
            if nhist:
                prev_next_bar = nhist[-1]
        eq_prev_next_bar[eq.instrument_key] = prev_next_bar
        prev_fut_oi = (
            prev_fut_bar.oi_close
            if (
                prev_fut_bar is not None
                and prev_fut_bar.oi_close is not None
                and (day - to_ist(prev_fut_bar.timestamp).date()).days <= _MAX_FUTURES_OI_AGE_DAYS
            )
            else None
        )
        eq_baselines[eq.instrument_key] = {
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
        eq_days = [d for d in sorted_days_by_key.get(eq.instrument_key, ()) if d < day][-sessions_needed:]
        eq_day_bucket = bars_by_key_day.get(eq.instrument_key, {})
        past_1m = [bar for prev_d in eq_days for bar in eq_day_bucket[prev_d].values()]
        eq_rvol[eq.instrument_key] = calculate_tod_cumulative_rvol_baseline(
            past_1m,
            sessions=sessions_needed,
            market_open=settings.market_open,
            market_close=settings.market_close,
        )

    idx_day_maps = {i.instrument_key: bars_by_key_day.get(i.instrument_key, {}).get(day, {}) for i in indices}
    eq_day_maps = {e.instrument_key: bars_by_key_day.get(e.instrument_key, {}).get(day, {}) for e in equities}
    fut_day_maps = {f.instrument_key: fut_bars_by_key_day.get(f.instrument_key, {}).get(day, {}) for f in futures_instruments}
    timestamps = sorted({ts for m in (*idx_day_maps.values(), *eq_day_maps.values()) for ts in m})
    month_key = day.strftime("%Y-%m")
    if timestamps:
        fut_by_month.setdefault(month_key, {"available": 0, "unavailable": 0})

    or_start = datetime.combine(day, settings.market_open, tzinfo=IST)
    or_end = or_start + timedelta(minutes=15)
    recent_len = settings.intraday_interval_minutes + max(
        settings.intraday_stop_lookback_minutes,
        settings.intraday_breakout_vol_lookback + 1,
        settings.intraday_vwap_slope_minutes + 1,
        15,
    )

    latest_idx_price: dict[str, float] = {}
    latest_idx_ts: dict[str, datetime] = {}
    latest_idx_open: dict[str, float] = {}
    latest_fut_bar: dict[str, Candle] = {}
    latest_fut_ts: dict[str, datetime] = {}
    cum_vol: dict[str, int] = {eq.instrument_key: 0 for eq in equities}
    cum_pv: dict[str, float] = {eq.instrument_key: 0.0 for eq in equities}
    or_open: dict[str, float] = {}
    or_high: dict[str, float] = {}
    or_low: dict[str, float] = {}
    session_open_map: dict[str, float] = {}
    day_low_map: dict[str, float] = {}
    day_high_map: dict[str, float] = {}
    recent_1m: dict[str, deque[Candle]] = {eq.instrument_key: deque(maxlen=recent_len) for eq in equities}
    eq_by_key = {e.instrument_key: e for e in equities}
    bucket_snapshots: list[dict[str, Any]] = []
    ts_idx = 0

    for bucket_start, bucket_end in iter_intraday_buckets(
        day, settings.market_open, settings.market_close, settings.intraday_interval_minutes
    ):
        bucket_bars: dict[str, list[Candle]] = {}
        while ts_idx < len(timestamps) and timestamps[ts_idx] < bucket_end:
            ts = timestamps[ts_idx]
            ts_idx += 1
            for idx_inst in indices:
                idx_bar = idx_day_maps[idx_inst.instrument_key].get(ts)
                if idx_bar is not None:
                    latest_idx_price[idx_inst.instrument_key] = float(idx_bar.close)
                    latest_idx_ts[idx_inst.instrument_key] = ts
                    if idx_inst.instrument_key not in latest_idx_open and or_start <= ts < or_end:
                        latest_idx_open[idx_inst.instrument_key] = float(idx_bar.open)
            for fut_inst in futures_instruments:
                fbar = fut_day_maps[fut_inst.instrument_key].get(ts)
                if fbar is not None:
                    latest_fut_bar[fut_inst.instrument_key] = fbar
                    latest_fut_ts[fut_inst.instrument_key] = ts
            for eq in equities:
                key = eq.instrument_key
                bar = eq_day_maps[key].get(ts)
                if bar is None:
                    continue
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
                    if key not in or_open:
                        or_open[key] = causal_bar.open
                        or_high[key] = causal_bar.high
                        or_low[key] = causal_bar.low
                    else:
                        if causal_bar.high > or_high[key]:
                            or_high[key] = causal_bar.high
                        if causal_bar.low < or_low[key]:
                            or_low[key] = causal_bar.low
                if key not in day_low_map or causal_bar.low < day_low_map[key]:
                    day_low_map[key] = causal_bar.low
                if key not in day_high_map or causal_bar.high > day_high_map[key]:
                    day_high_map[key] = causal_bar.high
                recent_1m[key].append(causal_bar)
                if bucket_start <= ts < bucket_end:
                    bucket_bars.setdefault(key, []).append(causal_bar)

        if not bucket_bars:
            continue

        or_complete = bucket_end > or_end
        contexts: dict[str, dict[str, Any]] = {}
        or_snap: dict[str, dict[str, Any]] = {}
        active_eq_in_bucket: list[Instrument] = []
        for key, b_list in bucket_bars.items():
            eq = eq_by_key[key]
            active_eq_in_bucket.append(eq)
            stored_bl = eq_baselines.get(key)
            if stored_bl is None:
                continue
            if or_complete and key in or_open:
                or_snap[key] = {
                    "trading_day": day,
                    "open": or_open[key],
                    "high": or_high[key],
                    "low": or_low[key],
                }
            last_bar = b_list[-1]
            last_bar_ts = to_ist(last_bar.timestamp)
            nearest_fut = eq_near_fut.get(key)
            prev_fut_bar = eq_prev_fut_bar.get(key)
            has_fut = (
                nearest_fut is not None
                and prev_fut_bar is not None
                and (day - to_ist(prev_fut_bar.timestamp).date()).days <= _MAX_FUTURES_OI_AGE_DAYS
                and nearest_fut.instrument_key in latest_fut_ts
                and latest_fut_ts[nearest_fut.instrument_key] >= last_bar_ts
                and prev_fut_bar.oi_close is not None
                and latest_fut_bar[nearest_fut.instrument_key].oi_close is not None
            )
            if has_fut:
                fut_by_month[month_key]["available"] += 1
            else:
                fut_by_month[month_key]["unavailable"] += 1
            futures_state: dict[str, Any] = {}
            if has_fut:
                assert nearest_fut is not None and prev_fut_bar is not None
                cur_fut_bar = latest_fut_bar[nearest_fut.instrument_key]
                assert prev_fut_bar.oi_close is not None and cur_fut_bar.oi_close is not None
                near_oi = int(cur_fut_bar.oi_close)
                near_prev_oi = int(prev_fut_bar.oi_close)
                oi_val, prev_oi_val, oi_source = near_oi, near_prev_oi, "near_only"
                next_fut = eq_next_fut.get(key)
                prev_next_bar = eq_prev_next_bar.get(key)
                if (
                    next_fut is not None
                    and prev_next_bar is not None
                    and to_ist(prev_next_bar.timestamp).date() == to_ist(prev_fut_bar.timestamp).date()
                    and prev_next_bar.oi_close is not None
                    and next_fut.instrument_key in latest_fut_ts
                    and latest_fut_ts[next_fut.instrument_key] >= last_bar_ts
                ):
                    cur_next_bar = latest_fut_bar[next_fut.instrument_key]
                    if cur_next_bar.oi_close is not None:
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

            def _mk_idx(idx_key: str | None) -> dict[str, Any]:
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
                if or_complete and idx_key in latest_idx_open:
                    st["open"] = latest_idx_open[idx_key]
                return st

            baseline = dict(stored_bl)
            resolved_open = session_open_map.get(key, b_list[0].open) if not or_complete else or_open.get(key, session_open_map.get(key, b_list[0].open))
            baseline["today_open"] = resolved_open
            baseline["cumulative_volume"] = cum_vol[key]
            rvol_info = eq_rvol.get(key)
            if rvol_info is not None and rvol_info.get("is_complete"):
                tod_val = rvol_info["baseline_by_minute"].get(last_bar_ts.strftime("%H:%M"))
                if tod_val is not None:
                    baseline["tod_rvol_baseline_volume"] = tod_val
            contexts[key] = {
                "baseline": baseline,
                "index_state": _mk_idx(resolved_benchmark_key),
                "sector_state": _mk_idx(eq.sector_index_key),
                "futures_state": futures_state,
                "recent_1m_bars": list(recent_1m[key]),
                "current_price": last_bar.close,
                "today_open": resolved_open,
                "day_low": day_low_map.get(key),
                "day_high": day_high_map.get(key),
                "quote_state": None,
            }

        bucket_snapshots.append(
            {
                "bucket_start": bucket_start,
                "bucket_end": bucket_end,
                "instruments": active_eq_in_bucket,
                "bars": bucket_bars,
                "baselines": eq_baselines,
                "opening_ranges": or_snap,
                "contexts": contexts,
            }
        )

    return {"day": day, "mode": "buckets", "buckets": bucket_snapshots}


async def _run_single_config(
    *,
    config_name: str,
    settings: Settings,
    day_streams: Sequence[Mapping[str, Any]],
    bars_by_key_day: Mapping[str, Mapping[date, Mapping[datetime, Candle]]],
    alert_delay_seconds: float,
    train_days_set: frozenset[date],
    holdout_days_set: frozenset[date],
    warned_missing_event_days: set[date] | None = None,
) -> dict[str, Any]:
    t0 = time_mod.monotonic()
    repo = _FastInMemoryRepo()
    scanner = IntradayScanner(settings, repo, _NoopRiskManager(), feed_is_safe=lambda: True)  # type: ignore[arg-type]
    charges_rates = charges_rates_from_settings(settings)
    warned_days = warned_missing_event_days if warned_missing_event_days is not None else set()

    for stream in day_streams:
        day: date = stream["day"]
        day_event_blocked, bl_status = load_event_blocklist_with_status(settings.event_blocklist_path, day)
        if (
            bl_status == "missing_date"
            and settings.intraday_gate_event_block != "off"
            and day not in warned_days
        ):
            warned_days.add(day)
            logger.warning(
                "Event blocklist %s has no entry for %s (EVENT_BLOCK=%s); treating as unknown (N/A). "
                "Add '%s': [] if checked with no events; in enforce mode a missing date rejects every signal.",
                settings.event_blocklist_path,
                day.isoformat(),
                settings.intraday_gate_event_block,
                day.isoformat(),
            )
        if stream.get("mode") == "buckets":
            for snap in stream["buckets"]:
                bucket_start: datetime = snap["bucket_start"]
                bucket_end: datetime = snap["bucket_end"]
                sim_sent_at = bucket_end + timedelta(seconds=max(0.0, alert_delay_seconds))

                async def _get_bl(eq: Instrument, _snap: Mapping[str, Any] = snap) -> dict[str, Any] | None:
                    return _snap["baselines"].get(eq.instrument_key)

                async def _build_ctx(
                    eq: Instrument,
                    bars_in_b: Sequence[Candle],
                    last_bar: Candle,
                    pre_or_mode: bool,
                    _snap: Mapping[str, Any] = snap,
                ) -> dict[str, Any]:
                    ctx = dict(_snap["contexts"][eq.instrument_key])
                    ctx["event_blocked_symbols"] = day_event_blocked
                    return ctx

                def _on_sig(sig: Signal, _sent_at: datetime = sim_sent_at) -> None:
                    day_list = repo._signals_by_day[day]
                    for idx_s in range(len(day_list) - 1, -1, -1):
                        if day_list[idx_s].id == sig.id:
                            day_list[idx_s] = replace(sig, alert_sent_at=_sent_at)
                            break

                await evaluate_and_persist_intraday_bucket(
                    settings=settings,
                    scanner=scanner,
                    repository=repo,
                    trading_day=day,
                    bucket_start=bucket_start,
                    bucket_end=bucket_end,
                    instruments=snap["instruments"],
                    get_bars=lambda eq, _snap=snap: _snap["bars"].get(eq.instrument_key, ()),
                    get_baseline=_get_bl,
                    get_opening_range=lambda eq, _snap=snap: _snap["opening_ranges"].get(eq.instrument_key),
                    build_eval_context=_build_ctx,
                    is_stream_safe=lambda: True,
                    on_signal=_on_sig,
                )
            continue

        alerted_today: set[str] = set()
        for (
            alert_ts,
            eq,
            causal_bar,
            baseline,
            index_state,
            sector_state,
            futures_state,
            recent_bars,
            today_open,
            day_low,
            day_high,
        ) in stream["events"]:
            if eq.instrument_key in alerted_today:
                continue
            sim_sent_at = alert_ts + timedelta(seconds=max(0.0, alert_delay_seconds))
            sig = await scanner.evaluate_completed_candle(
                instrument=eq,
                candle=causal_bar,
                baseline=baseline,
                index_state=index_state,
                sector_state=sector_state,
                futures_state=futures_state,
                recent_1m_bars=recent_bars,
                current_price=causal_bar.close,
                today_open=today_open,
                day_low=day_low,
                day_high=day_high,
                quote_state=None,
                event_blocked_symbols=day_event_blocked,
            )
            if sig is not None:
                alerted_today.add(eq.instrument_key)
                repo._signals_by_day[day][-1] = replace(sig, alert_sent_at=sim_sent_at)

    # Grade all emitted signals with the exact shared live grading function.
    graded_signals: list[Signal] = []
    for sig in repo.all_signals():
        day_bars = list(bars_by_key_day.get(sig.instrument_key, {}).get(sig.trading_day, {}).values())
        res = grade_intraday_signal_bars(sig, day_bars, settings, charges_rates=charges_rates)
        if res is None:
            continue
        outcome, details = res
        graded_signals.append(
            replace(
                sig,
                graded_outcome=outcome,
                metadata={**sig.metadata, "grading": details},
            )
        )

    train_sigs = [s for s in graded_signals if s.trading_day in train_days_set]
    holdout_sigs = [s for s in graded_signals if s.trading_day in holdout_days_set]
    print(
        f"[config] {config_name}: sig={len(graded_signals)} "
        f"(train={len(train_sigs)}, holdout={len(holdout_sigs)}) in {time_mod.monotonic() - t0:.1f}s",
        flush=True,
    )
    return {
        "name": config_name,
        "enforced_gates": [
            g for g in GATE_NAMES if getattr(settings, _GATE_TO_SETTING_FIELD[g]) == "enforce"
        ],
        "max_signals_per_day": settings.intraday_max_signals_per_day,
        "max_signals_per_sector_direction": settings.intraday_max_signals_per_sector_direction,
        "cap_rejections": dict(repo.cap_rejections),
        "full": build_performance_stats(graded_signals, market_open=settings.market_open)["overall"],
        "train": build_performance_stats(train_sigs, market_open=settings.market_open)["overall"],
        "holdout": build_performance_stats(holdout_sigs, market_open=settings.market_open)["overall"],
    }


async def run_phase4_validation(
    *,
    settings: Settings,
    instruments: Sequence[Instrument],
    trading_days: Sequence[date],
    daily_bars_by_key: Mapping[str, Sequence[Candle]],
    intraday_1m_by_key: Mapping[str, Sequence[Candle]],
    futures_instruments: Sequence[Instrument] = (),
    futures_daily_by_key: Mapping[str, Sequence[Candle]] | None = None,
    futures_1m_by_key: Mapping[str, Sequence[Candle]] | None = None,
    benchmark_key: str | None = None,
    alert_delay_seconds: float = 3.0,
    min_sample_for_selection: int = MIN_SIGNIFICANT_SAMPLE,
) -> dict[str, Any]:
    """Run Phase 4 validation: baseline, single-gate runs (high caps), combo (high + real caps)."""
    ordered_days = sorted({d for d in trading_days if is_weekday(d)})
    split_idx = (len(ordered_days) * 2) // 3
    train_days = ordered_days[:split_idx]
    holdout_days = ordered_days[split_idx:]
    train_set = frozenset(train_days)
    holdout_set = frozenset(holdout_days)

    equities = [i for i in instruments if i.active and i.segment == "NSE_EQ"]
    indices = [i for i in instruments if i.active and i.segment == "NSE_INDEX"]
    resolved_benchmark = benchmark_key or (indices[0].instrument_key if indices else None)

    bars_by_key_day = _index_1m_bars(instruments, intraday_1m_by_key, settings)
    fut_bars_by_key_day = _index_1m_bars(futures_instruments, futures_1m_by_key, settings)

    # Identify untestable gates transparently.
    non_testable: dict[str, str] = {
        "SPREAD": "Historical bid/ask quotes are unavailable (not replayable from candles; enforce overridden to shadow).",
    }
    if not _has_historical_event_blocklist_dates(settings.event_blocklist_path, ordered_days):
        non_testable["EVENT_BLOCK"] = (
            f"Event blocklist ({settings.event_blocklist_path.name}) has no historical dates inside "
            f"{ordered_days[0].isoformat() if ordered_days else 'N/A'}..{ordered_days[-1].isoformat() if ordered_days else 'N/A'}."
        )
    testable_gates = [g for g in GATE_NAMES if g not in non_testable]

    sorted_days_by_key = {k: sorted(day_map) for k, day_map in bars_by_key_day.items()}
    fut_by_month: dict[str, dict[str, int]] = {}
    t_prep = time_mod.monotonic()
    day_streams: list[dict[str, Any]] = []
    for d_idx, day in enumerate(ordered_days, start=1):
        prep_fn = _prepare_day_buckets if settings.intraday_interval_minutes > 1 else _prepare_day_stream
        day_streams.append(
            prep_fn(
                settings=settings,
                day=day,
                equities=equities,
                indices=indices,
                futures_instruments=futures_instruments,
                resolved_benchmark_key=resolved_benchmark,
                daily_bars_by_key=daily_bars_by_key,
                bars_by_key_day=bars_by_key_day,
                sorted_days_by_key=sorted_days_by_key,
                fut_daily_by_key=futures_daily_by_key,
                fut_bars_by_key_day=fut_bars_by_key_day,
                fut_by_month=fut_by_month,
            )
        )
        if d_idx % 25 == 0 or d_idx == len(ordered_days):
            item_count = sum(
                len(s["buckets"]) if s.get("mode") == "buckets" else len(s["events"]) for s in day_streams
            )
            print(
                f"[prepare] {d_idx}/{len(ordered_days)} days in {time_mod.monotonic() - t_prep:.1f}s "
                f"(items={item_count})",
                flush=True,
            )
    futures_by_month = dict(sorted(fut_by_month.items()))
    months_without_futures = [m for m, info in futures_by_month.items() if info["available"] == 0]

    warned_missing_event_days: set[date] = set()
    # 1. Baseline (all gates off, high caps).
    baseline_settings = _settings_with_gates(
        settings,
        enforced_gates=(),
        max_per_day=_HIGH_CAP,
        max_per_sector_direction=_HIGH_CAP,
    )
    baseline = await _run_single_config(
        config_name="BASELINE_ALL_OFF",
        settings=baseline_settings,
        day_streams=day_streams,
        bars_by_key_day=bars_by_key_day,
        alert_delay_seconds=alert_delay_seconds,
        train_days_set=train_set,
        holdout_days_set=holdout_set,
        warned_missing_event_days=warned_missing_event_days,
    )

    # 2. Single-gate runs (each testable gate alone, high caps).
    single_gate_results: list[dict[str, Any]] = []
    chosen_combo_gates: list[str] = []
    base_train_exp = baseline["train"]["expectancy_net_r"]
    base_hold_exp = baseline["holdout"]["expectancy_net_r"]

    for gate in testable_gates:
        g_settings = _settings_with_gates(
            settings,
            enforced_gates=(gate,),
            max_per_day=_HIGH_CAP,
            max_per_sector_direction=_HIGH_CAP,
        )
        res = await _run_single_config(
            config_name=f"ONLY_{gate}",
            settings=g_settings,
            day_streams=day_streams,
            bars_by_key_day=bars_by_key_day,
            alert_delay_seconds=alert_delay_seconds,
            train_days_set=train_set,
            holdout_days_set=holdout_set,
            warned_missing_event_days=warned_missing_event_days,
        )
        tr_exp = res["train"]["expectancy_net_r"]
        ho_exp = res["holdout"]["expectancy_net_r"]
        tr_trig = int(res["train"]["triggered"])
        ho_trig = int(res["holdout"]["triggered"])

        res["delta_train_exp_r"] = (
            round(tr_exp - base_train_exp, 4) if (tr_exp is not None and base_train_exp is not None) else None
        )
        res["delta_holdout_exp_r"] = (
            round(ho_exp - base_hold_exp, 4) if (ho_exp is not None and base_hold_exp is not None) else None
        )

        # Selection uses STRICTLY the older two thirds (never holdout!).
        if (
            tr_trig >= min_sample_for_selection
            and tr_exp is not None
            and base_train_exp is not None
            and tr_exp > base_train_exp
        ):
            chosen_combo_gates.append(gate)

        # Final recommendation checks BOTH older 2/3 AND untouched holdout with sufficient trades.
        if tr_trig < min_sample_for_selection or ho_trig < min_sample_for_selection:
            rec = "shadow (insufficient sample)"
        elif (
            tr_exp is not None
            and base_train_exp is not None
            and ho_exp is not None
            and base_hold_exp is not None
            and tr_exp > base_train_exp
            and ho_exp > base_hold_exp
        ):
            rec = "enforce"
        elif (
            tr_exp is not None
            and base_train_exp is not None
            and ho_exp is not None
            and base_hold_exp is not None
            and tr_exp <= base_train_exp
            and ho_exp <= base_hold_exp
        ):
            rec = "shadow (remove candidate)"
        else:
            rec = "shadow"
        res["recommendation"] = rec
        single_gate_results.append(res)

    # 3. Chosen combination (high caps for apples-to-apples comparison vs baseline/single gates).
    combo_high_settings = _settings_with_gates(
        settings,
        enforced_gates=chosen_combo_gates,
        max_per_day=_HIGH_CAP,
        max_per_sector_direction=_HIGH_CAP,
    )
    combo_high = await _run_single_config(
        config_name="CHOSEN_COMBO_HIGH_CAPS",
        settings=combo_high_settings,
        day_streams=day_streams,
        bars_by_key_day=bars_by_key_day,
        alert_delay_seconds=alert_delay_seconds,
        train_days_set=train_set,
        holdout_days_set=holdout_set,
        warned_missing_event_days=warned_missing_event_days,
    )

    # 4. Chosen combination ONCE with the real configured caps.
    combo_real_settings = _settings_with_gates(
        settings,
        enforced_gates=chosen_combo_gates,
        max_per_day=settings.intraday_max_signals_per_day,
        max_per_sector_direction=settings.intraday_max_signals_per_sector_direction,
    )
    combo_real = await _run_single_config(
        config_name="CHOSEN_COMBO_REAL_CAPS",
        settings=combo_real_settings,
        day_streams=day_streams,
        bars_by_key_day=bars_by_key_day,
        alert_delay_seconds=alert_delay_seconds,
        train_days_set=train_set,
        holdout_days_set=holdout_set,
        warned_missing_event_days=warned_missing_event_days,
    )

    return {
        "period": {
            "start_day": ordered_days[0].isoformat() if ordered_days else None,
            "end_day": ordered_days[-1].isoformat() if ordered_days else None,
            "trading_days": len(ordered_days),
            "train_start": train_days[0].isoformat() if train_days else None,
            "train_end": train_days[-1].isoformat() if train_days else None,
            "train_days": len(train_days),
            "holdout_start": holdout_days[0].isoformat() if holdout_days else None,
            "holdout_end": holdout_days[-1].isoformat() if holdout_days else None,
            "holdout_days": len(holdout_days),
        },
        "universe": {
            "equities": len(equities),
            "indices": len(indices),
            "futures": len(futures_instruments),
        },
        "high_caps": {
            "max_per_day": _HIGH_CAP,
            "max_per_sector_direction": _HIGH_CAP,
        },
        "real_caps": {
            "max_per_day": settings.intraday_max_signals_per_day,
            "max_per_sector_direction": settings.intraday_max_signals_per_sector_direction,
        },
        "min_sample_for_enforce": min_sample_for_selection,
        "futures_by_month": futures_by_month,
        "months_without_futures": months_without_futures,
        "non_testable_gates": non_testable,
        "testable_gates": testable_gates,
        "baseline": baseline,
        "single_gates": single_gate_results,
        "chosen_combo_gates": chosen_combo_gates,
        "chosen_combo_high_caps": combo_high,
        "chosen_combo_real_caps": combo_real,
        "limits": list(REPLAY_LIMITS),
    }


def _fmt_stat_row(s: Mapping[str, Any]) -> str:
    exp = f"{s['expectancy_net_r']:+.4f}R" if s.get("expectancy_net_r") is not None else "N/A"
    ci = s.get("expectancy_ci_95")
    ci_str = f"[{ci[0]:+.4f},{ci[1]:+.4f}]" if isinstance(ci, list) and len(ci) == 2 else "N/A"
    pf = f"{s['profit_factor']:.2f}" if s.get("profit_factor") is not None else "N/A"
    wr = f"{s['win_rate_pct']:.1f}%" if s.get("win_rate_pct") is not None else "N/A"
    return (
        f"sig={s['signals']} trig={s['triggered']} W/L/E={s['wins']}/{s['losses']}/{s['expired']} "
        f"WR={wr} expR={exp} CI95={ci_str} PF={pf} maxDD={s['max_drawdown_r']:.2f}R netR={s['total_net_r']:+.2f}R"
    )


def format_phase4_report(report: Mapping[str, Any]) -> str:
    p = report["period"]
    u = report["universe"]
    lines = [
        "# Phase 4 Intraday Gate Validation Report",
        "",
        f"- **Period:** `{p['start_day']}` to `{p['end_day']}` ({p['trading_days']} trading days)",
        f"- **Older 2/3 (selection):** `{p['train_start']}` to `{p['train_end']}` ({p['train_days']} days)",
        f"- **Newest 1/3 (untouched holdout):** `{p['holdout_start']}` to `{p['holdout_end']}` ({p['holdout_days']} days)",
        f"- **Universe:** {u['equities']} equities, {u['indices']} indices, {u['futures']} active futures contracts",
        f"- **Per-gate caps (high):** day={report['high_caps']['max_per_day']}, sector+dir={report['high_caps']['max_per_sector_direction']}",
        f"- **Real caps:** day={report['real_caps']['max_per_day']}, sector+dir={report['real_caps']['max_per_sector_direction']}",
        f"- **Minimum triggered trades for `enforce`:** {report['min_sample_for_enforce']} in BOTH periods",
        "",
        "## Months With No Futures Data",
        "- " + (", ".join(report["months_without_futures"]) if report["months_without_futures"] else "None"),
        "",
        "## Gates That Could Not Be Tested",
    ]
    for g, reason in report["non_testable_gates"].items():
        lines.append(f"- `{g}`: {reason}")

    lines.extend(["", "## Results (Older 2/3 vs Untouched Holdout)"])
    for label, entry in [
        ("BASELINE (all gates off, high caps)", report["baseline"]),
        *((f"ONLY `{e['name'].removeprefix('ONLY_')}` (high caps)", e) for e in report["single_gates"]),
        (
            f"CHOSEN COMBO ({', '.join(report['chosen_combo_gates']) or 'none'}, high caps)",
            report["chosen_combo_high_caps"],
        ),
        (
            f"CHOSEN COMBO ({', '.join(report['chosen_combo_gates']) or 'none'}, real caps {report['real_caps']['max_per_day']}/{report['real_caps']['max_per_sector_direction']})",
            report["chosen_combo_real_caps"],
        ),
    ]:
        lines.append(f"\n### {label}")
        lines.append(f"- Full: {_fmt_stat_row(entry['full'])}")
        lines.append(f"- Older 2/3: {_fmt_stat_row(entry['train'])}")
        lines.append(f"- Holdout 1/3: {_fmt_stat_row(entry['holdout'])}")
        if "recommendation" in entry:
            dt = f"{entry['delta_train_exp_r']:+.4f}R" if entry.get("delta_train_exp_r") is not None else "N/A"
            dh = f"{entry['delta_holdout_exp_r']:+.4f}R" if entry.get("delta_holdout_exp_r") is not None else "N/A"
            lines.append(f"- Delta vs baseline: train={dt}, holdout={dh} | Recommendation: **{entry['recommendation']}**")
        if entry.get("cap_rejections") and any(entry["cap_rejections"].values()):
            lines.append(f"- Cap rejections: {entry['cap_rejections']}")

    lines.extend(["", "## Limits"])
    for lim in report["limits"]:
        lines.append(f"- {lim}")
    return "\n".join(lines)


# --- Resumable SQLite candle cache for Upstox V3 <= 27-day chunked fetches ---

def _encode_candles(candles: Sequence[Candle]) -> bytes:
    payload = [
        [
            c.instrument_key,
            to_ist(c.timestamp).isoformat(),
            c.interval,
            c.open,
            c.high,
            c.low,
            c.close,
            c.volume,
            c.vwap,
            c.oi_open,
            c.oi_close,
            c.oi_delta,
        ]
        for c in candles
    ]
    return zlib.compress(json.dumps(payload).encode("utf-8"), level=6)


def _decode_candles(blob: bytes) -> list[Candle]:
    rows = json.loads(zlib.decompress(blob).decode("utf-8"))
    return [
        Candle(
            instrument_key=r[0],
            timestamp=to_ist(datetime.fromisoformat(r[1])),
            interval=r[2],
            open=r[3],
            high=r[4],
            low=r[5],
            close=r[6],
            volume=r[7],
            vwap=r[8],
            oi_open=r[9],
            oi_close=r[10],
            oi_delta=r[11],
        )
        for r in rows
    ]


async def _fetch_cached_daily(
    cache_conn: aiosqlite.Connection,
    client: UpstoxRestClient,
    instrument_key: str,
    start_day: date,
    end_day: date,
) -> list[Candle]:
    s_iso, e_iso = start_day.isoformat(), end_day.isoformat()
    async with cache_conn.execute(
        "SELECT payload FROM candle_chunks WHERE instrument_key=? AND interval='1d' AND chunk_start=? AND chunk_end=?",
        (instrument_key, s_iso, e_iso),
    ) as cur:
        row = await cur.fetchone()
    if row is not None:
        return _decode_candles(row[0])
    bars = await get_daily_candles(client, instrument_key, start_day, end_day)
    await cache_conn.execute(
        "INSERT OR REPLACE INTO candle_chunks VALUES (?, '1d', ?, ?, ?)",
        (instrument_key, s_iso, e_iso, _encode_candles(bars)),
    )
    await cache_conn.commit()
    return bars


async def _fetch_cached_1m_chunked(
    cache_conn: aiosqlite.Connection,
    client: UpstoxRestClient,
    instrument_key: str,
    start_day: date,
    end_day: date,
) -> list[Candle]:
    by_ts: dict[datetime, Candle] = {}
    cursor = start_day
    while cursor <= end_day:
        chunk_end = min(end_day, cursor + timedelta(days=_MAX_1M_HISTORY_RANGE_DAYS))
        s_iso, e_iso = cursor.isoformat(), chunk_end.isoformat()
        async with cache_conn.execute(
            "SELECT payload FROM candle_chunks WHERE instrument_key=? AND interval='1m' AND chunk_start=? AND chunk_end=?",
            (instrument_key, s_iso, e_iso),
        ) as cur:
            row = await cur.fetchone()
        if row is not None:
            bars = _decode_candles(row[0])
        else:
            bars = await get_intraday_candles(client, instrument_key, "minutes", 1, cursor, chunk_end)
            await cache_conn.execute(
                "INSERT OR REPLACE INTO candle_chunks VALUES (?, '1m', ?, ?, ?)",
                (instrument_key, s_iso, e_iso, _encode_candles(bars)),
            )
            await cache_conn.commit()
        for bar in bars:
            by_ts[to_ist(bar.timestamp)] = bar
        cursor = chunk_end + timedelta(days=1)
    return [by_ts[ts] for ts in sorted(by_ts)]


async def fetch_and_run_phase4(
    *,
    settings: Settings,
    source_db_path: Path,
    cache_db_path: Path,
    start_day: date,
    end_day: date,
    symbols: Sequence[str] | None = None,
    min_request_interval_seconds: float = 0.25,
    include_futures: bool = True,
) -> dict[str, Any]:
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
        selected_eq = [i for i in all_eq if i.trading_symbol.strip().upper() in wanted]
    else:
        selected_eq = all_eq

    selected_eq_keys = {i.instrument_key for i in selected_eq}
    selected_eq_syms = {i.trading_symbol.strip().upper() for i in selected_eq}
    futures_instruments = (
        [
            inst
            for inst in all_fo
            if inst.active
            and inst.instrument_type == "FUT"
            and inst.expiry_date is not None
            and start_day <= inst.expiry_date <= end_day + timedelta(days=_MAX_NEXT_FUTURES_EXPIRY_DAYS)
            and (
                (inst.underlying_key is not None and inst.underlying_key in selected_eq_keys)
                or (inst.underlying_symbol is not None and inst.underlying_symbol.strip().upper() in selected_eq_syms)
            )
        ]
        if include_futures
        else []
    )
    sector_keys = {i.sector_index_key for i in selected_eq if i.sector_index_key}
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

    cache_db_path.parent.mkdir(parents=True, exist_ok=True)
    cache_conn = await aiosqlite.connect(str(cache_db_path))
    await cache_conn.execute(
        """
        CREATE TABLE IF NOT EXISTS candle_chunks (
            instrument_key TEXT NOT NULL,
            interval TEXT NOT NULL,
            chunk_start TEXT NOT NULL,
            chunk_end TEXT NOT NULL,
            payload BLOB NOT NULL,
            PRIMARY KEY (instrument_key, interval, chunk_start, chunk_end)
        )
        """
    )
    await cache_conn.commit()

    rate_limiter = AsyncRateLimiter(min_request_interval_seconds)
    client = UpstoxRestClient(settings, rate_limiter=rate_limiter)
    daily_bars: dict[str, list[Candle]] = {}
    minute_bars: dict[str, list[Candle]] = {}
    fut_daily: dict[str, list[Candle]] = {}
    fut_1m: dict[str, list[Candle]] = {}
    fetch_errors = 0

    try:
        for idx, inst in enumerate(instruments, start=1):
            try:
                daily_bars[inst.instrument_key] = await _fetch_cached_daily(
                    cache_conn, client, inst.instrument_key, daily_start, end_day
                )
                minute_bars[inst.instrument_key] = await _fetch_cached_1m_chunked(
                    cache_conn, client, inst.instrument_key, minute_start, end_day
                )
            except (UpstoxAPIError, DataValidationError) as exc:
                fetch_errors += 1
                logger.warning("Skipping %s due to fetch error: %s", inst.trading_symbol, exc)
            if idx % 10 == 0 or idx == len(instruments):
                print(f"[fetch] eq/idx {idx}/{len(instruments)} (errors={fetch_errors})", flush=True)

        for idx, fut in enumerate(futures_instruments, start=1):
            try:
                fut_daily[fut.instrument_key] = await _fetch_cached_daily(
                    cache_conn, client, fut.instrument_key, fut_daily_start, end_day
                )
                # Only fetch 1m bars for dates where this contract is within 35d (near) or 70d (next).
                f_start = max(start_day, fut.expiry_date - timedelta(days=_MAX_NEXT_FUTURES_EXPIRY_DAYS)) if fut.expiry_date else start_day
                f_end = min(end_day, fut.expiry_date) if fut.expiry_date else end_day
                if f_start <= f_end:
                    fut_1m[fut.instrument_key] = await _fetch_cached_1m_chunked(
                        cache_conn, client, fut.instrument_key, f_start, f_end
                    )
            except (UpstoxAPIError, DataValidationError) as exc:
                fetch_errors += 1
                logger.warning("Futures unavailable for %s: %s", fut.trading_symbol, exc)
            if idx % 25 == 0 or idx == len(futures_instruments):
                print(f"[fetch] futures {idx}/{len(futures_instruments)} (errors={fetch_errors})", flush=True)
    finally:
        await client.close()
        await cache_conn.close()

    # Keep only actual trading days present in benchmark 1m data (automatically skips NSE holidays!).
    trading_days = (
        sorted({to_ist(b.timestamp).date() for b in minute_bars.get(benchmark.instrument_key, ()) if start_day <= to_ist(b.timestamp).date() <= end_day})
        if benchmark is not None and minute_bars.get(benchmark.instrument_key)
        else _iter_trading_days(start_day, end_day)
    )
    print(f"[replay] running validation on {len(trading_days)} trading days, {len(selected_eq)} equities...", flush=True)
    report = await run_phase4_validation(
        settings=settings,
        instruments=instruments,
        trading_days=trading_days,
        daily_bars_by_key=daily_bars,
        intraday_1m_by_key=minute_bars,
        futures_instruments=futures_instruments,
        futures_daily_by_key=fut_daily,
        futures_1m_by_key=fut_1m,
        benchmark_key=benchmark.instrument_key if benchmark is not None else None,
    )
    report["fetch_errors"] = fetch_errors
    return report


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run Phase 4 6-month walk-forward gate validation.")
    parser.add_argument("--source-db", required=True, help="Read-only source DB containing active instruments.")
    parser.add_argument("--cache-db", default="storage/phase4_candles.db", help="Resumable SQLite candle cache DB.")
    parser.add_argument("--from", dest="from_date", required=True, help="Start date (YYYY-MM-DD).")
    parser.add_argument("--to", dest="to_date", required=True, help="End date (YYYY-MM-DD).")
    parser.add_argument("--symbols", default="", help="Optional comma-separated symbol subset.")
    parser.add_argument("--interval", type=float, default=0.25, help="Seconds between Upstox REST requests.")
    parser.add_argument("--out-json", default="", help="Optional path to write full JSON report.")
    parser.add_argument("--out-md", default="", help="Optional path to write formatted Markdown report.")
    args = parser.parse_args(argv)

    settings = load_settings()
    symbols = [s.strip() for s in args.symbols.split(",") if s.strip()] or None
    report = asyncio.run(
        fetch_and_run_phase4(
            settings=settings,
            source_db_path=Path(args.source_db),
            cache_db_path=Path(args.cache_db),
            start_day=date.fromisoformat(args.from_date),
            end_day=date.fromisoformat(args.to_date),
            symbols=symbols,
            min_request_interval_seconds=args.interval,
        )
    )
    md = format_phase4_report(report)
    if args.out_json:
        Path(args.out_json).write_text(json.dumps(report, indent=2), encoding="utf-8")
    if args.out_md:
        Path(args.out_md).write_text(md, encoding="utf-8")
    print(md)
    return 0


if __name__ == "__main__":
    sys.exit(main())
