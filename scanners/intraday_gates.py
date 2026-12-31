"""Pure intraday quality gate functions returning (passed: bool | None, value, reason).

Gates are strictly pass/fail filters, never extra score points. ``None`` means required
data is missing (in shadow mode it is logged without altering signals; in enforce mode
``False`` or ``None`` rejects the signal and calls ``on_skip``).
"""

from __future__ import annotations

import json
import math
from collections.abc import Mapping, Sequence
from datetime import date, datetime, time, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any

from common import clock as market_clock
from common.clock import IST, to_ist
from common.models import Candle, Direction

GateResult = tuple[bool | None, Any, str]

VALID_GATE_MODES: frozenset[str] = frozenset({"off", "shadow", "enforce"})

GATE_NAMES: tuple[str, ...] = (
    "MARKET_TREND",
    "RELATIVE_STRENGTH",
    "DAILY_TREND",
    "GAP",
    "STOP_ATR",
    "ATR_ROOM",
    "CANDLE_QUALITY",
    "BREAKOUT_VOLUME",
    "CONFIRM_5M",
    "VWAP_SLOPE",
    "SPREAD",
    "EVENT_BLOCK",
)

_HUNDRED = Decimal("100")


def _pos_dec(value: Any) -> Decimal | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        numeric = float(value)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(numeric) or numeric <= 0:
        return None
    return Decimal(str(value))


def _non_neg_dec(value: Any) -> Decimal | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        numeric = float(value)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(numeric) or numeric < 0:
        return None
    return Decimal(str(value))


def _pct_change(current: Decimal, reference: Decimal) -> Decimal:
    return ((current - reference) / reference) * _HUNDRED


def load_event_blocklist_with_status(path: Path, trading_day: date) -> tuple[frozenset[str] | None, str]:
    """Load blocked NSE symbols for ``trading_day`` and report load status.

    Status is one of: ``"ok"``, ``"missing_date"``, ``"missing_file"``, or ``"invalid"``.
    A missing date key returns ``(None, "missing_date")`` so EVENT_BLOCK evaluates as
    unknown (``N/A``); an explicit empty list ``[]`` returns ``(frozenset(), "ok")``.
    """
    try:
        if not path.is_file():
            return None, "missing_file"
        raw = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError, TypeError, ValueError):
        return None, "invalid"

    if not isinstance(raw, dict):
        return None, "invalid"
    events_map = raw.get("events") if "events" in raw else raw
    if not isinstance(events_map, dict):
        return None, "invalid"

    day_key = trading_day.isoformat()
    if day_key not in events_map:
        return None, "missing_date"
    day_entries = events_map[day_key]
    if not isinstance(day_entries, list):
        return None, "invalid"
    symbols: set[str] = set()
    for item in day_entries:
        if not isinstance(item, str):
            return None, "invalid"
        cleaned = item.strip().upper()
        if cleaned:
            symbols.add(cleaned)
    return frozenset(symbols), "ok"


def load_event_blocklist(path: Path, trading_day: date) -> frozenset[str] | None:
    """Load blocked NSE symbols for ``trading_day`` from JSON.

    Accepts either ``{"events": {"YYYY-MM-DD": ["SYM", ...]}}`` or flat
    ``{"YYYY-MM-DD": ["SYM", ...]}``. Returns ``None`` if the file is missing,
    unreadable, malformed, or omits ``trading_day`` so callers can distinguish
    unknown status from an explicitly checked empty list (``[]``).
    """
    symbols, _ = load_event_blocklist_with_status(path, trading_day)
    return symbols


def check_market_trend(
    direction: Direction,
    index_state: Mapping[str, Any] | None,
    sector_state: Mapping[str, Any] | None,
    *,
    min_pct: float = 0.20,
) -> GateResult:
    """Long: Nifty LTP > open and >= +min_pct vs prev close; sector LTP > open. Mirror short."""
    if not isinstance(index_state, Mapping) or not isinstance(sector_state, Mapping):
        return None, None, "missing_market_data"

    nifty_ltp = _pos_dec(index_state.get("ltp"))
    nifty_open = _pos_dec(index_state.get("open"))
    nifty_prev = _pos_dec(index_state.get("previous_close"))
    sector_ltp = _pos_dec(sector_state.get("ltp"))
    sector_open = _pos_dec(sector_state.get("open"))
    if None in (nifty_ltp, nifty_open, nifty_prev, sector_ltp, sector_open):
        return None, None, "missing_market_data"
    assert (
        nifty_ltp is not None
        and nifty_open is not None
        and nifty_prev is not None
        and sector_ltp is not None
        and sector_open is not None
    )

    nifty_vs_prev_pct = _pct_change(nifty_ltp, nifty_prev)
    min_pct_dec = Decimal(str(min_pct))
    value = {
        "nifty_vs_prev_pct": round(float(nifty_vs_prev_pct), 4),
        "nifty_above_open": bool(nifty_ltp > nifty_open),
        "sector_above_open": bool(sector_ltp > sector_open),
    }

    if direction == Direction.BULLISH:
        passed = nifty_ltp > nifty_open and nifty_vs_prev_pct >= min_pct_dec and sector_ltp > sector_open
        if passed:
            return True, value, "ok"
        if nifty_ltp <= nifty_open:
            return False, value, "nifty_not_above_open"
        if nifty_vs_prev_pct < min_pct_dec:
            return False, value, f"nifty_chg_{float(nifty_vs_prev_pct):.2f}pct_below_{min_pct:.2f}pct"
        return False, value, "sector_not_above_open"

    passed = nifty_ltp < nifty_open and nifty_vs_prev_pct <= -min_pct_dec and sector_ltp < sector_open
    if passed:
        return True, value, "ok"
    if nifty_ltp >= nifty_open:
        return False, value, "nifty_not_below_open"
    if nifty_vs_prev_pct > -min_pct_dec:
        return False, value, f"nifty_chg_{float(nifty_vs_prev_pct):.2f}pct_above_{-min_pct:.2f}pct"
    return False, value, "sector_not_below_open"


def check_relative_strength(
    direction: Direction,
    stock_price: float | None,
    stock_open: float | None,
    nifty_ltp: float | None,
    nifty_open: float | None,
    *,
    min_diff_pct: float = 0.50,
) -> GateResult:
    """Long: (stock % from open) - (Nifty % from open) >= min_diff_pct. Mirror short."""
    s_ltp = _pos_dec(stock_price)
    s_open = _pos_dec(stock_open)
    n_ltp = _pos_dec(nifty_ltp)
    n_open = _pos_dec(nifty_open)
    if None in (s_ltp, s_open, n_ltp, n_open):
        return None, None, "missing_open_or_price"
    assert s_ltp is not None and s_open is not None and n_ltp is not None and n_open is not None

    diff_pct = _pct_change(s_ltp, s_open) - _pct_change(n_ltp, n_open)
    threshold = Decimal(str(min_diff_pct))
    value = round(float(diff_pct), 4)
    if direction == Direction.BULLISH:
        passed = diff_pct >= threshold
        return passed, value, "ok" if passed else f"rs_{value:+.2f}pct_below_{min_diff_pct:+.2f}pct"
    passed = diff_pct <= -threshold
    return passed, value, "ok" if passed else f"rs_{value:+.2f}pct_above_{-min_diff_pct:+.2f}pct"


def check_daily_trend(
    direction: Direction,
    prev_close: float | None,
    ema20: float | None,
    ema50: float | None,
) -> GateResult:
    """Long: prev_close > EMA20 > EMA50. Short: prev_close < EMA20 < EMA50."""
    pdc = _pos_dec(prev_close)
    e20 = _pos_dec(ema20)
    e50 = _pos_dec(ema50)
    if None in (pdc, e20, e50):
        return None, None, "missing_daily_ma"
    assert pdc is not None and e20 is not None and e50 is not None

    value = {"pdc": float(pdc), "ema20": float(e20), "ema50": float(e50)}
    if direction == Direction.BULLISH:
        passed = pdc > e20 > e50
        return passed, value, "ok" if passed else "daily_trend_not_bullish"
    passed = pdc < e20 < e50
    return passed, value, "ok" if passed else "daily_trend_not_bearish"


def check_gap(
    today_open: float | None,
    prev_close: float | None,
    atr14: float | None,
    *,
    max_atr_multiple: float = 0.75,
) -> GateResult:
    """Both sides: abs(today_open - prev_close) <= max_atr_multiple * ATR14."""
    t_open = _pos_dec(today_open)
    pdc = _pos_dec(prev_close)
    atr = _pos_dec(atr14)
    if None in (t_open, pdc, atr):
        return None, None, "missing_gap_inputs"
    assert t_open is not None and pdc is not None and atr is not None

    gap_atr = abs(t_open - pdc) / atr
    threshold = Decimal(str(max_atr_multiple))
    value = round(float(gap_atr), 4)
    passed = gap_atr <= threshold
    return passed, value, "ok" if passed else f"gap_{value:.2f}atr_exceeds_{max_atr_multiple:.2f}atr"


def check_stop_atr(
    entry_price: float | None,
    stop_loss: float | None,
    atr14: float | None,
    *,
    trigger_entry_price: float | None = None,
    min_atr_multiple: float = 0.15,
    max_atr_multiple: float = 0.60,
) -> GateResult:
    """Test min_atr_multiple against trigger-level risk and max_atr_multiple against actual entry risk."""
    entry = _pos_dec(entry_price)
    stop = _pos_dec(stop_loss)
    atr = _pos_dec(atr14)
    if None in (entry, stop, atr):
        return None, None, "missing_stop_or_atr"
    assert entry is not None and stop is not None and atr is not None
    trigger_entry = _pos_dec(trigger_entry_price) if trigger_entry_price is not None else entry
    if trigger_entry is None:
        return None, None, "missing_stop_or_atr"

    trigger_stop_atr = abs(trigger_entry - stop) / atr
    entry_stop_atr = abs(entry - stop) / atr
    min_dec = Decimal(str(min_atr_multiple))
    max_dec = Decimal(str(max_atr_multiple))
    trigger_value = round(float(trigger_stop_atr), 4)
    entry_value = round(float(entry_stop_atr), 4)
    if trigger_stop_atr < min_dec:
        return False, trigger_value, f"trigger_stop_{trigger_value:.2f}atr_below_{min_atr_multiple:.2f}atr"
    if entry_stop_atr > max_dec:
        return False, entry_value, f"stop_{entry_value:.2f}atr_above_{max_atr_multiple:.2f}atr"
    return True, entry_value, "ok"


def check_atr_room(
    direction: Direction,
    target_price: float | None,
    day_low: float | None,
    day_high: float | None,
    atr14: float | None,
    *,
    max_atr_multiple: float = 1.20,
) -> GateResult:
    """Long: (target - day_low) <= max_atr_multiple * ATR14. Short: (day_high - target) <= ..."""
    tgt = _pos_dec(target_price)
    atr = _pos_dec(atr14)
    ref = _pos_dec(day_low) if direction == Direction.BULLISH else _pos_dec(day_high)
    if None in (tgt, atr, ref):
        return None, None, "missing_day_range_or_atr"
    assert tgt is not None and atr is not None and ref is not None

    span = (tgt - ref) if direction == Direction.BULLISH else (ref - tgt)
    room_atr = span / atr
    threshold = Decimal(str(max_atr_multiple))
    value = round(float(room_atr), 4)
    passed = room_atr <= threshold
    return passed, value, "ok" if passed else f"atr_room_{value:.2f}_exceeds_{max_atr_multiple:.2f}"


def check_candle_quality(
    direction: Direction,
    candle: Candle | None,
    *,
    close_pct: float = 0.30,
) -> GateResult:
    """Long: close in top ``close_pct`` of bar range. Short: bottom ``close_pct``."""
    if candle is None:
        return None, None, "missing_candle"
    high = _pos_dec(candle.high)
    low = _pos_dec(candle.low)
    close = _pos_dec(candle.close)
    if None in (high, low, close):
        return None, None, "missing_candle"
    assert high is not None and low is not None and close is not None

    bar_range = high - low
    if bar_range <= Decimal("0"):
        return False, 0.0, "zero_range_candle"

    min_fraction = Decimal("1") - Decimal(str(close_pct))
    fraction = (close - low) / bar_range if direction == Direction.BULLISH else (high - close) / bar_range
    value = round(float(fraction), 4)
    passed = fraction >= min_fraction
    if passed:
        return True, value, "ok"
    return False, value, f"close_pos_{value:.2f}_below_{float(min_fraction):.2f}"


def check_breakout_volume(
    candle_volume: int | float | None,
    prior_1m_bars: Sequence[Candle] | None,
    breakout_ts: datetime,
    *,
    multiplier: float = 1.5,
    lookback: int = 20,
    min_bars: int = 15,
) -> GateResult:
    """Breakout 1m volume >= multiplier * avg of up to ``lookback`` prior 1m bars (min ``min_bars``)."""
    vol = _non_neg_dec(candle_volume)
    if vol is None or prior_1m_bars is None or lookback < 1 or min_bars < 1 or min_bars > lookback:
        return None, None, "insufficient_prior_1m_bars"

    bt = to_ist(breakout_ts)
    trading_day = bt.date()
    eligible = sorted(
        (
            bar
            for bar in prior_1m_bars
            if bar.interval == "1m"
            and to_ist(bar.timestamp).date() == trading_day
            and to_ist(bar.timestamp) < bt
        ),
        key=lambda b: to_ist(b.timestamp),
    )
    if len(eligible) < min_bars:
        return None, None, "insufficient_prior_1m_bars"

    window = eligible[-lookback:]
    avg_vol = sum((Decimal(str(b.volume)) for b in window), Decimal("0")) / Decimal(str(len(window)))
    if avg_vol <= Decimal("0"):
        return None, None, "zero_prior_volume_avg"

    ratio = vol / avg_vol
    threshold = Decimal(str(multiplier))
    value = round(float(ratio), 4)
    passed = ratio >= threshold
    return passed, value, "ok" if passed else f"vol_ratio_{value:.2f}x_below_{multiplier:.2f}x"


def _align_5m_start(ts_ist: datetime, market_open: time) -> datetime:
    anchor = datetime.combine(ts_ist.date(), market_open, tzinfo=IST)
    elapsed_minutes = int((ts_ist - anchor).total_seconds() // 60)
    slot_index = elapsed_minutes // 5
    return anchor + timedelta(minutes=slot_index * 5)


def check_confirm_5m(
    direction: Direction,
    bars_1m: Sequence[Candle] | None,
    breakout_ts: datetime,
    orh: float | None,
    orl: float | None,
    pdh: float | None,
    pdl: float | None,
    *,
    market_open: time = time(9, 15),
) -> GateResult:
    """Last completed 5m candle (aligned to market_open) closed beyond OR+PD levels."""
    orh_d = _pos_dec(orh)
    orl_d = _pos_dec(orl)
    pdh_d = _pos_dec(pdh)
    pdl_d = _pos_dec(pdl)
    if bars_1m is None or None in (orh_d, orl_d, pdh_d, pdl_d):
        return None, None, "missing_completed_5m_bar"
    assert orh_d is not None and orl_d is not None and pdh_d is not None and pdl_d is not None

    bt = to_ist(breakout_ts)
    trading_day = bt.date()
    bar_close_time = bt + timedelta(minutes=1)

    buckets: dict[datetime, list[Candle]] = {}
    for bar in bars_1m:
        if bar.interval != "1m":
            continue
        ts_ist = to_ist(bar.timestamp)
        if ts_ist.date() != trading_day or ts_ist > bt:
            continue
        if ts_ist.timetz().replace(tzinfo=None) < market_open:
            continue
        bucket_start = _align_5m_start(ts_ist, market_open)
        if bucket_start + timedelta(minutes=5) <= bar_close_time:
            buckets.setdefault(bucket_start, []).append(bar)

    if not buckets:
        return None, None, "missing_completed_5m_bar"

    latest_bucket_start = max(buckets)
    latest_bar = max(buckets[latest_bucket_start], key=lambda b: to_ist(b.timestamp))
    close_5m = Decimal(str(latest_bar.close))
    value = {
        "bucket_start": latest_bucket_start.strftime("%H:%M"),
        "close_5m": float(close_5m),
    }

    if direction == Direction.BULLISH:
        passed = close_5m > orh_d and close_5m > pdh_d
        return passed, value, "ok" if passed else "5m_close_not_above_orh_pdh"
    passed = close_5m < orl_d and close_5m < pdl_d
    return passed, value, "ok" if passed else "5m_close_not_below_orl_pdl"


def check_vwap_slope(
    direction: Direction,
    current_atp: float | None,
    prior_1m_bars: Sequence[Candle] | None,
    breakout_ts: datetime,
    *,
    slope_minutes: int = 5,
) -> GateResult:
    """Long: ATP now > ATP ``slope_minutes`` ago. Short: ATP now < ATP ``slope_minutes`` ago."""
    cur_atp = _pos_dec(current_atp)
    if cur_atp is None or prior_1m_bars is None or slope_minutes < 1:
        return None, None, "missing_prior_atp"

    bt = to_ist(breakout_ts)
    target_ts = bt - timedelta(minutes=slope_minutes)
    prior_atp: Decimal | None = None
    for bar in prior_1m_bars:
        if bar.interval != "1m":
            continue
        if to_ist(bar.timestamp) == target_ts:
            prior_atp = _pos_dec(bar.vwap)
            break

    if prior_atp is None:
        return None, None, "missing_prior_atp"

    delta = cur_atp - prior_atp
    value = round(float(delta), 4)
    if direction == Direction.BULLISH:
        passed = cur_atp > prior_atp
        return passed, value, "ok" if passed else "vwap_not_rising"
    passed = cur_atp < prior_atp
    return passed, value, "ok" if passed else "vwap_not_falling"


def check_spread(
    quote_state: Mapping[str, Any] | None,
    *,
    now_ts: datetime,
    max_spread_pct: float = 0.05,
    max_age_seconds: float = 5.0,
) -> GateResult:
    """Fresh bid and ask with (ask - bid) / mid * 100 <= max_spread_pct."""
    if not isinstance(quote_state, Mapping):
        return None, None, "missing_bid_ask"

    bid = _pos_dec(quote_state.get("bid_price"))
    ask = _pos_dec(quote_state.get("ask_price"))
    if bid is None or ask is None:
        return None, None, "missing_bid_ask"
    if ask < bid:
        return None, None, "crossed_book"

    ts_raw = quote_state.get("book_updated_at") or quote_state.get("received_at") or quote_state.get("timestamp")
    if not isinstance(ts_raw, datetime) or ts_raw.tzinfo is None or ts_raw.utcoffset() is None:
        return None, None, "missing_bid_ask_timestamp"
    now_ist = to_ist(now_ts)
    book_ist = to_ist(ts_raw)
    if book_ist.date() != now_ist.date():
        return None, None, "stale_bid_ask"
    age_s = (now_ist - book_ist).total_seconds()
    if age_s > max_age_seconds:
        return None, round(age_s, 3), f"stale_bid_ask_{age_s:.1f}s"

    mid = (ask + bid) / Decimal("2")
    spread_pct = ((ask - bid) / mid) * _HUNDRED
    value = round(float(spread_pct), 4)
    passed = spread_pct <= Decimal(str(max_spread_pct))
    return passed, value, "ok" if passed else f"spread_{value:.4f}pct_exceeds_{max_spread_pct:.4f}pct"


def check_event_block(
    symbol: str,
    trading_day: date,
    blocked_symbols: frozenset[str] | set[str] | None,
) -> GateResult:
    """Pass when symbol is not listed for ``trading_day`` in event_blocklist.json."""
    if blocked_symbols is None:
        return None, None, "event_blocklist_unavailable"
    sym_upper = symbol.strip().upper()
    if sym_upper in blocked_symbols:
        return False, sym_upper, f"event_blocked_{trading_day.isoformat()}"
    return True, sym_upper, "ok"


def gate_modes_from_settings(settings: Any) -> dict[str, str]:
    """Return mapping of gate name -> normalized mode (off|shadow|enforce)."""
    return {
        "MARKET_TREND": settings.intraday_gate_market_trend,
        "RELATIVE_STRENGTH": settings.intraday_gate_relative_strength,
        "DAILY_TREND": settings.intraday_gate_daily_trend,
        "GAP": settings.intraday_gate_gap,
        "STOP_ATR": settings.intraday_gate_stop_atr,
        "ATR_ROOM": settings.intraday_gate_atr_room,
        "CANDLE_QUALITY": settings.intraday_gate_candle_quality,
        "BREAKOUT_VOLUME": settings.intraday_gate_breakout_volume,
        "CONFIRM_5M": settings.intraday_gate_confirm_5m,
        "VWAP_SLOPE": settings.intraday_gate_vwap_slope,
        "SPREAD": settings.intraday_gate_spread,
        "EVENT_BLOCK": settings.intraday_gate_event_block,
    }


def evaluate_quality_gates(
    *,
    settings: Any,
    direction: Direction,
    symbol: str,
    trading_day: date,
    candle: Candle,
    breakout_ts: datetime,
    alert_ts: datetime,
    today_open: float | None,
    day_low: float | None,
    day_high: float | None,
    entry_price: float | None,
    stop_loss: float | None,
    target_price: float | None,
    trigger_entry_price: float | None = None,
    orh: float | None,
    orl: float | None,
    pdh: float | None,
    pdl: float | None,
    pdc: float | None,
    ema20: float | None,
    ema50: float | None,
    atr14: float | None,
    index_state: Mapping[str, Any] | None,
    sector_state: Mapping[str, Any] | None,
    recent_1m_bars: Sequence[Candle] | None,
    quote_state: Mapping[str, Any] | None,
    blocked_symbols: frozenset[str] | set[str] | None,
    breakout_candle: Candle | None = None,
    now_ts: datetime | None = None,
) -> dict[str, dict[str, Any]]:
    """Evaluate all configured (non-off) quality gates and return JSON-safe results."""
    modes = gate_modes_from_settings(settings)
    bars_with_current = list(recent_1m_bars) if recent_1m_bars is not None else []
    bt = to_ist(breakout_ts)
    if not any(to_ist(b.timestamp) == bt for b in bars_with_current):
        bars_with_current.append(candle)
    eff_breakout_candle = breakout_candle if breakout_candle is not None else candle
    eff_breakout_ts = to_ist(eff_breakout_candle.timestamp) if breakout_candle is not None else bt
    if breakout_candle is not None and not any(to_ist(b.timestamp) == eff_breakout_ts for b in bars_with_current):
        bars_with_current.append(eff_breakout_candle)

    results: dict[str, dict[str, Any]] = {}

    def _run(name: str, fn: Any) -> None:
        mode = modes[name]
        if mode == "off":
            return
        passed, value, reason = fn()
        results[name] = {
            "passed": passed,
            "value": value,
            "reason": reason,
            "mode": mode,
        }

    _run(
        "MARKET_TREND",
        lambda: check_market_trend(
            direction,
            index_state,
            sector_state,
            min_pct=settings.intraday_market_trend_min_pct,
        ),
    )
    _run(
        "RELATIVE_STRENGTH",
        lambda: check_relative_strength(
            direction,
            candle.close,
            today_open,
            index_state.get("ltp") if isinstance(index_state, Mapping) else None,
            index_state.get("open") if isinstance(index_state, Mapping) else None,
            min_diff_pct=settings.intraday_rs_min_pct,
        ),
    )
    _run("DAILY_TREND", lambda: check_daily_trend(direction, pdc, ema20, ema50))
    _run(
        "GAP",
        lambda: check_gap(
            today_open,
            pdc,
            atr14,
            max_atr_multiple=settings.intraday_gap_max_atr,
        ),
    )
    _run(
        "STOP_ATR",
        lambda: check_stop_atr(
            entry_price,
            stop_loss,
            atr14,
            trigger_entry_price=trigger_entry_price,
            min_atr_multiple=settings.intraday_stop_min_atr,
            max_atr_multiple=settings.intraday_stop_max_atr,
        ),
    )
    _run(
        "ATR_ROOM",
        lambda: check_atr_room(
            direction,
            target_price,
            day_low,
            day_high,
            atr14,
            max_atr_multiple=settings.intraday_atr_room_max_atr,
        ),
    )
    _run(
        "CANDLE_QUALITY",
        lambda: check_candle_quality(
            direction,
            eff_breakout_candle,
            close_pct=settings.intraday_candle_quality_close_pct,
        ),
    )
    _run(
        "BREAKOUT_VOLUME",
        lambda: check_breakout_volume(
            eff_breakout_candle.volume,
            bars_with_current,
            eff_breakout_ts,
            multiplier=settings.intraday_breakout_vol_multiplier,
            lookback=settings.intraday_breakout_vol_lookback,
            min_bars=settings.intraday_breakout_vol_min_bars,
        ),
    )
    _run(
        "CONFIRM_5M",
        lambda: check_confirm_5m(
            direction,
            bars_with_current,
            breakout_ts,
            orh,
            orl,
            pdh,
            pdl,
            market_open=settings.market_open,
        ),
    )
    _run(
        "VWAP_SLOPE",
        lambda: check_vwap_slope(
            direction,
            candle.vwap,
            bars_with_current,
            breakout_ts,
            slope_minutes=settings.intraday_vwap_slope_minutes,
        ),
    )
    _run(
        "SPREAD",
        lambda: check_spread(
            quote_state,
            now_ts=now_ts if now_ts is not None else market_clock.now_ist(),
            max_spread_pct=settings.intraday_spread_max_pct,
            max_age_seconds=settings.intraday_spread_max_age_seconds,
        ),
    )
    _run(
        "EVENT_BLOCK",
        lambda: check_event_block(symbol, trading_day, blocked_symbols),
    )

    return results
