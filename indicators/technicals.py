"""Deterministic technical indicator calculations and daily baseline engine.

All indicator formulas are implemented locally using numpy and pandas so
results are fully deterministic. ``pandas-ta-classic`` may be used for
independent cross-checking in tests.
"""

from __future__ import annotations

import math
from collections.abc import Sequence
from datetime import date, datetime, time, timedelta
from typing import Any

import numpy as np
import pandas as pd

from common.clock import IST, to_ist
from common.errors import DataValidationError, InsufficientMarketDataError
from common.models import Candle

DEFAULT_DAILY_HISTORY_SESSIONS = 250
MIN_SWING_DAILY_CANDLES = 200
INTRADAY_RVOL_INTERVAL = "15m"
INTRADAY_RVOL_LOOKBACK_BARS = 20
INTRADAY_RVOL_TOD_INTERVAL = "1m"
INTRADAY_RVOL_TOD_SESSIONS = 10


def _validate_period(period: int, name: str = "period") -> int:
    if isinstance(period, bool) or not isinstance(period, int) or period < 1:
        raise DataValidationError(f"{name} must be an integer >= 1.")
    return period


def _to_float_series(series: pd.Series, name: str) -> pd.Series:
    if not isinstance(series, pd.Series):
        raise DataValidationError(f"{name} must be a pandas Series.")
    return pd.to_numeric(series, errors="coerce").astype("float64")


def _clean_float(value: Any) -> float | None:
    if value is None:
        return None
    numeric = float(value)
    return numeric if math.isfinite(numeric) else None


def _last_finite(series: pd.Series) -> float | None:
    if series.empty:
        return None
    return _clean_float(series.iloc[-1])


def calculate_sma(series: pd.Series, period: int) -> pd.Series:
    """Calculate Simple Moving Average without replacing missing values with zeros."""
    n = _validate_period(period)
    values = _to_float_series(series, "series")
    return values.rolling(window=n, min_periods=n).mean()


def calculate_ema(series: pd.Series, period: int) -> pd.Series:
    """Calculate deterministic SMA-seeded Exponential Moving Average.

    The first valid EMA value at position ``period - 1`` (within the first
    contiguous run of valid inputs) is the simple mean of those ``period``
    values; subsequent values apply ``alpha = 2 / (period + 1)``.
    """
    n = _validate_period(period)
    values = _to_float_series(series, "series")
    arr = values.to_numpy(dtype="float64", copy=False)
    out = np.full(len(arr), np.nan, dtype="float64")

    alpha = 2.0 / (n + 1.0)
    one_minus_alpha = 1.0 - alpha

    prev_ema: float | None = None
    run_count = 0
    for i, val in enumerate(arr):
        if not math.isfinite(val):
            prev_ema = None
            run_count = 0
            continue

        if prev_ema is None:
            run_count += 1
            if run_count == n:
                seed = float(np.mean(arr[i - n + 1 : i + 1]))
                out[i] = seed
                prev_ema = seed
        else:
            ema_val = alpha * val + one_minus_alpha * prev_ema
            out[i] = ema_val
            prev_ema = ema_val

    return pd.Series(out, index=values.index, name=f"EMA_{n}")


def calculate_rsi(series: pd.Series, period: int = 14) -> pd.Series:
    """Calculate RSI using Wilder smoothing.

    Handles flat prices (``RSI = 50.0`` when both avg gain and avg loss are 0)
    and zero loss/gain denominators without division-by-zero errors.
    """
    n = _validate_period(period)
    values = _to_float_series(series, "series")
    arr = values.to_numpy(dtype="float64", copy=False)
    out = np.full(len(arr), np.nan, dtype="float64")

    if len(arr) < n + 1:
        return pd.Series(out, index=values.index, name=f"RSI_{n}")

    gains = np.full(len(arr), np.nan, dtype="float64")
    losses = np.full(len(arr), np.nan, dtype="float64")
    for i in range(1, len(arr)):
        if math.isfinite(arr[i]) and math.isfinite(arr[i - 1]):
            delta = arr[i] - arr[i - 1]
            gains[i] = delta if delta > 0.0 else 0.0
            losses[i] = -delta if delta < 0.0 else 0.0

    avg_gain: float | None = None
    avg_loss: float | None = None
    run_count = 0

    for i in range(1, len(arr)):
        g = gains[i]
        l = losses[i]
        if not (math.isfinite(g) and math.isfinite(l)):
            avg_gain = None
            avg_loss = None
            run_count = 0
            continue

        if avg_gain is None or avg_loss is None:
            run_count += 1
            if run_count < n:
                continue
            avg_gain = float(np.mean(gains[i - n + 1 : i + 1]))
            avg_loss = float(np.mean(losses[i - n + 1 : i + 1]))
        else:
            avg_gain = ((avg_gain * (n - 1)) + g) / n
            avg_loss = ((avg_loss * (n - 1)) + l) / n

        if avg_gain == 0.0 and avg_loss == 0.0:
            out[i] = 50.0
        elif avg_loss == 0.0:
            out[i] = 100.0
        elif avg_gain == 0.0:
            out[i] = 0.0
        else:
            rs = avg_gain / avg_loss
            out[i] = 100.0 - (100.0 / (1.0 + rs))

    return pd.Series(out, index=values.index, name=f"RSI_{n}")


def calculate_atr(
    high: pd.Series,
    low: pd.Series,
    close: pd.Series,
    period: int = 14,
) -> pd.Series:
    """Calculate Average True Range (ATR) using Wilder smoothing."""
    n = _validate_period(period)
    h = _to_float_series(high, "high")
    l = _to_float_series(low, "low")
    c = _to_float_series(close, "close")

    if not (len(h) == len(l) == len(c)):
        raise DataValidationError("high, low, and close series must have the same length.")
    if not (h.index.equals(l.index) and h.index.equals(c.index)):
        raise DataValidationError("high, low, and close series must share the same index.")

    h_arr = h.to_numpy(dtype="float64", copy=False)
    l_arr = l.to_numpy(dtype="float64", copy=False)
    c_arr = c.to_numpy(dtype="float64", copy=False)
    length = len(h_arr)

    tr = np.full(length, np.nan, dtype="float64")
    for i in range(length):
        if not (math.isfinite(h_arr[i]) and math.isfinite(l_arr[i])):
            continue
        high_low = h_arr[i] - l_arr[i]
        if i == 0 or not math.isfinite(c_arr[i - 1]):
            tr[i] = high_low
        else:
            tr[i] = max(
                high_low,
                abs(h_arr[i] - c_arr[i - 1]),
                abs(l_arr[i] - c_arr[i - 1]),
            )

    out = np.full(length, np.nan, dtype="float64")
    prev_atr: float | None = None
    run_count = 0

    for i in range(length):
        val = tr[i]
        if not math.isfinite(val):
            prev_atr = None
            run_count = 0
            continue

        if prev_atr is None:
            run_count += 1
            if run_count == n:
                seed = float(np.mean(tr[i - n + 1 : i + 1]))
                out[i] = seed
                prev_atr = seed
        else:
            atr_val = ((prev_atr * (n - 1)) + val) / n
            out[i] = atr_val
            prev_atr = atr_val

    return pd.Series(out, index=h.index, name=f"ATR_{n}")


def calculate_relative_return(close: pd.Series, periods: int = 20) -> float:
    """Calculate percentage return over ``periods`` bars: ``((end - start) / start) * 100``.

    Raises ``InsufficientMarketDataError`` when history is incomplete or endpoints
    are missing (NaN). Returns ``float('nan')`` on zero denominators instead of
    raising ``ZeroDivisionError`` or inventing zeros.
    """
    n = _validate_period(periods, "periods")
    values = _to_float_series(close, "close")
    if len(values) < n + 1:
        raise InsufficientMarketDataError(
            f"Need at least {n + 1} close prices for {n}-period return; got {len(values)}."
        )

    start_price = float(values.iloc[-(n + 1)])
    end_price = float(values.iloc[-1])
    if not (math.isfinite(start_price) and math.isfinite(end_price)):
        raise InsufficientMarketDataError(
            f"Missing close price required for {n}-period return calculation."
        )
    if start_price == 0.0:
        return float("nan")
    return ((end_price - start_price) / start_price) * 100.0


def _safe_return(close: pd.Series | None, periods: int) -> float | None:
    if close is None or close.empty:
        return None
    try:
        raw = calculate_relative_return(close, periods=periods)
    except InsufficientMarketDataError:
        return None
    return _clean_float(raw)


def calculate_relative_strength(
    stock_close: pd.Series,
    nifty_close: pd.Series,
    sector_close: pd.Series | None,
    periods: int = 20,
) -> dict[str, Any]:
    """Compute stock, Nifty 50, and sector returns plus RS percentage-point spreads."""
    n = _validate_period(periods, "periods")
    stock_ret = _safe_return(stock_close, n)
    nifty_ret = _safe_return(nifty_close, n)
    sector_ret = _safe_return(sector_close, n) if sector_close is not None else None

    rs_vs_nifty = (
        stock_ret - nifty_ret
        if stock_ret is not None and nifty_ret is not None
        else None
    )
    rs_vs_sector = (
        stock_ret - sector_ret
        if stock_ret is not None and sector_ret is not None
        else None
    )

    sector_expected = sector_close is not None and not sector_close.empty
    is_complete = (
        stock_ret is not None
        and nifty_ret is not None
        and (not sector_expected or sector_ret is not None)
    )

    return {
        "periods": n,
        "return20_pct": stock_ret,
        "nifty_return20_pct": nifty_ret,
        "sector_return20_pct": sector_ret,
        "rs_vs_nifty20_pct": rs_vs_nifty,
        "rs_vs_sector20_pct": rs_vs_sector,
        "is_complete": is_complete,
    }


def _candles_to_frame(
    candles: Sequence[Candle] | None,
    *,
    exclude_last_incomplete: bool = False,
) -> pd.DataFrame:
    if not candles:
        return pd.DataFrame(columns=["timestamp", "trade_date", "open", "high", "low", "close", "volume"])

    # Sort chronologically and deduplicate by trading date keeping the latest entry.
    sorted_candles = sorted(candles, key=lambda c: c.timestamp)
    if exclude_last_incomplete and sorted_candles:
        sorted_candles = sorted_candles[:-1]

    by_date: dict[date, Candle] = {}
    for candle in sorted_candles:
        by_date[candle.timestamp.date()] = candle

    ordered = [by_date[d] for d in sorted(by_date)]
    return pd.DataFrame(
        {
            "timestamp": [c.timestamp for c in ordered],
            "trade_date": [c.timestamp.date() for c in ordered],
            "open": [float(c.open) for c in ordered],
            "high": [float(c.high) for c in ordered],
            "low": [float(c.low) for c in ordered],
            "close": [float(c.close) for c in ordered],
            "volume": [float(c.volume) for c in ordered],
        }
    )


def calculate_intraday_rvol_baseline(
    candles_15m: Sequence[Candle],
    *,
    periods: int = INTRADAY_RVOL_LOOKBACK_BARS,
    current_candle_complete: bool = False,
) -> dict[str, Any]:
    """Compute the 15-minute rolling volume baseline excluding incomplete bars.

    Requires at least ``periods`` (default 20) previous completed 15-minute candles.
    """
    n = _validate_period(periods, "periods")
    if not candles_15m:
        return {
            "interval": INTRADAY_RVOL_INTERVAL,
            "baseline_volume": None,
            "bars_used": 0,
            "required_bars": n,
            "is_complete": False,
            "insufficient_data": True,
        }

    for candle in candles_15m:
        if candle.interval != INTRADAY_RVOL_INTERVAL:
            raise DataValidationError(
                f"Intraday RVOL baseline requires '{INTRADAY_RVOL_INTERVAL}' candles; got '{candle.interval}'."
            )

    sorted_bars = sorted(candles_15m, key=lambda c: c.timestamp)
    completed_bars = sorted_bars if current_candle_complete else sorted_bars[:-1]

    if len(completed_bars) < n:
        return {
            "interval": INTRADAY_RVOL_INTERVAL,
            "baseline_volume": None,
            "bars_used": len(completed_bars),
            "required_bars": n,
            "is_complete": False,
            "insufficient_data": True,
        }

    volumes = pd.Series([float(c.volume) for c in completed_bars], dtype="float64")
    sma_vol = calculate_sma(volumes, n)
    baseline_volume = _last_finite(sma_vol)
    is_complete = baseline_volume is not None

    return {
        "interval": INTRADAY_RVOL_INTERVAL,
        "baseline_volume": baseline_volume,
        "bars_used": n,
        "required_bars": n,
        "is_complete": is_complete,
        "insufficient_data": not is_complete,
    }


def calculate_tod_cumulative_rvol_baseline(
    candles_1m: Sequence[Candle],
    *,
    sessions: int = INTRADAY_RVOL_TOD_SESSIONS,
    market_open: time = time(9, 15),
    market_close: time = time(15, 30),
) -> dict[str, Any]:
    """Compute average cumulative volume per minute-of-day (HH:MM IST) over the last ``sessions`` days.

    Carries forward each session's running cumulative volume across minutes with
    no trades so quiet minutes remain comparable. Returns ``is_complete=False``
    when fewer than ``sessions`` distinct sessions are present.
    """
    n = _validate_period(sessions, "sessions")
    if market_open >= market_close:
        raise DataValidationError("market_open must be earlier than market_close.")

    if not candles_1m:
        return {
            "interval": INTRADAY_RVOL_TOD_INTERVAL,
            "baseline_by_minute": {},
            "sessions_used": 0,
            "required_sessions": n,
            "is_complete": False,
            "insufficient_data": True,
        }

    by_day: dict[date, dict[time, int]] = {}
    for candle in candles_1m:
        if candle.interval != INTRADAY_RVOL_TOD_INTERVAL:
            raise DataValidationError(
                f"Time-of-day RVOL baseline requires '{INTRADAY_RVOL_TOD_INTERVAL}' candles; got '{candle.interval}'."
            )
        ts_ist = to_ist(candle.timestamp)
        bar_time = ts_ist.timetz().replace(tzinfo=None, second=0, microsecond=0)
        if bar_time < market_open or bar_time >= market_close:
            continue
        by_day.setdefault(ts_ist.date(), {})[bar_time] = int(candle.volume)

    ordered_days = sorted(by_day.keys())
    if len(ordered_days) < n:
        return {
            "interval": INTRADAY_RVOL_TOD_INTERVAL,
            "baseline_by_minute": {},
            "sessions_used": len(ordered_days),
            "required_sessions": n,
            "is_complete": False,
            "insufficient_data": True,
        }

    selected_days = ordered_days[-n:]
    anchor_date = date(2000, 1, 1)
    start_dt = datetime.combine(anchor_date, market_open, tzinfo=IST)
    end_dt = datetime.combine(anchor_date, market_close, tzinfo=IST)
    minute_slots: list[tuple[time, str]] = []
    cur = start_dt
    while cur < end_dt:
        t_val = cur.timetz().replace(tzinfo=None)
        minute_slots.append((t_val, t_val.strftime("%H:%M")))
        cur += timedelta(minutes=1)

    totals = [0.0] * len(minute_slots)
    for trading_day in selected_days:
        day_bars = by_day[trading_day]
        running = 0
        for idx, (t_val, _label) in enumerate(minute_slots):
            vol = day_bars.get(t_val)
            if vol is not None:
                running += vol
            totals[idx] += running

    baseline_by_minute: dict[str, float] = {}
    for idx, (_t_val, label) in enumerate(minute_slots):
        avg = totals[idx] / n
        if avg > 0.0:
            baseline_by_minute[label] = round(avg, 2)

    is_complete = bool(baseline_by_minute)
    return {
        "interval": INTRADAY_RVOL_TOD_INTERVAL,
        "baseline_by_minute": baseline_by_minute,
        "sessions_used": n,
        "required_sessions": n,
        "is_complete": is_complete,
        "insufficient_data": not is_complete,
    }


def compute_daily_baseline(
    daily_candles: Sequence[Candle],
    nifty_candles: Sequence[Candle],
    sector_candles: Sequence[Candle] | None = None,
    *,
    include_incomplete_last: bool = False,
    min_required_candles: int = MIN_SWING_DAILY_CANDLES,
) -> dict[str, Any]:
    """Compute daily indicators, session levels, and relative strength for a symbol.

    Returns an explicit ``insufficient_data=True`` / ``is_complete=False`` result
    when fewer than ``min_required_candles`` (default 200) completed daily bars
    are available, without substituting missing values with zeros.
    """
    _validate_period(min_required_candles, "min_required_candles")

    stock_df = _candles_to_frame(daily_candles, exclude_last_incomplete=include_incomplete_last)
    nifty_df = _candles_to_frame(nifty_candles, exclude_last_incomplete=include_incomplete_last)
    sector_df = (
        _candles_to_frame(sector_candles, exclude_last_incomplete=include_incomplete_last)
        if sector_candles
        else pd.DataFrame()
    )

    instrument_key = daily_candles[0].instrument_key if daily_candles else None
    trade_date: date | None = stock_df["trade_date"].iloc[-1] if not stock_df.empty else None
    valid_count = len(stock_df)

    pdh = _clean_float(stock_df["high"].iloc[-1]) if valid_count >= 1 else None
    pdl = _clean_float(stock_df["low"].iloc[-1]) if valid_count >= 1 else None
    pdc = _clean_float(stock_df["close"].iloc[-1]) if valid_count >= 1 else None

    ema20 = _last_finite(calculate_ema(stock_df["close"], 20)) if valid_count >= 20 else None
    ema50 = _last_finite(calculate_ema(stock_df["close"], 50)) if valid_count >= 50 else None
    sma200 = _last_finite(calculate_sma(stock_df["close"], 200)) if valid_count >= 200 else None
    rsi14 = _last_finite(calculate_rsi(stock_df["close"], 14)) if valid_count >= 15 else None
    atr14 = (
        _last_finite(calculate_atr(stock_df["high"], stock_df["low"], stock_df["close"], 14))
        if valid_count >= 14
        else None
    )
    sma20_volume = _last_finite(calculate_sma(stock_df["volume"], 20)) if valid_count >= 20 else None

    nifty_close = nifty_df["close"] if not nifty_df.empty else pd.Series(dtype="float64")
    sector_close = sector_df["close"] if not sector_df.empty else None
    stock_close = stock_df["close"] if not stock_df.empty else pd.Series(dtype="float64")

    rs = calculate_relative_strength(stock_close, nifty_close, sector_close, periods=20)

    required_values: dict[str, Any] = {
        "pdh": pdh,
        "pdl": pdl,
        "pdc": pdc,
        "sma20_volume": sma20_volume,
        "ema20": ema20,
        "ema50": ema50,
        "sma200": sma200,
        "rsi14": rsi14,
        "atr14": atr14,
        "return20_pct": rs["return20_pct"],
        "rs_vs_nifty20_pct": rs["rs_vs_nifty20_pct"],
    }
    if sector_close is not None:
        required_values["rs_vs_sector20_pct"] = rs["rs_vs_sector20_pct"]

    missing_fields = [name for name, val in required_values.items() if val is None]
    has_min_history = valid_count >= min_required_candles
    is_complete = has_min_history and not missing_fields

    return {
        "instrument_key": instrument_key,
        "trade_date": trade_date,
        "pdh": pdh,
        "pdl": pdl,
        "pdc": pdc,
        "sma20_volume": sma20_volume,
        "ema20": ema20,
        "ema50": ema50,
        "sma200": sma200,
        "rsi14": rsi14,
        "atr14": atr14,
        "return20_pct": rs["return20_pct"],
        "nifty_return20_pct": rs["nifty_return20_pct"],
        "sector_return20_pct": rs["sector_return20_pct"],
        "rs_vs_nifty20_pct": rs["rs_vs_nifty20_pct"],
        "rs_vs_sector20_pct": rs["rs_vs_sector20_pct"],
        "previous_futures_oi": None,
        "is_complete": is_complete,
        "insufficient_data": not is_complete,
        "valid_candle_count": valid_count,
        "min_required_candles": min_required_candles,
        "missing_fields": missing_fields,
    }
