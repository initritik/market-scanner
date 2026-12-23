"""Unit tests with manually verifiable synthetic candles for technical indicators."""

from __future__ import annotations

import math
from datetime import datetime, timedelta

import numpy as np
import pandas as pd
import pytest

from common.clock import IST
from common.errors import DataValidationError, InsufficientMarketDataError
from common.models import Candle
from indicators.technicals import (
    MIN_SWING_DAILY_CANDLES,
    calculate_atr,
    calculate_ema,
    calculate_intraday_rvol_baseline,
    calculate_relative_return,
    calculate_relative_strength,
    calculate_rsi,
    calculate_sma,
    calculate_tod_cumulative_rvol_baseline,
    compute_daily_baseline,
)


def _make_daily_candles(
    instrument_key: str,
    closes: list[float],
    *,
    volumes: list[int] | None = None,
    spread: float = 2.0,
) -> list[Candle]:
    base = datetime(2026, 1, 1, 15, 30, tzinfo=IST)
    candles: list[Candle] = []
    for i, close_val in enumerate(closes):
        vol = volumes[i] if volumes is not None else 1000 + i * 10
        open_val = close_val - 0.5 if close_val > 1.0 else close_val
        high_val = close_val + spread
        low_val = max(0.01, open_val - spread)
        candles.append(
            Candle(
                instrument_key=instrument_key,
                timestamp=base + timedelta(days=i),
                interval="1d",
                open=open_val,
                high=high_val,
                low=low_val,
                close=close_val,
                volume=vol,
            )
        )
    return candles


def test_calculate_sma_manual_and_nan_handling() -> None:
    s = pd.Series([10.0, 20.0, 30.0, np.nan, 50.0, 60.0, 70.0])
    sma = calculate_sma(s, 3)

    assert math.isnan(sma.iloc[0])
    assert math.isnan(sma.iloc[1])
    assert sma.iloc[2] == pytest.approx(20.0)
    # NaN is never treated as 0
    assert math.isnan(sma.iloc[3])
    assert math.isnan(sma.iloc[4])
    assert math.isnan(sma.iloc[5])
    assert sma.iloc[6] == pytest.approx(60.0)


def test_calculate_ema_manual_sma_seeded() -> None:
    # Period=3 -> alpha=0.5. Seed at index 2 = mean(10, 20, 30) = 20.
    # Index 3: 0.5*40 + 0.5*20 = 30. Index 4: 0.5*50 + 0.5*30 = 40.
    s = pd.Series([10.0, 20.0, 30.0, 40.0, 50.0])
    ema = calculate_ema(s, 3)

    assert math.isnan(ema.iloc[0])
    assert math.isnan(ema.iloc[1])
    assert ema.iloc[2] == pytest.approx(20.0)
    assert ema.iloc[3] == pytest.approx(30.0)
    assert ema.iloc[4] == pytest.approx(40.0)


def test_calculate_rsi_manual_and_edge_cases() -> None:
    # Hand-verified Wilder RSI with period=3:
    # closes = [10, 12, 11, 14, 15]
    # deltas = [nan, +2, -1, +3, +1]
    # gains  = [nan,  2,  0,  3,  1]
    # losses = [nan,  0,  1,  0,  0]
    # idx 3: avg_gain=(2+0+3)/3=5/3, avg_loss=(0+1+0)/3=1/3 -> RS=5 -> RSI=100 - 100/6 = 83.3333...
    # idx 4: avg_gain=((5/3)*2 + 1)/3=13/9, avg_loss=((1/3)*2 + 0)/3=2/9 -> RS=6.5 -> RSI=100 - 100/7.5
    s = pd.Series([10.0, 12.0, 11.0, 14.0, 15.0])
    rsi = calculate_rsi(s, period=3)
    assert math.isnan(rsi.iloc[2])
    assert rsi.iloc[3] == pytest.approx(100.0 - (100.0 / 6.0))
    assert rsi.iloc[4] == pytest.approx(100.0 - (100.0 / 7.5))

    # Flat prices -> 50.0 (no 0/0 NaN)
    flat = pd.Series([100.0] * 20)
    assert calculate_rsi(flat, period=14).iloc[-1] == pytest.approx(50.0)

    # Pure uptrend -> 100.0 (no ZeroDivisionError)
    up = pd.Series([100.0 + i for i in range(25)])
    assert calculate_rsi(up, period=14).iloc[-1] == pytest.approx(100.0)

    # Pure downtrend -> 0.0
    down = pd.Series([200.0 - i for i in range(25)])
    assert calculate_rsi(down, period=14).iloc[-1] == pytest.approx(0.0)


def test_calculate_atr_manual_and_flat_prices() -> None:
    # idx 0: H=12, L=10, C=11 -> TR = 2
    # idx 1: H=15, L=12, C=14 -> TR = max(3, |15-11|=4, |12-11|=1) = 4
    # idx 2: H=14, L=10, C=11 -> TR = max(4, |14-14|=0, |10-14|=4) = 4
    # idx 3: H=13, L=11, C=12 -> TR = max(2, |13-11|=2, |11-11|=0) = 2
    # Wilder ATR(3):
    # idx 2 = mean(2, 4, 4) = 10/3
    # idx 3 = ((10/3)*2 + 2) / 3 = 26/9
    high = pd.Series([12.0, 15.0, 14.0, 13.0])
    low = pd.Series([10.0, 12.0, 10.0, 11.0])
    close = pd.Series([11.0, 14.0, 11.0, 12.0])

    atr = calculate_atr(high, low, close, period=3)
    assert math.isnan(atr.iloc[1])
    assert atr.iloc[2] == pytest.approx(10.0 / 3.0)
    assert atr.iloc[3] == pytest.approx(26.0 / 9.0)

    # Flat prices -> ATR 0.0
    flat = pd.Series([50.0] * 16)
    assert calculate_atr(flat, flat, flat, period=14).iloc[-1] == pytest.approx(0.0)

    # Mismatched lengths rejected
    with pytest.raises(DataValidationError):
        calculate_atr(high, low.iloc[:-1], close, period=3)


def test_relative_return_and_relative_strength() -> None:
    stock = pd.Series([100.0] * 20 + [120.0])  # +20%
    nifty = pd.Series([200.0] * 20 + [220.0])  # +10%
    sector = pd.Series([400.0] * 20 + [460.0])  # +15%

    assert calculate_relative_return(stock, periods=20) == pytest.approx(20.0)
    assert calculate_relative_return(pd.Series([50.0] * 21), periods=20) == pytest.approx(0.0)

    # Zero denominator returns NaN (never ZeroDivisionError)
    assert math.isnan(calculate_relative_return(pd.Series([0.0] * 21), periods=20))

    # Insufficient data raises explicitly
    with pytest.raises(InsufficientMarketDataError):
        calculate_relative_return(pd.Series([100.0] * 10), periods=20)

    # Missing NaN endpoint raises explicitly (never replaced with zero)
    with pytest.raises(InsufficientMarketDataError):
        calculate_relative_return(pd.Series([100.0] * 20 + [np.nan]), periods=20)

    rs = calculate_relative_strength(stock, nifty, sector, periods=20)
    assert rs["return20_pct"] == pytest.approx(20.0)
    assert rs["nifty_return20_pct"] == pytest.approx(10.0)
    assert rs["sector_return20_pct"] == pytest.approx(15.0)
    assert rs["rs_vs_nifty20_pct"] == pytest.approx(10.0)
    assert rs["rs_vs_sector20_pct"] == pytest.approx(5.0)
    assert rs["is_complete"] is True

    # Unknown sector (None) keeps sector fields None without failing
    rs_no_sector = calculate_relative_strength(stock, nifty, None, periods=20)
    assert rs_no_sector["sector_return20_pct"] is None
    assert rs_no_sector["rs_vs_sector20_pct"] is None
    assert rs_no_sector["is_complete"] is True


def test_compute_daily_baseline_complete_and_incomplete() -> None:
    # Linear uptrend: close[i] = 100 + i for 220 sessions -> exact SMA200 known manually.
    stock_closes = [100.0 + i for i in range(220)]
    nifty_closes = [1000.0] * 220  # 0% return
    sector_closes = [500.0] * 200 + [500.0 + (i * 0.5) for i in range(20)]

    stock_candles = _make_daily_candles(
        "NSE_EQ|TEST",
        stock_closes,
        volumes=[2000] * 220,
        spread=1.0,
    )
    nifty_candles = _make_daily_candles("NSE_INDEX|Nifty 50", nifty_closes, spread=5.0)
    sector_candles = _make_daily_candles("NSE_INDEX|Nifty Bank", sector_closes, spread=5.0)

    baseline = compute_daily_baseline(stock_candles, nifty_candles, sector_candles)
    assert baseline["is_complete"] is True
    assert baseline["insufficient_data"] is False
    assert baseline["valid_candle_count"] == 220
    assert baseline["missing_fields"] == []

    # Last 200 closes are 120..319 -> mean = (120 + 319) / 2 = 219.5
    assert baseline["sma200"] == pytest.approx(219.5)
    assert baseline["sma20_volume"] == pytest.approx(2000.0)
    assert baseline["pdh"] == pytest.approx(stock_candles[-1].high)
    assert baseline["pdl"] == pytest.approx(stock_candles[-1].low)
    assert baseline["pdc"] == pytest.approx(stock_candles[-1].close)
    assert baseline["rsi14"] == pytest.approx(100.0)
    assert baseline["atr14"] is not None and baseline["atr14"] > 0

    expected_stock_ret = ((stock_closes[-1] - stock_closes[-21]) / stock_closes[-21]) * 100.0
    assert baseline["return20_pct"] == pytest.approx(expected_stock_ret)
    assert baseline["rs_vs_nifty20_pct"] == pytest.approx(expected_stock_ret)
    expected_sector_ret = ((sector_closes[-1] - sector_closes[-21]) / sector_closes[-21]) * 100.0
    assert baseline["rs_vs_sector20_pct"] == pytest.approx(expected_stock_ret - expected_sector_ret)

    # Incomplete history (< 200 sessions) returns explicit insufficient-data state
    short_candles = stock_candles[: MIN_SWING_DAILY_CANDLES - 1]
    incomplete = compute_daily_baseline(short_candles, nifty_candles, sector_candles)
    assert incomplete["is_complete"] is False
    assert incomplete["insufficient_data"] is True
    assert incomplete["sma200"] is None
    assert "sma200" in incomplete["missing_fields"]

    # Exclude last incomplete bar from rolling calculations and PDH/PDL/PDC
    with_incomplete = compute_daily_baseline(
        stock_candles,
        nifty_candles,
        sector_candles,
        include_incomplete_last=True,
    )
    assert with_incomplete["valid_candle_count"] == 219
    assert with_incomplete["pdc"] == pytest.approx(stock_candles[-2].close)


def test_intraday_rvol_baseline_uses_15m_and_excludes_incomplete_bar() -> None:
    base = datetime(2026, 12, 21, 9, 15, tzinfo=IST)
    bars_15m = [
        Candle(
            instrument_key="NSE_EQ|TEST",
            timestamp=base + timedelta(minutes=15 * i),
            interval="15m",
            open=100.0,
            high=101.0,
            low=99.0,
            close=100.5,
            volume=1000 if i < 20 else 99_999,  # 21st incomplete bar has huge volume
        )
        for i in range(21)
    ]

    result = calculate_intraday_rvol_baseline(bars_15m, periods=20, current_candle_complete=False)
    assert result["is_complete"] is True
    assert result["baseline_volume"] == pytest.approx(1000.0)
    assert result["bars_used"] == 20

    # Fewer than 20 completed bars -> explicit insufficient data
    short_result = calculate_intraday_rvol_baseline(bars_15m[:20], periods=20, current_candle_complete=False)
    assert short_result["is_complete"] is False
    assert short_result["insufficient_data"] is True
    assert short_result["baseline_volume"] is None

    # Rejects daily candles for intraday RVOL baseline
    daily_bar = _make_daily_candles("NSE_EQ|TEST", [100.0])
    with pytest.raises(DataValidationError, match="15m"):
        calculate_intraday_rvol_baseline(daily_bar)


def test_tod_cumulative_rvol_baseline_averages_10_sessions_and_carries_forward() -> None:
    bars_1m: list[Candle] = []
    # 10 sessions; morning has low volume, afternoon has huge volume.
    # Omit 09:16 on each session to verify zero-trade minute carry-forward.
    for day_offset in range(10):
        day_base = datetime(2026, 12, 1, 9, 15, tzinfo=IST) + timedelta(days=day_offset)
        vol_scale = day_offset + 1  # mean(1..10) = 5.5
        for minute_offset, base_vol in ((0, 100), (2, 200), (19, 300), (300, 5000)):
            bars_1m.append(
                Candle(
                    instrument_key="NSE_EQ|TEST",
                    timestamp=day_base + timedelta(minutes=minute_offset),
                    interval="1m",
                    open=100.0,
                    high=101.0,
                    low=99.0,
                    close=100.5,
                    volume=base_vol * vol_scale,
                )
            )

    res = calculate_tod_cumulative_rvol_baseline(bars_1m, sessions=10)
    assert res["is_complete"] is True
    assert res["sessions_used"] == 10
    bmap = res["baseline_by_minute"]
    assert bmap["09:15"] == pytest.approx(100 * 5.5)
    assert bmap["09:16"] == pytest.approx(100 * 5.5)  # carried forward across missing bar
    assert bmap["09:17"] == pytest.approx(300 * 5.5)
    assert bmap["09:34"] == pytest.approx(600 * 5.5)
    assert bmap["14:15"] == pytest.approx(5600 * 5.5)

    # Fewer than 10 sessions -> incomplete
    short_res = calculate_tod_cumulative_rvol_baseline(bars_1m[:-4], sessions=10)
    assert short_res["is_complete"] is False
    assert short_res["insufficient_data"] is True
    assert short_res["sessions_used"] == 9
    assert short_res["baseline_by_minute"] == {}

    # Rejects 15m candles
    with pytest.raises(DataValidationError, match="1m"):
        calculate_tod_cumulative_rvol_baseline(
            [Candle("NSE_EQ|TEST", datetime(2026, 12, 1, 9, 15, tzinfo=IST), "15m", 100, 101, 99, 100, 500)]
        )
