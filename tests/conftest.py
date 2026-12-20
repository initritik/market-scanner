"""Reusable pytest fixtures for instruments, candles, option legs, and signals."""

from __future__ import annotations

from datetime import date, datetime, timedelta

import pytest

from common.clock import IST
from common.models import (
    Candle,
    Direction,
    Instrument,
    OptionLeg,
    Section,
    Signal,
    SignalStatus,
)


@pytest.fixture
def sample_equity_instrument() -> Instrument:
    """Return a representative NSE equity Instrument fixture."""
    return Instrument(
        instrument_key="NSE_EQ|TEST_INE000A01010",
        segment="NSE_EQ",
        instrument_type="EQ",
        exchange="NSE",
        trading_symbol="TESTBANK",
        name="Test Bank Limited",
        isin="INE000A01010",
        lot_size=1,
        tick_size=0.05,
        sector="Banking",
        sector_index_key="NSE_INDEX|Nifty Bank",
        active=True,
    )


@pytest.fixture
def sample_future_instrument() -> Instrument:
    """Return a representative NSE stock future Instrument fixture."""
    return Instrument(
        instrument_key="NSE_FO|TEST_FUT_001",
        segment="NSE_FO",
        instrument_type="FUT",
        exchange="NSE",
        trading_symbol="TESTBANK26DECFUT",
        name="Test Bank Dec Future",
        underlying_symbol="TESTBANK",
        underlying_key="NSE_EQ|TEST_INE000A01010",
        expiry_date=date(2026, 12, 31),
        lot_size=250,
        tick_size=0.05,
        sector="Banking",
        sector_index_key="NSE_INDEX|Nifty Bank",
        active=True,
    )


@pytest.fixture
def sample_candles() -> list[Candle]:
    """Return a sequence of deterministic timezone-aware 5-minute candles."""
    base_time = datetime(2026, 12, 21, 9, 15, tzinfo=IST)
    closes = [100.0, 101.0, 101.5, 102.2, 103.0]
    candles: list[Candle] = []
    prev_close = 99.5
    for idx, close_price in enumerate(closes):
        open_price = prev_close
        high_price = max(open_price, close_price) + 0.5
        low_price = min(open_price, close_price) - 0.4
        candles.append(
            Candle(
                instrument_key="NSE_EQ|TEST_INE000A01010",
                timestamp=base_time + timedelta(minutes=5 * idx),
                interval="5m",
                open=open_price,
                high=high_price,
                low=low_price,
                close=close_price,
                volume=10_000 + idx * 1_500,
                vwap=(open_price + high_price + low_price + close_price) / 4.0,
            )
        )
        prev_close = close_price
    return candles


@pytest.fixture
def sample_option_leg() -> OptionLeg:
    """Return a valid OptionLeg fixture whose quantity is a multiple of lot_size."""
    return OptionLeg(
        instrument_key="NSE_FO|TEST_OPT_CE_100",
        trading_symbol="TESTBANK26DEC100CE",
        expiry_date=date(2026, 12, 31),
        strike_price=100.0,
        option_type="CE",
        side="BUY",
        delta=0.52,
        iv=18.5,
        ltp=4.5,
        bid_price=4.45,
        ask_price=4.55,
        volume=1200,
        oi=50_000,
        prev_oi=45_000,
        lot_size=250,
        quantity=500,
        entry_price=4.5,
    )


@pytest.fixture
def sample_signal() -> Signal:
    """Return a representative Signal fixture."""
    return Signal(
        id="sig-test-001",
        timestamp=datetime(2026, 12, 21, 9, 45, tzinfo=IST),
        trading_day=date(2026, 12, 21),
        section=Section.INTRADAY,
        symbol="TESTBANK",
        instrument_key="NSE_EQ|TEST_INE000A01010",
        direction=Direction.BULLISH,
        timeframe="5m",
        score=4,
        entry_price=103.0,
        stop_loss=101.0,
        target_1=106.0,
        target_2=108.0,
        suggested_qty=500,
        metadata={"note": "fixture", "checks": ["vwap", "rvol"]},
        status=SignalStatus.GENERATED,
        graded_outcome=None,
    )
