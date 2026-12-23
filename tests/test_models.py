"""Unit tests for shared domain enums and dataclasses."""

from __future__ import annotations

import dataclasses
from datetime import date, datetime, timezone

import pytest

from common.clock import IST
from common.errors import DataValidationError
from common.models import (
    ActiveTrade,
    Candle,
    Direction,
    GradedOutcome,
    Instrument,
    OptionLeg,
    Section,
    Signal,
    SignalStatus,
    Tick,
    TradeAction,
    TradeStatus,
)


def test_enums_have_expected_members() -> None:
    assert [m.value for m in Section] == ["INTRADAY", "SWING", "FNO"]
    assert [m.value for m in Direction] == ["BULLISH", "BEARISH"]
    assert [m.value for m in SignalStatus] == [
        "GENERATED",
        "ALERTED",
        "IGNORED",
        "TAKEN",
        "GAP_INVALIDATED",
        "INVALIDATED",
        "CLOSED",
        "EXPIRED",
    ]
    assert [m.value for m in GradedOutcome] == [
        "TARGET_HIT",
        "STOP_LOSS_HIT",
        "EXPIRED",
        "NOT_TRIGGERED",
        "AMBIGUOUS",
    ]
    assert [m.value for m in TradeStatus] == ["OPEN", "CLOSED"]
    assert [m.value for m in TradeAction] == ["NONE", "TRAIL_SL_TO_COST", "EXIT_NOW"]


def test_fixtures_are_valid(
    sample_equity_instrument: Instrument,
    sample_future_instrument: Instrument,
    sample_candles: list[Candle],
    sample_option_leg: OptionLeg,
    sample_signal: Signal,
) -> None:
    assert sample_equity_instrument.active is True
    assert sample_future_instrument.lot_size == 250
    assert len(sample_candles) == 5
    assert all(c.timestamp.tzinfo is not None for c in sample_candles)
    assert sample_option_leg.quantity % sample_option_leg.lot_size == 0
    assert sample_signal.status == SignalStatus.GENERATED


def test_no_mutable_default_arguments() -> None:
    for cls in (Instrument, Candle, Tick, OptionLeg, Signal, ActiveTrade):
        for field in dataclasses.fields(cls):
            assert field.default is dataclasses.MISSING or not isinstance(
                field.default, (list, dict, set)
            ), f"{cls.__name__}.{field.name} has a mutable default argument"


@pytest.mark.parametrize("bad_price", [0, -10.5, float("nan"), float("inf"), float("-inf")])
def test_candle_rejects_invalid_prices(bad_price: float) -> None:
    with pytest.raises(DataValidationError):
        Candle(
            instrument_key="NSE_EQ|X",
            timestamp=datetime(2026, 12, 21, 9, 15, tzinfo=IST),
            interval="5m",
            open=bad_price,
            high=105.0,
            low=95.0,
            close=100.0,
            volume=1000,
        )


def test_candle_rejects_naive_timestamp_and_bad_ohlc() -> None:
    with pytest.raises(DataValidationError, match="timezone-aware"):
        Candle(
            instrument_key="NSE_EQ|X",
            timestamp=datetime(2026, 12, 21, 9, 15),
            interval="5m",
            open=100.0,
            high=102.0,
            low=99.0,
            close=101.0,
            volume=100,
        )

    with pytest.raises(DataValidationError, match="high"):
        Candle(
            instrument_key="NSE_EQ|X",
            timestamp=datetime(2026, 12, 21, 9, 15, tzinfo=IST),
            interval="5m",
            open=100.0,
            high=99.0,
            low=98.0,
            close=98.5,
            volume=100,
        )


def test_tick_validation() -> None:
    tick = Tick(
        instrument_key="NSE_EQ|X",
        timestamp=datetime(2026, 12, 21, 3, 45, tzinfo=timezone.utc),
        ltp=150.25,
        atp=149.8,
        vtt=10_000,
        oi=5000,
        previous_close=148.0,
        volume_delta=100,
    )
    assert tick.ltp == 150.25

    with pytest.raises(DataValidationError, match="timezone-aware"):
        Tick(instrument_key="NSE_EQ|X", timestamp=datetime(2026, 12, 21, 9, 15), ltp=150.0)

    with pytest.raises(DataValidationError):
        Tick(instrument_key="NSE_EQ|X", timestamp=datetime(2026, 12, 21, 9, 15, tzinfo=IST), ltp=0.0)


def test_option_leg_quantity_must_be_multiple_of_lot_size() -> None:
    with pytest.raises(DataValidationError, match="multiple of lot_size"):
        OptionLeg(
            instrument_key="NSE_FO|OPT",
            trading_symbol="TEST26DEC100CE",
            expiry_date=date(2026, 12, 31),
            strike_price=100.0,
            option_type="CE",
            side="BUY",
            lot_size=250,
            quantity=300,
        )

    with pytest.raises(DataValidationError, match="ask_price"):
        OptionLeg(
            instrument_key="NSE_FO|OPT",
            trading_symbol="TEST26DEC100CE",
            expiry_date=date(2026, 12, 31),
            strike_price=100.0,
            option_type="CE",
            side="BUY",
            bid_price=10.0,
            ask_price=9.5,
            lot_size=250,
            quantity=250,
        )


def test_signal_nullable_levels_and_metadata_serializability(sample_signal: Signal) -> None:
    no_levels = dataclasses.replace(sample_signal, stop_loss=None, target_1=None, target_2=None)
    assert no_levels.stop_loss is None
    assert no_levels.target_1 is None
    assert no_levels.target_2 is None

    # Naive timestamp rejected
    with pytest.raises(DataValidationError, match="timezone-aware"):
        dataclasses.replace(sample_signal, timestamp=datetime(2026, 12, 21, 9, 45))

    # Non-JSON-serializable metadata rejected
    with pytest.raises(DataValidationError, match="JSON serializable"):
        dataclasses.replace(sample_signal, metadata={"bad": {1, 2, 3}})

    # NaN in metadata rejected
    with pytest.raises(DataValidationError, match="JSON serializable"):
        dataclasses.replace(sample_signal, metadata={"bad": float("nan")})


def test_signal_metadata_is_copied(sample_signal: Signal) -> None:
    source = {"k": "v"}
    sig = dataclasses.replace(sample_signal, metadata=source)
    source["k"] = "mutated"
    assert sig.metadata["k"] == "v"


def test_active_trade_validation(sample_option_leg: OptionLeg) -> None:
    trade = ActiveTrade(
        id="trd-001",
        signal_id="sig-test-001",
        section=Section.FNO,
        symbol="TESTBANK",
        instrument_key="NSE_FO|TEST_OPT_CE_100",
        direction=Direction.BULLISH,
        product="NRML",
        entry_price=4.5,
        quantity=500,
        sector="Banking",
        stop_loss=None,
        target_1=None,
        target_2=None,
        legs=[sample_option_leg],  # type: ignore[arg-type]
        live_pnl=-125.0,
        realized_pnl=0.0,
        trail_state=TradeAction.NONE,
        status=TradeStatus.OPEN,
    )
    assert isinstance(trade.legs, tuple)
    assert trade.legs[0] == sample_option_leg
    assert trade.live_pnl == -125.0

    with pytest.raises(DataValidationError):
        dataclasses.replace(trade, entry_price=-1.0)

    with pytest.raises(DataValidationError, match="OptionLeg"):
        dataclasses.replace(trade, legs=("not-a-leg",))  # type: ignore[arg-type]
