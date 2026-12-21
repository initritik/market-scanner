"""Unit tests for position sizing, targets, and defined-risk F&O max loss."""

from __future__ import annotations

import pytest

from common.errors import DataValidationError
from common.models import Direction
from risk.sizing import (
    calculate_defined_strategy_max_loss,
    calculate_equity_quantity,
    calculate_option_quantity,
    calculate_target,
)


def test_calculate_equity_quantity_floor_and_caps() -> None:
    # floor(1000 / |100 - 97|) = floor(333.33) = 333 (never rounded up)
    assert calculate_equity_quantity(100.0, 97.0, 1000.0, direction=Direction.BULLISH) == 333
    # Short position: SL above entry
    assert calculate_equity_quantity(100.0, 104.0, 1000.0, direction=Direction.BEARISH) == 250
    # Max notional cap: floor(10000 / 100) = 100 < 333
    assert calculate_equity_quantity(100.0, 97.0, 1000.0, max_notional=10_000.0) == 100
    # Cannot fund even 1 share -> 0
    assert calculate_equity_quantity(5000.0, 4900.0, 1000.0, max_notional=2000.0) == 0
    assert calculate_equity_quantity(100.0, 90.0, 5.0) == 0

    # Zero risk distance rejected
    with pytest.raises(DataValidationError):
        calculate_equity_quantity(100.0, 100.0, 1000.0)

    # Wrong-side stop-loss rejected when direction supplied
    with pytest.raises(DataValidationError):
        calculate_equity_quantity(100.0, 105.0, 1000.0, direction=Direction.BULLISH)
    with pytest.raises(DataValidationError):
        calculate_equity_quantity(100.0, 95.0, 1000.0, direction=Direction.BEARISH)


def test_calculate_option_quantity() -> None:
    # floor(2000 / 750) = 2 lots -> 2 * 50 = 100
    assert calculate_option_quantity(750.0, 2000.0, 50) == 100
    # Cannot afford 1 lot -> 0
    assert calculate_option_quantity(2500.0, 2000.0, 50) == 0
    with pytest.raises(DataValidationError):
        calculate_option_quantity(0.0, 2000.0, 50)


def test_calculate_target() -> None:
    assert calculate_target(100.0, 95.0, 2.0, Direction.BULLISH) == pytest.approx(110.0)
    assert calculate_target(100.0, 105.0, 2.0, Direction.BEARISH) == pytest.approx(90.0)
    with pytest.raises(DataValidationError):
        calculate_target(100.0, 105.0, 2.0, Direction.BULLISH)
    with pytest.raises(DataValidationError):
        calculate_target(100.0, 95.0, 2.0, Direction.BEARISH)


def test_defined_strategy_max_loss_supported_strategies() -> None:
    lot = 50

    # 1. Single long call: premium * lot = 80 * 50 = 4000
    assert calculate_defined_strategy_max_loss(
        [{"option_type": "CE", "side": "BUY", "strike_price": 24000, "entry_price": 80}],
        24000,
        lot,
    ) == pytest.approx(4000.0)

    # 2. Single long put: 60 * 50 = 3000
    assert calculate_defined_strategy_max_loss(
        [{"option_type": "PE", "side": "BUY", "strike_price": 24000, "entry_price": 60}],
        24000,
        lot,
    ) == pytest.approx(3000.0)

    # 3. Bull call spread (debit = 120 - 50 = 70 -> 3500)
    assert calculate_defined_strategy_max_loss(
        [
            {"option_type": "CE", "side": "BUY", "strike_price": 24000, "entry_price": 120},
            {"option_type": "CE", "side": "SELL", "strike_price": 24200, "entry_price": 50},
        ],
        24000,
        lot,
    ) == pytest.approx(3500.0)

    # 4. Bear put spread (debit = 130 - 60 = 70 -> 3500)
    assert calculate_defined_strategy_max_loss(
        [
            {"option_type": "PE", "side": "BUY", "strike_price": 24000, "entry_price": 130},
            {"option_type": "PE", "side": "SELL", "strike_price": 23800, "entry_price": 60},
        ],
        24000,
        lot,
    ) == pytest.approx(3500.0)

    # 5. Bull put credit spread: width=200, credit=60 -> (200 - 60) * 50 = 7000
    assert calculate_defined_strategy_max_loss(
        [
            {"option_type": "PE", "side": "SELL", "strike_price": 24000, "entry_price": 100},
            {"option_type": "PE", "side": "BUY", "strike_price": 23800, "entry_price": 40},
        ],
        24000,
        lot,
    ) == pytest.approx(7000.0)

    # 6. Bear call credit spread: width=200, credit=55 -> (200 - 55) * 50 = 7250
    assert calculate_defined_strategy_max_loss(
        [
            {"option_type": "CE", "side": "SELL", "strike_price": 24000, "entry_price": 95},
            {"option_type": "CE", "side": "BUY", "strike_price": 24200, "entry_price": 40},
        ],
        24000,
        lot,
    ) == pytest.approx(7250.0)

    # 7. Four-leg Iron Condor: put width=200, call width=300, credit=(50-20)+(60-25)=65
    #    Max loss = (300 - 65) * 50 = 11750
    assert calculate_defined_strategy_max_loss(
        [
            {"option_type": "PE", "side": "BUY", "strike_price": 23600, "entry_price": 20},
            {"option_type": "PE", "side": "SELL", "strike_price": 23800, "entry_price": 50},
            {"option_type": "CE", "side": "SELL", "strike_price": 24200, "entry_price": 60},
            {"option_type": "CE", "side": "BUY", "strike_price": 24500, "entry_price": 25},
        ],
        24000,
        lot,
    ) == pytest.approx(11750.0)

    # 8. One-lot long future + protective long put: max loss = (24000 - 23800 + 80) * 50 = 14000
    assert calculate_defined_strategy_max_loss(
        [
            {"instrument_type": "FUT", "side": "BUY", "entry_price": 24000},
            {"option_type": "PE", "side": "BUY", "strike_price": 23800, "entry_price": 80},
        ],
        24000,
        lot,
    ) == pytest.approx(14000.0)

    # 9. One-lot short future + protective long call: max loss = (24200 - 24000 + 70) * 50 = 13500
    assert calculate_defined_strategy_max_loss(
        [
            {"instrument_type": "FUT", "side": "SELL", "entry_price": 24000},
            {"option_type": "CE", "side": "BUY", "strike_price": 24200, "entry_price": 70},
        ],
        24000,
        lot,
    ) == pytest.approx(13500.0)


def test_defined_strategy_rejects_naked_and_unbounded_strategies() -> None:
    lot = 50
    # Naked short call
    assert calculate_defined_strategy_max_loss(
        [{"option_type": "CE", "side": "SELL", "strike_price": 24000, "entry_price": 100}],
        24000,
        lot,
    ) is None
    # Naked short put
    assert calculate_defined_strategy_max_loss(
        [{"option_type": "PE", "side": "SELL", "strike_price": 24000, "entry_price": 100}],
        24000,
        lot,
    ) is None
    # Unhedged short future
    assert calculate_defined_strategy_max_loss(
        [{"instrument_type": "FUT", "side": "SELL", "entry_price": 24000}],
        24000,
        lot,
    ) is None
    # Unhedged long future
    assert calculate_defined_strategy_max_loss(
        [{"instrument_type": "FUT", "side": "BUY", "entry_price": 24000}],
        24000,
        lot,
    ) is None
    # Short strangle
    assert calculate_defined_strategy_max_loss(
        [
            {"option_type": "PE", "side": "SELL", "strike_price": 23800, "entry_price": 60},
            {"option_type": "CE", "side": "SELL", "strike_price": 24200, "entry_price": 55},
        ],
        24000,
        lot,
    ) is None
    # Invalid lot multiple raises DataValidationError
    with pytest.raises(DataValidationError, match="multiple of lot_size"):
        calculate_defined_strategy_max_loss(
            [{"option_type": "CE", "side": "BUY", "strike_price": 24000, "entry_price": 80, "quantity": 25}],
            24000,
            lot,
        )
