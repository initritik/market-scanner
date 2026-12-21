"""Deterministic position sizing, targets, and defined-risk F&O payoff math."""

from __future__ import annotations

import math
from typing import Any

from common.errors import DataValidationError
from common.models import Direction

_VALID_OPTION_TYPES = frozenset({"CE", "PE"})
_VALID_LEG_TYPES = frozenset({"CE", "PE", "FUT"})
_VALID_SIDES = frozenset({"BUY", "SELL"})


def _validate_positive_finite(name: str, value: float) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise DataValidationError(f"{name} must be a finite positive number.")
    numeric = float(value)
    if not math.isfinite(numeric) or numeric <= 0:
        raise DataValidationError(f"{name} must be finite and positive.")
    return numeric


def _validate_non_negative_finite(name: str, value: float) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise DataValidationError(f"{name} must be a finite non-negative number.")
    numeric = float(value)
    if not math.isfinite(numeric) or numeric < 0:
        raise DataValidationError(f"{name} must be finite and non-negative.")
    return numeric


def _validate_positive_int(name: str, value: int) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        raise DataValidationError(f"{name} must be a positive integer.")
    return value


def calculate_equity_quantity(
    entry_price: float,
    stop_loss: float,
    risk_budget: float,
    max_notional: float | None = None,
    *,
    direction: Direction | None = None,
) -> int:
    """Calculate floored equity position size from risk distance and notional cap.

    Formula: ``floor(risk_budget / abs(entry_price - stop_loss))``, further
    capped by ``floor(max_notional / entry_price)`` when ``max_notional`` is set.
    Never rounds upward and returns ``0`` when even one share cannot be funded.
    """
    entry = _validate_positive_finite("entry_price", entry_price)
    stop = _validate_positive_finite("stop_loss", stop_loss)
    budget = _validate_positive_finite("risk_budget", risk_budget)

    if direction == Direction.BULLISH and stop >= entry:
        raise DataValidationError("For BULLISH trades, stop_loss must be below entry_price.")
    if direction == Direction.BEARISH and stop <= entry:
        raise DataValidationError("For BEARISH trades, stop_loss must be above entry_price.")

    risk_per_share = abs(entry - stop)
    if risk_per_share <= 0:
        raise DataValidationError("Risk distance (|entry_price - stop_loss|) must be greater than zero.")

    qty_by_risk = math.floor(budget / risk_per_share)
    if max_notional is not None:
        cap = _validate_non_negative_finite("max_notional", max_notional)
        qty_by_notional = math.floor(cap / entry)
        return max(0, int(min(qty_by_risk, qty_by_notional)))

    return max(0, int(qty_by_risk))


def calculate_option_quantity(
    max_loss_per_lot: float,
    max_risk_budget: float,
    lot_size: int,
) -> int:
    """Calculate floored option quantity as an integer multiple of ``lot_size``."""
    loss_per_lot = _validate_positive_finite("max_loss_per_lot", max_loss_per_lot)
    budget = _validate_positive_finite("max_risk_budget", max_risk_budget)
    lot = _validate_positive_int("lot_size", lot_size)

    lots = math.floor(budget / loss_per_lot)
    if lots <= 0:
        return 0
    return int(lots * lot)


def calculate_target(
    entry_price: float,
    stop_loss: float,
    risk_reward: float,
    direction: Direction,
) -> float:
    """Calculate price target from entry, stop-loss, R:R multiple, and direction."""
    entry = _validate_positive_finite("entry_price", entry_price)
    stop = _validate_positive_finite("stop_loss", stop_loss)
    rr = _validate_positive_finite("risk_reward", risk_reward)

    if not isinstance(direction, Direction):
        raise DataValidationError("direction must be a Direction enum value.")

    if direction == Direction.BULLISH:
        if stop >= entry:
            raise DataValidationError("For BULLISH direction, stop_loss must be strictly below entry_price.")
        return entry + (entry - stop) * rr

    if stop <= entry:
        raise DataValidationError("For BEARISH direction, stop_loss must be strictly above entry_price.")
    return entry - (stop - entry) * rr


def _normalize_leg(raw: dict[str, Any], lot_size: int, index: int) -> dict[str, Any]:
    if not isinstance(raw, dict):
        raise DataValidationError(f"Leg {index} must be a dictionary.")

    raw_type = raw.get("instrument_type") or raw.get("option_type")
    if not isinstance(raw_type, str) or raw_type.strip().upper() not in _VALID_LEG_TYPES:
        raise DataValidationError(f"Leg {index} has invalid instrument_type/option_type: {raw_type!r}.")
    leg_type = raw_type.strip().upper()

    raw_side = raw.get("side")
    if not isinstance(raw_side, str) or raw_side.strip().upper() not in _VALID_SIDES:
        raise DataValidationError(f"Leg {index} has invalid side: {raw_side!r}.")
    side = raw_side.strip().upper()

    raw_price = raw.get("entry_price")
    if raw_price is None:
        raise DataValidationError(f"Leg {index} is missing required entry_price.")
    entry_price = _validate_positive_finite(f"leg[{index}].entry_price", raw_price)

    raw_qty = raw.get("quantity", lot_size)
    qty = _validate_positive_int(f"leg[{index}].quantity", raw_qty)
    if qty % lot_size != 0:
        raise DataValidationError(
            f"Leg {index} quantity ({qty}) must be a multiple of lot_size ({lot_size})."
        )

    strike_price: float | None = None
    if leg_type in _VALID_OPTION_TYPES:
        raw_strike = raw.get("strike_price")
        if raw_strike is None:
            raise DataValidationError(f"Option leg {index} is missing required strike_price.")
        strike_price = _validate_positive_finite(f"leg[{index}].strike_price", raw_strike)

    return {
        "leg_type": leg_type,
        "side": side,
        "signed_qty": qty if side == "BUY" else -qty,
        "qty": qty,
        "entry_price": entry_price,
        "strike_price": strike_price,
    }


def _leg_payoff(leg: dict[str, Any], expiry_price: float) -> float:
    signed_qty: int = leg["signed_qty"]
    entry_price: float = leg["entry_price"]
    leg_type: str = leg["leg_type"]

    if leg_type == "CE":
        intrinsic = max(expiry_price - float(leg["strike_price"]), 0.0)
        return signed_qty * (intrinsic - entry_price)
    if leg_type == "PE":
        intrinsic = max(float(leg["strike_price"]) - expiry_price, 0.0)
        return signed_qty * (intrinsic - entry_price)
    # Futures leg
    return signed_qty * (expiry_price - entry_price)


def calculate_defined_strategy_max_loss(
    legs: list[dict[str, Any]],
    underlying_price: float,
    lot_size: int,
) -> float | None:
    """Compute exact expiration max loss for a defined-risk F&O strategy.

    Evaluates piecewise-linear expiration payoff across ``{0, underlying_price}``
    and all strike breakpoints. Returns ``None`` for unhedged / unbounded-loss
    strategies or naked short-option exposures.
    """
    spot = _validate_positive_finite("underlying_price", underlying_price)
    lot = _validate_positive_int("lot_size", lot_size)
    if not legs:
        raise DataValidationError("legs must not be empty.")

    normalized = [_normalize_leg(leg, lot, idx) for idx, leg in enumerate(legs)]

    long_call_qty = sum(l["qty"] for l in normalized if l["leg_type"] == "CE" and l["side"] == "BUY")
    short_call_qty = sum(l["qty"] for l in normalized if l["leg_type"] == "CE" and l["side"] == "SELL")
    long_put_qty = sum(l["qty"] for l in normalized if l["leg_type"] == "PE" and l["side"] == "BUY")
    short_put_qty = sum(l["qty"] for l in normalized if l["leg_type"] == "PE" and l["side"] == "SELL")
    net_fut_qty = sum(l["signed_qty"] for l in normalized if l["leg_type"] == "FUT")

    # Reject unbounded upside loss as expiration price -> +infinity.
    upside_slope = (long_call_qty - short_call_qty) + net_fut_qty
    if upside_slope < 0:
        return None

    # Reject naked short calls (unless covered by long calls or long futures).
    if short_call_qty > long_call_qty + max(0, net_fut_qty):
        return None

    # Reject naked short puts (unless covered by long puts or short futures).
    if short_put_qty > long_put_qty + max(0, -net_fut_qty):
        return None

    # Reject unhedged standalone long/short futures without protective option.
    if net_fut_qty > 0 and long_put_qty < net_fut_qty:
        return None
    if net_fut_qty < 0 and long_call_qty < abs(net_fut_qty):
        return None

    breakpoints: set[float] = {0.0, spot}
    for leg in normalized:
        if leg["strike_price"] is not None:
            breakpoints.add(float(leg["strike_price"]))

    worst_pnl = min(sum(_leg_payoff(leg, price) for leg in normalized) for price in sorted(breakpoints))
    return max(0.0, -worst_pnl)
