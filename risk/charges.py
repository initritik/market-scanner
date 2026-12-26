"""Pure Decimal charges calculator and minimum break-even target solver (Zerodha schedule)."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from decimal import ROUND_CEILING, ROUND_FLOOR, ROUND_HALF_UP, Decimal, InvalidOperation
from typing import TYPE_CHECKING

from common.errors import DataValidationError
from common.models import Direction

if TYPE_CHECKING:
    from config import Settings

_ZERO = Decimal("0")
_HUNDRED = Decimal("100")
_CRORE = Decimal("10000000")
_TWO_DP = Decimal("0.01")
_VALID_EXCHANGES = frozenset({"NSE", "BSE"})
_VALID_SIDES = frozenset({"BUY", "SELL"})

NumberLike = Decimal | int | float | str


def _to_decimal(name: str, value: NumberLike) -> Decimal:
    if isinstance(value, bool):
        raise DataValidationError(f"{name} must be a number, got bool.")
    try:
        dec = value if isinstance(value, Decimal) else Decimal(str(value))
    except InvalidOperation as exc:
        raise DataValidationError(f"Invalid decimal value for {name}: {value!r}.") from exc
    if not dec.is_finite():
        raise DataValidationError(f"{name} must be finite, got {value!r}.")
    return dec


def _to_positive_decimal(name: str, value: NumberLike) -> Decimal:
    dec = _to_decimal(name, value)
    if dec <= _ZERO:
        raise DataValidationError(f"{name} must be positive, got {dec}.")
    return dec


def _to_non_negative_decimal(name: str, value: NumberLike) -> Decimal:
    dec = _to_decimal(name, value)
    if dec < _ZERO:
        raise DataValidationError(f"{name} cannot be negative, got {dec}.")
    return dec


def _to_positive_int(name: str, value: int) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        raise DataValidationError(f"{name} must be a positive integer, got {value!r}.")
    return value


def round_inr(value: Decimal) -> Decimal:
    """Round an INR Decimal value to 2 decimal places using half-up rounding."""
    return value.quantize(_TWO_DP, rounding=ROUND_HALF_UP)


@dataclass(frozen=True, slots=True)
class ChargesRates:
    """Configurable Zerodha brokerage and statutory rates (percent points, e.g. 0.025 == 0.025%)."""

    equity_brokerage_pct: Decimal = Decimal("0.03")
    equity_brokerage_cap_inr: Decimal = Decimal("20")
    equity_stt_pct: Decimal = Decimal("0.025")
    equity_transaction_pct: Decimal = Decimal("0.00307")
    sebi_per_crore_inr: Decimal = Decimal("10")
    ipft_per_crore_inr: Decimal = Decimal("0.01")
    stamp_duty_pct: Decimal = Decimal("0.003")
    gst_pct: Decimal = Decimal("18")
    option_brokerage_inr: Decimal = Decimal("20")
    option_stt_pct: Decimal = Decimal("0.15")
    option_nse_transaction_pct: Decimal = Decimal("0.03553")
    option_bse_transaction_pct: Decimal = Decimal("0.0325")

    def __post_init__(self) -> None:
        for field_name in (
            "equity_brokerage_pct",
            "equity_brokerage_cap_inr",
            "equity_stt_pct",
            "equity_transaction_pct",
            "sebi_per_crore_inr",
            "ipft_per_crore_inr",
            "stamp_duty_pct",
            "gst_pct",
            "option_brokerage_inr",
            "option_stt_pct",
            "option_nse_transaction_pct",
            "option_bse_transaction_pct",
        ):
            val = _to_non_negative_decimal(field_name, getattr(self, field_name))
            object.__setattr__(self, field_name, val)


def charges_rates_from_settings(settings: Settings) -> ChargesRates:
    """Build immutable ``ChargesRates`` from application ``Settings``."""
    return ChargesRates(
        equity_brokerage_pct=settings.charges_equity_brokerage_pct,
        equity_brokerage_cap_inr=settings.charges_equity_brokerage_cap_inr,
        equity_stt_pct=settings.charges_equity_stt_pct,
        equity_transaction_pct=settings.charges_equity_transaction_pct,
        sebi_per_crore_inr=settings.charges_sebi_per_crore_inr,
        ipft_per_crore_inr=settings.charges_ipft_per_crore_inr,
        stamp_duty_pct=settings.charges_stamp_duty_pct,
        gst_pct=settings.charges_gst_pct,
        option_brokerage_inr=settings.charges_option_brokerage_inr,
        option_stt_pct=settings.charges_option_stt_pct,
        option_nse_transaction_pct=settings.charges_option_nse_transaction_pct,
        option_bse_transaction_pct=settings.charges_option_bse_transaction_pct,
    )


@dataclass(frozen=True, slots=True)
class ChargesBreakdown:
    """Itemised round-trip charges and gross/net P&L (exact unrounded Decimals)."""

    buy_value: Decimal
    sell_value: Decimal
    turnover: Decimal
    buy_brokerage: Decimal
    sell_brokerage: Decimal
    brokerage: Decimal
    stt: Decimal
    transaction_charges: Decimal
    sebi_charges: Decimal
    ipft_charges: Decimal
    stamp_duty: Decimal
    gst: Decimal
    total_charges: Decimal
    gross_pnl: Decimal
    net_pnl: Decimal

    def to_rounded_dict(self) -> dict[str, float]:
        """Return a JSON-serializable 2-decimal rounded dictionary of charges and P&L."""
        return {
            "buy_value": float(round_inr(self.buy_value)),
            "sell_value": float(round_inr(self.sell_value)),
            "turnover": float(round_inr(self.turnover)),
            "buy_brokerage": float(round_inr(self.buy_brokerage)),
            "sell_brokerage": float(round_inr(self.sell_brokerage)),
            "brokerage": float(round_inr(self.brokerage)),
            "stt": float(round_inr(self.stt)),
            "transaction_charges": float(round_inr(self.transaction_charges)),
            "sebi_charges": float(round_inr(self.sebi_charges)),
            "ipft_charges": float(round_inr(self.ipft_charges)),
            "stamp_duty": float(round_inr(self.stamp_duty)),
            "gst": float(round_inr(self.gst)),
            "total_charges": float(round_inr(self.total_charges)),
            "gross_pnl": float(round_inr(self.gross_pnl)),
            "net_pnl": float(round_inr(self.net_pnl)),
        }


@dataclass(frozen=True, slots=True)
class OptionLegRoundTrip:
    """Inputs for one option leg's round trip (or long exercise)."""

    side_at_entry: str
    entry_price: NumberLike
    exit_price: NumberLike
    quantity: int
    exchange: str = "NSE"
    exercised: bool = False
    intrinsic_value_per_unit: NumberLike | None = None


@dataclass(frozen=True, slots=True)
class MinTargetResult:
    """Tick-aligned minimum exit price meeting the desired net profit after all charges."""

    min_target: Decimal
    breakdown: ChargesBreakdown
    tick_size: Decimal
    target_net_profit: Decimal


def infer_exchange_from_instrument_key(instrument_key: str | None) -> str:
    """Infer ``NSE`` or ``BSE`` from an Upstox instrument key (defaults to ``NSE``)."""
    if not instrument_key:
        return "NSE"
    upper = instrument_key.strip().upper()
    if upper.startswith(("BSE_", "BFO|", "BSE|")):
        return "BSE"
    return "NSE"


def _compute_common_statutory(
    *,
    buy_value: Decimal,
    sell_value: Decimal,
    turnover: Decimal,
    buy_brokerage: Decimal,
    sell_brokerage: Decimal,
    stt_base: Decimal,
    stt_pct: Decimal,
    transaction_pct: Decimal,
    include_ipft: bool,
    rates: ChargesRates,
    gross_pnl: Decimal,
) -> ChargesBreakdown:
    brokerage = buy_brokerage + sell_brokerage
    stt = stt_base * (stt_pct / _HUNDRED)
    transaction_charges = turnover * (transaction_pct / _HUNDRED)
    sebi_charges = turnover * rates.sebi_per_crore_inr / _CRORE
    ipft_charges = (turnover * rates.ipft_per_crore_inr / _CRORE) if include_ipft else _ZERO
    stamp_duty = buy_value * (rates.stamp_duty_pct / _HUNDRED)
    gst = (rates.gst_pct / _HUNDRED) * (brokerage + transaction_charges + sebi_charges + ipft_charges)
    total_charges = brokerage + stt + transaction_charges + sebi_charges + ipft_charges + stamp_duty + gst
    net_pnl = gross_pnl - total_charges
    return ChargesBreakdown(
        buy_value=buy_value,
        sell_value=sell_value,
        turnover=turnover,
        buy_brokerage=buy_brokerage,
        sell_brokerage=sell_brokerage,
        brokerage=brokerage,
        stt=stt,
        transaction_charges=transaction_charges,
        sebi_charges=sebi_charges,
        ipft_charges=ipft_charges,
        stamp_duty=stamp_duty,
        gst=gst,
        total_charges=total_charges,
        gross_pnl=gross_pnl,
        net_pnl=net_pnl,
    )


def calculate_equity_intraday_charges(
    direction: Direction,
    entry_price: NumberLike,
    exit_price: NumberLike,
    quantity: int,
    *,
    rates: ChargesRates | None = None,
) -> ChargesBreakdown:
    """Compute itemised NSE equity intraday (MIS) round-trip charges and gross/net P&L.

    Bullish buys at entry and sells at exit (STT on exit value).
    Bearish sells at entry and buys to cover at exit (STT on entry value).
    """
    if not isinstance(direction, Direction):
        raise DataValidationError("direction must be a Direction enum value.")
    entry = _to_positive_decimal("entry_price", entry_price)
    exit_p = _to_positive_decimal("exit_price", exit_price)
    qty = Decimal(_to_positive_int("quantity", quantity))
    cfg = rates or ChargesRates()

    if direction == Direction.BULLISH:
        buy_value = entry * qty
        sell_value = exit_p * qty
        gross_pnl = (exit_p - entry) * qty
    else:
        sell_value = entry * qty
        buy_value = exit_p * qty
        gross_pnl = (entry - exit_p) * qty

    turnover = buy_value + sell_value
    brok_rate = cfg.equity_brokerage_pct / _HUNDRED
    buy_brokerage = min(cfg.equity_brokerage_cap_inr, buy_value * brok_rate)
    sell_brokerage = min(cfg.equity_brokerage_cap_inr, sell_value * brok_rate)

    return _compute_common_statutory(
        buy_value=buy_value,
        sell_value=sell_value,
        turnover=turnover,
        buy_brokerage=buy_brokerage,
        sell_brokerage=sell_brokerage,
        stt_base=sell_value,
        stt_pct=cfg.equity_stt_pct,
        transaction_pct=cfg.equity_transaction_pct,
        include_ipft=True,
        rates=cfg,
        gross_pnl=gross_pnl,
    )


def calculate_option_round_trip_charges(
    side_at_entry: str,
    entry_price: NumberLike,
    exit_price: NumberLike,
    quantity: int,
    *,
    exchange: str = "NSE",
    exercised: bool = False,
    intrinsic_value_per_unit: NumberLike | None = None,
    rates: ChargesRates | None = None,
) -> ChargesBreakdown:
    """Compute itemised options round-trip charges (or long option exercise STT)."""
    if not isinstance(side_at_entry, str):
        raise DataValidationError("side_at_entry must be 'BUY' or 'SELL'.")
    side = side_at_entry.strip().upper()
    if side not in _VALID_SIDES:
        raise DataValidationError(f"side_at_entry must be BUY or SELL, got {side_at_entry!r}.")
    if not isinstance(exchange, str):
        raise DataValidationError("exchange must be 'NSE' or 'BSE'.")
    norm_exchange = exchange.strip().upper()
    if norm_exchange not in _VALID_EXCHANGES:
        raise DataValidationError(f"Unsupported options exchange '{exchange}'; expected NSE or BSE.")

    entry = _to_non_negative_decimal("entry_price", entry_price)
    qty = Decimal(_to_positive_int("quantity", quantity))
    cfg = rates or ChargesRates()
    txn_pct = cfg.option_nse_transaction_pct if norm_exchange == "NSE" else cfg.option_bse_transaction_pct
    include_ipft = norm_exchange == "NSE"

    if exercised:
        if side != "BUY":
            raise DataValidationError("Only a long (BUY) option position can be exercised.")
        if intrinsic_value_per_unit is None:
            intrinsic = _to_non_negative_decimal("exit_price", exit_price)
        else:
            intrinsic = _to_non_negative_decimal("intrinsic_value_per_unit", intrinsic_value_per_unit)
        buy_value = entry * qty
        sell_value = _ZERO
        turnover = buy_value
        buy_brokerage = cfg.option_brokerage_inr
        sell_brokerage = _ZERO
        stt_base = intrinsic * qty
        gross_pnl = (intrinsic - entry) * qty
    else:
        exit_p = _to_non_negative_decimal("exit_price", exit_price)
        if side == "BUY":
            buy_value = entry * qty
            sell_value = exit_p * qty
            gross_pnl = (exit_p - entry) * qty
        else:
            sell_value = entry * qty
            buy_value = exit_p * qty
            gross_pnl = (entry - exit_p) * qty
        turnover = buy_value + sell_value
        buy_brokerage = cfg.option_brokerage_inr
        sell_brokerage = cfg.option_brokerage_inr
        stt_base = sell_value

    return _compute_common_statutory(
        buy_value=buy_value,
        sell_value=sell_value,
        turnover=turnover,
        buy_brokerage=buy_brokerage,
        sell_brokerage=sell_brokerage,
        stt_base=stt_base,
        stt_pct=cfg.option_stt_pct,
        transaction_pct=txn_pct,
        include_ipft=include_ipft,
        rates=cfg,
        gross_pnl=gross_pnl,
    )


def calculate_option_basket_charges(
    legs: Sequence[OptionLegRoundTrip],
    *,
    rates: ChargesRates | None = None,
) -> ChargesBreakdown:
    """Aggregate itemised charges and gross/net P&L across a multi-leg option basket."""
    if not legs:
        raise DataValidationError("legs must not be empty.")
    cfg = rates or ChargesRates()

    totals = {
        "buy_value": _ZERO,
        "sell_value": _ZERO,
        "turnover": _ZERO,
        "buy_brokerage": _ZERO,
        "sell_brokerage": _ZERO,
        "brokerage": _ZERO,
        "stt": _ZERO,
        "transaction_charges": _ZERO,
        "sebi_charges": _ZERO,
        "ipft_charges": _ZERO,
        "stamp_duty": _ZERO,
        "gst": _ZERO,
        "total_charges": _ZERO,
        "gross_pnl": _ZERO,
        "net_pnl": _ZERO,
    }
    for leg in legs:
        bd = calculate_option_round_trip_charges(
            leg.side_at_entry,
            leg.entry_price,
            leg.exit_price,
            leg.quantity,
            exchange=leg.exchange,
            exercised=leg.exercised,
            intrinsic_value_per_unit=leg.intrinsic_value_per_unit,
            rates=cfg,
        )
        for key in totals:
            totals[key] += getattr(bd, key)
    return ChargesBreakdown(**totals)


def calculate_min_target(
    direction: Direction,
    entry_price: NumberLike,
    quantity: int,
    tick_size: NumberLike = Decimal("0.05"),
    *,
    min_net_profit: NumberLike = _ZERO,
    rates: ChargesRates | None = None,
) -> MinTargetResult:
    """Find the first tick-aligned exit price whose net P&L >= ``min_net_profit``.

    For BULLISH trades, rounds up to tick and searches upward from ``entry_price``.
    For BEARISH trades, rounds down to tick and searches downward from ``entry_price``.
    """
    if not isinstance(direction, Direction):
        raise DataValidationError("direction must be a Direction enum value.")
    entry = _to_positive_decimal("entry_price", entry_price)
    qty = _to_positive_int("quantity", quantity)
    tick = _to_positive_decimal("tick_size", tick_size)
    target_net = _to_non_negative_decimal("min_net_profit", min_net_profit)
    cfg = rates or ChargesRates()

    def _eval(idx: int) -> ChargesBreakdown:
        return calculate_equity_intraday_charges(direction, entry, Decimal(idx) * tick, qty, rates=cfg)

    if direction == Direction.BULLISH:
        lo_idx = int((entry / tick).to_integral_value(rounding=ROUND_CEILING))
        lo_idx = max(1, lo_idx)
        lo_bd = _eval(lo_idx)
        if lo_bd.net_pnl >= target_net:
            return MinTargetResult(
                min_target=Decimal(lo_idx) * tick,
                breakdown=lo_bd,
                tick_size=tick,
                target_net_profit=target_net,
            )
        step = 1
        hi_idx = lo_idx + step
        while _eval(hi_idx).net_pnl < target_net:
            step *= 2
            hi_idx = lo_idx + step
            if hi_idx > lo_idx + 10_000_000_000:
                raise DataValidationError("Unable to locate bullish minimum target within search bound.")
        left, right = lo_idx + 1, hi_idx
        while left < right:
            mid = (left + right) // 2
            if _eval(mid).net_pnl >= target_net:
                right = mid
            else:
                left = mid + 1
        best_idx = left
        return MinTargetResult(
            min_target=Decimal(best_idx) * tick,
            breakdown=_eval(best_idx),
            tick_size=tick,
            target_net_profit=target_net,
        )

    # BEARISH: round down from entry and search downward toward 1 * tick.
    hi_idx = int((entry / tick).to_integral_value(rounding=ROUND_FLOOR))
    if hi_idx < 1:
        raise DataValidationError("Entry price is below one tick; cannot compute bearish minimum target.")
    hi_bd = _eval(hi_idx)
    if hi_bd.net_pnl >= target_net:
        return MinTargetResult(
            min_target=Decimal(hi_idx) * tick,
            breakdown=hi_bd,
            tick_size=tick,
            target_net_profit=target_net,
        )
    if _eval(1).net_pnl < target_net:
        raise DataValidationError(
            f"Cannot reach bearish min_net_profit {target_net} above zero price from entry {entry} (qty={qty})."
        )
    left, right = 1, hi_idx - 1
    while left < right:
        # Bias mid upward so we converge on the largest price index satisfying net_pnl >= target_net.
        mid = (left + right + 1) // 2
        if _eval(mid).net_pnl >= target_net:
            left = mid
        else:
            right = mid - 1
    best_idx = left
    return MinTargetResult(
        min_target=Decimal(best_idx) * tick,
        breakdown=_eval(best_idx),
        tick_size=tick,
        target_net_profit=target_net,
    )
