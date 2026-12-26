"""Deterministic expiry-day monitoring verdict engine (first match wins)."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime, time
from typing import Any

from common.clock import to_ist
from scanners.expiry.models import ExpiryLegState, ExpiryVerdict, ExpiryVerdictResult


def build_exit_order(legs: Sequence[ExpiryLegState]) -> list[dict[str, Any]]:
    """Order exit instructions with short legs (BUY BACK) strictly before long hedges (SELL)."""
    ordered = sorted(
        legs,
        key=lambda leg: (0 if leg.side == "SELL" else 1, leg.leg_number),
    )
    return [
        {
            "leg_number": leg.leg_number,
            "trading_symbol": leg.trading_symbol,
            "action": "BUY BACK" if leg.side == "SELL" else "SELL",
            "side": leg.side,
            "lots": leg.taken_lots,
            "executable_price": leg.executable_price,
        }
        for leg in ordered
    ]


def compute_trailed_stops(
    legs: Sequence[ExpiryLegState],
    *,
    basket_net_pnl: float,
    basket_target_net_profit: float | None,
) -> dict[int, float]:
    """Once net profit reaches half the target, raise stop to each leg's minimum target."""
    if basket_target_net_profit is None or basket_target_net_profit <= 0:
        return {}
    if basket_net_pnl < (basket_target_net_profit * 0.5):
        return {}

    updates: dict[int, float] = {}
    for leg in legs:
        if leg.min_target_price is None or leg.trailed_to_min_target:
            continue
        if leg.side == "BUY":
            if leg.stop_price is None or leg.min_target_price > leg.stop_price:
                updates[leg.leg_number] = leg.min_target_price
        else:
            if leg.stop_price is None or leg.min_target_price < leg.stop_price:
                updates[leg.leg_number] = leg.min_target_price
    return updates


def _leg_stop_hit(leg: ExpiryLegState) -> bool:
    if leg.stop_price is None or leg.executable_price is None:
        return False
    if leg.side == "BUY":
        return leg.executable_price <= leg.stop_price
    return leg.executable_price >= leg.stop_price


def _leg_target_hit(leg: ExpiryLegState) -> bool:
    if leg.target_price is None or leg.executable_price is None:
        return False
    if leg.side == "BUY":
        return leg.executable_price >= leg.target_price
    return leg.executable_price <= leg.target_price


def _compute_basket_net_value(legs: Sequence[ExpiryLegState]) -> float | None:
    """Compute current executable net spread value per share (BUY - SELL)."""
    if not legs or any(leg.executable_price is None for leg in legs):
        return None
    base_lots = min(leg.taken_lots for leg in legs)
    if base_lots <= 0:
        return None
    total = sum(
        (1.0 if leg.side == "BUY" else -1.0) * float(leg.executable_price) * leg.taken_lots
        for leg in legs
    )
    return round(total / base_lots, 4)


def evaluate_expiry_verdict(
    *,
    now_ist_dt: datetime,
    legs: Sequence[ExpiryLegState],
    basket_net_pnl: float | None,
    realized_pnl_today: float,
    basket_target_net_profit: float | None,
    trade_max_loss_inr: float | None,
    daily_max_loss_inr: float | None,
    max_data_age_seconds: float = 30.0,
    force_exit_time: time = time(15, 10),
    trend_or_oi_reversed: bool = False,
    setup_still_valid: bool = False,
    spot_price: float | None = None,
    entry_range: dict[str, float] | None = None,
    additional_loss_if_add_inr: float | None = None,
    is_multi_leg: bool | None = None,
    basket_stop_value: float | None = None,
    basket_min_target_value: float | None = None,
    basket_target_value: float | None = None,
    basket_trailed: bool = False,
) -> ExpiryVerdictResult:
    """Evaluate the 7 deterministic rules (first match wins); never returns WAIT on stale data.

    For multi-leg spreads, stop, target, minimum target, and trailing apply strictly to the
    NET basket value — never to individual legs.
    """
    if not legs:
        return ExpiryVerdictResult(
            verdict=ExpiryVerdict.WAIT_HOLD,
            reason="No open expiry legs.",
            immediate=False,
            rule_index=7,
        )

    multi_leg = (len(legs) >= 2) if is_multi_leg is None else bool(is_multi_leg)

    # Rule 1: Stale or missing data (> max_data_age_seconds) -> DATA STALE (never WAIT!)
    stale_legs = [
        leg.trading_symbol
        for leg in legs
        if leg.executable_price is None
        or leg.data_age_seconds is None
        or leg.data_age_seconds > max_data_age_seconds
    ]
    if stale_legs or basket_net_pnl is None:
        return ExpiryVerdictResult(
            verdict=ExpiryVerdict.DATA_STALE,
            reason=f"Quote missing or older than {int(max_data_age_seconds)}s for {', '.join(stale_legs) or 'basket'}.",
            immediate=True,
            exit_order=build_exit_order(legs),
            rule_index=1,
        )

    basket_net_value = _compute_basket_net_value(legs) if multi_leg else None

    # Compute trail updates (only when data is fresh): basket-level for spreads, leg-level for singles.
    updated_stops: dict[int, float] = {}
    updated_basket_stop: float | None = None
    if multi_leg:
        if (
            not basket_trailed
            and basket_target_net_profit is not None
            and basket_target_net_profit > 0
            and basket_net_pnl >= (basket_target_net_profit * 0.5)
            and basket_min_target_value is not None
            and (basket_stop_value is None or basket_min_target_value > basket_stop_value)
        ):
            updated_basket_stop = basket_min_target_value
    else:
        updated_stops = compute_trailed_stops(
            legs,
            basket_net_pnl=basket_net_pnl,
            basket_target_net_profit=basket_target_net_profit,
        )

    # Rule 2: Daily or trade max loss hit, or basket stop (spread) / leg stop (single) -> EXIT NOW
    trade_loss_breached = trade_max_loss_inr is not None and basket_net_pnl <= -trade_max_loss_inr
    daily_total_pnl = realized_pnl_today + basket_net_pnl
    daily_loss_breached = daily_max_loss_inr is not None and daily_total_pnl <= -daily_max_loss_inr
    basket_stop_hit = (
        multi_leg
        and basket_stop_value is not None
        and basket_net_value is not None
        and basket_net_value <= basket_stop_value
    )
    hit_stops = [] if multi_leg else [leg.trading_symbol for leg in legs if _leg_stop_hit(leg)]
    if trade_loss_breached or daily_loss_breached or basket_stop_hit or hit_stops:
        reasons: list[str] = []
        if daily_loss_breached:
            reasons.append(f"expiry daily max loss hit ({daily_total_pnl:,.2f} <= -{daily_max_loss_inr:,.2f})")
        if trade_loss_breached:
            reasons.append(f"trade max loss hit ({basket_net_pnl:,.2f} <= -{trade_max_loss_inr:,.2f})")
        if basket_stop_hit:
            reasons.append(f"basket stop hit (net value {basket_net_value:.2f} <= {basket_stop_value:.2f})")
        if hit_stops:
            reasons.append(f"stop hit on {', '.join(hit_stops)}")
        return ExpiryVerdictResult(
            verdict=ExpiryVerdict.EXIT_NOW,
            reason="; ".join(reasons) + ". Exit short legs before hedges.",
            immediate=True,
            exit_order=build_exit_order(legs),
            updated_stops=updated_stops,
            updated_basket_stop=updated_basket_stop,
            rule_index=2,
        )

    # Rule 3: Time >= 15:10 IST -> EXIT NOW (avoid option exercise STT)
    cur_time = to_ist(now_ist_dt).timetz().replace(tzinfo=None)
    if cur_time >= force_exit_time:
        return ExpiryVerdictResult(
            verdict=ExpiryVerdict.EXIT_NOW,
            reason=(
                f"Time {cur_time.strftime('%H:%M')} >= {force_exit_time.strftime('%H:%M')} IST — "
                "close now; do not leave options to expire (exercise STT applies)."
            ),
            immediate=True,
            exit_order=build_exit_order(legs),
            updated_stops=updated_stops,
            updated_basket_stop=updated_basket_stop,
            rule_index=3,
        )

    # Rule 4: Target hit -> BOOK PROFIT (basket-level for spreads, leg-level for singles)
    basket_tgt_hit = (
        basket_target_net_profit is not None
        and basket_target_net_profit > 0
        and basket_net_pnl >= basket_target_net_profit
    )
    basket_val_tgt_hit = (
        multi_leg
        and basket_target_value is not None
        and basket_net_value is not None
        and basket_net_value >= basket_target_value
    )
    leg_tgt_hits = [] if multi_leg else [leg.trading_symbol for leg in legs if _leg_target_hit(leg)]
    if basket_tgt_hit or basket_val_tgt_hit or leg_tgt_hits:
        if basket_tgt_hit:
            reason = f"Basket net profit ₹{basket_net_pnl:,.2f} reached target ₹{basket_target_net_profit:,.2f}."
        elif basket_val_tgt_hit:
            reason = f"Basket net value {basket_net_value:.2f} reached target {basket_target_value:.2f}."
        else:
            reason = f"Target hit on {', '.join(leg_tgt_hits)}."
        return ExpiryVerdictResult(
            verdict=ExpiryVerdict.BOOK_PROFIT,
            reason=reason + " Close short legs before hedges.",
            immediate=True,
            exit_order=build_exit_order(legs),
            updated_stops=updated_stops,
            updated_basket_stop=updated_basket_stop,
            rule_index=4,
        )

    # Rule 5: Net >= 0 and trend/OI checks reversed -> EXIT at minimum target or better
    if basket_net_pnl >= 0 and trend_or_oi_reversed:
        return ExpiryVerdictResult(
            verdict=ExpiryVerdict.EXIT_AT_MIN_TARGET,
            reason="Net P&L is non-negative and trend/OI checks have reversed; exit short legs before hedges.",
            immediate=False,
            exit_order=build_exit_order(legs),
            updated_stops=updated_stops,
            updated_basket_stop=updated_basket_stop,
            rule_index=5,
        )

    # Rule 6: Setup valid, spot inside entry range, holding less than planned,
    # loss limits allow, and NEVER averaging down a losing leg -> ADD
    under_planned = any(leg.taken_lots < leg.planned_lots for leg in legs)
    inside_entry_range = (
        entry_range is not None
        and spot_price is not None
        and float(entry_range["low"]) <= spot_price <= float(entry_range["high"])
    )
    no_losing_add_leg = all(
        (leg.net_pnl_now is not None and leg.net_pnl_now >= 0)
        for leg in legs
        if leg.taken_lots < leg.planned_lots
    )
    add_risk_ok = True
    if additional_loss_if_add_inr is not None:
        if trade_max_loss_inr is not None and additional_loss_if_add_inr > trade_max_loss_inr:
            add_risk_ok = False
        if daily_max_loss_inr is not None and (realized_pnl_today - additional_loss_if_add_inr) < -daily_max_loss_inr:
            add_risk_ok = False

    if setup_still_valid and inside_entry_range and under_planned and no_losing_add_leg and add_risk_ok:
        return ExpiryVerdictResult(
            verdict=ExpiryVerdict.ADD,
            reason="Setup still valid inside entry range with room under planned lots and risk limits (not averaging down).",
            immediate=False,
            updated_stops=updated_stops,
            updated_basket_stop=updated_basket_stop,
            rule_index=6,
        )

    # Rule 7: Otherwise -> WAIT/HOLD
    trail_note = " Stop trailed to minimum target." if (updated_stops or updated_basket_stop is not None) else ""
    return ExpiryVerdictResult(
        verdict=ExpiryVerdict.WAIT_HOLD,
        reason=f"No exit or add rule triggered.{trail_note}",
        immediate=False,
        updated_stops=updated_stops,
        updated_basket_stop=updated_basket_stop,
        rule_index=7,
    )
