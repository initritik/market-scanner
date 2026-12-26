"""Deterministic expiry-day checks (Data, Liquidity, Trend, OI, Volatility, Cost, Risk) and leg builder."""

from __future__ import annotations

import math
from collections.abc import Sequence
from datetime import date, datetime, timedelta
from decimal import ROUND_CEILING, ROUND_FLOOR, Decimal
from typing import Any

from common.clock import to_ist
from common.models import Candle, Direction
from config import Settings
from risk.charges import (
    ChargesRates,
    OptionLegRoundTrip,
    calculate_option_basket_charges,
    calculate_option_round_trip_charges,
    charges_rates_from_settings,
)
from risk.sizing import calculate_defined_strategy_max_loss
from scanners.expiry.models import ExpiryCheckResult, ExpiryLegPlan

_DEFAULT_OPTION_TICK = Decimal("0.05")
_TWO_DP = Decimal("0.01")


def _finite_float(value: Any) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        num = float(value)
    except (TypeError, ValueError):
        return None
    return num if math.isfinite(num) else None


def _pos_float(value: Any) -> float | None:
    num = _finite_float(value)
    return num if num is not None and num > 0 else None


def _round_tick(value: float, tick: Decimal = _DEFAULT_OPTION_TICK, *, up: bool = False) -> float:
    dec = Decimal(str(value))
    rounding = ROUND_CEILING if up else ROUND_FLOOR
    return float((dec / tick).to_integral_value(rounding=rounding) * tick)


def calculate_option_min_target(
    side_at_entry: str,
    entry_price: float,
    quantity: int,
    *,
    exchange: str = "NSE",
    tick_size: Decimal = _DEFAULT_OPTION_TICK,
    rates: ChargesRates | None = None,
) -> float:
    """Find first tick-aligned option exit price where net P&L after ALL charges >= 0."""
    side = side_at_entry.strip().upper()
    entry_dec = Decimal(str(entry_price))
    cfg = rates or ChargesRates()

    def _net(idx: int) -> Decimal:
        bd = calculate_option_round_trip_charges(
            side,
            entry_dec,
            Decimal(idx) * tick_size,
            quantity,
            exchange=exchange,
            rates=cfg,
        )
        return bd.net_pnl

    if side == "BUY":
        lo = max(1, int((entry_dec / tick_size).to_integral_value(rounding=ROUND_CEILING)))
        if _net(lo) >= Decimal("0"):
            return float(Decimal(lo) * tick_size)
        step = 1
        hi = lo + step
        while _net(hi) < Decimal("0") and step < 10_000_000:
            step *= 2
            hi = lo + step
        left, right = lo + 1, hi
        while left < right:
            mid = (left + right) // 2
            if _net(mid) >= Decimal("0"):
                right = mid
            else:
                left = mid + 1
        return float(Decimal(left) * tick_size)

    # SELL (short option): search downward toward 0 (note 0 exit is valid if option decays worthless).
    hi = int((entry_dec / tick_size).to_integral_value(rounding=ROUND_FLOOR))
    if hi < 0:
        return 0.0
    if _net(hi) >= Decimal("0"):
        return float(Decimal(hi) * tick_size)
    left, right = 0, hi - 1
    while left < right:
        mid = (left + right + 1) // 2
        if _net(mid) >= Decimal("0"):
            left = mid
        else:
            right = mid - 1
    return float(Decimal(max(0, left)) * tick_size)


def calculate_max_pain(option_chain: Sequence[dict[str, Any]]) -> float | None:
    """Compute option max-pain strike (context only; never treated as a directional trigger)."""
    strikes = sorted(
        {float(opt["strike_price"]) for opt in option_chain if _pos_float(opt.get("strike_price")) is not None}
    )
    if not strikes:
        return None
    call_oi: dict[float, float] = {}
    put_oi: dict[float, float] = {}
    for opt in option_chain:
        strike = _pos_float(opt.get("strike_price"))
        oi = _finite_float((opt.get("market_data") or {}).get("oi"))
        if strike is None or oi is None or oi < 0:
            continue
        if str(opt.get("instrument_type") or "").upper() == "CE":
            call_oi[strike] = call_oi.get(strike, 0.0) + oi
        elif str(opt.get("instrument_type") or "").upper() == "PE":
            put_oi[strike] = put_oi.get(strike, 0.0) + oi
    if not call_oi and not put_oi:
        return None

    best_strike: float | None = None
    best_pain: float | None = None
    for settle in strikes:
        pain = 0.0
        for s, oi in call_oi.items():
            if settle > s:
                pain += (settle - s) * oi
        for s, oi in put_oi.items():
            if settle < s:
                pain += (s - settle) * oi
        if best_pain is None or pain < best_pain:
            best_pain = pain
            best_strike = settle
    return best_strike


def compute_structure_bias(bars: Sequence[Candle]) -> str:
    """Classify recent bar sequence into BULLISH (HH/HL), BEARISH (LH/LL), or NEUTRAL."""
    if len(bars) < 3:
        return "NEUTRAL"
    recent = bars[-3:]
    highs = [b.high for b in recent]
    lows = [b.low for b in recent]
    if highs[-1] > highs[-2] > highs[-3] and lows[-1] >= lows[-2] >= lows[-3]:
        return "BULLISH"
    if lows[-1] < lows[-2] < lows[-3] and highs[-1] <= highs[-2] <= highs[-3]:
        return "BEARISH"
    if recent[-1].close > recent[-2].high:
        return "BULLISH"
    if recent[-1].close < recent[-2].low:
        return "BEARISH"
    return "NEUTRAL"


def aggregate_bars(bars_1m: Sequence[Candle], minutes: int) -> list[Candle]:
    """Aggregate completed 1m bars into ``minutes``-wide OHLCV buckets (oldest to newest)."""
    if minutes <= 0 or not bars_1m:
        return []
    buckets: dict[datetime, list[Candle]] = {}
    for bar in sorted(bars_1m, key=lambda b: b.timestamp):
        ts = to_ist(bar.timestamp)
        floored_min = (ts.minute // minutes) * minutes
        key = ts.replace(minute=floored_min, second=0, microsecond=0)
        buckets.setdefault(key, []).append(bar)
    out: list[Candle] = []
    for ts in sorted(buckets):
        grp = buckets[ts]
        out.append(
            Candle(
                instrument_key=grp[0].instrument_key,
                timestamp=ts,
                interval=f"{minutes}m",
                open=grp[0].open,
                high=max(b.high for b in grp),
                low=min(b.low for b in grp),
                close=grp[-1].close,
                volume=sum(b.volume for b in grp),
                vwap=grp[-1].vwap,
            )
        )
    return out


def compute_day_vwap_or_proxy(
    bars_1m: Sequence[Candle],
    spot_atp: float | None = None,
) -> tuple[float | None, str]:
    """Return ``(value, source_label)`` stating explicitly whether VWAP, proxy, or unavailable."""
    vol_sum = 0.0
    pv_sum = 0.0
    for b in bars_1m:
        if b.volume > 0:
            typical = (b.high + b.low + b.close) / 3.0
            pv_sum += typical * b.volume
            vol_sum += b.volume
    if vol_sum > 0:
        return pv_sum / vol_sum, "day_vwap"
    if spot_atp is not None and spot_atp > 0:
        return spot_atp, "atp_proxy"
    if bars_1m:
        avg_typical = sum((b.high + b.low + b.close) / 3.0 for b in bars_1m) / len(bars_1m)
        return avg_typical, "typical_price_avg_proxy"
    return None, "unavailable"


def _find_atm_pair(
    option_chain: Sequence[dict[str, Any]],
    spot: float,
) -> tuple[float | None, dict[str, Any] | None, dict[str, Any] | None]:
    by_strike: dict[float, dict[str, dict[str, Any]]] = {}
    for opt in option_chain:
        strike = _pos_float(opt.get("strike_price"))
        opt_type = str(opt.get("instrument_type") or "").upper()
        if strike is None or opt_type not in ("CE", "PE"):
            continue
        by_strike.setdefault(strike, {})[opt_type] = opt
    both_strikes = [s for s, m in by_strike.items() if "CE" in m and "PE" in m]
    if not both_strikes:
        return None, None, None
    atm = min(both_strikes, key=lambda s: abs(s - spot))
    return atm, by_strike[atm]["CE"], by_strike[atm]["PE"]


def _mid_or_ltp(opt: dict[str, Any]) -> float | None:
    md = opt.get("market_data") or {}
    bid = _pos_float(md.get("bid_price"))
    ask = _pos_float(md.get("ask_price"))
    if bid is not None and ask is not None and ask >= bid:
        return (bid + ask) / 2.0
    return _pos_float(md.get("ltp"))


def _compute_oi_metrics(
    option_chain: Sequence[dict[str, Any]],
    atm_strike: float | None,
) -> dict[str, Any]:
    call_oi_by_strike: dict[float, float] = {}
    put_oi_by_strike: dict[float, float] = {}
    total_call_oi = 0.0
    total_put_oi = 0.0
    strikes = sorted({float(o["strike_price"]) for o in option_chain if _pos_float(o.get("strike_price")) is not None})
    near_strikes: set[float] = set()
    if atm_strike is not None and strikes:
        idx = min(range(len(strikes)), key=lambda i: abs(strikes[i] - atm_strike))
        near_strikes = set(strikes[max(0, idx - 2) : idx + 3])

    ntm_call_oi_change = 0.0
    ntm_put_oi_change = 0.0
    atm_oi_total = 0.0
    for opt in option_chain:
        strike = _pos_float(opt.get("strike_price"))
        opt_type = str(opt.get("instrument_type") or "").upper()
        md = opt.get("market_data") or {}
        oi = _finite_float(md.get("oi"))
        prev_oi = _finite_float(md.get("prev_oi"))
        if strike is None or oi is None or oi < 0:
            continue
        if opt_type == "CE":
            call_oi_by_strike[strike] = call_oi_by_strike.get(strike, 0.0) + oi
            total_call_oi += oi
            if strike in near_strikes and prev_oi is not None:
                ntm_call_oi_change += oi - prev_oi
        elif opt_type == "PE":
            put_oi_by_strike[strike] = put_oi_by_strike.get(strike, 0.0) + oi
            total_put_oi += oi
            if strike in near_strikes and prev_oi is not None:
                ntm_put_oi_change += oi - prev_oi
        if strike in near_strikes:
            atm_oi_total += oi

    pcr = (total_put_oi / total_call_oi) if total_call_oi > 0 else None
    call_wall = max(call_oi_by_strike, key=call_oi_by_strike.__getitem__) if call_oi_by_strike else None
    put_wall = max(put_oi_by_strike, key=put_oi_by_strike.__getitem__) if put_oi_by_strike else None
    return {
        "pcr": pcr,
        "call_wall": call_wall,
        "put_wall": put_wall,
        "ntm_call_oi_change": ntm_call_oi_change,
        "ntm_put_oi_change": ntm_put_oi_change,
        "atm_oi_total": atm_oi_total,
        "max_pain": calculate_max_pain(option_chain),
    }


def _find_nearest_snapshot(
    snapshots: Sequence[dict[str, Any]],
    target_ts: datetime,
    *,
    tolerance_seconds: float = 600.0,
) -> dict[str, Any] | None:
    best: dict[str, Any] | None = None
    best_diff: float | None = None
    for snap in snapshots:
        raw_ts = snap.get("captured_at")
        if not isinstance(raw_ts, str):
            continue
        snap_ts = to_ist(datetime.fromisoformat(raw_ts))
        diff = abs((snap_ts - target_ts).total_seconds())
        if diff <= tolerance_seconds and (best_diff is None or diff < best_diff):
            best = snap
            best_diff = diff
    return best


def _project_leg_price(price: float, delta: float, gamma: float, ds: float) -> float:
    """Project an option leg price for spot move ``ds`` using delta/gamma (clamped >= 0)."""
    return max(0.0, price + delta * ds + 0.5 * gamma * ds * ds)


def compute_spread_basket_economics(
    *,
    buy_strike: float,
    sell_strike: float,
    buy_entry: float,
    sell_entry: float,
    buy_delta: float,
    sell_delta: float,
    buy_gamma: float,
    sell_gamma: float,
    direction: Direction,
    quantity: int,
    exchange: str,
    spot: float,
    implied_move: float | None,
    leg_stop_pct: float,
    rates: ChargesRates,
) -> dict[str, Any]:
    """Compute consistent same-direction delta/gamma basket stop/target/min-target for a vertical debit spread."""
    width = abs(sell_strike - buy_strike)
    debit = max(0.05, buy_entry - sell_entry)
    sign = 1.0 if direction == Direction.BULLISH else -1.0
    max_move = float(implied_move) if (implied_move is not None and implied_move > 0) else max(1.0, spot * 0.01)

    def _spread_legs_at(ds: float) -> tuple[float, float, float]:
        b_proj = _project_leg_price(buy_entry, buy_delta, buy_gamma, ds)
        s_proj = _project_leg_price(sell_entry, sell_delta, sell_gamma, ds)
        raw_diff = b_proj - s_proj
        if raw_diff > width:
            # Cap strictly at vertical spread width keeping short leg coherent.
            b_proj = s_proj + width
            diff = width
        elif raw_diff < 0.0:
            b_proj = s_proj
            diff = 0.0
        else:
            diff = raw_diff
        return b_proj, s_proj, diff

    # Favorable move: 75% of implied remaining move (or 1% spot fallback); both legs move in the same direction.
    ds_fav = sign * max_move * 0.75
    b_tgt_raw, s_tgt_raw, tgt_val_raw = _spread_legs_at(ds_fav)
    tgt_val = min(width, max(debit, _round_tick(tgt_val_raw, up=False)))
    s_tgt = max(0.0, _round_tick(s_tgt_raw, up=False))
    b_tgt = min(s_tgt + width, max(0.0, _round_tick(s_tgt + tgt_val, up=False)))
    tgt_val = min(width, max(0.0, b_tgt - s_tgt))

    # Unfavorable move: walk opposite direction until spread drops to (1 - leg_stop_pct) of debit (bounded by max_move).
    desired_stop_val = max(0.05, debit * (1.0 - leg_stop_pct))
    steps = 40
    ds_adv = -sign * max_move
    b_stop_raw, s_stop_raw, stop_val_raw = _spread_legs_at(ds_adv)
    for step in range(1, steps + 1):
        cand_ds = -sign * max_move * (step / steps)
        cb, cs, cv = _spread_legs_at(cand_ds)
        if cv <= desired_stop_val:
            ds_adv, b_stop_raw, s_stop_raw, stop_val_raw = cand_ds, cb, cs, cv
            break
    stop_val = min(debit - 0.05, max(0.0, _round_tick(stop_val_raw, up=False))) if debit > 0.05 else 0.0
    s_stop = max(0.0, _round_tick(s_stop_raw, up=False))
    b_stop = max(0.0, _round_tick(s_stop + stop_val, up=False))
    stop_val = max(0.0, b_stop - s_stop)

    target_bd = calculate_option_basket_charges(
        [
            OptionLegRoundTrip("BUY", buy_entry, b_tgt, quantity, exchange=exchange),
            OptionLegRoundTrip("SELL", sell_entry, s_tgt, quantity, exchange=exchange),
        ],
        rates=rates,
    )
    stop_bd = calculate_option_basket_charges(
        [
            OptionLegRoundTrip("BUY", buy_entry, b_stop, quantity, exchange=exchange),
            OptionLegRoundTrip("SELL", sell_entry, s_stop, quantity, exchange=exchange),
        ],
        rates=rates,
    )

    # Hard cap: net profit at target can NEVER exceed (width - debit) * qty - charges.
    raw_net_profit_tgt = float(target_bd.net_pnl)
    hard_cap_profit = (width - debit) * quantity - float(target_bd.total_charges)
    net_profit_target = round(min(raw_net_profit_tgt, hard_cap_profit), 2)
    stop_loss_inr = round(max(0.0, float(-stop_bd.net_pnl)), 2)

    # Basket minimum target (no-loss net value per share after ALL charges on both legs).
    min_tgt_val = _round_tick(debit, up=True)
    for _ in range(4000):
        cand_b = sell_entry + min_tgt_val
        cand_bd = calculate_option_basket_charges(
            [
                OptionLegRoundTrip("BUY", buy_entry, cand_b, quantity, exchange=exchange),
                OptionLegRoundTrip("SELL", sell_entry, sell_entry, quantity, exchange=exchange),
            ],
            rates=rates,
        )
        if cand_bd.net_pnl >= Decimal("0") or min_tgt_val >= width:
            break
        min_tgt_val = round(min_tgt_val + 0.05, 2)

    return {
        "is_multi_leg": True,
        "spread_width": round(width, 2),
        "entry_net_debit": round(debit, 2),
        "basket_stop_value": round(stop_val, 2),
        "basket_min_target_value": round(min(width, min_tgt_val), 2),
        "basket_target_value": round(tgt_val, 2),
        "net_profit_at_target": net_profit_target,
        "target_charges": round(float(target_bd.total_charges), 2),
        "stop_loss_inr": stop_loss_inr,
        "stop_charges": round(float(stop_bd.total_charges), 2),
        "assumed_target_spot_move": round(ds_fav, 2),
        "assumed_stop_spot_move": round(ds_adv, 2),
    }


def _select_candidate_legs(
    option_chain: Sequence[dict[str, Any]],
    *,
    direction: Direction,
    spot: float,
    atm_strike: float,
    exchange: str,
    lot_size: int,
    settings: Settings,
    rates: ChargesRates,
    daily_realized_pnl: float,
    implied_move: float | None,
) -> tuple[str | None, list[ExpiryLegPlan], dict[str, Any]]:
    """Build a defined-risk 0..4-leg expiry candidate (long CE/PE or debit vertical spread; NEVER naked short)."""
    opt_type = "CE" if direction == Direction.BULLISH else "PE"
    liquid: list[dict[str, Any]] = []
    for opt in option_chain:
        if str(opt.get("instrument_type") or "").upper() != opt_type:
            continue
        md = opt.get("market_data") or {}
        gk = opt.get("option_greeks") or {}
        bid = _pos_float(md.get("bid_price"))
        ask = _pos_float(md.get("ask_price"))
        oi = _finite_float(md.get("oi"))
        vol = _finite_float(md.get("volume"))
        delta = _finite_float(gk.get("delta"))
        if bid is None or ask is None or ask < bid or oi is None or vol is None or delta is None:
            continue
        mid = (bid + ask) / 2.0
        if ((ask - bid) / mid) > settings.expiry_spread_limit_pct:
            continue
        if vol < settings.expiry_min_option_volume or oi < settings.expiry_min_option_oi:
            continue
        bid_qty = _finite_float(md.get("bid_qty"))
        ask_qty = _finite_float(md.get("ask_qty"))
        min_book = settings.expiry_min_top_book_lots * lot_size
        if bid_qty is not None and bid_qty < min_book:
            continue
        if ask_qty is not None and ask_qty < min_book:
            continue
        liquid.append(opt)

    if not liquid:
        return None, [], {"reason": "no_liquid_option_legs"}

    # Prefer near-ATM primary leg (|delta| closest to 0.50).
    primary = min(
        liquid,
        key=lambda o: abs(abs(float(o["option_greeks"]["delta"])) - 0.50),
    )
    primary_strike = float(primary["strike_price"])

    # Optionally pair with an OTM short hedge to form a defined-risk debit spread (BUY hedge listed first!).
    if direction == Direction.BULLISH:
        hedge_candidates = [o for o in liquid if float(o["strike_price"]) > primary_strike]
    else:
        hedge_candidates = [o for o in liquid if float(o["strike_price"]) < primary_strike]

    strategy_name = "LONG_CALL" if direction == Direction.BULLISH else "LONG_PUT"
    chosen_raw: list[tuple[str, dict[str, Any]]] = [("BUY", primary)]
    if hedge_candidates:
        hedge = min(
            hedge_candidates,
            key=lambda o: abs(abs(float(o["option_greeks"]["delta"])) - 0.25),
        )
        chosen_raw.append(("SELL", hedge))
        strategy_name = "BULL_CALL_SPREAD" if direction == Direction.BULLISH else "BEAR_PUT_SPREAD"

    # Compute 1-lot risk and size lots strictly within EXPIRY_MAX_LOSS_PER_TRADE_INR and daily budget.
    raw_payoff_legs = [
        {
            "option_type": str(o["instrument_type"]).upper(),
            "side": side,
            "strike_price": float(o["strike_price"]),
            "entry_price": float(o["market_data"]["ask_price"] if side == "BUY" else o["market_data"]["bid_price"]),
            "quantity": lot_size,
        }
        for side, o in chosen_raw
    ]
    max_loss_1lot = calculate_defined_strategy_max_loss(raw_payoff_legs, spot, lot_size)
    if max_loss_1lot is None or max_loss_1lot <= 0:
        return None, [], {"reason": "invalid_max_loss"}

    leg_rt_1lot = [
        OptionLegRoundTrip(
            side_at_entry=side,
            entry_price=float(o["market_data"]["ask_price"] if side == "BUY" else o["market_data"]["bid_price"]),
            exit_price=0.0 if side == "BUY" else float(o["market_data"]["bid_price"]),
            quantity=lot_size,
            exchange=exchange,
        )
        for side, o in chosen_raw
    ]
    one_lot_charges = float(calculate_option_basket_charges(leg_rt_1lot, rates=rates).total_charges)
    risk_per_lot = max_loss_1lot + one_lot_charges

    lots = 1
    trade_cap = settings.expiry_max_loss_per_trade_inr
    day_cap = settings.expiry_max_loss_per_day_inr
    remaining_day = (day_cap + daily_realized_pnl) if day_cap is not None else None
    if trade_cap is not None:
        lots = math.floor(trade_cap / risk_per_lot) if risk_per_lot > 0 else 0
    if remaining_day is not None:
        lots_by_day = math.floor(max(0.0, remaining_day) / risk_per_lot) if risk_per_lot > 0 else 0
        lots = min(lots, lots_by_day)
    if lots <= 0:
        lots = 1  # Build 1-lot plan so Risk check explicitly reports exact loss vs limit failure.

    # Order BUY hedge legs first!
    ordered_raw = sorted(chosen_raw, key=lambda pair: (0 if pair[0] == "BUY" else 1, float(pair[1]["strike_price"])))
    is_multi_leg = len(ordered_raw) >= 2
    leg_plans: list[ExpiryLegPlan] = []
    qty = lots * lot_size

    target_move_multiplier = settings.expiry_min_net_rr + 0.3
    for idx, (side, opt) in enumerate(ordered_raw, start=1):
        md = opt["market_data"]
        gk = opt["option_greeks"]
        bid = float(md["bid_price"])
        ask = float(md["ask_price"])
        ref = ask if side == "BUY" else bid
        if is_multi_leg:
            # Spreads use BASKET-level stop/target/min-target only (never per-leg!).
            stop_price = None
            target_price = None
            min_tgt = None
            leg_max_loss = 0.0
        else:
            stop_dist = max(0.05, ref * settings.expiry_leg_stop_pct)
            stop_price = max(0.05, _round_tick(ref - stop_dist, up=False))
            target_price = _round_tick(ref + stop_dist * target_move_multiplier, up=True)
            leg_max_loss = ref * qty
            min_tgt = calculate_option_min_target(side, ref, qty, exchange=exchange, rates=rates)

        leg_plans.append(
            ExpiryLegPlan(
                leg_number=idx,
                instrument_key=str(opt["instrument_key"]),
                trading_symbol=str(opt.get("trading_symbol") or opt["instrument_key"]),
                exchange=exchange,
                option_type=str(opt["instrument_type"]).upper(),
                side=side,
                strike_price=float(opt["strike_price"]),
                expiry_date=str(opt["expiry"]),
                lot_size=lot_size,
                lots=lots,
                limit_price_low=_round_tick(bid, up=False),
                limit_price_high=_round_tick(ask, up=True),
                reference_price=ref,
                stop_price=stop_price,
                min_target_price=min_tgt,
                target_price=target_price,
                max_loss_inr=round(leg_max_loss, 2),
                delta=_finite_float(gk.get("delta")),
                iv=_finite_float(gk.get("iv")),
                gamma=_finite_float(gk.get("gamma")),
                theta=_finite_float(gk.get("theta")),
                bid_price=bid,
                ask_price=ask,
                oi=int(md["oi"]) if md.get("oi") is not None else None,
                volume=int(md["volume"]) if md.get("volume") is not None else None,
                bid_qty=int(md["bid_qty"]) if md.get("bid_qty") is not None else None,
                ask_qty=int(md["ask_qty"]) if md.get("ask_qty") is not None else None,
            )
        )

    spread_cost = sum(
        ((lp.ask_price - lp.bid_price) * qty)
        for lp in leg_plans
        if lp.ask_price is not None and lp.bid_price is not None
    )

    if is_multi_leg:
        buy_leg = next(lp for lp in leg_plans if lp.side == "BUY")
        sell_leg = next(lp for lp in leg_plans if lp.side == "SELL")
        econ = compute_spread_basket_economics(
            buy_strike=buy_leg.strike_price,
            sell_strike=sell_leg.strike_price,
            buy_entry=buy_leg.reference_price,
            sell_entry=sell_leg.reference_price,
            buy_delta=buy_leg.delta if buy_leg.delta is not None else (0.5 if direction == Direction.BULLISH else -0.5),
            sell_delta=sell_leg.delta if sell_leg.delta is not None else (0.25 if direction == Direction.BULLISH else -0.25),
            buy_gamma=buy_leg.gamma if buy_leg.gamma is not None else 0.0,
            sell_gamma=sell_leg.gamma if sell_leg.gamma is not None else 0.0,
            direction=direction,
            quantity=qty,
            exchange=exchange,
            spot=spot,
            implied_move=implied_move,
            leg_stop_pct=settings.expiry_leg_stop_pct,
            rates=rates,
        )
        net_debit = econ["entry_net_debit"]
        total_entry_charges = econ["target_charges"]
        per_unit_cost = (total_entry_charges / qty) + ((spread_cost / qty) * 0.5)
        breakeven_spot = (
            (buy_leg.strike_price + net_debit + per_unit_cost)
            if direction == Direction.BULLISH
            else (buy_leg.strike_price - net_debit - per_unit_cost)
        )
        net_profit_target = econ["net_profit_at_target"]
        stop_loss_inr = econ["stop_loss_inr"]
        max_loss_inr = float(round(max_loss_1lot * lots + econ["stop_charges"], 2))
        extra_basket = econ
    else:
        lp0 = leg_plans[0]
        assert lp0.target_price is not None and lp0.stop_price is not None
        target_bd = calculate_option_basket_charges(
            [OptionLegRoundTrip(lp0.side, lp0.reference_price, lp0.target_price, qty, exchange=exchange)],
            rates=rates,
        )
        stop_bd = calculate_option_basket_charges(
            [OptionLegRoundTrip(lp0.side, lp0.reference_price, lp0.stop_price, qty, exchange=exchange)],
            rates=rates,
        )
        net_debit = lp0.reference_price
        total_entry_charges = float(target_bd.total_charges)
        per_unit_cost = (total_entry_charges / qty) + ((spread_cost / qty) * 0.5)
        breakeven_spot = (
            (lp0.strike_price + net_debit + per_unit_cost)
            if direction == Direction.BULLISH
            else (lp0.strike_price - net_debit - per_unit_cost)
        )
        net_profit_target = float(round(float(target_bd.net_pnl), 2))
        stop_loss_inr = float(round(max(0.0, float(-stop_bd.net_pnl)), 2))
        max_loss_inr = float(round(max_loss_1lot * lots + float(stop_bd.total_charges), 2))
        extra_basket = {
            "is_multi_leg": False,
            "entry_net_debit": round(net_debit, 2),
            "basket_stop_value": lp0.stop_price,
            "basket_min_target_value": lp0.min_target_price,
            "basket_target_value": lp0.target_price,
            "target_charges": round(total_entry_charges, 2),
            "stop_loss_inr": stop_loss_inr,
        }

    net_rr = (net_profit_target / stop_loss_inr) if stop_loss_inr > 0 else 0.0
    move_needed = abs(breakeven_spot - spot)

    basket_summary: dict[str, Any] = {
        **extra_basket,
        "lots": lots,
        "lot_size": lot_size,
        "quantity": qty,
        "net_profit_at_target": net_profit_target,
        "stop_loss_inr": stop_loss_inr,
        "max_loss_inr": max_loss_inr,
        "net_rr": round(net_rr, 2),
        "breakeven_spot": round(breakeven_spot, 2),
        "move_needed": round(move_needed, 2),
        "spread_cost_inr": round(spread_cost, 2),
        "implied_remaining_move": round(implied_move, 2) if implied_move is not None else None,
        "entry_spot_range": {
            "low": round(spot * 0.999, 2),
            "high": round(spot * 1.001, 2),
        },
    }
    return strategy_name, leg_plans, basket_summary


def evaluate_expiry_snapshot(
    *,
    index_symbol: str,
    index_key: str,
    exchange: str,
    expiry_date: date,
    now_ist_dt: datetime,
    spot: float | None,
    spot_timestamp: datetime | None,
    chain_fetched_at: datetime | None,
    option_chain: Sequence[dict[str, Any]],
    bars_1m: Sequence[Candle],
    opening_range: dict[str, Any] | None,
    baseline: dict[str, Any] | None,
    spot_atp: float | None,
    india_vix: float | None,
    previous_snapshots: Sequence[dict[str, Any]],
    other_index_context: dict[str, Any] | None,
    daily_realized_pnl: float,
    settings: Settings,
) -> dict[str, Any]:
    """Run all 7 checks deterministically and return a TRADE or NO_TRADE recommendation dict."""
    rates = charges_rates_from_settings(settings)
    max_age = float(settings.expiry_max_data_age_seconds)
    lot_size = next(
        (int(o["lot_size"]) for o in option_chain if isinstance(o.get("lot_size"), int) and int(o["lot_size"]) > 0),
        0,
    )

    spot_age = (to_ist(now_ist_dt) - to_ist(spot_timestamp)).total_seconds() if spot_timestamp is not None else None
    chain_age = (to_ist(now_ist_dt) - to_ist(chain_fetched_at)).total_seconds() if chain_fetched_at is not None else None

    atm_strike, atm_ce, atm_pe = _find_atm_pair(option_chain, spot) if (spot is not None and spot > 0) else (None, None, None)

    # 1. DATA check
    missing_fields: list[str] = []
    if spot is None or spot <= 0:
        missing_fields.append("spot")
    if atm_ce is None or atm_pe is None:
        missing_fields.append("atm_pair")
    else:
        for lbl, opt in (("ATM CE", atm_ce), ("ATM PE", atm_pe)):
            md = opt.get("market_data") or {}
            gk = opt.get("option_greeks") or {}
            for k in ("bid_price", "ask_price", "oi"):
                if md.get(k) is None:
                    missing_fields.append(f"{lbl}.{k}")
            if gk.get("delta") is None:
                missing_fields.append(f"{lbl}.delta")

    data_fresh = (
        spot_age is not None
        and chain_age is not None
        and spot_age <= max_age
        and chain_age <= max_age
    )
    data_passed = data_fresh and not missing_fields and lot_size > 0
    data_check = ExpiryCheckResult(
        name="Data",
        passed=data_passed,
        summary=(
            f"spot_age={spot_age:.1f}s, chain_age={chain_age:.1f}s (max {int(max_age)}s)"
            if (spot_age is not None and chain_age is not None)
            else "spot or chain timestamp missing"
        ) + (f"; missing={','.join(missing_fields)}" if missing_fields else ""),
        details={
            "spot_age_seconds": round(spot_age, 2) if spot_age is not None else None,
            "chain_age_seconds": round(chain_age, 2) if chain_age is not None else None,
            "max_age_seconds": max_age,
            "missing_fields": missing_fields,
            "lot_size": lot_size,
        },
    )

    # 2. LIQUIDITY check (evaluated on ATM CE & PE)
    liq_issues: list[str] = []
    top_book_available = False
    if atm_ce is None or atm_pe is None or lot_size <= 0:
        liq_issues.append("missing ATM options or lot size")
    else:
        min_book = settings.expiry_min_top_book_lots * lot_size
        for lbl, opt in (("ATM CE", atm_ce), ("ATM PE", atm_pe)):
            md = opt.get("market_data") or {}
            bid = _pos_float(md.get("bid_price"))
            ask = _pos_float(md.get("ask_price"))
            vol = _finite_float(md.get("volume"))
            oi = _finite_float(md.get("oi"))
            if bid is None or ask is None or ask < bid:
                liq_issues.append(f"{lbl} bad bid/ask")
            else:
                mid = (bid + ask) / 2.0
                spread_pct = (ask - bid) / mid
                if spread_pct > settings.expiry_spread_limit_pct:
                    liq_issues.append(f"{lbl} spread {spread_pct*100:.2f}%>{settings.expiry_spread_limit_pct*100:.2f}%")
            if vol is None or vol < settings.expiry_min_option_volume:
                liq_issues.append(f"{lbl} vol {vol}<{settings.expiry_min_option_volume}")
            if oi is None or oi < settings.expiry_min_option_oi:
                liq_issues.append(f"{lbl} OI {oi}<{settings.expiry_min_option_oi}")
            bq = _finite_float(md.get("bid_qty"))
            aq = _finite_float(md.get("ask_qty"))
            if bq is not None or aq is not None:
                top_book_available = True
                if bq is not None and bq < min_book:
                    liq_issues.append(f"{lbl} bid_qty {int(bq)}<{min_book} (3 lots)")
                if aq is not None and aq < min_book:
                    liq_issues.append(f"{lbl} ask_qty {int(aq)}<{min_book} (3 lots)")

    liq_check = ExpiryCheckResult(
        name="Liquidity",
        passed=not liq_issues,
        summary="OK" if not liq_issues else "; ".join(liq_issues),
        details={
            "spread_limit_pct": settings.expiry_spread_limit_pct,
            "min_volume": settings.expiry_min_option_volume,
            "min_oi": settings.expiry_min_option_oi,
            "min_top_book_lots": settings.expiry_min_top_book_lots,
            "top_book_available": top_book_available,
            "issues": liq_issues,
        },
    )

    # 3. TREND check
    vwap_val, vwap_source = compute_day_vwap_or_proxy(bars_1m, spot_atp)
    bars_5m = aggregate_bars(bars_1m, 5)
    bars_15m = aggregate_bars(bars_1m, 15)
    struct_5m = compute_structure_bias(bars_5m)
    struct_15m = compute_structure_bias(bars_15m)
    pdh = _pos_float((baseline or {}).get("pdh"))
    pdl = _pos_float((baseline or {}).get("pdl"))
    pdc = _pos_float((baseline or {}).get("pdc"))
    orh = _pos_float((opening_range or {}).get("high"))
    orl = _pos_float((opening_range or {}).get("low"))

    bull_votes = 0
    bear_votes = 0
    if spot is not None and vwap_val is not None:
        if spot > vwap_val:
            bull_votes += 1
        elif spot < vwap_val:
            bear_votes += 1
    if spot is not None and orh is not None and orl is not None:
        if spot > orh:
            bull_votes += 1
        elif spot < orl:
            bear_votes += 1
    if spot is not None and pdh is not None and pdl is not None:
        if spot > pdh:
            bull_votes += 1
        elif spot < pdl:
            bear_votes += 1
    if struct_5m == "BULLISH":
        bull_votes += 1
    elif struct_5m == "BEARISH":
        bear_votes += 1
    if struct_15m == "BULLISH":
        bull_votes += 1
    elif struct_15m == "BEARISH":
        bear_votes += 1

    if bull_votes >= 3 and bull_votes > bear_votes:
        trend_bias = "BULLISH"
        trend_passed = True
    elif bear_votes >= 3 and bear_votes > bull_votes:
        trend_bias = "BEARISH"
        trend_passed = True
    else:
        trend_bias = "NEUTRAL"
        trend_passed = False

    trend_check = ExpiryCheckResult(
        name="Trend",
        passed=trend_passed,
        summary=f"{trend_bias} (vwap_src={vwap_source}, 5m={struct_5m}, 15m={struct_15m}, votes={bull_votes}B/{bear_votes}S)",
        details={
            "bias": trend_bias,
            "vwap_value": round(vwap_val, 2) if vwap_val is not None else None,
            "vwap_source": vwap_source,
            "orh": orh,
            "orl": orl,
            "pdh": pdh,
            "pdl": pdl,
            "pdc": pdc,
            "structure_5m": struct_5m,
            "structure_15m": struct_15m,
            "bull_votes": bull_votes,
            "bear_votes": bear_votes,
        },
    )

    # 4. OI check (max pain is context only)
    oi_metrics = _compute_oi_metrics(option_chain, atm_strike)
    snap_15m = _find_nearest_snapshot(previous_snapshots, to_ist(now_ist_dt) - timedelta(minutes=15))
    snap_30m = _find_nearest_snapshot(previous_snapshots, to_ist(now_ist_dt) - timedelta(minutes=30))
    pcr = oi_metrics["pcr"]
    pcr_chg_15m = (pcr - float(snap_15m["pcr"])) if (pcr is not None and snap_15m and snap_15m.get("pcr") is not None) else None
    pcr_chg_30m = (pcr - float(snap_30m["pcr"])) if (pcr is not None and snap_30m and snap_30m.get("pcr") is not None) else None

    oi_bias = "NEUTRAL"
    if oi_metrics["ntm_put_oi_change"] > oi_metrics["ntm_call_oi_change"] and (pcr is None or pcr >= 0.95):
        oi_bias = "BULLISH"
    elif oi_metrics["ntm_call_oi_change"] > oi_metrics["ntm_put_oi_change"] and (pcr is None or pcr <= 1.05):
        oi_bias = "BEARISH"
    oi_passed = trend_bias in ("BULLISH", "BEARISH") and oi_bias == trend_bias

    pcr_part = f"PCR={pcr:.2f}" if pcr is not None else "PCR=N/A"
    pcr_15_part = f"15m={pcr_chg_15m:+.2f}" if pcr_chg_15m is not None else "15m=N/A"
    pcr_30_part = f"30m={pcr_chg_30m:+.2f}" if pcr_chg_30m is not None else "30m=N/A"
    oi_check = ExpiryCheckResult(
        name="OI",
        passed=oi_passed,
        summary=(
            f"{pcr_part} ({pcr_15_part}, {pcr_30_part}) | "
            f"walls {oi_metrics['put_wall']}/{oi_metrics['call_wall']} | "
            f"max_pain={oi_metrics['max_pain']} (context only) | bias={oi_bias}"
        ),
        details={
            **oi_metrics,
            "pcr_change_15m": round(pcr_chg_15m, 4) if pcr_chg_15m is not None else None,
            "pcr_change_30m": round(pcr_chg_30m, 4) if pcr_chg_30m is not None else None,
            "oi_bias": oi_bias,
            "max_pain_role": "context_only",
        },
    )

    # 5. VOLATILITY check (note India VIX is a Nifty-based proxy for SENSEX)
    ce_iv = _finite_float((atm_ce.get("option_greeks") or {}).get("iv")) if atm_ce else None
    pe_iv = _finite_float((atm_pe.get("option_greeks") or {}).get("iv")) if atm_pe else None
    atm_iv = (
        ((ce_iv + pe_iv) / 2.0) if (ce_iv is not None and pe_iv is not None) else (ce_iv or pe_iv)
    )
    atm_gamma = _finite_float((atm_ce.get("option_greeks") or {}).get("gamma")) if atm_ce else None
    atm_theta = _finite_float((atm_ce.get("option_greeks") or {}).get("theta")) if atm_ce else None
    ce_mid = _mid_or_ltp(atm_ce) if atm_ce else None
    pe_mid = _mid_or_ltp(atm_pe) if atm_pe else None
    atm_straddle = (ce_mid + pe_mid) if (ce_mid is not None and pe_mid is not None) else None
    vix_chg = (india_vix - float(snap_15m["india_vix"])) if (india_vix is not None and snap_15m and snap_15m.get("india_vix") is not None) else None
    iv_chg = (atm_iv - float(snap_15m["atm_iv"])) if (atm_iv is not None and snap_15m and snap_15m.get("atm_iv") is not None) else None
    vix_label = "India VIX (Nifty-based proxy)" if index_symbol.upper() == "SENSEX" else "India VIX"

    vol_passed = atm_straddle is not None and atm_straddle > 0 and india_vix is not None
    vol_check = ExpiryCheckResult(
        name="Volatility",
        passed=vol_passed,
        summary=(
            f"{vix_label}={india_vix:.2f}" if india_vix is not None else f"{vix_label}=N/A"
        )
        + (f" ({vix_chg:+.2f})" if vix_chg is not None else "")
        + (f" | ATM straddle={atm_straddle:.2f}" if atm_straddle is not None else " | ATM straddle=N/A")
        + (f" | IV={atm_iv:.2f}%" if atm_iv is not None else " | IV=N/A"),
        details={
            "india_vix": india_vix,
            "india_vix_is_proxy": index_symbol.upper() == "SENSEX",
            "india_vix_change_15m": round(vix_chg, 2) if vix_chg is not None else None,
            "atm_iv": round(atm_iv, 2) if atm_iv is not None else None,
            "atm_iv_change_15m": round(iv_chg, 2) if iv_chg is not None else None,
            "atm_straddle_implied_move": round(atm_straddle, 2) if atm_straddle is not None else None,
            "atm_gamma": atm_gamma,
            "atm_theta": atm_theta,
        },
    )

    # Candidate legs (0..4 legs, defined risk only; never forced).
    direction = Direction.BULLISH if trend_bias == "BULLISH" else (Direction.BEARISH if trend_bias == "BEARISH" else None)
    strategy_name: str | None = None
    leg_plans: list[ExpiryLegPlan] = []
    basket: dict[str, Any] = {}
    if direction is not None and spot is not None and atm_strike is not None and lot_size > 0:
        strategy_name, leg_plans, basket = _select_candidate_legs(
            option_chain,
            direction=direction,
            spot=spot,
            atm_strike=atm_strike,
            exchange=exchange,
            lot_size=lot_size,
            settings=settings,
            rates=rates,
            daily_realized_pnl=daily_realized_pnl,
            implied_move=atm_straddle,
        )

    # 6. COST check (breakeven after ALL charges + spread; move needed < implied remaining move)
    move_needed = _finite_float(basket.get("move_needed"))
    if move_needed is not None and atm_straddle is not None and atm_straddle > 0:
        cost_passed = move_needed < atm_straddle
        cost_summary = f"move_needed={move_needed:.2f} vs implied_move={atm_straddle:.2f} (BE={basket.get('breakeven_spot')})"
    else:
        cost_passed = False
        cost_summary = "Cannot compute breakeven vs implied move (missing candidate or straddle)."
    cost_check = ExpiryCheckResult(
        name="Cost",
        passed=cost_passed,
        summary=cost_summary,
        details={
            "breakeven_spot": basket.get("breakeven_spot"),
            "move_needed": move_needed,
            "implied_remaining_move": round(atm_straddle, 2) if atm_straddle is not None else None,
            "target_charges_inr": basket.get("target_charges"),
            "spread_cost_inr": basket.get("spread_cost_inr"),
        },
    )

    # 7. RISK check (net R:R >= 1.5 and within EXPIRY_MAX_LOSS_PER_TRADE_INR & EXPIRY_MAX_LOSS_PER_DAY_INR)
    risk_issues: list[str] = []
    trade_cap = settings.expiry_max_loss_per_trade_inr
    day_cap = settings.expiry_max_loss_per_day_inr
    net_rr = _finite_float(basket.get("net_rr"))
    max_loss = _finite_float(basket.get("max_loss_inr"))
    if trade_cap is None or day_cap is None:
        risk_issues.append("EXPIRY_MAX_LOSS_PER_TRADE_INR / EXPIRY_MAX_LOSS_PER_DAY_INR not configured")
    if net_rr is None or net_rr < settings.expiry_min_net_rr:
        risk_issues.append(f"net R:R {net_rr}<{settings.expiry_min_net_rr}")
    if max_loss is None:
        risk_issues.append("missing max loss")
    else:
        if trade_cap is not None and max_loss > trade_cap:
            risk_issues.append(f"max_loss {max_loss:.2f}>{trade_cap:.2f}/trade")
        if day_cap is not None and (max_loss - min(0.0, daily_realized_pnl)) > day_cap:
            risk_issues.append(f"daily risk exceeded (cap {day_cap:.2f})")

    risk_check = ExpiryCheckResult(
        name="Risk",
        passed=bool(leg_plans) and not risk_issues,
        summary="OK" if (leg_plans and not risk_issues) else ("; ".join(risk_issues) or "no valid candidate legs"),
        details={
            "net_rr": net_rr,
            "min_net_rr": settings.expiry_min_net_rr,
            "max_loss_inr": max_loss,
            "max_loss_per_trade_cap_inr": trade_cap,
            "max_loss_per_day_cap_inr": day_cap,
            "daily_realized_pnl_inr": round(daily_realized_pnl, 2),
        },
    )

    checks = [data_check, liq_check, trend_check, oi_check, vol_check, cost_check, risk_check]
    passed_count = sum(1 for c in checks if c.passed)
    total_count = len(checks)
    decision = "TRADE" if (passed_count == total_count and leg_plans) else "NO_TRADE"
    valid_until = to_ist(now_ist_dt) + timedelta(minutes=settings.expiry_valid_until_minutes)

    if decision == "NO_TRADE":
        strategy_out = None
        direction_out = direction.value if direction is not None else None
        legs_out: list[dict[str, Any]] = []
    else:
        strategy_out = strategy_name
        direction_out = direction.value if direction is not None else None
        legs_out = [lp.to_dict() for lp in leg_plans]

    basket["signal_time"] = to_ist(now_ist_dt).isoformat()
    basket["valid_until"] = valid_until.isoformat()

    return {
        "index_symbol": index_symbol,
        "index_key": index_key,
        "exchange": exchange,
        "expiry_date": expiry_date.isoformat(),
        "created_at": to_ist(now_ist_dt).isoformat(),
        "valid_until": valid_until.isoformat(),
        "decision": decision,
        "strategy_name": strategy_out,
        "direction": direction_out,
        "checks_passed": passed_count,
        "checks_total": total_count,
        "checks": [c.to_dict() for c in checks],
        "legs": legs_out,
        "basket": basket,
        "inputs": {
            "spot": spot,
            "spot_timestamp": to_ist(spot_timestamp).isoformat() if spot_timestamp else None,
            "chain_fetched_at": to_ist(chain_fetched_at).isoformat() if chain_fetched_at else None,
            "lot_size": lot_size,
            "atm_strike": atm_strike,
            "pcr": pcr,
            "atm_iv": atm_iv,
            "atm_straddle": atm_straddle,
            "india_vix": india_vix,
            "max_pain": oi_metrics["max_pain"],
            "call_wall": oi_metrics["call_wall"],
            "put_wall": oi_metrics["put_wall"],
            "atm_oi_total": oi_metrics["atm_oi_total"],
            "other_index_context": other_index_context,
        },
        "snapshot": {
            "spot": spot or 0.0,
            "pcr": pcr,
            "atm_iv": atm_iv,
            "atm_straddle": atm_straddle,
            "india_vix": india_vix,
            "max_pain": oi_metrics["max_pain"],
            "call_wall": oi_metrics["call_wall"],
            "put_wall": oi_metrics["put_wall"],
            "atm_oi_total": oi_metrics["atm_oi_total"],
        },
    }
