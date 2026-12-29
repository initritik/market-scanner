"""Hard tradability gates, directional rules, sizing, and calibration gating for pre-open alerts."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import date
from decimal import Decimal
from typing import Any

from common.models import Direction
from config import Settings
from risk.charges import (
    ChargesRates,
    calculate_equity_intraday_charges,
    charges_rates_from_settings,
    round_inr,
)
from risk.sizing import calculate_equity_quantity, calculate_target
from scanners.intraday import ceil_to_tick, floor_to_tick
from scanners.preopen.calibration import lookup_calibration
from scanners.preopen.features import compute_candidate_features
from scanners.preopen.models import (
    PreopenBaseline,
    PreopenCandidate,
    PreopenQuote,
)

_MIN_CIRCUIT_HEADROOM_PCT = 3.0
_MIN_CIRCUIT_HEADROOM_ATR = 1.5
_MAX_PREOPEN_SPREAD_PCT = 0.30
_MIN_GAP_PCT = 1.5
_MIN_GAP_ATR = 0.5
_MAX_GAP_ATR = 2.5
_MIN_IMBALANCE_ABS = 0.35
_MIN_PREOPEN_VOL_RATIO = 0.005
_MIN_PREV_RVOL = 1.2
_MAX_CONSEC_DAYS = 2  # reject >= 3 consecutive same-direction days
_MAX_OPPOSITE_INDEX_GAP_PCT = 0.25
_CLOSE_POS_PCT = 0.30


def _evaluate_direction_rules(
    direction: Direction,
    baseline: PreopenBaseline,
    features: Mapping[str, Any],
) -> dict[str, dict[str, Any]]:
    is_bull = direction == Direction.BULLISH
    rules: dict[str, dict[str, Any]] = {}

    # 1. Gap & continuation regime (avoids small mean-reverting gaps & extreme exhaustion gaps).
    gap_pct = features.get("gap_pct")
    gap_atr = features.get("gap_atr")
    if gap_pct is None or gap_atr is None:
        rules["GAP_CONTINUATION"] = {"passed": None, "value": None, "reason": "missing_gap"}
    else:
        signed_pct = gap_pct if is_bull else -gap_pct
        signed_atr = gap_atr if is_bull else -gap_atr
        ok = signed_pct >= _MIN_GAP_PCT and _MIN_GAP_ATR <= signed_atr <= _MAX_GAP_ATR
        rules["GAP_CONTINUATION"] = {
            "passed": ok,
            "value": {"gap_pct": gap_pct, "gap_atr": gap_atr},
            "reason": "ok" if ok else f"gap {gap_pct:+.2f}% ({gap_atr:+.2f} ATR)",
        }

    # 2. Pre-open order-book buy/sell imbalance (None when unavailable in daily historical backtest).
    imb = features.get("imbalance_ratio")
    if imb is None:
        rules["PREOPEN_IMBALANCE"] = {"passed": None, "value": None, "reason": "missing_imbalance"}
    else:
        ok = imb >= _MIN_IMBALANCE_ABS if is_bull else imb <= -_MIN_IMBALANCE_ABS
        rules["PREOPEN_IMBALANCE"] = {
            "passed": ok,
            "value": imb,
            "reason": "ok" if ok else f"imbalance {imb:+.2f}",
        }

    # 3. Pre-open matched volume participation vs 20D avg daily volume.
    po_vr = features.get("preopen_vol_ratio")
    if po_vr is None:
        rules["PREOPEN_VOLUME"] = {"passed": None, "value": None, "reason": "missing_preopen_vol"}
    else:
        ok = po_vr >= _MIN_PREOPEN_VOL_RATIO
        rules["PREOPEN_VOLUME"] = {
            "passed": ok,
            "value": po_vr,
            "reason": "ok" if ok else f"preopen_vol {po_vr * 100:.2f}% < {_MIN_PREOPEN_VOL_RATIO * 100:.2f}%",
        }

    # 4. Daily trend alignment (PDC vs EMA20 vs EMA50, and EMA50 vs SMA200 when available).
    if baseline.ema20 is None or baseline.ema50 is None:
        rules["DAILY_TREND"] = {"passed": None, "value": None, "reason": "missing_ema"}
    else:
        if is_bull:
            ok = baseline.pdc > baseline.ema20 > baseline.ema50
            if baseline.sma200 is not None:
                ok = ok and baseline.ema50 > baseline.sma200
        else:
            ok = baseline.pdc < baseline.ema20 < baseline.ema50
            if baseline.sma200 is not None:
                ok = ok and baseline.ema50 < baseline.sma200
        rules["DAILY_TREND"] = {
            "passed": ok,
            "value": {"pdc": baseline.pdc, "ema20": baseline.ema20, "ema50": baseline.ema50, "sma200": baseline.sma200},
            "reason": "ok" if ok else "trend_misaligned",
        }

    # 5. Range breakout (IEP beyond prior-day high/low).
    breaks = bool(features.get("breaks_pdh")) if is_bull else bool(features.get("breaks_pdl"))
    rules["RANGE_BREAKOUT"] = {
        "passed": breaks,
        "value": features.get("iep"),
        "reason": "ok" if breaks else ("below_pdh" if is_bull else "above_pdl"),
    }

    # 6. Prior-day candle close position (top 30% bull / bottom 30% bear).
    cpos = baseline.prev_close_pos
    if cpos is None:
        rules["PRIOR_CANDLE_QUALITY"] = {"passed": None, "value": None, "reason": "missing_close_pos"}
    else:
        ok = cpos >= (1.0 - _CLOSE_POS_PCT) if is_bull else cpos <= _CLOSE_POS_PCT
        rules["PRIOR_CANDLE_QUALITY"] = {
            "passed": ok,
            "value": round(cpos, 4),
            "reason": "ok" if ok else f"close_pos {cpos:.2f}",
        }

    # 7. Prior-day relative volume (>= 1.2x 20D average).
    prvol = baseline.prev_rvol
    if prvol is None:
        rules["PRIOR_RVOL"] = {"passed": None, "value": None, "reason": "missing_prev_rvol"}
    else:
        ok = prvol >= _MIN_PREV_RVOL
        rules["PRIOR_RVOL"] = {
            "passed": ok,
            "value": round(prvol, 4),
            "reason": "ok" if ok else f"prev_rvol {prvol:.2f}x < {_MIN_PREV_RVOL:.2f}x",
        }

    # 8. Relative strength (5D & 20D vs Nifty 50).
    rs5 = baseline.rs_5d_vs_nifty
    rs20 = baseline.rs_20d_vs_nifty
    if rs5 is None or rs20 is None:
        rules["RELATIVE_STRENGTH"] = {"passed": None, "value": None, "reason": "missing_rs"}
    else:
        ok = (rs5 > 0 and rs20 > 0) if is_bull else (rs5 < 0 and rs20 < 0)
        rules["RELATIVE_STRENGTH"] = {
            "passed": ok,
            "value": {"rs_5d": round(rs5, 2), "rs_20d": round(rs20, 2)},
            "reason": "ok" if ok else f"rs5={rs5:+.2f}% rs20={rs20:+.2f}%",
        }

    # 9. Anti-exhaustion (avoid entering after 3+ consecutive same-direction closes).
    consec = baseline.consec_up_days if is_bull else baseline.consec_down_days
    ok_exh = consec <= _MAX_CONSEC_DAYS
    rules["ANTI_EXHAUSTION"] = {
        "passed": ok_exh,
        "value": consec,
        "reason": "ok" if ok_exh else f"extended_{consec}_days",
    }

    # 10. Market regime (Nifty 50 pre-open gap must not strongly oppose direction).
    n_gap = features.get("nifty_gap_pct")
    if n_gap is None:
        rules["MARKET_REGIME"] = {"passed": None, "value": None, "reason": "missing_nifty_gap"}
    else:
        ok_mkt = n_gap >= -_MAX_OPPOSITE_INDEX_GAP_PCT if is_bull else n_gap <= _MAX_OPPOSITE_INDEX_GAP_PCT
        rules["MARKET_REGIME"] = {
            "passed": ok_mkt,
            "value": n_gap,
            "reason": "ok" if ok_mkt else f"nifty_gap {n_gap:+.2f}%",
        }

    # Optional F&O-only rule (never penalizes cash-only stocks).
    if baseline.is_fno_eligible and baseline.futures_oi_buildup is not None:
        expected = 1 if is_bull else -1
        ok_oi = baseline.futures_oi_buildup == expected
        rules["FUTURES_OI_BUILDUP"] = {
            "passed": ok_oi,
            "value": baseline.futures_oi_buildup,
            "reason": "ok" if ok_oi else "oi_not_aligned",
        }

    return rules


def _count_rules(rules: Mapping[str, Mapping[str, Any]]) -> tuple[int, int]:
    passed = 0
    applicable = 0
    for info in rules.values():
        val = info.get("passed")
        if val is None:
            continue
        applicable += 1
        if val is True:
            passed += 1
    return passed, applicable


def _check_hard_gates(
    direction: Direction,
    baseline: PreopenBaseline,
    quote: PreopenQuote,
    features: Mapping[str, Any],
    *,
    min_median_turnover_inr: float,
    min_price_inr: float,
    blocked_symbols: frozenset[str] | set[str] | None,
    banned_symbols: frozenset[str] | set[str] | None,
    require_auction_volume: bool,
) -> dict[str, dict[str, Any]]:
    gates: dict[str, dict[str, Any]] = {}
    iep = quote.last_price
    prev_close = features.get("previous_close")
    data_ok = (
        iep is not None
        and iep > 0
        and prev_close is not None
        and prev_close > 0
        and baseline.atr14 > 0
        and baseline.pdh > 0
        and baseline.pdl > 0
        and baseline.pdc > 0
    )
    gates["DATA_COMPLETE"] = {"passed": data_ok, "reason": "ok" if data_ok else "missing_data"}

    liq_ok = baseline.median_turnover_20d >= min_median_turnover_inr
    gates["LIQUIDITY_TURNOVER"] = {
        "passed": liq_ok,
        "value": round(baseline.median_turnover_20d, 2),
        "reason": "ok" if liq_ok else f"turnover {baseline.median_turnover_20d:.0f} < {min_median_turnover_inr:.0f}",
    }

    price_ok = iep is not None and iep >= min_price_inr
    gates["MIN_PRICE"] = {
        "passed": price_ok,
        "value": iep,
        "reason": "ok" if price_ok else f"price {iep} < {min_price_inr}",
    }

    sym_upper = baseline.symbol.strip().upper()
    if blocked_symbols is not None and sym_upper in blocked_symbols:
        gates["EVENT_BLOCK"] = {"passed": False, "reason": "event_blocklisted"}
    else:
        gates["EVENT_BLOCK"] = {"passed": True, "reason": "ok"}

    if baseline.is_fno_eligible and banned_symbols is not None and sym_upper in banned_symbols:
        gates["FNO_BAN"] = {"passed": False, "reason": "in_fno_ban"}
    else:
        gates["FNO_BAN"] = {"passed": True, "reason": "ok"}

    is_bull = direction == Direction.BULLISH
    headroom_pct = features.get("uc_headroom_pct") if is_bull else features.get("lc_headroom_pct")
    headroom_atr = features.get("uc_headroom_atr") if is_bull else features.get("lc_headroom_atr")
    if headroom_pct is None or headroom_atr is None:
        gates["CIRCUIT_HEADROOM"] = {"passed": True, "value": None, "reason": "circuit_limit_unavailable"}
    else:
        ch_ok = headroom_pct >= _MIN_CIRCUIT_HEADROOM_PCT and headroom_atr >= _MIN_CIRCUIT_HEADROOM_ATR
        gates["CIRCUIT_HEADROOM"] = {
            "passed": ch_ok,
            "value": {"pct": headroom_pct, "atr": headroom_atr},
            "reason": "ok" if ch_ok else f"near_circuit ({headroom_pct:.2f}%, {headroom_atr:.2f} ATR)",
        }

    spread_pct = features.get("spread_pct")
    if spread_pct is None:
        gates["SPREAD"] = {"passed": True, "value": None, "reason": "spread_unavailable"}
    else:
        sp_ok = spread_pct <= _MAX_PREOPEN_SPREAD_PCT
        gates["SPREAD"] = {
            "passed": sp_ok,
            "value": spread_pct,
            "reason": "ok" if sp_ok else f"spread {spread_pct:.2f}% > {_MAX_PREOPEN_SPREAD_PCT:.2f}%",
        }

    if require_auction_volume:
        av_ok = quote.volume is not None and quote.volume > 0
        gates["AUCTION_VOLUME"] = {
            "passed": av_ok,
            "value": quote.volume,
            "reason": "ok" if av_ok else "zero_preopen_volume",
        }
    else:
        gates["AUCTION_VOLUME"] = {"passed": True, "value": quote.volume, "reason": "not_required"}

    return gates


def evaluate_preopen_candidate(
    *,
    trading_day: date,
    baseline: PreopenBaseline,
    quote: PreopenQuote,
    settings: Settings,
    nifty_quote: PreopenQuote | None = None,
    sector_quote: PreopenQuote | None = None,
    blocked_symbols: frozenset[str] | set[str] | None = None,
    banned_symbols: frozenset[str] | set[str] | None = None,
    calibration: dict[str, Any] | None = None,
    charges_rates: ChargesRates | None = None,
    require_auction_volume: bool = True,
    require_calibration: bool | None = None,
    min_confidence: float | None = None,
    min_uncalibrated_rules: int = 8,
    min_calibration_sample: int = 100,
) -> PreopenCandidate | None:
    """Evaluate one stock for the 09:10 IST pre-open alert using strict hard gates & rules."""
    features = compute_candidate_features(
        baseline,
        quote,
        nifty_quote=nifty_quote,
        sector_quote=sector_quote,
    )
    gap_pct = features.get("gap_pct")
    if gap_pct is not None and gap_pct > 0:
        direction = Direction.BULLISH
    elif gap_pct is not None and gap_pct < 0:
        direction = Direction.BEARISH
    else:
        bull_rules = _evaluate_direction_rules(Direction.BULLISH, baseline, features)
        bear_rules = _evaluate_direction_rules(Direction.BEARISH, baseline, features)
        b_pass, _ = _count_rules(bull_rules)
        s_pass, _ = _count_rules(bear_rules)
        if b_pass == s_pass:
            return None
        direction = Direction.BULLISH if b_pass > s_pass else Direction.BEARISH

    hard_gates = _check_hard_gates(
        direction,
        baseline,
        quote,
        features,
        min_median_turnover_inr=settings.preopen_min_median_turnover_inr,
        min_price_inr=settings.preopen_min_price_inr,
        blocked_symbols=blocked_symbols,
        banned_symbols=banned_symbols,
        require_auction_volume=require_auction_volume,
    )
    rule_checks = _evaluate_direction_rules(direction, baseline, features)
    rules_passed, rules_applicable = _count_rules(rule_checks)
    bucket = "fno_eligible" if baseline.is_fno_eligible else "cash_only"
    rule_tier = f"rules_{rules_passed}"

    eff_req_cal = settings.preopen_require_calibration if require_calibration is None else require_calibration
    eff_min_conf = settings.preopen_min_confidence if min_confidence is None else min_confidence
    cal_entry = lookup_calibration(
        calibration,
        universe_bucket=bucket,
        rule_tier=rule_tier,
        min_confidence=eff_min_conf,
        min_sample=min_calibration_sample,
    )

    failed_gate = next(
        (name for name, info in hard_gates.items() if info.get("passed") is not True),
        None,
    )
    reject_reason: str | None = f"gate_{failed_gate.lower()}" if failed_gate is not None else None

    # Compute reference execution levels at IEP (continuous market opens at 09:15 IST).
    iep = quote.last_price
    tick = baseline.tick_size if baseline.tick_size > 0 else 0.05
    entry_price: float | None = None
    stop_loss: float | None = None
    target_1: float | None = None
    suggested_qty = 0
    position_value: float | None = None
    risk_amount: float | None = None
    proj_net_profit: float | None = None
    proj_charges_tgt: float | None = None
    proj_net_loss: float | None = None
    proj_charges_sl: float | None = None

    if iep is not None and iep > 0 and baseline.atr14 > 0:
        min_stop_dist = max(0.5 * baseline.atr14, iep * (settings.intraday_min_stop_pct / 100.0))
        if direction == Direction.BULLISH:
            entry_price = ceil_to_tick(iep, tick)
            stop_loss = floor_to_tick(entry_price - min_stop_dist, tick)
            stop_ok = 0 < stop_loss < entry_price
        else:
            entry_price = floor_to_tick(iep, tick)
            stop_loss = ceil_to_tick(entry_price + min_stop_dist, tick)
            stop_ok = entry_price > 0 and stop_loss > entry_price

        if stop_ok:
            target_1 = calculate_target(entry_price, stop_loss, 2.0, direction)
            suggested_qty = calculate_equity_quantity(
                entry_price,
                stop_loss,
                settings.intraday_risk_inr,
                max_notional=settings.intraday_max_position_value_inr,
                direction=direction,
            )
            if suggested_qty > 0:
                position_value = round(entry_price * suggested_qty, 2)
                risk_amount = round(abs(entry_price - stop_loss) * suggested_qty, 2)
                rates = charges_rates if charges_rates is not None else charges_rates_from_settings(settings)
                tgt_bd = calculate_equity_intraday_charges(
                    direction, entry_price, target_1, suggested_qty, rates=rates
                )
                sl_bd = calculate_equity_intraday_charges(
                    direction, entry_price, stop_loss, suggested_qty, rates=rates
                )
                proj_net_profit = float(round_inr(tgt_bd.net_pnl))
                proj_charges_tgt = float(round_inr(tgt_bd.total_charges))
                proj_net_loss = float(round_inr(-sl_bd.net_pnl))
                proj_charges_sl = float(round_inr(sl_bd.total_charges))
            elif reject_reason is None:
                reject_reason = "qty_zero"
        elif reject_reason is None:
            reject_reason = "stop_invalid"

    is_calibrated = cal_entry is not None and cal_entry.meets_threshold
    if reject_reason is None:
        if eff_req_cal:
            if not is_calibrated:
                reject_reason = (
                    "calibration_missing"
                    if cal_entry is None
                    else (
                        "calibration_sample_too_small"
                        if cal_entry.total < min_calibration_sample
                        else "below_min_confidence"
                    )
                )
        elif rules_passed < min_uncalibrated_rules:
            reject_reason = f"rules_below_{min_uncalibrated_rules}"

    is_qualified = reject_reason is None
    return PreopenCandidate(
        trading_day=trading_day,
        instrument_key=baseline.instrument_key,
        symbol=baseline.symbol,
        sector=baseline.sector,
        universe_bucket=bucket,
        direction=direction,
        hard_gates=hard_gates,
        rule_checks=rule_checks,
        rules_passed=rules_passed,
        rules_applicable=rules_applicable,
        features=features,
        entry_price=entry_price,
        stop_loss=stop_loss,
        target_1=target_1,
        suggested_qty=suggested_qty,
        position_value=position_value,
        risk_amount=risk_amount,
        projected_net_profit=proj_net_profit,
        projected_charges_target=proj_charges_tgt,
        projected_net_loss=proj_net_loss,
        projected_charges_stop=proj_charges_sl,
        calibration=cal_entry,
        is_calibrated=is_calibrated,
        is_qualified=is_qualified,
        reject_reason=reject_reason,
    )


def _rank_key(cand: PreopenCandidate) -> tuple[float, float, float, float, float]:
    ci_low = cand.calibration.ci_low if cand.calibration is not None and cand.is_calibrated else 0.0
    ratio = (cand.rules_passed / cand.rules_applicable) if cand.rules_applicable > 0 else 0.0
    imb = abs(float(cand.features.get("imbalance_ratio") or 0.0))
    prev_rvol = float(cand.features.get("prev_rvol") or 0.0)
    gap_abs = abs(float(cand.features.get("gap_pct") or 0.0))
    return (ci_low, ratio, imb, prev_rvol, gap_abs)


def evaluate_preopen_universe(
    *,
    trading_day: date,
    baselines: Sequence[PreopenBaseline],
    quotes_by_key: Mapping[str, PreopenQuote],
    settings: Settings,
    nifty_quote: PreopenQuote | None = None,
    sector_quotes_by_name: Mapping[str, PreopenQuote] | None = None,
    blocked_symbols: frozenset[str] | set[str] | None = None,
    banned_symbols: frozenset[str] | set[str] | None = None,
    calibration: dict[str, Any] | None = None,
    max_alerts: int | None = None,
    require_auction_volume: bool = True,
    require_calibration: bool | None = None,
    min_confidence: float | None = None,
    min_uncalibrated_rules: int = 8,
    min_calibration_sample: int = 100,
) -> tuple[list[PreopenCandidate], list[PreopenCandidate]]:
    """Evaluate all baselines and return ``(selected_top_k, all_evaluated)``."""
    rates = charges_rates_from_settings(settings)
    all_evaluated: list[PreopenCandidate] = []
    qualified: list[PreopenCandidate] = []

    for baseline in baselines:
        quote = quotes_by_key.get(baseline.instrument_key)
        if quote is None:
            continue
        sec_quote = (
            sector_quotes_by_name.get(baseline.sector)
            if (sector_quotes_by_name is not None and baseline.sector)
            else None
        )
        cand = evaluate_preopen_candidate(
            trading_day=trading_day,
            baseline=baseline,
            quote=quote,
            settings=settings,
            nifty_quote=nifty_quote,
            sector_quote=sec_quote,
            blocked_symbols=blocked_symbols,
            banned_symbols=banned_symbols,
            calibration=calibration,
            charges_rates=rates,
            require_auction_volume=require_auction_volume,
            require_calibration=require_calibration,
            min_confidence=min_confidence,
            min_uncalibrated_rules=min_uncalibrated_rules,
            min_calibration_sample=min_calibration_sample,
        )
        if cand is None:
            continue
        all_evaluated.append(cand)
        if cand.is_qualified:
            qualified.append(cand)

    qualified.sort(key=_rank_key, reverse=True)
    cap = settings.preopen_max_alerts if max_alerts is None else max_alerts
    return qualified[: max(0, cap)], all_evaluated
