"""Ranking and validity filtering for intraday top opportunities (projected)."""

from __future__ import annotations

import math
from collections.abc import Callable, Sequence
from datetime import date, datetime
from decimal import Decimal
from typing import Any

from common.models import Direction, GradedOutcome, Section, Signal, SignalStatus
from config import Settings
from risk.charges import calculate_equity_intraday_charges, charges_rates_from_settings, round_inr
from storage.repositories import ScannerRepository

MIN_HISTORICAL_TRIGGERED_SIGNALS = 100
_EXCLUDED_STATUSES = frozenset(
    {
        SignalStatus.IGNORED,
        SignalStatus.GAP_INVALIDATED,
        SignalStatus.INVALIDATED,
        SignalStatus.CLOSED,
        SignalStatus.EXPIRED,
    }
)
_TRIGGERED_OUTCOMES = frozenset(
    {
        GradedOutcome.TARGET_HIT,
        GradedOutcome.STOP_LOSS_HIT,
        GradedOutcome.EXPIRED,
    }
)


def _finite_float(value: Any) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        num = float(value)
    except (TypeError, ValueError):
        return None
    return num if math.isfinite(num) else None


def _score_bucket_label(score: int | float) -> str:
    numeric = float(score)
    if numeric.is_integer():
        return f"{int(numeric):+d}"
    return f"{numeric:+.1f}"


def compute_historical_score_stats(
    graded_signals: Sequence[Signal],
    *,
    min_triggered: int = MIN_HISTORICAL_TRIGGERED_SIGNALS,
) -> dict[str, Any]:
    """Compute per-score historical target-hit rate and average net R.

    Only marks ``eligible=True`` once overall triggered sample size reaches ``min_triggered``.
    """
    total_triggered = 0
    buckets: dict[str, dict[str, Any]] = {}

    for sig in graded_signals:
        if sig.section != Section.INTRADAY:
            continue
        if sig.alert_sent_at is None:
            continue
        if sig.status in (SignalStatus.GAP_INVALIDATED, SignalStatus.INVALIDATED):
            continue
        if sig.graded_outcome not in _TRIGGERED_OUTCOMES:
            continue

        total_triggered += 1
        label = _score_bucket_label(sig.score)
        bucket = buckets.setdefault(label, {"triggered": 0, "target_hits": 0, "net_r_values": []})
        bucket["triggered"] += 1
        if sig.graded_outcome == GradedOutcome.TARGET_HIT:
            bucket["target_hits"] += 1

        grading = sig.metadata.get("grading") if isinstance(sig.metadata.get("grading"), dict) else {}
        net_r = _finite_float(grading.get("net_r"))
        if net_r is not None:
            bucket["net_r_values"].append(net_r)

    if total_triggered < min_triggered:
        return {
            "eligible": False,
            "total_triggered": total_triggered,
            "min_required": min_triggered,
            "by_score": {},
        }

    finalized: dict[str, dict[str, Any]] = {}
    for label, b in sorted(buckets.items()):
        trig = int(b["triggered"])
        hits = int(b["target_hits"])
        r_vals: list[float] = b["net_r_values"]
        finalized[label] = {
            "sample_size": trig,
            "target_hits": hits,
            "target_hit_rate_pct": round((hits / trig) * 100.0, 1) if trig > 0 else None,
            "avg_net_r": round(sum(r_vals) / len(r_vals), 2) if r_vals else None,
        }

    return {
        "eligible": True,
        "total_triggered": total_triggered,
        "min_required": min_triggered,
        "by_score": finalized,
    }


def _parse_iso_aware(raw: Any) -> datetime | None:
    if not isinstance(raw, str) or not raw.strip():
        return None
    candidate = raw.strip()
    if candidate.endswith(("Z", "z")):
        candidate = f"{candidate[:-1]}+00:00"
    try:
        parsed = datetime.fromisoformat(candidate)
    except ValueError:
        return None
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        return None
    return parsed


def _is_entry_expired(signal: Signal, now_dt: datetime | None, settings: Settings) -> bool:
    if now_dt is None or signal.status == SignalStatus.TAKEN:
        return False
    valid_until = _parse_iso_aware(signal.metadata.get("valid_until"))
    if valid_until is None:
        base_dt = signal.alert_sent_at or signal.timestamp
        raw_mins = _finite_float(signal.metadata.get("entry_valid_minutes"))
        mins = int(raw_mins) if (raw_mins is not None and raw_mins > 0) else settings.intraday_entry_valid_minutes
        from datetime import timedelta
        valid_until = base_dt + timedelta(minutes=mins)
    return now_dt > valid_until


def _evaluate_candidate(
    signal: Signal,
    live_price: float | None,
    settings: Settings,
    *,
    now_dt: datetime | None = None,
) -> dict[str, Any] | None:
    if signal.section != Section.INTRADAY:
        return None
    if signal.status in _EXCLUDED_STATUSES:
        return None
    if _is_entry_expired(signal, now_dt, settings):
        return None
    if signal.stop_loss is None or signal.target_1 is None or signal.suggested_qty <= 0:
        return None

    entry = float(signal.entry_price)
    stop = float(signal.stop_loss)
    target = float(signal.target_1)
    if entry <= 0 or stop <= 0 or target <= 0:
        return None

    price_source = "live"
    if live_price is None or not math.isfinite(live_price) or live_price <= 0:
        fallback_price = _finite_float(signal.metadata.get("current_price"))
        if fallback_price is None or fallback_price <= 0:
            return None
        live_price = fallback_price
        price_source = "alert"

    # Measure chase from trigger_level_entry with |trigger_level_entry - stop|;
    # fall back to entry_price for legacy signals without it.
    trigger_level_entry = _finite_float(signal.metadata.get("trigger_level_entry"))
    chase_anchor = (
        trigger_level_entry
        if (trigger_level_entry is not None and trigger_level_entry > 0)
        else entry
    )
    anchor_dec = Decimal(str(chase_anchor))
    stop_dec = Decimal(str(stop))
    live_dec = Decimal(str(live_price))

    if signal.direction == Direction.BULLISH:
        if entry <= stop or anchor_dec <= stop_dec:
            return None
        if live_price <= stop or live_price >= target:
            return None
        chase_r = float((live_dec - anchor_dec) / (anchor_dec - stop_dec))
    else:
        if entry >= stop or anchor_dec >= stop_dec:
            return None
        if live_price >= stop or live_price <= target:
            return None
        chase_r = float((anchor_dec - live_dec) / (stop_dec - anchor_dec))

    if chase_r > settings.intraday_max_chase_r:
        return None

    rates = charges_rates_from_settings(settings)
    tgt_bd = calculate_equity_intraday_charges(
        signal.direction, entry, target, signal.suggested_qty, rates=rates
    )
    sl_bd = calculate_equity_intraday_charges(
        signal.direction, entry, stop, signal.suggested_qty, rates=rates
    )

    net_profit_at_target = float(round_inr(tgt_bd.net_pnl))
    target_charges = float(round_inr(tgt_bd.total_charges))
    # Net loss magnitude at Stop-Loss (positive when stop-out loses money after charges).
    net_loss_at_stop = float(round_inr(-sl_bd.net_pnl))
    net_rr: float | None = None
    if sl_bd.net_pnl < Decimal("0") and tgt_bd.net_pnl > Decimal("0"):
        net_rr = round(float(tgt_bd.net_pnl / (-sl_bd.net_pnl)), 2)

    stop_pct = round((abs(entry - stop) / entry) * 100.0, 2)
    target_dist_pct = round((abs(target - entry) / entry) * 100.0, 2)
    rvol = _finite_float(signal.metadata.get("rvol"))
    score_bucket = _score_bucket_label(signal.score)
    gates = signal.metadata.get("gates")
    gates_passed = 0
    gates_passed_rank = 0
    gates_total = 0
    rs_raw: float | None = None
    if isinstance(gates, dict):
        for info in gates.values():
            if not isinstance(info, dict):
                continue
            gates_total += 1
            if info.get("passed") is True:
                gates_passed += 1
                if info.get("mode") != "shadow":
                    gates_passed_rank += 1
        rs_entry = gates.get("RELATIVE_STRENGTH")
        if isinstance(rs_entry, dict):
            rs_raw = _finite_float(rs_entry.get("value"))
    if rs_raw is None:
        rs_raw = _finite_float(signal.metadata.get("relative_strength"))
    if rs_raw is None:
        rs_rank = float("-inf")
    else:
        rs_rank = rs_raw if signal.direction == Direction.BULLISH else -rs_raw

    return {
        "signal": signal,
        "symbol": signal.symbol,
        "direction": signal.direction.value,
        "entry_price": entry,
        "stop_loss": stop,
        "target_1": target,
        "current_price": float(live_price),
        "price_source": price_source,
        "distance_from_entry_r": round(chase_r, 2),
        "suggested_qty": signal.suggested_qty,
        "net_profit_at_target": net_profit_at_target,
        "target_charges": target_charges,
        "net_loss_at_stop": net_loss_at_stop,
        "net_rr": net_rr,
        "score": signal.score,
        "score_bucket": score_bucket,
        "gates_passed": gates_passed,
        "gates_passed_rank": gates_passed_rank,
        "gates_total": gates_total,
        "rvol": rvol,
        "relative_strength": rs_raw,
        "relative_strength_rank": rs_rank,
        "stop_pct": stop_pct,
        "target_distance_pct": target_dist_pct,
        "position_value": round(entry * signal.suggested_qty, 2),
    }


def rank_top_opportunities(
    signals: Sequence[Signal],
    *,
    settings: Settings,
    price_provider: Callable[[str], float | None] | None = None,
    historical_stats: dict[str, Any] | None = None,
    now_dt: datetime | None = None,
    limit: int = 3,
) -> list[dict[str, Any]]:
    """Filter still-valid intraday signals and return up to ``limit`` ranked entries.

    Excludes signals past ``valid_until`` (unless ``TAKEN``) when ``now_dt`` is given.
    Sort order: ``abs(score)`` (desc), enforced/active gates passed (desc), RVOL (desc),
    relative strength aligned to direction (desc), then all gates passed (desc).
    """
    candidates: list[dict[str, Any]] = []
    for sig in signals:
        live_price = price_provider(sig.instrument_key) if price_provider is not None else None
        item = _evaluate_candidate(sig, live_price, settings, now_dt=now_dt)
        if item is not None:
            candidates.append(item)

    candidates.sort(
        key=lambda item: (
            abs(float(item["score"])),
            int(item["gates_passed_rank"]),
            item["rvol"] if item["rvol"] is not None else -1.0,
            item["relative_strength_rank"],
            int(item["gates_passed"]),
        ),
        reverse=True,
    )

    top_items = candidates[: max(0, limit)]
    hist_eligible = bool(historical_stats and historical_stats.get("eligible"))
    hist_by_score = (historical_stats or {}).get("by_score") or {}
    for item in top_items:
        if hist_eligible:
            item["historical_score_stats"] = hist_by_score.get(
                item["score_bucket"],
                {
                    "sample_size": 0,
                    "target_hits": 0,
                    "target_hit_rate_pct": None,
                    "avg_net_r": None,
                },
            )
        else:
            item["historical_score_stats"] = None
    return top_items


async def build_top_opportunities_report(
    *,
    trading_day: date,
    now_dt: datetime,
    settings: Settings,
    repository: ScannerRepository,
    price_provider: Callable[[str], float | None] | None = None,
    only_if_new: bool = False,
    limit: int = 3,
) -> dict[str, Any]:
    """Build the Top Opportunities report payload for ``trading_day``.

    When ``only_if_new=True`` (used by the 15-minute scheduler job), checks
    ``top_opportunities_seen`` and marks today's intraday signals as seen.
    """
    todays_signals = await repository.get_signals(trading_day, section=Section.INTRADAY.value)
    has_new_signals = False
    if only_if_new:
        seen_ids = await repository.get_seen_top_opportunity_ids(trading_day)
        new_ids = [s.id for s in todays_signals if s.id not in seen_ids]
        has_new_signals = bool(new_ids)
        if not has_new_signals:
            return {
                "trading_day": trading_day.isoformat(),
                "generated_at": now_dt.isoformat(),
                "has_new_signals": False,
                "items": [],
                "total_candidates": 0,
                "historical_eligible": False,
                "historical_total_triggered": 0,
            }
        await repository.mark_top_opportunities_seen(trading_day, new_ids, now_dt)
    else:
        has_new_signals = bool(todays_signals)

    graded = await repository.get_graded_intraday_signals()
    hist_stats = compute_historical_score_stats(graded)
    items = rank_top_opportunities(
        todays_signals,
        settings=settings,
        price_provider=price_provider,
        historical_stats=hist_stats,
        now_dt=now_dt,
        limit=limit,
    )
    return {
        "trading_day": trading_day.isoformat(),
        "generated_at": now_dt.isoformat(),
        "has_new_signals": has_new_signals,
        "items": items,
        "total_candidates": len(todays_signals),
        "historical_eligible": bool(hist_stats["eligible"]),
        "historical_total_triggered": int(hist_stats["total_triggered"]),
    }
