"""Automatic post-market signal grading engine and daily/30-day summary builder."""

from __future__ import annotations

import logging
import math
from collections.abc import Awaitable, Callable, Sequence
from datetime import date, datetime, time, timedelta
from typing import Any

from common.clock import IST, is_weekday, now_ist, to_ist
from common.errors import DataValidationError, UpstoxAPIError
from common.models import (
    Candle,
    Direction,
    GradedOutcome,
    Section,
    Signal,
    SignalStatus,
)
from config import Settings
from data.aggregator import _align_15m_start
from risk.charges import ChargesRates, calculate_equity_intraday_charges, charges_rates_from_settings
from storage.repositories import ScannerRepository

logger = logging.getLogger(__name__)

_SKIP_STATUSES = frozenset({SignalStatus.GAP_INVALIDATED, SignalStatus.INVALIDATED})


def _finite_float(value: Any) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        num = float(value)
    except (TypeError, ValueError):
        return None
    return num if math.isfinite(num) else None


def _subtract_trading_days(end_day: date, count: int) -> date:
    """Return the start date covering ``count`` weekday sessions ending on ``end_day``."""
    remaining = max(0, count - 1)
    cursor = end_day
    while remaining > 0:
        cursor -= timedelta(days=1)
        if is_weekday(cursor):
            remaining -= 1
    return cursor


def _compute_trade_costs_and_r(
    direction: Direction,
    planned_entry_price: float,
    stop_loss: float,
    exit_price: float,
    qty: int,
    *,
    fill_price: float | None = None,
    slippage_bps_per_side: float,
    charges_rates: ChargesRates | None = None,
) -> dict[str, Any]:
    """Compute gross/net R-multiple and rupee P&L using ``risk/charges.py`` plus slippage."""
    actual_entry = planned_entry_price if fill_price is None else fill_price
    risk_per_share = abs(planned_entry_price - stop_loss)
    raw_move = (exit_price - actual_entry) if direction == Direction.BULLISH else (actual_entry - exit_price)
    entry_slip = actual_entry * (slippage_bps_per_side / 10_000.0)
    exit_slip = exit_price * (slippage_bps_per_side / 10_000.0)
    slip_per_share = entry_slip + exit_slip

    quantity = max(0, int(qty))
    calc_qty = quantity if quantity > 0 else 1
    breakdown = calculate_equity_intraday_charges(
        direction,
        actual_entry,
        exit_price,
        calc_qty,
        rates=charges_rates,
    )
    charges_per_share = float(breakdown.total_charges) / calc_qty
    net_move = raw_move - slip_per_share - charges_per_share

    gross_r = (raw_move / risk_per_share) if risk_per_share > 0 else 0.0
    net_r = (net_move / risk_per_share) if risk_per_share > 0 else 0.0
    gross_pnl = float(breakdown.gross_pnl) if quantity > 0 else 0.0
    slippage_inr = slip_per_share * quantity
    charges_inr = float(breakdown.total_charges) if quantity > 0 else 0.0
    net_pnl = gross_pnl - slippage_inr - charges_inr

    return {
        "gross_r": round(gross_r, 4),
        "net_r": round(net_r, 4),
        "gross_pnl_inr": round(gross_pnl, 2),
        "slippage_inr": round(slippage_inr, 2),
        "charges_inr": round(charges_inr, 2),
        "net_pnl_inr": round(net_pnl, 2),
        "charges_breakdown": breakdown.to_rounded_dict() if quantity > 0 else None,
    }


def _evaluate_bars_conservative(
    direction: Direction,
    bars: list[Candle],
    stop_loss: float,
    target: float,
) -> tuple[GradedOutcome | None, str | None, bool, int]:
    """Scan candles chronologically with conservative same-candle conflict resolution.

    Returns ``(outcome, outcome_timestamp_iso, same_candle_conflict, bars_evaluated)``.
    """
    for idx, bar in enumerate(bars, start=1):
        if direction == Direction.BULLISH:
            sl_hit = bar.low <= stop_loss
            tgt_hit = bar.high >= target
        else:
            sl_hit = bar.high >= stop_loss
            tgt_hit = bar.low <= target

        if sl_hit and tgt_hit:
            return GradedOutcome.STOP_LOSS_HIT, to_ist(bar.timestamp).isoformat(), True, idx
        if sl_hit:
            return GradedOutcome.STOP_LOSS_HIT, to_ist(bar.timestamp).isoformat(), False, idx
        if tgt_hit:
            return GradedOutcome.TARGET_HIT, to_ist(bar.timestamp).isoformat(), False, idx

    return None, None, False, len(bars)


def _evaluate_triggered_bars(
    direction: Direction,
    bars: list[Candle],
    entry_price: float,
    stop_loss: float,
    target: float,
    *,
    resolve_unresolved: bool = True,
    unresolved_resolution: str = "squared_off_at_squareoff",
    not_triggered_resolution: str = "not_triggered_at_squareoff",
) -> dict[str, Any]:
    """Evaluate bars requiring entry trigger before checking stop/target.

    Fills at the worse of the trigger and the first available price (``bar.open``)
    when the bar opens already beyond the trigger. Conservative rule: if one bar
    touches both stop and target after entry is reached (including on the trigger
    bar), STOP_LOSS_HIT wins.
    """
    triggered = False
    trigger_ts: str | None = None
    fill_price: float | None = None

    for idx, bar in enumerate(bars, start=1):
        bar_ts_iso = to_ist(bar.timestamp).isoformat()
        if not triggered:
            entry_hit = bar.high >= entry_price if direction == Direction.BULLISH else bar.low <= entry_price
            if not entry_hit:
                continue
            opening_fill = (
                max(float(entry_price), float(bar.open))
                if direction == Direction.BULLISH
                else min(float(entry_price), float(bar.open))
            )
            gapped_past_target = (
                opening_fill >= target if direction == Direction.BULLISH else opening_fill <= target
            )
            if gapped_past_target:
                # The reward was gone before any entry was possible: no trade.
                return {
                    "outcome": GradedOutcome.NOT_TRIGGERED,
                    "outcome_timestamp": bar_ts_iso,
                    "fill_price": None,
                    "exit_price": float(bar.close),
                    "triggered": False,
                    "trigger_timestamp": None,
                    "same_candle_conflict": False,
                    "resolution": "gapped_past_target",
                    "bars_evaluated": idx,
                }
            triggered = True
            trigger_ts = bar_ts_iso
            fill_price = opening_fill

        if direction == Direction.BULLISH:
            sl_hit = bar.low <= stop_loss
            tgt_hit = bar.high >= target
        else:
            sl_hit = bar.high >= stop_loss
            tgt_hit = bar.low <= target

        if sl_hit and tgt_hit:
            return {
                "outcome": GradedOutcome.STOP_LOSS_HIT,
                "outcome_timestamp": bar_ts_iso,
                "fill_price": fill_price,
                "exit_price": float(stop_loss),
                "triggered": True,
                "trigger_timestamp": trigger_ts,
                "same_candle_conflict": True,
                "resolution": "conservative_stop_loss",
                "bars_evaluated": idx,
            }
        if sl_hit:
            return {
                "outcome": GradedOutcome.STOP_LOSS_HIT,
                "outcome_timestamp": bar_ts_iso,
                "fill_price": fill_price,
                "exit_price": float(stop_loss),
                "triggered": True,
                "trigger_timestamp": trigger_ts,
                "same_candle_conflict": False,
                "resolution": "chronological",
                "bars_evaluated": idx,
            }
        if tgt_hit:
            return {
                "outcome": GradedOutcome.TARGET_HIT,
                "outcome_timestamp": bar_ts_iso,
                "fill_price": fill_price,
                "exit_price": float(target),
                "triggered": True,
                "trigger_timestamp": trigger_ts,
                "same_candle_conflict": False,
                "resolution": "chronological",
                "bars_evaluated": idx,
            }

    last_bar = bars[-1]
    last_ts_iso = to_ist(last_bar.timestamp).isoformat()
    if not resolve_unresolved:
        return {
            "outcome": None,
            "outcome_timestamp": None,
            "fill_price": fill_price,
            "exit_price": None,
            "triggered": triggered,
            "trigger_timestamp": trigger_ts,
            "same_candle_conflict": False,
            "resolution": "pending",
            "bars_evaluated": len(bars),
        }
    if not triggered:
        return {
            "outcome": GradedOutcome.NOT_TRIGGERED,
            "outcome_timestamp": last_ts_iso,
            "fill_price": None,
            "exit_price": float(last_bar.close),
            "triggered": False,
            "trigger_timestamp": None,
            "same_candle_conflict": False,
            "resolution": not_triggered_resolution,
            "bars_evaluated": len(bars),
        }
    return {
        "outcome": GradedOutcome.EXPIRED,
        "outcome_timestamp": last_ts_iso,
        "fill_price": fill_price,
        "exit_price": float(last_bar.close),
        "triggered": True,
        "trigger_timestamp": trigger_ts,
        "same_candle_conflict": False,
        "resolution": unresolved_resolution,
        "bars_evaluated": len(bars),
    }


def _evaluate_intraday_bars(
    direction: Direction,
    bars: list[Candle],
    entry_price: float,
    stop_loss: float,
    target: float,
) -> dict[str, Any]:
    """Backward-compatible wrapper for intraday 1m evaluation."""
    return _evaluate_triggered_bars(direction, bars, entry_price, stop_loss, target)


def _score_bucket_label(score: int | float) -> str:
    numeric = float(score)
    if numeric.is_integer():
        return f"{int(numeric):+d}"
    return f"{numeric:+.1f}"


def _empty_bucket() -> dict[str, Any]:
    return {
        "signals": 0,
        "triggered": 0,
        "not_triggered": 0,
        "not_sent": 0,
        "wins": 0,
        "losses": 0,
        "expired": 0,
        "_net_r_values": [],
        "_net_pnl_values": [],
    }


def _finalize_bucket(bucket: dict[str, Any]) -> dict[str, Any]:
    wins = bucket["wins"]
    losses = bucket["losses"]
    resolved_wl = wins + losses
    win_rate_pct = (wins / resolved_wl) * 100.0 if resolved_wl > 0 else None
    r_vals: list[float] = bucket["_net_r_values"]
    pnl_vals: list[float] = bucket["_net_pnl_values"]
    return {
        "signals": bucket["signals"],
        "triggered": bucket["triggered"],
        "not_triggered": bucket["not_triggered"],
        "not_sent": bucket["not_sent"],
        "wins": wins,
        "losses": losses,
        "expired": bucket["expired"],
        "win_rate_pct": round(win_rate_pct, 2) if win_rate_pct is not None else None,
        "avg_r": round(sum(r_vals) / len(r_vals), 4) if r_vals else None,
        "total_net_r": round(sum(r_vals), 4),
        "total_net_pnl_inr": round(sum(pnl_vals), 2),
    }


def build_performance_stats(
    signals: Sequence[Signal],
    *,
    market_open: time = time(9, 15),
) -> dict[str, Any]:
    """Aggregate trustworthy intraday performance metrics split by score and 15m bucket.

    Intraday signals without ``alert_sent_at`` (never delivered) are counted under
    ``not_sent`` and excluded from ``signals``, ``triggered``, win rate, and R totals.
    """
    overall = _empty_bucket()
    by_score: dict[str, dict[str, Any]] = {}
    by_time_bucket: dict[str, dict[str, Any]] = {}

    for sig in signals:
        if sig.section != Section.INTRADAY:
            continue
        if sig.status in _SKIP_STATUSES:
            continue

        score_key = _score_bucket_label(sig.score)
        time_key = _align_15m_start(to_ist(sig.timestamp), market_open).strftime("%H:%M")

        score_bucket = by_score.setdefault(score_key, _empty_bucket())
        time_bucket = by_time_bucket.setdefault(time_key, _empty_bucket())

        if sig.alert_sent_at is None:
            for bucket in (overall, score_bucket, time_bucket):
                bucket["not_sent"] += 1
            continue

        grading = sig.metadata.get("grading") if isinstance(sig.metadata.get("grading"), dict) else {}
        outcome = sig.graded_outcome
        net_r = _finite_float(grading.get("net_r"))
        net_pnl = _finite_float(grading.get("net_pnl_inr"))

        for bucket in (overall, score_bucket, time_bucket):
            bucket["signals"] += 1
            if outcome == GradedOutcome.NOT_TRIGGERED:
                bucket["not_triggered"] += 1
            elif outcome == GradedOutcome.TARGET_HIT:
                bucket["triggered"] += 1
                bucket["wins"] += 1
            elif outcome == GradedOutcome.STOP_LOSS_HIT:
                bucket["triggered"] += 1
                bucket["losses"] += 1
            elif outcome == GradedOutcome.EXPIRED:
                bucket["triggered"] += 1
                bucket["expired"] += 1

            if outcome in (GradedOutcome.TARGET_HIT, GradedOutcome.STOP_LOSS_HIT, GradedOutcome.EXPIRED):
                if net_r is not None:
                    bucket["_net_r_values"].append(net_r)
                if net_pnl is not None:
                    bucket["_net_pnl_values"].append(net_pnl)

    return {
        "overall": _finalize_bucket(overall),
        "by_score": {k: _finalize_bucket(by_score[k]) for k in sorted(by_score)},
        "by_time_bucket": {k: _finalize_bucket(by_time_bucket[k]) for k in sorted(by_time_bucket)},
    }


class SignalGrader:
    """Grades Intraday, Swing, and F&O signals idempotently without overwriting final outcomes."""

    def __init__(
        self,
        settings: Settings,
        repository: ScannerRepository,
        *,
        intraday_1m_fetcher: Callable[[Signal, date], Awaitable[list[Candle]]] | None = None,
        daily_candles_fetcher: Callable[[Signal, date, date], Awaitable[list[Candle]]] | None = None,
    ) -> None:
        self._settings = settings
        self._repo = repository
        self._intraday_1m_fetcher = intraday_1m_fetcher
        self._daily_candles_fetcher = daily_candles_fetcher
        self._last_intraday_missing_data: dict[str, int] = {}

    async def grade_intraday_signals(self, trading_date: date) -> dict[str, Any]:
        """Grade delivered Intraday signals from the last N trading days strictly post-alert."""
        retry_start = _subtract_trading_days(trading_date, self._settings.intraday_grading_retry_days)
        ungraded = await self._repo.get_ungraded_signals(Section.INTRADAY, up_to_day=trading_date)
        todays_all = await self._repo.get_signals(trading_date, section=Section.INTRADAY.value)
        already_graded_today = sum(1 for s in todays_all if s.graded_outcome is not None)
        counts = {
            "graded": 0,
            "skipped": already_graded_today,
            "missing_data": 0,
            "not_sent": 0,
            "target_hit": 0,
            "stop_loss_hit": 0,
            "expired": 0,
            "not_triggered": 0,
        }
        slippage_bps = self._settings.intraday_slippage_bps_per_side
        charges_rates = charges_rates_from_settings(self._settings)
        today_missing = 0

        for sig in ungraded:
            if sig.trading_day < retry_start:
                continue
            if sig.graded_outcome is not None or sig.status in _SKIP_STATUSES:
                counts["skipped"] += 1
                continue
            if sig.alert_sent_at is None:
                counts["not_sent"] += 1
                continue
            if sig.stop_loss is None or sig.target_1 is None or self._intraday_1m_fetcher is None:
                counts["missing_data"] += 1
                if sig.trading_day == trading_date:
                    today_missing += 1
                continue

            sig_day = sig.trading_day
            squareoff_dt = datetime.combine(sig_day, self._settings.intraday_squareoff_time, tzinfo=IST)
            try:
                raw_bars = await self._intraday_1m_fetcher(sig, sig_day)
            except (UpstoxAPIError, DataValidationError) as exc:
                logger.warning("Missing 1m candles for grading %s (%s): %s", sig.id, sig_day.isoformat(), exc)
                counts["missing_data"] += 1
                if sig_day == trading_date:
                    today_missing += 1
                continue

            cutoff_ts = to_ist(sig.alert_sent_at)

            # Strict post-alert window up to square-off (e.g. 15:14 bar closes at 15:15:00 IST).
            subsequent = sorted(
                (
                    bar
                    for bar in raw_bars
                    if bar.interval == "1m"
                    and to_ist(bar.timestamp).date() == sig_day
                    and to_ist(bar.timestamp) > cutoff_ts
                    and to_ist(bar.timestamp) < squareoff_dt
                ),
                key=lambda b: b.timestamp,
            )
            if not subsequent:
                counts["missing_data"] += 1
                if sig_day == trading_date:
                    today_missing += 1
                continue

            ev = _evaluate_triggered_bars(
                sig.direction,
                subsequent,
                sig.entry_price,
                sig.stop_loss,
                sig.target_1,
            )
            outcome: GradedOutcome = ev["outcome"]
            exit_price: float = ev["exit_price"]
            fill_price: float | None = ev["fill_price"]
            if ev["triggered"] and fill_price is not None:
                economics = _compute_trade_costs_and_r(
                    sig.direction,
                    sig.entry_price,
                    sig.stop_loss,
                    exit_price,
                    sig.suggested_qty,
                    fill_price=fill_price,
                    slippage_bps_per_side=slippage_bps,
                    charges_rates=charges_rates,
                )
            else:
                economics = {
                    "gross_r": 0.0,
                    "net_r": 0.0,
                    "gross_pnl_inr": 0.0,
                    "slippage_inr": 0.0,
                    "charges_inr": 0.0,
                    "net_pnl_inr": 0.0,
                    "charges_breakdown": None,
                }

            details = {
                "outcome": outcome.value,
                "outcome_timestamp": ev["outcome_timestamp"],
                "cutoff_timestamp": cutoff_ts.isoformat(),
                "cutoff_source": "alert_sent_at",
                "squareoff_time": self._settings.intraday_squareoff_time.strftime("%H:%M"),
                "triggered": ev["triggered"],
                "trigger_timestamp": ev["trigger_timestamp"],
                "entry_price": float(sig.entry_price),
                "fill_price": fill_price,
                "exit_price": exit_price,
                **economics,
                "slippage_bps_per_side": slippage_bps,
                "charges_model": "zerodha_equity_intraday",
                "bar_interval": "1m",
                "same_candle_conflict": ev["same_candle_conflict"],
                "resolution": ev["resolution"],
                "bars_evaluated": ev["bars_evaluated"],
                "graded_at": now_ist().isoformat(),
            }
            updated = await self._repo.update_signal_grade(sig.id, outcome, details)
            if updated:
                counts["graded"] += 1
                counts[outcome.value.lower()] += 1
            else:
                counts["skipped"] += 1

        self._last_intraday_missing_data[trading_date.isoformat()] = today_missing
        return counts

    async def grade_swing_signals(self, trading_date: date) -> dict[str, Any]:
        """Grade ungraded Swing signals requiring entry trigger before checking stop/target."""
        signals = await self._repo.get_ungraded_signals(Section.SWING, up_to_day=trading_date)
        max_sessions = self._settings.swing_max_holding_sessions
        counts = {
            "graded": 0,
            "pending": 0,
            "skipped": 0,
            "missing_data": 0,
            "target_hit": 0,
            "stop_loss_hit": 0,
            "expired": 0,
            "not_triggered": 0,
        }

        for sig in signals:
            if sig.graded_outcome is not None or sig.status in _SKIP_STATUSES:
                counts["skipped"] += 1
                continue
            if sig.stop_loss is None or sig.target_1 is None or self._daily_candles_fetcher is None:
                counts["missing_data"] += 1
                continue

            start_date = sig.trading_day + timedelta(days=1)
            if start_date > trading_date:
                counts["pending"] += 1
                continue

            try:
                raw_bars = await self._daily_candles_fetcher(sig, start_date, trading_date)
            except (UpstoxAPIError, DataValidationError) as exc:
                logger.warning("Missing daily candles for swing grading %s: %s", sig.id, exc)
                counts["missing_data"] += 1
                continue

            subsequent = sorted(
                (bar for bar in raw_bars if to_ist(bar.timestamp).date() > sig.trading_day),
                key=lambda b: b.timestamp,
            )[:max_sessions]

            if not subsequent:
                counts["missing_data"] += 1
                continue

            ev = _evaluate_triggered_bars(
                sig.direction,
                subsequent,
                sig.entry_price,
                sig.stop_loss,
                sig.target_1,
                resolve_unresolved=len(subsequent) >= max_sessions,
                unresolved_resolution="expired_after_horizon",
                not_triggered_resolution="not_triggered_after_horizon",
            )
            outcome: GradedOutcome | None = ev["outcome"]
            if outcome is None:
                counts["pending"] += 1
                continue

            details = {
                "outcome": outcome.value,
                "outcome_timestamp": ev["outcome_timestamp"],
                "triggered": ev["triggered"],
                "trigger_timestamp": ev["trigger_timestamp"],
                "entry_price": float(sig.entry_price),
                "fill_price": ev["fill_price"],
                "exit_price": ev["exit_price"],
                "bar_interval": "1d",
                "same_candle_conflict": ev["same_candle_conflict"],
                "resolution": ev["resolution"],
                "sessions_evaluated": ev["bars_evaluated"],
                "max_holding_sessions": max_sessions,
                "graded_at": now_ist().isoformat(),
            }
            updated = await self._repo.update_signal_grade(sig.id, outcome, details)
            if updated:
                counts["graded"] += 1
                counts[outcome.value.lower()] += 1
            else:
                counts["skipped"] += 1

        return counts

    async def grade_fno_signals(self, trading_date: date) -> dict[str, Any]:
        """Grade F&O underlying directional thesis only (never infers option basket profit)."""
        signals = await self._repo.get_ungraded_signals(Section.FNO, up_to_day=trading_date)
        counts = {
            "graded": 0,
            "pending": 0,
            "skipped": 0,
            "missing_data": 0,
            "target_hit": 0,
            "stop_loss_hit": 0,
            "expired": 0,
        }

        for sig in signals:
            if sig.graded_outcome is not None or sig.status in _SKIP_STATUSES:
                counts["skipped"] += 1
                continue

            meta = sig.metadata
            expiry_raw = meta.get("expiry")
            expiry_date = date.fromisoformat(str(expiry_raw)) if expiry_raw else None
            underlying_sl = meta.get("underlying_invalidation", sig.stop_loss)
            underlying_tgt = meta.get("underlying_target", sig.target_1)

            outcome: GradedOutcome | None = None
            outcome_ts: str | None = None
            same_candle = False
            evaluated = 0

            if (
                underlying_sl is not None
                and underlying_tgt is not None
                and self._daily_candles_fetcher is not None
                and trading_date >= sig.trading_day
            ):
                try:
                    raw_bars = await self._daily_candles_fetcher(sig, sig.trading_day, trading_date)
                except (UpstoxAPIError, DataValidationError) as exc:
                    logger.warning("Missing underlying candles for F&O grading %s: %s", sig.id, exc)
                    counts["missing_data"] += 1
                    continue

                subsequent = sorted(
                    (bar for bar in raw_bars if to_ist(bar.timestamp) > to_ist(sig.timestamp)),
                    key=lambda b: b.timestamp,
                )
                outcome, outcome_ts, same_candle, evaluated = _evaluate_bars_conservative(
                    sig.direction, subsequent, float(underlying_sl), float(underlying_tgt)
                )

            if outcome is None:
                if expiry_date is not None and trading_date >= expiry_date:
                    outcome = GradedOutcome.EXPIRED
                    outcome_ts = now_ist().isoformat()
                else:
                    counts["pending"] += 1
                    continue

            details = {
                "outcome": outcome.value,
                "outcome_timestamp": outcome_ts,
                "thesis_scope": "underlying_directional_only",
                "basket_profit_inferred": False,
                "same_candle_conflict": same_candle,
                "expiry": expiry_date.isoformat() if expiry_date else None,
                "bars_evaluated": evaluated,
                "graded_at": now_ist().isoformat(),
            }
            updated = await self._repo.update_signal_grade(sig.id, outcome, details)
            if updated:
                counts["graded"] += 1
                counts[outcome.value.lower()] += 1
            else:
                counts["skipped"] += 1

        return counts

    async def grade_all(self, trading_date: date) -> dict[str, Any]:
        """Run Intraday, Swing, and F&O grading idempotently under job tracking."""
        job_id = await self._repo.start_job(
            "grading",
            f"grading:{trading_date.isoformat()}",
            retry_statuses=("FAILED",),
        )
        intraday = await self.grade_intraday_signals(trading_date)
        swing = await self.grade_swing_signals(trading_date)
        fno = await self.grade_fno_signals(trading_date)

        result = {
            "trading_date": trading_date.isoformat(),
            "intraday": intraday,
            "swing": swing,
            "fno": fno,
            "total_graded": intraday["graded"] + swing["graded"] + fno["graded"],
        }
        if job_id is not None:
            await self._repo.finish_job(job_id, "COMPLETED", result)
        return result

    async def build_rolling_summary(self, end_date: date, *, days: int = 30) -> dict[str, Any]:
        """Build a rolling intraday performance report over the last ``days`` calendar days."""
        start_date = end_date - timedelta(days=max(0, days - 1))
        signals = await self._repo.get_signals_in_range(
            start_date, end_date, section=Section.INTRADAY.value
        )
        stats = build_performance_stats(signals, market_open=self._settings.market_open)
        return {
            "start_day": start_date.isoformat(),
            "end_day": end_date.isoformat(),
            "days": days,
            **stats,
        }

    async def build_daily_summary(self, trading_date: date) -> dict[str, Any]:
        """Build the 15:50 IST summary dictionary including daily and 30-day splits."""
        signals = await self._repo.get_signals(trading_date)
        active_trades = await self._repo.get_active_trades()
        control = await self._repo.get_daily_control(trading_date)
        pnl = await self._repo.get_pnl_breakdown(trading_date)

        intraday_signals = [s for s in signals if s.section == Section.INTRADAY]
        intraday_count = len(intraday_signals)
        swing_count = sum(1 for s in signals if s.section == Section.SWING)
        fno_count = sum(1 for s in signals if s.section == Section.FNO)

        bullish_count = sum(1 for s in signals if s.direction == Direction.BULLISH)
        bearish_count = sum(1 for s in signals if s.direction == Direction.BEARISH)

        target_hit_count = sum(1 for s in signals if s.graded_outcome == GradedOutcome.TARGET_HIT)
        stop_loss_hit_count = sum(1 for s in signals if s.graded_outcome == GradedOutcome.STOP_LOSS_HIT)
        expired_count = sum(1 for s in signals if s.graded_outcome == GradedOutcome.EXPIRED)
        not_triggered_count = sum(1 for s in signals if s.graded_outcome == GradedOutcome.NOT_TRIGGERED)
        ambiguous_count = sum(1 for s in signals if s.graded_outcome == GradedOutcome.AMBIGUOUS)

        taken_count = sum(1 for s in signals if s.status == SignalStatus.TAKEN)
        ignored_count = sum(1 for s in signals if s.status == SignalStatus.IGNORED)

        # Exclude ungraded/NOT_TRIGGERED/EXPIRED from the win-rate denominator.
        resolved_wl = target_hit_count + stop_loss_hit_count
        win_rate_pct: float | None = (
            (target_hit_count / resolved_wl) * 100.0 if resolved_wl > 0 else None
        )

        daily_stats = build_performance_stats(intraday_signals, market_open=self._settings.market_open)
        rolling_30d_stats = await self.build_rolling_summary(trading_date, days=30)
        not_sent_count = sum(
            1 for s in intraday_signals if s.status not in _SKIP_STATUSES and s.alert_sent_at is None
        )
        missing_data_count = self._last_intraday_missing_data.get(trading_date.isoformat(), 0)
        if missing_data_count == 0:
            missing_data_count = sum(
                1
                for s in intraday_signals
                if s.status not in _SKIP_STATUSES
                and s.alert_sent_at is not None
                and s.graded_outcome is None
            )

        win_rate_str = f"{win_rate_pct:.1f}%" if win_rate_pct is not None else "N/A"
        overall_day = daily_stats["overall"]
        avg_r_str = f"{overall_day['avg_r']:+.2f}R" if overall_day["avg_r"] is not None else "N/A"
        missing_part = f" | MissingData={missing_data_count}" if missing_data_count > 0 else ""
        not_sent_part = f" | NotSent={not_sent_count}" if not_sent_count > 0 else ""
        report_text = (
            f"Daily Report ({trading_date.isoformat()} 15:50 IST): "
            f"Intraday={intraday_count}, Swing={swing_count}, F&O={fno_count} | "
            f"Bull={bullish_count}, Bear={bearish_count} | "
            f"TGT={target_hit_count}, SL={stop_loss_hit_count}, EXP={expired_count}, "
            f"NT={not_triggered_count}, AMB={ambiguous_count} | "
            f"WinRate={win_rate_str} | AvgR={avg_r_str} | NetR={overall_day['total_net_r']:+.2f}R"
            f"{missing_part}{not_sent_part} | "
            f"Taken={taken_count}, Ignored={ignored_count} | Active={len(active_trades)}"
        )

        return {
            "trading_day": trading_date.isoformat(),
            "intraday_count": intraday_count,
            "swing_count": swing_count,
            "fno_count": fno_count,
            "bullish_count": bullish_count,
            "bearish_count": bearish_count,
            "target_hit_count": target_hit_count,
            "stop_loss_hit_count": stop_loss_hit_count,
            "expired_count": expired_count,
            "not_triggered_count": not_triggered_count,
            "not_sent_count": not_sent_count,
            "missing_data_count": missing_data_count,
            "ambiguous_count": ambiguous_count,
            "win_rate_pct": win_rate_pct,
            "taken_count": taken_count,
            "ignored_count": ignored_count,
            "active_positions_count": len(active_trades),
            "realized_pnl": pnl["realized_pnl"],
            "unrealized_pnl": pnl["unrealized_pnl"],
            "total_pnl": pnl["combined_pnl"],
            "daily_loss_locked": control["daily_loss_locked"],
            "daily_stats": daily_stats,
            "rolling_30d_stats": rolling_30d_stats,
            "report_text": report_text,
        }
