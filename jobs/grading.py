"""Automatic post-market signal grading engine and daily summary builder."""

from __future__ import annotations

import logging
from collections.abc import Awaitable, Callable
from datetime import date, timedelta
from typing import Any

from common.clock import now_ist, to_ist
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
from storage.repositories import ScannerRepository

logger = logging.getLogger(__name__)

_SKIP_STATUSES = frozenset({SignalStatus.GAP_INVALIDATED, SignalStatus.INVALIDATED})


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

    async def grade_intraday_signals(self, trading_date: date) -> dict[str, Any]:
        """Grade eligible Intraday signals against subsequent 1-minute candles only."""
        signals = await self._repo.get_signals(trading_date, section=Section.INTRADAY.value)
        counts = {"graded": 0, "skipped": 0, "missing_data": 0, "target_hit": 0, "stop_loss_hit": 0, "expired": 0}

        for sig in signals:
            if sig.graded_outcome is not None or sig.status in _SKIP_STATUSES:
                counts["skipped"] += 1
                continue
            if sig.stop_loss is None or sig.target_1 is None or self._intraday_1m_fetcher is None:
                counts["missing_data"] += 1
                continue

            try:
                raw_bars = await self._intraday_1m_fetcher(sig, trading_date)
            except (UpstoxAPIError, DataValidationError) as exc:
                logger.warning("Missing 1m candles for grading %s: %s", sig.id, exc)
                counts["missing_data"] += 1
                continue

            sig_ts = to_ist(sig.timestamp)
            subsequent = sorted(
                (bar for bar in raw_bars if bar.interval == "1m" and to_ist(bar.timestamp) > sig_ts),
                key=lambda b: b.timestamp,
            )
            if not subsequent:
                counts["missing_data"] += 1
                continue

            outcome, outcome_ts, same_candle, evaluated = _evaluate_bars_conservative(
                sig.direction, subsequent, sig.stop_loss, sig.target_1
            )
            if outcome is None:
                outcome = GradedOutcome.EXPIRED
                outcome_ts = to_ist(subsequent[-1].timestamp).isoformat()

            details = {
                "outcome": outcome.value,
                "outcome_timestamp": outcome_ts,
                "bar_interval": "1m",
                "same_candle_conflict": same_candle,
                "resolution": "conservative_stop_loss" if same_candle else "chronological",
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

    async def grade_swing_signals(self, trading_date: date) -> dict[str, Any]:
        """Grade ungraded Swing signals across their holding horizon (max 15 sessions)."""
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

            outcome, outcome_ts, same_candle, evaluated = _evaluate_bars_conservative(
                sig.direction, subsequent, sig.stop_loss, sig.target_1
            )
            if outcome is None:
                if len(subsequent) < max_sessions:
                    # Keep eligible until 15 trading sessions complete.
                    counts["pending"] += 1
                    continue
                outcome = GradedOutcome.EXPIRED
                outcome_ts = to_ist(subsequent[-1].timestamp).isoformat()

            details = {
                "outcome": outcome.value,
                "outcome_timestamp": outcome_ts,
                "bar_interval": "1d",
                "same_candle_conflict": same_candle,
                "resolution": "conservative_stop_loss" if same_candle else "chronological",
                "sessions_evaluated": evaluated,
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

    async def build_daily_summary(self, trading_date: date) -> dict[str, Any]:
        """Build the 15:50 IST summary dictionary and concise Telegram report text."""
        signals = await self._repo.get_signals(trading_date)
        active_trades = await self._repo.get_active_trades()
        control = await self._repo.get_daily_control(trading_date)
        pnl = await self._repo.get_pnl_breakdown(trading_date)

        intraday_count = sum(1 for s in signals if s.section == Section.INTRADAY)
        swing_count = sum(1 for s in signals if s.section == Section.SWING)
        fno_count = sum(1 for s in signals if s.section == Section.FNO)

        bullish_count = sum(1 for s in signals if s.direction == Direction.BULLISH)
        bearish_count = sum(1 for s in signals if s.direction == Direction.BEARISH)

        target_hit_count = sum(1 for s in signals if s.graded_outcome == GradedOutcome.TARGET_HIT)
        stop_loss_hit_count = sum(1 for s in signals if s.graded_outcome == GradedOutcome.STOP_LOSS_HIT)
        expired_count = sum(1 for s in signals if s.graded_outcome == GradedOutcome.EXPIRED)
        ambiguous_count = sum(1 for s in signals if s.graded_outcome == GradedOutcome.AMBIGUOUS)

        taken_count = sum(1 for s in signals if s.status == SignalStatus.TAKEN)
        ignored_count = sum(1 for s in signals if s.status == SignalStatus.IGNORED)

        # Exclude ungraded/non-resolved signals from the win-rate denominator.
        resolved_wl = target_hit_count + stop_loss_hit_count
        win_rate_pct: float | None = (
            (target_hit_count / resolved_wl) * 100.0 if resolved_wl > 0 else None
        )

        win_rate_str = f"{win_rate_pct:.1f}%" if win_rate_pct is not None else "N/A"
        report_text = (
            f"Daily Report ({trading_date.isoformat()} 15:50 IST): "
            f"Intraday={intraday_count}, Swing={swing_count}, F&O={fno_count} | "
            f"Bull={bullish_count}, Bear={bearish_count} | "
            f"TGT={target_hit_count}, SL={stop_loss_hit_count}, EXP={expired_count}, AMB={ambiguous_count} | "
            f"WinRate={win_rate_str} | Taken={taken_count}, Ignored={ignored_count} | "
            f"Active={len(active_trades)}"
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
            "ambiguous_count": ambiguous_count,
            "win_rate_pct": win_rate_pct,
            "taken_count": taken_count,
            "ignored_count": ignored_count,
            "active_positions_count": len(active_trades),
            "realized_pnl": pnl["realized_pnl"],
            "unrealized_pnl": pnl["unrealized_pnl"],
            "total_pnl": pnl["combined_pnl"],
            "daily_loss_locked": control["daily_loss_locked"],
            "report_text": report_text,
        }
