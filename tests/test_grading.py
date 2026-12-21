"""Tests for SignalGrader across Intraday, Swing, F&O, and daily summaries."""

from __future__ import annotations

from datetime import date, datetime, timedelta
from pathlib import Path

import pytest

from common.clock import IST
from common.models import (
    Candle,
    Direction,
    GradedOutcome,
    Section,
    Signal,
    SignalStatus,
)
from config import Settings, load_settings
from jobs.grading import SignalGrader
from storage.db import Database
from storage.repositories import ScannerRepository


def _settings() -> Settings:
    return load_settings(
        {
            "UPSTOX_ACCESS_TOKEN": "tok",
            "UPSTOX_TOKEN_EXPIRES_AT": "2027-01-15T03:30:00+05:30",
            "TELEGRAM_BOT_TOKEN": "123456:ABCDEFGHijklmnopqrstuvwxyz12345",
            "TELEGRAM_CHAT_ID": "999999",
        }
    )


def _bar_1m(key: str, ts: datetime, high: float, low: float, close: float) -> Candle:
    return Candle(
        instrument_key=key,
        timestamp=ts,
        interval="1m",
        open=close,
        high=max(high, close),
        low=min(low, close),
        close=close,
        volume=1000,
    )


def _bar_1d(key: str, day: date, high: float, low: float, close: float) -> Candle:
    return Candle(
        instrument_key=key,
        timestamp=datetime(day.year, day.month, day.day, 15, 30, tzinfo=IST),
        interval="1d",
        open=close,
        high=max(high, close),
        low=min(low, close),
        close=close,
        volume=10_000,
    )


@pytest.mark.asyncio
async def test_intraday_grading_ignores_pre_signal_bars_and_uses_conservative_sl(tmp_path: Path) -> None:
    db = Database(tmp_path / "grade_intra.db")
    await db.initialize()
    repo = ScannerRepository(db)
    day = date(2026, 12, 21)
    try:
        # Bullish signal at 09:45: entry 100, SL 95, T1 110
        s_tgt = Signal(
            id="i-tgt",
            timestamp=datetime(2026, 12, 21, 9, 45, tzinfo=IST),
            trading_day=day,
            section=Section.INTRADAY,
            symbol="ALPHA",
            instrument_key="NSE_EQ|ALPHA",
            direction=Direction.BULLISH,
            timeframe="15m",
            score=5,
            entry_price=100.0,
            stop_loss=95.0,
            target_1=110.0,
            status=SignalStatus.TAKEN,
        )
        # Bearish signal with same-candle SL + target touch
        s_conflict = Signal(
            id="i-conf",
            timestamp=datetime(2026, 12, 21, 9, 45, tzinfo=IST),
            trading_day=day,
            section=Section.INTRADAY,
            symbol="BETA",
            instrument_key="NSE_EQ|BETA",
            direction=Direction.BEARISH,
            timeframe="15m",
            score=-4,
            entry_price=100.0,
            stop_loss=105.0,
            target_1=90.0,
            status=SignalStatus.IGNORED,
        )
        # Signal with neither hit -> EXPIRED
        s_exp = Signal(
            id="i-exp",
            timestamp=datetime(2026, 12, 21, 9, 45, tzinfo=IST),
            trading_day=day,
            section=Section.INTRADAY,
            symbol="GAMMA",
            instrument_key="NSE_EQ|GAMMA",
            direction=Direction.BULLISH,
            timeframe="15m",
            score=4,
            entry_price=100.0,
            stop_loss=95.0,
            target_1=110.0,
        )
        for s in (s_tgt, s_conflict, s_exp):
            await repo.insert_signal_if_new(s)

        async def fetch_1m(sig: Signal, d: date) -> list[Candle]:
            if sig.id == "i-tgt":
                return [
                    # Pre-signal bar hits SL (MUST BE IGNORED!)
                    _bar_1m(sig.instrument_key, datetime(2026, 12, 21, 9, 30, tzinfo=IST), 100.0, 90.0, 99.0),
                    # Post-signal bar hits target
                    _bar_1m(sig.instrument_key, datetime(2026, 12, 21, 10, 0, tzinfo=IST), 112.0, 99.0, 111.0),
                ]
            if sig.id == "i-conf":
                return [
                    # Same 1m candle hits BOTH bearish SL (105) and target (90) -> conservative STOP_LOSS_HIT
                    _bar_1m(sig.instrument_key, datetime(2026, 12, 21, 10, 0, tzinfo=IST), 106.0, 89.0, 95.0),
                ]
            return [
                _bar_1m(sig.instrument_key, datetime(2026, 12, 21, 10, 0, tzinfo=IST), 103.0, 98.0, 101.0),
            ]

        grader = SignalGrader(_settings(), repo, intraday_1m_fetcher=fetch_1m)
        res = await grader.grade_intraday_signals(day)
        assert res["target_hit"] == 1
        assert res["stop_loss_hit"] == 1
        assert res["expired"] == 1

        got_tgt = await repo.get_signal_by_id("i-tgt")
        assert got_tgt.graded_outcome == GradedOutcome.TARGET_HIT
        assert got_tgt.metadata["grading"]["outcome_timestamp"] is not None

        got_conf = await repo.get_signal_by_id("i-conf")
        assert got_conf.graded_outcome == GradedOutcome.STOP_LOSS_HIT
        assert got_conf.metadata["grading"]["same_candle_conflict"] is True

        # Repeated grading must NEVER overwrite finalized outcomes
        async def reversed_fetch(sig: Signal, d: date) -> list[Candle]:
            return [_bar_1m(sig.instrument_key, datetime(2026, 12, 21, 10, 5, tzinfo=IST), 90.0, 80.0, 85.0)]

        grader_again = SignalGrader(_settings(), repo, intraday_1m_fetcher=reversed_fetch)
        res2 = await grader_again.grade_intraday_signals(day)
        assert res2["graded"] == 0 and res2["skipped"] == 3
        assert (await repo.get_signal_by_id("i-tgt")).graded_outcome == GradedOutcome.TARGET_HIT

        # Daily summary excludes EXPIRED from win-rate denominator (1 / (1 + 1) = 50%)
        summary = await grader.build_daily_summary(day)
        assert summary["intraday_count"] == 3
        assert summary["target_hit_count"] == 1
        assert summary["stop_loss_hit_count"] == 1
        assert summary["expired_count"] == 1
        assert summary["taken_count"] == 1
        assert summary["ignored_count"] == 1
        assert summary["win_rate_pct"] == pytest.approx(50.0)
        assert "15:50 IST" in summary["report_text"]
    finally:
        await db.close()


@pytest.mark.asyncio
async def test_swing_horizon_delayed_hit_expiry_and_fno_thesis_only(tmp_path: Path) -> None:
    db = Database(tmp_path / "grade_swing_fno.db")
    await db.initialize()
    repo = ScannerRepository(db)
    sig_day = date(2026, 12, 1)
    try:
        sw_hit = Signal(
            id="sw-hit",
            timestamp=datetime(2026, 12, 1, 15, 45, tzinfo=IST),
            trading_day=sig_day,
            section=Section.SWING,
            symbol="DELHIT",
            instrument_key="NSE_EQ|DELHIT",
            direction=Direction.BULLISH,
            timeframe="1d",
            score=5,
            entry_price=200.0,
            stop_loss=190.0,
            target_1=220.0,
        )
        sw_exp = Signal(
            id="sw-exp",
            timestamp=datetime(2026, 12, 1, 15, 45, tzinfo=IST),
            trading_day=sig_day,
            section=Section.SWING,
            symbol="FLATCO",
            instrument_key="NSE_EQ|FLATCO",
            direction=Direction.BULLISH,
            timeframe="1d",
            score=4,
            entry_price=200.0,
            stop_loss=190.0,
            target_1=220.0,
        )
        fno_sig = Signal(
            id="fno-1",
            timestamp=datetime(2026, 12, 1, 10, 30, tzinfo=IST),
            trading_day=sig_day,
            section=Section.FNO,
            symbol="NIFTY",
            instrument_key="NSE_INDEX|Nifty 50",
            direction=Direction.BULLISH,
            timeframe="5m",
            score=1,
            entry_price=24000.0,
            metadata={"expiry": "2026-12-10"},
        )
        for s in (sw_hit, sw_exp, fno_sig):
            await repo.insert_signal_if_new(s)

        async def fetch_daily(sig: Signal, start: date, end: date) -> list[Candle]:
            bars: list[Candle] = []
            cursor = start
            while cursor <= end:
                if sig.id == "sw-hit" and cursor == sig_day + timedelta(days=3):
                    bars.append(_bar_1d(sig.instrument_key, cursor, 225.0, 200.0, 222.0))
                else:
                    bars.append(_bar_1d(sig.instrument_key, cursor, 205.0, 195.0, 200.0))
                cursor += timedelta(days=1)
            return bars

        grader = SignalGrader(_settings(), repo, daily_candles_fetcher=fetch_daily)

        # After 5 sessions: sw-hit hits target, sw-exp remains pending (< 15), fno-1 not expired yet
        early = await grader.grade_all(sig_day + timedelta(days=5))
        assert early["swing"]["target_hit"] == 1
        assert early["swing"]["pending"] == 1
        assert early["fno"]["pending"] == 1
        assert (await repo.get_signal_by_id("sw-exp")).graded_outcome is None

        # After 15 sessions: sw-exp expires, fno-1 expires on/after contract expiry without inferring basket profit
        later = await grader.grade_all(sig_day + timedelta(days=15))
        assert later["swing"]["expired"] == 1
        assert later["fno"]["expired"] == 1
        fno_after = await repo.get_signal_by_id("fno-1")
        assert fno_after.graded_outcome == GradedOutcome.EXPIRED
        assert fno_after.metadata["grading"]["basket_profit_inferred"] is False
    finally:
        await db.close()
