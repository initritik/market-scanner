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
            await repo.record_signal_alert_sent(s.id, s.timestamp)

        async def fetch_1m(sig: Signal, d: date) -> list[Candle]:
            if sig.id == "i-tgt":
                return [
                    # Pre-signal bar hits SL (MUST BE IGNORED!)
                    _bar_1m(sig.instrument_key, datetime(2026, 12, 21, 9, 30, tzinfo=IST), 100.0, 90.0, 99.0),
                    # Post-signal bar (09:50, within 10m validity) opens at trigger 100 and hits target 110
                    Candle(
                        instrument_key=sig.instrument_key,
                        timestamp=datetime(2026, 12, 21, 9, 50, tzinfo=IST),
                        interval="1m",
                        open=100.0,
                        high=112.0,
                        low=99.0,
                        close=111.0,
                        volume=1000,
                    ),
                ]
            if sig.id == "i-conf":
                return [
                    # Same 1m candle (09:50, within 10m validity) hits BOTH bearish SL (105) and target (90) -> conservative STOP_LOSS_HIT
                    _bar_1m(sig.instrument_key, datetime(2026, 12, 21, 9, 50, tzinfo=IST), 106.0, 89.0, 95.0),
                ]
            return [
                _bar_1m(sig.instrument_key, datetime(2026, 12, 21, 9, 50, tzinfo=IST), 103.0, 98.0, 101.0),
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


@pytest.mark.asyncio
async def test_intraday_alert_cutoff_not_triggered_stop_target_1515_exit_and_30d_splits(
    tmp_path: Path,
) -> None:
    db = Database(tmp_path / "grade_trust.db")
    await db.initialize()
    repo = ScannerRepository(db)
    day = date(2026, 12, 21)
    prev_day = date(2026, 12, 10)
    settings = load_settings(
        {
            "UPSTOX_ACCESS_TOKEN": "tok",
            "UPSTOX_TOKEN_EXPIRES_AT": "2027-01-15T03:30:00+05:30",
            "TELEGRAM_BOT_TOKEN": "123456:ABCDEFGHijklmnopqrstuvwxyz12345",
            "TELEGRAM_CHAT_ID": "999999",
            "INTRADAY_SQUAREOFF_TIME": "15:15",
            "INTRADAY_SLIPPAGE_BPS_PER_SIDE": "5.0",
            "INTRADAY_CHARGES_BPS_ROUND_TRIP": "10.0",
        }
    )
    try:
        # 1. Alert sent at 09:35:15 (second > 10 -> bar at 09:35:00 MUST be ignored; 09:36+ graded).
        s_cutoff = Signal(
            id="s-cutoff",
            timestamp=datetime(2026, 12, 21, 9, 35, 0, tzinfo=IST),
            trading_day=day,
            section=Section.INTRADAY,
            symbol="CUTOFF",
            instrument_key="NSE_EQ|CUTOFF",
            direction=Direction.BULLISH,
            timeframe="1m",
            score=5,
            entry_price=100.0,
            stop_loss=98.0,
            target_1=104.0,
            suggested_qty=100,
        )
        # 2. Never reaches entry (drops to SL without ever hitting 100) -> NOT_TRIGGERED.
        s_nt = Signal(
            id="s-nt",
            timestamp=datetime(2026, 12, 21, 9, 35, 0, tzinfo=IST),
            trading_day=day,
            section=Section.INTRADAY,
            symbol="NOTRIG",
            instrument_key="NSE_EQ|NOTRIG",
            direction=Direction.BULLISH,
            timeframe="1m",
            score=4,
            entry_price=100.0,
            stop_loss=98.0,
            target_1=104.0,
            suggested_qty=100,
        )
        # 3. Stop hit before target (entry on 09:36, SL on 09:37, TGT on 09:38).
        s_sl = Signal(
            id="s-sl",
            timestamp=datetime(2026, 12, 21, 9, 50, 0, tzinfo=IST),
            trading_day=day,
            section=Section.INTRADAY,
            symbol="SLFIRST",
            instrument_key="NSE_EQ|SLFIRST",
            direction=Direction.BULLISH,
            timeframe="1m",
            score=4,
            entry_price=100.0,
            stop_loss=98.0,
            target_1=104.0,
            suggested_qty=100,
        )
        # 4. Target hit before stop.
        s_tgt = Signal(
            id="s-tgt",
            timestamp=datetime(2026, 12, 21, 9, 50, 0, tzinfo=IST),
            trading_day=day,
            section=Section.INTRADAY,
            symbol="TGTFIRST",
            instrument_key="NSE_EQ|TGTFIRST",
            direction=Direction.BULLISH,
            timeframe="1m",
            score=5,
            entry_price=100.0,
            stop_loss=98.0,
            target_1=104.0,
            suggested_qty=100,
        )
        # 5. Same bar touches both SL and target after entry -> conservative STOP_LOSS_HIT.
        s_both = Signal(
            id="s-both",
            timestamp=datetime(2026, 12, 21, 10, 5, 0, tzinfo=IST),
            trading_day=day,
            section=Section.INTRADAY,
            symbol="BOTH",
            instrument_key="NSE_EQ|BOTH",
            direction=Direction.BULLISH,
            timeframe="1m",
            score=5,
            entry_price=100.0,
            stop_loss=98.0,
            target_1=104.0,
            suggested_qty=100,
        )
        # 6. Triggered and still open at 15:15 -> exits at 15:14 close (15:16 target ignored).
        s_exp = Signal(
            id="s-exp",
            timestamp=datetime(2026, 12, 21, 10, 5, 0, tzinfo=IST),
            trading_day=day,
            section=Section.INTRADAY,
            symbol="OPEN1515",
            instrument_key="NSE_EQ|OPEN1515",
            direction=Direction.BULLISH,
            timeframe="1m",
            score=4,
            entry_price=100.0,
            stop_loss=98.0,
            target_1=104.0,
            suggested_qty=100,
        )
        # 7. Historical signal within last 30 days (included in 30d report, excluded from daily).
        s_prev = Signal(
            id="s-prev",
            timestamp=datetime(2026, 12, 10, 9, 35, 0, tzinfo=IST),
            trading_day=prev_day,
            section=Section.INTRADAY,
            symbol="OLDWIN",
            instrument_key="NSE_EQ|OLDWIN",
            direction=Direction.BULLISH,
            timeframe="1m",
            score=5,
            entry_price=100.0,
            stop_loss=98.0,
            target_1=104.0,
            suggested_qty=100,
            graded_outcome=GradedOutcome.TARGET_HIT,
            metadata={"grading": {"net_r": 1.9, "net_pnl_inr": 380.0}},
        )

        for sig in (s_cutoff, s_nt, s_sl, s_tgt, s_both, s_exp, s_prev):
            await repo.insert_signal_if_new(sig)
        await repo.record_signal_alert_sent("s-cutoff", datetime(2026, 12, 21, 9, 35, 15, tzinfo=IST))
        for delivered_sig in (s_nt, s_sl, s_tgt, s_both, s_exp, s_prev):
            await repo.record_signal_alert_sent(delivered_sig.id, delivered_sig.timestamp)
        # Second call must not overwrite first delivery timestamp.
        assert await repo.record_signal_alert_sent("s-cutoff", datetime(2026, 12, 21, 9, 40, 0, tzinfo=IST)) is False

        async def fetch_1m(sig: Signal, d: date) -> list[Candle]:
            k = sig.instrument_key
            if sig.id == "s-cutoff":
                return [
                    # Bar at 09:35:00 overlaps pre-delivery seconds -> MUST be ignored.
                    _bar_1m(k, datetime(2026, 12, 21, 9, 35, tzinfo=IST), 106.0, 100.0, 105.0),
                    # Bar at 09:36:00 stays below entry 100 -> NOT_TRIGGERED at 15:14.
                    _bar_1m(k, datetime(2026, 12, 21, 9, 36, tzinfo=IST), 99.5, 98.5, 99.0),
                    _bar_1m(k, datetime(2026, 12, 21, 15, 14, tzinfo=IST), 99.8, 99.0, 99.5),
                ]
            if sig.id == "s-nt":
                return [
                    _bar_1m(k, datetime(2026, 12, 21, 9, 36, tzinfo=IST), 99.5, 90.0, 95.0),
                    _bar_1m(k, datetime(2026, 12, 21, 15, 14, tzinfo=IST), 99.0, 96.0, 97.5),
                ]
            if sig.id == "s-sl":
                return [
                    Candle(k, datetime(2026, 12, 21, 9, 51, tzinfo=IST), "1m", 100.0, 100.5, 99.5, 100.2, 1000),
                    _bar_1m(k, datetime(2026, 12, 21, 9, 52, tzinfo=IST), 100.0, 97.5, 98.0),
                    _bar_1m(k, datetime(2026, 12, 21, 9, 53, tzinfo=IST), 105.0, 99.0, 104.5),
                ]
            if sig.id == "s-tgt":
                return [
                    Candle(k, datetime(2026, 12, 21, 9, 51, tzinfo=IST), "1m", 100.0, 100.5, 99.5, 100.2, 1000),
                    _bar_1m(k, datetime(2026, 12, 21, 9, 52, tzinfo=IST), 104.5, 100.0, 104.2),
                    _bar_1m(k, datetime(2026, 12, 21, 9, 53, tzinfo=IST), 104.0, 97.0, 97.5),
                ]
            if sig.id == "s-both":
                return [
                    Candle(k, datetime(2026, 12, 21, 10, 6, tzinfo=IST), "1m", 100.0, 100.5, 99.5, 100.2, 1000),
                    _bar_1m(k, datetime(2026, 12, 21, 10, 7, tzinfo=IST), 105.0, 97.0, 101.0),
                ]
            # s-exp: triggers at 10:06, drifts to 101.5 at 15:14, hits target only at 15:16 (ignored).
            return [
                Candle(k, datetime(2026, 12, 21, 10, 6, tzinfo=IST), "1m", 100.0, 100.5, 99.5, 100.2, 1000),
                _bar_1m(k, datetime(2026, 12, 21, 15, 14, tzinfo=IST), 102.0, 100.5, 101.5),
                _bar_1m(k, datetime(2026, 12, 21, 15, 16, tzinfo=IST), 106.0, 101.5, 105.5),
            ]

        grader = SignalGrader(settings, repo, intraday_1m_fetcher=fetch_1m)
        counts = await grader.grade_intraday_signals(day)
        assert counts == {
            "graded": 6,
            "skipped": 0,
            "missing_data": 0,
            "not_sent": 0,
            "target_hit": 1,
            "stop_loss_hit": 2,
            "expired": 1,
            "not_triggered": 2,
        }

        got_cutoff = await repo.get_signal_by_id("s-cutoff")
        assert got_cutoff is not None
        assert got_cutoff.graded_outcome == GradedOutcome.NOT_TRIGGERED
        assert got_cutoff.metadata["grading"]["cutoff_source"] == "alert_sent_at"
        assert got_cutoff.metadata["grading"]["exit_price"] == 99.5
        assert got_cutoff.metadata["grading"]["net_r"] == 0.0
        assert got_cutoff.metadata["grading"]["net_pnl_inr"] == 0.0

        got_nt = await repo.get_signal_by_id("s-nt")
        assert got_nt is not None and got_nt.graded_outcome == GradedOutcome.NOT_TRIGGERED
        assert got_nt.metadata["grading"]["resolution"] == "invalidated_before_entry"
        assert got_nt.metadata["grading"]["exit_price"] == 95.0

        got_sl = await repo.get_signal_by_id("s-sl")
        assert got_sl is not None and got_sl.graded_outcome == GradedOutcome.STOP_LOSS_HIT
        # Gross -200 INR; slippage = (0.05 + 0.049)*100 = 9.90; Zerodha charges = 10.50; net = -220.40
        assert got_sl.metadata["grading"]["gross_pnl_inr"] == pytest.approx(-200.0)
        assert got_sl.metadata["grading"]["slippage_inr"] == pytest.approx(9.9)
        assert got_sl.metadata["grading"]["charges_inr"] == pytest.approx(10.5)
        assert got_sl.metadata["grading"]["charges_model"] == "zerodha_equity_intraday"
        assert got_sl.metadata["grading"]["charges_breakdown"]["brokerage"] == pytest.approx(5.94)
        assert got_sl.metadata["grading"]["net_pnl_inr"] == pytest.approx(-220.4)
        assert got_sl.metadata["grading"]["net_r"] == pytest.approx(-1.102)

        got_tgt = await repo.get_signal_by_id("s-tgt")
        assert got_tgt is not None and got_tgt.graded_outcome == GradedOutcome.TARGET_HIT
        # Gross +400 INR; slippage = (0.05 + 0.052)*100 = 10.20; Zerodha charges = 10.88; net = 378.92
        assert got_tgt.metadata["grading"]["gross_pnl_inr"] == pytest.approx(400.0)
        assert got_tgt.metadata["grading"]["charges_inr"] == pytest.approx(10.88)
        assert got_tgt.metadata["grading"]["net_pnl_inr"] == pytest.approx(378.92)
        assert got_tgt.metadata["grading"]["net_r"] == pytest.approx(1.8946)

        got_both = await repo.get_signal_by_id("s-both")
        assert got_both is not None and got_both.graded_outcome == GradedOutcome.STOP_LOSS_HIT
        assert got_both.metadata["grading"]["same_candle_conflict"] is True

        got_exp = await repo.get_signal_by_id("s-exp")
        assert got_exp is not None and got_exp.graded_outcome == GradedOutcome.EXPIRED
        assert got_exp.metadata["grading"]["exit_price"] == 101.5
        assert got_exp.metadata["grading"]["gross_pnl_inr"] == pytest.approx(150.0)
        assert got_exp.metadata["grading"]["net_pnl_inr"] < 150.0
        assert got_exp.metadata["grading"]["gross_r"] == pytest.approx(0.75)

        summary = await grader.build_daily_summary(day)
        day_ov = summary["daily_stats"]["overall"]
        assert day_ov["signals"] == 6
        assert day_ov["triggered"] == 4
        assert day_ov["not_triggered"] == 2
        assert day_ov["wins"] == 1 and day_ov["losses"] == 2 and day_ov["expired"] == 1
        assert day_ov["win_rate_pct"] == pytest.approx(33.33, abs=0.01)
        assert "+5" in summary["daily_stats"]["by_score"]
        assert "+4" in summary["daily_stats"]["by_score"]
        assert "09:30" in summary["daily_stats"]["by_time_bucket"]
        assert "09:45" in summary["daily_stats"]["by_time_bucket"]
        assert "10:00" in summary["daily_stats"]["by_time_bucket"]

        roll_ov = summary["rolling_30d_stats"]["overall"]
        assert roll_ov["signals"] == 7
        assert roll_ov["triggered"] == 5
        assert roll_ov["wins"] == 2 and roll_ov["losses"] == 2
        assert roll_ov["win_rate_pct"] == pytest.approx(50.0)
        assert roll_ov["sample_too_small"] is True
        assert roll_ov["expectancy_ci_95"] is not None
        assert roll_ov["profit_factor"] is not None
        assert "2026-12" in summary["daily_stats"]["by_month"]
        assert "BULLISH" in summary["daily_stats"]["by_direction"]
    finally:
        await db.close()


@pytest.mark.asyncio
async def test_intraday_first_minute_invalidation_expiry_and_swing_unchanged(tmp_path: Path) -> None:
    from jobs.grading import _evaluate_triggered_bars

    db = Database(tmp_path / "grade_p1.db")
    await db.initialize()
    repo = ScannerRepository(db)
    day = date(2026, 12, 21)
    settings = load_settings(
        {
            "UPSTOX_ACCESS_TOKEN": "tok",
            "UPSTOX_TOKEN_EXPIRES_AT": "2027-01-15T03:30:00+05:30",
            "TELEGRAM_BOT_TOKEN": "123456:ABCDEFGHijklmnopqrstuvwxyz12345",
            "TELEGRAM_CHAT_ID": "999999",
            "INTRADAY_ENTRY_VALID_MINUTES": "10",
        }
    )
    try:
        def _mk(sid: str, sec: int, direction: Direction = Direction.BULLISH) -> Signal:
            return Signal(
                id=sid,
                timestamp=datetime(2026, 12, 21, 9, 35, 0, tzinfo=IST),
                trading_day=day,
                section=Section.INTRADAY,
                symbol=sid.upper(),
                instrument_key=f"NSE_EQ|{sid.upper()}",
                direction=direction,
                timeframe="1m",
                score=5 if direction == Direction.BULLISH else -5,
                entry_price=100.0,
                stop_loss=98.0 if direction == Direction.BULLISH else 102.0,
                target_1=104.0 if direction == Direction.BULLISH else 96.0,
                suggested_qty=100,
            )

        s_inc_10 = _mk("s-inc10", 10)
        s_exc_11 = _mk("s-exc11", 11)
        s_exp10 = Signal(
            id="s-exp10",
            timestamp=datetime(2026, 12, 21, 9, 35, 0, tzinfo=IST),
            trading_day=day,
            section=Section.INTRADAY,
            symbol="S-EXP10",
            instrument_key="NSE_EQ|S-EXP10",
            direction=Direction.BULLISH,
            timeframe="1m",
            score=5,
            entry_price=100.0,
            stop_loss=98.0,
            target_1=104.0,
            suggested_qty=100,
            metadata={"valid_until": "2026-12-21T09:45:00+05:30"},
        )
        s_inv_bear = _mk("s-invbear", 3, Direction.BEARISH)
        s_gap_sl = _mk("s-gapsl", 3)
        s_amb = _mk("s-amb", 3)

        for sig, sec in (
            (s_inc_10, 10),
            (s_exc_11, 11),
            (s_exp10, 3),
            (s_inv_bear, 3),
            (s_gap_sl, 3),
            (s_amb, 3),
        ):
            await repo.insert_signal_if_new(sig)
            await repo.record_signal_alert_sent(sig.id, datetime(2026, 12, 21, 9, 35, sec, tzinfo=IST))

        async def fetch_1m(sig: Signal, d: date) -> list[Candle]:
            k = sig.instrument_key
            if sig.id in ("s-inc10", "s-exc11"):
                return [
                    # Bar 09:35 triggers entry 100 and hits target 104.
                    Candle(k, datetime(2026, 12, 21, 9, 35, tzinfo=IST), "1m", 100.0, 104.5, 99.5, 104.2, 1000),
                    # Bar 09:36 drifts without entry.
                    _bar_1m(k, datetime(2026, 12, 21, 9, 36, tzinfo=IST), 99.5, 98.5, 99.0),
                ]
            if sig.id == "s-exp10":
                # Quiet until 09:45 (10m after effective start 09:35) -> entry_expired before 09:45 triggers.
                return [
                    _bar_1m(k, datetime(2026, 12, 21, 9, 44, tzinfo=IST), 99.8, 98.5, 99.2),
                    Candle(k, datetime(2026, 12, 21, 9, 45, tzinfo=IST), "1m", 100.0, 104.5, 99.5, 104.2, 1000),
                ]
            if sig.id == "s-invbear":
                # Bearish stop 102 hit before entry 100.
                return [
                    _bar_1m(k, datetime(2026, 12, 21, 9, 36, tzinfo=IST), 102.5, 100.5, 101.0),
                    _bar_1m(k, datetime(2026, 12, 21, 9, 37, tzinfo=IST), 100.0, 95.0, 95.5),
                ]
            if sig.id == "s-gapsl":
                # Opens at/below stop (97.5 <= 98.0) before rallying through entry 100 -> invalidated_before_entry.
                return [
                    Candle(k, datetime(2026, 12, 21, 9, 36, tzinfo=IST), "1m", 97.5, 101.0, 97.0, 100.5, 1000),
                ]
            # s-amb: opens between stop and entry (99.0), touches BOTH stop (98.0) and entry (100.0) -> conservative SL!
            return [
                Candle(k, datetime(2026, 12, 21, 9, 36, tzinfo=IST), "1m", 99.0, 100.5, 97.8, 99.5, 1000),
            ]

        grader = SignalGrader(settings, repo, intraday_1m_fetcher=fetch_1m)
        await grader.grade_intraday_signals(day)

        g_inc = await repo.get_signal_by_id("s-inc10")
        assert g_inc is not None and g_inc.graded_outcome == GradedOutcome.NOT_TRIGGERED
        assert g_inc.metadata["grading"]["include_first_minute"] is False
        assert g_inc.metadata["grading"]["grading_version"] == 2

        g_exc = await repo.get_signal_by_id("s-exc11")
        assert g_exc is not None and g_exc.graded_outcome == GradedOutcome.NOT_TRIGGERED
        assert g_exc.metadata["grading"]["include_first_minute"] is False
        assert g_exc.metadata["grading"]["grading_version"] == 2

        g_exp = await repo.get_signal_by_id("s-exp10")
        assert g_exp is not None and g_exp.graded_outcome == GradedOutcome.NOT_TRIGGERED
        assert g_exp.metadata["grading"]["resolution"] == "entry_expired"

        g_inv_b = await repo.get_signal_by_id("s-invbear")
        assert g_inv_b is not None and g_inv_b.graded_outcome == GradedOutcome.NOT_TRIGGERED
        assert g_inv_b.metadata["grading"]["resolution"] == "invalidated_before_entry"

        g_gap = await repo.get_signal_by_id("s-gapsl")
        assert g_gap is not None and g_gap.graded_outcome == GradedOutcome.NOT_TRIGGERED
        assert g_gap.metadata["grading"]["resolution"] == "invalidated_before_entry"

        g_amb = await repo.get_signal_by_id("s-amb")
        assert g_amb is not None and g_amb.graded_outcome == GradedOutcome.STOP_LOSS_HIT

        # Swing grading remains unchanged: dipping below stop before entry on day 1 does NOT invalidate.
        swing_bars = [
            _bar_1d("NSE_EQ|SW", date(2026, 12, 2), 99.0, 90.0, 95.0),
            Candle("NSE_EQ|SW", datetime(2026, 12, 3, 15, 30, tzinfo=IST), "1d", 100.0, 105.0, 99.5, 104.5, 10000),
        ]
        sw_res = _evaluate_triggered_bars(
            Direction.BULLISH,
            swing_bars,
            100.0,
            98.0,
            104.0,
            resolve_unresolved=True,
            unresolved_resolution="expired_after_horizon",
            not_triggered_resolution="not_triggered_after_horizon",
        )
        assert sw_res["outcome"] == GradedOutcome.TARGET_HIT
        assert sw_res["triggered"] is True
    finally:
        await db.close()


@pytest.mark.asyncio
async def test_grading_uses_metadata_valid_until_when_delivery_exceeds_10s(tmp_path: Path) -> None:
    db = Database(tmp_path / "grade_valid_until.db")
    await db.initialize()
    repo = ScannerRepository(db)
    day = date(2026, 12, 21)
    settings = load_settings(
        {
            "UPSTOX_ACCESS_TOKEN": "tok",
            "UPSTOX_TOKEN_EXPIRES_AT": "2027-01-15T03:30:00+05:30",
            "TELEGRAM_BOT_TOKEN": "123456:ABCDEFGHijklmnopqrstuvwxyz12345",
            "TELEGRAM_CHAT_ID": "999999",
            "INTRADAY_ENTRY_VALID_MINUTES": "10",
        }
    )
    try:
        # Alert at 09:35:00 says valid_until = 09:45:00, delivered at 09:35:15 (>10s).
        # Bar 09:45:00 MUST expire (NOT trigger), matching the alert text!
        s_meta = Signal(
            id="s-meta-vu",
            timestamp=datetime(2026, 12, 21, 9, 35, 0, tzinfo=IST),
            trading_day=day,
            section=Section.INTRADAY,
            symbol="METAVU",
            instrument_key="NSE_EQ|METAVU",
            direction=Direction.BULLISH,
            timeframe="1m",
            score=5,
            entry_price=100.0,
            stop_loss=98.0,
            target_1=104.0,
            suggested_qty=100,
            metadata={"valid_until": "2026-12-21T09:45:00+05:30"},
        )
        # Legacy signal without metadata["valid_until"] keeps fallback (effective_start 09:36 + 10m = 09:46).
        s_fallback = Signal(
            id="s-fallback-vu",
            timestamp=datetime(2026, 12, 21, 9, 35, 0, tzinfo=IST),
            trading_day=day,
            section=Section.INTRADAY,
            symbol="FALLBACKVU",
            instrument_key="NSE_EQ|FALLBACKVU",
            direction=Direction.BULLISH,
            timeframe="1m",
            score=5,
            entry_price=100.0,
            stop_loss=98.0,
            target_1=104.0,
            suggested_qty=100,
        )
        for s in (s_meta, s_fallback):
            await repo.insert_signal_if_new(s)
            await repo.record_signal_alert_sent(s.id, datetime(2026, 12, 21, 9, 35, 15, tzinfo=IST))

        async def fetch_1m(sig: Signal, d: date) -> list[Candle]:
            k = sig.instrument_key
            return [
                _bar_1m(k, datetime(2026, 12, 21, 9, 44, tzinfo=IST), 99.8, 98.5, 99.2),
                Candle(k, datetime(2026, 12, 21, 9, 45, tzinfo=IST), "1m", 100.0, 104.5, 99.5, 104.2, 1000),
            ]

        grader = SignalGrader(settings, repo, intraday_1m_fetcher=fetch_1m)
        await grader.grade_intraday_signals(day)

        got_meta = await repo.get_signal_by_id("s-meta-vu")
        assert got_meta is not None
        assert got_meta.graded_outcome == GradedOutcome.NOT_TRIGGERED
        assert got_meta.metadata["grading"]["resolution"] == "entry_expired"
        assert got_meta.metadata["grading"]["entry_valid_until"] == "2026-12-21T09:45:00+05:30"

        got_fb = await repo.get_signal_by_id("s-fallback-vu")
        assert got_fb is not None
        assert got_fb.graded_outcome == GradedOutcome.TARGET_HIT
        assert got_fb.metadata["grading"]["entry_valid_until"] == "2026-12-21T09:46:00+05:30"
    finally:
        await db.close()


@pytest.mark.asyncio
async def test_fno_grading_computes_option_basket_pnl_when_fetcher_supplied(tmp_path: Path) -> None:
    db = Database(tmp_path / "grade_fno_basket.db")
    await db.initialize()
    repo = ScannerRepository(db)
    expiry = date(2026, 12, 29)
    try:
        sig = Signal(
            id="fno-ic-1",
            timestamp=datetime(2026, 12, 29, 10, 0, tzinfo=IST),
            trading_day=expiry,
            section=Section.FNO,
            symbol="BANKNIFTY",
            instrument_key="NSE_INDEX|Nifty Bank",
            direction=Direction.BULLISH,
            timeframe="5m",
            score=1,
            entry_price=63247.85,
            metadata={
                "expiry": expiry.isoformat(),
                "strategy_name": "IRON_CONDOR",
                "legs": [
                    {"instrument_key": "NSE_FO|59953", "instrument_type": "CE", "side": "BUY", "entry_price": 15.65, "quantity": 30},
                    {"instrument_key": "NSE_FO|59928", "instrument_type": "PE", "side": "BUY", "entry_price": 15.60, "quantity": 30},
                    {"instrument_key": "NSE_FO|59947", "instrument_type": "CE", "side": "SELL", "entry_price": 50.35, "quantity": 30},
                    {"instrument_key": "NSE_FO|59934", "instrument_type": "PE", "side": "SELL", "entry_price": 44.00, "quantity": 30},
                ],
            },
        )
        await repo.insert_signal_if_new(sig)

        eod_prices = {
            "NSE_FO|59953": 0.10,
            "NSE_FO|59928": 0.05,
            "NSE_FO|59947": 0.25,
            "NSE_FO|59934": 152.25,
        }

        async def fetch_opt(leg_key: str, d: date) -> list[Candle]:
            return [_bar_1m(leg_key, datetime(2026, 12, 29, 15, 29, tzinfo=IST), eod_prices[leg_key], eod_prices[leg_key], eod_prices[leg_key])]

        grader = SignalGrader(_settings(), repo, option_candles_fetcher=fetch_opt)
        res = await grader.grade_fno_signals(expiry)
        assert res["expired"] == 1
        got = await repo.get_signal_by_id("fno-ic-1")
        assert got is not None
        grading = got.metadata["grading"]
        assert grading["basket_profit_inferred"] is True
        assert grading["basket_pnl_source"] == "option_eod_close"
        assert grading["gross_pnl_inr"] == pytest.approx(-2677.50, abs=0.01)
        assert grading["net_pnl_inr"] < grading["gross_pnl_inr"]
        assert grading["charges_inr"] > 0
        assert grading["exit_prices"]["NSE_FO|59934"] == 152.25
    finally:
        await db.close()


@pytest.mark.asyncio
async def test_grading_second_3_ignores_alert_minute_and_reports_mixed_versions(tmp_path: Path) -> None:
    from jobs.grading import INTRADAY_GRADING_VERSION, build_performance_stats

    db = Database(tmp_path / "grade_versions.db")
    await db.initialize()
    repo = ScannerRepository(db)
    day = date(2026, 12, 21)
    settings = load_settings(
        {
            "UPSTOX_ACCESS_TOKEN": "tok",
            "UPSTOX_TOKEN_EXPIRES_AT": "2027-01-15T03:30:00+05:30",
            "TELEGRAM_BOT_TOKEN": "123456:ABCDEFGHijklmnopqrstuvwxyz12345",
            "TELEGRAM_CHAT_ID": "999999",
            "INTRADAY_ENTRY_VALID_MINUTES": "10",
        }
    )
    try:
        # Sent at second 3: MUST ignore 09:35 bar and keep metadata valid_until=09:45:00 unchanged.
        s_v2 = Signal(
            id="s-v2-sec3",
            timestamp=datetime(2026, 12, 21, 9, 35, 0, tzinfo=IST),
            trading_day=day,
            section=Section.INTRADAY,
            symbol="SEC3",
            instrument_key="NSE_EQ|SEC3",
            direction=Direction.BULLISH,
            timeframe="1m",
            score=5,
            entry_price=100.0,
            stop_loss=98.0,
            target_1=104.0,
            suggested_qty=100,
            metadata={"valid_until": "2026-12-21T09:45:00+05:30"},
        )
        # Legacy already-graded signal with no grading_version (treated as version 1).
        s_v1 = Signal(
            id="s-v1-legacy",
            timestamp=datetime(2026, 12, 21, 9, 40, 0, tzinfo=IST),
            trading_day=day,
            section=Section.INTRADAY,
            symbol="LEGACY",
            instrument_key="NSE_EQ|LEGACY",
            direction=Direction.BULLISH,
            timeframe="1m",
            score=5,
            entry_price=100.0,
            stop_loss=98.0,
            target_1=104.0,
            suggested_qty=100,
            graded_outcome=GradedOutcome.TARGET_HIT,
            metadata={"grading": {"net_r": 1.8, "net_pnl_inr": 360.0}},
        )
        await repo.insert_signal_if_new(s_v2)
        await repo.record_signal_alert_sent(s_v2.id, datetime(2026, 12, 21, 9, 35, 3, tzinfo=IST))
        await repo.insert_signal_if_new(s_v1)
        await repo.record_signal_alert_sent(s_v1.id, datetime(2026, 12, 21, 9, 40, 3, tzinfo=IST))

        async def fetch_1m(sig: Signal, d: date) -> list[Candle]:
            k = sig.instrument_key
            return [
                # 09:35 hits entry+target, MUST be ignored even though alert arrived at second 3.
                Candle(k, datetime(2026, 12, 21, 9, 35, tzinfo=IST), "1m", 100.0, 105.0, 99.5, 104.5, 1000),
                # 09:36..09:44 stay below entry.
                _bar_1m(k, datetime(2026, 12, 21, 9, 36, tzinfo=IST), 99.5, 98.5, 99.0),
                # 09:45 triggers ONLY if valid_until were extended past 09:45 -> MUST expire!
                Candle(k, datetime(2026, 12, 21, 9, 45, tzinfo=IST), "1m", 100.0, 105.0, 99.5, 104.5, 1000),
            ]

        grader = SignalGrader(settings, repo, intraday_1m_fetcher=fetch_1m)
        await grader.grade_intraday_signals(day)

        got_v2 = await repo.get_signal_by_id("s-v2-sec3")
        assert got_v2 is not None
        assert got_v2.graded_outcome == GradedOutcome.NOT_TRIGGERED
        assert got_v2.metadata["grading"]["grading_version"] == INTRADAY_GRADING_VERSION == 2
        assert got_v2.metadata["grading"]["include_first_minute"] is False
        assert got_v2.metadata["grading"]["effective_start_timestamp"] == "2026-12-21T09:36:00+05:30"
        assert got_v2.metadata["grading"]["entry_valid_until"] == "2026-12-21T09:45:00+05:30"
        assert got_v2.metadata["grading"]["resolution"] == "entry_expired"

        # Legacy stored grade is untouched.
        got_v1 = await repo.get_signal_by_id("s-v1-legacy")
        assert got_v1 is not None
        assert "grading_version" not in got_v1.metadata["grading"]

        stats = build_performance_stats([got_v1, got_v2], market_open=settings.market_open)
        assert stats["grading_versions"] == {"1": 1, "2": 1}
        assert stats["mixed_grading_versions"] is True
        assert stats["grading_version_note"] is not None
        assert "v1=1" in stats["grading_version_note"] and "v2=1" in stats["grading_version_note"]

        summary = await grader.build_daily_summary(day)
        assert summary["daily_stats"]["mixed_grading_versions"] is True
        assert "Mixed grading versions" in summary["report_text"]
    finally:
        await db.close()
