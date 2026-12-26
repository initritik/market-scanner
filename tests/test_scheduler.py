"""Tests for ScannerScheduler triggers, guards, F&O polling loop, and shutdown."""

from __future__ import annotations

import asyncio
from datetime import date, datetime
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock
from zoneinfo import ZoneInfo

import pytest

from common.clock import IST
from common.models import ActiveTrade, Candle, Direction, Section
from config import Settings, load_settings
from jobs.grading import SignalGrader
from jobs.scheduler import ScannerScheduler
from storage.db import Database
from storage.repositories import ScannerRepository


def _settings() -> Settings:
    return load_settings(
        {
            "UPSTOX_ACCESS_TOKEN": "tok",
            "UPSTOX_TOKEN_EXPIRES_AT": "2027-01-15T03:30:00+05:30",
            "TELEGRAM_BOT_TOKEN": "123456:ABCDEFGHijklmnopqrstuvwxyz12345",
            "TELEGRAM_CHAT_ID": "999999",
            "FNO_POLL_INTERVAL_SECONDS": "300",
        }
    )


@pytest.mark.asyncio
async def test_scheduler_registers_all_ist_mon_fri_jobs(tmp_path: Path) -> None:
    db = Database(tmp_path / "sched_cfg.db")
    await db.initialize()
    repo = ScannerRepository(db)
    scheduler = ScannerScheduler(_settings(), db, repo)
    try:
        scheduler.configure()
        jobs = {job.id: job for job in scheduler._scheduler.get_jobs()}
        expected = {
            "PREMARKET_INGESTION": (8, 45),
            "FNO_BAN_RETRY_0900": (9, 0),
            "START_WEBSOCKET_STREAM": (9, 10),
            "FNO_BAN_RETRY_0910": (9, 10),
            "READINESS_CHECK": (9, 12),
            "FNO_CONTRACT_WARMUP": (9, 14),
            "START_FNO_POLLING": (9, 20),
            "SWING_GAP_INVALIDATION": (9, 25),
            "MIS_SQUAREOFF_REMINDER": (15, 5),
            "STOP_MARKET_STREAM": (15, 30),
            "SWING_EOD_SCAN": (15, 45),
            "DAILY_SIGNAL_GRADING_AND_REPORT": (15, 50),
            "DAILY_DATABASE_BACKUP": (15, 55),
            "FINAL_DATABASE_CHECKPOINT": (16, 25),
        }
        assert set(jobs.keys()) == set(expected.keys()) | {"TOP_OPPORTUNITIES_DIGEST"}

        for job_id, (hh, mm) in expected.items():
            job = jobs[job_id]
            assert job.max_instances == 1
            assert job.coalesce is True
            assert job.misfire_grace_time == 120
            assert job.trigger.timezone == ZoneInfo("Asia/Kolkata")
            fields = {f.name: str(f) for f in job.trigger.fields}
            assert fields["day_of_week"] == "mon-fri"
            assert fields["hour"] == str(hh)
            assert fields["minute"] == str(mm)

        top_job = jobs["TOP_OPPORTUNITIES_DIGEST"]
        assert top_job.max_instances == 1
        assert top_job.coalesce is True
        assert top_job.trigger.timezone == ZoneInfo("Asia/Kolkata")
        top_fields = {f.name: str(f) for f in top_job.trigger.fields}
        assert top_fields["day_of_week"] == "mon-fri"
        assert top_fields["hour"] == "9-14"
        assert top_fields["minute"] == "0,15,30,45"
    finally:
        await scheduler.shutdown()
        await db.close()


@pytest.mark.asyncio
async def test_guards_idempotency_holidays_and_exception_isolation(tmp_path: Path) -> None:
    db = Database(tmp_path / "sched_guards.db")
    await db.initialize()
    repo = ScannerRepository(db)
    calls: list[str] = []
    now_ref = [datetime(2026, 12, 21, 9, 15, tzinfo=IST)]  # Monday

    async def is_holiday(day: date) -> bool:
        return day == date(2026, 12, 22)

    async def failing_job() -> None:
        calls.append("fail")
        raise RuntimeError("boom")

    async def ok_job() -> str:
        calls.append("ok")
        return "done"

    scheduler = ScannerScheduler(
        _settings(),
        db,
        repo,
        holiday_checker=is_holiday,
        clock=lambda: now_ref[0],
    )
    try:
        # Exception isolated and recorded as FAILED
        assert await scheduler.run_job_with_guard("JOB_A", failing_job) is None
        # Subsequent job still executes
        assert await scheduler.run_job_with_guard("JOB_B", ok_job) == "done"
        # Duplicate run key prevented
        assert await scheduler.run_job_with_guard("JOB_B", ok_job) is None
        assert calls == ["fail", "ok"]

        # NSE holiday skips market jobs
        now_ref[0] = datetime(2026, 12, 22, 9, 15, tzinfo=IST)
        assert await scheduler.run_job_with_guard("JOB_HOL", ok_job, check_holiday=True) is None
        assert calls == ["fail", "ok"]
    finally:
        await scheduler.shutdown()
        await db.close()


@pytest.mark.asyncio
async def test_squareoff_grading_intraday_event_and_fno_auto_stop(tmp_path: Path) -> None:
    db = Database(tmp_path / "sched_run.db")
    await db.initialize()
    repo = ScannerRepository(db)
    settings = _settings()
    trading_dt = [datetime(2026, 12, 21, 9, 20, tzinfo=IST)]
    bot = SimpleNamespace(
        send_squareoff_reminder=AsyncMock(),
        send_daily_summary=AsyncMock(),
    )
    intraday_seen: list[Candle] = []
    fno_calls = 0

    async def handle_15m(candle: Candle):
        intraday_seen.append(candle)
        return None

    async def fno_poll():
        nonlocal fno_calls
        fno_calls += 1
        # Advance simulated clock past 15:00 after first cycle so loop stops automatically
        trading_dt[0] = datetime(2026, 12, 21, 15, 0, tzinfo=IST)
        return []

    async def instant_sleep(delay: float) -> None:
        await asyncio.sleep(0)

    grader = SignalGrader(settings, repo)
    scheduler = ScannerScheduler(
        settings,
        db,
        repo,
        fno_poll_job=fno_poll,
        intraday_candle_handler=handle_15m,
        grader=grader,
        telegram_bot=bot,  # type: ignore[arg-type]
        clock=lambda: trading_dt[0],
        sleep=instant_sleep,
    )
    try:
        scheduler.start()

        # Intraday event dispatch accepts 1m bars whose alert time (ts + 1m) is in 09:31-14:45
        bar_15m = Candle("NSE_EQ|X", datetime(2026, 12, 21, 9, 45, tzinfo=IST), "15m", 10, 11, 9, 10, 100)
        bar_early = Candle("NSE_EQ|X", datetime(2026, 12, 21, 9, 29, tzinfo=IST), "1m", 10, 11, 9, 10, 100)  # alert 09:30
        bar_late = Candle("NSE_EQ|X", datetime(2026, 12, 21, 14, 45, tzinfo=IST), "1m", 10, 11, 9, 10, 100)  # alert 14:46
        bar_ok = Candle("NSE_EQ|X", datetime(2026, 12, 21, 9, 34, tzinfo=IST), "1m", 10, 11, 9, 10, 100)     # alert 09:35
        await scheduler.on_completed_candle(bar_15m)
        await scheduler.on_completed_candle(bar_early)
        await scheduler.on_completed_candle(bar_late)
        await scheduler.on_completed_candle(bar_ok)
        assert intraday_seen == [bar_ok]

        # Seed open Intraday + F&O + Swing trades; reminder sends ONLY Intraday + F&O
        for tid, sec, prod in (
            ("t-intra", Section.INTRADAY, "MIS"),
            ("t-fno", Section.FNO, "NRML"),
            ("t-swing", Section.SWING, "CNC"),
        ):
            await repo.create_active_trade(
                ActiveTrade(
                    id=tid,
                    signal_id=None,
                    section=sec,
                    symbol="HDFCBANK",
                    instrument_key="NSE_EQ|HDFCBANK",
                    direction=Direction.BULLISH,
                    product=prod,
                    entry_price=1700.0,
                    quantity=10,
                )
            )
        await scheduler._run_squareoff_reminder()
        sent_trades = bot.send_squareoff_reminder.call_args.args[0]
        assert {t.id for t in sent_trades} == {"t-intra", "t-fno"}

        # F&O polling starts and stops automatically at 15:00
        await scheduler._run_start_fno_polling()
        await asyncio.sleep(0.05)
        assert fno_calls == 1
        assert scheduler._fno_poll_task is not None and scheduler._fno_poll_task.done()

        # 15:50 grading and report
        await scheduler._run_daily_grading_and_report()
        bot.send_daily_summary.assert_awaited_once()

        # 16:25 final WAL checkpoint
        await scheduler._run_final_checkpoint()
    finally:
        await scheduler.shutdown()
        await db.close()


@pytest.mark.asyncio
async def test_top_opportunities_digest_window_gating(tmp_path: Path) -> None:
    db = Database(tmp_path / "sched_top.db")
    await db.initialize()
    repo = ScannerRepository(db)
    now_ref = [datetime(2026, 12, 21, 9, 30, tzinfo=IST)]
    ran_times: list[str] = []

    async def top_job() -> None:
        ran_times.append(now_ref[0].strftime("%H:%M"))

    scheduler = ScannerScheduler(
        _settings(),
        db,
        repo,
        top_opportunities_job=top_job,
        clock=lambda: now_ref[0],
    )
    try:
        for hh, mm in ((9, 30), (9, 45), (11, 30), (11, 45), (13, 30), (13, 45), (14, 45), (15, 0)):
            now_ref[0] = datetime(2026, 12, 21, hh, mm, tzinfo=IST)
            await scheduler._run_top_opportunities()
        # 09:30 (<09:31), 11:45 & 13:30 (midday pause), 15:00 (>14:45) are skipped; 11:30 runs for 11:15..11:29.
        assert ran_times == ["09:45", "11:30", "13:45", "14:45"]
    finally:
        await scheduler.shutdown()
        await db.close()


@pytest.mark.asyncio
async def test_fno_sweep_interval_measured_from_cycle_start_and_candle_window(tmp_path: Path) -> None:
    db = Database(tmp_path / "sched_fno_cadence.db")
    await db.initialize()
    repo = ScannerRepository(db)
    now_ref = [datetime(2026, 12, 21, 9, 20, tzinfo=IST)]
    sleeps: list[float] = []
    cycles = 0
    fno_seen: list[datetime] = []

    async def fake_poll():
        nonlocal cycles
        cycles += 1
        if cycles == 1:
            # First sweep takes 220s -> should sleep only 80s (300 - 220), NOT 300s!
            now_ref[0] += timedelta(seconds=220)
        elif cycles == 2:
            # Second sweep takes 310s >= 300s -> should sleep 0s (no extra sleep call!).
            now_ref[0] += timedelta(seconds=310)
        else:
            now_ref[0] = datetime(2026, 12, 21, 15, 0, tzinfo=IST)
        return []

    async def rec_sleep(delay: float) -> None:
        sleeps.append(delay)
        now_ref[0] += timedelta(seconds=delay)

    async def on_fno_candle(bar: Candle) -> None:
        fno_seen.append(bar.timestamp)

    from datetime import timedelta

    scheduler = ScannerScheduler(
        _settings(),
        db,
        repo,
        fno_poll_job=fake_poll,
        fno_candle_handler=on_fno_candle,
        clock=lambda: now_ref[0],
        sleep=rec_sleep,
    )
    try:
        await scheduler._fno_polling_loop()
        assert sleeps == [pytest.approx(80.0)]

        # F&O candle handler runs during full 09:20-15:00 IST (incl. midday 12:15), skips 09:18 and 15:01.
        for hh, mm in ((9, 18), (9, 19), (12, 15), (14, 59), (15, 0)):
            await scheduler.on_completed_candle(
                Candle("NSE_INDEX|Nifty 50", datetime(2026, 12, 21, hh, mm, tzinfo=IST), "1m", 24000, 24010, 23990, 24005, 0)
            )
        # alert_time = ts + 1m -> 09:20, 12:16, 15:00 are inside [09:20, 15:00]; 09:19 and 15:01 excluded.
        assert [(t.hour, t.minute) for t in fno_seen] == [(9, 19), (12, 15), (14, 59)]
    finally:
        await scheduler.shutdown()
        await db.close()
