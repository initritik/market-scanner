"""End-to-end startup and mid-day recovery tests through build_application()."""

from __future__ import annotations

import asyncio
import json
import time as time_mod
from datetime import date, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock

import pytest

import main
from common.clock import IST
from common.models import (
    ActiveTrade,
    Candle,
    Direction,
    Instrument,
    OptionLeg,
    Section,
    Signal,
    SignalStatus,
    TradeStatus,
)
from config import load_settings
from main import ApplicationContext, build_application

_MONDAY = date(2026, 12, 21)
_SATURDAY = date(2026, 12, 26)


def _settings(tmp_path: Path, *, min_interval: str = "0.05") -> Any:
    return load_settings(
        {
            "UPSTOX_ACCESS_TOKEN": "tok-recovery",
            "UPSTOX_TOKEN_EXPIRES_AT": "2027-02-01T03:30:00+05:30",
            "TELEGRAM_BOT_TOKEN": "123456:ABCDEFGHijklmnopqrstuvwxyz12345",
            "TELEGRAM_CHAT_ID": "999999",
            "DATABASE_PATH": str(tmp_path / "storage" / "recovery.db"),
            "LOG_PATH": str(tmp_path / "logs" / "recovery.log"),
            "UPSTOX_MIN_REQUEST_INTERVAL_SECONDS": min_interval,
            "INTRADAY_MIN_STOP_PCT": "0.5",
            "INTRADAY_MAX_CHASE_R": "0.3",
        }
    )


async def _seed_basic_universe(ctx: ApplicationContext, trading_day: date) -> tuple[Instrument, Instrument, Instrument]:
    nifty = Instrument("NSE_INDEX|Nifty 50", "NSE_INDEX", "INDEX", "NSE", "Nifty 50", "Nifty 50")
    bank = Instrument("NSE_INDEX|Nifty Bank", "NSE_INDEX", "INDEX", "NSE", "Nifty Bank", "Nifty Bank")
    eq = Instrument(
        "NSE_EQ|HDFCBANK",
        "NSE_EQ",
        "EQ",
        "NSE",
        "HDFCBANK",
        "HDFCBANK",
        lot_size=1,
        tick_size=0.05,
        sector="Nifty Bank",
        sector_index_key=bank.instrument_key,
    )
    fut = Instrument(
        "NSE_FO|HDFCBANK_FUT",
        "NSE_FO",
        "FUT",
        "NSE",
        "HDFCBANK26DECFUT",
        "HDFCBANK",
        underlying_symbol="HDFCBANK",
        underlying_key=eq.instrument_key,
        expiry_date=date(2026, 12, 31),
        lot_size=550,
        tick_size=0.05,
    )
    await ctx.repository.upsert_instruments([nifty, bank, eq, fut])
    await ctx.repository.save_fno_ban_status(trading_day, fetched_ok=True, banned_symbols=[])
    await ctx.repository.upsert_daily_baseline(
        {"instrument_key": nifty.instrument_key, "trade_date": trading_day, "pdh": 24100.0, "pdl": 23900.0, "pdc": 24000.0, "is_complete": True}
    )
    await ctx.repository.upsert_daily_baseline(
        {"instrument_key": bank.instrument_key, "trade_date": trading_day, "pdh": 52100.0, "pdl": 51900.0, "pdc": 52000.0, "is_complete": True}
    )
    await ctx.repository.upsert_daily_baseline(
        {"instrument_key": eq.instrument_key, "trade_date": trading_day, "pdh": 105.0, "pdl": 98.0, "pdc": 102.0, "is_complete": True}
    )
    await ctx.repository.upsert_intraday_volume_baseline(
        eq.instrument_key, trading_day, {"11:01": 5000.0}, sessions_used=10, is_complete=True
    )
    await ctx.repository.save_futures_oi(
        fut.instrument_key, "HDFCBANK", date(2026, 12, 31), trading_day - timedelta(days=1), 105.0, 100_000
    )
    return nifty, bank, eq


def _attach_fakes(
    ctx: ApplicationContext,
    now_dt: datetime,
    *,
    events: list[str],
    sent_messages: list[str],
    sent_signals: list[str],
) -> tuple[AsyncMock, AsyncMock]:
    ctx.scheduler._clock = lambda: now_dt
    ctx.telegram_bot._clock = lambda: now_dt
    ctx.fno_scanner._clock = lambda: now_dt
    ctx.stream_manager._clock = lambda: now_dt

    async def fake_send_message(**kwargs: Any) -> None:
        sent_messages.append(str(kwargs["text"]))

    ctx.telegram_bot._app = SimpleNamespace(bot=SimpleNamespace(send_message=fake_send_message))  # type: ignore[assignment]
    orig_send_signal = ctx.telegram_bot.send_signal

    async def spy_send_signal(sig: Signal) -> bool:
        delivered = await orig_send_signal(sig)
        if delivered:
            sent_signals.append(sig.id)
        return delivered

    ctx.telegram_bot.send_signal = spy_send_signal  # type: ignore[method-assign]

    async def fake_premarket() -> dict[str, Any]:
        events.append("premarket")
        return {"market_open": True, "token_expired": False}

    async def fake_stream() -> None:
        events.append("stream")

    async def fake_fno() -> list[Signal]:
        events.append("fno")
        return []

    async def fake_gap() -> None:
        events.append("swing_gap")

    async def fake_eod() -> list[Signal]:
        events.append("swing_eod")
        return []

    async def fake_grade_all(day: date) -> dict[str, Any]:
        events.append("grade")
        return {"trading_day": day.isoformat(), "total_graded": 0}

    async def fake_summary(day: date) -> dict[str, Any]:
        events.append("summary")
        return {"trading_day": day.isoformat(), "report_text": "ok"}

    ctx.scheduler._premarket_job = fake_premarket
    ctx.scheduler._start_stream_job = fake_stream
    ctx.scheduler._fno_poll_job = fake_fno
    ctx.scheduler._swing_gap_job = fake_gap
    ctx.scheduler._swing_scan_job = fake_eod
    ctx.grader.grade_all = AsyncMock(side_effect=fake_grade_all)  # type: ignore[method-assign]
    ctx.grader.build_daily_summary = AsyncMock(side_effect=fake_summary)  # type: ignore[method-assign]
    ctx.scheduler._sleep = AsyncMock(side_effect=asyncio.CancelledError)
    return ctx.grader.grade_all, ctx.grader.build_daily_summary  # type: ignore[return-value]


async def _close_ctx(ctx: ApplicationContext) -> None:
    await ctx.scheduler.shutdown()
    await ctx.stream_manager.stop()
    if ctx._stop_workers is not None:
        await ctx._stop_workers()
    await ctx.upstox_client.close()
    await ctx.database.close()


@pytest.mark.asyncio
async def test_recovery_at_0830_and_0900(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    # 08:30: nothing due yet; single Telegram summary sent.
    ctx_early = await build_application(_settings(tmp_path / "t0830"))
    try:
        events: list[str] = []
        msgs: list[str] = []
        sigs: list[str] = []
        _attach_fakes(ctx_early, datetime(2026, 12, 21, 8, 30, tzinfo=IST), events=events, sent_messages=msgs, sent_signals=sigs)
        assert ctx_early.recover_on_startup is not None
        report = await ctx_early.recover_on_startup()
        assert events == []
        assert report["recovered"] == []
        assert len(msgs) == 1
        assert "none due" in msgs[0]
    finally:
        await _close_ctx(ctx_early)

    # 09:00: only premarket runs; stream/F&O/gap/EOD/grading do not.
    ctx_0900 = await build_application(_settings(tmp_path / "t0900"))
    try:
        events = []
        msgs = []
        sigs = []
        _attach_fakes(ctx_0900, datetime(2026, 12, 21, 9, 0, tzinfo=IST), events=events, sent_messages=msgs, sent_signals=sigs)
        assert ctx_0900.recover_on_startup is not None
        report = await ctx_0900.recover_on_startup()
        assert events == ["premarket"]
        assert report["recovered"] == ["PREMARKET_INGESTION"]
        assert len(msgs) == 1
        assert "PREMARKET_INGESTION" in msgs[0]
    finally:
        await _close_ctx(ctx_0900)


@pytest.mark.asyncio
async def test_recovery_at_1100_restores_state_backfills_rate_limited_and_no_stale_breakout_alerts(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    ctx = await build_application(_settings(tmp_path, min_interval="0.05"))
    try:
        now_dt = datetime(2026, 12, 21, 11, 0, 15, tzinfo=IST)
        nifty, bank, eq = await _seed_basic_universe(ctx, _MONDAY)

        # Mark premarket already COMPLETED earlier today -> must NOT run again.
        pm_id = await ctx.repository.start_job("PREMARKET_INGESTION", f"PREMARKET_INGESTION:{_MONDAY.isoformat()}")
        assert pm_id is not None
        await ctx.repository.finish_job(pm_id, "COMPLETED", {"ok": True})
        # Mark stream & F&O COMPLETED from an earlier crashed process -> MUST restart!
        st_id = await ctx.repository.start_job("START_WEBSOCKET_STREAM", f"START_WEBSOCKET_STREAM:{_MONDAY.isoformat()}")
        assert st_id is not None
        await ctx.repository.finish_job(st_id, "COMPLETED", {"ok": True})
        fno_id = await ctx.repository.start_job("START_FNO_POLLING", f"START_FNO_POLLING:{_MONDAY.isoformat()}")
        assert fno_id is not None
        await ctx.repository.finish_job(fno_id, "COMPLETED", {"ok": True})

        # Persist prior sent alert, mute, loss lock, and open F&O trade subscription.
        old_sig = Signal(
            id="sig-old-1",
            timestamp=datetime(2026, 12, 21, 9, 35, tzinfo=IST),
            trading_day=_MONDAY,
            section=Section.INTRADAY,
            symbol="INFY",
            instrument_key="NSE_EQ|INFY",
            direction=Direction.BULLISH,
            timeframe="1m",
            score=5,
            entry_price=1500.0,
            stop_loss=1485.0,
            target_1=1530.0,
            target_2=None,
            suggested_qty=10,
            metadata={"alert_key": f"{_MONDAY.isoformat()}:INTRADAY:INFY"},
        )
        await ctx.repository.insert_signal_if_new(old_sig)
        await ctx.repository.mute_symbol(_MONDAY, "INTRADAY", "SBIN", "manual")
        await ctx.repository.set_daily_control(_MONDAY, mute_all=False, daily_loss_locked=True)
        await ctx.repository.create_active_trade(
            ActiveTrade(
                id="tr-open-1",
                signal_id=None,
                section=Section.FNO,
                symbol="NIFTY",
                instrument_key=nifty.instrument_key,
                direction=Direction.BULLISH,
                product="NRML",
                entry_price=100.0,
                quantity=50,
                sector=None,
                stop_loss=None,
                target_1=None,
                target_2=None,
                legs=(
                    OptionLeg(
                        instrument_key="NSE_FO|OPT_LEG_1",
                        trading_symbol="NIFTY24000CE",
                        expiry_date=date(2026, 12, 31),
                        strike_price=24000.0,
                        option_type="CE",
                        side="BUY",
                        lot_size=50,
                        quantity=50,
                        entry_price=100.0,
                    ),
                ),
                status=TradeStatus.OPEN,
            )
        )

        # Fake Upstox intraday 1m candles including a missed breakout at 09:34!
        call_times: list[float] = []

        async def fake_current_day(client: Any, key: str, unit: str = "days", interval: int = 1) -> list[Candle]:
            await client._rate_limiter.acquire()
            call_times.append(time_mod.monotonic())
            if key == eq.instrument_key:
                return [
                    Candle(key, datetime(2026, 12, 21, 9, 15, tzinfo=IST), "1m", 100.0, 104.0, 99.0, 102.0, 1000, vwap=101.0),
                    Candle(key, datetime(2026, 12, 21, 9, 29, tzinfo=IST), "1m", 102.0, 104.0, 100.0, 103.5, 1000, vwap=102.0),
                    # Breakout happened while app was down — MUST NOT trigger an alert!
                    Candle(key, datetime(2026, 12, 21, 9, 34, tzinfo=IST), "1m", 103.5, 108.0, 103.0, 107.5, 6000, vwap=104.0),
                    Candle(key, datetime(2026, 12, 21, 10, 59, tzinfo=IST), "1m", 106.0, 106.5, 105.0, 105.8, 500, vwap=104.5),
                ]
            return [
                Candle(key, datetime(2026, 12, 21, 9, 15, tzinfo=IST), "1m", 24000.0, 24100.0, 23950.0, 24050.0, 0),
                Candle(key, datetime(2026, 12, 21, 10, 59, tzinfo=IST), "1m", 24080.0, 24120.0, 24070.0, 24110.0, 0),
            ]

        monkeypatch.setattr(main, "get_current_day_candles", fake_current_day)

        events: list[str] = []
        msgs: list[str] = []
        sent_sigs: list[str] = []
        _attach_fakes(ctx, now_dt, events=events, sent_messages=msgs, sent_signals=sent_sigs)

        # Keep real _start_stream_job behavior only for event tracking while avoiding live socket connect.
        async def fake_stream_job() -> None:
            events.append("stream")

        ctx.scheduler._start_stream_job = fake_stream_job

        assert ctx.recover_on_startup is not None
        report = await ctx.recover_on_startup()
        await asyncio.sleep(0.05)

        # Dependency order: stream -> backfill -> fno -> swing_gap (premarket skipped!).
        assert events == ["stream", "swing_gap", "fno"] or events == ["stream", "fno", "swing_gap"]
        assert "premarket" not in events
        assert "PREMARKET_INGESTION" in report["already_completed"]
        assert "START_WEBSOCKET_STREAM" in report["recovered"]
        assert "INTRADAY_BACKFILL" in report["recovered"]
        assert "START_FNO_POLLING" in report["recovered"]
        assert "SWING_GAP_INVALIDATION" in report["recovered"]

        # Rate limiter paced consecutive calls (~0.05s apart).
        assert len(call_times) == 3
        assert (call_times[-1] - call_times[0]) >= 0.08

        # Opening range and recent 1m bars rebuilt; zero alerts emitted for 09:34 breakout!
        eq_or = ctx.aggregator.get_opening_range(eq.instrument_key)
        assert eq_or is not None and eq_or["high"] == 104.0 and eq_or["low"] == 99.0
        assert len(ctx.aggregator.get_recent_1m(eq.instrument_key, limit=10)) == 4
        assert sent_sigs == []
        assert len(await ctx.repository.get_signals(_MONDAY, section="INTRADAY")) == 1  # only sig-old-1

        # Re-sending sig-old-1 is suppressed; state restored accurately.
        assert await ctx.telegram_bot.send_signal(old_sig) is False
        assert "NSE_FO|OPT_LEG_1" in ctx.stream_manager._active_trade_keys
        assert report["restored"]["sent_alerts"] == 1
        assert report["restored"]["muted_symbols"] == 1
        assert report["restored"]["loss_locked"] is True
        assert report["restored"]["open_trade_keys"] == 1
        assert len(msgs) == 1
        assert "Backfill:" in msgs[0] and "loss_locked=True" in msgs[0]
    finally:
        await _close_ctx(ctx)


@pytest.mark.asyncio
async def test_recovery_at_1450_and_1600(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    async def empty_candles(client: Any, key: str, unit: str = "days", interval: int = 1) -> list[Candle]:
        return []

    monkeypatch.setattr(main, "get_current_day_candles", empty_candles)

    # 14:50: premarket + stream + backfill + F&O (until 15:00) + swing_gap; NO squareoff/EOD/grading.
    ctx_1450 = await build_application(_settings(tmp_path / "t1450"))
    try:
        await _seed_basic_universe(ctx_1450, _MONDAY)
        events: list[str] = []
        msgs: list[str] = []
        sigs: list[str] = []
        _attach_fakes(ctx_1450, datetime(2026, 12, 21, 14, 50, tzinfo=IST), events=events, sent_messages=msgs, sent_signals=sigs)
        assert ctx_1450.recover_on_startup is not None
        report = await ctx_1450.recover_on_startup()
        await asyncio.sleep(0.05)
        assert "premarket" in events
        assert "stream" in events
        assert "swing_gap" in events
        assert "fno" in events
        assert "swing_eod" not in events
        assert "grade" not in events
        assert "MIS_SQUAREOFF_REMINDER" not in report["recovered"]
        assert len(msgs) == 1
    finally:
        await _close_ctx(ctx_1450)

    # 16:00: post-close runs premarket (if missing) -> swing EOD -> grading; NO stream/F&O/gap/squareoff.
    ctx_1600 = await build_application(_settings(tmp_path / "t1600"))
    try:
        await _seed_basic_universe(ctx_1600, _MONDAY)
        events = []
        msgs = []
        sigs = []
        _attach_fakes(ctx_1600, datetime(2026, 12, 21, 16, 0, tzinfo=IST), events=events, sent_messages=msgs, sent_signals=sigs)
        assert ctx_1600.recover_on_startup is not None
        report = await ctx_1600.recover_on_startup()
        assert events == ["premarket", "swing_eod", "grade", "summary"]
        assert "SWING_EOD_SCAN" in report["recovered"]
        assert "DAILY_SIGNAL_GRADING_AND_REPORT" in report["recovered"]
        assert any("START_WEBSOCKET_STREAM" in item for item in report["not_recovered"])
        assert any("START_FNO_POLLING" in item for item in report["not_recovered"])
        assert sum("Startup recovery" in m for m in msgs) == 1
        assert any("Daily Report" in m or "2026-12-21" in m for m in msgs)
    finally:
        await _close_ctx(ctx_1600)


@pytest.mark.asyncio
async def test_recovery_after_crash_mid_premarket_retries_running_job(tmp_path: Path) -> None:
    ctx = await build_application(_settings(tmp_path))
    try:
        await _seed_basic_universe(ctx, _MONDAY)
        # Simulate crash leaving both scheduler and inner premarket rows stuck at RUNNING.
        await ctx.repository.start_job("PREMARKET_INGESTION", f"PREMARKET_INGESTION:{_MONDAY.isoformat()}")
        await ctx.repository.start_job("premarket", f"premarket:{_MONDAY.isoformat()}")

        events: list[str] = []
        msgs: list[str] = []
        sigs: list[str] = []
        _attach_fakes(ctx, datetime(2026, 12, 21, 9, 5, tzinfo=IST), events=events, sent_messages=msgs, sent_signals=sigs)
        assert ctx.recover_on_startup is not None
        report = await ctx.recover_on_startup()

        assert events == ["premarket"]
        assert sorted(report["interrupted_jobs"]) == sorted(
            [f"PREMARKET_INGESTION:{_MONDAY.isoformat()}", f"premarket:{_MONDAY.isoformat()}"]
        )
        assert await ctx.repository.get_job_status(f"PREMARKET_INGESTION:{_MONDAY.isoformat()}") == "COMPLETED"
        assert "PREMARKET_INGESTION" in report["recovered"]
        assert len(msgs) == 1
        assert "Interrupted reset:" in msgs[0]
    finally:
        await _close_ctx(ctx)


@pytest.mark.asyncio
async def test_recovery_on_holiday_and_weekend_runs_nothing(tmp_path: Path) -> None:
    # Cached NSE holiday on Monday 2026-12-21
    ctx_hol = await build_application(_settings(tmp_path / "hol"))
    try:
        cache_dir = ctx_hol.settings.database_path.parent / "cache"
        (cache_dir / "holidays_2026.json").write_text(
            json.dumps({"year": 2026, "holidays": {_MONDAY.isoformat(): "Test Holiday"}}),
            encoding="utf-8",
        )
        events: list[str] = []
        msgs: list[str] = []
        sigs: list[str] = []
        _attach_fakes(ctx_hol, datetime(2026, 12, 21, 11, 0, tzinfo=IST), events=events, sent_messages=msgs, sent_signals=sigs)
        assert ctx_hol.recover_on_startup is not None
        report = await ctx_hol.recover_on_startup()
        assert events == []
        assert report["market_closed_reason"] == "NSE holiday"
        assert len(msgs) == 1
        assert "NSE holiday" in msgs[0]
    finally:
        await _close_ctx(ctx_hol)

    # Weekend (Saturday)
    ctx_wk = await build_application(_settings(tmp_path / "wk"))
    try:
        events = []
        msgs = []
        sigs = []
        _attach_fakes(ctx_wk, datetime(2026, 12, 26, 11, 0, tzinfo=IST), events=events, sent_messages=msgs, sent_signals=sigs)
        assert ctx_wk.recover_on_startup is not None
        report = await ctx_wk.recover_on_startup()
        assert events == []
        assert report["market_closed_reason"] == "Weekend"
        assert len(msgs) == 1
        assert "Weekend" in msgs[0]
    finally:
        await _close_ctx(ctx_wk)
