"""High-concurrency pipeline simulation: 1,500 instruments closing together with slow Telegram."""

from __future__ import annotations

import asyncio
import logging
import time as time_mod
from datetime import date, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

import main
from common.clock import IST
from common.models import Instrument
from config import load_settings
from main import build_application

_TRADING_DAY = date(2026, 12, 21)


class _FakeStreamer:
    def __init__(self, api_client: Any, instrument_keys: list[str]) -> None:
        self.listeners: dict[str, list[Any]] = {"open": [], "message": [], "close": [], "error": []}

    def auto_reconnect(self, enable: bool, interval: int = 1, retry_count: int = 5) -> None:
        pass

    def on(self, event: str, listener: Any) -> None:
        self.listeners[event].append(listener)

    def emit(self, event: str, *args: Any) -> None:
        for fn in self.listeners[event]:
            fn(*args)

    def connect(self) -> None:
        pass

    def disconnect(self) -> None:
        pass

    def subscribe(self, keys: list[str], mode: str) -> None:
        pass

    def unsubscribe(self, keys: list[str]) -> None:
        pass


def _feed_msg(entries: list[tuple[str, datetime, float, int, float | None, int | None]]) -> dict[str, Any]:
    feeds: dict[str, Any] = {}
    last_ms = 0
    for key, ts, ltp, vtt, atp, oi in entries:
        ts_ms = int(ts.timestamp() * 1000)
        last_ms = ts_ms
        if key.startswith("NSE_INDEX|"):
            feeds[key] = {"fullFeed": {"indexFF": {"ltpc": {"ltp": ltp, "ltt": str(ts_ms), "cp": ltp}}}}
        else:
            market_ff: dict[str, Any] = {
                "ltpc": {"ltp": ltp, "ltt": str(ts_ms), "cp": ltp},
                "vtt": str(vtt),
            }
            if atp is not None:
                market_ff["atp"] = atp
            if oi is not None:
                market_ff["oi"] = str(oi)
            feeds[key] = {"fullFeed": {"marketFF": market_ff}}
    return {"currentTs": str(last_ms), "feeds": feeds}


@pytest.mark.asyncio
async def test_1500_instruments_close_together_slow_telegram_no_stale_no_drops(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Simulate 1,500 instruments closing 09:34 together while Telegram sleeps per send."""
    monkeypatch.setattr(main, "current_trading_date", lambda: _TRADING_DAY)
    settings = load_settings(
        {
            "UPSTOX_ACCESS_TOKEN": "tok-sim",
            "UPSTOX_TOKEN_EXPIRES_AT": "2027-02-01T03:30:00+05:30",
            "TELEGRAM_BOT_TOKEN": "123456:ABCDEFGHijklmnopqrstuvwxyz12345",
            "TELEGRAM_CHAT_ID": "999999",
            "DATABASE_PATH": str(tmp_path / "storage" / "sim.db"),
            "LOG_PATH": str(tmp_path / "logs" / "sim.log"),
            "FEED_STALE_SECONDS": "2",
            "CANDLE_CLOSE_GRACE_SECONDS": "2.0",
            "INTRADAY_MAX_ALERT_AGE_SECONDS": "60.0",
            "INTRADAY_MAX_SIGNALS_PER_DAY": "20",
            "INTRADAY_MAX_SIGNALS_PER_SECTOR_DIRECTION": "20",
            "STREAM_QUEUE_SIZE": "10000",
            "EVAL_QUEUE_SIZE": "10000",
            "ALERT_QUEUE_SIZE": "2000",
        }
    )
    ctx = await build_application(settings)
    try:
        count = 1500
        alert_count = 10  # First 10 symbols break out cleanly at 09:34 (alert at 09:35)
        now_ref = [datetime(2026, 12, 21, 9, 15, 0, tzinfo=IST)]
        created: list[_FakeStreamer] = []

        def factory(api_client: Any, keys: list[str]) -> _FakeStreamer:
            s = _FakeStreamer(api_client, keys)
            created.append(s)
            return s

        async def fast_sleep(delay: float) -> None:
            # Keep the heartbeat interval real during setup jumps while accelerating short waits.
            await asyncio.sleep(delay if delay >= 1.0 else 0.005)

        ctx.stream_manager._streamer_factory = factory
        ctx.stream_manager._clock = lambda: now_ref[0]
        ctx.stream_manager._sleep = fast_sleep
        ctx.stream_manager._heartbeat_interval_seconds = 10.0
        ctx.stream_manager._close_check_interval_seconds = 0.01
        ctx.telegram_bot._clock = lambda: now_ref[0]

        sent_messages: list[str] = []
        first_tg_entered = asyncio.Event()
        release_tg = asyncio.Event()

        async def slow_send_message(**kwargs: Any) -> None:
            if not first_tg_entered.is_set():
                first_tg_entered.set()
                await release_tg.wait()
            await asyncio.sleep(0.01)
            sent_messages.append(kwargs["text"])

        ctx.telegram_bot._app = SimpleNamespace(bot=SimpleNamespace(send_message=slow_send_message))  # type: ignore[assignment]

        # Seed indices + 1,500 equities (plus futures for the 10 breakout stocks).
        nifty = Instrument("NSE_INDEX|Nifty 50", "NSE_INDEX", "INDEX", "NSE", "Nifty 50", "Nifty 50")
        bank = Instrument("NSE_INDEX|Nifty Bank", "NSE_INDEX", "INDEX", "NSE", "Nifty Bank", "Nifty Bank")
        instruments = [nifty, bank]
        prev_day = _TRADING_DAY - timedelta(days=1)
        expiry = date(2026, 12, 31)
        for i in range(count):
            sym = f"SIM{i:04d}"
            eq_key = f"NSE_EQ|{sym}"
            instruments.append(
                Instrument(
                    eq_key, "NSE_EQ", "EQ", "NSE", sym, sym,
                    lot_size=1, tick_size=0.05, sector="Nifty Bank", sector_index_key=bank.instrument_key,
                )
            )
            if i < alert_count:
                instruments.append(
                    Instrument(
                        f"NSE_FO|{sym}_FUT", "NSE_FO", "FUT", "NSE", f"{sym}26DECFUT", sym,
                        underlying_symbol=sym, underlying_key=eq_key, expiry_date=expiry, lot_size=100, tick_size=0.05,
                    )
                )
        await ctx.repository.upsert_instruments(instruments)
        await ctx.repository.save_fno_ban_status(_TRADING_DAY, fetched_ok=True, banned_symbols=[])
        await ctx.repository.upsert_daily_baseline({"instrument_key": nifty.instrument_key, "trade_date": _TRADING_DAY, "pdh": 24100.0, "pdl": 23900.0, "pdc": 24000.0, "atr14": 200.0, "is_complete": True})
        await ctx.repository.upsert_daily_baseline({"instrument_key": bank.instrument_key, "trade_date": _TRADING_DAY, "pdh": 52100.0, "pdl": 51900.0, "pdc": 52000.0, "atr14": 400.0, "is_complete": True})
        for i in range(count):
            eq_key = f"NSE_EQ|SIM{i:04d}"
            await ctx.repository.upsert_daily_baseline({"instrument_key": eq_key, "trade_date": _TRADING_DAY, "pdh": 105.0, "pdl": 98.0, "pdc": 102.0, "atr14": 4.0, "is_complete": True})
            await ctx.repository.upsert_intraday_volume_baseline(eq_key, _TRADING_DAY, {"09:34": 2000.0}, sessions_used=10, is_complete=True)
            if i < alert_count:
                await ctx.repository.save_futures_oi(f"NSE_FO|SIM{i:04d}_FUT", f"SIM{i:04d}", expiry, prev_day, 105.0, 100_000)

        await ctx.stream_manager.start([nifty.instrument_key, bank.instrument_key, *(f"NSE_EQ|SIM{i:04d}" for i in range(count))])
        created[0].emit("open")
        await asyncio.sleep(0.02)

        # Build opening range (09:15..09:30) and 09:34 bars for all 1,500 instruments.
        t0915 = datetime(2026, 12, 21, 9, 15, 0, tzinfo=IST)
        t0925 = datetime(2026, 12, 21, 9, 25, 0, tzinfo=IST)
        t0930 = datetime(2026, 12, 21, 9, 30, 0, tzinfo=IST)
        t0934 = datetime(2026, 12, 21, 9, 34, 0, tzinfo=IST)
        t0935 = datetime(2026, 12, 21, 9, 35, 0, tzinfo=IST)
        t0935_2 = datetime(2026, 12, 21, 9, 35, 2, tzinfo=IST)

        for ts_step, price_eq, vtt_val in ((t0915, 100.0, 1000), (t0925, 104.0, 1500), (t0930, 104.0, 2000)):
            now_ref[0] = ts_step
            batch = [(f"NSE_EQ|SIM{i:04d}", ts_step, price_eq, vtt_val, price_eq, None) for i in range(count)]
            created[0].emit("message", _feed_msg(batch))
            await asyncio.sleep(0.05)

        # At 09:34, all 1,500 instruments update; first 10 break out (>105.0).
        now_ref[0] = t0934
        batch_0934 = [
            (nifty.instrument_key, t0934, 24100.0, 0, None, None),
            (bank.instrument_key, t0934, 52200.0, 0, None, None),
        ]
        for i in range(alert_count):
            batch_0934.append((f"NSE_FO|SIM{i:04d}_FUT", t0934, 107.0, 5000, None, 105_000))
        for i in range(count):
            if i < alert_count:
                batch_0934.append((f"NSE_EQ|SIM{i:04d}", t0934, 105.2, 4500, 104.8, None))
            else:
                batch_0934.append((f"NSE_EQ|SIM{i:04d}", t0934, 102.0, 2200, 102.0, None))
        created[0].emit("message", _feed_msg(batch_0934))
        await asyncio.sleep(0.1)

        # Keep the live feed fresh right before the 09:35:02 close boundary without touching the 1,500 equities.
        t0935_1_5 = datetime(2026, 12, 21, 9, 35, 1, 500_000, tzinfo=IST)
        now_ref[0] = t0935_1_5
        created[0].emit("message", _feed_msg([(nifty.instrument_key, t0935_1_5, 24100.0, 0, None, None)]))
        await asyncio.sleep(0.05)

        # Close all 1,500 instruments together at 09:35:02 on the clock!
        wall_start = time_mod.monotonic()
        now_ref[0] = t0935_2
        with caplog.at_level(logging.INFO):
            await asyncio.wait_for(first_tg_entered.wait(), timeout=15.0)

            # While Telegram send #1 is completely blocked, push a fresh tick — ingestion MUST stay live!
            probe_ts = datetime(2026, 12, 21, 9, 35, 3, tzinfo=IST)
            now_ref[0] = probe_ts
            created[0].emit("message", _feed_msg([("NSE_EQ|SIM0000", probe_ts, 105.3, 4600, 104.8, None)]))
            await asyncio.sleep(0.05)
            assert ctx.aggregator.get_latest_price("NSE_EQ|SIM0000") == pytest.approx(105.3)
            assert ctx.stream_manager.is_intraday_safe() is True

            # Unblock Telegram and drain everything (simulated time stays 3s past 09:35:00).
            release_tg.set()
            assert ctx.drain_pipeline is not None
            await asyncio.wait_for(ctx.drain_pipeline(), timeout=30.0)
            await ctx.scheduler._stop_stream_job()

        wall_elapsed = time_mod.monotonic() - wall_start
        assert wall_elapsed < 30.0

        signals = await ctx.repository.get_signals(_TRADING_DAY, section="INTRADAY")
        assert len(signals) == alert_count
        assert len(sent_messages) == alert_count
        assert all("CRITICAL:" not in msg for msg in sent_messages)
        assert all(s.timestamp == t0935 for s in signals)

        assert ctx.get_pipeline_stats is not None
        pstats = ctx.get_pipeline_stats()
        assert pstats["stream"]["dropped_stream_messages"] == 0
        assert pstats["eval_total_dropped"] == 0
        assert pstats["alert_total_dropped_full"] == 0
        assert pstats["alert_total_dropped_stale"] == 0

        summary_logs = [rec.message for rec in caplog.records if "Intraday 15m summary" in rec.message]
        assert summary_logs
        joined = "\n".join(summary_logs)
        assert "stale_feed" not in joined
        assert "max_queue_depth=" in joined
        assert "dropped={'stream': 0, 'eval': 0, 'alert_full': 0, 'alert_stale': 0}" in joined
        assert "alert_delay_s={'avg': 3.0, 'max': 3.0}" in joined
    finally:
        await ctx.scheduler.shutdown()
        await ctx.stream_manager.stop()
        if ctx._stop_workers is not None:
            await ctx._stop_workers()
        await ctx.upstox_client.close()
        await ctx.database.close()
