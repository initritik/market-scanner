"""Tests for event-driven F&O breakout latency, priority queueing, cooldown, warmup, and VIX cache."""

from __future__ import annotations

import asyncio
import logging
from datetime import date, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock

import httpx
import pytest

import main
from common.clock import IST
from common.models import Candle, Instrument, Tick
from config import Settings, load_settings
from main import ApplicationContext, build_application

_DAY = date(2026, 12, 21)


def _settings(tmp_path: Path, **overrides: str) -> Settings:
    env = {
        "UPSTOX_ACCESS_TOKEN": "tok-fno-lat",
        "UPSTOX_TOKEN_EXPIRES_AT": "2027-02-01T03:30:00+05:30",
        "TELEGRAM_BOT_TOKEN": "123456:ABCDEFGHijklmnopqrstuvwxyz12345",
        "TELEGRAM_CHAT_ID": "999999",
        "DATABASE_PATH": str(tmp_path / "storage" / "fno_lat.db"),
        "LOG_PATH": str(tmp_path / "logs" / "fno_lat.log"),
        "UPSTOX_MIN_REQUEST_INTERVAL_SECONDS": "1.1",
        "MAX_API_RETRIES": "0",
        "FNO_MAX_LOT_RISK_INR": "15000",
        "FNO_POLL_INTERVAL_SECONDS": "300",
        "FNO_BREAKOUT_COOLDOWN_SECONDS": "180",
        "FNO_VIX_CACHE_SECONDS": "60",
    }
    env.update(overrides)
    return load_settings(env)


def _opt(
    key: str,
    symbol: str,
    expiry: str,
    strike: float,
    opt_type: str,
    ltp: float,
    delta: float,
    *,
    oi: int = 200_000,
    lot_size: int = 50,
) -> dict[str, Any]:
    return {
        "instrument_key": key,
        "trading_symbol": symbol,
        "expiry": expiry,
        "strike_price": strike,
        "instrument_type": opt_type,
        "lot_size": lot_size,
        "market_data": {
            "ltp": ltp,
            "volume": 1000,
            "oi": oi,
            "prev_oi": 90_000,
            "bid_price": round(ltp - 0.1, 2),
            "ask_price": round(ltp + 0.1, 2),
        },
        "option_greeks": {
            "iv": 14.0,
            "delta": delta,
            "theta": -5.0,
            "gamma": 0.001,
            "vega": 8.0,
        },
    }


def _bullish_chain(symbol: str, expiry: str = "2026-12-31") -> list[dict[str, Any]]:
    return [
        {
            "expiry": expiry,
            "strike_price": 23900.0,
            "call_options": _opt(f"NSE_FO|{symbol}_C1", f"{symbol}C1", expiry, 23900.0, "CE", 150.0, 0.60, oi=200_000),
            "put_options": _opt(f"NSE_FO|{symbol}_P1", f"{symbol}P1", expiry, 23800.0, "PE", 55.0, -0.27, oi=280_000),
        }
    ]


def _vix_response(value: float) -> httpx.Response:
    return httpx.Response(
        200,
        json={
            "status": "success",
            "data": {"NSE_INDEX:India VIX": {"last_price": value, "instrument_token": "NSE_INDEX|India VIX"}},
        },
    )


def _seed_or(ctx: ApplicationContext, key: str, orh: float, orl: float) -> None:
    t0915 = datetime(2026, 12, 21, 9, 15, tzinfo=IST)
    t0925 = datetime(2026, 12, 21, 9, 25, tzinfo=IST)
    t0930 = datetime(2026, 12, 21, 9, 30, tzinfo=IST)
    ctx.aggregator.process_tick(Tick(key, t0915, orl))
    ctx.aggregator.process_tick(Tick(key, t0925, orh))
    ctx.aggregator.process_tick(Tick(key, t0930, (orh + orl) / 2.0))


async def _shutdown_ctx(ctx: ApplicationContext) -> None:
    await ctx.scheduler.shutdown()
    await ctx.stream_manager.stop()
    if ctx._stop_workers is not None:
        await ctx._stop_workers()
    await ctx.upstox_client.close()
    await ctx.database.close()


@pytest.mark.asyncio
async def test_breakout_alerted_via_priority_queue_without_waiting_for_sweep(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    monkeypatch.setattr(main, "current_trading_date", lambda: _DAY)
    ctx = await build_application(_settings(tmp_path))
    try:
        expiry = date(2026, 12, 31)
        prev_day = _DAY - timedelta(days=1)
        fake_now = [datetime(2026, 12, 21, 9, 14, 0, tzinfo=IST)]
        fake_mono = [0.0]

        def fake_clock() -> datetime:
            return fake_now[0]

        async def fake_limiter_sleep(seconds: float) -> None:
            fake_mono[0] += seconds
            fake_now[0] += timedelta(seconds=seconds)
            await asyncio.sleep(0)

        ctx.fno_scanner._clock = fake_clock
        ctx.scheduler._clock = fake_clock
        ctx.telegram_bot._clock = fake_clock
        ctx.upstox_client._rate_limiter._clock = lambda: fake_mono[0]
        ctx.upstox_client._rate_limiter._sleep = fake_limiter_sleep

        vix = Instrument("NSE_INDEX|India VIX", "NSE_INDEX", "INDEX", "NSE", "INDIAVIX", "India VIX")
        fast_bo = Instrument("NSE_EQ|FASTBO", "NSE_EQ", "EQ", "NSE", "FASTBO", "Fast Breakout", lot_size=50)
        no_opt = Instrument("NSE_EQ|NOOPT", "NSE_EQ", "EQ", "NSE", "NOOPT", "No Options", lot_size=1)
        slow_eqs = [
            Instrument(f"NSE_EQ|SLOW{i:02d}", "NSE_EQ", "EQ", "NSE", f"SLOW{i:02d}", f"Slow {i}", lot_size=50)
            for i in range(6)
        ]
        futs = [
            Instrument(
                f"NSE_FO|{inst.trading_symbol}_FUT",
                "NSE_FO",
                "FUT",
                "NSE",
                f"{inst.trading_symbol}FUT",
                inst.trading_symbol,
                underlying_symbol=inst.trading_symbol,
                underlying_key=inst.instrument_key,
                expiry_date=expiry,
                lot_size=50,
            )
            for inst in (fast_bo, *slow_eqs)
        ]
        # Pre-seed DB option rows ONLY for FASTBO and SLOW* (not NOOPT, not VIX).
        db_opts = [
            Instrument(
                f"NSE_FO|{inst.trading_symbol}_CE",
                "NSE_FO",
                "CE",
                "NSE",
                f"{inst.trading_symbol}CE",
                f"{inst.trading_symbol}CE",
                underlying_key=inst.instrument_key,
                expiry_date=expiry,
                lot_size=50,
            )
            for inst in (fast_bo, *slow_eqs)
        ]
        await ctx.repository.upsert_instruments([vix, fast_bo, no_opt, *slow_eqs, *futs, *db_opts])
        await ctx.repository.save_fno_ban_status(_DAY, fetched_ok=True, banned_symbols=[])

        for fut in futs:
            await ctx.repository.save_futures_oi(fut.instrument_key, fut.underlying_symbol or "", expiry, prev_day, 24000.0, 100_000)
        for inst in (fast_bo, no_opt, *slow_eqs):
            await ctx.repository.upsert_daily_baseline(
                {"instrument_key": inst.instrument_key, "trade_date": _DAY, "pdh": 24100.0, "pdl": 23900.0, "pdc": 24000.0, "is_complete": True}
            )
            _seed_or(ctx, inst.instrument_key, 24050.0, 23950.0)

        sent_messages: list[str] = []
        fast_alert_sent = asyncio.Event()

        async def fake_send_message(**kwargs: Any) -> None:
            text = str(kwargs["text"])
            sent_messages.append(text)
            if "FASTBO" in text:
                fast_alert_sent.set()

        ctx.telegram_bot._app = SimpleNamespace(bot=SimpleNamespace(send_message=fake_send_message))  # type: ignore[assignment]

        slow0_entered = asyncio.Event()
        release_sweep = asyncio.Event()
        contract_calls: list[str] = []
        chain_calls: list[str] = []
        vix_calls = 0

        async def async_handler(request: httpx.Request) -> httpx.Response:
            nonlocal vix_calls
            path = request.url.path
            if path == "/v3/market-quote/ltp":
                vix_calls += 1
                return _vix_response(12.0)
            key = request.url.params["instrument_key"]
            if path == "/v2/option/contract":
                contract_calls.append(key)
                return httpx.Response(200, json={"status": "success", "data": []})
            if path == "/v2/option/chain":
                chain_calls.append(key)
                if key == "NSE_EQ|SLOW00":
                    slow0_entered.set()
                    await release_sweep.wait()
                return httpx.Response(200, json={"status": "success", "data": _bullish_chain(key.split("|")[1])})
            raise AssertionError(f"Unexpected path: {path}")

        ctx.upstox_client._transport = httpx.MockTransport(async_handler)

        # 1. Warmup at 09:14 seeds FASTBO + SLOW* from DB (0 REST calls), fetches missing NOOPT/VIX once, caches [].
        warmup = await ctx.scheduler._fno_contract_warmup_job()
        assert warmup["cached_from_db"] == 7
        assert warmup["fetched_rest"] == 2
        assert warmup["no_contracts"] == 2
        assert sorted(contract_calls) == ["NSE_EQ|NOOPT", "NSE_INDEX|India VIX"]
        contract_calls.clear()

        # 2. At 09:35:00, SLOW00..05 are inside range; sweep starts and blocks on SLOW00 chain call.
        fake_now[0] = datetime(2026, 12, 21, 9, 35, 0, tzinfo=IST)
        for inst in (fast_bo, *slow_eqs):
            ctx.aggregator.process_tick(Tick(inst.instrument_key, fake_now[0], 24000.0))
            ctx.aggregator.process_tick(Tick(f"NSE_FO|{inst.trading_symbol}_FUT", fake_now[0], 24010.0, oi=100_000))

        with caplog.at_level(logging.INFO):
            sweep_task = asyncio.create_task(ctx.scheduler._fno_poll_job())
            await asyncio.wait_for(slow0_entered.wait(), timeout=5.0)

            # 3. FASTBO breaks out on the 09:34 candle (closing at 09:35:00) while sweep is STILL BLOCKED on SLOW00!
            candle_ts = datetime(2026, 12, 21, 9, 34, 0, tzinfo=IST)
            trigger_now = datetime(2026, 12, 21, 9, 35, 2, tzinfo=IST)
            fake_now[0] = trigger_now
            ctx.aggregator.process_tick(Tick(fast_bo.instrument_key, trigger_now, 24200.0))
            ctx.aggregator.process_tick(Tick("NSE_FO|FASTBO_FUT", trigger_now, 24220.0, oi=110_000))

            bo_candle = Candle(fast_bo.instrument_key, candle_ts, "1m", 24080.0, 24210.0, 24070.0, 24200.0, 1000)
            await ctx.scheduler.on_completed_candle(bo_candle)

            # FASTBO MUST be alerted on Telegram WITHOUT releasing the blocked sweep!
            await asyncio.wait_for(fast_alert_sent.wait(), timeout=5.0)
            assert not sweep_task.done()
            assert "NSE_EQ|SLOW01" not in chain_calls
            assert "NSE_EQ|NOOPT" not in chain_calls
            assert contract_calls == []  # 0 redundant contract calls after pre-09:20 warmup!
            assert vix_calls == 1  # VIX cached within 60s!

            # Release sweep so it finishes cleanly; verify alert_key dedup prevented a second FASTBO alert.
            release_sweep.set()
            await asyncio.wait_for(sweep_task, timeout=5.0)
            assert ctx.drain_pipeline is not None
            await ctx.drain_pipeline()

        assert sum("FASTBO" in m for m in sent_messages) == 1
        assert any("FNO trigger detected: symbol=FASTBO" in r.message for r in caplog.records)
        assert any("FNO trigger evaluated: symbol=FASTBO" in r.message for r in caplog.records)
        assert any("FNO alert accepted by Telegram: symbol=FASTBO" in r.message for r in caplog.records)
        assert any("F&O poll summary" in r.message and "estimated_revisit=" in r.message for r in caplog.records)

        # Verify simulated latency from candle close (09:35:00) to Telegram accept is well under 15s!
        fast_sig = (await ctx.repository.get_signals(_DAY, section="FNO"))[0]
        assert fast_sig.metadata["latency"]["source"] == "priority_event"
        candle_closed = datetime.fromisoformat(fast_sig.metadata["latency"]["candle_closed_at"])
        evaluated_at = datetime.fromisoformat(fast_sig.metadata["latency"]["evaluated_at"])
        assert (evaluated_at - candle_closed).total_seconds() < 15.0
    finally:
        await _shutdown_ctx(ctx)


@pytest.mark.asyncio
async def test_slow_telegram_does_not_block_fno_priority_scanning_and_cooldown_enforced(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(main, "current_trading_date", lambda: _DAY)
    ctx = await build_application(
        _settings(tmp_path, UPSTOX_MIN_REQUEST_INTERVAL_SECONDS="0.01", FNO_BREAKOUT_COOLDOWN_SECONDS="180")
    )
    try:
        expiry = date(2026, 12, 31)
        prev_day = _DAY - timedelta(days=1)
        fake_now = [datetime(2026, 12, 21, 10, 0, 2, tzinfo=IST)]
        ctx.fno_scanner._clock = lambda: fake_now[0]
        ctx.scheduler._clock = lambda: fake_now[0]
        ctx.telegram_bot._clock = lambda: fake_now[0]

        vix = Instrument("NSE_INDEX|India VIX", "NSE_INDEX", "INDEX", "NSE", "INDIAVIX", "India VIX")
        alpha = Instrument("NSE_EQ|ALPHA", "NSE_EQ", "EQ", "NSE", "ALPHA", "Alpha", lot_size=50)
        beta = Instrument("NSE_EQ|BETA", "NSE_EQ", "EQ", "NSE", "BETA", "Beta", lot_size=50)
        futs = [
            Instrument("NSE_FO|ALPHA_FUT", "NSE_FO", "FUT", "NSE", "ALPHAFUT", "ALPHA", underlying_symbol="ALPHA", underlying_key=alpha.instrument_key, expiry_date=expiry, lot_size=50),
            Instrument("NSE_FO|BETA_FUT", "NSE_FO", "FUT", "NSE", "BETAFUT", "BETA", underlying_symbol="BETA", underlying_key=beta.instrument_key, expiry_date=expiry, lot_size=50),
        ]
        db_opts = [
            Instrument("NSE_FO|ALPHA_CE", "NSE_FO", "CE", "NSE", "ALPHACE", "ALPHACE", underlying_key=alpha.instrument_key, expiry_date=expiry, lot_size=50),
            Instrument("NSE_FO|BETA_CE", "NSE_FO", "CE", "NSE", "BETACE", "BETACE", underlying_key=beta.instrument_key, expiry_date=expiry, lot_size=50),
        ]
        await ctx.repository.upsert_instruments([vix, alpha, beta, *futs, *db_opts])
        await ctx.repository.save_fno_ban_status(_DAY, fetched_ok=True, banned_symbols=[])
        for fut in futs:
            await ctx.repository.save_futures_oi(fut.instrument_key, fut.underlying_symbol or "", expiry, prev_day, 24000.0, 100_000)
        for inst in (alpha, beta):
            await ctx.repository.upsert_daily_baseline(
                {"instrument_key": inst.instrument_key, "trade_date": _DAY, "pdh": 24100.0, "pdl": 23900.0, "pdc": 24000.0, "is_complete": True}
            )
            _seed_or(ctx, inst.instrument_key, 24050.0, 23950.0)
            ctx.aggregator.process_tick(Tick(inst.instrument_key, fake_now[0], 24200.0))
            ctx.aggregator.process_tick(Tick(f"NSE_FO|{inst.trading_symbol}_FUT", fake_now[0], 24220.0, oi=110_000))

        # Block first Telegram call until explicitly released.
        tg_first_entered = asyncio.Event()
        tg_release = asyncio.Event()
        sent_symbols: list[str] = []

        async def slow_send(**kwargs: Any) -> None:
            text = str(kwargs["text"])
            if not tg_first_entered.is_set():
                tg_first_entered.set()
                await tg_release.wait()
            sent_symbols.append("ALPHA" if "ALPHA" in text else "BETA")

        ctx.telegram_bot._app = SimpleNamespace(bot=SimpleNamespace(send_message=slow_send))  # type: ignore[assignment]

        vix_calls = 0

        def handler(request: httpx.Request) -> httpx.Response:
            nonlocal vix_calls
            if request.url.path == "/v3/market-quote/ltp":
                vix_calls += 1
                return _vix_response(12.0)
            key = request.url.params["instrument_key"]
            return httpx.Response(200, json={"status": "success", "data": _bullish_chain(key.split("|")[1])})

        ctx.upstox_client._transport = httpx.MockTransport(handler)

        # Trigger ALPHA -> blocks inside Telegram send_message.
        await ctx.scheduler.on_completed_candle(Candle(alpha.instrument_key, datetime(2026, 12, 21, 9, 59, tzinfo=IST), "1m", 24100, 24210, 24090, 24200, 500))
        await asyncio.wait_for(tg_first_entered.wait(), timeout=5.0)

        # Trigger BETA while ALPHA's Telegram send is still blocked -> BETA must evaluate & persist immediately!
        await ctx.scheduler.on_completed_candle(Candle(beta.instrument_key, datetime(2026, 12, 21, 9, 59, tzinfo=IST), "1m", 24100, 24210, 24090, 24200, 500))
        assert ctx.fno_priority_queue is not None
        await asyncio.wait_for(ctx.fno_priority_queue.join(), timeout=5.0)
        assert not tg_release.is_set()
        assert {s.symbol for s in await ctx.repository.get_signals(_DAY, section="FNO")} == {"ALPHA", "BETA"}
        assert vix_calls == 1  # VIX fetched once and reused for BETA!

        # Release Telegram and verify both deliver.
        tg_release.set()
        assert ctx.drain_pipeline is not None
        await ctx.drain_pipeline()
        assert sorted(sent_symbols) == ["ALPHA", "BETA"]

        # Cooldown check: ALPHA rejected at +60s and +179s, accepted at +180s (and VIX refreshes past 60s).
        t0 = fake_now[0]
        assert ctx.fno_scanner.try_register_breakout_trigger(alpha, direction="BULLISH", candle_closed_at=t0, now_ist_dt=t0 + timedelta(seconds=60)) is None
        assert ctx.fno_scanner.try_register_breakout_trigger(alpha, direction="BULLISH", candle_closed_at=t0, now_ist_dt=t0 + timedelta(seconds=179)) is None
        reg = ctx.fno_scanner.try_register_breakout_trigger(alpha, direction="BULLISH", candle_closed_at=t0, now_ist_dt=t0 + timedelta(seconds=180))
        assert reg is not None
        ctx.fno_scanner.release_priority_inflight(alpha.instrument_key)
    finally:
        await _shutdown_ctx(ctx)
