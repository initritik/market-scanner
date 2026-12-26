"""End-to-end tests for persisted F&O ban list enforcement and immediate alert delivery."""

from __future__ import annotations

import gzip
import json
import logging
from datetime import date, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock
from urllib.parse import unquote

import httpx
import pytest

import jobs.premarket as premarket_mod
import main
from common.clock import IST
from common.errors import UpstoxAuthenticationError
from common.models import Direction, Instrument, Tick
from config import Settings, load_settings
from jobs.premarket import _DAILY_CALENDAR_LOOKBACK_DAYS
from main import ApplicationContext, build_application

_SECRET_TOKEN = "super-secret-ban-alert-token-11111"
_TRADING_DAY = date(2026, 12, 21)  # Monday


def _test_settings(tmp_path: Path, db_path: Path | None = None) -> Settings:
    target_db = db_path or (tmp_path / "storage" / "scanner.db")
    return load_settings(
        {
            "UPSTOX_ACCESS_TOKEN": _SECRET_TOKEN,
            "UPSTOX_TOKEN_EXPIRES_AT": "2027-02-01T03:30:00+05:30",
            "TELEGRAM_BOT_TOKEN": "123456:ABCDEFGHijklmnopqrstuvwxyz12345",
            "TELEGRAM_CHAT_ID": "999999",
            "DATABASE_PATH": str(target_db),
            "LOG_PATH": str(tmp_path / "logs" / "scanner.log"),
            "UPSTOX_MIN_REQUEST_INTERVAL_SECONDS": "0.01",
            "MAX_API_RETRIES": "0",
            "INTRADAY_RISK_INR": "1000",
            "SWING_RISK_INR": "2500",
            "SWING_MAX_POSITION_VALUE_INR": "100000",
            "FNO_MAX_LOT_RISK_INR": "15000",
            "FNO_POLL_INTERVAL_SECONDS": "300",
        }
    )


async def _shutdown_ctx(ctx: ApplicationContext) -> None:
    await ctx.scheduler.shutdown()
    await ctx.stream_manager.stop()
    await ctx.upstox_client.close()
    await ctx.database.close()


def _epoch_ms(y: int, m: int, d: int) -> int:
    return int(datetime(y, m, d, 15, 30, tzinfo=IST).timestamp() * 1000)


def _opt(key: str, symbol: str, expiry: str, strike: float, opt_type: str, ltp: float, delta: float, oi: int) -> dict[str, Any]:
    return {
        "instrument_key": key,
        "trading_symbol": symbol,
        "expiry": expiry,
        "strike_price": strike,
        "instrument_type": opt_type,
        "lot_size": 50,
        "market_data": {
            "ltp": ltp,
            "volume": 1000,
            "oi": oi,
            "prev_oi": oi - 10_000,
            "bid_price": round(ltp - 0.1, 2),
            "ask_price": round(ltp + 0.1, 2),
        },
        "option_greeks": {"iv": 14.0, "delta": delta, "theta": -5.0, "gamma": 0.001, "vega": 8.0},
    }


def _bullish_chain(symbol: str, expiry: str = "2026-12-31") -> list[dict[str, Any]]:
    return [
        {
            "expiry": expiry,
            "strike_price": 23900.0,
            "call_options": _opt(f"NSE_FO|{symbol}_C", f"{symbol}C", expiry, 23900.0, "CE", 150.0, 0.60, 200_000),
            "put_options": _opt(f"NSE_FO|{symbol}_P", f"{symbol}P", expiry, 23900.0, "PE", 55.0, -0.27, 280_000),
        }
    ]


def _vix_response(value: float = 12.0) -> httpx.Response:
    return httpx.Response(
        200,
        json={
            "status": "success",
            "data": {"NSE_INDEX:India VIX": {"last_price": value, "instrument_token": "NSE_INDEX|India VIX"}},
        },
    )


def _seed_or(ctx: ApplicationContext, key: str, orh: float, orl: float, day: date = _TRADING_DAY) -> None:
    t0915 = datetime.combine(day, datetime.min.time(), tzinfo=IST) + timedelta(hours=9, minutes=15)
    ctx.aggregator.process_tick(Tick(key, t0915, orl))
    ctx.aggregator.process_tick(Tick(key, t0915 + timedelta(minutes=10), orh))
    ctx.aggregator.process_tick(Tick(key, t0915 + timedelta(minutes=15), (orh + orl) / 2.0))


def _bearish_rows(end_day: date, count: int = 220) -> list[list[object]]:
    start_day = end_day - timedelta(days=count - 1)
    price = 500.0
    rows: list[list[object]] = []
    for i in range(count):
        if i == count - 1:
            price -= 8.0
            vol = 5000
        elif i % 3 == 0:
            price += 1.0
            vol = 1000
        else:
            price -= 1.2
            vol = 1000
        price = round(price, 2)
        open_p = round(price + 0.3, 2)
        rows.append([f"{(start_day + timedelta(days=i)).isoformat()}T00:00:00+05:30", open_p, round(open_p + 1.0, 2), round(price - 1.0, 2), price, vol])
    rows.reverse()
    return rows


def _flat_rows(end_day: date, price: float, count: int = 220) -> list[list[object]]:
    start_day = end_day - timedelta(days=count - 1)
    rows = [
        [f"{(start_day + timedelta(days=i)).isoformat()}T00:00:00+05:30", price, price + 1.0, price - 1.0, price, 10_000]
        for i in range(count)
    ]
    rows.reverse()
    return rows


def _fake_status_update() -> tuple[SimpleNamespace, SimpleNamespace]:
    upd = SimpleNamespace(
        effective_chat=SimpleNamespace(id="999999"),
        effective_message=SimpleNamespace(text="/status", reply_text=AsyncMock()),
    )
    ctx = SimpleNamespace(args=[], user_data={})
    return upd, ctx


@pytest.mark.asyncio
async def test_banned_stock_blocked_in_all_three_scanners_index_unaffected(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(main, "current_trading_date", lambda: _TRADING_DAY)
    ctx = await build_application(_test_settings(tmp_path))
    try:
        poll_time = datetime(2026, 12, 21, 10, 30, tzinfo=IST)
        ctx.fno_scanner._clock = lambda: poll_time
        send_message = AsyncMock()
        ctx.telegram_bot._app = SimpleNamespace(bot=SimpleNamespace(send_message=send_message))  # type: ignore[assignment]
        ctx.telegram_bot._trading_day_provider = lambda: _TRADING_DAY

        expiry = date(2026, 12, 31)
        prev_day = _TRADING_DAY - timedelta(days=1)

        nifty = Instrument("NSE_INDEX|Nifty 50", "NSE_INDEX", "INDEX", "NSE", "NIFTY", "Nifty 50", lot_size=50)
        bank = Instrument("NSE_INDEX|Nifty Bank", "NSE_INDEX", "INDEX", "NSE", "Nifty Bank", "Nifty Bank")
        vix = Instrument("NSE_INDEX|India VIX", "NSE_INDEX", "INDEX", "NSE", "INDIAVIX", "India VIX")
        banned_eq = Instrument("NSE_EQ|BANNEDCO", "NSE_EQ", "EQ", "NSE", "BANNEDCO", "Banned Co", lot_size=50, tick_size=0.05, sector="Nifty Bank", sector_index_key=bank.instrument_key)
        ok_eq = Instrument("NSE_EQ|OKCO", "NSE_EQ", "EQ", "NSE", "OKCO", "OK Co", lot_size=50, tick_size=0.05, sector="Nifty Bank", sector_index_key=bank.instrument_key)
        futs = [
            Instrument("NSE_FO|NIFTY_FUT", "NSE_FO", "FUT", "NSE", "NIFTYFUT", "NIFTY", underlying_symbol="NIFTY", underlying_key=nifty.instrument_key, expiry_date=expiry, lot_size=50),
            Instrument("NSE_FO|BANNED_FUT", "NSE_FO", "FUT", "NSE", "BANNEDFUT", "BANNEDCO", underlying_symbol="BANNEDCO", underlying_key=banned_eq.instrument_key, expiry_date=expiry, lot_size=50),
            Instrument("NSE_FO|OK_FUT", "NSE_FO", "FUT", "NSE", "OKFUT", "OKCO", underlying_symbol="OKCO", underlying_key=ok_eq.instrument_key, expiry_date=expiry, lot_size=50),
        ]
        await ctx.repository.upsert_instruments([nifty, bank, vix, banned_eq, ok_eq, *futs])
        await ctx.repository.save_fno_ban_status(_TRADING_DAY, fetched_ok=True, banned_symbols=["BANNEDCO"])

        for fut in futs:
            await ctx.repository.save_futures_oi(fut.instrument_key, fut.underlying_symbol or "", expiry, prev_day, 105.0, 100_000)

        await ctx.repository.upsert_daily_baseline({"instrument_key": nifty.instrument_key, "trade_date": _TRADING_DAY, "pdh": 24100.0, "pdl": 23900.0, "pdc": 24000.0, "is_complete": True})
        await ctx.repository.upsert_daily_baseline({"instrument_key": bank.instrument_key, "trade_date": _TRADING_DAY, "pdh": 52100.0, "pdl": 51900.0, "pdc": 52000.0, "is_complete": True})
        for eq in (banned_eq, ok_eq):
            await ctx.repository.upsert_daily_baseline({"instrument_key": eq.instrument_key, "trade_date": _TRADING_DAY, "pdh": 105.0, "pdl": 98.0, "pdc": 102.0, "is_complete": True})
            await ctx.repository.upsert_intraday_volume_baseline(eq.instrument_key, _TRADING_DAY, {"09:34": 2000.0}, sessions_used=10, is_complete=True)

        # 1. Intraday: BANNEDCO blocked, OKCO emitted on closed 09:34 1m bar (alert 09:35).
        _seed_or(ctx, nifty.instrument_key, 24050.0, 23950.0)
        ctx.stream_manager._running = True
        ctx.stream_manager._connected = True
        t0915 = datetime(2026, 12, 21, 9, 15, tzinfo=IST)
        t0925 = datetime(2026, 12, 21, 9, 25, tzinfo=IST)
        t0930 = datetime(2026, 12, 21, 9, 30, tzinfo=IST)
        t0934 = datetime(2026, 12, 21, 9, 34, tzinfo=IST)
        t0935 = datetime(2026, 12, 21, 9, 35, tzinfo=IST)
        ctx.stream_manager._clock = lambda: t0935
        ctx.stream_manager._last_tick_ts = t0935
        ctx.scheduler._clock = lambda: t0935
        for tick in [
            Tick(nifty.instrument_key, t0934, 24200.0),
            Tick(bank.instrument_key, t0934, 52200.0),
            Tick("NSE_FO|NIFTY_FUT", t0934, 24220.0, oi=110_000),
            Tick("NSE_FO|BANNED_FUT", t0934, 107.0, oi=110_000),
            Tick("NSE_FO|OK_FUT", t0934, 107.0, oi=110_000),
            Tick(banned_eq.instrument_key, t0915, 100.0, atp=100.0, vtt=1000),
            Tick(banned_eq.instrument_key, t0925, 104.0, atp=102.0, vtt=1500),
            Tick(banned_eq.instrument_key, t0930, 104.0, atp=104.0, vtt=2000),
            Tick(banned_eq.instrument_key, t0934, 105.2, atp=104.8, vtt=4500),
            Tick(banned_eq.instrument_key, t0935, 105.2, atp=104.8, vtt=4600),
            Tick(ok_eq.instrument_key, t0915, 100.0, atp=100.0, vtt=1000),
            Tick(ok_eq.instrument_key, t0925, 104.0, atp=102.0, vtt=1500),
            Tick(ok_eq.instrument_key, t0930, 104.0, atp=104.0, vtt=2000),
            Tick(ok_eq.instrument_key, t0934, 105.2, atp=104.8, vtt=4500),
            Tick(ok_eq.instrument_key, t0935, 105.2, atp=104.8, vtt=4600),
        ]:
            emitted = ctx.aggregator.process_tick(tick)
            for bar in emitted:
                if bar.interval == "1m":
                    await ctx.scheduler.on_completed_candle(bar)
        intra_sigs = await ctx.repository.get_signals(_TRADING_DAY, section="INTRADAY")
        assert [s.symbol for s in intra_sigs] == ["OKCO"]

        # 2. F&O: BANNEDCO blocked, OKCO allowed, NIFTY index allowed (with IST spot timestamp).
        spot_ts = poll_time - timedelta(seconds=10)
        ctx.aggregator.process_tick(Tick(nifty.instrument_key, spot_ts, 24200.0))
        ctx.aggregator.process_tick(Tick("NSE_FO|NIFTY_FUT", spot_ts, 24220.0, oi=110_000))
        ctx.aggregator.process_tick(Tick(banned_eq.instrument_key, spot_ts, 107.0))
        ctx.aggregator.process_tick(Tick("NSE_FO|BANNED_FUT", spot_ts, 107.0, oi=110_000))
        ctx.aggregator.process_tick(Tick(ok_eq.instrument_key, spot_ts, 107.0))
        ctx.aggregator.process_tick(Tick("NSE_FO|OK_FUT", spot_ts, 107.0, oi=110_000))

        bear_rows = _bearish_rows(_TRADING_DAY, 220)
        nifty_rows = _flat_rows(_TRADING_DAY, 24000.0, 220)
        bank_rows = _flat_rows(_TRADING_DAY, 52000.0, 220)

        def handler(request: httpx.Request) -> httpx.Response:
            path = request.url.path
            if path == "/v3/market-quote/ltp":
                return _vix_response(12.0)
            if path == "/v2/option/contract":
                key = request.url.params["instrument_key"]
                if key in (bank.instrument_key, vix.instrument_key):
                    return httpx.Response(200, json={"status": "success", "data": []})
                return httpx.Response(200, json={"status": "success", "data": [{"instrument_key": f"NSE_FO|{key}_O", "trading_symbol": "O", "expiry": expiry.isoformat(), "strike_price": 24000.0, "instrument_type": "CE", "lot_size": 50}]})
            if path == "/v2/option/chain":
                key = request.url.params["instrument_key"]
                return httpx.Response(200, json={"status": "success", "data": _bullish_chain(key.split("|")[1])})
            parts = [unquote(p) for p in request.url.raw_path.decode("ascii").strip("/").split("/")]
            key = parts[2]
            if key == nifty.instrument_key:
                return httpx.Response(200, json={"status": "success", "data": {"candles": nifty_rows}})
            if key == bank.instrument_key:
                return httpx.Response(200, json={"status": "success", "data": {"candles": bank_rows}})
            return httpx.Response(200, json={"status": "success", "data": {"candles": bear_rows}})

        ctx.upstox_client._transport = httpx.MockTransport(handler)
        fno_sigs = await ctx.scheduler._fno_poll_job()
        assert ctx.drain_pipeline is not None
        await ctx.drain_pipeline()
        assert {s.symbol for s in fno_sigs} == {"NIFTY", "OKCO"}
        sent_texts = [call.kwargs["text"] for call in send_message.await_args_list]
        assert any("Spot Timestamp (IST): 2026-12-21 10:29:50 IST" in t for t in sent_texts)

        # 3. Swing: BANNEDCO bearish short-futures blocked, OKCO bearish short-futures allowed.
        swing_sigs = await ctx.scheduler._swing_scan_job()
        assert {(s.symbol, s.direction) for s in swing_sigs} == {("OKCO", Direction.BEARISH)}

        # 4. /status reports ban list status and count.
        upd, tg_ctx = _fake_status_update()
        await ctx.telegram_bot._cmd_status(upd, tg_ctx)
        status_text = upd.effective_message.reply_text.await_args.kwargs["text"]
        assert "F&amp;O Ban List: OK (1)" in status_text
    finally:
        await _shutdown_ctx(ctx)


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", ["missing", "failed"])
async def test_missing_or_failed_ban_list_blocks_stock_fno_warns_once_and_never_reuses_old_day(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    mode: str,
) -> None:
    monkeypatch.setattr(main, "current_trading_date", lambda: _TRADING_DAY)
    ctx = await build_application(_test_settings(tmp_path))
    try:
        poll_time = datetime(2026, 12, 21, 10, 30, tzinfo=IST)
        ctx.fno_scanner._clock = lambda: poll_time
        send_message = AsyncMock()
        ctx.telegram_bot._app = SimpleNamespace(bot=SimpleNamespace(send_message=send_message))  # type: ignore[assignment]
        ctx.telegram_bot._trading_day_provider = lambda: _TRADING_DAY

        expiry = date(2026, 12, 31)
        prev_day = _TRADING_DAY - timedelta(days=1)

        # Previous day had a valid ban list -> MUST NEVER be reused.
        await ctx.repository.save_fno_ban_status(prev_day, fetched_ok=True, banned_symbols=["OLDBAN"])
        if mode == "failed":
            await ctx.repository.save_fno_ban_status(
                _TRADING_DAY, fetched_ok=False, banned_symbols=(), error_message="HTTP 403"
            )

        nifty = Instrument("NSE_INDEX|Nifty 50", "NSE_INDEX", "INDEX", "NSE", "NIFTY", "Nifty 50", lot_size=50)
        bank = Instrument("NSE_INDEX|Nifty Bank", "NSE_INDEX", "INDEX", "NSE", "Nifty Bank", "Nifty Bank")
        vix = Instrument("NSE_INDEX|India VIX", "NSE_INDEX", "INDEX", "NSE", "INDIAVIX", "India VIX")
        stock = Instrument("NSE_EQ|OKCO", "NSE_EQ", "EQ", "NSE", "OKCO", "OK Co", lot_size=50, sector="Nifty Bank", sector_index_key=bank.instrument_key)
        futs = [
            Instrument("NSE_FO|NIFTY_FUT", "NSE_FO", "FUT", "NSE", "NIFTYFUT", "NIFTY", underlying_symbol="NIFTY", underlying_key=nifty.instrument_key, expiry_date=expiry, lot_size=50),
            Instrument("NSE_FO|OK_FUT", "NSE_FO", "FUT", "NSE", "OKFUT", "OKCO", underlying_symbol="OKCO", underlying_key=stock.instrument_key, expiry_date=expiry, lot_size=50),
        ]
        await ctx.repository.upsert_instruments([nifty, bank, vix, stock, *futs])
        for fut in futs:
            await ctx.repository.save_futures_oi(fut.instrument_key, fut.underlying_symbol or "", expiry, prev_day, 24000.0, 100_000)
        for inst in (nifty, stock):
            await ctx.repository.upsert_daily_baseline({"instrument_key": inst.instrument_key, "trade_date": _TRADING_DAY, "pdh": 24100.0, "pdl": 23900.0, "pdc": 24000.0, "is_complete": True})
            _seed_or(ctx, inst.instrument_key, 24050.0, 23950.0)
            ctx.aggregator.process_tick(Tick(inst.instrument_key, poll_time - timedelta(seconds=10), 24200.0))
        ctx.aggregator.process_tick(Tick("NSE_FO|NIFTY_FUT", poll_time - timedelta(seconds=10), 24220.0, oi=110_000))
        ctx.aggregator.process_tick(Tick("NSE_FO|OK_FUT", poll_time - timedelta(seconds=10), 24220.0, oi=110_000))

        bear_rows = _bearish_rows(_TRADING_DAY, 220)
        nifty_rows = _flat_rows(_TRADING_DAY, 24000.0, 220)
        bank_rows = _flat_rows(_TRADING_DAY, 52000.0, 220)

        def handler(request: httpx.Request) -> httpx.Response:
            path = request.url.path
            if path == "/v3/market-quote/ltp":
                return _vix_response(12.0)
            if path == "/v2/option/contract":
                key = request.url.params["instrument_key"]
                if key in (bank.instrument_key, vix.instrument_key):
                    return httpx.Response(200, json={"status": "success", "data": []})
                return httpx.Response(200, json={"status": "success", "data": [{"instrument_key": f"NSE_FO|{key}_O", "trading_symbol": "O", "expiry": expiry.isoformat(), "strike_price": 24000.0, "instrument_type": "CE", "lot_size": 50}]})
            if path == "/v2/option/chain":
                return httpx.Response(200, json={"status": "success", "data": _bullish_chain("NIFTY")})
            parts = [unquote(p) for p in request.url.raw_path.decode("ascii").strip("/").split("/")]
            if parts[2] == nifty.instrument_key:
                return httpx.Response(200, json={"status": "success", "data": {"candles": nifty_rows}})
            if parts[2] == bank.instrument_key:
                return httpx.Response(200, json={"status": "success", "data": {"candles": bank_rows}})
            return httpx.Response(200, json={"status": "success", "data": {"candles": bear_rows}})

        ctx.upstox_client._transport = httpx.MockTransport(handler)

        # Two F&O polls + one Swing scan -> stock F&O blocked in all, index allowed, ONLY 1 warning sent.
        fno1 = await ctx.scheduler._fno_poll_job()
        fno2 = await ctx.scheduler._fno_poll_job()
        swing = await ctx.scheduler._swing_scan_job()
        assert [s.symbol for s in fno1] == ["NIFTY"]
        assert fno2 == []  # duplicate alert_key for NIFTY
        assert swing == []  # bearish stock-futures disabled when ban list unverified

        warnings = [
            call.kwargs["text"]
            for call in send_message.await_args_list
            if "F&amp;O ban list status" in call.kwargs["text"]
        ]
        assert len(warnings) == 1
        assert mode.upper() in warnings[0]
        assert "OLDBAN" not in str(ctx.telegram_bot._status_provider())

        upd, tg_ctx = _fake_status_update()
        await ctx.telegram_bot._cmd_status(upd, tg_ctx)
        status_text = upd.effective_message.reply_text.await_args.kwargs["text"]
        assert f"F&amp;O Ban List: {mode.upper()} (0)" in status_text
    finally:
        await _shutdown_ctx(ctx)


@pytest.mark.asyncio
async def test_premarket_ban_persists_across_restart_and_empty_list_valid(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(main, "current_trading_date", lambda: _TRADING_DAY)
    monkeypatch.setattr(premarket_mod, "current_trading_date", lambda: _TRADING_DAY)
    db_path = tmp_path / "storage" / "restart_ban.db"

    bod_records = [
        {"segment": "NSE_INDEX", "instrument_type": "INDEX", "exchange": "NSE", "instrument_key": "NSE_INDEX|Nifty 50", "trading_symbol": "Nifty 50", "name": "Nifty 50"},
        {"segment": "NSE_EQ", "instrument_type": "EQ", "exchange": "NSE", "instrument_key": "NSE_EQ|IDEA", "trading_symbol": "IDEA", "name": "Vodafone Idea", "isin": "INE669E01016", "lot_size": 1, "tick_size": 5.0},
        {"segment": "NSE_FO", "instrument_type": "FUT", "exchange": "NSE", "instrument_key": "NSE_FO|IDEA_FUT", "trading_symbol": "IDEA26DECFUT", "name": "IDEA", "underlying_symbol": "IDEA", "underlying_key": "NSE_EQ|IDEA", "expiry": _epoch_ms(2026, 12, 31), "lot_size": 1000, "tick_size": 5.0},
    ]

    async def fake_bod(dest: Path, **kwargs: Any) -> Path:
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_bytes(gzip.compress(json.dumps(bod_records).encode("utf-8")))
        return dest

    async def fake_nifty(url: str, **kwargs: Any) -> list[dict[str, str]]:
        return [{"symbol": "IDEA", "industry": "Telecom", "isin": "INE669E01016"}]

    async def fake_nifty500(url: str, **kwargs: Any) -> list[dict[str, str]]:
        return [{"symbol": "IDEA", "industry": "Telecom", "isin": "INE669E01016"}]

    ban_payload: dict[str, list[str]] = {"symbols": ["IDEA"]}

    async def fake_ban(url: str, **kwargs: Any) -> list[str]:
        return list(ban_payload["symbols"])

    async def fake_contracts(client: Any, key: str) -> list[dict[str, Any]]:
        return []

    monkeypatch.setattr(premarket_mod, "download_nse_bod_file", fake_bod)
    monkeypatch.setattr(premarket_mod, "refresh_nifty50_constituents", fake_nifty)
    monkeypatch.setattr(premarket_mod, "refresh_nifty500_constituents", fake_nifty500)
    monkeypatch.setattr(premarket_mod, "fetch_nse_fno_ban_list", fake_ban)
    monkeypatch.setattr(premarket_mod, "get_option_contracts", fake_contracts)

    ctx1 = await build_application(_test_settings(tmp_path, db_path=db_path))
    try:
        ctx1.telegram_bot._app = SimpleNamespace(bot=SimpleNamespace(send_message=AsyncMock()))  # type: ignore[assignment]
        prev_day = _TRADING_DAY - timedelta(days=1)

        def rest_handler(request: httpx.Request) -> httpx.Response:
            if request.url.path == "/v2/market/holidays":
                return httpx.Response(200, json={"status": "success", "data": []})
            return httpx.Response(200, json={"status": "success", "data": {"candles": _flat_rows(prev_day, 100.0, 220)}})

        ctx1.upstox_client._transport = httpx.MockTransport(rest_handler)
        await ctx1.scheduler._premarket_job()
    finally:
        await _shutdown_ctx(ctx1)

    # Restart on same DB -> ban list survives and /status shows OK (1).
    ctx2 = await build_application(_test_settings(tmp_path, db_path=db_path))
    try:
        ctx2.telegram_bot._app = SimpleNamespace(bot=SimpleNamespace(send_message=AsyncMock()))  # type: ignore[assignment]
        ctx2.telegram_bot._trading_day_provider = lambda: _TRADING_DAY
        upd, tg_ctx = _fake_status_update()
        await ctx2.telegram_bot._cmd_status(upd, tg_ctx)
        assert "F&amp;O Ban List: OK (1)" in upd.effective_message.reply_text.await_args.kwargs["text"]
        status = await ctx2.repository.get_fno_ban_status(_TRADING_DAY)
        assert status["fetched_ok"] is True and status["banned_symbols"] == frozenset({"IDEA"})

        # Successful empty list is valid (OK (0)).
        ban_payload["symbols"] = []
        ctx2.upstox_client._transport = httpx.MockTransport(rest_handler)
        await ctx2.scheduler._premarket_job()
        upd2, tg_ctx2 = _fake_status_update()
        await ctx2.telegram_bot._cmd_status(upd2, tg_ctx2)
        assert "F&amp;O Ban List: OK (0)" in upd2.effective_message.reply_text.await_args.kwargs["text"]
    finally:
        await _shutdown_ctx(ctx2)


@pytest.mark.asyncio
async def test_immediate_alerts_telegram_failure_and_401_midway(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    monkeypatch.setattr(main, "current_trading_date", lambda: _TRADING_DAY)
    ctx = await build_application(_test_settings(tmp_path))
    try:
        poll_time = datetime(2026, 12, 21, 10, 30, tzinfo=IST)
        ctx.fno_scanner._clock = lambda: poll_time
        expiry = date(2026, 12, 31)
        prev_day = _TRADING_DAY - timedelta(days=1)

        vix = Instrument("NSE_INDEX|India VIX", "NSE_INDEX", "INDEX", "NSE", "INDIAVIX", "India VIX")
        bank = Instrument("NSE_INDEX|Nifty Bank", "NSE_INDEX", "INDEX", "NSE", "Nifty Bank", "Nifty Bank")
        eq1 = Instrument("NSE_EQ|AAACORP", "NSE_EQ", "EQ", "NSE", "AAACORP", "AAA", lot_size=50, sector="Nifty Bank", sector_index_key=bank.instrument_key)
        eq2 = Instrument("NSE_EQ|BBBCORP", "NSE_EQ", "EQ", "NSE", "BBBCORP", "BBB", lot_size=50, sector="Nifty Bank", sector_index_key=bank.instrument_key)
        eq3 = Instrument("NSE_EQ|ZZZCORP", "NSE_EQ", "EQ", "NSE", "ZZZCORP", "ZZZ", lot_size=50, sector="Nifty Bank", sector_index_key=bank.instrument_key)
        futs = [
            Instrument("NSE_FO|AAA_FUT", "NSE_FO", "FUT", "NSE", "AAAFUT", "AAACORP", underlying_symbol="AAACORP", underlying_key=eq1.instrument_key, expiry_date=expiry, lot_size=50),
            Instrument("NSE_FO|BBB_FUT", "NSE_FO", "FUT", "NSE", "BBBFUT", "BBBCORP", underlying_symbol="BBBCORP", underlying_key=eq2.instrument_key, expiry_date=expiry, lot_size=50),
            Instrument("NSE_FO|ZZZ_FUT", "NSE_FO", "FUT", "NSE", "ZZZFUT", "ZZZCORP", underlying_symbol="ZZZCORP", underlying_key=eq3.instrument_key, expiry_date=expiry, lot_size=50),
        ]
        await ctx.repository.upsert_instruments([vix, bank, eq1, eq2, eq3, *futs])
        await ctx.repository.save_fno_ban_status(_TRADING_DAY, fetched_ok=True, banned_symbols=[])

        for fut in futs:
            await ctx.repository.save_futures_oi(fut.instrument_key, fut.underlying_symbol or "", expiry, prev_day, 24000.0, 100_000)
        for eq in (eq1, eq2, eq3):
            await ctx.repository.upsert_daily_baseline({"instrument_key": eq.instrument_key, "trade_date": _TRADING_DAY, "pdh": 24100.0, "pdl": 23900.0, "pdc": 24000.0, "is_complete": True})
            _seed_or(ctx, eq.instrument_key, 24050.0, 23950.0)
            ctx.aggregator.process_tick(Tick(eq.instrument_key, poll_time - timedelta(seconds=10), 24200.0))
        for fut in futs:
            ctx.aggregator.process_tick(Tick(fut.instrument_key, poll_time - timedelta(seconds=10), 24220.0, oi=110_000))

        events: list[str] = []
        original_send = ctx.telegram_bot.send_signal
        ctx.telegram_bot._app = SimpleNamespace(bot=SimpleNamespace(send_message=AsyncMock()))  # type: ignore[assignment]

        async def recording_send(sig):
            events.append(f"alert:{sig.section.value}:{sig.symbol}")
            if sig.symbol == "AAACORP" and sig.section.value == "FNO":
                # Prove alert fired BEFORE BBBCORP chain was fetched, and simulate Telegram crash.
                assert "chain:BBBCORP" not in events
                raise RuntimeError("telegram network failure")
            await original_send(sig)

        monkeypatch.setattr(ctx.telegram_bot, "send_signal", recording_send)

        def fno_handler(request: httpx.Request) -> httpx.Response:
            path = request.url.path
            if path == "/v3/market-quote/ltp":
                return _vix_response(12.0)
            key = request.url.params["instrument_key"]
            if path == "/v2/option/contract":
                if key in (vix.instrument_key, bank.instrument_key):
                    return httpx.Response(200, json={"status": "success", "data": []})
                return httpx.Response(200, json={"status": "success", "data": [{"instrument_key": f"NSE_FO|{key}_O", "trading_symbol": "O", "expiry": expiry.isoformat(), "strike_price": 24000.0, "instrument_type": "CE", "lot_size": 50}]})
            sym = key.split("|")[1]
            events.append(f"chain:{sym}")
            if sym == "ZZZCORP":
                return httpx.Response(401, json={"status": "error"})
            return httpx.Response(200, json={"status": "success", "data": _bullish_chain(sym)})

        ctx.upstox_client._transport = httpx.MockTransport(fno_handler)
        with caplog.at_level(logging.ERROR):
            with pytest.raises(UpstoxAuthenticationError):
                await ctx.scheduler._fno_poll_job()
        assert ctx.drain_pipeline is not None
        await ctx.drain_pipeline()

        # Scanning never waits on Telegram: BBBCORP chain fetched before 401 on ZZZCORP; AAACORP send failure didn't block BBBCORP.
        assert events.index("chain:BBBCORP") < events.index("chain:ZZZCORP")
        assert events.count("alert:FNO:AAACORP") == 1
        assert events.count("alert:FNO:BBBCORP") == 1
        assert any("telegram network failure" in rec.message for rec in caplog.records)
        assert ctx.telegram_bot._status_provider is not None
        assert ctx.telegram_bot._status_provider()["upstox_auth_status"] == "EXPIRED"

        # Swing: alert for AAACORP fires BEFORE ZZZCORP daily candles are fetched, and survives 401 on ZZZCORP.
        swing_events: list[str] = []
        bear_rows = _bearish_rows(_TRADING_DAY, 220)
        nifty_rows = _flat_rows(_TRADING_DAY, 24000.0, 220)
        bank_rows = _flat_rows(_TRADING_DAY, 52000.0, 220)
        nifty = Instrument("NSE_INDEX|Nifty 50", "NSE_INDEX", "INDEX", "NSE", "NIFTY", "Nifty 50")
        await ctx.repository.upsert_instruments([nifty])

        async def swing_recording_send(sig):
            swing_events.append(f"alert:{sig.section.value}:{sig.symbol}")
            if sig.symbol == "AAACORP":
                assert "daily:BBBCORP" not in swing_events

        monkeypatch.setattr(ctx.telegram_bot, "send_signal", swing_recording_send)

        def swing_handler(request: httpx.Request) -> httpx.Response:
            parts = [unquote(p) for p in request.url.raw_path.decode("ascii").strip("/").split("/")]
            key = parts[2]
            if key == nifty.instrument_key:
                return httpx.Response(200, json={"status": "success", "data": {"candles": nifty_rows}})
            if key == bank.instrument_key:
                return httpx.Response(200, json={"status": "success", "data": {"candles": bank_rows}})
            sym = key.split("|")[1]
            swing_events.append(f"daily:{sym}")
            if sym == "BBBCORP":
                return httpx.Response(401, json={"status": "error"})
            return httpx.Response(200, json={"status": "success", "data": {"candles": bear_rows}})

        await ctx.upstox_client.close()
        ctx.upstox_client._transport = httpx.MockTransport(swing_handler)
        with pytest.raises(UpstoxAuthenticationError):
            await ctx.scheduler._swing_scan_job()

        assert swing_events.index("alert:SWING:AAACORP") < swing_events.index("daily:BBBCORP")
        assert swing_events.count("alert:SWING:AAACORP") == 1
    finally:
        await _shutdown_ctx(ctx)
