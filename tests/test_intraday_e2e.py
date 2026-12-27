"""End-to-end tests for IntradayScanner wiring through build_application()."""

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
from common.models import Direction, Tick
from config import Settings, load_settings
from main import ApplicationContext, build_application

_SECRET_TOKEN = "super-secret-intraday-token-98765"
_TRADING_DAY = date(2026, 12, 21)  # Monday


def _test_settings(tmp_path: Path, **overrides: str) -> Settings:
    env = {
        "UPSTOX_ACCESS_TOKEN": _SECRET_TOKEN,
        "UPSTOX_TOKEN_EXPIRES_AT": "2027-02-01T03:30:00+05:30",
        "TELEGRAM_BOT_TOKEN": "123456:ABCDEFGHijklmnopqrstuvwxyz12345",
        "TELEGRAM_CHAT_ID": "999999",
        "DATABASE_PATH": str(tmp_path / "storage" / "scanner.db"),
        "LOG_PATH": str(tmp_path / "logs" / "scanner.log"),
        "UPSTOX_MIN_REQUEST_INTERVAL_SECONDS": "0.01",
        "MAX_API_RETRIES": "0",
        "INTRADAY_RISK_INR": "1000",
        "DAILY_MAX_LOSS_INR": "3000",
    }
    env.update(overrides)
    return load_settings(env)


async def _shutdown_ctx(ctx: ApplicationContext) -> None:
    await ctx.scheduler.shutdown()
    await ctx.stream_manager.stop()
    await ctx.upstox_client.close()
    await ctx.database.close()


def _epoch_ms(y: int, m: int, d: int) -> int:
    return int(datetime(y, m, d, 15, 30, tzinfo=IST).timestamp() * 1000)


def _write_bod_gz(path: Path, records: list[dict[str, Any]]) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(gzip.compress(json.dumps(records).encode("utf-8")))
    return path


def _daily_rows(
    end_day: date,
    count: int,
    *,
    close: float,
    high: float,
    low: float,
    oi: int | None = None,
) -> list[list[object]]:
    rows: list[list[object]] = []
    start_day = end_day - timedelta(days=count - 1)
    for i in range(count):
        day = start_day + timedelta(days=i)
        c = close if i == count - 1 else round(close - 1.0, 2)
        h = high if i == count - 1 else round(high - 1.0, 2)
        l = low if i == count - 1 else round(low - 1.0, 2)
        o = round((h + l) / 2.0, 2)
        row: list[object] = [f"{day.isoformat()}T00:00:00+05:30", o, h, l, c, 10_000]
        if oi is not None:
            row.append(oi)
        rows.append(row)
    rows.reverse()
    return rows


def _intraday_1m_rows(
    end_day: date,
    sessions: int = 10,
    *,
    morning_vol_per_min: int = 100,
    afternoon_vol: int = 0,
) -> list[list[object]]:
    """Build 1m candles across ``sessions`` days (09:15..10:04, plus optional afternoon spike)."""
    rows: list[list[object]] = []
    for offset in range(sessions):
        day = end_day - timedelta(days=offset)
        start = datetime.combine(day, datetime.min.time(), tzinfo=IST) + timedelta(hours=9, minutes=15)
        for m in range(50):
            ts = start + timedelta(minutes=m)
            rows.append([ts.isoformat(), 100.0, 101.0, 99.0, 100.5, morning_vol_per_min])
        if afternoon_vol > 0:
            pm_ts = datetime.combine(day, datetime.min.time(), tzinfo=IST) + timedelta(hours=14, minutes=30)
            rows.append([pm_ts.isoformat(), 100.0, 101.0, 99.0, 100.5, afternoon_vol])
    rows.sort(key=lambda r: str(r[0]), reverse=True)
    return rows


async def _emit_ticks(ctx: ApplicationContext, ticks: list[Tick]) -> None:
    for tick in ticks:
        ctx.stream_manager._clock = lambda t=tick.timestamp: t
        ctx.telegram_bot._clock = lambda t=tick.timestamp: t
        ctx.stream_manager._last_tick_ts = tick.timestamp
        emitted = ctx.aggregator.process_tick(tick)
        for bar in emitted:
            if bar.interval == "1m":
                await ctx.scheduler.on_completed_candle(bar)


def _mark_stream_live(ctx: ApplicationContext, now_ts: datetime) -> None:
    ctx.stream_manager._running = True
    ctx.stream_manager._connected = True
    ctx.stream_manager._last_tick_ts = now_ts
    ctx.stream_manager._clock = lambda: now_ts


@pytest.mark.asyncio
async def test_intraday_e2e_premarket_ticks_bullish_and_bearish_plus_rerun(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    monkeypatch.setattr(main, "current_trading_date", lambda: _TRADING_DAY)
    monkeypatch.setattr(premarket_mod, "current_trading_date", lambda: _TRADING_DAY)
    ctx = await build_application(_test_settings(tmp_path))
    try:
        send_message = AsyncMock()
        ctx.telegram_bot._app = SimpleNamespace(bot=SimpleNamespace(send_message=send_message))  # type: ignore[assignment]
        ctx.scheduler._clock = lambda: datetime(2026, 12, 21, 9, 35, tzinfo=IST)

        bod_records = [
            {"segment": "NSE_INDEX", "instrument_type": "INDEX", "exchange": "NSE", "instrument_key": "NSE_INDEX|Nifty 50", "trading_symbol": "Nifty 50", "name": "Nifty 50"},
            {"segment": "NSE_INDEX", "instrument_type": "INDEX", "exchange": "NSE", "instrument_key": "NSE_INDEX|Nifty Bank", "trading_symbol": "Nifty Bank", "name": "Nifty Bank"},
            {"segment": "NSE_INDEX", "instrument_type": "INDEX", "exchange": "NSE", "instrument_key": "NSE_INDEX|Nifty IT", "trading_symbol": "Nifty IT", "name": "Nifty IT"},
            {"segment": "NSE_EQ", "instrument_type": "EQ", "exchange": "NSE", "instrument_key": "NSE_EQ|BULLCO", "trading_symbol": "BULLCO", "name": "Bull Co", "isin": "INE001A01011", "lot_size": 1, "tick_size": 5.0},
            {"segment": "NSE_EQ", "instrument_type": "EQ", "exchange": "NSE", "instrument_key": "NSE_EQ|BEARCO", "trading_symbol": "BEARCO", "name": "Bear Co", "isin": "INE002A01012", "lot_size": 1, "tick_size": 5.0},
            {"segment": "NSE_FO", "instrument_type": "FUT", "exchange": "NSE", "instrument_key": "NSE_FO|BULLCO_FUT", "trading_symbol": "BULLCO26DECFUT", "name": "BULLCO", "underlying_symbol": "BULLCO", "underlying_key": "NSE_EQ|BULLCO", "expiry": _epoch_ms(2026, 12, 31), "lot_size": 100, "tick_size": 5.0},
            {"segment": "NSE_FO", "instrument_type": "FUT", "exchange": "NSE", "instrument_key": "NSE_FO|BEARCO_FUT", "trading_symbol": "BEARCO26DECFUT", "name": "BEARCO", "underlying_symbol": "BEARCO", "underlying_key": "NSE_EQ|BEARCO", "expiry": _epoch_ms(2026, 12, 31), "lot_size": 100, "tick_size": 5.0},
        ]

        async def fake_bod(dest: Path, **kwargs: Any) -> Path:
            return _write_bod_gz(dest, bod_records)

        async def fake_nifty(url: str, **kwargs: Any) -> list[dict[str, str]]:
            return [
                {"symbol": "BULLCO", "industry": "Banking", "isin": "INE001A01011"},
                {"symbol": "BEARCO", "industry": "Information Technology", "isin": "INE002A01012"},
            ]

        async def fake_ban(url: str, **kwargs: Any) -> list[str]:
            return []

        async def fake_contracts(client: Any, underlying_key: str) -> list[dict[str, Any]]:
            return []

        monkeypatch.setattr(premarket_mod, "download_nse_bod_file", fake_bod)
        monkeypatch.setattr(premarket_mod, "refresh_nifty50_constituents", fake_nifty)
        monkeypatch.setattr(premarket_mod, "refresh_nifty500_constituents", fake_nifty)
        monkeypatch.setattr(premarket_mod, "fetch_nse_fno_ban_list", fake_ban)
        monkeypatch.setattr(premarket_mod, "get_option_contracts", fake_contracts)

        prev_day = _TRADING_DAY - timedelta(days=1)  # 2026-12-20

        def rest_handler(request: httpx.Request) -> httpx.Response:
            path = request.url.path
            if path == "/v2/market/holidays":
                return httpx.Response(200, json={"status": "success", "data": []})
            parts = [unquote(p) for p in request.url.raw_path.decode("ascii").strip("/").split("/")]
            assert parts[:2] == ["v3", "historical-candle"]
            key, unit = parts[2], parts[3]
            if unit == "days":
                if key == "NSE_INDEX|Nifty 50":
                    rows = _daily_rows(prev_day, 220, close=24000.0, high=24100.0, low=23900.0)
                elif key == "NSE_INDEX|Nifty Bank":
                    rows = _daily_rows(prev_day, 220, close=52000.0, high=52200.0, low=51800.0)
                elif key == "NSE_INDEX|Nifty IT":
                    rows = _daily_rows(prev_day, 220, close=39000.0, high=39200.0, low=38800.0)
                elif key == "NSE_EQ|BULLCO":
                    rows = _daily_rows(prev_day, 220, close=102.0, high=105.0, low=98.0)
                elif key == "NSE_EQ|BEARCO":
                    rows = _daily_rows(prev_day, 220, close=100.0, high=105.0, low=98.0)
                elif key == "NSE_FO|BULLCO_FUT":
                    rows = _daily_rows(prev_day, 5, close=105.0, high=106.0, low=102.0, oi=100_000)
                elif key == "NSE_FO|BEARCO_FUT":
                    rows = _daily_rows(prev_day, 5, close=98.0, high=101.0, low=97.0, oi=100_000)
                else:
                    raise AssertionError(f"Unexpected daily key: {key}")
                return httpx.Response(200, json={"status": "success", "data": {"candles": rows}})
            if unit == "minutes":
                return httpx.Response(
                    200,
                    json={"status": "success", "data": {"candles": _intraday_1m_rows(prev_day, sessions=10, morning_vol_per_min=100)}},
                )
            raise AssertionError(f"Unexpected candle unit: {unit}")

        ctx.upstox_client._transport = httpx.MockTransport(rest_handler)

        # Run premarket twice on the same day -> no duplicate/conflicting rows.
        res1 = await ctx.scheduler._premarket_job()
        res2 = await ctx.scheduler._premarket_job()
        assert res1["baseline_count"] == 2
        assert res2["baseline_count"] == 2
        assert res1["tod_rvol_complete_count"] == 2
        assert res1["elapsed_seconds"] >= 0.0

        bl_count = await ctx.database.fetch_one("SELECT COUNT(*) FROM daily_baselines")
        tod_count = await ctx.database.fetch_one("SELECT COUNT(*) FROM intraday_volume_baselines")
        oi_count = await ctx.database.fetch_one("SELECT COUNT(*) FROM futures_oi_history")
        inst_count = await ctx.database.fetch_one("SELECT COUNT(*) FROM instruments")
        assert bl_count is not None and int(bl_count[0]) == 5
        assert tod_count is not None and int(tod_count[0]) == 2
        assert oi_count is not None and int(oi_count[0]) == 10
        assert inst_count is not None and int(inst_count[0]) == 7

        bull_tod = await ctx.repository.get_intraday_volume_baseline("NSE_EQ|BULLCO", _TRADING_DAY)
        assert bull_tod is not None and bull_tod["is_complete"] is True
        # 20 minutes (09:15..09:34) * 100 = 2000
        assert bull_tod["cumulative_volume_by_minute"]["09:34"] == pytest.approx(2000.0)

        # Confirm nearest futures (plus indices & equities) are passed to WebSocket start().
        subscribed_batches: list[list[str]] = []

        async def capture_start(keys: list[str]) -> None:
            subscribed_batches.append(list(keys))

        monkeypatch.setattr(ctx.stream_manager, "start", capture_start)
        await ctx.scheduler._start_stream_job()
        assert len(subscribed_batches) == 1
        subscribed = set(subscribed_batches[0])
        assert {
            "NSE_INDEX|Nifty 50",
            "NSE_INDEX|Nifty Bank",
            "NSE_INDEX|Nifty IT",
            "NSE_EQ|BULLCO",
            "NSE_EQ|BEARCO",
            "NSE_FO|BULLCO_FUT",
            "NSE_FO|BEARCO_FUT",
        }.issubset(subscribed)

        send_message.reset_mock()
        t0915 = datetime(2026, 12, 21, 9, 15, tzinfo=IST)
        t0925 = datetime(2026, 12, 21, 9, 25, tzinfo=IST)
        t0930 = datetime(2026, 12, 21, 9, 30, tzinfo=IST)
        t0934 = datetime(2026, 12, 21, 9, 34, tzinfo=IST)
        t0935 = datetime(2026, 12, 21, 9, 35, tzinfo=IST)
        t0936 = datetime(2026, 12, 21, 9, 36, tzinfo=IST)
        t0937 = datetime(2026, 12, 21, 9, 37, tzinfo=IST)
        t0946 = datetime(2026, 12, 21, 9, 46, tzinfo=IST)
        t0947 = datetime(2026, 12, 21, 9, 47, tzinfo=IST)

        _mark_stream_live(ctx, t0935)
        with caplog.at_level(logging.INFO):
            # Opening range (09:15-09:30): BULLCO OR=[99, 104], BEARCO OR=[99, 104].
            # BULLCO breaks out on 09:34 1m bar (alerts at 09:35!); stop uses rolling 15m low (104.0 -> 103.95).
            await _emit_ticks(
                ctx,
                [
                    Tick("NSE_EQ|BULLCO", t0915, 100.0, atp=100.0, vtt=1000),
                    Tick("NSE_EQ|BULLCO", t0925, 104.0, atp=102.0, vtt=1500),
                    Tick("NSE_EQ|BULLCO", t0930, 104.0, atp=104.0, vtt=2000),
                    Tick("NSE_EQ|BEARCO", t0915, 100.0, atp=100.0, vtt=1000),
                    Tick("NSE_EQ|BEARCO", t0925, 99.0, atp=99.5, vtt=1500),
                    Tick("NSE_EQ|BEARCO", t0930, 99.0, atp=99.5, vtt=2000),
                    Tick("NSE_INDEX|Nifty 50", t0934, 24100.0),
                    Tick("NSE_INDEX|Nifty Bank", t0934, 52200.0),
                    Tick("NSE_INDEX|Nifty IT", t0934, 39100.0),
                    Tick("NSE_FO|BULLCO_FUT", t0934, 107.0, oi=105_000, vtt=5000),
                    Tick("NSE_EQ|BULLCO", t0934, 105.2, atp=104.8, vtt=4500),
                    Tick("NSE_EQ|BULLCO", t0935, 105.2, atp=104.8, vtt=4600),
                    # Second breakout bar for BULLCO at 09:36 -> must NOT emit a duplicate alert!
                    Tick("NSE_INDEX|Nifty 50", t0936, 24100.0),
                    Tick("NSE_INDEX|Nifty Bank", t0936, 52200.0),
                    Tick("NSE_FO|BULLCO_FUT", t0936, 107.2, oi=106_000, vtt=5200),
                    Tick("NSE_EQ|BULLCO", t0936, 105.3, atp=104.9, vtt=4900),
                    Tick("NSE_EQ|BULLCO", t0937, 105.3, atp=104.9, vtt=5000),
                ],
            )
            # Market flips RED for 09:46 -> BEARCO breaks down (alerts at 09:47!)
            # Prior 09:35 bar sets rolling 15m high to 98.5 -> stop = 98.55, R = 0.60 (0.61% >= 0.5%).
            _mark_stream_live(ctx, t0947)
            await _emit_ticks(
                ctx,
                [
                    Tick("NSE_EQ|BEARCO", t0935, 98.5, atp=98.4, vtt=2500),
                    Tick("NSE_INDEX|Nifty 50", t0946, 23900.0),
                    Tick("NSE_INDEX|Nifty IT", t0946, 38800.0),
                    Tick("NSE_FO|BEARCO_FUT", t0946, 95.8, oi=110_000, vtt=6000),
                    Tick("NSE_EQ|BEARCO", t0946, 97.8, atp=98.1, vtt=8000),
                    Tick("NSE_EQ|BEARCO", t0947, 97.8, atp=98.1, vtt=8100),
                ],
            )
            await ctx.scheduler._stop_stream_job()

        signals = await ctx.repository.get_signals(_TRADING_DAY, section="INTRADAY")
        assert len(signals) == 2  # Strictly 1 alert per symbol per day
        by_sym = {s.symbol: s for s in signals}
        bull_sig = by_sym["BULLCO"]
        bear_sig = by_sym["BEARCO"]
        assert bull_sig.direction == Direction.BULLISH and bull_sig.score == 5
        assert bull_sig.timeframe == "1m"
        assert bull_sig.timestamp == t0935
        assert bull_sig.entry_price == pytest.approx(105.20)
        assert bull_sig.stop_loss == pytest.approx(103.95)
        assert bull_sig.metadata["trigger_level"] == pytest.approx(105.0)
        assert bear_sig.direction == Direction.BEARISH and bear_sig.score == -5
        assert bear_sig.timestamp == t0947

        sent_texts = [call.kwargs["text"] for call in send_message.await_args_list]
        assert len(sent_texts) == 2
        bull_text = next(t for t in sent_texts if "BULLISH SETUP: BULLCO" in t)
        assert "Alert Time: 09:35 IST | Breakout Time: 09:34 IST" in bull_text
        assert "Current Price: ₹105.20 (+0.14R past breakout level)" in bull_text
        assert "Valid until 09:45, cancel if stop price trades first" in bull_text
        assert any("BEARISH SETUP: BEARCO" in text and "Alert Time: 09:47 IST | Breakout Time: 09:46 IST" in text for text in sent_texts)
        assert all(_SECRET_TOKEN not in text for text in sent_texts)

        summary_logs = [rec.message for rec in caplog.records if "Intraday 15m summary" in rec.message]
        assert len(summary_logs) == 2
        assert "max_queue_depth=" in summary_logs[0]
        assert "dropped=" in summary_logs[0]
        assert "alert_delay_s=" in summary_logs[0]
    finally:
        await _shutdown_ctx(ctx)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("scenario", "expected_zero_factor", "expected_degraded"),
    [
        ("missing_index", "index_sector_alignment", "index_missing"),
        ("missing_future", "futures_oi_buildup", "futures_missing_contract"),
        ("incomplete_rvol", "relative_volume", "missing_rvol_baseline"),
        ("stale_future", "futures_oi_buildup", "futures_stale_quote"),
    ],
)
async def test_intraday_missing_or_stale_inputs_score_zero(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    scenario: str,
    expected_zero_factor: str,
    expected_degraded: str,
) -> None:
    monkeypatch.setattr(main, "current_trading_date", lambda: _TRADING_DAY)
    monkeypatch.setattr(premarket_mod, "current_trading_date", lambda: _TRADING_DAY)
    ctx = await build_application(_test_settings(tmp_path))
    try:
        send_message = AsyncMock()
        ctx.telegram_bot._app = SimpleNamespace(bot=SimpleNamespace(send_message=send_message))  # type: ignore[assignment]
        ctx.scheduler._clock = lambda: datetime(2026, 12, 21, 9, 35, tzinfo=IST)

        bod_records = [
            {"segment": "NSE_INDEX", "instrument_type": "INDEX", "exchange": "NSE", "instrument_key": "NSE_INDEX|Nifty 50", "trading_symbol": "Nifty 50", "name": "Nifty 50"},
            {"segment": "NSE_INDEX", "instrument_type": "INDEX", "exchange": "NSE", "instrument_key": "NSE_INDEX|Nifty Bank", "trading_symbol": "Nifty Bank", "name": "Nifty Bank"},
            {"segment": "NSE_EQ", "instrument_type": "EQ", "exchange": "NSE", "instrument_key": "NSE_EQ|TESTCO", "trading_symbol": "TESTCO", "name": "Test Co", "isin": "INE003A01013", "lot_size": 1, "tick_size": 5.0},
        ]
        if scenario != "missing_future":
            bod_records.append(
                {"segment": "NSE_FO", "instrument_type": "FUT", "exchange": "NSE", "instrument_key": "NSE_FO|TESTCO_FUT", "trading_symbol": "TESTCO26DECFUT", "name": "TESTCO", "underlying_symbol": "TESTCO", "underlying_key": "NSE_EQ|TESTCO", "expiry": _epoch_ms(2026, 12, 31), "lot_size": 100, "tick_size": 5.0}
            )

        async def fake_bod(dest: Path, **kwargs: Any) -> Path:
            return _write_bod_gz(dest, bod_records)

        async def fake_nifty(url: str, **kwargs: Any) -> list[dict[str, str]]:
            return [{"symbol": "TESTCO", "industry": "Banking", "isin": "INE003A01013"}]

        async def fake_ban(url: str, **kwargs: Any) -> list[str]:
            return []

        async def fake_contracts(client: Any, underlying_key: str) -> list[dict[str, Any]]:
            return []

        monkeypatch.setattr(premarket_mod, "download_nse_bod_file", fake_bod)
        monkeypatch.setattr(premarket_mod, "refresh_nifty50_constituents", fake_nifty)
        monkeypatch.setattr(premarket_mod, "refresh_nifty500_constituents", fake_nifty)
        monkeypatch.setattr(premarket_mod, "fetch_nse_fno_ban_list", fake_ban)
        monkeypatch.setattr(premarket_mod, "get_option_contracts", fake_contracts)

        prev_day = _TRADING_DAY - timedelta(days=1)
        sessions = 5 if scenario == "incomplete_rvol" else 10

        def rest_handler(request: httpx.Request) -> httpx.Response:
            if request.url.path == "/v2/market/holidays":
                return httpx.Response(200, json={"status": "success", "data": []})
            parts = [unquote(p) for p in request.url.raw_path.decode("ascii").strip("/").split("/")]
            key, unit = parts[2], parts[3]
            if unit == "days":
                if key == "NSE_INDEX|Nifty 50":
                    rows = _daily_rows(prev_day, 220, close=24000.0, high=24100.0, low=23900.0)
                elif key == "NSE_INDEX|Nifty Bank":
                    rows = _daily_rows(prev_day, 220, close=52000.0, high=52200.0, low=51800.0)
                elif key == "NSE_EQ|TESTCO":
                    rows = _daily_rows(prev_day, 220, close=102.0, high=105.0, low=98.0)
                elif key == "NSE_FO|TESTCO_FUT":
                    rows = _daily_rows(prev_day, 5, close=105.0, high=106.0, low=102.0, oi=100_000)
                else:
                    raise AssertionError(f"Unexpected daily key: {key}")
                return httpx.Response(200, json={"status": "success", "data": {"candles": rows}})
            return httpx.Response(
                200,
                json={"status": "success", "data": {"candles": _intraday_1m_rows(prev_day, sessions=sessions, morning_vol_per_min=100)}},
            )

        ctx.upstox_client._transport = httpx.MockTransport(rest_handler)
        await ctx.scheduler._premarket_job()

        tod_bl = await ctx.repository.get_intraday_volume_baseline("NSE_EQ|TESTCO", _TRADING_DAY)
        assert tod_bl is not None
        if scenario == "incomplete_rvol":
            assert tod_bl["is_complete"] is False
        else:
            assert tod_bl["is_complete"] is True

        t0915 = datetime(2026, 12, 21, 9, 15, tzinfo=IST)
        t0925 = datetime(2026, 12, 21, 9, 25, tzinfo=IST)
        t0930 = datetime(2026, 12, 21, 9, 30, tzinfo=IST)
        t0934 = datetime(2026, 12, 21, 9, 34, tzinfo=IST)
        t0935 = datetime(2026, 12, 21, 9, 35, tzinfo=IST)
        _mark_stream_live(ctx, t0935)

        ticks: list[Tick] = [
            Tick("NSE_EQ|TESTCO", t0915, 100.0, atp=100.0, vtt=1000),
            Tick("NSE_EQ|TESTCO", t0925, 104.0, atp=102.0, vtt=1500),
            Tick("NSE_EQ|TESTCO", t0930, 104.0, atp=104.0, vtt=2000),
            Tick("NSE_INDEX|Nifty Bank", t0934, 52200.0),
        ]
        if scenario != "missing_index":
            ticks.append(Tick("NSE_INDEX|Nifty 50", t0934, 24100.0))
        if scenario == "stale_future":
            ticks.insert(0, Tick("NSE_FO|TESTCO_FUT", t0915, 107.0, oi=105_000, vtt=5000))
        elif scenario != "missing_future":
            ticks.append(Tick("NSE_FO|TESTCO_FUT", t0934, 107.0, oi=105_000, vtt=5000))
        ticks.extend(
            [
                Tick("NSE_EQ|TESTCO", t0934, 105.2, atp=104.8, vtt=4500),
                Tick("NSE_EQ|TESTCO", t0935, 105.2, atp=104.8, vtt=4600),
            ]
        )

        with caplog.at_level(logging.INFO):
            await _emit_ticks(ctx, ticks)
            await ctx.scheduler._stop_stream_job()

        signals = await ctx.repository.get_signals(_TRADING_DAY, section="INTRADAY")
        assert len(signals) == 1
        assert signals[0].score == 4
        assert signals[0].metadata["scores"][expected_zero_factor] == 0

        summary_logs = [rec.message for rec in caplog.records if "Intraday 15m summary" in rec.message]
        assert len(summary_logs) == 1
        assert expected_degraded in summary_logs[0]
    finally:
        await _shutdown_ctx(ctx)


@pytest.mark.asyncio
@pytest.mark.parametrize("enforce_default_min_stop", [False, True])
async def test_intraday_e2e_acutaas_paise_tick_levels_and_min_stop_summary(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    enforce_default_min_stop: bool,
) -> None:
    """Reproduce live ACUTAAS tick_size=10 (paise -> Rs 0.10) through build_application()."""
    monkeypatch.setattr(main, "current_trading_date", lambda: _TRADING_DAY)
    monkeypatch.setattr(premarket_mod, "current_trading_date", lambda: _TRADING_DAY)

    overrides: dict[str, str] = {"INTRADAY_MAX_POSITION_VALUE_INR": "100000"}
    if not enforce_default_min_stop:
        overrides["INTRADAY_MIN_STOP_PCT"] = "0"
    ctx = await build_application(_test_settings(tmp_path, **overrides))
    try:
        send_message = AsyncMock()
        ctx.telegram_bot._app = SimpleNamespace(bot=SimpleNamespace(send_message=send_message))  # type: ignore[assignment]
        ctx.scheduler._clock = lambda: datetime(2026, 12, 21, 9, 35, tzinfo=IST)

        bod_records = [
            {"segment": "NSE_INDEX", "instrument_type": "INDEX", "exchange": "NSE", "instrument_key": "NSE_INDEX|Nifty 50", "trading_symbol": "Nifty 50", "name": "Nifty 50"},
            {"segment": "NSE_INDEX", "instrument_type": "INDEX", "exchange": "NSE", "instrument_key": "NSE_INDEX|Nifty IT", "trading_symbol": "Nifty IT", "name": "Nifty IT"},
            {"segment": "NSE_EQ", "instrument_type": "EQ", "exchange": "NSE", "instrument_key": "NSE_EQ|ACUTAAS", "trading_symbol": "ACUTAAS", "name": "ACUTAAS", "isin": "INE009A01ACU", "lot_size": 1, "tick_size": 10},
            {"segment": "NSE_FO", "instrument_type": "FUT", "exchange": "NSE", "instrument_key": "NSE_FO|ACUTAAS_FUT", "trading_symbol": "ACUTAAS26DECFUT", "name": "ACUTAAS", "underlying_symbol": "ACUTAAS", "underlying_key": "NSE_EQ|ACUTAAS", "expiry": _epoch_ms(2026, 12, 31), "lot_size": 100, "tick_size": 10},
        ]

        async def fake_bod(dest: Path, **kwargs: Any) -> Path:
            return _write_bod_gz(dest, bod_records)

        async def fake_nifty(url: str, **kwargs: Any) -> list[dict[str, str]]:
            return [{"symbol": "ACUTAAS", "industry": "Information Technology", "isin": "INE009A01ACU"}]

        async def fake_ban(url: str, **kwargs: Any) -> list[str]:
            return []

        async def fake_contracts(client: Any, underlying_key: str) -> list[dict[str, Any]]:
            return []

        monkeypatch.setattr(premarket_mod, "download_nse_bod_file", fake_bod)
        monkeypatch.setattr(premarket_mod, "refresh_nifty50_constituents", fake_nifty)
        monkeypatch.setattr(premarket_mod, "refresh_nifty500_constituents", fake_nifty)
        monkeypatch.setattr(premarket_mod, "fetch_nse_fno_ban_list", fake_ban)
        monkeypatch.setattr(premarket_mod, "get_option_contracts", fake_contracts)

        prev_day = _TRADING_DAY - timedelta(days=1)

        def rest_handler(request: httpx.Request) -> httpx.Response:
            if request.url.path == "/v2/market/holidays":
                return httpx.Response(200, json={"status": "success", "data": []})
            parts = [unquote(p) for p in request.url.raw_path.decode("ascii").strip("/").split("/")]
            key, unit = parts[2], parts[3]
            if unit == "days":
                if key == "NSE_INDEX|Nifty 50":
                    rows = _daily_rows(prev_day, 220, close=24000.0, high=24100.0, low=23900.0)
                elif key == "NSE_INDEX|Nifty IT":
                    rows = _daily_rows(prev_day, 220, close=39000.0, high=39200.0, low=38800.0)
                elif key == "NSE_EQ|ACUTAAS":
                    rows = _daily_rows(prev_day, 220, close=4485.0, high=4491.9, low=4460.0)
                elif key == "NSE_FO|ACUTAAS_FUT":
                    rows = _daily_rows(prev_day, 5, close=4490.0, high=4500.0, low=4470.0, oi=100_000)
                else:
                    raise AssertionError(f"Unexpected daily key: {key}")
                return httpx.Response(200, json={"status": "success", "data": {"candles": rows}})
            return httpx.Response(
                200,
                json={"status": "success", "data": {"candles": _intraday_1m_rows(prev_day, sessions=10, morning_vol_per_min=100)}},
            )

        ctx.upstox_client._transport = httpx.MockTransport(rest_handler)
        await ctx.scheduler._premarket_job()
        send_message.reset_mock()

        eq = await ctx.repository.get_instrument("NSE_EQ|ACUTAAS")
        fut = await ctx.repository.get_instrument("NSE_FO|ACUTAAS_FUT")
        assert eq is not None and eq.tick_size == 0.10
        assert fut is not None and fut.tick_size == 0.10

        t0915 = datetime(2026, 12, 21, 9, 15, tzinfo=IST)
        t0925 = datetime(2026, 12, 21, 9, 25, tzinfo=IST)
        t0930 = datetime(2026, 12, 21, 9, 30, tzinfo=IST)
        t0934 = datetime(2026, 12, 21, 9, 34, tzinfo=IST)
        t0935 = datetime(2026, 12, 21, 9, 35, tzinfo=IST)
        _mark_stream_live(ctx, t0935)

        # entry = 4492.0, stop = 4475.6 (R = 16.4, 0.365% < 0.5% default min stop).
        # Current price 4495.0 is (4495.0 - 4492.0)/16.4 = 0.183R (<= 0.3R chase limit).
        with caplog.at_level(logging.INFO):
            await _emit_ticks(
                ctx,
                [
                    Tick("NSE_EQ|ACUTAAS", t0915, 4480.0, atp=4480.0, vtt=1000),
                    Tick("NSE_EQ|ACUTAAS", t0925, 4490.0, atp=4482.0, vtt=1500),
                    Tick("NSE_EQ|ACUTAAS", t0930, 4475.7, atp=4480.0, vtt=2000),
                    Tick("NSE_INDEX|Nifty 50", t0934, 24100.0),
                    Tick("NSE_INDEX|Nifty IT", t0934, 39100.0),
                    Tick("NSE_FO|ACUTAAS_FUT", t0934, 4510.0, oi=105_000, vtt=5000),
                    Tick("NSE_EQ|ACUTAAS", t0934, 4495.0, atp=4480.0, vtt=4500),
                    Tick("NSE_EQ|ACUTAAS", t0935, 4495.0, atp=4481.0, vtt=4600),
                ],
            )
            await ctx.scheduler._stop_stream_job()

        signals = await ctx.repository.get_signals(_TRADING_DAY, section="INTRADAY")
        summary_logs = [rec.message for rec in caplog.records if "Intraday 15m summary" in rec.message]
        assert len(summary_logs) == 1

        if enforce_default_min_stop:
            assert signals == []
            assert send_message.await_count == 0
            assert "skipped=1" in summary_logs[0]
            assert "'stop_too_tight': 1" in summary_logs[0]
        else:
            assert len(signals) == 1
            sig = signals[0]
            assert sig.symbol == "ACUTAAS"
            assert sig.timestamp == t0935
            assert sig.entry_price == pytest.approx(4495.0)
            assert sig.metadata["trigger_level"] == pytest.approx(4491.9)
            assert sig.metadata["trigger_level_entry"] == pytest.approx(4492.0)
            assert sig.stop_loss == pytest.approx(4475.6)
            assert sig.target_1 == pytest.approx(4533.8)
            assert sig.suggested_qty == 22  # capped by Rs 1,00,000 / 4495 (risk qty would be 51)
            assert sig.metadata["futures_oi"] == 105_000
            assert sig.metadata["futures_oi_change"] == 5_000

            alert_text = send_message.await_args.kwargs["text"]
            assert "Alert Time: 09:35 IST | Breakout Time: 09:34 IST" in alert_text
            assert "Current Price: ₹4,495.00 (+0.18R past breakout level)" in alert_text
            assert "<b>Entry Trigger: ₹4,495.00</b>" in alert_text
            assert "Valid until 09:45, cancel if stop price trades first" in alert_text
            assert "<b>Stop-Loss: ₹4,475.60</b>" in alert_text
            assert "<b>Target (1:2): ₹4,533.80</b>" in alert_text
            assert "Kite MIS Quantity: 22" in alert_text
            assert "Position Value: ₹98,890.00" in alert_text
            assert "Futures OI: 1,05,000" in alert_text
            assert "OI Change: 5,000" in alert_text
            assert "Futures OI: N/A" not in alert_text
    finally:
        await _shutdown_ctx(ctx)


@pytest.mark.asyncio
async def test_intraday_e2e_no_orb_chase_skip_tod_rvol_and_nifty500_sector(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Verify mandatory ORB, chase skip, TOD cumulative RVOL, non-Nifty-50 Nifty 500 sector mapping, and unmapped warning."""
    monkeypatch.setattr(main, "current_trading_date", lambda: _TRADING_DAY)
    monkeypatch.setattr(premarket_mod, "current_trading_date", lambda: _TRADING_DAY)
    ctx = await build_application(_test_settings(tmp_path))
    try:
        send_message = AsyncMock()
        ctx.telegram_bot._app = SimpleNamespace(bot=SimpleNamespace(send_message=send_message))  # type: ignore[assignment]
        ctx.scheduler._clock = lambda: datetime(2026, 12, 21, 9, 35, tzinfo=IST)

        # NONNIFTY is F&O-only (NOT in Nifty 50 CSV), mapped to Nifty IT via Nifty 500 CSV.
        # CHASECO is F&O-only, mapped to Nifty IT via Nifty 500 CSV (will exceed 0.3R chase cap).
        # UNMAPPED is F&O-only, industry "Chemicals" -> logged as unmapped.
        bod_records = [
            {"segment": "NSE_INDEX", "instrument_type": "INDEX", "exchange": "NSE", "instrument_key": "NSE_INDEX|Nifty 50", "trading_symbol": "Nifty 50", "name": "Nifty 50"},
            {"segment": "NSE_INDEX", "instrument_type": "INDEX", "exchange": "NSE", "instrument_key": "NSE_INDEX|Nifty IT", "trading_symbol": "Nifty IT", "name": "Nifty IT"},
            {"segment": "NSE_EQ", "instrument_type": "EQ", "exchange": "NSE", "instrument_key": "NSE_EQ|NONNIFTY", "trading_symbol": "NONNIFTY", "name": "Non Nifty IT", "isin": "INE101A01011", "lot_size": 1, "tick_size": 5.0},
            {"segment": "NSE_EQ", "instrument_type": "EQ", "exchange": "NSE", "instrument_key": "NSE_EQ|CHASECO", "trading_symbol": "CHASECO", "name": "Chase Co", "isin": "INE102A01012", "lot_size": 1, "tick_size": 5.0},
            {"segment": "NSE_EQ", "instrument_type": "EQ", "exchange": "NSE", "instrument_key": "NSE_EQ|NOORBCO", "trading_symbol": "NOORBCO", "name": "No Orb Co", "isin": "INE103A01013", "lot_size": 1, "tick_size": 5.0},
            {"segment": "NSE_EQ", "instrument_type": "EQ", "exchange": "NSE", "instrument_key": "NSE_EQ|UNMAPPED", "trading_symbol": "UNMAPPED", "name": "Chem Co", "isin": "INE104A01014", "lot_size": 1, "tick_size": 5.0},
            {"segment": "NSE_FO", "instrument_type": "FUT", "exchange": "NSE", "instrument_key": "NSE_FO|NONNIFTY_FUT", "trading_symbol": "NONNIFTY26DECFUT", "name": "NONNIFTY", "underlying_symbol": "NONNIFTY", "underlying_key": "NSE_EQ|NONNIFTY", "expiry": _epoch_ms(2026, 12, 31), "lot_size": 100, "tick_size": 5.0},
            {"segment": "NSE_FO", "instrument_type": "FUT", "exchange": "NSE", "instrument_key": "NSE_FO|CHASECO_FUT", "trading_symbol": "CHASECO26DECFUT", "name": "CHASECO", "underlying_symbol": "CHASECO", "underlying_key": "NSE_EQ|CHASECO", "expiry": _epoch_ms(2026, 12, 31), "lot_size": 100, "tick_size": 5.0},
            {"segment": "NSE_FO", "instrument_type": "FUT", "exchange": "NSE", "instrument_key": "NSE_FO|NOORBCO_FUT", "trading_symbol": "NOORBCO26DECFUT", "name": "NOORBCO", "underlying_symbol": "NOORBCO", "underlying_key": "NSE_EQ|NOORBCO", "expiry": _epoch_ms(2026, 12, 31), "lot_size": 100, "tick_size": 5.0},
            {"segment": "NSE_FO", "instrument_type": "FUT", "exchange": "NSE", "instrument_key": "NSE_FO|UNMAPPED_FUT", "trading_symbol": "UNMAPPED26DECFUT", "name": "UNMAPPED", "underlying_symbol": "UNMAPPED", "underlying_key": "NSE_EQ|UNMAPPED", "expiry": _epoch_ms(2026, 12, 31), "lot_size": 100, "tick_size": 5.0},
        ]

        async def fake_bod(dest: Path, **kwargs: Any) -> Path:
            return _write_bod_gz(dest, bod_records)

        async def fake_nifty50(url: str, **kwargs: Any) -> list[dict[str, str]]:
            return []  # None of these stocks are in Nifty 50!

        async def fake_nifty500(url: str, **kwargs: Any) -> list[dict[str, str]]:
            return [
                {"symbol": "NONNIFTY", "industry": "Information Technology", "isin": "INE101A01011"},
                {"symbol": "CHASECO", "industry": "Information Technology", "isin": "INE102A01012"},
                {"symbol": "NOORBCO", "industry": "Information Technology", "isin": "INE103A01013"},
                {"symbol": "UNMAPPED", "industry": "Diversified", "isin": "INE104A01014"},
            ]

        async def fake_ban(url: str, **kwargs: Any) -> list[str]:
            return []

        async def fake_contracts(client: Any, underlying_key: str) -> list[dict[str, Any]]:
            return []

        monkeypatch.setattr(premarket_mod, "download_nse_bod_file", fake_bod)
        monkeypatch.setattr(premarket_mod, "refresh_nifty50_constituents", fake_nifty50)
        monkeypatch.setattr(premarket_mod, "refresh_nifty500_constituents", fake_nifty500)
        monkeypatch.setattr(premarket_mod, "fetch_nse_fno_ban_list", fake_ban)
        monkeypatch.setattr(premarket_mod, "get_option_contracts", fake_contracts)

        prev_day = _TRADING_DAY - timedelta(days=1)

        def rest_handler(request: httpx.Request) -> httpx.Response:
            if request.url.path == "/v2/market/holidays":
                return httpx.Response(200, json={"status": "success", "data": []})
            parts = [unquote(p) for p in request.url.raw_path.decode("ascii").strip("/").split("/")]
            key, unit = parts[2], parts[3]
            if unit == "days":
                if key == "NSE_INDEX|Nifty 50":
                    rows = _daily_rows(prev_day, 220, close=24000.0, high=24100.0, low=23900.0)
                elif key == "NSE_INDEX|Nifty IT":
                    rows = _daily_rows(prev_day, 220, close=39000.0, high=39200.0, low=38800.0)
                elif key.startswith("NSE_EQ|"):
                    rows = _daily_rows(prev_day, 220, close=102.0, high=105.0, low=98.0)
                else:
                    rows = _daily_rows(prev_day, 5, close=105.0, high=106.0, low=102.0, oi=100_000)
                return httpx.Response(200, json={"status": "success", "data": {"candles": rows}})
            # Huge afternoon spike (50,000) must NOT inflate morning 09:34 baseline (20 * 100 = 2,000)!
            return httpx.Response(
                200,
                json={"status": "success", "data": {"candles": _intraday_1m_rows(prev_day, sessions=10, morning_vol_per_min=100, afternoon_vol=50_000)}},
            )

        ctx.upstox_client._transport = httpx.MockTransport(rest_handler)
        with caplog.at_level(logging.WARNING):
            pm_res = await ctx.scheduler._premarket_job()
        send_message.reset_mock()

        assert pm_res["mapped_sector_count"] == 3
        assert pm_res["fallback_sector_count"] == 1
        assert pm_res["unmapped_sector_count"] == 0
        fallback_inst = await ctx.repository.get_instrument("NSE_EQ|UNMAPPED")
        assert fallback_inst is not None and fallback_inst.sector == "Nifty 50 (fallback)"
        assert fallback_inst.sector_index_key == "NSE_INDEX|Nifty 50"
        non_nifty = await ctx.repository.get_instrument("NSE_EQ|NONNIFTY")
        assert non_nifty is not None and non_nifty.sector == "Nifty IT" and non_nifty.sector_index_key == "NSE_INDEX|Nifty IT"

        t0915 = datetime(2026, 12, 21, 9, 15, tzinfo=IST)
        t0925 = datetime(2026, 12, 21, 9, 25, tzinfo=IST)
        t0930 = datetime(2026, 12, 21, 9, 30, tzinfo=IST)
        t0934 = datetime(2026, 12, 21, 9, 34, tzinfo=IST)
        t0935 = datetime(2026, 12, 21, 9, 35, tzinfo=IST)
        _mark_stream_live(ctx, t0935)

        caplog.clear()
        with caplog.at_level(logging.INFO):
            await _emit_ticks(
                ctx,
                [
                    Tick("NSE_INDEX|Nifty 50", t0934, 24100.0),
                    Tick("NSE_INDEX|Nifty IT", t0934, 39100.0),
                    Tick("NSE_FO|NONNIFTY_FUT", t0934, 107.0, oi=105_000, vtt=5000),
                    Tick("NSE_FO|CHASECO_FUT", t0934, 107.0, oi=105_000, vtt=5000),
                    Tick("NSE_FO|NOORBCO_FUT", t0934, 107.0, oi=105_000, vtt=5000),
                    # NONNIFTY: breaks PDH 105.0 at 09:34, alerts at 09:35; cum vol 4500 / 2000 = 2.25x (ignores 50k afternoon bar!)
                    Tick("NSE_EQ|NONNIFTY", t0915, 100.0, atp=100.0, vtt=1000),
                    Tick("NSE_EQ|NONNIFTY", t0925, 104.0, atp=102.0, vtt=1500),
                    Tick("NSE_EQ|NONNIFTY", t0930, 104.0, atp=104.0, vtt=2000),
                    Tick("NSE_EQ|NONNIFTY", t0934, 105.2, atp=104.8, vtt=4500),
                    Tick("NSE_EQ|NONNIFTY", t0935, 105.2, atp=104.8, vtt=4600),
                    # CHASECO: entry=105.05, stop=103.95 (R=1.10); 09:35 price=106.0 -> +0.86R > 0.3R -> chase skip!
                    Tick("NSE_EQ|CHASECO", t0915, 100.0, atp=100.0, vtt=1000),
                    Tick("NSE_EQ|CHASECO", t0925, 104.0, atp=102.0, vtt=1500),
                    Tick("NSE_EQ|CHASECO", t0930, 104.0, atp=104.0, vtt=2000),
                    Tick("NSE_EQ|CHASECO", t0934, 105.2, atp=104.8, vtt=4500),
                    Tick("NSE_EQ|CHASECO", t0935, 106.0, atp=104.8, vtt=4600),
                    # NOORBCO: score +4 from index/sector + VWAP + RVOL + OI, close 104.8 <= PDH 105.0 -> no_orb_breakout!
                    Tick("NSE_EQ|NOORBCO", t0915, 100.0, atp=100.0, vtt=1000),
                    Tick("NSE_EQ|NOORBCO", t0925, 104.0, atp=102.0, vtt=1500),
                    Tick("NSE_EQ|NOORBCO", t0930, 104.0, atp=104.0, vtt=2000),
                    Tick("NSE_EQ|NOORBCO", t0934, 104.8, atp=104.4, vtt=4500),
                    Tick("NSE_EQ|NOORBCO", t0935, 104.8, atp=104.4, vtt=4600),
                ],
            )
            await ctx.scheduler._stop_stream_job()

        signals = await ctx.repository.get_signals(_TRADING_DAY, section="INTRADAY")
        assert [s.symbol for s in signals] == ["NONNIFTY"]
        sig = signals[0]
        assert sig.score == 5
        assert sig.metadata["scores"]["index_sector_alignment"] == 1
        assert sig.metadata["scores"]["relative_volume"] == 1
        assert sig.metadata["rvol"] == pytest.approx(2.25)

        summary_logs = [rec.message for rec in caplog.records if "Intraday 15m summary" in rec.message]
        assert len(summary_logs) == 1
        assert "'chase_exceeded': 1" in summary_logs[0]
        assert "'no_orb_breakout': 1" in summary_logs[0]
        assert "signals=1" in summary_logs[0]
    finally:
        await _shutdown_ctx(ctx)
