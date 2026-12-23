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


def _intraday_15m_rows(day: date, count: int, volume: int = 1000) -> list[list[object]]:
    start = datetime.combine(day, datetime.min.time(), tzinfo=IST) + timedelta(hours=9, minutes=15)
    rows: list[list[object]] = []
    for i in range(count):
        ts = start + timedelta(minutes=15 * i)
        rows.append([ts.isoformat(), 100.0, 101.0, 99.0, 100.5, volume])
    rows.reverse()
    return rows


async def _emit_ticks(ctx: ApplicationContext, ticks: list[Tick]) -> None:
    for tick in ticks:
        ctx.stream_manager._last_tick_ts = tick.timestamp
        emitted = ctx.aggregator.process_tick(tick)
        for bar in emitted:
            if bar.interval == "15m":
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
        ctx.scheduler._clock = lambda: datetime(2026, 12, 21, 9, 45, tzinfo=IST)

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
                    json={"status": "success", "data": {"candles": _intraday_15m_rows(prev_day, 25, volume=1000)}},
                )
            raise AssertionError(f"Unexpected candle unit: {unit}")

        ctx.upstox_client._transport = httpx.MockTransport(rest_handler)

        # Run premarket twice on the same day -> no duplicate/conflicting rows.
        res1 = await ctx.scheduler._premarket_job()
        res2 = await ctx.scheduler._premarket_job()
        assert res1["baseline_count"] == 2
        assert res2["baseline_count"] == 2

        bl_count = await ctx.database.fetch_one("SELECT COUNT(*) FROM daily_baselines")
        oi_count = await ctx.database.fetch_one("SELECT COUNT(*) FROM futures_oi_history")
        inst_count = await ctx.database.fetch_one("SELECT COUNT(*) FROM instruments")
        assert bl_count is not None and int(bl_count[0]) == 5  # 3 indices + 2 equities
        assert oi_count is not None and int(oi_count[0]) == 10  # 2 futures * 5 days
        assert inst_count is not None and int(inst_count[0]) == 7

        bull_bl = await ctx.repository.get_daily_baseline("NSE_EQ|BULLCO", _TRADING_DAY)
        assert bull_bl is not None
        assert bull_bl["pdh"] == 105.0 and bull_bl["pdl"] == 98.0
        assert bull_bl["rvol_baseline_volume"] == pytest.approx(1000.0)
        nifty_bl = await ctx.repository.get_daily_baseline("NSE_INDEX|Nifty 50", _TRADING_DAY)
        assert nifty_bl is not None and nifty_bl["pdc"] == 24000.0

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

        # Feed ticks across 09:15 (OR), 09:30 (BULLCO +5), and 09:45 (BEARCO -5).
        t0915 = datetime(2026, 12, 21, 9, 15, tzinfo=IST)
        t0925 = datetime(2026, 12, 21, 9, 25, tzinfo=IST)
        t0930 = datetime(2026, 12, 21, 9, 30, tzinfo=IST)
        t0944 = datetime(2026, 12, 21, 9, 44, tzinfo=IST)
        t0945 = datetime(2026, 12, 21, 9, 45, tzinfo=IST)
        t0959 = datetime(2026, 12, 21, 9, 59, tzinfo=IST)
        t1000 = datetime(2026, 12, 21, 10, 0, tzinfo=IST)

        _mark_stream_live(ctx, t0945)
        with caplog.at_level(logging.INFO):
            # Opening range (09:15-09:30): BULLCO OR=[99, 104], BEARCO OR=[99, 104].
            await _emit_ticks(
                ctx,
                [
                    Tick("NSE_EQ|BULLCO", t0915, 100.0, atp=100.0, vtt=1000),
                    Tick("NSE_EQ|BULLCO", t0925, 104.0, atp=102.0, vtt=1500),
                    Tick("NSE_EQ|BULLCO", t0930, 104.0, atp=104.5, vtt=2000),
                    Tick("NSE_EQ|BEARCO", t0915, 100.0, atp=100.0, vtt=1000),
                    Tick("NSE_EQ|BEARCO", t0925, 99.0, atp=99.5, vtt=1500),
                    Tick("NSE_EQ|BEARCO", t0930, 99.5, atp=99.5, vtt=2000),
                    # Nifty GREEN (24100 > 24000, no feed cp to prove stored pdc works), Bank GREEN (52200 > 52000), IT GREEN
                    Tick("NSE_INDEX|Nifty 50", t0944, 24100.0),
                    Tick("NSE_INDEX|Nifty Bank", t0944, 52200.0),
                    Tick("NSE_INDEX|Nifty IT", t0944, 39100.0),
                    # BULLCO long buildup (107 > 105, OI 105000 > 100000)
                    Tick("NSE_FO|BULLCO_FUT", t0944, 107.0, oi=105_000, vtt=5000),
                    # BULLCO breakout 09:30-09:45 (close 106.5 > ORH 104 & PDH 105, ATP 105, vol 2500 >= 1500)
                    Tick("NSE_EQ|BULLCO", t0944, 106.5, atp=105.0, vtt=4500),
                    Tick("NSE_EQ|BULLCO", t0945, 106.8, atp=105.1, vtt=4600),
                    # BEARCO stays inside range during 09:30-09:45 (evaluated, no signal)
                    Tick("NSE_EQ|BEARCO", t0944, 100.0, atp=99.8, vtt=2500),
                    Tick("NSE_EQ|BEARCO", t0945, 99.5, atp=99.7, vtt=2600),
                ],
            )
            # Market flips RED for 09:45-10:00 -> BEARCO breaks down with short buildup
            _mark_stream_live(ctx, t1000)
            await _emit_ticks(
                ctx,
                [
                    Tick("NSE_INDEX|Nifty 50", t0959, 23900.0),
                    Tick("NSE_INDEX|Nifty IT", t0959, 38800.0),
                    Tick("NSE_FO|BEARCO_FUT", t0959, 95.8, oi=110_000, vtt=6000),
                    Tick("NSE_EQ|BEARCO", t0959, 96.0, atp=97.5, vtt=5600),
                    Tick("NSE_EQ|BEARCO", t1000, 95.9, atp=97.4, vtt=5700),
                ],
            )
            await ctx.scheduler._stop_stream_job()

        signals = await ctx.repository.get_signals(_TRADING_DAY, section="INTRADAY")
        assert {(s.symbol, s.direction, s.score) for s in signals} == {
            ("BULLCO", Direction.BULLISH, 5),
            ("BEARCO", Direction.BEARISH, -5),
        }

        sent_texts = [call.kwargs["text"] for call in send_message.await_args_list]
        assert any("BULLISH SETUP: BULLCO" in text for text in sent_texts)
        assert any("BEARISH SETUP: BEARCO" in text for text in sent_texts)
        assert all(_SECRET_TOKEN not in text for text in sent_texts)

        summary_logs = [rec.message for rec in caplog.records if "Intraday 15m summary" in rec.message]
        assert len(summary_logs) == 2
        assert any("2026-12-21T09:30:00+05:30" in msg and "evaluated=2" in msg and "signals=1" in msg for msg in summary_logs)
        assert any("2026-12-21T09:45:00+05:30" in msg and "evaluated=1" in msg and "signals=1" in msg for msg in summary_logs)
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
        ctx.scheduler._clock = lambda: datetime(2026, 12, 21, 9, 45, tzinfo=IST)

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
        monkeypatch.setattr(premarket_mod, "fetch_nse_fno_ban_list", fake_ban)
        monkeypatch.setattr(premarket_mod, "get_option_contracts", fake_contracts)

        prev_day = _TRADING_DAY - timedelta(days=1)
        bars_15m_count = 10 if scenario == "incomplete_rvol" else 25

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
                json={"status": "success", "data": {"candles": _intraday_15m_rows(prev_day, bars_15m_count, volume=1000)}},
            )

        ctx.upstox_client._transport = httpx.MockTransport(rest_handler)
        await ctx.scheduler._premarket_job()

        bl = await ctx.repository.get_daily_baseline("NSE_EQ|TESTCO", _TRADING_DAY)
        assert bl is not None
        if scenario == "incomplete_rvol":
            assert bl["rvol_baseline_volume"] is None
        else:
            assert bl["rvol_baseline_volume"] == pytest.approx(1000.0)

        t0915 = datetime(2026, 12, 21, 9, 15, tzinfo=IST)
        t0925 = datetime(2026, 12, 21, 9, 25, tzinfo=IST)
        t0930 = datetime(2026, 12, 21, 9, 30, tzinfo=IST)
        t0944 = datetime(2026, 12, 21, 9, 44, tzinfo=IST)
        t0945 = datetime(2026, 12, 21, 9, 45, tzinfo=IST)
        _mark_stream_live(ctx, t0945)

        ticks: list[Tick] = [
            Tick("NSE_EQ|TESTCO", t0915, 100.0, atp=100.0, vtt=1000),
            Tick("NSE_EQ|TESTCO", t0925, 104.0, atp=102.0, vtt=1500),
            Tick("NSE_EQ|TESTCO", t0930, 104.0, atp=104.5, vtt=2000),
            Tick("NSE_INDEX|Nifty Bank", t0944, 52200.0),
        ]
        if scenario != "missing_index":
            ticks.append(Tick("NSE_INDEX|Nifty 50", t0944, 24100.0))
        if scenario == "stale_future":
            # Last tick before 09:30 candle start -> must be treated as stale
            ticks.insert(0, Tick("NSE_FO|TESTCO_FUT", t0915, 107.0, oi=105_000, vtt=5000))
        elif scenario != "missing_future":
            ticks.append(Tick("NSE_FO|TESTCO_FUT", t0944, 107.0, oi=105_000, vtt=5000))
        ticks.extend(
            [
                Tick("NSE_EQ|TESTCO", t0944, 106.5, atp=105.0, vtt=4500),
                Tick("NSE_EQ|TESTCO", t0945, 106.8, atp=105.1, vtt=4600),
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
        ctx.scheduler._clock = lambda: datetime(2026, 12, 21, 9, 45, tzinfo=IST)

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
                json={"status": "success", "data": {"candles": _intraday_15m_rows(prev_day, 25, volume=1000)}},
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
        t0944 = datetime(2026, 12, 21, 9, 44, tzinfo=IST)
        t0945 = datetime(2026, 12, 21, 9, 45, tzinfo=IST)
        _mark_stream_live(ctx, t0945)

        # With tick_size=0.10: max(ORH=4490.0, PDH=4491.9) -> entry=4492.0
        # min(ATP=4480.0, low=4475.7) -> stop=4475.6, target_1=4524.8 (~4492/4476/4525)
        # (With old buggy tick_size=10.0 this produced 4510 / 4460 / 4610.)
        # Stop distance is 16.4 / 4492.0 = 0.365% (< default 0.5% min stop).
        with caplog.at_level(logging.INFO):
            await _emit_ticks(
                ctx,
                [
                    Tick("NSE_EQ|ACUTAAS", t0915, 4480.0, atp=4480.0, vtt=1000),
                    Tick("NSE_EQ|ACUTAAS", t0925, 4490.0, atp=4482.0, vtt=1500),
                    Tick("NSE_EQ|ACUTAAS", t0930, 4475.7, atp=4480.0, vtt=2000),
                    Tick("NSE_INDEX|Nifty 50", t0944, 24100.0),
                    Tick("NSE_INDEX|Nifty IT", t0944, 39100.0),
                    Tick("NSE_FO|ACUTAAS_FUT", t0944, 4510.0, oi=105_000, vtt=5000),
                    Tick("NSE_EQ|ACUTAAS", t0944, 4505.0, atp=4480.0, vtt=4500),
                    Tick("NSE_EQ|ACUTAAS", t0945, 4506.0, atp=4481.0, vtt=4600),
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
            assert sig.entry_price == pytest.approx(4492.0)
            assert sig.stop_loss == pytest.approx(4475.6)
            assert sig.target_1 == pytest.approx(4524.8)
            assert sig.suggested_qty == 22  # capped by Rs 1,00,000 / 4492 (risk qty would be 60)
            assert sig.metadata["futures_oi"] == 105_000
            assert sig.metadata["futures_oi_change"] == 5_000

            alert_text = send_message.await_args.kwargs["text"]
            assert "Entry Trigger: <b>₹4,492.00</b>" in alert_text
            assert "Stop-Loss: ₹4,475.60" in alert_text
            assert "Target (1:2): ₹4,524.80" in alert_text
            assert "Kite MIS Quantity: 22" in alert_text
            assert "Position Value: ₹98,824.00" in alert_text
            assert "Futures OI: 1,05,000" in alert_text
            assert "OI Change: 5,000" in alert_text
            assert "Futures OI: N/A" not in alert_text
    finally:
        await _shutdown_ctx(ctx)
