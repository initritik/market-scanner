"""End-to-end tests for SwingScanner wiring through build_application()."""

from __future__ import annotations

import logging
from datetime import date, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock
from urllib.parse import unquote

import httpx
import pytest

import main
from common.clock import IST
from common.models import Direction, Instrument
from config import Settings, load_settings
from jobs.premarket import _DAILY_CALENDAR_LOOKBACK_DAYS
from main import ApplicationContext, build_application

_SECRET_TOKEN = "super-secret-upstox-token-12345"
_TRADING_DAY = date(2026, 12, 23)  # Wednesday


def _test_settings(tmp_path: Path) -> Settings:
    return load_settings(
        {
            "UPSTOX_ACCESS_TOKEN": _SECRET_TOKEN,
            "UPSTOX_TOKEN_EXPIRES_AT": "2027-02-01T03:30:00+05:30",
            "TELEGRAM_BOT_TOKEN": "123456:ABCDEFGHijklmnopqrstuvwxyz12345",
            "TELEGRAM_CHAT_ID": "999999",
            "DATABASE_PATH": str(tmp_path / "storage" / "scanner.db"),
            "LOG_PATH": str(tmp_path / "logs" / "scanner.log"),
            "UPSTOX_MIN_REQUEST_INTERVAL_SECONDS": "0.01",
            "MAX_API_RETRIES": "0",
            "SWING_RISK_INR": "2500",
            "SWING_MAX_POSITION_VALUE_INR": "100000",
        }
    )


async def _shutdown_ctx(ctx: ApplicationContext) -> None:
    await ctx.scheduler.shutdown()
    await ctx.stream_manager.stop()
    await ctx.upstox_client.close()
    await ctx.database.close()


def _candle_rows_ending_on(end_day: date, rows_spec: list[tuple[float, float, float, float, int]]) -> list[list[object]]:
    """Build newest-first Upstox candle arrays ending on ``end_day`` (one bar per calendar day)."""
    start_day = end_day - timedelta(days=len(rows_spec) - 1)
    rows: list[list[object]] = []
    for idx, (open_p, high_p, low_p, close_p, vol) in enumerate(rows_spec):
        bar_day = start_day + timedelta(days=idx)
        ts = f"{bar_day.isoformat()}T00:00:00+05:30"
        rows.append([ts, open_p, high_p, low_p, close_p, vol])
    rows.reverse()
    return rows


def _bullish_rows(count: int = 220) -> list[tuple[float, float, float, float, int]]:
    rows: list[tuple[float, float, float, float, int]] = []
    price = 100.0
    for i in range(count):
        if i == count - 1:
            price += 2.5
            vol = 5000
        elif i % 3 == 0:
            price -= 1.2
            vol = 1000
        else:
            price += 1.0
            vol = 1000
        price = round(price, 2)
        open_p = round(price - 0.3, 2)
        rows.append((open_p, round(price + 1.0, 2), round(open_p - 1.0, 2), price, vol))
    return rows


def _bearish_rows(count: int = 220) -> list[tuple[float, float, float, float, int]]:
    rows: list[tuple[float, float, float, float, int]] = []
    price = 500.0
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
        rows.append((open_p, round(open_p + 1.0, 2), round(price - 1.0, 2), price, vol))
    return rows


def _flat_rows(price: float, count: int = 220) -> list[tuple[float, float, float, float, int]]:
    return [(price, price + 1.0, price - 1.0, price, 10_000) for _ in range(count)]


def _parse_upstox_candle_path(raw_path: str) -> tuple[str, str, str | None, str | None]:
    """Return ``(kind, instrument_key, to_date, from_date)`` for mocked V3 candle endpoints."""
    parts = [unquote(p) for p in raw_path.strip("/").split("/")]
    if len(parts) == 6 and parts[:2] == ["v3", "historical-candle"] and parts[2] == "intraday":
        return "intraday", parts[3], None, None
    if len(parts) == 7 and parts[:2] == ["v3", "historical-candle"]:
        return "historical", parts[2], parts[5], parts[6]
    raise AssertionError(f"Unexpected Upstox request path: {raw_path}")


def _base_indices() -> tuple[Instrument, Instrument]:
    nifty = Instrument(
        instrument_key="NSE_INDEX|NIFTY50_CUSTOM",
        segment="NSE_INDEX",
        instrument_type="INDEX",
        exchange="NSE",
        trading_symbol="NIFTY50",
        name="Nifty 50",
        active=True,
    )
    bank = Instrument(
        instrument_key="NSE_INDEX|NIFTYBANK_CUSTOM",
        segment="NSE_INDEX",
        instrument_type="INDEX",
        exchange="NSE",
        trading_symbol="NIFTYBANK",
        name="Nifty Bank",
        active=True,
    )
    return nifty, bank


def _equity(symbol: str, sector_key: str) -> Instrument:
    return Instrument(
        instrument_key=f"NSE_EQ|{symbol}",
        segment="NSE_EQ",
        instrument_type="EQ",
        exchange="NSE",
        trading_symbol=symbol,
        name=symbol,
        lot_size=1,
        tick_size=0.05,
        sector="Nifty Bank",
        sector_index_key=sector_key,
        active=True,
    )


@pytest.mark.asyncio
async def test_swing_eod_scan_end_to_end_merges_today_handles_failure_and_stale(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    monkeypatch.setattr(main, "current_trading_date", lambda: _TRADING_DAY)
    ctx = await build_application(_test_settings(tmp_path))
    try:
        ctx.scheduler._clock = lambda: datetime(2026, 12, 23, 15, 45, tzinfo=IST)
        send_message = AsyncMock()
        ctx.telegram_bot._app = SimpleNamespace(bot=SimpleNamespace(send_message=send_message))  # type: ignore[assignment]

        acquire_calls = 0
        orig_acquire = ctx.upstox_client._rate_limiter.acquire

        async def tracked_acquire() -> float:
            nonlocal acquire_calls
            acquire_calls += 1
            return await orig_acquire()

        monkeypatch.setattr(ctx.upstox_client._rate_limiter, "acquire", tracked_acquire)

        nifty, bank = _base_indices()
        bull = _equity("BULLCO", bank.instrument_key)
        bear = _equity("BEARCO", bank.instrument_key)
        cash_bear = _equity("CASHBEAR", bank.instrument_key)
        fail_co = _equity("FAILCO", bank.instrument_key)
        stale_co = _equity("STALECO", bank.instrument_key)

        bear_fut = Instrument(
            instrument_key="NSE_FO|BEARCO26DECFUT",
            segment="NSE_FO",
            instrument_type="FUT",
            exchange="NSE",
            trading_symbol="BEARCO26DECFUT",
            name="BEARCO Dec Future",
            underlying_symbol="BEARCO",
            underlying_key=bear.instrument_key,
            expiry_date=date(2026, 12, 31),
            lot_size=250,
            tick_size=0.05,
            active=True,
        )
        expired_cash_fut = Instrument(
            instrument_key="NSE_FO|CASHBEAR26NOVFUT",
            segment="NSE_FO",
            instrument_type="FUT",
            exchange="NSE",
            trading_symbol="CASHBEAR26NOVFUT",
            name="CASHBEAR Expired Future",
            underlying_symbol="CASHBEAR",
            underlying_key=cash_bear.instrument_key,
            expiry_date=date(2026, 11, 26),
            lot_size=250,
            tick_size=0.05,
            active=True,
        )
        await ctx.repository.upsert_instruments(
            [nifty, bank, bull, bear, cash_bear, fail_co, stale_co, bear_fut, expired_cash_fut]
        )
        await ctx.repository.save_fno_ban_status(_TRADING_DAY, fetched_ok=True, banned_symbols=[])

        bull_all = _candle_rows_ending_on(_TRADING_DAY, _bullish_rows(220))
        bear_all = _candle_rows_ending_on(_TRADING_DAY, _bearish_rows(220))
        nifty_all = _candle_rows_ending_on(_TRADING_DAY, _flat_rows(24000.0, 220))
        bank_all = _candle_rows_ending_on(_TRADING_DAY, _flat_rows(52000.0, 220))

        expected_start = (_TRADING_DAY - timedelta(days=1) - timedelta(days=_DAILY_CALENDAR_LOOKBACK_DAYS)).isoformat()
        requests_seen: list[tuple[str, str]] = []

        def handler(request: httpx.Request) -> httpx.Response:
            assert request.headers["Authorization"] == f"Bearer {_SECRET_TOKEN}"
            kind, key, to_dt, from_dt = _parse_upstox_candle_path(request.url.raw_path.decode("ascii"))
            requests_seen.append((kind, key))
            if kind == "historical":
                assert to_dt == _TRADING_DAY.isoformat()
                assert from_dt == expected_start

            # Historical omits today for Nifty, sector, BULLCO, CASHBEAR, STALECO -> intraday supplies today
            if key == nifty.instrument_key:
                rows = nifty_all[1:] if kind == "historical" else [nifty_all[0]]
                return httpx.Response(200, json={"status": "success", "data": {"candles": rows}})
            if key == bank.instrument_key:
                rows = bank_all[1:] if kind == "historical" else [bank_all[0]]
                return httpx.Response(200, json={"status": "success", "data": {"candles": rows}})
            if key == bull.instrument_key:
                rows = bull_all[1:] if kind == "historical" else [bull_all[0]]
                return httpx.Response(200, json={"status": "success", "data": {"candles": rows}})
            if key == bear.instrument_key:
                # Historical already includes today twice -> deduplicated, no intraday request needed
                assert kind == "historical"
                rows = [bear_all[0], bear_all[0], *bear_all[1:]]
                return httpx.Response(200, json={"status": "success", "data": {"candles": rows}})
            if key == cash_bear.instrument_key:
                rows = bear_all[1:] if kind == "historical" else [bear_all[0]]
                return httpx.Response(200, json={"status": "success", "data": {"candles": rows}})
            if key == fail_co.instrument_key:
                return httpx.Response(500, json={"status": "error"})
            if key == stale_co.instrument_key:
                rows = bull_all[1:] if kind == "historical" else []
                return httpx.Response(200, json={"status": "success", "data": {"candles": rows}})
            raise AssertionError(f"Unexpected instrument key requested: {key}")

        ctx.upstox_client._transport = httpx.MockTransport(handler)

        with caplog.at_level(logging.WARNING):
            signals = await ctx.scheduler._run_swing_eod_scan()

        assert signals is not None
        assert {(s.symbol, s.direction) for s in signals} == {
            ("BULLCO", Direction.BULLISH),
            ("BEARCO", Direction.BEARISH),
        }
        assert all(s.trading_day == _TRADING_DAY for s in signals)

        bull_sig = next(s for s in signals if s.symbol == "BULLCO")
        assert bull_sig.entry_price == pytest.approx(round(float(bull_all[0][2]) + 0.05, 2), abs=0.05)

        stored = await ctx.repository.get_signals(_TRADING_DAY, section="SWING")
        assert {(s.symbol, s.direction) for s in stored} == {
            ("BULLCO", Direction.BULLISH),
            ("BEARCO", Direction.BEARISH),
        }

        summary = ctx.swing_scanner.last_scan_summary
        assert summary is not None
        assert summary["scanned"] == 3
        assert summary["skipped"] == 2
        assert summary["signals"] == 2
        assert summary["failed_fetches"] == 1
        assert summary["missing_today"] == 1
        assert set(summary["skipped_symbols"]) == {"FAILCO", "STALECO"}

        # Shared rate limiter ran for every single HTTP call
        assert acquire_calls == len(requests_seen)
        assert ("intraday", nifty.instrument_key) in requests_seen
        assert ("intraday", bank.instrument_key) in requests_seen
        assert ("intraday", bull.instrument_key) in requests_seen
        assert ("intraday", bear.instrument_key) not in requests_seen

        sent_texts = [call.kwargs["text"] for call in send_message.await_args_list]
        assert len(sent_texts) == 3  # 2 signal alerts + 1 completion summary
        assert any("scanned=3, skipped=2, signals=2" in text for text in sent_texts)
        assert all(_SECRET_TOKEN not in text for text in sent_texts)

        assert any("FAILCO" in rec.message for rec in caplog.records)
        assert any("STALECO" in rec.message for rec in caplog.records)
        assert all(_SECRET_TOKEN not in rec.message for rec in caplog.records)

        job_row = await ctx.database.fetch_one(
            "SELECT status FROM job_runs WHERE run_key = ?",
            (f"SWING_EOD_SCAN:{_TRADING_DAY.isoformat()}",),
        )
        assert job_row is not None and job_row["status"] == "COMPLETED"
    finally:
        await _shutdown_ctx(ctx)


@pytest.mark.asyncio
@pytest.mark.parametrize("stale_target", ["nifty", "sector"])
async def test_swing_eod_scan_skips_when_nifty_or_sector_missing_today(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    stale_target: str,
) -> None:
    monkeypatch.setattr(main, "current_trading_date", lambda: _TRADING_DAY)
    ctx = await build_application(_test_settings(tmp_path))
    try:
        ctx.scheduler._clock = lambda: datetime(2026, 12, 23, 15, 45, tzinfo=IST)
        send_message = AsyncMock()
        ctx.telegram_bot._app = SimpleNamespace(bot=SimpleNamespace(send_message=send_message))  # type: ignore[assignment]

        nifty, bank = _base_indices()
        bull = _equity("BULLCO", bank.instrument_key)
        await ctx.repository.upsert_instruments([nifty, bank, bull])

        nifty_all = _candle_rows_ending_on(_TRADING_DAY, _flat_rows(24000.0, 220))
        bank_all = _candle_rows_ending_on(_TRADING_DAY, _flat_rows(52000.0, 220))
        requested_keys: list[str] = []

        def handler(request: httpx.Request) -> httpx.Response:
            kind, key, _to_dt, _from_dt = _parse_upstox_candle_path(request.url.raw_path.decode("ascii"))
            requested_keys.append(key)
            if key == nifty.instrument_key:
                if stale_target == "nifty":
                    rows = nifty_all[1:] if kind == "historical" else []
                else:
                    rows = nifty_all
                return httpx.Response(200, json={"status": "success", "data": {"candles": rows}})
            if key == bank.instrument_key:
                # Return stale yesterday bar from intraday endpoint to ensure it is never treated as today
                rows = bank_all[1:] if kind == "historical" else [bank_all[1]]
                return httpx.Response(200, json={"status": "success", "data": {"candles": rows}})
            raise AssertionError(f"Stock should not be fetched when {stale_target} lacks today: {key}")

        ctx.upstox_client._transport = httpx.MockTransport(handler)

        with caplog.at_level(logging.WARNING):
            signals = await ctx.scheduler._run_swing_eod_scan()

        assert signals == []
        assert bull.instrument_key not in requested_keys
        summary = ctx.swing_scanner.last_scan_summary
        assert summary is not None
        assert summary["scanned"] == 0
        assert summary["skipped"] == 1
        assert summary["signals"] == 0
        assert any(_TRADING_DAY.isoformat() in rec.message for rec in caplog.records)
        assert any("scanned=0, skipped=1, signals=0" in call.kwargs["text"] for call in send_message.await_args_list)
    finally:
        await _shutdown_ctx(ctx)


@pytest.mark.asyncio
async def test_swing_eod_scan_stops_and_surfaces_401(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(main, "current_trading_date", lambda: _TRADING_DAY)
    ctx = await build_application(_test_settings(tmp_path))
    try:
        ctx.scheduler._clock = lambda: datetime(2026, 12, 23, 15, 45, tzinfo=IST)
        send_message = AsyncMock()
        ctx.telegram_bot._app = SimpleNamespace(bot=SimpleNamespace(send_message=send_message))  # type: ignore[assignment]

        nifty, bank = _base_indices()
        first_eq = _equity("AAACORP", bank.instrument_key)
        second_eq = _equity("ZZZCORP", bank.instrument_key)
        await ctx.repository.upsert_instruments([nifty, bank, first_eq, second_eq])
        await ctx.repository.save_fno_ban_status(_TRADING_DAY, fetched_ok=True, banned_symbols=[])

        nifty_all = _candle_rows_ending_on(_TRADING_DAY, _flat_rows(24000.0, 220))
        bank_all = _candle_rows_ending_on(_TRADING_DAY, _flat_rows(52000.0, 220))
        requested_keys: list[str] = []

        def handler(request: httpx.Request) -> httpx.Response:
            _kind, key, _to_dt, _from_dt = _parse_upstox_candle_path(request.url.raw_path.decode("ascii"))
            requested_keys.append(key)
            if key == nifty.instrument_key:
                return httpx.Response(200, json={"status": "success", "data": {"candles": nifty_all}})
            if key == bank.instrument_key:
                return httpx.Response(200, json={"status": "success", "data": {"candles": bank_all}})
            if key == first_eq.instrument_key:
                return httpx.Response(401, json={"status": "error"})
            raise AssertionError(f"Scan should have stopped on 401 before fetching {key}")

        ctx.upstox_client._transport = httpx.MockTransport(handler)

        outcome = await ctx.scheduler._run_swing_eod_scan()
        assert outcome is None
        assert second_eq.instrument_key not in requested_keys

        assert ctx.telegram_bot._status_provider is not None
        assert ctx.telegram_bot._status_provider()["upstox_auth_status"] == "EXPIRED"

        sent_texts = [call.kwargs["text"] for call in send_message.await_args_list]
        assert len(sent_texts) == 1
        assert "HTTP 401" in sent_texts[0]
        assert _SECRET_TOKEN not in sent_texts[0]

        job_row = await ctx.database.fetch_one(
            "SELECT status, detail_json FROM job_runs WHERE run_key = ?",
            (f"SWING_EOD_SCAN:{_TRADING_DAY.isoformat()}",),
        )
        assert job_row is not None
        assert job_row["status"] == "FAILED"
        assert "UpstoxAuthenticationError" in job_row["detail_json"]
    finally:
        await _shutdown_ctx(ctx)
