"""End-to-end tests for WebSocket subscription selection, deactivation, and restart restoration."""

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
from common.errors import UpstoxAPIError
from common.models import ActiveTrade, Direction, Instrument, OptionLeg, Section, TradeStatus
from config import Settings, load_settings
from main import ApplicationContext, build_application

_SECRET_TOKEN = "super-secret-sub-token-55555"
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
        }
    )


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


def _daily_rows(end_day: date, count: int = 220, oi: int | None = None) -> list[list[object]]:
    rows: list[list[object]] = []
    start = end_day - timedelta(days=count - 1)
    for i in range(count):
        day = start + timedelta(days=i)
        c = round(100.0 + i * 0.1, 2)
        row: list[object] = [f"{day.isoformat()}T00:00:00+05:30", c - 0.2, c + 0.5, c - 0.5, c, 10_000]
        if oi is not None:
            row.append(oi)
        rows.append(row)
    rows.reverse()
    return rows


def _intraday_15m_rows(day: date, count: int = 25) -> list[list[object]]:
    start = datetime.combine(day, datetime.min.time(), tzinfo=IST) + timedelta(hours=9, minutes=15)
    rows = [
        [(start + timedelta(minutes=15 * i)).isoformat(), 100.0, 101.0, 99.0, 100.5, 1000]
        for i in range(count)
    ]
    rows.reverse()
    return rows


def _option_leg(key: str, symbol: str, expiry: date, strike: float, opt_type: str, side: str) -> OptionLeg:
    return OptionLeg(
        instrument_key=key,
        trading_symbol=symbol,
        expiry_date=expiry,
        strike_price=strike,
        option_type=opt_type,
        side=side,
        lot_size=75,
        quantity=75,
        entry_price=50.0,
    )


def _mock_option_trade(trade_id: str, legs: tuple[OptionLeg, ...], underlying_key: str = "NSE_INDEX|Nifty 50") -> ActiveTrade:
    return ActiveTrade(
        id=trade_id,
        signal_id=None,
        section=Section.FNO,
        symbol="NIFTY",
        instrument_key=underlying_key,
        direction=Direction.BULLISH,
        product="NRML",
        entry_price=50.0,
        quantity=75,
        legs=legs,
        status=TradeStatus.OPEN,
    )


@pytest.mark.asyncio
async def test_stream_cap_priority_pairing_and_excludes_option_chain(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    monkeypatch.setattr(main, "current_trading_date", lambda: _TRADING_DAY)
    real_load = main.load_json_settings
    cap_ref = {"limit": 7}

    def capped_load(path: Path) -> dict[str, Any]:
        data = real_load(path)
        if Path(path).name == "universe.json":
            data = json.loads(json.dumps(data))
            data["streaming"]["max_stream_subscriptions"] = cap_ref["limit"]
        return data

    monkeypatch.setattr(main, "load_json_settings", capped_load)
    ctx = await build_application(_test_settings(tmp_path))
    try:
        cache_dir = ctx.settings.database_path.parent / "cache"
        cache_dir.mkdir(parents=True, exist_ok=True)
        (cache_dir / "ind_nifty50list.csv").write_text(
            "Company Name,Industry,Symbol,Series,ISIN Code\n"
            "Nifty One,Banking,NIFTY1,EQ,INE001A01001\n"
            "Nifty Two,Information Technology,NIFTY2,EQ,INE002A01002\n",
            encoding="utf-8",
        )

        expiry = date(2026, 12, 31)
        expired = date(2026, 12, 10)
        instruments = [
            Instrument("NSE_INDEX|Nifty 50", "NSE_INDEX", "INDEX", "NSE", "Nifty 50", "Nifty 50"),
            Instrument("NSE_INDEX|Nifty Bank", "NSE_INDEX", "INDEX", "NSE", "Nifty Bank", "Nifty Bank"),
            Instrument("NSE_EQ|NIFTY1", "NSE_EQ", "EQ", "NSE", "NIFTY1", "Nifty One", isin="INE001A01001"),
            Instrument("NSE_EQ|NIFTY2", "NSE_EQ", "EQ", "NSE", "NIFTY2", "Nifty Two", isin="INE002A01002"),
            Instrument("NSE_EQ|OTHER1", "NSE_EQ", "EQ", "NSE", "OTHER1", "Other One", isin="INE003A01003"),
            Instrument("NSE_EQ|OTHER2", "NSE_EQ", "EQ", "NSE", "OTHER2", "Other Two", isin="INE004A01004"),
            Instrument(
                "NSE_FO|NIFTY1_FUT", "NSE_FO", "FUT", "NSE", "NIFTY1FUT", "NIFTY1FUT",
                underlying_symbol="NIFTY1", underlying_key="NSE_EQ|NIFTY1", expiry_date=expiry, lot_size=100,
            ),
            Instrument(
                "NSE_FO|NIFTY2_FUT", "NSE_FO", "FUT", "NSE", "NIFTY2FUT", "NIFTY2FUT",
                underlying_symbol="NIFTY2", underlying_key="NSE_EQ|NIFTY2", expiry_date=expiry, lot_size=100,
            ),
            Instrument(
                "NSE_FO|OTHER1_FUT", "NSE_FO", "FUT", "NSE", "OTHER1FUT", "OTHER1FUT",
                underlying_symbol="OTHER1", underlying_key="NSE_EQ|OTHER1", expiry_date=expiry, lot_size=100,
            ),
            Instrument(
                "NSE_FO|OTHER2_FUT", "NSE_FO", "FUT", "NSE", "OTHER2FUT", "OTHER2FUT",
                underlying_symbol="OTHER2", underlying_key="NSE_EQ|OTHER2", expiry_date=expiry, lot_size=100,
            ),
            # Expired future that must NOT be subscribed
            Instrument(
                "NSE_FO|NIFTY1_EXPFUT", "NSE_FO", "FUT", "NSE", "NIFTY1EXPFUT", "NIFTY1EXPFUT",
                underlying_symbol="NIFTY1", underlying_key="NSE_EQ|NIFTY1", expiry_date=expired, lot_size=100,
            ),
            # Whole option chain contracts that must NOT be subscribed
            *[
                Instrument(
                    f"NSE_FO|CHAIN_OPT_{i}", "NSE_FO", "CE", "NSE", f"OPT{i}", f"OPT{i}",
                    underlying_key="NSE_INDEX|Nifty 50", expiry_date=expiry, lot_size=75,
                )
                for i in range(10)
            ],
        ]
        await ctx.repository.upsert_instruments(instruments)

        open_leg = _option_leg("NSE_FO|OPEN_OPT_CE", "NIFTY26DEC24000CE", expiry, 24000.0, "CE", "BUY")
        await ctx.repository.create_active_trade(_mock_option_trade("trd-opt-1", (open_leg,)))

        captured: list[list[str]] = []

        async def capture_start(keys: list[str]) -> None:
            captured.append(list(keys))

        monkeypatch.setattr(ctx.stream_manager, "start", capture_start)

        with caplog.at_level(logging.INFO):
            await ctx.scheduler._start_stream_job()

        assert len(captured) == 1
        assert captured[0] == [
            "NSE_FO|OPEN_OPT_CE",
            "NSE_INDEX|Nifty 50",
            "NSE_INDEX|Nifty Bank",
            "NSE_EQ|NIFTY1",
            "NSE_FO|NIFTY1_FUT",
            "NSE_EQ|NIFTY2",
            "NSE_FO|NIFTY2_FUT",
        ]
        assert not any(k.startswith("NSE_FO|CHAIN_OPT_") for k in captured[0])
        assert "NSE_FO|NIFTY1_EXPFUT" not in captured[0]
        assert any(
            "open_trade_legs=1, indices=2, equities=2, futures=2, dropped=4" in rec.message
            for rec in caplog.records
        )
        assert any("Dropped 4 instrument(s)" in rec.message and "OTHER1" in rec.message for rec in caplog.records)
        assert all(_SECRET_TOKEN not in rec.message for rec in caplog.records)

        # Odd cap (6): keeps NIFTY1 + NIFTY1_FUT paired together, then adds NIFTY2 and drops NIFTY2_FUT.
        cap_ref["limit"] = 6
        await ctx.scheduler._start_stream_job()
        assert captured[1] == [
            "NSE_FO|OPEN_OPT_CE",
            "NSE_INDEX|Nifty 50",
            "NSE_INDEX|Nifty Bank",
            "NSE_EQ|NIFTY1",
            "NSE_FO|NIFTY1_FUT",
            "NSE_EQ|NIFTY2",
        ]
    finally:
        await _shutdown_ctx(ctx)


@pytest.mark.asyncio
async def test_premarket_deactivates_expired_and_dropped_protects_open_trades_and_history(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(main, "current_trading_date", lambda: _TRADING_DAY)
    monkeypatch.setattr(premarket_mod, "current_trading_date", lambda: _TRADING_DAY)
    ctx = await build_application(_test_settings(tmp_path))
    try:
        send_message = AsyncMock()
        ctx.telegram_bot._app = SimpleNamespace(bot=SimpleNamespace(send_message=send_message))  # type: ignore[assignment]

        # Pre-seed legacy active rows (expired future, dropped equity, open expired option, old CE, failed-underlying CE).
        old_exp = date(2026, 12, 10)
        future_exp = date(2026, 12, 31)
        await ctx.repository.upsert_instruments(
            [
                Instrument(
                    "NSE_FO|OLD_EXP_FUT", "NSE_FO", "FUT", "NSE", "OLDFUT", "OLDFUT",
                    underlying_symbol="HDFCBANK", underlying_key="NSE_EQ|HDFCBANK",
                    expiry_date=old_exp, lot_size=550, active=True,
                ),
                Instrument(
                    "NSE_EQ|DROPPED", "NSE_EQ", "EQ", "NSE", "DROPPED", "Dropped Co",
                    isin="INE999A01099", active=True,
                ),
                Instrument(
                    "NSE_FO|OPEN_EXP_OPT", "NSE_FO", "CE", "NSE", "OPENOPT", "OPENOPT",
                    underlying_key="NSE_INDEX|Nifty 50", expiry_date=old_exp, lot_size=75, active=True,
                ),
                Instrument(
                    "NSE_FO|OLD_CE", "NSE_FO", "CE", "NSE", "OLDCE", "OLDCE",
                    underlying_key="NSE_EQ|HDFCBANK", expiry_date=future_exp, lot_size=550, active=True,
                ),
                Instrument(
                    "NSE_FO|FAIL_UNDERLYING_CE", "NSE_FO", "CE", "NSE", "FAILCE", "FAILCE",
                    underlying_key="NSE_EQ|FAILOPT", expiry_date=future_exp, lot_size=100, active=True,
                ),
            ]
        )
        # Attach historical rows that must survive deactivation.
        await ctx.repository.save_futures_oi(
            "NSE_FO|OLD_EXP_FUT", "HDFCBANK", old_exp, date(2026, 12, 9), 1500.0, 50_000
        )
        await ctx.repository.upsert_daily_baseline(
            {"instrument_key": "NSE_EQ|DROPPED", "trade_date": _TRADING_DAY, "pdh": 200.0, "pdl": 190.0, "is_complete": True}
        )
        open_leg = _option_leg("NSE_FO|OPEN_EXP_OPT", "OPENOPT", old_exp, 24000.0, "CE", "BUY")
        await ctx.repository.create_active_trade(_mock_option_trade("trd-exp-1", (open_leg,)))

        bod_records = [
            {"segment": "NSE_INDEX", "instrument_type": "INDEX", "exchange": "NSE", "instrument_key": "NSE_INDEX|Nifty 50", "trading_symbol": "Nifty 50", "name": "Nifty 50"},
            {"segment": "NSE_INDEX", "instrument_type": "INDEX", "exchange": "NSE", "instrument_key": "NSE_INDEX|Nifty Bank", "trading_symbol": "Nifty Bank", "name": "Nifty Bank"},
            {"segment": "NSE_EQ", "instrument_type": "EQ", "exchange": "NSE", "instrument_key": "NSE_EQ|HDFCBANK", "trading_symbol": "HDFCBANK", "name": "HDFC Bank", "isin": "INE040A01034", "lot_size": 1, "tick_size": 5.0},
            {"segment": "NSE_EQ", "instrument_type": "EQ", "exchange": "NSE", "instrument_key": "NSE_EQ|FAILOPT", "trading_symbol": "FAILOPT", "name": "Fail Opt Co", "isin": "INE005A01005", "lot_size": 1, "tick_size": 5.0},
            {"segment": "NSE_FO", "instrument_type": "FUT", "exchange": "NSE", "instrument_key": "NSE_FO|HDFCBANK_FUT", "trading_symbol": "HDFCBANK26DECFUT", "name": "HDFCBANK", "underlying_symbol": "HDFCBANK", "underlying_key": "NSE_EQ|HDFCBANK", "expiry": _epoch_ms(2026, 12, 31), "lot_size": 550, "tick_size": 5.0},
            {"segment": "NSE_FO", "instrument_type": "FUT", "exchange": "NSE", "instrument_key": "NSE_FO|FAILOPT_FUT", "trading_symbol": "FAILOPT26DECFUT", "name": "FAILOPT", "underlying_symbol": "FAILOPT", "underlying_key": "NSE_EQ|FAILOPT", "expiry": _epoch_ms(2026, 12, 31), "lot_size": 100, "tick_size": 5.0},
        ]

        async def fake_bod(dest: Path, **kwargs: Any) -> Path:
            return _write_bod_gz(dest, bod_records)

        async def fake_nifty(url: str, cache_path: Path | None = None, **kwargs: Any) -> list[dict[str, str]]:
            if cache_path is not None:
                cache_path.parent.mkdir(parents=True, exist_ok=True)
                cache_path.write_text(
                    "Company Name,Industry,Symbol,Series,ISIN Code\n"
                    "HDFC Bank,Banking,HDFCBANK,EQ,INE040A01034\n",
                    encoding="utf-8",
                )
            return [{"symbol": "HDFCBANK", "industry": "Banking", "isin": "INE040A01034"}]

        async def fake_ban(url: str, **kwargs: Any) -> list[str]:
            return []

        async def fake_contracts(client: Any, underlying_key: str) -> list[dict[str, Any]]:
            if underlying_key == "NSE_EQ|FAILOPT":
                raise UpstoxAPIError("option contracts unavailable")
            if underlying_key == "NSE_EQ|HDFCBANK":
                return [
                    {
                        "instrument_key": "NSE_FO|NEW_CE",
                        "trading_symbol": "HDFCBANK26DEC1700CE",
                        "expiry": "2026-12-31",
                        "strike_price": 1700.0,
                        "instrument_type": "CE",
                        "lot_size": 550,
                    }
                ]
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
                oi = 100_000 if key.startswith("NSE_FO|") else None
                return httpx.Response(200, json={"status": "success", "data": {"candles": _daily_rows(prev_day, oi=oi)}})
            return httpx.Response(200, json={"status": "success", "data": {"candles": _intraday_15m_rows(prev_day)}})

        ctx.upstox_client._transport = httpx.MockTransport(rest_handler)
        result = await ctx.scheduler._premarket_job()
        assert result["deactivated_count"] == 3  # OLD_EXP_FUT, DROPPED, OLD_CE

        assert (await ctx.repository.get_instrument("NSE_FO|OLD_EXP_FUT")).active is False  # type: ignore[union-attr]
        assert (await ctx.repository.get_instrument("NSE_EQ|DROPPED")).active is False  # type: ignore[union-attr]
        assert (await ctx.repository.get_instrument("NSE_FO|OLD_CE")).active is False  # type: ignore[union-attr]

        # Open expired option leg and failed-discovery unexpired option stay active.
        assert (await ctx.repository.get_instrument("NSE_FO|OPEN_EXP_OPT")).active is True  # type: ignore[union-attr]
        assert (await ctx.repository.get_instrument("NSE_FO|FAIL_UNDERLYING_CE")).active is True  # type: ignore[union-attr]
        assert (await ctx.repository.get_instrument("NSE_FO|NEW_CE")).active is True  # type: ignore[union-attr]

        # History rows preserved.
        oi_row = await ctx.database.fetch_one(
            "SELECT open_interest FROM futures_oi_history WHERE instrument_key = ?", ("NSE_FO|OLD_EXP_FUT",)
        )
        assert oi_row is not None and oi_row["open_interest"] == 50_000
        assert await ctx.repository.get_daily_baseline("NSE_EQ|DROPPED", _TRADING_DAY) is not None

        # WebSocket subscription excludes NEW_CE & FAIL_UNDERLYING_CE while keeping OPEN_EXP_OPT.
        captured: list[str] = []

        async def capture_start(keys: list[str]) -> None:
            captured.extend(keys)

        monkeypatch.setattr(ctx.stream_manager, "start", capture_start)
        await ctx.scheduler._start_stream_job()
        assert "NSE_FO|OPEN_EXP_OPT" in captured
        assert "NSE_FO|NEW_CE" not in captured
        assert "NSE_FO|FAIL_UNDERLYING_CE" not in captured
    finally:
        await _shutdown_ctx(ctx)


@pytest.mark.asyncio
async def test_open_option_trade_restored_across_restart(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(main, "current_trading_date", lambda: _TRADING_DAY)
    db_path = tmp_path / "storage" / "restart.db"
    expiry = date(2026, 12, 31)

    ctx1 = await build_application(_test_settings(tmp_path, db_path=db_path))
    try:
        await ctx1.repository.upsert_instruments(
            [
                Instrument("NSE_INDEX|Nifty 50", "NSE_INDEX", "INDEX", "NSE", "Nifty 50", "Nifty 50"),
                Instrument("NSE_FO|CHAIN_UNTRADED", "NSE_FO", "CE", "NSE", "UNTRADED", "UNTRADED", underlying_key="NSE_INDEX|Nifty 50", expiry_date=expiry, lot_size=75),
                Instrument("NSE_FO|LEG_CE", "NSE_FO", "CE", "NSE", "LEGCE", "LEGCE", underlying_key="NSE_INDEX|Nifty 50", expiry_date=expiry, lot_size=75),
                Instrument("NSE_FO|LEG_PE", "NSE_FO", "PE", "NSE", "LEGPE", "LEGPE", underlying_key="NSE_INDEX|Nifty 50", expiry_date=expiry, lot_size=75),
            ]
        )
        legs = (
            _option_leg("NSE_FO|LEG_CE", "LEGCE", expiry, 24000.0, "CE", "BUY"),
            _option_leg("NSE_FO|LEG_PE", "LEGPE", expiry, 24000.0, "PE", "SELL"),
        )
        await ctx1.repository.create_active_trade(_mock_option_trade("trd-restart-1", legs))
    finally:
        await _shutdown_ctx(ctx1)

    # Simulated restart on the same SQLite database.
    ctx2 = await build_application(_test_settings(tmp_path, db_path=db_path))
    try:
        captured: list[str] = []

        async def capture_start(keys: list[str]) -> None:
            captured.extend(keys)

        monkeypatch.setattr(ctx2.stream_manager, "start", capture_start)
        await ctx2.scheduler._start_stream_job()
        assert "NSE_FO|LEG_CE" in captured
        assert "NSE_FO|LEG_PE" in captured
        assert "NSE_INDEX|Nifty 50" in captured
        assert "NSE_FO|CHAIN_UNTRADED" not in captured
    finally:
        await _shutdown_ctx(ctx2)


@pytest.mark.asyncio
async def test_failed_premarket_does_not_deactivate_instruments(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(main, "current_trading_date", lambda: _TRADING_DAY)
    monkeypatch.setattr(premarket_mod, "current_trading_date", lambda: _TRADING_DAY)
    ctx = await build_application(_test_settings(tmp_path))
    try:
        send_message = AsyncMock()
        ctx.telegram_bot._app = SimpleNamespace(bot=SimpleNamespace(send_message=send_message))  # type: ignore[assignment]

        await ctx.repository.upsert_instruments(
            [
                Instrument(
                    "NSE_FO|EXP_FUT", "NSE_FO", "FUT", "NSE", "EXPFUT", "EXPFUT",
                    underlying_symbol="HDFCBANK", expiry_date=date(2026, 12, 10), lot_size=550, active=True,
                ),
                Instrument(
                    "NSE_EQ|KEEPME", "NSE_EQ", "EQ", "NSE", "KEEPME", "Keep Me",
                    isin="INE888A01088", active=True,
                ),
            ]
        )

        async def broken_bod(dest: Path, **kwargs: Any) -> Path:
            raise UpstoxAPIError("BOD download failed")

        monkeypatch.setattr(premarket_mod, "download_nse_bod_file", broken_bod)

        def rest_handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(200, json={"status": "success", "data": []})

        ctx.upstox_client._transport = httpx.MockTransport(rest_handler)

        with pytest.raises(UpstoxAPIError, match="BOD download failed"):
            await ctx.scheduler._premarket_job()

        assert (await ctx.repository.get_instrument("NSE_FO|EXP_FUT")).active is True  # type: ignore[union-attr]
        assert (await ctx.repository.get_instrument("NSE_EQ|KEEPME")).active is True  # type: ignore[union-attr]
    finally:
        await _shutdown_ctx(ctx)
