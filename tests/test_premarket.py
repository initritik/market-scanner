"""Mocked end-to-end tests for the pre-market ingestion pipeline."""

from __future__ import annotations

import gzip
import json
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any

import httpx
import pytest

from common.clock import IST
from common.errors import DataValidationError
from common.models import Candle
from common.rate_limiter import AsyncRateLimiter
from config import Settings, load_settings
from jobs.premarket import fetch_nse_fno_ban_list, run_premarket
from storage.db import Database
from storage.repositories import ScannerRepository
from upstox.rest_client import UpstoxRestClient

_SECRET_TOKEN = "ultra-secret-upstox-analytics-token"


def _make_settings(expires_at: str, **overrides: str) -> Settings:
    env = {
        "UPSTOX_ACCESS_TOKEN": _SECRET_TOKEN,
        "UPSTOX_TOKEN_EXPIRES_AT": expires_at,
        "TELEGRAM_BOT_TOKEN": "123456:ABCDEFGHijklmnopqrstuvwxyz12345",
        "TELEGRAM_CHAT_ID": "999999",
    }
    env.update(overrides)
    return load_settings(env)


def _instant_rest_client(settings: Settings, handler) -> UpstoxRestClient:
    now = 0.0

    def clock() -> float:
        return now

    async def sleep(delay: float) -> None:
        nonlocal now
        now += delay

    limiter = AsyncRateLimiter(min_interval_seconds=0.01, clock=clock, sleep=sleep)
    return UpstoxRestClient(settings, rate_limiter=limiter, transport=httpx.MockTransport(handler))


def _epoch_ms(y: int, m: int, d: int) -> int:
    return int(datetime(y, m, d, 15, 30, tzinfo=IST).timestamp() * 1000)


def _write_bod_gz(path: Path) -> Path:
    records = [
        {
            "segment": "NSE_INDEX",
            "instrument_type": "INDEX",
            "exchange": "NSE",
            "instrument_key": "NSE_INDEX|Nifty 50",
            "trading_symbol": "Nifty 50",
            "name": "Nifty 50",
        },
        {
            "segment": "NSE_INDEX",
            "instrument_type": "INDEX",
            "exchange": "NSE",
            "instrument_key": "NSE_INDEX|Nifty Bank",
            "trading_symbol": "Nifty Bank",
            "name": "Nifty Bank",
        },
        {
            "segment": "NSE_EQ",
            "instrument_type": "EQ",
            "exchange": "NSE",
            "instrument_key": "NSE_EQ|HDFCBANK",
            "trading_symbol": "HDFCBANK",
            "name": "HDFC Bank Ltd",
            "isin": "INE040A01034",
            "lot_size": 1,
            "tick_size": 5.0,
        },
        {
            "segment": "NSE_FO",
            "instrument_type": "FUT",
            "exchange": "NSE",
            "instrument_key": "NSE_FO|HDFCBANK_FUT",
            "trading_symbol": "HDFCBANK26DECFUT",
            "name": "HDFCBANK",
            "underlying_symbol": "HDFCBANK",
            "underlying_key": "NSE_EQ|HDFCBANK",
            "expiry": _epoch_ms(2026, 12, 31),
            "lot_size": 550,
            "tick_size": 10,
        },
    ]
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(gzip.compress(json.dumps(records).encode("utf-8")))
    return path


def _synthetic_daily_candles(key: str, count: int, *, with_oi: bool = False) -> list[Candle]:
    start = datetime(2026, 1, 1, 15, 30, tzinfo=IST)
    candles: list[Candle] = []
    for i in range(count):
        close = 100.0 + i * 0.5
        candles.append(
            Candle(
                instrument_key=key,
                timestamp=start + timedelta(days=i),
                interval="1d",
                open=close - 0.5,
                high=close + 1.0,
                low=close - 1.0,
                close=close,
                volume=10_000 + i * 100,
                oi_close=50_000 + i * 500 if with_oi else None,
            )
        )
    return candles


def _synthetic_1m_candles(key: str, sessions: int = 10, vol_per_min: int = 100) -> list[Candle]:
    bars: list[Candle] = []
    for d in range(sessions):
        start = datetime(2026, 12, 7 + d, 9, 15, tzinfo=IST)
        for m in range(25):
            bars.append(
                Candle(
                    instrument_key=key,
                    timestamp=start + timedelta(minutes=m),
                    interval="1m",
                    open=100.0,
                    high=101.0,
                    low=99.0,
                    close=100.5,
                    volume=vol_per_min,
                )
            )
    return bars


@pytest.mark.asyncio
async def test_premarket_happy_path_and_token_warning(tmp_path: Path) -> None:
    trading_day = date(2026, 12, 21)  # Monday
    # Expires in 5 days -> token_expiry_warning=True
    settings = _make_settings("2026-12-26T03:30:00+05:30")
    db = Database(tmp_path / "pm_ok.db")
    await db.initialize()
    repo = ScannerRepository(db)
    messages: list[str] = []

    async def notify(msg: str) -> None:
        messages.append(msg)

    def rest_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/v2/market/holidays":
            return httpx.Response(200, json={"status": "success", "data": []})
        raise AssertionError(f"Unexpected REST call: {request.url.path}")

    async def fake_bod(dest: Path, **kwargs: Any) -> Path:
        return _write_bod_gz(dest)

    async def fake_nifty(url: str, **kwargs: Any) -> list[dict[str, str]]:
        return [{"symbol": "HDFCBANK", "industry": "Banking", "isin": "INE040A01034"}]

    async def fake_daily(client, key: str, start, end) -> list[Candle]:
        if key == "NSE_FO|HDFCBANK_FUT":
            return _synthetic_daily_candles(key, 5, with_oi=True)
        return _synthetic_daily_candles(key, 220)

    intraday_calls: list[tuple[str, int, date, date]] = []

    async def fake_intraday(client, key: str, unit, interval, start, end) -> list[Candle]:
        intraday_calls.append((unit, interval, start, end))
        return _synthetic_1m_candles(key, sessions=10, vol_per_min=100)

    async def fake_nifty500(url: str, **kwargs: Any) -> list[dict[str, str]]:
        return [{"symbol": "HDFCBANK", "industry": "Banking", "isin": "INE040A01034"}]

    async def fake_contracts(client, underlying_key: str) -> list[dict[str, Any]]:
        return [
            {
                "instrument_key": "NSE_FO|HDFCBANK_26DEC1700CE",
                "trading_symbol": "HDFCBANK26DEC1700CE",
                "expiry": "2026-12-31",
                "strike_price": 1700.0,
                "instrument_type": "CE",
                "lot_size": 550,
            }
        ]

    async def fake_ban(url: str, **kwargs: Any) -> list[str]:
        return ["BANDHANBNK", "IDEA"]

    try:
        async with _instant_rest_client(settings, rest_handler) as client:
            result = await run_premarket(
                settings,
                client,
                repo,
                notify,
                trading_date=trading_day,
                cache_dir=tmp_path / "cache",
                bod_downloader=fake_bod,
                nifty_fetcher=fake_nifty,
                nifty500_fetcher=fake_nifty500,
                ban_list_fetcher=fake_ban,
                daily_candles_fetcher=fake_daily,
                intraday_candles_fetcher=fake_intraday,
                option_contracts_fetcher=fake_contracts,
            )

        assert result["trading_date"] == "2026-12-21"
        assert result["market_open"] is True
        assert result["instrument_count"] == 5  # 2 indices + 1 eq + 1 fut + 1 discovered option
        assert result["baseline_count"] == 1
        assert result["tod_rvol_complete_count"] == 1
        assert result["unmapped_sector_count"] == 0
        assert result["elapsed_seconds"] >= 0.0
        assert result["banned_symbols"] == ["BANDHANBNK", "IDEA"]
        assert result["token_expired"] is False
        assert result["token_expiry_warning"] is True
        assert result["fno_enabled"] is True

        # Verify 1m fetch respects Upstox V3 1-month limit (<= 27 calendar day span = 28 inclusive days)
        assert intraday_calls == [("minutes", 1, date(2026, 11, 23), date(2026, 12, 20))]
        assert (intraday_calls[0][3] - intraday_calls[0][2]).days == 27

        # Verify baseline saved under trading_day with previous_futures_oi and time-of-day 1m RVOL baseline
        baseline = await repo.get_daily_baseline("NSE_EQ|HDFCBANK", trading_day)
        assert baseline is not None
        assert baseline["is_complete"] is True
        assert baseline["previous_futures_oi"] == 52_000
        assert baseline["rvol_baseline_volume"] is None
        assert await repo.get_daily_baseline("NSE_EQ|HDFCBANK", date(2026, 8, 8)) is None

        tod_bl = await repo.get_intraday_volume_baseline("NSE_EQ|HDFCBANK", trading_day)
        assert tod_bl is not None
        assert tod_bl["is_complete"] is True
        assert tod_bl["sessions_used"] == 10
        assert tod_bl["cumulative_volume_by_minute"]["09:15"] == pytest.approx(100.0)
        assert tod_bl["cumulative_volume_by_minute"]["09:34"] == pytest.approx(2000.0)
        assert any("elapsed=" in m for m in messages)

        # Verify index baselines persisted for Nifty 50 and sector index
        nifty_bl = await repo.get_daily_baseline("NSE_INDEX|Nifty 50", trading_day)
        bank_bl = await repo.get_daily_baseline("NSE_INDEX|Nifty Bank", trading_day)
        assert nifty_bl is not None and nifty_bl["pdc"] == pytest.approx(100.0 + 219 * 0.5)
        assert bank_bl is not None and bank_bl["pdc"] == pytest.approx(100.0 + 219 * 0.5)

        # Verify paise tick_size values converted once to rupees in instruments table
        eq_inst = await repo.get_instrument("NSE_EQ|HDFCBANK")
        fut_inst = await repo.get_instrument("NSE_FO|HDFCBANK_FUT")
        opt_inst = await repo.get_instrument("NSE_FO|HDFCBANK_26DEC1700CE")
        assert eq_inst is not None and eq_inst.tick_size == 0.05
        assert fut_inst is not None and fut_inst.tick_size == 0.10
        assert opt_inst is not None and opt_inst.tick_size is None

        # Token must never appear in notifications
        assert all(_SECRET_TOKEN not in m for m in messages)
        assert any("complete" in m.lower() for m in messages)
    finally:
        await db.close()


@pytest.mark.asyncio
async def test_premarket_expired_token_disables_scanners(tmp_path: Path) -> None:
    trading_day = date(2026, 12, 21)
    settings = _make_settings("2026-12-20T03:30:00+05:30")
    db = Database(tmp_path / "pm_exp.db")
    await db.initialize()
    repo = ScannerRepository(db)
    messages: list[str] = []

    async def notify(msg: str) -> None:
        messages.append(msg)

    def rest_handler(request: httpx.Request) -> httpx.Response:
        raise AssertionError("Must not call Upstox API when token is expired")

    try:
        async with _instant_rest_client(settings, rest_handler) as client:
            result = await run_premarket(
                settings,
                client,
                repo,
                notify,
                trading_date=trading_day,
                cache_dir=tmp_path / "cache",
            )
        assert result["market_open"] is False
        assert result["fno_enabled"] is False
        assert result["token_expired"] is True
        assert result["token_expiry_warning"] is True
        assert any("expired" in m.lower() for m in messages)
        assert all(_SECRET_TOKEN not in m for m in messages)
    finally:
        await db.close()


@pytest.mark.asyncio
async def test_premarket_skips_nse_holiday_and_caches(tmp_path: Path) -> None:
    trading_day = date(2026, 1, 26)  # Monday, Republic Day
    settings = _make_settings("2027-01-15T03:30:00+05:30")
    db = Database(tmp_path / "pm_hol.db")
    await db.initialize()
    repo = ScannerRepository(db)
    messages: list[str] = []

    async def notify(msg: str) -> None:
        messages.append(msg)

    def rest_handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "status": "success",
                "data": [
                    {
                        "date": "2026-01-26",
                        "description": "Republic Day",
                        "holiday_type": "TRADING_HOLIDAY",
                        "closed_exchanges": ["NSE", "BSE"],
                    }
                ],
            },
        )

    try:
        cache_dir = tmp_path / "cache"
        async with _instant_rest_client(settings, rest_handler) as client:
            result = await run_premarket(
                settings,
                client,
                repo,
                notify,
                trading_date=trading_day,
                cache_dir=cache_dir,
            )
        assert result["market_open"] is False
        assert result["fno_enabled"] is False
        assert (cache_dir / "holidays_2026.json").is_file()
        assert any("holiday" in m.lower() for m in messages)
    finally:
        await db.close()


@pytest.mark.asyncio
async def test_premarket_partial_history_and_corrupt_bod(tmp_path: Path) -> None:
    trading_day = date(2026, 12, 21)
    settings = _make_settings("2027-01-15T03:30:00+05:30")
    db = Database(tmp_path / "pm_partial.db")
    await db.initialize()
    repo = ScannerRepository(db)
    messages: list[str] = []

    async def notify(msg: str) -> None:
        messages.append(msg)

    def rest_handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"status": "success", "data": []})

    async def fake_bod(dest: Path, **kwargs: Any) -> Path:
        return _write_bod_gz(dest)

    async def fake_nifty(url: str, **kwargs: Any) -> list[dict[str, str]]:
        return [{"symbol": "HDFCBANK", "industry": "Banking", "isin": "INE040A01034"}]

    # Only 50 daily candles -> partial history (< 200)
    async def short_daily(client, key: str, start, end) -> list[Candle]:
        return _synthetic_daily_candles(key, 50)

    async def fake_intraday(client, key: str, unit, interval, start, end) -> list[Candle]:
        return _synthetic_1m_candles(key, sessions=5, vol_per_min=100)

    async def fake_nifty500_fail(url: str, **kwargs: Any) -> list[dict[str, str]]:
        raise DataValidationError("nifty 500 unavailable")

    async def fake_contracts(client, underlying_key: str) -> list[dict[str, Any]]:
        return []

    async def empty_ban(url: str, **kwargs: Any) -> list[str]:
        return []

    try:
        async with _instant_rest_client(settings, rest_handler) as client:
            result = await run_premarket(
                settings,
                client,
                repo,
                notify,
                trading_date=trading_day,
                cache_dir=tmp_path / "cache_partial",
                bod_downloader=fake_bod,
                nifty_fetcher=fake_nifty,
                nifty500_fetcher=fake_nifty500_fail,
                ban_list_fetcher=empty_ban,
                daily_candles_fetcher=short_daily,
                intraday_candles_fetcher=fake_intraday,
                option_contracts_fetcher=fake_contracts,
            )
        assert result["baseline_count"] == 1
        assert result["tod_rvol_complete_count"] == 0
        assert result["fno_enabled"] is True
        row = await repo.get_daily_baseline("NSE_EQ|HDFCBANK", trading_day)
        assert row is not None
        assert row["is_complete"] is False
        assert row["sma200"] is None
        assert row["rvol_baseline_volume"] is None
        tod_bl = await repo.get_intraday_volume_baseline("NSE_EQ|HDFCBANK", trading_day)
        assert tod_bl is not None and tod_bl["is_complete"] is False and tod_bl["sessions_used"] == 5

        # Corrupted BOD file aborts pipeline and notifies failure
        async def corrupt_bod(dest: Path, **kwargs: Any) -> Path:
            dest.write_bytes(b"<html>corrupt</html>")
            return dest

        with pytest.raises(DataValidationError, match="HTML"):
            async with _instant_rest_client(settings, rest_handler) as client:
                await run_premarket(
                    settings,
                    client,
                    repo,
                    notify,
                    trading_date=date(2026, 12, 22),
                    cache_dir=tmp_path / "cache_corrupt",
                    bod_downloader=corrupt_bod,
                )
        assert any("FAILED" in m for m in messages)
    finally:
        await db.close()


@pytest.mark.asyncio
async def test_fno_ban_list_http_403_malformed_stale_and_empty_valid(tmp_path: Path) -> None:
    trading_day = date(2026, 12, 21)
    reports_url = "https://www.nseindia.com/all-reports-derivatives"
    reports_html = (
        '<html><body><a href="/content/fo/fo_secban.csv">'
        "F&amp;O - Security in ban period</a></body></html>"
    )

    # HTTP 403 -> disables stock-F&O signals in run_premarket
    def forbidden_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/v2/market/holidays":
            return httpx.Response(200, json={"status": "success", "data": []})
        return httpx.Response(403, text="Forbidden")

    db = Database(tmp_path / "pm_403.db")
    await db.initialize()
    repo = ScannerRepository(db)
    settings = _make_settings("2027-01-15T03:30:00+05:30")
    messages: list[str] = []

    async def notify(msg: str) -> None:
        messages.append(msg)

    async def fake_bod(dest: Path, **kwargs: Any) -> Path:
        return _write_bod_gz(dest)

    async def fake_nifty(url: str, **kwargs: Any) -> list[dict[str, str]]:
        return [{"symbol": "HDFCBANK", "industry": "Banking", "isin": "INE040A01034"}]

    async def fake_daily(client, key: str, start, end) -> list[Candle]:
        return _synthetic_daily_candles(key, 210)

    async def fake_intraday(client, key: str, unit, interval, start, end) -> list[Candle]:
        return _synthetic_1m_candles(key, sessions=10, vol_per_min=100)

    async def fake_nifty500(url: str, **kwargs: Any) -> list[dict[str, str]]:
        return [{"symbol": "HDFCBANK", "industry": "Banking", "isin": "INE040A01034"}]

    async def fake_contracts(client, underlying_key: str) -> list[dict[str, Any]]:
        return []

    try:
        async with _instant_rest_client(settings, forbidden_handler) as client:
            res_403 = await run_premarket(
                settings,
                client,
                repo,
                notify,
                trading_date=trading_day,
                cache_dir=tmp_path / "cache_403",
                transport=httpx.MockTransport(forbidden_handler),
                bod_downloader=fake_bod,
                nifty_fetcher=fake_nifty,
                nifty500_fetcher=fake_nifty500,
                daily_candles_fetcher=fake_daily,
                intraday_candles_fetcher=fake_intraday,
                option_contracts_fetcher=fake_contracts,
            )
        assert res_403["fno_enabled"] is False
        assert res_403["banned_symbols"] == []
    finally:
        await db.close()

    # Empty-but-valid CSV -> []
    def empty_valid_handler(request: httpx.Request) -> httpx.Response:
        if "fo_secban.csv" in str(request.url):
            return httpx.Response(
                200,
                text="Securities in Ban For Trade Date 21-DEC-2026:\nNIL\n",
            )
        return httpx.Response(200, text=reports_html)

    assert await fetch_nse_fno_ban_list(
        reports_url,
        trading_day=trading_day,
        transport=httpx.MockTransport(empty_valid_handler),
    ) == []

    # Malformed CSV -> DataValidationError
    def malformed_handler(request: httpx.Request) -> httpx.Response:
        if "fo_secban.csv" in str(request.url):
            return httpx.Response(200, text="random,garbage,not,a,ban,file\n1,2,3\n")
        return httpx.Response(200, text=reports_html)

    with pytest.raises(DataValidationError):
        await fetch_nse_fno_ban_list(
            reports_url,
            trading_day=trading_day,
            transport=httpx.MockTransport(malformed_handler),
        )

    # Stale previous-day ban list header date -> rejected
    def stale_handler(request: httpx.Request) -> httpx.Response:
        if "fo_secban.csv" in str(request.url):
            return httpx.Response(
                200,
                text="Securities in Ban For Trade Date 18-DEC-2026:\n1,IDEA\n",
            )
        return httpx.Response(200, text=reports_html)

    with pytest.raises(DataValidationError, match="does not match"):
        await fetch_nse_fno_ban_list(
            reports_url,
            trading_day=trading_day,
            transport=httpx.MockTransport(stale_handler),
        )


@pytest.mark.asyncio
async def test_premarket_overwrites_stale_paise_tick_sizes_and_rerun_does_not_double_divide(
    tmp_path: Path,
) -> None:
    from common.models import Instrument

    trading_day = date(2026, 12, 21)
    settings = _make_settings("2027-01-15T03:30:00+05:30")
    db = Database(tmp_path / "pm_overwrite_ticks.db")
    await db.initialize()
    repo = ScannerRepository(db)

    # Seed wrong paise-scaled tick sizes (5.0 / 10.0) as if written by the old parser.
    await repo.upsert_instruments(
        [
            Instrument(
                instrument_key="NSE_EQ|HDFCBANK",
                segment="NSE_EQ",
                instrument_type="EQ",
                exchange="NSE",
                trading_symbol="HDFCBANK",
                name="HDFC Bank Ltd",
                isin="INE040A01034",
                lot_size=1,
                tick_size=5.0,
            ),
            Instrument(
                instrument_key="NSE_FO|HDFCBANK_FUT",
                segment="NSE_FO",
                instrument_type="FUT",
                exchange="NSE",
                trading_symbol="HDFCBANK26DECFUT",
                name="HDFCBANK",
                underlying_symbol="HDFCBANK",
                underlying_key="NSE_EQ|HDFCBANK",
                expiry_date=date(2026, 12, 31),
                lot_size=550,
                tick_size=10.0,
            ),
            Instrument(
                instrument_key="NSE_FO|HDFCBANK_26DEC1700CE",
                segment="NSE_FO",
                instrument_type="CE",
                exchange="NSE",
                trading_symbol="HDFCBANK26DEC1700CE",
                name="HDFCBANK26DEC1700CE",
                underlying_key="NSE_EQ|HDFCBANK",
                expiry_date=date(2026, 12, 31),
                lot_size=550,
                tick_size=5.0,
            ),
        ]
    )

    async def notify(msg: str) -> None:
        pass

    def rest_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/v2/market/holidays":
            return httpx.Response(200, json={"status": "success", "data": []})
        raise AssertionError(f"Unexpected REST call: {request.url.path}")

    cache_dir = tmp_path / "cache"

    async def fake_bod(dest: Path, **kwargs: Any) -> Path:
        if not dest.exists():
            _write_bod_gz(dest)
        return dest

    async def fake_nifty(url: str, **kwargs: Any) -> list[dict[str, str]]:
        return [{"symbol": "HDFCBANK", "industry": "Banking", "isin": "INE040A01034"}]

    async def fake_daily(client, key: str, start, end) -> list[Candle]:
        return _synthetic_daily_candles(key, 220, with_oi=key.startswith("NSE_FO|"))

    async def fake_intraday(client, key: str, unit, interval, start, end) -> list[Candle]:
        return _synthetic_1m_candles(key, sessions=10, vol_per_min=100)

    async def fake_nifty500(url: str, **kwargs: Any) -> list[dict[str, str]]:
        return [{"symbol": "HDFCBANK", "industry": "Banking", "isin": "INE040A01034"}]

    async def fake_contracts(client, underlying_key: str) -> list[dict[str, Any]]:
        return [
            {
                "instrument_key": "NSE_FO|HDFCBANK_26DEC1700CE",
                "trading_symbol": "HDFCBANK26DEC1700CE",
                "expiry": "2026-12-31",
                "strike_price": 1700.0,
                "instrument_type": "CE",
                "lot_size": 550,
            }
        ]

    async def fake_ban(url: str, **kwargs: Any) -> list[str]:
        return []

    try:
        async with _instant_rest_client(settings, rest_handler) as client:
            for run_day in (trading_day, date(2026, 12, 22)):
                await run_premarket(
                    settings,
                    client,
                    repo,
                    notify,
                    trading_date=run_day,
                    cache_dir=cache_dir,
                    bod_downloader=fake_bod,
                    nifty_fetcher=fake_nifty,
                    nifty500_fetcher=fake_nifty500,
                    ban_list_fetcher=fake_ban,
                    daily_candles_fetcher=fake_daily,
                    intraday_candles_fetcher=fake_intraday,
                    option_contracts_fetcher=fake_contracts,
                )

        eq_inst = await repo.get_instrument("NSE_EQ|HDFCBANK")
        fut_inst = await repo.get_instrument("NSE_FO|HDFCBANK_FUT")
        opt_inst = await repo.get_instrument("NSE_FO|HDFCBANK_26DEC1700CE")
        assert eq_inst is not None and eq_inst.tick_size == 0.05
        assert fut_inst is not None and fut_inst.tick_size == 0.10
        assert opt_inst is not None and opt_inst.tick_size is None
    finally:
        await db.close()
