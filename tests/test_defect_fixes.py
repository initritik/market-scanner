"""Regression tests for the 7 production defects fixed after commit 6522684."""

from __future__ import annotations

import gzip
import json
import logging
from datetime import date, datetime, timedelta
from functools import partial
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock

import httpx
import pytest

import main
from alerts.formatter import format_daily_summary
from alerts.telegram_bot import ScannerTelegramBot
from common.clock import IST
from common.errors import DataValidationError, UpstoxAPIError
from common.models import Candle, Direction, GradedOutcome, Instrument, Section, Signal
from common.rate_limiter import AsyncRateLimiter
from config import PROJECT_ROOT, load_settings
from data.universe import build_target_universe, load_json_settings
from jobs.grading import SignalGrader
from jobs.premarket import fetch_nse_fno_ban_list, retry_fno_ban_list
from main import build_application
from risk.portfolio import PortfolioRiskManager
from scanners.intraday import IntradayScanner
from storage.db import Database
from storage.repositories import ScannerRepository
from tools.run_premarket import execute_forced_premarket
from upstox.rest_client import UpstoxRestClient

_DAY = date(2026, 12, 23)


def _settings(tmp_path: Path, **overrides: str) -> Any:
    env = {
        "UPSTOX_ACCESS_TOKEN": "tok-defects",
        "UPSTOX_TOKEN_EXPIRES_AT": "2027-02-01T03:30:00+05:30",
        "TELEGRAM_BOT_TOKEN": "123456:ABCDEFGHijklmnopqrstuvwxyz12345",
        "TELEGRAM_CHAT_ID": "999999",
        "DATABASE_PATH": str(tmp_path / "storage" / "defects.db"),
        "LOG_PATH": str(tmp_path / "logs" / "defects.log"),
        "UPSTOX_MIN_REQUEST_INTERVAL_SECONDS": "0.01",
    }
    env.update(overrides)
    return load_settings(env)


@pytest.mark.asyncio
async def test_same_day_grading_uses_intraday_endpoint_and_retries_last_5_days(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    settings = _settings(tmp_path)
    ctx = await build_application(settings)
    try:
        ctx.scheduler._clock = lambda: datetime(2026, 12, 23, 15, 50, tzinfo=IST)
        seen_intraday: list[str] = []
        seen_historical: list[tuple[str, date]] = []

        async def fake_current_day(client: Any, key: str, unit: str = "days", interval: int = 1) -> list[Candle]:
            if unit == "minutes":
                seen_intraday.append(key)
                return [
                    Candle(key, datetime(2026, 12, 23, 9, 36, tzinfo=IST), "1m", 100.0, 105.0, 99.5, 104.5, 1000),
                ]
            return [Candle(key, datetime(2026, 12, 23, 15, 30, tzinfo=IST), "1d", 100.0, 105.0, 99.5, 104.5, 10000)]

        async def fake_historical_1m(client: Any, key: str, unit: str, interval: int, start: date, end: date) -> list[Candle]:
            seen_historical.append((key, start))
            if start == date(2026, 12, 21):
                return [
                    Candle(key, datetime(2026, 12, 21, 9, 36, tzinfo=IST), "1m", 100.0, 105.0, 99.5, 104.5, 1000),
                ]
            return []  # Historical returns NOTHING for today!

        monkeypatch.setattr(main, "get_current_day_candles", fake_current_day)
        monkeypatch.setattr(main, "get_intraday_candles", fake_historical_1m)

        s_today = Signal(
            id="sig-today",
            timestamp=datetime(2026, 12, 23, 9, 35, tzinfo=IST),
            trading_day=_DAY,
            section=Section.INTRADAY,
            symbol="TODAYCO",
            instrument_key="NSE_EQ|TODAYCO",
            direction=Direction.BULLISH,
            timeframe="1m",
            score=5,
            entry_price=100.0,
            stop_loss=98.0,
            target_1=104.0,
            suggested_qty=100,
        )
        s_past = Signal(
            id="sig-past",
            timestamp=datetime(2026, 12, 21, 9, 35, tzinfo=IST),
            trading_day=date(2026, 12, 21),
            section=Section.INTRADAY,
            symbol="PASTCO",
            instrument_key="NSE_EQ|PASTCO",
            direction=Direction.BULLISH,
            timeframe="1m",
            score=5,
            entry_price=100.0,
            stop_loss=98.0,
            target_1=104.0,
            suggested_qty=100,
        )
        s_missing = Signal(
            id="sig-miss",
            timestamp=datetime(2026, 12, 23, 9, 35, tzinfo=IST),
            trading_day=_DAY,
            section=Section.INTRADAY,
            symbol="MISSCO",
            instrument_key="NSE_EQ|MISSCO",
            direction=Direction.BULLISH,
            timeframe="1m",
            score=5,
            entry_price=100.0,
            stop_loss=98.0,
            target_1=104.0,
            suggested_qty=100,
        )
        for sig in (s_today, s_past):
            await ctx.repository.insert_signal_if_new(sig)
            await ctx.repository.record_signal_alert_sent(sig.id, sig.timestamp)

        res = await ctx.grader.grade_intraday_signals(_DAY)
        assert "NSE_EQ|TODAYCO" in seen_intraday
        assert ("NSE_EQ|PASTCO", date(2026, 12, 21)) in seen_historical
        assert res["target_hit"] == 2
        assert (await ctx.repository.get_signal_by_id("sig-today")).graded_outcome == GradedOutcome.TARGET_HIT
        assert (await ctx.repository.get_signal_by_id("sig-past")).graded_outcome == GradedOutcome.TARGET_HIT

        # Simulate missing_data in daily Telegram summary
        await ctx.repository.insert_signal_if_new(s_missing)
        await ctx.repository.record_signal_alert_sent(s_missing.id, s_missing.timestamp)
        summary = await ctx.grader.build_daily_summary(_DAY)
        assert summary["missing_data_count"] == 1
        assert "MissingData=1" in summary["report_text"]
        assert "Grading Missing Data: 1" in format_daily_summary(summary)
    finally:
        await ctx.scheduler.shutdown()
        await ctx.stream_manager.stop()
        await ctx.upstox_client.close()
        await ctx.database.close()


@pytest.mark.asyncio
async def test_first_breakout_fresh_vs_stale_midday_and_pre_restart(tmp_path: Path) -> None:
    db = Database(tmp_path / "bo.db")
    await db.initialize()
    repo = ScannerRepository(db)
    settings = _settings(tmp_path, INTRADAY_MAX_BREAKOUT_AGE_MINUTES="5")
    risk = PortfolioRiskManager(repo, settings, trading_day_provider=lambda: _DAY)
    scanner = IntradayScanner(settings, repo, risk, feed_is_safe=lambda: True)
    try:
        eq = Instrument("NSE_EQ|FRESH", "NSE_EQ", "EQ", "NSE", "FRESH", "FRESH", tick_size=0.05, sector="Nifty Bank")
        eq_stale = Instrument("NSE_EQ|STALE", "NSE_EQ", "EQ", "NSE", "STALE", "STALE", tick_size=0.05, sector="Nifty Bank")
        eq_mid = Instrument("NSE_EQ|MID", "NSE_EQ", "EQ", "NSE", "MID", "MID", tick_size=0.05, sector="Nifty Bank")
        eq_pre = Instrument("NSE_EQ|PRE", "NSE_EQ", "EQ", "NSE", "PRE", "PRE", tick_size=0.05, sector="Nifty Bank")
        await repo.upsert_instruments([eq, eq_stale, eq_mid, eq_pre])
        base = {
            "pdh": 105.0, "pdl": 98.0, "orh": 104.0, "orl": 99.0,
            "cumulative_volume": 5000.0, "tod_rvol_baseline_volume": 2000.0,
        }
        idx = {"ltp": 24100.0, "previous_close": 24000.0}
        sec = {"ltp": 52100.0, "previous_close": 52000.0}
        fut = {"ltp": 107.0, "previous_close": 105.0, "oi": 105000, "previous_oi": 100000}

        # 1. Fresh breakout at 09:34 (score=3, no alert yet), alerts at 09:38 (alert 09:39, age=5m) with Breakout Time 09:34.
        bar_0934 = Candle(eq.instrument_key, datetime(2026, 12, 23, 9, 34, tzinfo=IST), "1m", 104.8, 105.4, 104.5, 105.2, 1000, vwap=104.8)
        assert await scanner.evaluate_completed_candle(eq, bar_0934, base, {}, {}, {}, current_price=105.2) is None
        bar_0938 = Candle(eq.instrument_key, datetime(2026, 12, 23, 9, 38, tzinfo=IST), "1m", 105.1, 105.4, 104.5, 105.2, 1000, vwap=104.8)
        sig = await scanner.evaluate_completed_candle(eq, bar_0938, base, idx, sec, fut, current_price=105.2)
        assert sig is not None
        assert sig.metadata["breakout_time"] == datetime(2026, 12, 23, 9, 34, tzinfo=IST).isoformat()

        # 2. Stale breakout: first breakout at 09:34, tries to alert at 09:40 (6m > 5m) -> skipped.
        bar_s1 = Candle(eq_stale.instrument_key, datetime(2026, 12, 23, 9, 34, tzinfo=IST), "1m", 104.8, 105.4, 104.5, 105.2, 1000, vwap=104.8)
        assert await scanner.evaluate_completed_candle(eq_stale, bar_s1, base, {}, {}, {}, current_price=105.2) is None
        skips: list[str] = []
        bar_s2 = Candle(eq_stale.instrument_key, datetime(2026, 12, 23, 9, 39, tzinfo=IST), "1m", 105.1, 105.4, 104.5, 105.2, 1000, vwap=104.8)
        assert await scanner.evaluate_completed_candle(eq_stale, bar_s2, base, idx, sec, fut, current_price=105.2, on_skip=skips.append) is None
        assert skips == ["stale_breakout"]

        # 3. Midday-pause breakout at 11:45 recorded even though muted -> cannot alert at 13:31.
        bar_mid = Candle(eq_mid.instrument_key, datetime(2026, 12, 23, 11, 45, tzinfo=IST), "1m", 104.8, 105.4, 104.5, 105.2, 1000, vwap=104.8)
        assert await scanner.evaluate_completed_candle(eq_mid, bar_mid, base, idx, sec, fut, current_price=105.2) is None
        skips_mid: list[str] = []
        bar_after = Candle(eq_mid.instrument_key, datetime(2026, 12, 23, 13, 30, tzinfo=IST), "1m", 105.1, 105.4, 104.5, 105.2, 1000, vwap=104.8)
        assert await scanner.evaluate_completed_candle(eq_mid, bar_after, base, idx, sec, fut, current_price=105.2, on_skip=skips_mid.append) is None
        assert skips_mid == ["stale_breakout"]

        # 4. Pre-restart breakout backfilled at 09:32 -> blocks 11:01 alert even after restart.
        await repo.record_first_breakout(_DAY, eq_pre.instrument_key, Direction.BULLISH, datetime(2026, 12, 23, 9, 32, tzinfo=IST))
        skips_pre: list[str] = []
        bar_pre = Candle(eq_pre.instrument_key, datetime(2026, 12, 23, 11, 0, tzinfo=IST), "1m", 105.1, 105.4, 104.5, 105.2, 1000, vwap=104.8)
        assert await scanner.evaluate_completed_candle(eq_pre, bar_pre, base, idx, sec, fut, current_price=105.2, on_skip=skips_pre.append) is None
        assert skips_pre == ["stale_breakout"]
    finally:
        await db.close()


@pytest.mark.asyncio
async def test_worse_of_fill_unsent_excluded_watchlist_and_swing_not_triggered(tmp_path: Path) -> None:
    db = Database(tmp_path / "fills.db")
    await db.initialize()
    repo = ScannerRepository(db)
    settings = _settings(
        tmp_path,
        INTRADAY_SLIPPAGE_BPS_PER_SIDE="0.0",
        CHARGES_EQUITY_BROKERAGE_PCT="0",
        CHARGES_EQUITY_BROKERAGE_CAP_INR="0",
        CHARGES_EQUITY_STT_PCT="0",
        CHARGES_EQUITY_TRANSACTION_PCT="0",
        CHARGES_SEBI_PER_CRORE_INR="0",
        CHARGES_IPFT_PER_CRORE_INR="0",
        CHARGES_STAMP_DUTY_PCT="0",
        CHARGES_GST_PCT="0",
    )
    try:
        # 1. Worse-of fill: trigger 100, SL 98 (1R=2), TGT 104; bar opens at 101 -> fill=101, gross_r=(104-101)/2 = 1.5R.
        s_worse = Signal(
            id="s-worse", timestamp=datetime(2026, 12, 23, 9, 35, tzinfo=IST), trading_day=_DAY,
            section=Section.INTRADAY, symbol="GAPFILL", instrument_key="NSE_EQ|GAPFILL",
            direction=Direction.BULLISH, timeframe="1m", score=5,
            entry_price=100.0, stop_loss=98.0, target_1=104.0, suggested_qty=100,
        )
        # 2. Unsent intraday signal -> excluded from grading and stats, shown as "(not sent)" in /watchlist.
        s_unsent = Signal(
            id="s-unsent", timestamp=datetime(2026, 12, 23, 9, 35, tzinfo=IST), trading_day=_DAY,
            section=Section.INTRADAY, symbol="UNSENT", instrument_key="NSE_EQ|UNSENT",
            direction=Direction.BULLISH, timeframe="1m", score=5,
            entry_price=100.0, stop_loss=98.0, target_1=104.0, suggested_qty=100,
        )
        # 3. Swing signal never hits entry 200 across 15 sessions -> NOT_TRIGGERED.
        sw_day = date(2026, 12, 1)
        s_sw_nt = Signal(
            id="sw-nt", timestamp=datetime(2026, 12, 1, 15, 45, tzinfo=IST), trading_day=sw_day,
            section=Section.SWING, symbol="SWNT", instrument_key="NSE_EQ|SWNT",
            direction=Direction.BULLISH, timeframe="1d", score=5,
            entry_price=200.0, stop_loss=190.0, target_1=220.0, suggested_qty=10,
        )
        for s in (s_worse, s_unsent, s_sw_nt):
            await repo.insert_signal_if_new(s)
        await repo.record_signal_alert_sent("s-worse", datetime(2026, 12, 23, 9, 35, 3, tzinfo=IST))

        async def fetch_1m(sig: Signal, d: date) -> list[Candle]:
            return [Candle(sig.instrument_key, datetime(2026, 12, 23, 9, 36, tzinfo=IST), "1m", 101.0, 104.5, 100.5, 104.2, 1000)]

        async def fetch_1d(sig: Signal, start: date, end: date) -> list[Candle]:
            return [
                Candle(sig.instrument_key, datetime(2026, 12, 2 + i, 15, 30, tzinfo=IST), "1d", 195.0, 198.0, 185.0, 192.0, 10000)
                for i in range(15)
            ]

        grader = SignalGrader(settings, repo, intraday_1m_fetcher=fetch_1m, daily_candles_fetcher=fetch_1d)
        i_counts = await grader.grade_intraday_signals(_DAY)
        assert i_counts["graded"] == 1 and i_counts["not_sent"] == 1

        got_worse = await repo.get_signal_by_id("s-worse")
        assert got_worse.metadata["grading"]["fill_price"] == 101.0
        assert got_worse.metadata["grading"]["gross_r"] == pytest.approx(1.5)
        assert got_worse.metadata["grading"]["net_pnl_inr"] == pytest.approx(300.0)
        assert (await repo.get_signal_by_id("s-unsent")).graded_outcome is None

        summary = await grader.build_daily_summary(_DAY)
        assert summary["daily_stats"]["overall"]["signals"] == 1
        assert summary["daily_stats"]["overall"]["not_sent"] == 1
        assert summary["not_sent_count"] == 1

        sw_counts = await grader.grade_swing_signals(date(2026, 12, 23))
        assert sw_counts["not_triggered"] == 1
        assert (await repo.get_signal_by_id("sw-nt")).graded_outcome == GradedOutcome.NOT_TRIGGERED

        # /watchlist labels unsent intraday signal explicitly
        bot = ScannerTelegramBot(
            settings,
            repo,
            PortfolioRiskManager(repo, settings, trading_day_provider=lambda: _DAY),
            application=SimpleNamespace(add_handler=lambda h: None, bot=SimpleNamespace(send_message=AsyncMock())),  # type: ignore[arg-type]
            trading_day_provider=lambda: _DAY,
        )
        upd = SimpleNamespace(effective_chat=SimpleNamespace(id="999999"), effective_message=SimpleNamespace(reply_text=AsyncMock()))
        await bot._cmd_watchlist(upd, SimpleNamespace(args=[]))
        wl_text = upd.effective_message.reply_text.call_args.kwargs["text"]
        assert "UNSENT" in wl_text and "(not sent)" in wl_text
    finally:
        await db.close()


def test_sector_map_all_industries_aliases_fallback_and_unresolved_log(caplog: pytest.LogCaptureFixture) -> None:
    universe_cfg = load_json_settings(PROJECT_ROOT / "settings" / "universe.json")
    sector_map = load_json_settings(PROJECT_ROOT / "settings" / "sector_map.json")
    indices = [
        Instrument("NSE_INDEX|Nifty 50", "NSE_INDEX", "INDEX", "NSE", "NIFTY", "Nifty 50"),
        Instrument("NSE_INDEX|India VIX", "NSE_INDEX", "INDEX", "NSE", "INDIA VIX", "India VIX"),
        Instrument("NSE_INDEX|Nifty Bank", "NSE_INDEX", "INDEX", "NSE", "BANKNIFTY", "Nifty Bank"),
        Instrument("NSE_INDEX|Nifty IT", "NSE_INDEX", "INDEX", "NSE", "NIFTY IT", "Nifty IT"),
        Instrument("NSE_INDEX|Nifty Auto", "NSE_INDEX", "INDEX", "NSE", "NIFTY AUTO", "Nifty Auto"),
        Instrument("NSE_INDEX|Nifty Fin Service", "NSE_INDEX", "INDEX", "NSE", "FINNIFTY", "Nifty Fin Service"),
        Instrument("NSE_INDEX|Nifty FMCG", "NSE_INDEX", "INDEX", "NSE", "NIFTY FMCG", "Nifty FMCG"),
        Instrument("NSE_INDEX|Nifty Metal", "NSE_INDEX", "INDEX", "NSE", "NIFTY METAL", "Nifty Metal"),
        Instrument("NSE_INDEX|Nifty Pharma", "NSE_INDEX", "INDEX", "NSE", "NIFTY PHARMA", "Nifty Pharma"),
        Instrument("NSE_INDEX|Nifty Energy", "NSE_INDEX", "INDEX", "NSE", "NIFTY ENERGY", "Nifty Energy"),
        Instrument("NSE_INDEX|Nifty Realty", "NSE_INDEX", "INDEX", "NSE", "NIFTY REALTY", "Nifty Realty"),
        Instrument("NSE_INDEX|Nifty Media", "NSE_INDEX", "INDEX", "NSE", "NIFTY MEDIA", "Nifty Media"),
        Instrument("NSE_INDEX|Nifty PSU Bank", "NSE_INDEX", "INDEX", "NSE", "NIFTY PSU BANK", "Nifty PSU Bank"),
        Instrument("NSE_INDEX|Nifty Pvt Bank", "NSE_INDEX", "INDEX", "NSE", "NIFTY PVT BANK", "Nifty Pvt Bank"),
        Instrument("NSE_INDEX|NIFTY OIL AND GAS", "NSE_INDEX", "INDEX", "NSE", "NIFTY OIL AND GAS", "NIFTY OIL AND GAS"),
        Instrument("NSE_INDEX|NIFTY HEALTHCARE", "NSE_INDEX", "INDEX", "NSE", "NIFTY HEALTHCARE", "NIFTY HEALTHCARE"),
        Instrument("NSE_INDEX|NIFTY CONSR DURBL", "NSE_INDEX", "INDEX", "NSE", "NIFTY CONSR DURBL", "NIFTY CONSR DURBL"),
        Instrument("NSE_INDEX|Nifty Chemicals", "NSE_INDEX", "INDEX", "NSE", "NIFTY CHEMICALS", "Nifty Chemicals"),
        Instrument("NSE_INDEX|Nifty Infra", "NSE_INDEX", "INDEX", "NSE", "NIFTY INFRA", "Nifty Infra"),
        Instrument("NSE_INDEX|Nifty Commodities", "NSE_INDEX", "INDEX", "NSE", "NIFTY COMMODITIES", "Nifty Commodities"),
        Instrument("NSE_INDEX|Nifty Consumption", "NSE_INDEX", "INDEX", "NSE", "NIFTY CONSUMPTION", "Nifty Consumption"),
        Instrument("NSE_INDEX|Nifty Serv Sector", "NSE_INDEX", "INDEX", "NSE", "NIFTY SERV SECTOR", "Nifty Serv Sector"),
        Instrument("NSE_INDEX|NIFTY INDIA MFG", "NSE_INDEX", "INDEX", "NSE", "NIFTY INDIA MFG", "NIFTY INDIA MFG"),
    ]
    eqs = [
        Instrument("NSE_EQ|CAP", "NSE_EQ", "EQ", "NSE", "CAP", "CAP", isin="INE1"),
        Instrument("NSE_EQ|CHEM", "NSE_EQ", "EQ", "NSE", "CHEM", "CHEM", isin="INE2"),
        Instrument("NSE_EQ|CONS", "NSE_EQ", "EQ", "NSE", "CONS", "CONS", isin="INE3"),
        Instrument("NSE_EQ|SERV", "NSE_EQ", "EQ", "NSE", "SERV", "SERV", isin="INE4"),
        Instrument("NSE_EQ|TEL", "NSE_EQ", "EQ", "NSE", "TEL", "TEL", isin="INE5"),
        Instrument("NSE_EQ|OUTSIDE", "NSE_EQ", "EQ", "NSE", "OUTSIDE", "OUTSIDE", isin="INE6"),
    ]
    n50 = [{"symbol": e.trading_symbol, "industry": "", "isin": e.isin} for e in eqs]
    n500 = [
        {"symbol": "CAP", "industry": "Capital Goods", "isin": "INE1"},
        {"symbol": "CHEM", "industry": "Chemicals", "isin": "INE2"},
        {"symbol": "CONS", "industry": "Construction", "isin": "INE3"},
        {"symbol": "SERV", "industry": "Services", "isin": "INE4"},
        {"symbol": "TEL", "industry": "Telecommunication", "isin": "INE5"},
    ]
    with caplog.at_level(logging.WARNING):
        uni = build_target_universe([*indices, *eqs], n50, sector_map, industry_constituents=n500, universe_config=universe_cfg, sector_fallback_to_benchmark=True)

    assert uni["unresolved_indices"] == []
    assert uni["sector_mapping"]["CAP"]["sector_index_key"] == "NSE_INDEX|NIFTY INDIA MFG"
    assert uni["sector_mapping"]["CHEM"]["sector_index_key"] == "NSE_INDEX|Nifty Chemicals"
    assert uni["sector_mapping"]["CONS"]["sector_index_key"] == "NSE_INDEX|Nifty Infra"
    assert uni["sector_mapping"]["SERV"]["sector_index_key"] == "NSE_INDEX|Nifty Serv Sector"
    assert uni["sector_mapping"]["TEL"]["sector"] == "Nifty 50 (fallback)"
    assert uni["sector_mapping"]["TEL"]["sector_index_key"] == "NSE_INDEX|Nifty 50"
    assert uni["sector_mapping"]["OUTSIDE"]["sector"] == "Nifty 50 (fallback)"
    assert uni["sector_counts"] == {"mapped": 4, "fallback": 2, "unmapped": 0}


@pytest.mark.asyncio
async def test_ban_list_direct_csv_formats_and_retry_recovery(tmp_path: Path) -> None:
    url = "https://nsearchives.nseindia.com/content/fo/fo_secban.csv"

    # Valid real format
    def ok_handler(req: httpx.Request) -> httpx.Response:
        assert str(req.url) == url
        return httpx.Response(200, text="Securities in Ban For Trade Date 23-DEC-2026:\n1,AMBUJACEM\n2,SAIL\n")

    assert await fetch_nse_fno_ban_list(url, trading_day=_DAY, transport=httpx.MockTransport(ok_handler)) == ["AMBUJACEM", "SAIL"]

    # Empty header-only ban list -> []
    def header_only(req: httpx.Request) -> httpx.Response:
        return httpx.Response(200, text="Securities in Ban For Trade Date 23-DEC-2026:\n")

    assert await fetch_nse_fno_ban_list(url, trading_day=_DAY, transport=httpx.MockTransport(header_only)) == []

    # Wrong trade date -> DataValidationError
    def wrong_date(req: httpx.Request) -> httpx.Response:
        return httpx.Response(200, text="Securities in Ban For Trade Date 22-DEC-2026:\n1,SAIL\n")

    with pytest.raises(DataValidationError, match="does not match"):
        await fetch_nse_fno_ban_list(url, trading_day=_DAY, transport=httpx.MockTransport(wrong_date))

    # Retry succeeds and sends one recovery message
    db = Database(tmp_path / "ban_retry.db")
    await db.initialize()
    repo = ScannerRepository(db)
    notices: list[str] = []
    try:
        await repo.save_fno_ban_status(_DAY, fetched_ok=False, error_message="HTTP 403")
        res = await retry_fno_ban_list(
            repo,
            lambda m: _async_append(notices, m),
            trading_date=_DAY,
            cache_dir=tmp_path / "cache",
            transport=httpx.MockTransport(ok_handler),
        )
        assert res["fetched_ok"] is True
        assert res["banned_symbols"] == ["AMBUJACEM", "SAIL"]
        assert len(notices) == 1 and "recovered" in notices[0].lower()
    finally:
        await db.close()


async def _async_append(items: list[str], msg: str) -> None:
    items.append(msg)


@pytest.mark.asyncio
async def test_forced_premarket_overwrites_tick_size_10_to_010_and_blocks_market_hours(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    settings = _settings(tmp_path)
    db = Database(settings.database_path)
    await db.initialize()
    repo = ScannerRepository(db)
    try:
        # Seed stale wrong tick_size = 10.0 and COMPLETED premarket job.
        await repo.upsert_instruments([
            Instrument("NSE_EQ|RELIANCE", "NSE_EQ", "EQ", "NSE", "RELIANCE", "Reliance", isin="INE002A01018", tick_size=10.0),
            Instrument("NSE_EQ|ACUTAAS", "NSE_EQ", "EQ", "NSE", "ACUTAAS", "Acutaas", isin="INE001A01011", tick_size=10.0),
            Instrument("NSE_EQ|MANKIND", "NSE_EQ", "EQ", "NSE", "MANKIND", "Mankind", isin="INE003A01013", tick_size=10.0),
        ])
        pm_id = await repo.start_job("premarket", f"premarket:{_DAY.isoformat()}")
        assert pm_id is not None
        await repo.finish_job(pm_id, "COMPLETED", {"old": True})
    finally:
        await db.close()

    # Refuses during market hours unless --force
    with pytest.raises(RuntimeError, match="--force"):
        await execute_forced_premarket(
            settings,
            trading_date=_DAY,
            force=False,
            now_dt=datetime(2026, 12, 23, 11, 0, tzinfo=IST),
        )

    # Write BOD file with paise tick_size=10.0 (meaning Rs 0.10)
    bod_path = tmp_path / "NSE.json.gz"
    records = [
        {"segment": "NSE_INDEX", "instrument_type": "INDEX", "exchange": "NSE", "instrument_key": "NSE_INDEX|Nifty 50", "trading_symbol": "NIFTY", "name": "Nifty 50"},
        {"segment": "NSE_EQ", "instrument_type": "EQ", "exchange": "NSE", "instrument_key": "NSE_EQ|RELIANCE", "trading_symbol": "RELIANCE", "name": "Reliance", "isin": "INE002A01018", "tick_size": 10.0},
        {"segment": "NSE_EQ", "instrument_type": "EQ", "exchange": "NSE", "instrument_key": "NSE_EQ|ACUTAAS", "trading_symbol": "ACUTAAS", "name": "Acutaas", "isin": "INE001A01011", "tick_size": 10.0},
        {"segment": "NSE_EQ", "instrument_type": "EQ", "exchange": "NSE", "instrument_key": "NSE_EQ|MANKIND", "trading_symbol": "MANKIND", "name": "Mankind", "isin": "INE003A01013", "tick_size": 10.0},
    ]
    bod_path.write_bytes(gzip.compress(json.dumps(records).encode("utf-8")))

    def rest_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/v2/market/holidays":
            return httpx.Response(200, json={"status": "success", "data": []})
        return httpx.Response(200, json={"status": "success", "data": {"candles": []}})

    # The tool builds its own client; keep it off the live Upstox API.
    monkeypatch.setattr(
        "tools.run_premarket.UpstoxRestClient",
        partial(UpstoxRestClient, transport=httpx.MockTransport(rest_handler)),
    )

    async def fake_bod(dest: Path, **kwargs: Any) -> Path:
        return bod_path

    async def fake_nifty(url: str, **kwargs: Any) -> list[dict[str, str]]:
        return [
            {"symbol": "RELIANCE", "industry": "Oil Gas & Consumable Fuels", "isin": "INE002A01018"},
            {"symbol": "ACUTAAS", "industry": "Chemicals", "isin": "INE001A01011"},
            {"symbol": "MANKIND", "industry": "Healthcare", "isin": "INE003A01013"},
        ]

    async def fake_ban(url: str, **kwargs: Any) -> list[str]:
        return []

    async def fake_daily(client: Any, key: str, start: date, end: date) -> list[Candle]:
        return []

    async def fake_intraday(client: Any, key: str, unit: str, interval: int, start: date, end: date) -> list[Candle]:
        return []

    async def fake_contracts(client: Any, key: str) -> list[dict[str, Any]]:
        return []

    outcome = await execute_forced_premarket(
        settings,
        trading_date=_DAY,
        force=True,
        now_dt=datetime(2026, 12, 23, 11, 0, tzinfo=IST),
        notify=lambda m: _async_append([], m),
        transport=httpx.MockTransport(rest_handler),
        bod_downloader=fake_bod,
        nifty_fetcher=fake_nifty,
        nifty500_fetcher=fake_nifty,
        ban_list_fetcher=fake_ban,
        daily_candles_fetcher=fake_daily,
        intraday_candles_fetcher=fake_intraday,
        option_contracts_fetcher=fake_contracts,
    )
    assert outcome["premarket"]["market_open"] is True
    assert outcome["inspected"]["RELIANCE"]["tick_size"] == pytest.approx(0.10)
    assert outcome["inspected"]["ACUTAAS"]["tick_size"] == pytest.approx(0.10)
    assert outcome["inspected"]["MANKIND"]["tick_size"] == pytest.approx(0.10)
