"""Tests for tools/phase4_validation.py parity with replay_days and Phase 4 reporting rules."""

from __future__ import annotations

from datetime import date, datetime, timedelta
from pathlib import Path

import pytest

from common.clock import IST
from common.models import Candle, Instrument, Section
from config import load_settings
from storage.db import Database
from storage.repositories import ScannerRepository
from tools.phase4_validation import (
    format_phase4_report,
    run_phase4_validation,
)
from tools.replay import replay_days


def _bar_1d(key: str, day: date, high: float, low: float, close: float) -> Candle:
    return Candle(
        key,
        datetime(day.year, day.month, day.day, 15, 30, tzinfo=IST),
        "1d",
        open=close,
        high=max(high, close),
        low=min(low, close),
        close=close,
        volume=100_000,
    )


def _bar_1m(key: str, ts: datetime, o: float, h: float, l: float, c: float, vol: int) -> Candle:
    return Candle(key, ts, "1m", open=o, high=h, low=l, close=c, volume=vol, vwap=None)


def _session(n_key: str, b_key: str, e_key: str, day: date, *, breakout: bool) -> tuple[list[Candle], list[Candle], list[Candle]]:
    n_b, b_b, e_b = [], [], []
    cur = datetime(day.year, day.month, day.day, 9, 15, tzinfo=IST)
    end = datetime(day.year, day.month, day.day, 15, 15, tzinfo=IST)
    while cur < end:
        n_b.append(_bar_1m(n_key, cur, 24100.0, 24120.0, 24090.0, 24110.0, 0))
        b_b.append(_bar_1m(b_key, cur, 52100.0, 52150.0, 52080.0, 52120.0, 0))
        if not breakout:
            e_b.append(_bar_1m(e_key, cur, 101.0, 102.0, 100.0, 101.5, 200))
        elif cur.time() < datetime(day.year, day.month, day.day, 9, 30, tzinfo=IST).time():
            e_b.append(_bar_1m(e_key, cur, 101.0, 104.0, 100.0, 102.0, 200))
        elif cur.time() == datetime(day.year, day.month, day.day, 9, 34, tzinfo=IST).time():
            e_b.append(_bar_1m(e_key, cur, 104.5, 105.4, 104.2, 105.3, 6000))
        else:
            e_b.append(_bar_1m(e_key, cur, 105.2, 105.8, 105.0, 105.4, 100))
        cur += timedelta(minutes=1)
    return n_b, b_b, e_b


@pytest.mark.asyncio
async def test_phase4_validation_matches_replay_days_and_reports_untestable_and_holdout(tmp_path: Path) -> None:
    empty_bl = tmp_path / "empty_events.json"
    empty_bl.write_text('{"events": {}}', encoding="utf-8")
    settings = load_settings(
        {
            "UPSTOX_ACCESS_TOKEN": "tok",
            "UPSTOX_TOKEN_EXPIRES_AT": "2027-01-15T03:30:00+05:30",
            "TELEGRAM_BOT_TOKEN": "123456:ABCDEFGHijklmnopqrstuvwxyz12345",
            "TELEGRAM_CHAT_ID": "999999",
            "DATABASE_PATH": str(tmp_path / "live_unused.db"),
            "INTRADAY_RVOL_LOOKBACK_SESSIONS": "1",
            "INTRADAY_MAX_SIGNALS_PER_DAY": "5",
            "INTRADAY_MAX_SIGNALS_PER_SECTOR_DIRECTION": "2",
            "EVENT_BLOCKLIST_PATH": str(empty_bl),
        }
    )

    nifty = Instrument("NSE_INDEX|Nifty 50", "NSE_INDEX", "INDEX", "NSE", "Nifty 50", "Nifty 50")
    bank = Instrument("NSE_INDEX|Nifty Bank", "NSE_INDEX", "INDEX", "NSE", "Nifty Bank", "Nifty Bank")
    eq = Instrument(
        "NSE_EQ|HDFCBANK", "NSE_EQ", "EQ", "NSE", "HDFCBANK", "HDFCBANK",
        lot_size=1, tick_size=0.05, sector="Nifty Bank", sector_index_key=bank.instrument_key,
    )

    p1, d1 = date(2026, 6, 12), date(2026, 6, 15)
    p2, d2 = date(2026, 7, 10), date(2026, 7, 13)
    p3, d3 = date(2026, 12, 18), date(2026, 12, 21)

    daily = {
        nifty.instrument_key: [_bar_1d(nifty.instrument_key, d, 24050.0, 23950.0, 24000.0) for d in (p1, p2, p3)],
        bank.instrument_key: [_bar_1d(bank.instrument_key, d, 52050.0, 51950.0, 52000.0) for d in (p1, p2, p3)],
        eq.instrument_key: [_bar_1d(eq.instrument_key, d, 105.0, 99.0, 102.0) for d in (p1, p2, p3)],
    }
    n_all, b_all, e_all = [], [], []
    for d, bo in ((p1, False), (d1, True), (p2, False), (d2, True), (p3, False), (d3, True)):
        nb, bb, eb = _session(nifty.instrument_key, bank.instrument_key, eq.instrument_key, d, breakout=bo)
        n_all.extend(nb)
        b_all.extend(bb)
        e_all.extend(eb)

    # Run Phase 4 validation
    report = await run_phase4_validation(
        settings=settings,
        instruments=[nifty, bank, eq],
        trading_days=[d1, d2, d3],
        daily_bars_by_key=daily,
        intraday_1m_by_key={nifty.instrument_key: n_all, bank.instrument_key: b_all, eq.instrument_key: e_all},
        benchmark_key=nifty.instrument_key,
    )

    # Parity check vs replay_days on d1..d3 with all gates off
    off_settings = load_settings(
        {
            "UPSTOX_ACCESS_TOKEN": "tok",
            "UPSTOX_TOKEN_EXPIRES_AT": "2027-01-15T03:30:00+05:30",
            "TELEGRAM_BOT_TOKEN": "123456:ABCDEFGHijklmnopqrstuvwxyz12345",
            "TELEGRAM_CHAT_ID": "999999",
            "DATABASE_PATH": str(tmp_path / "live_unused2.db"),
            "INTRADAY_RVOL_LOOKBACK_SESSIONS": "1",
            "INTRADAY_MAX_SIGNALS_PER_DAY": "10000",
            "INTRADAY_MAX_SIGNALS_PER_SECTOR_DIRECTION": "10000",
            "EVENT_BLOCKLIST_PATH": str(empty_bl),
            **{f"INTRADAY_GATE_{g}": "off" for g in (
                "MARKET_TREND", "RELATIVE_STRENGTH", "DAILY_TREND", "GAP", "STOP_ATR",
                "ATR_ROOM", "CANDLE_QUALITY", "BREAKOUT_VOLUME", "CONFIRM_5M",
                "VWAP_SLOPE", "SPREAD", "EVENT_BLOCK",
            )},
        }
    )
    rep = await replay_days(
        settings=off_settings,
        replay_db_path=tmp_path / "parity.db",
        instruments=[nifty, bank, eq],
        trading_days=[d1, d2, d3],
        daily_bars_by_key=daily,
        intraday_1m_by_key={nifty.instrument_key: n_all, bank.instrument_key: b_all, eq.instrument_key: e_all},
        benchmark_key=nifty.instrument_key,
    )
    assert report["baseline"]["full"]["signals"] == rep["overall_stats"]["overall"]["signals"]
    assert report["baseline"]["full"]["triggered"] == rep["overall_stats"]["overall"]["triggered"]
    assert report["baseline"]["full"]["total_net_r"] == rep["overall_stats"]["overall"]["total_net_r"]

    # Holdout split (2/3 train = [d1, d2], 1/3 holdout = [d3])
    assert report["period"]["train_days"] == 2
    assert report["period"]["holdout_days"] == 1
    assert report["months_without_futures"] == ["2026-06", "2026-07", "2026-12"]
    assert set(report["non_testable_gates"].keys()) == {"SPREAD", "EVENT_BLOCK"}
    assert report["high_caps"]["max_per_day"] == 10_000
    assert report["real_caps"]["max_per_day"] == 5
    assert report["real_caps"]["max_per_sector_direction"] == 2
    assert all("insufficient sample" in g["recommendation"] for g in report["single_gates"])

    md = format_phase4_report(report)
    assert "Months With No Futures Data" in md
    assert "`SPREAD`" in md and "`EVENT_BLOCK`" in md
    assert "CHOSEN COMBO" in md and "real caps 5/2" in md
    assert "LIMITS" in md.upper()
