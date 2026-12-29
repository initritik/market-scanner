"""Tests for tools/replay.py causal replay, separate DB guard, and explicit limits."""

from __future__ import annotations

from datetime import date, datetime, timedelta
from pathlib import Path

import pytest

from common.clock import IST
from common.errors import ConfigurationError
from common.models import Candle, Instrument, Section
from config import load_settings
from storage.db import Database
from storage.repositories import ScannerRepository
from tools.replay import REPLAY_LIMITS, format_replay_report, replay_days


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


def _build_session_bars(
    nifty_key: str,
    bank_key: str,
    eq_key: str,
    day: date,
    *,
    breakout: bool,
    future_spike_high: float = 108.0,
    future_drop_low: float = 105.0,
) -> tuple[list[Candle], list[Candle], list[Candle]]:
    n_bars: list[Candle] = []
    b_bars: list[Candle] = []
    e_bars: list[Candle] = []

    cursor = datetime(day.year, day.month, day.day, 9, 15, tzinfo=IST)
    end = datetime(day.year, day.month, day.day, 15, 15, tzinfo=IST)
    while cursor < end:
        t = cursor.time()
        n_bars.append(_bar_1m(nifty_key, cursor, 24100.0, 24120.0, 24090.0, 24110.0, 0))
        b_bars.append(_bar_1m(bank_key, cursor, 52100.0, 52150.0, 52080.0, 52120.0, 0))
        if not breakout:
            e_bars.append(_bar_1m(eq_key, cursor, 101.0, 102.0, 100.0, 101.5, 200))
        else:
            if t < datetime(day.year, day.month, day.day, 9, 30, tzinfo=IST).time():
                e_bars.append(_bar_1m(eq_key, cursor, 101.0, 104.0, 100.0, 102.0, 200))
            elif t == datetime(day.year, day.month, day.day, 9, 34, tzinfo=IST).time():
                # Strong breakout above ORH=104.0 and PDH=105.0 with heavy cumulative volume.
                e_bars.append(_bar_1m(eq_key, cursor, 104.5, 105.4, 104.2, 105.3, 6000))
            elif t == datetime(day.year, day.month, day.day, 10, 0, tzinfo=IST).time():
                e_bars.append(_bar_1m(eq_key, cursor, 105.5, future_spike_high, future_drop_low, 106.0, 500))
            else:
                e_bars.append(_bar_1m(eq_key, cursor, 105.2, 105.8, 105.0, 105.4, 100))
        cursor += timedelta(minutes=1)
    return n_bars, b_bars, e_bars


@pytest.mark.asyncio
async def test_replay_cannot_see_future_bars_and_writes_separate_db(tmp_path: Path) -> None:
    live_db = tmp_path / "live.db"
    replay_a = tmp_path / "replay_a.db"
    replay_b = tmp_path / "replay_b.db"
    settings = load_settings(
        {
            "UPSTOX_ACCESS_TOKEN": "tok",
            "UPSTOX_TOKEN_EXPIRES_AT": "2027-01-15T03:30:00+05:30",
            "TELEGRAM_BOT_TOKEN": "123456:ABCDEFGHijklmnopqrstuvwxyz12345",
            "TELEGRAM_CHAT_ID": "999999",
            "DATABASE_PATH": str(live_db),
            "INTRADAY_RVOL_LOOKBACK_SESSIONS": "1",
            "INTRADAY_MIN_STOP_PCT": "0.5",
            "INTRADAY_MAX_CHASE_R": "0.3",
        }
    )

    nifty = Instrument("NSE_INDEX|Nifty 50", "NSE_INDEX", "INDEX", "NSE", "Nifty 50", "Nifty 50")
    bank = Instrument("NSE_INDEX|Nifty Bank", "NSE_INDEX", "INDEX", "NSE", "Nifty Bank", "Nifty Bank")
    eq = Instrument(
        "NSE_EQ|HDFCBANK",
        "NSE_EQ",
        "EQ",
        "NSE",
        "HDFCBANK",
        "HDFCBANK",
        lot_size=1,
        tick_size=0.05,
        sector="Nifty Bank",
        sector_index_key=bank.instrument_key,
    )
    instruments = [nifty, bank, eq]

    prev_day = date(2026, 12, 18)  # Friday (provides PDH/PDL/PDC and 1-session RVOL baseline)
    target_day = date(2026, 12, 21)  # Monday (replayed day)
    next_day = date(2026, 12, 22)  # Tuesday (future day that MUST NOT leak into Monday!)

    # Refuse writing into live database path.
    with pytest.raises(ConfigurationError, match="must differ from live database"):
        await replay_days(
            settings=settings,
            replay_db_path=live_db,
            instruments=instruments,
            trading_days=[target_day],
            daily_bars_by_key={},
            intraday_1m_by_key={},
        )

    n_prev, b_prev, e_prev = _build_session_bars(nifty.instrument_key, bank.instrument_key, eq.instrument_key, prev_day, breakout=False)
    n_a, b_a, e_a = _build_session_bars(
        nifty.instrument_key, bank.instrument_key, eq.instrument_key, target_day, breakout=True, future_spike_high=108.0, future_drop_low=105.0
    )
    n_b, b_b, e_b = _build_session_bars(
        nifty.instrument_key, bank.instrument_key, eq.instrument_key, target_day, breakout=True, future_spike_high=250.0, future_drop_low=60.0
    )

    daily_a = {
        nifty.instrument_key: [_bar_1d(nifty.instrument_key, prev_day, 24050.0, 23950.0, 24000.0)],
        bank.instrument_key: [_bar_1d(bank.instrument_key, prev_day, 52050.0, 51950.0, 52000.0)],
        eq.instrument_key: [_bar_1d(eq.instrument_key, prev_day, 105.0, 99.0, 102.0)],
    }
    daily_b = {
        nifty.instrument_key: [
            _bar_1d(nifty.instrument_key, prev_day, 24050.0, 23950.0, 24000.0),
            _bar_1d(nifty.instrument_key, target_day, 99999.0, 100.0, 50000.0),
            _bar_1d(nifty.instrument_key, next_day, 99999.0, 100.0, 50000.0),
        ],
        bank.instrument_key: [
            _bar_1d(bank.instrument_key, prev_day, 52050.0, 51950.0, 52000.0),
            _bar_1d(bank.instrument_key, next_day, 99999.0, 100.0, 50000.0),
        ],
        eq.instrument_key: [
            _bar_1d(eq.instrument_key, prev_day, 105.0, 99.0, 102.0),
            _bar_1d(eq.instrument_key, target_day, 999.0, 10.0, 500.0),
            _bar_1d(eq.instrument_key, next_day, 999.0, 10.0, 500.0),
        ],
    }

    report_a = await replay_days(
        settings=settings,
        replay_db_path=replay_a,
        instruments=instruments,
        trading_days=[target_day],
        daily_bars_by_key=daily_a,
        intraday_1m_by_key={
            nifty.instrument_key: [*n_prev, *n_a],
            bank.instrument_key: [*b_prev, *b_a],
            eq.instrument_key: [*e_prev, *e_a],
        },
        benchmark_key=nifty.instrument_key,
    )
    report_b = await replay_days(
        settings=settings,
        replay_db_path=replay_b,
        instruments=instruments,
        trading_days=[target_day],
        daily_bars_by_key=daily_b,
        intraday_1m_by_key={
            nifty.instrument_key: [*n_prev, *n_b],
            bank.instrument_key: [*b_prev, *b_b],
            eq.instrument_key: [*e_prev, *e_b],
        },
        benchmark_key=nifty.instrument_key,
    )

    assert not live_db.exists()
    assert replay_a.is_file() and replay_b.is_file()

    db_a = Database(replay_a)
    db_b = Database(replay_b)
    await db_a.initialize()
    await db_b.initialize()
    try:
        sigs_a = await ScannerRepository(db_a).get_signals(target_day, section=Section.INTRADAY.value)
        sigs_b = await ScannerRepository(db_b).get_signals(target_day, section=Section.INTRADAY.value)
        assert len(sigs_a) == 1 and len(sigs_b) == 1
        sa, sb = sigs_a[0], sigs_b[0]
        # Signal generation at 09:35 must be completely invariant to mutated future bars (10:00+, day D daily, D+1 daily)!
        assert sa.timestamp == sb.timestamp == datetime(2026, 12, 21, 9, 35, tzinfo=IST)
        assert sa.alert_sent_at == datetime(2026, 12, 21, 9, 35, 3, tzinfo=IST)
        assert sa.entry_price == sb.entry_price
        assert sa.stop_loss == sb.stop_loss
        assert sa.target_1 == sb.target_1
        assert sa.score == sb.score
        assert sa.metadata["atp"] == pytest.approx(sb.metadata["atp"])
        assert sa.metadata["rvol"] == pytest.approx(sb.metadata["rvol"])
        assert sa.metadata["orh"] == sb.metadata["orh"] == 104.0
        assert sa.metadata["pdh"] == sb.metadata["pdh"] == 105.0
    finally:
        await db_a.close()
        await db_b.close()

    formatted = format_replay_report(report_a)
    assert "LIMITS:" in formatted
    assert "ATP/VWAP" in formatted
    assert "futures_oi_buildup" in formatted
    assert "SAMPLE TOO SMALL" in formatted
    assert "Futures OI Availability:" in formatted
    assert "By Month:" in formatted
    assert "By Direction:" in formatted
    assert "By Sector:" in formatted
    assert report_a["limits"] == list(REPLAY_LIMITS)
    assert report_a["overall_stats"]["overall"]["signals"] == 1
    assert report_a["futures_availability"]["unavailable"] > 0
    assert report_a["futures_availability"]["available"] == 0


@pytest.mark.asyncio
async def test_replay_baseline_parity_futures_oi_costs_and_metrics(tmp_path: Path) -> None:
    live_db = tmp_path / "live_unused.db"
    replay_db = tmp_path / "replay_fut.db"
    settings = load_settings(
        {
            "UPSTOX_ACCESS_TOKEN": "tok",
            "UPSTOX_TOKEN_EXPIRES_AT": "2027-01-15T03:30:00+05:30",
            "TELEGRAM_BOT_TOKEN": "123456:ABCDEFGHijklmnopqrstuvwxyz12345",
            "TELEGRAM_CHAT_ID": "999999",
            "DATABASE_PATH": str(live_db),
            "INTRADAY_RVOL_LOOKBACK_SESSIONS": "1",
            "INTRADAY_SLIPPAGE_BPS_PER_SIDE": "5.0",
            "INTRADAY_MIN_STOP_PCT": "0.5",
            "INTRADAY_MAX_CHASE_R": "0.3",
        }
    )

    nifty = Instrument("NSE_INDEX|Nifty 50", "NSE_INDEX", "INDEX", "NSE", "Nifty 50", "Nifty 50")
    bank = Instrument("NSE_INDEX|Nifty Bank", "NSE_INDEX", "INDEX", "NSE", "Nifty Bank", "Nifty Bank")
    eq = Instrument(
        "NSE_EQ|HDFCBANK",
        "NSE_EQ",
        "EQ",
        "NSE",
        "HDFCBANK",
        "HDFCBANK",
        lot_size=1,
        tick_size=0.05,
        sector="Nifty Bank",
        sector_index_key=bank.instrument_key,
    )
    fut = Instrument(
        "NSE_FO|HDFCBANK_FUT",
        "NSE_FO",
        "FUT",
        "NSE",
        "HDFCBANK26DECFUT",
        "HDFCBANK",
        underlying_symbol="HDFCBANK",
        underlying_key=eq.instrument_key,
        expiry_date=date(2026, 12, 31),
        lot_size=550,
        tick_size=0.05,
    )

    # Provide 60 historical trading days so atr14, ema20, ema50 are all populated.
    target_day = date(2026, 12, 21)
    hist_days: list[date] = []
    cur = target_day - timedelta(days=1)
    while len(hist_days) < 60:
        if cur.weekday() < 5:
            hist_days.append(cur)
        cur -= timedelta(days=1)
    hist_days.reverse()
    prev_day = hist_days[-1]

    daily_by_key = {
        nifty.instrument_key: [_bar_1d(nifty.instrument_key, d, 24050.0, 23950.0, 24000.0) for d in hist_days],
        bank.instrument_key: [_bar_1d(bank.instrument_key, d, 52050.0, 51950.0, 52000.0) for d in hist_days],
        eq.instrument_key: [
            _bar_1d(eq.instrument_key, d, 105.0, 99.0, 102.0) for d in hist_days
        ],
    }
    fut_daily = {
        fut.instrument_key: [
            Candle(
                fut.instrument_key,
                datetime(prev_day.year, prev_day.month, prev_day.day, 15, 30, tzinfo=IST),
                "1d",
                open=104.0,
                high=106.0,
                low=103.0,
                close=105.0,
                volume=50_000,
                oi_close=100_000,
            )
        ]
    }
    n_prev, b_prev, e_prev = _build_session_bars(nifty.instrument_key, bank.instrument_key, eq.instrument_key, prev_day, breakout=False)
    n_t, b_t, e_t = _build_session_bars(nifty.instrument_key, bank.instrument_key, eq.instrument_key, target_day, breakout=True, future_spike_high=112.0, future_drop_low=105.0)
    # Keep 09:30..09:33 below PDH (105.0) so breakout happens on the heavy-volume 09:34 bar -> score +5 with futures OI.
    e_t = [
        _bar_1m(eq.instrument_key, bar.timestamp, 104.2, 104.8, 103.9, 104.5, bar.volume)
        if datetime(target_day.year, target_day.month, target_day.day, 9, 30, tzinfo=IST)
        <= bar.timestamp
        < datetime(target_day.year, target_day.month, target_day.day, 9, 34, tzinfo=IST)
        else bar
        for bar in e_t
    ]
    fut_1m: list[Candle] = []
    ts_cur = datetime(target_day.year, target_day.month, target_day.day, 9, 15, tzinfo=IST)
    ts_end = datetime(target_day.year, target_day.month, target_day.day, 15, 15, tzinfo=IST)
    while ts_cur < ts_end:
        fut_1m.append(Candle(fut.instrument_key, ts_cur, "1m", 106.5, 107.0, 106.0, 106.8, 1000, oi_close=108_000))
        ts_cur += timedelta(minutes=1)

    report = await replay_days(
        settings=settings,
        replay_db_path=replay_db,
        instruments=[nifty, bank, eq],
        trading_days=[target_day],
        daily_bars_by_key=daily_by_key,
        intraday_1m_by_key={
            nifty.instrument_key: [*n_prev, *n_t],
            bank.instrument_key: [*b_prev, *b_t],
            eq.instrument_key: [*e_prev, *e_t],
        },
        futures_instruments=[fut],
        futures_daily_by_key=fut_daily,
        futures_1m_by_key={fut.instrument_key: fut_1m},
        benchmark_key=nifty.instrument_key,
    )

    assert report["futures_availability"]["available"] > 0
    assert report["futures_availability"]["unavailable"] == 0

    db = Database(replay_db)
    await db.initialize()
    try:
        repo = ScannerRepository(db)
        sigs = await repo.get_signals(target_day, section=Section.INTRADAY.value)
        assert len(sigs) == 1
        sig = sigs[0]
        # Futures OI buildup contributed +1 -> score is +5 (not capped at +4).
        assert sig.score == 5
        assert sig.metadata["scores"]["futures_oi_buildup"] == 1
        # Slippage and Zerodha charges applied identically to live grading.
        grading = sig.metadata["grading"]
        assert grading["charges_model"] == "zerodha_equity_intraday"
        assert grading["slippage_bps_per_side"] == pytest.approx(5.0)
        assert grading["slippage_inr"] > 0
        assert grading["charges_inr"] > 0

        # Baseline parity: atr14, ema20, ema50 stored and logged on candidate.
        bl = await repo.get_daily_baseline(eq.instrument_key, target_day)
        assert bl is not None
        assert bl["atr14"] is not None
        assert bl["ema20"] is not None
        assert bl["ema50"] is not None
        cands = await repo.get_intraday_candidates()
        assert cands and cands[0]["features"]["atr14"] == pytest.approx(bl["atr14"])
        assert cands[0]["features"]["ema20"] == pytest.approx(bl["ema20"])
        assert cands[0]["features"]["ema50"] == pytest.approx(bl["ema50"])
    finally:
        await db.close()

    # Check splits & metrics present in report and formatted output.
    ov = report["overall_stats"]["overall"]
    assert ov["sample_too_small"] is True
    assert "expectancy_net_r" in ov
    assert "expectancy_ci_95" in ov
    assert "profit_factor" in ov
    assert "max_drawdown_r" in ov
    assert "2026-12" in report["overall_stats"]["by_month"]
    assert "BULLISH" in report["overall_stats"]["by_direction"]
    assert "Nifty Bank" in report["overall_stats"]["by_sector"]
    assert "09:30" in report["overall_stats"]["by_time_bucket"]
    assert "SAMPLE TOO SMALL" in format_replay_report(report)


@pytest.mark.asyncio
async def test_replay_rejects_far_month_futures_and_splits_futures_coverage(tmp_path: Path) -> None:
    live_db = tmp_path / "live_unused_far.db"
    replay_db = tmp_path / "replay_far.db"
    settings = load_settings(
        {
            "UPSTOX_ACCESS_TOKEN": "tok",
            "UPSTOX_TOKEN_EXPIRES_AT": "2027-01-15T03:30:00+05:30",
            "TELEGRAM_BOT_TOKEN": "123456:ABCDEFGHijklmnopqrstuvwxyz12345",
            "TELEGRAM_CHAT_ID": "999999",
            "DATABASE_PATH": str(live_db),
            "INTRADAY_RVOL_LOOKBACK_SESSIONS": "1",
            "INTRADAY_MIN_STOP_PCT": "0.5",
            "INTRADAY_MAX_CHASE_R": "0.3",
        }
    )

    nifty = Instrument("NSE_INDEX|Nifty 50", "NSE_INDEX", "INDEX", "NSE", "Nifty 50", "Nifty 50")
    bank = Instrument("NSE_INDEX|Nifty Bank", "NSE_INDEX", "INDEX", "NSE", "Nifty Bank", "Nifty Bank")
    eq = Instrument(
        "NSE_EQ|HDFCBANK",
        "NSE_EQ",
        "EQ",
        "NSE",
        "HDFCBANK",
        "HDFCBANK",
        lot_size=1,
        tick_size=0.05,
        sector="Nifty Bank",
        sector_index_key=bank.instrument_key,
    )
    # Only a December contract is active today — on a June day (>35 days away) it MUST NOT be used!
    dec_fut = Instrument(
        "NSE_FO|HDFCBANK_DEC",
        "NSE_FO",
        "FUT",
        "NSE",
        "HDFCBANK26DECFUT",
        "HDFCBANK",
        underlying_symbol="HDFCBANK",
        underlying_key=eq.instrument_key,
        expiry_date=date(2026, 12, 31),
        lot_size=550,
        tick_size=0.05,
    )

    prev_june = date(2026, 6, 12)  # Friday
    june_day = date(2026, 6, 15)   # Monday (199 days before Dec 31 expiry)
    prev_dec = date(2026, 12, 18)  # Friday
    dec_day = date(2026, 12, 21)   # Monday (10 days before Dec 31 expiry -> valid!)

    daily_by_key = {
        nifty.instrument_key: [
            _bar_1d(nifty.instrument_key, prev_june, 24050.0, 23950.0, 24000.0),
            _bar_1d(nifty.instrument_key, prev_dec, 24050.0, 23950.0, 24000.0),
        ],
        bank.instrument_key: [
            _bar_1d(bank.instrument_key, prev_june, 52050.0, 51950.0, 52000.0),
            _bar_1d(bank.instrument_key, prev_dec, 52050.0, 51950.0, 52000.0),
        ],
        eq.instrument_key: [
            _bar_1d(eq.instrument_key, prev_june, 105.0, 99.0, 102.0),
            _bar_1d(eq.instrument_key, prev_dec, 105.0, 99.0, 102.0),
        ],
    }
    fut_daily = {
        dec_fut.instrument_key: [
            Candle(dec_fut.instrument_key, datetime(2026, 6, 12, 15, 30, tzinfo=IST), "1d", 104.0, 106.0, 103.0, 105.0, 50_000, oi_close=100_000),
            Candle(dec_fut.instrument_key, datetime(2026, 12, 18, 15, 30, tzinfo=IST), "1d", 104.0, 106.0, 103.0, 105.0, 50_000, oi_close=100_000),
        ]
    }

    def _delayed_breakout(day: date) -> tuple[list[Candle], list[Candle], list[Candle]]:
        n_b, b_b, e_b = _build_session_bars(nifty.instrument_key, bank.instrument_key, eq.instrument_key, day, breakout=True)
        e_b = [
            _bar_1m(eq.instrument_key, bar.timestamp, 104.2, 104.8, 103.9, 104.5, bar.volume)
            if datetime(day.year, day.month, day.day, 9, 30, tzinfo=IST)
            <= bar.timestamp
            < datetime(day.year, day.month, day.day, 9, 34, tzinfo=IST)
            else bar
            for bar in e_b
        ]
        return n_b, b_b, e_b

    n_pj, b_pj, e_pj = _build_session_bars(nifty.instrument_key, bank.instrument_key, eq.instrument_key, prev_june, breakout=False)
    n_j, b_j, e_j = _delayed_breakout(june_day)
    n_pd, b_pd, e_pd = _build_session_bars(nifty.instrument_key, bank.instrument_key, eq.instrument_key, prev_dec, breakout=False)
    n_d, b_d, e_d = _delayed_breakout(dec_day)

    fut_1m: list[Candle] = []
    for d in (june_day, dec_day):
        ts_cur = datetime(d.year, d.month, d.day, 9, 15, tzinfo=IST)
        ts_end = datetime(d.year, d.month, d.day, 15, 15, tzinfo=IST)
        while ts_cur < ts_end:
            fut_1m.append(Candle(dec_fut.instrument_key, ts_cur, "1m", 106.5, 107.0, 106.0, 106.8, 1000, oi_close=108_000))
            ts_cur += timedelta(minutes=1)

    report = await replay_days(
        settings=settings,
        replay_db_path=replay_db,
        instruments=[nifty, bank, eq],
        trading_days=[june_day, dec_day],
        daily_bars_by_key=daily_by_key,
        intraday_1m_by_key={
            nifty.instrument_key: [*n_pj, *n_j, *n_pd, *n_d],
            bank.instrument_key: [*b_pj, *b_j, *b_pd, *b_d],
            eq.instrument_key: [*e_pj, *e_j, *e_pd, *e_d],
        },
        futures_instruments=[dec_fut],
        futures_daily_by_key=fut_daily,
        futures_1m_by_key={dec_fut.instrument_key: fut_1m},
        benchmark_key=nifty.instrument_key,
    )

    assert report["futures_availability"]["by_reason"]["expired_contract_unavailable"] > 0
    assert report["stats_by_futures_coverage"]["with_futures"]["stock_days"] == 1
    assert report["stats_by_futures_coverage"]["without_futures"]["stock_days"] == 1
    assert report["stats_by_futures_coverage"]["with_futures"]["stats"]["overall"]["signals"] == 1
    assert report["stats_by_futures_coverage"]["without_futures"]["stats"]["overall"]["signals"] == 1

    db = Database(replay_db)
    await db.initialize()
    try:
        repo = ScannerRepository(db)
        june_sigs = await repo.get_signals(june_day, section=Section.INTRADAY.value)
        dec_sigs = await repo.get_signals(dec_day, section=Section.INTRADAY.value)
        assert len(june_sigs) == 1 and june_sigs[0].metadata["scores"]["futures_oi_buildup"] == 0
        assert len(dec_sigs) == 1 and dec_sigs[0].metadata["scores"]["futures_oi_buildup"] == 1
    finally:
        await db.close()

    formatted = format_replay_report(report)
    assert "With Futures Data" in formatted
    assert "Without Futures Data" in formatted


@pytest.mark.asyncio
async def test_replay_spread_enforce_never_rejects_and_event_blocklist_applies_per_day(tmp_path: Path) -> None:
    import json

    live_db = tmp_path / "live_unused_ev.db"
    replay_db = tmp_path / "replay_ev.db"
    blocklist_path = tmp_path / "event_blocklist.json"
    prev_day1 = date(2026, 12, 14)  # Monday — non-breakout baseline before day1
    day1 = date(2026, 12, 15)       # Tuesday — blocked by event_blocklist.json
    prev_day2 = date(2026, 12, 21)  # Monday — non-breakout baseline before day2
    day2 = date(2026, 12, 22)       # Tuesday — explicitly checked empty (allowed)
    blocklist_path.write_text(
        json.dumps({"events": {day1.isoformat(): ["HDFCBANK"], day2.isoformat(): []}}),
        encoding="utf-8",
    )

    settings = load_settings(
        {
            "UPSTOX_ACCESS_TOKEN": "tok",
            "UPSTOX_TOKEN_EXPIRES_AT": "2027-01-15T03:30:00+05:30",
            "TELEGRAM_BOT_TOKEN": "123456:ABCDEFGHijklmnopqrstuvwxyz12345",
            "TELEGRAM_CHAT_ID": "999999",
            "DATABASE_PATH": str(live_db),
            "INTRADAY_RVOL_LOOKBACK_SESSIONS": "1",
            "INTRADAY_MIN_STOP_PCT": "0.5",
            "INTRADAY_MAX_CHASE_R": "0.3",
            "INTRADAY_GATE_SPREAD": "enforce",
            "INTRADAY_GATE_EVENT_BLOCK": "enforce",
            "EVENT_BLOCKLIST_PATH": str(blocklist_path),
        }
    )

    nifty = Instrument("NSE_INDEX|Nifty 50", "NSE_INDEX", "INDEX", "NSE", "Nifty 50", "Nifty 50")
    bank = Instrument("NSE_INDEX|Nifty Bank", "NSE_INDEX", "INDEX", "NSE", "Nifty Bank", "Nifty Bank")
    eq = Instrument(
        "NSE_EQ|HDFCBANK",
        "NSE_EQ",
        "EQ",
        "NSE",
        "HDFCBANK",
        "HDFCBANK",
        lot_size=1,
        tick_size=0.05,
        sector="Nifty Bank",
        sector_index_key=bank.instrument_key,
    )

    daily_by_key = {
        nifty.instrument_key: [
            _bar_1d(nifty.instrument_key, prev_day1, 24050.0, 23950.0, 24000.0),
            _bar_1d(nifty.instrument_key, prev_day2, 24050.0, 23950.0, 24000.0),
        ],
        bank.instrument_key: [
            _bar_1d(bank.instrument_key, prev_day1, 52050.0, 51950.0, 52000.0),
            _bar_1d(bank.instrument_key, prev_day2, 52050.0, 51950.0, 52000.0),
        ],
        eq.instrument_key: [
            _bar_1d(eq.instrument_key, prev_day1, 105.0, 99.0, 102.0),
            _bar_1d(eq.instrument_key, prev_day2, 105.0, 99.0, 102.0),
        ],
    }

    n_p1, b_p1, e_p1 = _build_session_bars(nifty.instrument_key, bank.instrument_key, eq.instrument_key, prev_day1, breakout=False)
    n_1, b_1, e_1 = _build_session_bars(nifty.instrument_key, bank.instrument_key, eq.instrument_key, day1, breakout=True)
    n_p2, b_p2, e_p2 = _build_session_bars(nifty.instrument_key, bank.instrument_key, eq.instrument_key, prev_day2, breakout=False)
    n_2, b_2, e_2 = _build_session_bars(nifty.instrument_key, bank.instrument_key, eq.instrument_key, day2, breakout=True)

    report = await replay_days(
        settings=settings,
        replay_db_path=replay_db,
        instruments=[nifty, bank, eq],
        trading_days=[day1, day2],
        daily_bars_by_key=daily_by_key,
        intraday_1m_by_key={
            nifty.instrument_key: [*n_p1, *n_1, *n_p2, *n_2],
            bank.instrument_key: [*b_p1, *b_1, *b_p2, *b_2],
            eq.instrument_key: [*e_p1, *e_1, *e_p2, *e_2],
        },
        benchmark_key=nifty.instrument_key,
    )

    assert report["non_replayable_gates"] == ["SPREAD"]
    assert report["spread_override_applied"] is True
    assert "SPREAD (not replayable from candles)" in format_replay_report(report)

    db = Database(replay_db)
    await db.initialize()
    try:
        repo = ScannerRepository(db)
        day1_sigs = await repo.get_signals(day1, section=Section.INTRADAY.value)
        day2_sigs = await repo.get_signals(day2, section=Section.INTRADAY.value)
        # day1 blocked by EVENT_BLOCK; day2 allowed even though INTRADAY_GATE_SPREAD=enforce!
        assert day1_sigs == []
        assert len(day2_sigs) == 1
        assert day2_sigs[0].metadata["gates"]["SPREAD"]["passed"] is None
        assert day2_sigs[0].metadata["gates"]["SPREAD"]["mode"] == "shadow"
        assert day2_sigs[0].metadata["gates"]["EVENT_BLOCK"]["passed"] is True

        day1_cands = await repo.get_intraday_candidates(start_day=day1, end_day=day1)
        assert any(
            c["skip_reason"] == "gate_event_block" and c["gates"]["EVENT_BLOCK"]["passed"] is False
            for c in day1_cands
        )
    finally:
        await db.close()


@pytest.mark.asyncio
async def test_replay_missing_event_blocklist_date_returns_na_and_warns_once(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    import json
    import logging

    live_db = tmp_path / "live_unused_ev2.db"
    replay_db = tmp_path / "replay_ev2.db"
    blocklist_path = tmp_path / "event_blocklist_missing.json"
    prev_day = date(2026, 12, 21)
    day_missing = date(2026, 12, 22)
    blocklist_path.write_text(json.dumps({"events": {}}), encoding="utf-8")

    settings = load_settings(
        {
            "UPSTOX_ACCESS_TOKEN": "tok",
            "UPSTOX_TOKEN_EXPIRES_AT": "2027-01-15T03:30:00+05:30",
            "TELEGRAM_BOT_TOKEN": "123456:ABCDEFGHijklmnopqrstuvwxyz12345",
            "TELEGRAM_CHAT_ID": "999999",
            "DATABASE_PATH": str(live_db),
            "INTRADAY_RVOL_LOOKBACK_SESSIONS": "1",
            "INTRADAY_MIN_STOP_PCT": "0.5",
            "INTRADAY_MAX_CHASE_R": "0.3",
            "INTRADAY_GATE_EVENT_BLOCK": "shadow",
            "EVENT_BLOCKLIST_PATH": str(blocklist_path),
        }
    )

    nifty = Instrument("NSE_INDEX|Nifty 50", "NSE_INDEX", "INDEX", "NSE", "Nifty 50", "Nifty 50")
    bank = Instrument("NSE_INDEX|Nifty Bank", "NSE_INDEX", "INDEX", "NSE", "Nifty Bank", "Nifty Bank")
    eq = Instrument(
        "NSE_EQ|HDFCBANK", "NSE_EQ", "EQ", "NSE", "HDFCBANK", "HDFCBANK",
        lot_size=1, tick_size=0.05, sector="Nifty Bank", sector_index_key=bank.instrument_key,
    )
    daily_by_key = {
        nifty.instrument_key: [_bar_1d(nifty.instrument_key, prev_day, 24050.0, 23950.0, 24000.0)],
        bank.instrument_key: [_bar_1d(bank.instrument_key, prev_day, 52050.0, 51950.0, 52000.0)],
        eq.instrument_key: [_bar_1d(eq.instrument_key, prev_day, 105.0, 99.0, 102.0)],
    }
    n_p, b_p, e_p = _build_session_bars(nifty.instrument_key, bank.instrument_key, eq.instrument_key, prev_day, breakout=False)
    n_d, b_d, e_d = _build_session_bars(nifty.instrument_key, bank.instrument_key, eq.instrument_key, day_missing, breakout=True)

    with caplog.at_level(logging.WARNING, logger="tools.replay"):
        await replay_days(
            settings=settings,
            replay_db_path=replay_db,
            instruments=[nifty, bank, eq],
            trading_days=[day_missing],
            daily_bars_by_key=daily_by_key,
            intraday_1m_by_key={
                nifty.instrument_key: [*n_p, *n_d],
                bank.instrument_key: [*b_p, *b_d],
                eq.instrument_key: [*e_p, *e_d],
            },
            benchmark_key=nifty.instrument_key,
        )

    warnings = [r for r in caplog.records if "has no entry for 2026-12-22" in r.getMessage()]
    assert len(warnings) == 1

    db = Database(replay_db)
    await db.initialize()
    try:
        repo = ScannerRepository(db)
        sigs = await repo.get_signals(day_missing, section=Section.INTRADAY.value)
        assert len(sigs) == 1
        assert sigs[0].metadata["gates"]["EVENT_BLOCK"]["passed"] is None
    finally:
        await db.close()
