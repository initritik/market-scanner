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
    assert report_a["limits"] == list(REPLAY_LIMITS)
    assert report_a["overall_stats"]["overall"]["signals"] == 1
