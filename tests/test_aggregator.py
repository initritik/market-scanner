"""Unit tests for the memory-efficient real-time CandleAggregator."""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone

import pytest

from common.clock import IST
from common.models import Candle, Tick
from data.aggregator import CandleAggregator


def _tick(
    key: str,
    ts: datetime,
    ltp: float,
    *,
    vtt: int | None = None,
    atp: float | None = None,
    oi: int | None = None,
) -> Tick:
    return Tick(
        instrument_key=key,
        timestamp=ts,
        ltp=ltp,
        vtt=vtt,
        atp=atp,
        oi=oi,
    )


def test_1m_and_15m_aggregation_oi_and_opening_range() -> None:
    agg = CandleAggregator()
    key = "NSE_FO|FUT_1"

    # 09:15 bucket (UTC 03:45 -> IST 09:15)
    assert agg.process_tick(_tick(key, datetime(2026, 12, 21, 3, 45, 5, tzinfo=timezone.utc), 100.0, vtt=1000, atp=100.0, oi=50_000)) == []
    assert agg.process_tick(_tick(key, datetime(2026, 12, 21, 9, 15, 30, tzinfo=IST), 104.0, vtt=1200, atp=101.5, oi=50_300)) == []
    assert agg.process_tick(_tick(key, datetime(2026, 12, 21, 9, 15, 55, tzinfo=IST), 98.0, vtt=1350, atp=100.8, oi=50_250)) == []
    assert agg.get_latest_price(key) == pytest.approx(98.0)

    # Tick at 09:16:05 closes the 09:15 1m bar ONLY (15m bar still open)
    emitted_1m = agg.process_tick(_tick(key, datetime(2026, 12, 21, 9, 16, 5, tzinfo=IST), 102.0, vtt=1500, atp=101.0, oi=50_400))
    assert len(emitted_1m) == 1
    bar_1m = emitted_1m[0]
    assert bar_1m.interval == "1m"
    assert bar_1m.timestamp == datetime(2026, 12, 21, 9, 15, tzinfo=IST)
    assert (bar_1m.open, bar_1m.high, bar_1m.low, bar_1m.close) == (100.0, 104.0, 98.0, 98.0)
    assert bar_1m.volume == 350  # 1350 - 1000
    assert bar_1m.vwap == pytest.approx(100.8)
    assert bar_1m.oi_open == 50_000
    assert bar_1m.oi_close == 50_250
    assert bar_1m.oi_delta == 250
    assert agg.get_opening_range(key) is None  # 09:15-09:30 not finished yet

    # Tick at 09:30:00 closes 09:16 1m bar AND 09:15-09:30 15m bar
    emitted_close = agg.process_tick(_tick(key, datetime(2026, 12, 21, 9, 30, 0, tzinfo=IST), 105.0, vtt=1800, atp=102.0, oi=51_000))
    assert [c.interval for c in emitted_close] == ["1m", "15m"]

    bar_15m = emitted_close[1]
    assert bar_15m.timestamp == datetime(2026, 12, 21, 9, 15, tzinfo=IST)
    assert (bar_15m.open, bar_15m.high, bar_15m.low, bar_15m.close) == (100.0, 104.0, 98.0, 102.0)
    assert bar_15m.volume == 500  # 1500 - 1000
    assert bar_15m.oi_delta == 400  # 50400 - 50000

    # Opening range captured exclusively from 09:15-09:30 candle
    or_data = agg.get_opening_range(key)
    assert or_data is not None
    assert or_data["start"] == datetime(2026, 12, 21, 9, 15, tzinfo=IST)
    assert or_data["end"] == datetime(2026, 12, 21, 9, 30, tzinfo=IST)
    assert or_data["high"] == pytest.approx(104.0)
    assert or_data["low"] == pytest.approx(98.0)

    assert agg.get_latest_1m(key) == emitted_close[0]
    assert agg.get_latest_15m(key) == bar_15m


def test_late_start_does_not_fabricate_opening_range() -> None:
    agg = CandleAggregator()
    key = "NSE_EQ|LATE"
    agg.process_tick(_tick(key, datetime(2026, 12, 21, 9, 32, 0, tzinfo=IST), 200.0, vtt=5000))
    agg.process_tick(_tick(key, datetime(2026, 12, 21, 9, 45, 0, tzinfo=IST), 205.0, vtt=5200))
    assert agg.get_latest_15m(key) is not None
    assert agg.get_opening_range(key) is None


def test_duplicates_out_of_order_vtt_reset_and_reconnect_gap() -> None:
    agg = CandleAggregator()
    key = "NSE_EQ|RESILIENT"

    t0 = datetime(2026, 12, 21, 9, 15, 10, tzinfo=IST)
    agg.process_tick(_tick(key, t0, 100.0, vtt=1000))
    # Exact duplicate tick ignored
    assert agg.process_tick(_tick(key, t0, 100.0, vtt=1000)) == []
    # Out-of-order tick ignored
    assert agg.process_tick(_tick(key, t0 - timedelta(seconds=5), 95.0, vtt=900)) == []
    # vtt reset drops from 1000 to 50 -> zero delta (never negative)
    agg.process_tick(_tick(key, t0 + timedelta(seconds=10), 101.0, vtt=50))
    # Subsequent delta calculated from new baseline 50
    agg.process_tick(_tick(key, t0 + timedelta(seconds=20), 102.0, vtt=150))

    # Reconnection gap: jump from 09:15 to 09:19 -> emits ONLY 09:15, no synthetic 09:16-09:18 bars
    emitted = agg.process_tick(_tick(key, datetime(2026, 12, 21, 9, 19, 0, tzinfo=IST), 105.0, vtt=400))
    assert len(emitted) == 1
    assert emitted[0].timestamp == datetime(2026, 12, 21, 9, 15, tzinfo=IST)
    assert emitted[0].volume == 100  # 0 (anchor) + 0 (reset) + 100 (150 - 50)
    assert emitted[0].high == pytest.approx(102.0)
    assert emitted[0].low == pytest.approx(100.0)


def test_zero_volume_index_and_missing_oi() -> None:
    agg = CandleAggregator()
    key = "NSE_INDEX|Nifty 50"
    agg.process_tick(_tick(key, datetime(2026, 12, 21, 9, 15, 0, tzinfo=IST), 24000.0, vtt=0))
    agg.process_tick(_tick(key, datetime(2026, 12, 21, 9, 15, 30, tzinfo=IST), 24020.0, vtt=0))
    emitted = agg.process_tick(_tick(key, datetime(2026, 12, 21, 9, 16, 0, tzinfo=IST), 24010.0, vtt=0))
    assert len(emitted) == 1
    assert emitted[0].volume == 0
    assert emitted[0].oi_open is None
    assert emitted[0].oi_close is None
    assert emitted[0].oi_delta is None


def test_bounded_memory_and_recent_15m_limit() -> None:
    agg = CandleAggregator(max_1m_bars=10, max_15m_bars=5)
    key = "NSE_EQ|BOUNDED"
    base = datetime(2026, 12, 21, 9, 15, 0, tzinfo=IST)
    # Feed 150 one-minute ticks -> 149 completed 1m bars, 9 completed 15m bars
    for m in range(150):
        agg.process_tick(_tick(key, base + timedelta(minutes=m), 100.0 + m * 0.1, vtt=m * 10))

    assert len(agg._states[key].bars_1m) == 10
    assert len(agg._states[key].bars_15m) == 5
    recent_3 = agg.get_recent_15m(key, limit=3)
    assert len(recent_3) == 3
    assert recent_3[0].timestamp < recent_3[1].timestamp < recent_3[2].timestamp
    assert agg.get_recent_15m("NSE_EQ|UNKNOWN") == []

    recent_1m = agg.get_recent_1m(key, limit=5)
    assert len(recent_1m) == 5
    assert recent_1m[0].timestamp < recent_1m[-1].timestamp
    assert agg.get_recent_1m("NSE_EQ|UNKNOWN") == []
    # 149 completed 1m bars at vtt = m*10 -> last completed bar (m=148) has cum vol 1480
    assert agg.get_cumulative_volume(key, recent_1m[-1].timestamp) == 1480
    assert agg.get_cumulative_volume(key) == 1480
    assert agg.get_cumulative_volume("NSE_EQ|UNKNOWN") is None


def test_preopen_excluded_volume_accurate_and_clock_close_rejects_late_ticks() -> None:
    agg = CandleAggregator()

    # 1. Pre-open tick at 09:12 with auction vtt=500 must NOT create any bar or OR.
    key = "NSE_EQ|OPENCHECK"
    assert agg.process_tick(_tick(key, datetime(2026, 12, 21, 9, 12, 0, tzinfo=IST), 100.0, vtt=500)) == []
    assert agg.get_latest_price(key) is None
    assert agg.get_latest_1m(key) is None
    assert agg.get_opening_range(key) is None

    # Continuous open at 09:15:01 with vtt=600 -> delta=100; 09:15:30 vtt=800 -> delta=200 (total 300).
    assert agg.process_tick(_tick(key, datetime(2026, 12, 21, 9, 15, 1, tzinfo=IST), 101.0, vtt=600)) == []
    assert agg.process_tick(_tick(key, datetime(2026, 12, 21, 9, 15, 30, tzinfo=IST), 102.0, vtt=800)) == []
    emitted = agg.close_expired_bars(datetime(2026, 12, 21, 9, 16, 2, tzinfo=IST), grace_seconds=2.0)
    assert len(emitted) == 1 and emitted[0].interval == "1m"
    assert emitted[0].timestamp == datetime(2026, 12, 21, 9, 15, tzinfo=IST)
    assert emitted[0].open == 101.0
    assert emitted[0].volume == 300
    assert agg.get_cumulative_volume(key, emitted[0].timestamp) == 800

    # Late tick at 09:15:45 after clock close MUST NOT reopen or duplicate the 09:15 1m bar.
    late = agg.process_tick(_tick(key, datetime(2026, 12, 21, 9, 15, 45, tzinfo=IST), 105.0, vtt=900))
    assert late == []
    assert agg._states[key].current_1m is None
    assert agg.close_expired_bars(datetime(2026, 12, 21, 9, 16, 10, tzinfo=IST), grace_seconds=2.0) == []
    assert len(agg.get_recent_1m(key, limit=10)) == 1
    assert agg.get_latest_1m(key).close == 102.0  # type: ignore[union-attr]

    # 2. Pre-open reset case: pre-open vtt=5000, continuous open resets to vtt=100 -> clean anchor (0 delta).
    key_reset = "NSE_EQ|RESET"
    assert agg.process_tick(_tick(key_reset, datetime(2026, 12, 21, 9, 11, 0, tzinfo=IST), 50.0, vtt=5000)) == []
    assert agg.process_tick(_tick(key_reset, datetime(2026, 12, 21, 9, 15, 0, tzinfo=IST), 51.0, vtt=100)) == []
    assert agg.process_tick(_tick(key_reset, datetime(2026, 12, 21, 9, 15, 30, tzinfo=IST), 52.0, vtt=300)) == []
    closed_reset = agg.close_expired_bars(datetime(2026, 12, 21, 9, 16, 2, tzinfo=IST), grace_seconds=2.0)
    assert len(closed_reset) == 1
    assert closed_reset[0].volume == 200
    assert agg._states[key_reset].vtt_reset_seen is False
    assert agg.get_cumulative_volume(key_reset, closed_reset[0].timestamp) == 300

    # 3. Not closed before grace deadline expires (fresh aggregator with no earlier 15m bars).
    agg_wait = CandleAggregator()
    key_wait = "NSE_EQ|WAIT"
    agg_wait.process_tick(_tick(key_wait, datetime(2026, 12, 21, 9, 34, 10, tzinfo=IST), 100.0, vtt=100))
    assert agg_wait.close_expired_bars(datetime(2026, 12, 21, 9, 35, 1, tzinfo=IST), grace_seconds=2.0) == []
    assert len(agg_wait.close_expired_bars(datetime(2026, 12, 21, 9, 35, 2, tzinfo=IST), grace_seconds=2.0)) == 1


def test_seed_intraday_candles_builds_or_merges_live_and_excludes_incomplete() -> None:
    agg = CandleAggregator()
    key = "NSE_EQ|RECOVER"
    day = date(2026, 12, 21)

    bars = [
        Candle(key, datetime(2026, 12, 21, 9, 15, tzinfo=IST), "1m", 100.0, 102.0, 99.5, 101.0, 500, vwap=100.5),
        Candle(key, datetime(2026, 12, 21, 9, 29, tzinfo=IST), "1m", 101.0, 104.0, 100.0, 103.0, 700, vwap=101.2),
        Candle(key, datetime(2026, 12, 21, 10, 58, tzinfo=IST), "1m", 103.0, 105.0, 102.5, 104.5, 300, vwap=102.0),
        Candle(key, datetime(2026, 12, 21, 10, 59, tzinfo=IST), "1m", 104.5, 106.0, 104.0, 105.5, 400, vwap=102.5),
        # In-progress minute at now=11:00:30 must be ignored.
        Candle(key, datetime(2026, 12, 21, 11, 0, tzinfo=IST), "1m", 105.5, 109.0, 105.0, 108.0, 900, vwap=103.0),
    ]

    # Before 09:30, OR must NOT be finalized yet.
    early = agg.seed_intraday_candles(key, bars[:1], trading_day=day, now=datetime(2026, 12, 21, 9, 20, tzinfo=IST))
    assert early == {"bars_seeded": 1, "opening_range_built": False}
    assert agg.get_opening_range(key) is None

    # After 09:30, full OR + completed 1m bars seeded; last_timestamp/last_vtt remain unset.
    seeded = agg.seed_intraday_candles(key, bars, trading_day=day, now=datetime(2026, 12, 21, 11, 0, 30, tzinfo=IST))
    assert seeded == {"bars_seeded": 4, "opening_range_built": True}
    or_data = agg.get_opening_range(key)
    assert or_data is not None
    assert or_data["open"] == 100.0
    assert or_data["high"] == 104.0
    assert or_data["low"] == 99.5
    assert or_data["close"] == 103.0
    assert or_data["volume"] == 1200
    assert agg.get_latest_price(key) == 105.5
    assert agg.get_latest_quote(key) is None  # historical seed never fakes a live quote timestamp
    assert agg.get_cumulative_volume(key, datetime(2026, 12, 21, 10, 59, tzinfo=IST)) == 1900

    # Late tick inside seeded minute 10:59 must NOT reopen or duplicate (it anchors live vtt=2500).
    assert agg.process_tick(_tick(key, datetime(2026, 12, 21, 10, 59, 45, tzinfo=IST), 120.0, vtt=2500)) == []
    assert len(agg.get_recent_1m(key, limit=10)) == 4

    # Live tick at 11:00:35 computes delta from anchor vtt (5000 - 2500 = 2500) without false reset.
    assert agg.process_tick(_tick(key, datetime(2026, 12, 21, 11, 0, 35, tzinfo=IST), 106.0, vtt=5000)) == []
    emitted = agg.close_expired_bars(datetime(2026, 12, 21, 11, 1, 2, tzinfo=IST), grace_seconds=2.0)
    assert len(emitted) == 1 and emitted[0].timestamp == datetime(2026, 12, 21, 11, 0, tzinfo=IST)
    assert emitted[0].volume == 2500
    assert agg._states[key].vtt_reset_seen is False
    assert agg.get_cumulative_volume(key, emitted[0].timestamp) == 5000
