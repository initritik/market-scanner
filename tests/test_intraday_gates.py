"""Unit and integration tests for Phase 2 intraday quality gates, backfill open, and combined futures OI."""

from __future__ import annotations

import json
from datetime import date, datetime, timedelta
from pathlib import Path

import pytest

from common.clock import IST
from common.errors import ConfigurationError
from common.models import Candle, Direction, Instrument
from config import Settings, load_settings
from data.aggregator import CandleAggregator
from data.universe import build_target_universe, select_stream_subscriptions
from main import _build_live_futures_state
from risk.portfolio import PortfolioRiskManager
from scanners.intraday import IntradayScanner
from scanners.intraday_gates import (
    GATE_NAMES,
    check_atr_room,
    check_breakout_volume,
    check_candle_quality,
    check_confirm_5m,
    check_daily_trend,
    check_event_block,
    check_gap,
    check_market_trend,
    check_relative_strength,
    check_spread,
    check_stop_atr,
    check_vwap_slope,
    gate_modes_from_settings,
    load_event_blocklist,
)
from storage.db import Database
from storage.repositories import ScannerRepository
from tools.replay import NON_REPLAYABLE_GATES, format_replay_report, replay_days
from upstox.instruments import select_near_and_next_futures, select_nearest_futures

_DAY = date(2026, 12, 21)


def _settings(**overrides: str) -> Settings:
    env = {
        "UPSTOX_ACCESS_TOKEN": "tok",
        "UPSTOX_TOKEN_EXPIRES_AT": "2027-01-15T03:30:00+05:30",
        "TELEGRAM_BOT_TOKEN": "123456:ABCDEFGHijklmnopqrstuvwxyz12345",
        "TELEGRAM_CHAT_ID": "999999",
    }
    env.update(overrides)
    return load_settings(env)


def _bar_1m(ts: datetime, o: float, h: float, l: float, c: float, vol: int = 100, vwap: float | None = None) -> Candle:
    return Candle("NSE_EQ|TEST", ts, "1m", o, h, l, c, vol, vwap=vwap)


def test_default_gate_modes_are_shadow_and_validation() -> None:
    s = _settings()
    modes = gate_modes_from_settings(s)
    assert set(modes.keys()) == set(GATE_NAMES)
    assert len(modes) == 12
    assert all(m == "shadow" for m in modes.values())
    assert s.intraday_breakout_vol_min_bars == 15

    with pytest.raises(ConfigurationError, match="INTRADAY_GATE_MARKET_TREND"):
        _settings(INTRADAY_GATE_MARKET_TREND="invalid")
    with pytest.raises(ConfigurationError, match="intraday_stop_max_atr"):
        _settings(INTRADAY_STOP_MIN_ATR="0.70", INTRADAY_STOP_MAX_ATR="0.60")
    with pytest.raises(ConfigurationError, match="intraday_candle_quality_close_pct"):
        _settings(INTRADAY_CANDLE_QUALITY_CLOSE_PCT="0")
    with pytest.raises(ConfigurationError, match="intraday_spread_max_pct"):
        _settings(INTRADAY_SPREAD_MAX_PCT="0")
    with pytest.raises(ConfigurationError, match="intraday_breakout_vol_min_bars"):
        _settings(INTRADAY_BREAKOUT_VOL_MIN_BARS="0")
    with pytest.raises(ConfigurationError, match="intraday_breakout_vol_min_bars"):
        _settings(INTRADAY_BREAKOUT_VOL_LOOKBACK="20", INTRADAY_BREAKOUT_VOL_MIN_BARS="21")


def test_gate_market_trend() -> None:
    # Long pass (exact +0.20% vs prev close, Nifty > open, sector > open)
    ok, val, _ = check_market_trend(
        Direction.BULLISH,
        {"ltp": 24048.0, "open": 24010.0, "previous_close": 24000.0},
        {"ltp": 52100.0, "open": 52000.0},
    )
    assert ok is True and val["nifty_vs_prev_pct"] == pytest.approx(0.20)
    # Long fail: +0.10% < 0.20%
    assert check_market_trend(
        Direction.BULLISH,
        {"ltp": 24024.0, "open": 24010.0, "previous_close": 24000.0},
        {"ltp": 52100.0, "open": 52000.0},
    )[0] is False
    # Long fail: Nifty <= open
    assert check_market_trend(
        Direction.BULLISH,
        {"ltp": 24060.0, "open": 24070.0, "previous_close": 24000.0},
        {"ltp": 52100.0, "open": 52000.0},
    )[0] is False
    # Long fail: sector <= open
    assert check_market_trend(
        Direction.BULLISH,
        {"ltp": 24060.0, "open": 24010.0, "previous_close": 24000.0},
        {"ltp": 51900.0, "open": 52000.0},
    )[0] is False
    # Short pass & fail
    assert check_market_trend(
        Direction.BEARISH,
        {"ltp": 23952.0, "open": 23990.0, "previous_close": 24000.0},
        {"ltp": 51900.0, "open": 52000.0},
    )[0] is True
    assert check_market_trend(
        Direction.BEARISH,
        {"ltp": 23980.0, "open": 23990.0, "previous_close": 24000.0},
        {"ltp": 51900.0, "open": 52000.0},
    )[0] is False
    # Missing data -> None
    assert check_market_trend(
        Direction.BULLISH,
        {"ltp": 24060.0, "previous_close": 24000.0},
        {"ltp": 52100.0, "open": 52000.0},
    )[0] is None


def test_gate_relative_strength() -> None:
    # Stock +0.8%, Nifty +0.2% -> diff +0.6% >= 0.50
    assert check_relative_strength(Direction.BULLISH, 100.8, 100.0, 20040.0, 20000.0)[0] is True
    # Stock +0.6%, Nifty +0.2% -> diff +0.4% < 0.50
    assert check_relative_strength(Direction.BULLISH, 100.6, 100.0, 20040.0, 20000.0)[0] is False
    # Short mirror: stock -0.8%, Nifty -0.2% -> diff -0.6% <= -0.50
    assert check_relative_strength(Direction.BEARISH, 99.2, 100.0, 19960.0, 20000.0)[0] is True
    assert check_relative_strength(Direction.BEARISH, 99.6, 100.0, 19960.0, 20000.0)[0] is False
    # Missing data -> None
    assert check_relative_strength(Direction.BULLISH, 100.8, None, 20040.0, 20000.0)[0] is None


def test_gate_daily_trend() -> None:
    assert check_daily_trend(Direction.BULLISH, 110.0, 105.0, 100.0)[0] is True
    assert check_daily_trend(Direction.BULLISH, 104.0, 105.0, 100.0)[0] is False
    assert check_daily_trend(Direction.BEARISH, 90.0, 95.0, 100.0)[0] is True
    assert check_daily_trend(Direction.BEARISH, 96.0, 95.0, 100.0)[0] is False
    assert check_daily_trend(Direction.BULLISH, 110.0, None, 100.0)[0] is None


def test_gate_gap() -> None:
    # Gap = 1.5, ATR = 2.0 -> 0.75 * ATR (exact boundary pass)
    assert check_gap(101.5, 100.0, 2.0)[0] is True
    assert check_gap(98.5, 100.0, 2.0)[0] is True
    # Gap = 1.6, ATR = 2.0 -> 0.80 > 0.75 fail
    assert check_gap(101.6, 100.0, 2.0)[0] is False
    assert check_gap(98.4, 100.0, 2.0)[0] is False
    assert check_gap(None, 100.0, 2.0)[0] is None


def test_gate_stop_atr() -> None:
    # ATR = 10.0 -> allowed [1.5, 6.0]
    assert check_stop_atr(100.0, 98.5, 10.0)[0] is True   # 0.15
    assert check_stop_atr(100.0, 94.0, 10.0)[0] is True   # 0.60
    assert check_stop_atr(100.0, 98.6, 10.0)[0] is False  # 0.14 too tight
    assert check_stop_atr(100.0, 93.9, 10.0)[0] is False  # 0.61 too wide
    # Short mirror
    assert check_stop_atr(100.0, 103.0, 10.0)[0] is True
    assert check_stop_atr(100.0, 107.0, 10.0)[0] is False
    assert check_stop_atr(100.0, 97.0, None)[0] is None
    # Chased entry vs trigger_entry_price: min bound uses trigger risk, max bound uses entry risk.
    # Bullish min fail: trigger risk = 1.4 (0.14 ATR < 0.15), chased entry risk = 2.5 (0.25 ATR)
    passed_b_min, val_b_min, reason_b_min = check_stop_atr(101.1, 98.6, 10.0, trigger_entry_price=100.0)
    assert passed_b_min is False and val_b_min == pytest.approx(0.14) and "trigger_stop" in reason_b_min
    # Bullish max fail: trigger risk = 5.5 (0.55 ATR <= 0.60), chased entry risk = 6.5 (0.65 ATR > 0.60)
    passed_b_max, val_b_max, reason_b_max = check_stop_atr(101.0, 94.5, 10.0, trigger_entry_price=100.0)
    assert passed_b_max is False and val_b_max == pytest.approx(0.65) and "above" in reason_b_max
    # Bullish pass when both bounds satisfied
    assert check_stop_atr(100.8, 97.0, 10.0, trigger_entry_price=100.0)[0] is True
    # Bearish mirror: min fail on trigger risk, max fail on chased entry risk, and pass
    passed_s_min, val_s_min, reason_s_min = check_stop_atr(98.9, 101.4, 10.0, trigger_entry_price=100.0)
    assert passed_s_min is False and val_s_min == pytest.approx(0.14) and "trigger_stop" in reason_s_min
    passed_s_max, val_s_max, reason_s_max = check_stop_atr(99.0, 105.5, 10.0, trigger_entry_price=100.0)
    assert passed_s_max is False and val_s_max == pytest.approx(0.65) and "above" in reason_s_max
    assert check_stop_atr(99.2, 103.0, 10.0, trigger_entry_price=100.0)[0] is True


def test_gate_atr_room() -> None:
    # Long: (112 - 100) / 10 = 1.2 <= 1.2 pass; 112.1 fails
    assert check_atr_room(Direction.BULLISH, 112.0, 100.0, 105.0, 10.0)[0] is True
    assert check_atr_room(Direction.BULLISH, 112.1, 100.0, 105.0, 10.0)[0] is False
    # Short: (112 - 100) / 10 = 1.2 <= 1.2 pass; 99.9 fails
    assert check_atr_room(Direction.BEARISH, 100.0, 105.0, 112.0, 10.0)[0] is True
    assert check_atr_room(Direction.BEARISH, 99.9, 105.0, 112.0, 10.0)[0] is False
    assert check_atr_room(Direction.BULLISH, 112.0, None, 105.0, 10.0)[0] is None


def test_gate_candle_quality() -> None:
    ts = datetime(2026, 12, 21, 9, 34, tzinfo=IST)
    # Long top 30% -> close >= 107.0 for [100, 110]
    assert check_candle_quality(Direction.BULLISH, _bar_1m(ts, 101.0, 110.0, 100.0, 107.0))[0] is True
    assert check_candle_quality(Direction.BULLISH, _bar_1m(ts, 101.0, 110.0, 100.0, 106.9))[0] is False
    # Short bottom 30% -> close <= 103.0 for [100, 110]
    assert check_candle_quality(Direction.BEARISH, _bar_1m(ts, 109.0, 110.0, 100.0, 103.0))[0] is True
    assert check_candle_quality(Direction.BEARISH, _bar_1m(ts, 109.0, 110.0, 100.0, 103.1))[0] is False
    # Zero range -> False
    assert check_candle_quality(Direction.BULLISH, _bar_1m(ts, 100.0, 100.0, 100.0, 100.0))[0] is False
    assert check_candle_quality(Direction.BULLISH, None)[0] is None


def test_gate_breakout_volume() -> None:
    bo_ts = datetime(2026, 12, 21, 9, 35, tzinfo=IST)
    prior_20 = [_bar_1m(bo_ts - timedelta(minutes=20 - i), 100, 101, 99, 100, vol=100) for i in range(20)]
    # Exact 1.5x -> pass; 1.49x -> fail; future bar ignored
    future_huge = _bar_1m(bo_ts + timedelta(minutes=1), 100, 101, 99, 100, vol=100_000)
    assert check_breakout_volume(150, [*prior_20, future_huge], bo_ts)[0] is True
    assert check_breakout_volume(149, prior_20, bo_ts)[0] is False
    # Short side uses same volume check
    assert check_breakout_volume(200, prior_20, bo_ts)[0] is True
    # More than 20 prior bars: only the last 20 are averaged (earlier huge bars ignored)
    old_huge = [
        _bar_1m(bo_ts - timedelta(minutes=25 - i), 100, 101, 99, 100, vol=10_000)
        for i in range(5)
    ]
    assert check_breakout_volume(150, [*old_huge, *prior_20], bo_ts)[0] is True
    # 09:30 candle with 15 prior bars (09:15..09:29) evaluates against the 15-bar average
    t0930 = datetime(2026, 12, 21, 9, 30, tzinfo=IST)
    prior_15 = [_bar_1m(t0930 - timedelta(minutes=15 - i), 100, 101, 99, 100, vol=100) for i in range(15)]
    assert check_breakout_volume(150, prior_15, t0930)[0] is True
    assert check_breakout_volume(149, prior_15, t0930)[0] is False
    # Fewer than 15 prior bars -> None
    assert check_breakout_volume(500, prior_15[:14], t0930)[0] is None


def test_gate_confirm_5m() -> None:
    # 09:30..09:34 completes at breakout_ts=09:34 (alert_ts=09:35)
    t0930 = datetime(2026, 12, 21, 9, 30, tzinfo=IST)
    bars_bull = [
        _bar_1m(t0930 + timedelta(minutes=i), 104.0, 106.0, 103.5, 105.5 if i == 4 else 104.5)
        for i in range(5)
    ]
    assert check_confirm_5m(Direction.BULLISH, bars_bull, t0930 + timedelta(minutes=4), 104.0, 99.0, 105.0, 98.0)[0] is True
    # At 09:33, 09:30..09:34 is NOT completed yet -> missing if no earlier bucket!
    assert check_confirm_5m(Direction.BULLISH, bars_bull[:4], t0930 + timedelta(minutes=3), 104.0, 99.0, 105.0, 98.0)[0] is None
    # Fails when 5m close <= PDH
    bars_fail = [
        _bar_1m(t0930 + timedelta(minutes=i), 104.0, 105.5, 103.5, 104.8)
        for i in range(5)
    ]
    assert check_confirm_5m(Direction.BULLISH, bars_fail, t0930 + timedelta(minutes=4), 104.0, 99.0, 105.0, 98.0)[0] is False
    # Short mirror
    bars_bear = [
        _bar_1m(t0930 + timedelta(minutes=i), 98.5, 99.0, 97.0, 97.5 if i == 4 else 98.5)
        for i in range(5)
    ]
    assert check_confirm_5m(Direction.BEARISH, bars_bear, t0930 + timedelta(minutes=4), 104.0, 99.0, 105.0, 98.0)[0] is True
    assert check_confirm_5m(Direction.BEARISH, bars_fail, t0930 + timedelta(minutes=4), 104.0, 99.0, 105.0, 98.0)[0] is False
    assert check_confirm_5m(Direction.BULLISH, None, t0930 + timedelta(minutes=4), 104.0, 99.0, 105.0, 98.0)[0] is None


def test_gate_vwap_slope() -> None:
    bo_ts = datetime(2026, 12, 21, 9, 35, tzinfo=IST)
    prior_bar = _bar_1m(datetime(2026, 12, 21, 9, 30, tzinfo=IST), 100, 101, 99, 100, vwap=100.0)
    assert check_vwap_slope(Direction.BULLISH, 100.1, [prior_bar], bo_ts)[0] is True
    assert check_vwap_slope(Direction.BULLISH, 100.0, [prior_bar], bo_ts)[0] is False
    assert check_vwap_slope(Direction.BEARISH, 99.9, [prior_bar], bo_ts)[0] is True
    assert check_vwap_slope(Direction.BEARISH, 100.0, [prior_bar], bo_ts)[0] is False
    assert check_vwap_slope(Direction.BULLISH, 100.1, [], bo_ts)[0] is None


def test_gate_spread() -> None:
    now_ts = datetime(2026, 12, 21, 9, 35, 0, tzinfo=IST)
    fresh_ts = datetime(2026, 12, 21, 9, 34, 58, tzinfo=IST)
    stale_ts = datetime(2026, 12, 21, 9, 34, 50, tzinfo=IST)
    # 100.00 / 100.05 -> spread = 0.05 / 100.025 * 100 = 0.0499875% <= 0.05% -> pass
    assert check_spread({"bid_price": 100.00, "ask_price": 100.05, "book_updated_at": fresh_ts}, now_ts=now_ts)[0] is True
    # 100.00 / 100.10 -> ~0.10% > 0.05% -> fail
    assert check_spread({"bid_price": 100.00, "ask_price": 100.10, "book_updated_at": fresh_ts}, now_ts=now_ts)[0] is False
    # Stale or missing -> None
    assert check_spread({"bid_price": 100.00, "ask_price": 100.05, "book_updated_at": stale_ts}, now_ts=now_ts)[0] is None
    assert check_spread({"bid_price": 100.00, "ask_price": None, "book_updated_at": fresh_ts}, now_ts=now_ts)[0] is None
    assert check_spread(None, now_ts=now_ts)[0] is None


def test_spread_freshness_uses_common_clock_not_alert_ts(monkeypatch: pytest.MonkeyPatch) -> None:
    from common import clock as market_clock
    from scanners.intraday_gates import evaluate_quality_gates

    s = _settings()
    bo_ts = datetime(2026, 12, 21, 9, 34, 0, tzinfo=IST)
    alert_ts = datetime(2026, 12, 21, 9, 35, 0, tzinfo=IST)
    book_ts = datetime(2026, 12, 21, 9, 34, 58, tzinfo=IST)
    candle = _bar_1m(bo_ts, 104.8, 105.3, 104.5, 105.2, vol=500, vwap=104.9)
    quote = {"bid_price": 105.15, "ask_price": 105.20, "book_updated_at": book_ts}

    # Actual time is 09:35:10 (12s after book_ts), even though alert_ts is 09:35:00 (only 2s after book_ts).
    monkeypatch.setattr(market_clock, "now_ist", lambda: datetime(2026, 12, 21, 9, 35, 10, tzinfo=IST))
    res_stale = evaluate_quality_gates(
        settings=s,
        direction=Direction.BULLISH,
        symbol="TEST",
        trading_day=_DAY,
        candle=candle,
        breakout_ts=bo_ts,
        alert_ts=alert_ts,
        today_open=104.0,
        day_low=104.0,
        day_high=105.3,
        entry_price=105.2,
        stop_loss=104.0,
        target_price=107.6,
        orh=104.0,
        orl=99.0,
        pdh=105.0,
        pdl=98.0,
        pdc=102.0,
        ema20=101.0,
        ema50=100.0,
        atr14=4.0,
        index_state=None,
        sector_state=None,
        recent_1m_bars=[candle],
        quote_state=quote,
        blocked_symbols=frozenset(),
    )
    assert res_stale["SPREAD"]["passed"] is None
    assert res_stale["SPREAD"]["value"] == pytest.approx(12.0)

    # Actual time is 09:35:02 (4s after book_ts <= 5s max age) -> fresh, spread passes.
    monkeypatch.setattr(market_clock, "now_ist", lambda: datetime(2026, 12, 21, 9, 35, 2, tzinfo=IST))
    res_fresh = evaluate_quality_gates(
        settings=s,
        direction=Direction.BULLISH,
        symbol="TEST",
        trading_day=_DAY,
        candle=candle,
        breakout_ts=bo_ts,
        alert_ts=alert_ts,
        today_open=104.0,
        day_low=104.0,
        day_high=105.3,
        entry_price=105.2,
        stop_loss=104.0,
        target_price=107.6,
        orh=104.0,
        orl=99.0,
        pdh=105.0,
        pdl=98.0,
        pdc=102.0,
        ema20=101.0,
        ema50=100.0,
        atr14=4.0,
        index_state=None,
        sector_state=None,
        recent_1m_bars=[candle],
        quote_state=quote,
        blocked_symbols=frozenset(),
    )
    assert res_fresh["SPREAD"]["passed"] is True


def test_gate_event_block_and_loader(tmp_path: Path) -> None:
    from scanners.intraday_gates import load_event_blocklist_with_status

    missing = tmp_path / "nope.json"
    assert load_event_blocklist(missing, _DAY) is None
    assert load_event_blocklist_with_status(missing, _DAY) == (None, "missing_file")
    assert check_event_block("TCS", _DAY, None)[0] is None

    bl_path = tmp_path / "events.json"
    bl_path.write_text(
        json.dumps({"events": {"2026-12-21": ["tcs", "INFY"], "2026-12-23": []}}),
        encoding="utf-8",
    )
    blocked = load_event_blocklist(bl_path, _DAY)
    assert blocked == frozenset({"TCS", "INFY"})
    assert check_event_block("TCS", _DAY, blocked)[0] is False
    assert check_event_block("HDFCBANK", _DAY, blocked)[0] is True
    # Missing date key returns None (unknown -> N/A); explicit empty list returns frozenset() (passes).
    assert load_event_blocklist(bl_path, date(2026, 12, 22)) is None
    assert load_event_blocklist_with_status(bl_path, date(2026, 12, 22)) == (None, "missing_date")
    assert check_event_block("HDFCBANK", date(2026, 12, 22), None)[0] is None
    assert load_event_blocklist(bl_path, date(2026, 12, 23)) == frozenset()
    assert load_event_blocklist_with_status(bl_path, date(2026, 12, 23)) == (frozenset(), "ok")
    assert check_event_block("HDFCBANK", date(2026, 12, 23), frozenset())[0] is True


@pytest.mark.asyncio
async def test_shadow_vs_enforce_and_confirm_5m_freshness(tmp_path: Path) -> None:
    db = Database(tmp_path / "gates_mode.db")
    await db.initialize()
    repo = ScannerRepository(db)
    inst = Instrument(
        "NSE_EQ|GATECO", "NSE_EQ", "EQ", "NSE", "GATECO", "GATECO",
        lot_size=1, tick_size=0.05, sector="Nifty Bank", sector_index_key="NSE_INDEX|Nifty Bank",
    )
    baseline = {
        "orh": 104.0, "orl": 99.0, "pdh": 105.0, "pdl": 98.0, "pdc": 102.0,
        "ema20": 101.0, "ema50": 100.0, "atr14": 4.0,
        "cumulative_volume": 6000.0, "tod_rvol_baseline_volume": 3000.0,
    }
    idx = {"ltp": 24010.0, "open": 24000.0, "previous_close": 24000.0}  # +0.04% -> fails MARKET_TREND (0.20%)
    sec = {"ltp": 52100.0, "open": 52000.0, "previous_close": 52000.0}
    fut = {"ltp": 107.0, "previous_close": 105.0, "oi": 105000, "previous_oi": 100000}
    t0934 = datetime(2026, 12, 21, 9, 34, tzinfo=IST)
    candle = Candle(inst.instrument_key, t0934, "1m", 104.8, 105.3, 104.5, 105.2, 500, vwap=104.9)
    low_bar = Candle(inst.instrument_key, datetime(2026, 12, 21, 9, 25, tzinfo=IST), "1m", 104.2, 104.5, 104.0, 104.2, 300)

    try:
        # 1. Default shadow mode: MARKET_TREND fails and SPREAD is None, yet score=5 signal STILL alerts!
        s_shadow = _settings()
        sc_shadow = IntradayScanner(s_shadow, repo, PortfolioRiskManager(repo, s_shadow, trading_day_provider=lambda: _DAY))
        sig = await sc_shadow.evaluate_completed_candle(
            inst, candle, baseline, idx, sec, fut,
            recent_1m_bars=[low_bar, candle], current_price=105.2, today_open=104.0,
            day_low=104.0, day_high=105.3, quote_state=None, event_blocked_symbols=frozenset(),
        )
        assert sig is not None
        assert sig.score == 5  # unchanged 5-factor score
        assert sig.metadata["gates"]["MARKET_TREND"]["passed"] is False
        assert sig.metadata["gates"]["MARKET_TREND"]["mode"] == "shadow"
        assert sig.metadata["gates"]["SPREAD"]["passed"] is None

        # 2. Enforce mode rejects on False (MARKET_TREND) and on None (SPREAD).
        inst_enf_f = Instrument(
            "NSE_EQ|ENFFAIL", "NSE_EQ", "EQ", "NSE", "ENFFAIL", "ENFFAIL",
            lot_size=1, tick_size=0.05, sector="Nifty Bank", sector_index_key="NSE_INDEX|Nifty Bank",
        )
        s_enf_f = _settings(INTRADAY_GATE_MARKET_TREND="enforce")
        sc_enf_f = IntradayScanner(s_enf_f, repo, PortfolioRiskManager(repo, s_enf_f, trading_day_provider=lambda: _DAY))
        skips_f: list[str] = []
        assert (
            await sc_enf_f.evaluate_completed_candle(
                inst_enf_f, Candle(inst_enf_f.instrument_key, t0934, "1m", 104.8, 105.3, 104.5, 105.2, 500, vwap=104.9),
                baseline, idx, sec, fut,
                recent_1m_bars=[Candle(inst_enf_f.instrument_key, low_bar.timestamp, "1m", 104.2, 104.5, 104.0, 104.2, 300)],
                current_price=105.2, today_open=104.0, on_skip=skips_f.append,
            )
            is None
        )
        assert skips_f == ["gate_market_trend"]

        inst_enf_n = Instrument(
            "NSE_EQ|ENFNONE", "NSE_EQ", "EQ", "NSE", "ENFNONE", "ENFNONE",
            lot_size=1, tick_size=0.05, sector="Nifty Bank", sector_index_key="NSE_INDEX|Nifty Bank",
        )
        s_enf_n = _settings(INTRADAY_GATE_SPREAD="enforce")
        sc_enf_n = IntradayScanner(s_enf_n, repo, PortfolioRiskManager(repo, s_enf_n, trading_day_provider=lambda: _DAY))
        skips_n: list[str] = []
        assert (
            await sc_enf_n.evaluate_completed_candle(
                inst_enf_n, Candle(inst_enf_n.instrument_key, t0934, "1m", 104.8, 105.3, 104.5, 105.2, 500, vwap=104.9),
                baseline, idx, sec, fut,
                recent_1m_bars=[Candle(inst_enf_n.instrument_key, low_bar.timestamp, "1m", 104.2, 104.5, 104.0, 104.2, 300)],
                current_price=105.2, quote_state=None, on_skip=skips_n.append,
            )
            is None
        )
        assert skips_n == ["gate_spread"]

        # 3. CONFIRM_5M enforce explicitly widens freshness limit (5m -> 9m).
        inst_5m = Instrument(
            "NSE_EQ|CONF5M", "NSE_EQ", "EQ", "NSE", "CONF5M", "CONF5M",
            lot_size=1, tick_size=0.05, sector="Nifty Bank", sector_index_key="NSE_INDEX|Nifty Bank",
        )
        t0930 = datetime(2026, 12, 21, 9, 30, tzinfo=IST)
        await repo.record_first_breakout(_DAY, inst_5m.instrument_key, Direction.BULLISH, t0930)
        bars_5m = [
            Candle(inst_5m.instrument_key, t0930 + timedelta(minutes=i), "1m", 104.2, 105.4, 104.0, 105.2, 400, vwap=104.9)
            for i in range(5)
        ]
        # Evaluate at 09:36 (alert 09:37 -> age 7.0m): fails shadow (max 5m), passes enforce (max 9m).
        bar_0936 = Candle(inst_5m.instrument_key, datetime(2026, 12, 21, 9, 36, tzinfo=IST), "1m", 105.0, 105.3, 104.8, 105.2, 500, vwap=104.9)
        skips_shadow_age: list[str] = []
        assert (
            await sc_shadow.evaluate_completed_candle(
                inst_5m, bar_0936, baseline, idx, sec, fut,
                recent_1m_bars=[*bars_5m, bar_0936], current_price=105.2, on_skip=skips_shadow_age.append,
            )
            is None
        )
        assert skips_shadow_age == ["stale_breakout"]

        s_c5 = _settings(INTRADAY_GATE_CONFIRM_5M="enforce", INTRADAY_MAX_BREAKOUT_AGE_MINUTES="5", INTRADAY_CONFIRM_5M_MAX_BREAKOUT_AGE_MINUTES="9")
        sc_c5 = IntradayScanner(s_c5, repo, PortfolioRiskManager(repo, s_c5, trading_day_provider=lambda: _DAY))
        sig_5m = await sc_c5.evaluate_completed_candle(
            inst_5m, bar_0936, baseline, idx, sec, fut,
            recent_1m_bars=[*bars_5m, bar_0936], current_price=105.2,
        )
        assert sig_5m is not None
        assert sig_5m.metadata["effective_max_breakout_age_minutes"] == 9
        assert sig_5m.metadata["gates"]["CONFIRM_5M"]["passed"] is True
    finally:
        await db.close()


def test_backfill_preserves_opening_range_open_and_session_range_beyond_120m() -> None:
    agg = CandleAggregator()
    t0915 = datetime(2026, 12, 21, 9, 15, tzinfo=IST)
    # 150 bars (09:15..11:44): 09:15 scrolls out of the 120-bar deque, yet open/high/low survive!
    bars = [
        Candle(
            "NSE_EQ|BACK",
            t0915 + timedelta(minutes=i),
            "1m",
            open=100.0 if i == 0 else 105.0,
            high=112.0 if i == 2 else 106.0,
            low=100.0 if i == 0 else (97.0 if i == 1 else 104.0),
            close=105.5,
            volume=100,
        )
        for i in range(150)
    ]
    res = agg.seed_intraday_candles(
        "NSE_EQ|BACK", bars, trading_day=_DAY, now=t0915 + timedelta(minutes=151)
    )
    assert res["opening_range_built"] is True
    or_data = agg.get_opening_range("NSE_EQ|BACK")
    assert or_data is not None and or_data["open"] == pytest.approx(100.0)
    sess = agg.get_session_range("NSE_EQ|BACK", trading_day=_DAY)
    assert sess is not None
    assert sess["open"] == pytest.approx(100.0)
    assert sess["high"] == pytest.approx(112.0)
    assert sess["low"] == pytest.approx(97.0)


@pytest.mark.asyncio
async def test_combined_near_and_next_futures_oi_roll_and_stream_limit(tmp_path: Path) -> None:
    from common.models import Tick

    near = Instrument(
        "NSE_FO|HDFCBANK_NEAR", "NSE_FO", "FUT", "NSE", "HDFCBANK26DECFUT", "HDFCBANK",
        underlying_symbol="HDFCBANK", underlying_key="NSE_EQ|HDFCBANK", expiry_date=date(2026, 12, 31), lot_size=550,
    )
    nxt = Instrument(
        "NSE_FO|HDFCBANK_NEXT", "NSE_FO", "FUT", "NSE", "HDFCBANK27JANFUT", "HDFCBANK",
        underlying_symbol="HDFCBANK", underlying_key="NSE_EQ|HDFCBANK", expiry_date=date(2027, 1, 28), lot_size=550,
    )
    far = Instrument(
        "NSE_FO|HDFCBANK_FAR", "NSE_FO", "FUT", "NSE", "HDFCBANK27FEBFUT", "HDFCBANK",
        underlying_symbol="HDFCBANK", underlying_key="NSE_EQ|HDFCBANK", expiry_date=date(2027, 2, 25), lot_size=550,
    )
    eq = Instrument("NSE_EQ|HDFCBANK", "NSE_EQ", "EQ", "NSE", "HDFCBANK", "HDFCBANK", isin="INE040A01034")
    idx = Instrument("NSE_INDEX|Nifty 50", "NSE_INDEX", "INDEX", "NSE", "Nifty 50", "Nifty 50")

    # select_nearest_futures remains unchanged (only 1 per underlying).
    assert [f.instrument_key for f in select_nearest_futures([far, nxt, near], _DAY)] == [near.instrument_key]
    pair = select_near_and_next_futures([far, nxt, near], _DAY)
    assert [f.instrument_key for f in pair["NSE_EQ|HDFCBANK"]] == [near.instrument_key, nxt.instrument_key]

    # Stream selector includes next-month future when room permits, drops next-month FIRST when capped.
    plan_full = select_stream_subscriptions([idx, eq, near, nxt, far], as_of=_DAY, max_subscriptions=10)
    assert plan_full["subscription_keys"] == [idx.instrument_key, eq.instrument_key, near.instrument_key, nxt.instrument_key]
    assert plan_full["counts"]["next_futures"] == 1

    plan_tight = select_stream_subscriptions([idx, eq, near, nxt, far], as_of=_DAY, max_subscriptions=3)
    assert plan_tight["subscription_keys"] == [idx.instrument_key, eq.instrument_key, near.instrument_key]
    assert nxt.instrument_key in plan_tight["dropped_keys"]

    # Combined (near + next) OI: near drops -20k, next rises +30k -> combined +10k!
    db = Database(tmp_path / "fut_roll.db")
    await db.initialize()
    repo = ScannerRepository(db)
    try:
        prev_day = date(2026, 12, 18)
        await repo.save_futures_oi(near.instrument_key, "HDFCBANK", near.expiry_date, prev_day, 100.0, 100_000)
        await repo.save_futures_oi(nxt.instrument_key, "HDFCBANK", nxt.expiry_date, prev_day, 101.0, 20_000)
        agg = CandleAggregator()
        t0934 = datetime(2026, 12, 21, 9, 34, tzinfo=IST)
        agg.process_tick(Tick(near.instrument_key, t0934, 102.0, oi=80_000))
        agg.process_tick(Tick(nxt.instrument_key, t0934, 103.0, oi=50_000))

        state, issue = await _build_live_futures_state(near, _DAY, t0934, agg, repo, next_fut=nxt)
        assert issue is None
        assert state["oi_source"] == "near_plus_next"
        assert state["oi"] == 130_000
        assert state["previous_oi"] == 120_000
    finally:
        await db.close()


@pytest.mark.asyncio
async def test_replay_reports_spread_not_replayable(tmp_path: Path) -> None:
    settings = _settings(DATABASE_PATH=str(tmp_path / "live_unused.db"))
    report = await replay_days(
        settings=settings,
        replay_db_path=tmp_path / "rep_spread.db",
        instruments=[Instrument("NSE_INDEX|Nifty 50", "NSE_INDEX", "INDEX", "NSE", "Nifty 50", "Nifty 50")],
        trading_days=[_DAY],
        daily_bars_by_key={},
        intraday_1m_by_key={},
    )
    assert report["non_replayable_gates"] == list(NON_REPLAYABLE_GATES) == ["SPREAD"]
    formatted = format_replay_report(report)
    assert "SPREAD (not replayable from candles)" in formatted


@pytest.mark.asyncio
async def test_intraday_handler_caches_day_lookups_but_refreshes_ban_status(tmp_path: Path) -> None:
    from common.models import Tick
    from main import build_application

    settings = _settings(
        DATABASE_PATH=str(tmp_path / "cache.db"),
        LOG_PATH=str(tmp_path / "cache.log"),
    )
    ctx = await build_application(settings)
    try:
        nifty = Instrument("NSE_INDEX|Nifty 50", "NSE_INDEX", "INDEX", "NSE", "Nifty 50", "Nifty 50")
        bank = Instrument("NSE_INDEX|Nifty Bank", "NSE_INDEX", "INDEX", "NSE", "Nifty Bank", "Nifty Bank")
        eq = Instrument(
            "NSE_EQ|CACHECO", "NSE_EQ", "EQ", "NSE", "CACHECO", "CACHECO",
            lot_size=1, tick_size=0.05, sector="Nifty Bank", sector_index_key=bank.instrument_key,
        )
        await ctx.repository.upsert_instruments([nifty, bank, eq])
        await ctx.repository.upsert_daily_baseline({"instrument_key": nifty.instrument_key, "trade_date": _DAY, "pdh": 24100.0, "pdl": 23900.0, "pdc": 24000.0, "atr14": 200.0, "is_complete": True})
        await ctx.repository.upsert_daily_baseline({"instrument_key": bank.instrument_key, "trade_date": _DAY, "pdh": 52100.0, "pdl": 51900.0, "pdc": 52000.0, "atr14": 400.0, "is_complete": True})
        await ctx.repository.upsert_daily_baseline({"instrument_key": eq.instrument_key, "trade_date": _DAY, "pdh": 105.0, "pdl": 98.0, "pdc": 102.0, "atr14": 4.0, "is_complete": True})
        await ctx.repository.save_fno_ban_status(_DAY, fetched_ok=True, banned_symbols=[])

        t0915 = datetime(2026, 12, 21, 9, 15, tzinfo=IST)
        t0925 = datetime(2026, 12, 21, 9, 25, tzinfo=IST)
        t0930 = datetime(2026, 12, 21, 9, 30, tzinfo=IST)
        t0934 = datetime(2026, 12, 21, 9, 34, tzinfo=IST)
        t0935 = datetime(2026, 12, 21, 9, 35, tzinfo=IST)
        ctx.stream_manager._running = True
        ctx.stream_manager._connected = True
        ctx.stream_manager._last_tick_ts = t0935
        ctx.stream_manager._clock = lambda: t0935

        for tk in (
            Tick(eq.instrument_key, t0915, 100.0, atp=100.0, vtt=1000),
            Tick(eq.instrument_key, t0925, 104.0, atp=102.0, vtt=1500),
            Tick(eq.instrument_key, t0930, 104.0, atp=104.0, vtt=2000),
            Tick(nifty.instrument_key, t0934, 24100.0),
            Tick(bank.instrument_key, t0934, 52200.0),
        ):
            ctx.aggregator.process_tick(tk)

        calls = {"inst": 0, "bl": 0, "ban": 0}
        orig_inst = ctx.repository.get_instrument
        orig_bl = ctx.repository.get_daily_baseline
        orig_ban = ctx.repository.get_fno_ban_status

        async def count_inst(key: str):
            calls["inst"] += 1
            return await orig_inst(key)

        async def count_bl(key: str, day: date):
            calls["bl"] += 1
            return await orig_bl(key, day)

        async def count_ban(day: date):
            calls["ban"] += 1
            return await orig_ban(day)

        ctx.repository.get_instrument = count_inst  # type: ignore[method-assign]
        ctx.repository.get_daily_baseline = count_bl  # type: ignore[method-assign]
        ctx.repository.get_fno_ban_status = count_ban  # type: ignore[method-assign]

        c1 = Candle(eq.instrument_key, t0934, "1m", 104.8, 105.3, 104.5, 105.2, 500, vwap=104.9)
        c2 = Candle(eq.instrument_key, t0935, "1m", 105.0, 105.4, 104.8, 105.3, 500, vwap=104.9)
        await ctx.scheduler._intraday_candle_handler(c1)
        assert calls["inst"] == 1 and calls["bl"] == 3 and calls["ban"] == 1

        # Second bar hits day cache for inst & baselines, yet refreshes ban status.
        await ctx.repository.save_fno_ban_status(_DAY, fetched_ok=True, banned_symbols=["CACHECO"])
        await ctx.scheduler._intraday_candle_handler(c2)
        assert calls["inst"] == 1 and calls["bl"] == 3 and calls["ban"] == 2
    finally:
        await ctx.scheduler.shutdown()
        await ctx.stream_manager.stop()
        if ctx._stop_workers is not None:
            await ctx._stop_workers()
        await ctx.upstox_client.close()
        await ctx.database.close()


@pytest.mark.asyncio
async def test_day_cache_skips_incomplete_baselines_and_clears_after_premarket(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import main as main_mod
    from common.models import Tick
    from main import build_application

    settings = _settings(
        DATABASE_PATH=str(tmp_path / "cache_inc.db"),
        LOG_PATH=str(tmp_path / "cache_inc.log"),
    )
    ctx = await build_application(settings)
    try:
        nifty = Instrument("NSE_INDEX|Nifty 50", "NSE_INDEX", "INDEX", "NSE", "Nifty 50", "Nifty 50")
        bank = Instrument("NSE_INDEX|Nifty Bank", "NSE_INDEX", "INDEX", "NSE", "Nifty Bank", "Nifty Bank")
        eq = Instrument(
            "NSE_EQ|INCCO", "NSE_EQ", "EQ", "NSE", "INCCO", "INCCO",
            lot_size=1, tick_size=0.05, sector="Nifty Bank", sector_index_key=bank.instrument_key,
        )
        await ctx.repository.upsert_instruments([nifty, bank, eq])
        await ctx.repository.upsert_daily_baseline({"instrument_key": nifty.instrument_key, "trade_date": _DAY, "pdh": 24100.0, "pdl": 23900.0, "pdc": 24000.0, "atr14": 200.0, "is_complete": True})
        await ctx.repository.upsert_daily_baseline({"instrument_key": bank.instrument_key, "trade_date": _DAY, "pdh": 52100.0, "pdl": 51900.0, "pdc": 52000.0, "atr14": 400.0, "is_complete": True})
        # Missing atr14 -> MUST NOT be cached.
        await ctx.repository.upsert_daily_baseline({"instrument_key": eq.instrument_key, "trade_date": _DAY, "pdh": 105.0, "pdl": 98.0, "pdc": 102.0, "is_complete": False})
        await ctx.repository.save_fno_ban_status(_DAY, fetched_ok=True, banned_symbols=[])

        t0915 = datetime(2026, 12, 21, 9, 15, tzinfo=IST)
        t0925 = datetime(2026, 12, 21, 9, 25, tzinfo=IST)
        t0930 = datetime(2026, 12, 21, 9, 30, tzinfo=IST)
        t0934 = datetime(2026, 12, 21, 9, 34, tzinfo=IST)
        t0935 = datetime(2026, 12, 21, 9, 35, tzinfo=IST)
        t0936 = datetime(2026, 12, 21, 9, 36, tzinfo=IST)
        t0937 = datetime(2026, 12, 21, 9, 37, tzinfo=IST)
        t0938 = datetime(2026, 12, 21, 9, 38, tzinfo=IST)
        ctx.stream_manager._running = True
        ctx.stream_manager._connected = True
        ctx.stream_manager._last_tick_ts = t0938
        ctx.stream_manager._clock = lambda: t0938
        for tk in (
            Tick(eq.instrument_key, t0915, 100.0, atp=100.0, vtt=1000),
            Tick(eq.instrument_key, t0925, 104.0, atp=102.0, vtt=1500),
            Tick(eq.instrument_key, t0930, 104.0, atp=104.0, vtt=2000),
            Tick(nifty.instrument_key, t0934, 24100.0),
            Tick(bank.instrument_key, t0934, 52200.0),
        ):
            ctx.aggregator.process_tick(tk)

        eq_bl_calls = 0
        orig_bl = ctx.repository.get_daily_baseline

        async def count_eq_bl(key: str, day: date):
            nonlocal eq_bl_calls
            if key == eq.instrument_key:
                eq_bl_calls += 1
            return await orig_bl(key, day)

        ctx.repository.get_daily_baseline = count_eq_bl  # type: ignore[method-assign]

        def _bar(ts: datetime) -> Candle:
            return Candle(eq.instrument_key, ts, "1m", 104.8, 105.3, 104.5, 105.2, 500, vwap=104.9)

        # Incomplete baseline (atr14=None): NOT cached across bars 1 & 2.
        await ctx.scheduler._intraday_candle_handler(_bar(t0934))
        await ctx.scheduler._intraday_candle_handler(_bar(t0935))
        assert eq_bl_calls == 2

        # Populate complete baseline (pdh, pdl, atr14): bar 3 fetches & caches; bar 4 hits cache.
        await ctx.repository.upsert_daily_baseline({"instrument_key": eq.instrument_key, "trade_date": _DAY, "pdh": 105.0, "pdl": 98.0, "pdc": 102.0, "atr14": 4.0, "is_complete": True})
        await ctx.scheduler._intraday_candle_handler(_bar(t0936))
        await ctx.scheduler._intraday_candle_handler(_bar(t0937))
        assert eq_bl_calls == 3

        # Premarket completion clears the day cache, so bar 5 re-queries SQLite.
        async def _fake_premarket(*args, **kwargs):
            return {"market_open": True, "fno_enabled": True, "banned_symbols": []}

        monkeypatch.setattr(main_mod, "run_premarket", _fake_premarket)
        assert ctx.scheduler._premarket_job is not None
        await ctx.scheduler._premarket_job()
        await ctx.scheduler._intraday_candle_handler(_bar(t0938))
        assert eq_bl_calls == 4

        # Also verify missing pdh or pdl is rejected by _is_cacheable_baseline.
        assert main_mod._is_cacheable_baseline({"pdh": None, "pdl": 98.0, "atr14": 4.0}) is False
        assert main_mod._is_cacheable_baseline({"pdh": 105.0, "pdl": None, "atr14": 4.0}) is False
        assert main_mod._is_cacheable_baseline({"pdh": 105.0, "pdl": 98.0, "atr14": None}) is False
        assert main_mod._is_cacheable_baseline({"pdh": 105.0, "pdl": 98.0, "atr14": 4.0}) is True
    finally:
        await ctx.scheduler.shutdown()
        await ctx.stream_manager.stop()
        if ctx._stop_workers is not None:
            await ctx._stop_workers()
        await ctx.upstox_client.close()
        await ctx.database.close()


@pytest.mark.asyncio
async def test_phase3_caps_reject_log_candidates_and_allow_opposite_direction(tmp_path: Path) -> None:
    from common.models import Section, Signal

    db = Database(tmp_path / "caps.db")
    await db.initialize()
    repo = ScannerRepository(db)
    settings = _settings(INTRADAY_MAX_SIGNALS_PER_DAY="4", INTRADAY_MAX_SIGNALS_PER_SECTOR_DIRECTION="2")
    scanner = IntradayScanner(settings, repo, PortfolioRiskManager(repo, settings, trading_day_provider=lambda: _DAY))
    t0934 = datetime(2026, 12, 21, 9, 34, tzinfo=IST)
    t0925 = datetime(2026, 12, 21, 9, 25, tzinfo=IST)
    bull_bl = {"orh": 104.0, "orl": 99.0, "pdh": 105.0, "pdl": 98.0, "cumulative_volume": 6000.0, "tod_rvol_baseline_volume": 3000.0}
    bull_idx = {"ltp": 24100.0, "open": 24000.0, "previous_close": 24000.0}
    bull_sec = {"ltp": 52200.0, "open": 52000.0, "previous_close": 52000.0}
    bull_fut = {"ltp": 107.0, "previous_close": 105.0, "oi": 105_000, "previous_oi": 100_000}

    try:
        # Swing signal on same day must NEVER count toward Intraday caps.
        swing_sig = Signal(
            id="sw-1", timestamp=t0934, trading_day=_DAY, section=Section.SWING,
            symbol="SWINGCO", instrument_key="NSE_EQ|SWINGCO", direction=Direction.BULLISH,
            timeframe="1d", score=5, entry_price=100.0, stop_loss=95.0, target_1=110.0, suggested_qty=10,
            metadata={"nifty_sector_name": "Nifty Bank"},
        )
        await repo.insert_signal_if_new(swing_sig)

        async def _eval_bull(sym: str, sector: str, skips: list[str], bar_ts: datetime = t0934):
            inst = Instrument(f"NSE_EQ|{sym}", "NSE_EQ", "EQ", "NSE", sym, sym, lot_size=1, tick_size=0.05, sector=sector)
            bar = Candle(inst.instrument_key, bar_ts, "1m", 104.8, 105.3, 104.5, 105.2, 500, vwap=104.9)
            low = Candle(inst.instrument_key, t0925, "1m", 104.2, 104.5, 104.0, 104.2, 300)
            return await scanner.evaluate_completed_candle(
                inst, bar, bull_bl, bull_idx, bull_sec, bull_fut,
                recent_1m_bars=[low, bar], current_price=105.2, today_open=104.0, on_skip=skips.append,
            )

        async def _eval_bear(sym: str, sector: str, skips: list[str]):
            inst = Instrument(f"NSE_EQ|{sym}", "NSE_EQ", "EQ", "NSE", sym, sym, lot_size=1, tick_size=0.05, sector=sector)
            bar = Candle(inst.instrument_key, t0934, "1m", 98.2, 98.4, 97.5, 97.8, 500, vwap=98.2)
            high = Candle(inst.instrument_key, t0925, "1m", 98.5, 98.8, 98.0, 98.5, 300)
            return await scanner.evaluate_completed_candle(
                inst, bar, bull_bl,
                {"ltp": 23900.0, "open": 24000.0, "previous_close": 24000.0},
                {"ltp": 51800.0, "open": 52000.0, "previous_close": 52000.0},
                {"ltp": 96.0, "previous_close": 98.0, "oi": 105_000, "previous_oi": 100_000},
                recent_1m_bars=[high, bar], current_price=97.8, today_open=99.0, on_skip=skips.append,
            )

        skips: list[str] = []
        # 2 Nifty Bank BULLISH allowed; 3rd rejected by sector_direction_cap and logged in intraday_candidates.
        assert await _eval_bull("BANK1", "Nifty Bank", skips) is not None
        assert await _eval_bull("BANK2", "Nifty Bank", skips) is not None
        assert await _eval_bull("BANK3", "nifty bank", skips) is None  # case-insensitive
        assert skips == ["sector_direction_cap"]

        # Duplicate retry of BANK1 on the next minute logs duplicate_alert and does NOT consume another slot or emit skip.
        assert await _eval_bull("BANK1", "Nifty Bank", skips, bar_ts=t0934 + timedelta(minutes=1)) is None
        assert skips == ["sector_direction_cap"]

        # Opposite direction (Nifty Bank BEARISH) is ALLOWED (total intraday = 3/4).
        assert await _eval_bear("BANKBEAR", "Nifty Bank", skips) is not None
        # Another sector reaches daily cap (total intraday = 4/4).
        assert await _eval_bull("IT1", "Nifty IT", skips) is not None
        # 5th signal (new sector) rejected by daily_signal_cap and logged in intraday_candidates.
        assert await _eval_bull("AUTO1", "Nifty Auto", skips) is None
        assert skips == ["sector_direction_cap", "daily_signal_cap"]

        intra_sigs = await repo.get_signals(_DAY, section=Section.INTRADAY.value)
        assert [s.symbol for s in intra_sigs] == ["BANK1", "BANK2", "BANKBEAR", "IT1"]

        cands = await repo.get_intraday_candidates(start_day=_DAY, end_day=_DAY)
        by_sym_skip = {(c["symbol"], c["skip_reason"]) for c in cands if not c["alerted"]}
        assert ("BANK3", "sector_direction_cap") in by_sym_skip
        assert ("AUTO1", "daily_signal_cap") in by_sym_skip
        assert ("BANK1", "duplicate_alert") in by_sym_skip
    finally:
        await db.close()


@pytest.mark.asyncio
async def test_phase3_atomic_caps_under_concurrency(tmp_path: Path) -> None:
    import asyncio

    from common.models import Section, Signal

    db = Database(tmp_path / "caps_atomic.db")
    await db.initialize()
    repo = ScannerRepository(db)
    t0935 = datetime(2026, 12, 21, 9, 35, tzinfo=IST)
    try:
        sectors = ["Nifty Bank", "Nifty Bank", "Nifty Bank", "Nifty Bank", "Nifty IT", "Nifty IT", "Nifty IT", "Nifty Auto"]
        sigs = [
            Signal(
                id=f"conc-{i}", timestamp=t0935, trading_day=_DAY, section=Section.INTRADAY,
                symbol=f"C{i}", instrument_key=f"NSE_EQ|C{i}", direction=Direction.BULLISH,
                timeframe="1m", score=5, entry_price=100.0, stop_loss=98.0, target_1=104.0, suggested_qty=10,
                metadata={"alert_key": f"2026-12-21:INTRADAY:C{i}", "nifty_sector_name": sec},
            )
            for i, sec in enumerate(sectors)
        ]
        results = await asyncio.gather(
            *(
                repo.insert_intraday_signal_if_allowed(s, max_per_day=5, max_per_sector_direction=2)
                for s in sigs
            )
        )
        inserted = [sig for sig, reason in results if sig is not None and reason is None]
        rejected_reasons = [reason for sig, reason in results if sig is None]
        assert len(inserted) == 5
        assert len(rejected_reasons) == 3
        assert set(rejected_reasons).issubset({"daily_signal_cap", "sector_direction_cap"})

        bank_count = sum(1 for s in inserted if s.metadata["nifty_sector_name"] == "Nifty Bank")
        it_count = sum(1 for s in inserted if s.metadata["nifty_sector_name"] == "Nifty IT")
        assert bank_count <= 2
        assert it_count <= 2
    finally:
        await db.close()


@pytest.mark.asyncio
async def test_phase3_sector_cap_skips_fallback_and_unknown_but_daily_cap_applies(tmp_path: Path) -> None:
    from common.models import Section, Signal

    db = Database(tmp_path / "caps_fallback.db")
    await db.initialize()
    repo = ScannerRepository(db)
    t0935 = datetime(2026, 12, 21, 9, 35, tzinfo=IST)
    try:
        def _mk(idx: int, sym: str, sector: str | None) -> Signal:
            meta: dict[str, object] = {"alert_key": f"2026-12-21:INTRADAY:{sym}"}
            if sector is not None:
                meta["nifty_sector_name"] = sector
            return Signal(
                id=f"fb-{idx}", timestamp=t0935, trading_day=_DAY, section=Section.INTRADAY,
                symbol=sym, instrument_key=f"NSE_EQ|{sym}", direction=Direction.BULLISH,
                timeframe="1m", score=5, entry_price=100.0, stop_loss=98.0, target_1=104.0,
                suggested_qty=10, metadata=meta,
            )

        # 3 "Nifty 50 (fallback)" + 1 "UNKNOWN" all succeed despite sector_direction_cap=2.
        for i, (sym, sec) in enumerate(
            [
                ("FB1", "Nifty 50 (fallback)"),
                ("FB2", "nifty 50 (fallback)"),
                ("FB3", "Nifty 50 (fallback)"),
                ("UNK1", "UNKNOWN"),
            ]
        ):
            sig, reason = await repo.insert_intraday_signal_if_allowed(
                _mk(i, sym, sec), max_per_day=5, max_per_sector_direction=2
            )
            assert sig is not None and reason is None

        # A 5th signal (missing sector) still succeeds (total 5/5).
        sig5, reason5 = await repo.insert_intraday_signal_if_allowed(
            _mk(5, "NONE1", None), max_per_day=5, max_per_sector_direction=2
        )
        assert sig5 is not None and reason5 is None

        # 6th signal (fallback or unknown) is STILL blocked by daily_signal_cap (NOT sector_direction_cap).
        sig6, reason6 = await repo.insert_intraday_signal_if_allowed(
            _mk(6, "FB4", "Nifty 50 (fallback)"), max_per_day=5, max_per_sector_direction=2
        )
        assert sig6 is None and reason6 == "daily_signal_cap"

        # Real sector still caps strictly at 2 even when daily cap allows more.
        sig_b1, r_b1 = await repo.insert_intraday_signal_if_allowed(
            _mk(7, "B1", "Nifty Bank"), max_per_day=10, max_per_sector_direction=2
        )
        sig_b2, r_b2 = await repo.insert_intraday_signal_if_allowed(
            _mk(8, "B2", "Nifty Bank"), max_per_day=10, max_per_sector_direction=2
        )
        sig_b3, r_b3 = await repo.insert_intraday_signal_if_allowed(
            _mk(9, "B3", "Nifty Bank"), max_per_day=10, max_per_sector_direction=2
        )
        assert sig_b1 is not None and r_b1 is None
        assert sig_b2 is not None and r_b2 is None
        assert sig_b3 is None and r_b3 == "sector_direction_cap"
    finally:
        await db.close()


@pytest.mark.asyncio
async def test_pre_midday_signal_cap_default_and_enforcement(tmp_path: Path) -> None:
    from datetime import time as _time

    from common.models import Section, Signal

    db = Database(tmp_path / "caps_midday.db")
    await db.initialize()
    repo = ScannerRepository(db)
    midday = _time(11, 30)
    try:
        def _mk(sym: str, hh: int, mm: int, sector: str) -> Signal:
            return Signal(
                id=f"md-{sym}",
                timestamp=datetime(2026, 12, 21, hh, mm, tzinfo=IST),
                trading_day=_DAY,
                section=Section.INTRADAY,
                symbol=sym,
                instrument_key=f"NSE_EQ|{sym}",
                direction=Direction.BULLISH,
                timeframe="1m",
                score=5,
                entry_price=100.0,
                stop_loss=98.0,
                target_1=104.0,
                suggested_qty=10,
                metadata={"alert_key": f"2026-12-21:INTRADAY:{sym}", "nifty_sector_name": sector},
            )

        # Default max_before_midday=0 places no extra morning limit (all 3 morning alerts pass under daily cap 5).
        for idx, (sym, mm, sec) in enumerate([("D1", 35, "S1"), ("D2", 40, "S2"), ("D3", 45, "S3")]):
            sig, reason = await repo.insert_intraday_signal_if_allowed(
                _mk(sym, 9, mm, sec),
                max_per_day=5,
                max_before_midday=0,
                midday_start=midday,
                max_per_sector_direction=2,
            )
            assert sig is not None and reason is None

        # Switch to a fresh trading day for cap=2 enforcement.
        db2 = Database(tmp_path / "caps_midday_enforced.db")
        await db2.initialize()
        repo2 = ScannerRepository(db2)
        try:
            assert (await repo2.insert_intraday_signal_if_allowed(
                _mk("M1", 9, 35, "S1"), max_per_day=3, max_before_midday=2, midday_start=midday, max_per_sector_direction=2
            ))[1] is None
            assert (await repo2.insert_intraday_signal_if_allowed(
                _mk("M2", 10, 15, "S2"), max_per_day=3, max_before_midday=2, midday_start=midday, max_per_sector_direction=2
            ))[1] is None
            # 3rd morning alert (< 11:30) blocked by pre_midday_signal_cap.
            sig_m3, r_m3 = await repo2.insert_intraday_signal_if_allowed(
                _mk("M3", 11, 29, "S3"), max_per_day=3, max_before_midday=2, midday_start=midday, max_per_sector_direction=2
            )
            assert sig_m3 is None and r_m3 == "pre_midday_signal_cap"
            # Afternoon alert (>= 13:30) is allowed using the reserved daily slot.
            sig_a1, r_a1 = await repo2.insert_intraday_signal_if_allowed(
                _mk("A1", 13, 35, "S4"), max_per_day=3, max_before_midday=2, midday_start=midday, max_per_sector_direction=2
            )
            assert sig_a1 is not None and r_a1 is None
            # Daily cap (3) still blocks a 4th alert in the afternoon.
            sig_a2, r_a2 = await repo2.insert_intraday_signal_if_allowed(
                _mk("A2", 14, 10, "S5"), max_per_day=3, max_before_midday=2, midday_start=midday, max_per_sector_direction=2
            )
            assert sig_a2 is None and r_a2 == "daily_signal_cap"
        finally:
            await db2.close()
    finally:
        await db.close()
