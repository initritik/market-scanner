"""Unit and integration tests for IntradayScanner (1m evaluation, ORB, chase cap, TOD RVOL, rolling 15m stop)."""

from __future__ import annotations

from datetime import date, datetime, timedelta
from pathlib import Path

import pytest

from common.clock import IST
from common.models import Candle, Direction, Instrument, Section
from config import Settings, load_settings
from risk.portfolio import PortfolioRiskManager
from scanners.intraday import IntradayScanner
from storage.db import Database
from storage.repositories import ScannerRepository


def _settings(**overrides: str) -> Settings:
    env = {
        "UPSTOX_ACCESS_TOKEN": "tok",
        "UPSTOX_TOKEN_EXPIRES_AT": "2027-01-15T03:30:00+05:30",
        "TELEGRAM_BOT_TOKEN": "123456:ABCDEFGHijklmnopqrstuvwxyz12345",
        "TELEGRAM_CHAT_ID": "999999",
        "INTRADAY_RISK_INR": "1000",
        "DAILY_MAX_LOSS_INR": "3000",
    }
    env.update(overrides)
    return load_settings(env)


def _instrument(symbol: str = "HDFCBANK") -> Instrument:
    return Instrument(
        instrument_key=f"NSE_EQ|{symbol}",
        segment="NSE_EQ",
        instrument_type="EQ",
        exchange="NSE",
        trading_symbol=symbol,
        name=symbol,
        lot_size=1,
        tick_size=0.05,
        sector="Banking",
        sector_index_key="NSE_INDEX|Nifty Bank",
        active=True,
    )


def _bullish_inputs(ts: datetime | None = None):
    bar_ts = ts or datetime(2026, 12, 21, 9, 34, tzinfo=IST)
    candle = Candle(
        instrument_key="NSE_EQ|HDFCBANK",
        timestamp=bar_ts,
        interval="1m",
        open=104.8,
        high=105.3,
        low=104.5,
        close=105.2,
        volume=500,
        vwap=104.9,  # (105.2 - 104.9)/104.9 = +0.29% >= 0.15%
    )
    baseline = {
        "orh": 104.0,
        "orl": 99.0,
        "pdh": 105.0,
        "pdl": 98.0,
        "cumulative_volume": 6000.0,
        "tod_rvol_baseline_volume": 3000.0,  # RVOL = 2.0 >= 1.5
    }
    index_state = {"ltp": 24100.0, "previous_close": 24000.0}
    sector_state = {"ltp": 52100.0, "previous_close": 52000.0}
    futures_state = {"ltp": 107.0, "previous_close": 105.0, "oi": 105000, "previous_oi": 100000}
    return candle, baseline, index_state, sector_state, futures_state


@pytest.mark.asyncio
async def test_bullish_and_bearish_signals_and_duplicate_prevention(tmp_path: Path) -> None:
    db = Database(tmp_path / "intra_dir.db")
    await db.initialize()
    repo = ScannerRepository(db)
    settings = _settings()
    risk_mgr = PortfolioRiskManager(repo, settings, trading_day_provider=lambda: date(2026, 12, 21))
    scanner = IntradayScanner(settings, repo, risk_mgr)
    try:
        inst = _instrument("HDFCBANK")
        candle, baseline, idx, sec, fut = _bullish_inputs()
        # Earlier 1m bar sets the rolling 15m low to 104.0 -> stop = floor(104.0 - 0.05) = 103.95
        prior_low_bar = Candle(
            instrument_key=inst.instrument_key,
            timestamp=datetime(2026, 12, 21, 9, 25, tzinfo=IST),
            interval="1m",
            open=104.2,
            high=104.6,
            low=104.0,
            close=104.4,
            volume=300,
        )
        # Too-old bar (09:18 is outside [09:20, 09:34]) must be IGNORED
        stale_bar = Candle(
            instrument_key=inst.instrument_key,
            timestamp=datetime(2026, 12, 21, 9, 18, tzinfo=IST),
            interval="1m",
            open=99.0,
            high=99.5,
            low=98.0,
            close=99.0,
            volume=300,
        )

        sig = await scanner.evaluate_completed_candle(
            inst,
            candle,
            baseline,
            idx,
            sec,
            fut,
            recent_1m_bars=[stale_bar, prior_low_bar, candle],
            current_price=105.2,
        )
        assert sig is not None
        assert sig.direction == Direction.BULLISH
        assert sig.timeframe == "1m"
        assert sig.score == 5
        assert sig.target_2 is None
        # Breakout 09:34 -> Alert time 09:35
        assert sig.timestamp == datetime(2026, 12, 21, 9, 35, tzinfo=IST)
        assert sig.metadata["alert_time"] == "2026-12-21T09:35:00+05:30"
        assert sig.metadata["breakout_time"] == "2026-12-21T09:34:00+05:30"
        assert sig.metadata["current_price"] == pytest.approx(105.2)
        # trigger_level = 105.0, trigger_level_entry = 105.05, stop = 103.95 (trigger R = 1.10)
        # distance = (105.2 - 105.05) / 1.10 = 0.1364R; new entry = max(105.05, ceil(105.20)) = 105.20
        assert sig.metadata["trigger_level"] == pytest.approx(105.0)
        assert sig.metadata["trigger_level_entry"] == pytest.approx(105.05)
        assert sig.entry_price == pytest.approx(105.20)
        assert sig.stop_loss == pytest.approx(103.95)
        assert sig.metadata["distance_from_entry_r"] == pytest.approx(0.1364, abs=1e-3)
        assert sig.target_1 == pytest.approx(105.20 + 2.0 * (105.20 - 103.95))
        assert sig.metadata["entry_valid_minutes"] == 10
        assert sig.metadata["valid_until"] == "2026-12-21T09:45:00+05:30"
        # Risk qty = floor(1000 / 1.25) = 800; notional cap = floor(100000 / 105.20) = 950 -> 800
        assert sig.suggested_qty == 800
        assert sig.suggested_qty * sig.entry_price <= 100_000.0
        assert sig.metadata["scores"] == {
            "index_sector_alignment": 1,
            "opening_range_breakout": 1,
            "vwap_position": 1,
            "relative_volume": 1,
            "futures_oi_buildup": 1,
        }
        assert sig.metadata["rvol"] == pytest.approx(2.0)
        assert sig.metadata["futures_oi"] == 105000
        assert sig.metadata["futures_oi_change"] == 5000

        # Duplicate prevention for same symbol, section, and day (even on a later 1m bar)
        dup_candle = Candle(
            instrument_key=candle.instrument_key,
            timestamp=datetime(2026, 12, 21, 9, 40, tzinfo=IST),
            interval="1m",
            open=105.1,
            high=105.4,
            low=105.0,
            close=105.3,
            volume=500,
            vwap=104.9,
        )
        assert (
            await scanner.evaluate_completed_candle(
                inst, dup_candle, baseline, idx, sec, fut, recent_1m_bars=[prior_low_bar, dup_candle], current_price=105.3
            )
            is None
        )
        assert len(await repo.get_signals(date(2026, 12, 21), section="INTRADAY")) == 1

        # Bearish breakdown on a different symbol with rolling 15m high stop
        bear_inst = _instrument("INFY")
        bear_high_bar = Candle(
            instrument_key=bear_inst.instrument_key,
            timestamp=datetime(2026, 12, 21, 9, 30, tzinfo=IST),
            interval="1m",
            open=98.4,
            high=98.6,
            low=98.0,
            close=98.2,
            volume=300,
        )
        bear_candle = Candle(
            instrument_key=bear_inst.instrument_key,
            timestamp=datetime(2026, 12, 21, 9, 36, tzinfo=IST),
            interval="1m",
            open=98.0,
            high=98.1,
            low=97.7,
            close=97.8,
            volume=500,
            vwap=98.1,  # (97.8 - 98.1)/98.1 = -0.31% <= -0.15%
        )
        bear_sig = await scanner.evaluate_completed_candle(
            bear_inst,
            bear_candle,
            baseline,
            {"ltp": 23900.0, "previous_close": 24000.0},
            {"ltp": 51800.0, "previous_close": 52000.0},
            {"ltp": 95.8, "previous_close": 98.0, "oi": 110000, "previous_oi": 100000},
            recent_1m_bars=[bear_high_bar, bear_candle],
            current_price=97.8,
        )
        assert bear_sig is not None
        assert bear_sig.direction == Direction.BEARISH
        assert bear_sig.score == -5
        assert bear_sig.timestamp == datetime(2026, 12, 21, 9, 37, tzinfo=IST)
        assert bear_sig.metadata["trigger_level"] == pytest.approx(98.0)
        assert bear_sig.metadata["trigger_level_entry"] == pytest.approx(97.95)
        assert bear_sig.entry_price == pytest.approx(97.80)  # min(97.95, floor(97.80))
        assert bear_sig.stop_loss == pytest.approx(98.65)    # ceil(max(98.1, 98.6) + 0.05)
        assert bear_sig.target_2 is None
        assert bear_sig.target_1 == pytest.approx(97.80 - 2.0 * (98.65 - 97.80))
    finally:
        await db.close()


@pytest.mark.asyncio
async def test_threshold_boundaries_missing_oi_orb_required_and_volume_rule(tmp_path: Path) -> None:
    db = Database(tmp_path / "intra_bounds.db")
    await db.initialize()
    repo = ScannerRepository(db)
    settings = _settings()
    risk_mgr = PortfolioRiskManager(repo, settings, trading_day_provider=lambda: date(2026, 12, 21))
    scanner = IntradayScanner(settings, repo, risk_mgr)
    try:
        inst = _instrument("TCS")
        candle, baseline, idx, sec, fut = _bullish_inputs()
        low_bar = Candle(inst.instrument_key, datetime(2026, 12, 21, 9, 30, tzinfo=IST), "1m", 104.2, 104.5, 104.0, 104.2, 300)

        # Missing OI -> score = +4 with ORB breakout (+1) -> triggers
        sig_4 = await scanner.evaluate_completed_candle(
            inst, candle, baseline, idx, sec, {"ltp": 107.0, "previous_close": 105.0}, recent_1m_bars=[low_bar, candle]
        )
        assert sig_4 is not None and sig_4.score == 4
        assert sig_4.metadata["scores"]["futures_oi_buildup"] == 0

        # Score +4 WITHOUT ORB breakout (close <= PDH 105.0) -> MUST be skipped as 'no_orb_breakout'!
        no_orb_inst = _instrument("NOORB")
        no_orb_candle = Candle(
            instrument_key=no_orb_inst.instrument_key,
            timestamp=datetime(2026, 12, 21, 9, 34, tzinfo=IST),
            interval="1m",
            open=104.5,
            high=104.9,
            low=104.2,
            close=104.8,  # above ORH 104 but NOT above PDH 105 -> score_orb = 0
            volume=500,
            vwap=104.4,   # +0.38% >= 0.15% -> +1
        )
        skips: list[str] = []
        assert (
            await scanner.evaluate_completed_candle(
                no_orb_inst,
                no_orb_candle,
                baseline,
                idx,
                sec,
                fut,
                recent_1m_bars=[no_orb_candle],
                on_skip=skips.append,
            )
            is None
        )
        assert skips == ["no_orb_breakout"]

        # Score +3 (missing OI + missing TOD RVOL) -> None
        no_rvol_baseline = {k: v for k, v in baseline.items() if k != "tod_rvol_baseline_volume"}
        assert (
            await scanner.evaluate_completed_candle(
                _instrument("RELIANCE"), candle, no_rvol_baseline, idx, sec, {}, recent_1m_bars=[low_bar, candle]
            )
            is None
        )

        # High volume with zero directional bias must NOT award volume point
        neutral_candle = Candle(
            instrument_key="NSE_EQ|SBIN",
            timestamp=datetime(2026, 12, 21, 9, 34, tzinfo=IST),
            interval="1m",
            open=101.0,
            high=102.0,
            low=100.0,
            close=101.0,
            volume=5000,
            vwap=101.0,
        )
        assert (
            await scanner.evaluate_completed_candle(
                _instrument("SBIN"),
                neutral_candle,
                baseline,
                {"ltp": 24000.0, "previous_close": 24000.0},
                {"ltp": 52000.0, "previous_close": 52000.0},
                {},
            )
            is None
        )
    finally:
        await db.close()


@pytest.mark.asyncio
async def test_midday_muting_window_and_guardrail_filters(tmp_path: Path) -> None:
    db = Database(tmp_path / "intra_filters.db")
    await db.initialize()
    repo = ScannerRepository(db)
    settings = _settings()
    trading_day = date(2026, 12, 21)
    risk_mgr = PortfolioRiskManager(repo, settings, trading_day_provider=lambda: trading_day)
    inst = _instrument("ICICIBANK")

    try:
        scanner = IntradayScanner(settings, repo, risk_mgr)
        # Alert time = ts + 1m; outside [09:31, 14:45] and inside midday [11:30, 13:30) must return None
        for hh, mm in ((9, 29), (11, 29), (12, 15), (13, 28), (14, 45)):
            candle, baseline, idx, sec, fut = _bullish_inputs(datetime(2026, 12, 21, hh, mm, tzinfo=IST))
            assert await scanner.evaluate_completed_candle(inst, candle, baseline, idx, sec, fut) is None

        # Wrong interval (15m) rejected
        candle_15m = Candle(inst.instrument_key, datetime(2026, 12, 21, 9, 30, tzinfo=IST), "15m", 104.5, 106, 104, 105.2, 3000, vwap=104.9)
        _, baseline, idx, sec, fut = _bullish_inputs()
        assert await scanner.evaluate_completed_candle(inst, candle_15m, baseline, idx, sec, fut) is None

        # Stale feed blocks signal
        stale_scanner = IntradayScanner(settings, repo, risk_mgr, feed_is_safe=lambda: False)
        candle, baseline, idx, sec, fut = _bullish_inputs()
        assert await stale_scanner.evaluate_completed_candle(inst, candle, baseline, idx, sec, fut) is None

        # F&O ban blocks signal
        banned_scanner = IntradayScanner(settings, repo, risk_mgr, banned_symbols={"ICICIBANK"})
        assert await banned_scanner.evaluate_completed_candle(inst, candle, baseline, idx, sec, fut) is None

        # Symbol mute blocks signal
        await repo.mute_symbol(trading_day, Section.INTRADAY.value, "ICICIBANK", "news")
        assert await scanner.evaluate_completed_candle(inst, candle, baseline, idx, sec, fut) is None

        # Daily loss lock blocks other symbols too
        await repo.set_daily_control(trading_day, daily_loss_locked=True)
        assert await scanner.evaluate_completed_candle(_instrument("AXISBANK"), candle, baseline, idx, sec, fut) is None
    finally:
        await db.close()


@pytest.mark.asyncio
async def test_intraday_position_value_cap_min_stop_and_chase_limit(tmp_path: Path) -> None:
    db = Database(tmp_path / "intra_caps.db")
    await db.initialize()
    repo = ScannerRepository(db)
    trading_day = date(2026, 12, 21)
    try:
        # 1. Position value cap: entry 4492.0, stop 4465.0 (0.60% >= 0.5% default, R = 27.0).
        #    Risk qty = floor(1000 / 27) = 37; capped at floor(100000 / 4492) = 22.
        settings = _settings(INTRADAY_RISK_INR="1000", INTRADAY_MAX_POSITION_VALUE_INR="100000")
        risk_mgr = PortfolioRiskManager(repo, settings, trading_day_provider=lambda: trading_day)
        scanner = IntradayScanner(settings, repo, risk_mgr)
        inst = Instrument(
            instrument_key="NSE_EQ|ACUTAAS",
            segment="NSE_EQ",
            instrument_type="EQ",
            exchange="NSE",
            trading_symbol="ACUTAAS",
            name="ACUTAAS",
            lot_size=1,
            tick_size=0.10,
            sector="IT",
            sector_index_key="NSE_INDEX|Nifty IT",
            active=True,
        )
        baseline = {
            "orh": 4490.0,
            "orl": 4450.0,
            "pdh": 4491.9,
            "pdl": 4440.0,
            "cumulative_volume": 5000.0,
            "tod_rvol_baseline_volume": 2000.0,
        }
        idx = {"ltp": 24100.0, "previous_close": 24000.0}
        sec = {"ltp": 39100.0, "previous_close": 39000.0}
        fut = {"ltp": 4510.0, "previous_close": 4490.0, "oi": 55000, "previous_oi": 50000}

        low_bar = Candle(inst.instrument_key, datetime(2026, 12, 21, 9, 25, tzinfo=IST), "1m", 4470.0, 4475.0, 4465.1, 4472.0, 400)
        bo_candle = Candle(
            instrument_key=inst.instrument_key,
            timestamp=datetime(2026, 12, 21, 9, 34, tzinfo=IST),
            interval="1m",
            open=4490.0,
            high=4499.0,
            low=4489.0,
            close=4498.0,
            volume=500,
            vwap=4480.0,
        )
        # 4498.0 is (4498 - 4492)/27 = 0.222R <= 0.3R -> passes
        sig = await scanner.evaluate_completed_candle(
            inst, bo_candle, baseline, idx, sec, fut, recent_1m_bars=[low_bar, bo_candle], current_price=4498.0
        )
        assert sig is not None
        assert sig.metadata["trigger_level"] == pytest.approx(4491.9)
        assert sig.metadata["trigger_level_entry"] == pytest.approx(4492.0)
        assert sig.entry_price == pytest.approx(4498.0)
        assert sig.stop_loss == pytest.approx(4465.0)
        # Risk qty = floor(1000 / 33) = 30; notional cap = floor(100000 / 4498) = 22
        assert sig.suggested_qty == 22
        assert sig.suggested_qty * sig.entry_price <= 100_000.0

        # 2. Chase exceeded (> 0.3R beyond entry): 4501.0 is (4501-4492)/27 = 0.333R > 0.3R
        chase_skips: list[str] = []
        assert (
            await scanner.evaluate_completed_candle(
                _instrument("CHASECO"),
                bo_candle,
                baseline,
                idx,
                sec,
                fut,
                recent_1m_bars=[low_bar, bo_candle],
                current_price=4501.0,
                on_skip=chase_skips.append,
            )
            is None
        )
        assert chase_skips == ["chase_exceeded"]

        # 3. Entry price above max_notional -> qty floors to 0 -> skipped.
        tiny_cap_settings = _settings(INTRADAY_MAX_POSITION_VALUE_INR="4000")
        tiny_scanner = IntradayScanner(
            tiny_cap_settings,
            repo,
            PortfolioRiskManager(repo, tiny_cap_settings, trading_day_provider=lambda: trading_day),
        )
        assert (
            await tiny_scanner.evaluate_completed_candle(
                _instrument("COSTLY"), bo_candle, baseline, idx, sec, fut, recent_1m_bars=[low_bar, bo_candle], current_price=4498.0
            )
            is None
        )

        # 4. Tight stop (0.365% < 0.5% default) -> skipped with 'stop_too_tight'.
        tight_low_bar = Candle("NSE_EQ|TIGHTCO", datetime(2026, 12, 21, 9, 30, tzinfo=IST), "1m", 4478.0, 4480.0, 4475.7, 4479.0, 300)
        tight_candle = Candle("NSE_EQ|TIGHTCO", datetime(2026, 12, 21, 9, 34, tzinfo=IST), "1m", 4490.0, 4495.0, 4489.0, 4494.0, 500, vwap=4480.0)
        tight_inst = Instrument(
            instrument_key="NSE_EQ|TIGHTCO",
            segment="NSE_EQ",
            instrument_type="EQ",
            exchange="NSE",
            trading_symbol="TIGHTCO",
            name="TIGHTCO",
            lot_size=1,
            tick_size=0.10,
            sector="IT",
            sector_index_key="NSE_INDEX|Nifty IT",
            active=True,
        )
        skip_reasons: list[str] = []
        assert (
            await scanner.evaluate_completed_candle(
                tight_inst, tight_candle, baseline, idx, sec, fut, recent_1m_bars=[tight_low_bar, tight_candle], current_price=4494.0, on_skip=skip_reasons.append
            )
            is None
        )
        assert skip_reasons == ["stop_too_tight"]

        # 5. Exact boundary (stop distance == 0.50% and chase == 0.30R) passes.
        boundary_inst = Instrument(
            instrument_key="NSE_EQ|BOUNDCO",
            segment="NSE_EQ",
            instrument_type="EQ",
            exchange="NSE",
            trading_symbol="BOUNDCO",
            name="BOUNDCO",
            lot_size=1,
            tick_size=0.05,
            sector="IT",
            sector_index_key="NSE_INDEX|Nifty IT",
            active=True,
        )
        boundary_baseline = {
            "orh": 199.0,
            "orl": 195.0,
            "pdh": 199.95,
            "pdl": 194.0,
            "cumulative_volume": 4000.0,
            "tod_rvol_baseline_volume": 2000.0,
        }
        boundary_low = Candle(boundary_inst.instrument_key, datetime(2026, 12, 21, 9, 30, tzinfo=IST), "1m", 199.2, 199.5, 199.05, 199.3, 300)
        boundary_candle = Candle(boundary_inst.instrument_key, datetime(2026, 12, 21, 9, 34, tzinfo=IST), "1m", 200.0, 200.4, 199.9, 200.3, 500, vwap=199.5)
        boundary_skips: list[str] = []
        boundary_sig = await scanner.evaluate_completed_candle(
            boundary_inst,
            boundary_candle,
            boundary_baseline,
            idx,
            sec,
            fut,
            recent_1m_bars=[boundary_low, boundary_candle],
            current_price=200.3,  # (200.3 - 200.0) / 1.0 = exact 0.30R
            on_skip=boundary_skips.append,
        )
        assert boundary_sig is not None
        assert boundary_sig.metadata["trigger_level_entry"] == pytest.approx(200.0)
        assert boundary_sig.entry_price == pytest.approx(200.3)
        assert boundary_sig.stop_loss == pytest.approx(199.0)
        assert boundary_sig.metadata["distance_from_entry_r"] == pytest.approx(0.3)
        assert boundary_skips == []
    finally:
        await db.close()


@pytest.mark.asyncio
async def test_entry_price_tick_rounding_and_candidate_log(tmp_path: Path) -> None:
    from common.errors import ConfigurationError

    with pytest.raises(ConfigurationError, match="intraday_entry_valid_minutes"):
        _settings(INTRADAY_ENTRY_VALID_MINUTES="0")

    db = Database(tmp_path / "intra_candidates.db")
    await db.initialize()
    repo = ScannerRepository(db)
    settings = _settings(INTRADAY_ENTRY_VALID_MINUTES="12")
    risk_mgr = PortfolioRiskManager(repo, settings, trading_day_provider=lambda: date(2026, 12, 21))
    scanner = IntradayScanner(settings, repo, risk_mgr)
    try:
        # 1. Bullish live_price rounds UP to tick; when below trigger_level_entry, uses trigger_level_entry.
        inst = _instrument("ROUNDUP")
        candle, baseline, idx, sec, fut = _bullish_inputs()
        baseline_with_daily = {**baseline, "atr14": 2.4, "ema20": 102.0, "ema50": 100.0, "pdc": 103.0}
        low_bar = Candle(inst.instrument_key, datetime(2026, 12, 21, 9, 25, tzinfo=IST), "1m", 104.2, 104.5, 104.0, 104.2, 300)
        sig = await scanner.evaluate_completed_candle(
            inst,
            candle,
            baseline_with_daily,
            idx,
            sec,
            fut,
            recent_1m_bars=[low_bar, candle],
            current_price=105.12,  # ceil_to_tick(105.12, 0.05) = 105.15
        )
        assert sig is not None
        assert sig.entry_price == pytest.approx(105.15)
        assert sig.target_1 == pytest.approx(105.15 + 2.0 * (105.15 - 103.95))
        assert sig.metadata["valid_until"] == "2026-12-21T09:47:00+05:30"

        # Below trigger_level_entry: max(105.05, ceil(105.01)=105.05) = 105.05
        inst2 = _instrument("PULLBACK")
        sig2 = await scanner.evaluate_completed_candle(
            inst2,
            Candle(inst2.instrument_key, candle.timestamp, "1m", 104.8, 105.3, 104.5, 105.2, 500, vwap=104.9),
            baseline_with_daily,
            idx,
            sec,
            fut,
            recent_1m_bars=[Candle(inst2.instrument_key, low_bar.timestamp, "1m", 104.2, 104.5, 104.0, 104.2, 300)],
            current_price=105.01,
        )
        assert sig2 is not None and sig2.entry_price == pytest.approx(105.05)

        # Bearish live_price rounds DOWN to tick: min(97.95, floor(97.88)=97.85) = 97.85
        bear_inst = _instrument("ROUNDDN")
        bear_candle = Candle(bear_inst.instrument_key, candle.timestamp, "1m", 98.0, 98.1, 97.7, 97.8, 500, vwap=98.1)
        bear_high = Candle(bear_inst.instrument_key, datetime(2026, 12, 21, 9, 30, tzinfo=IST), "1m", 98.4, 98.6, 98.0, 98.2, 300)
        bear_sig = await scanner.evaluate_completed_candle(
            bear_inst,
            bear_candle,
            baseline_with_daily,
            {"ltp": 23900.0, "previous_close": 24000.0},
            {"ltp": 51800.0, "previous_close": 52000.0},
            {"ltp": 95.8, "previous_close": 98.0, "oi": 110000, "previous_oi": 100000},
            recent_1m_bars=[bear_high, bear_candle],
            current_price=97.88,
        )
        assert bear_sig is not None and bear_sig.entry_price == pytest.approx(97.85)

        # 2. Breakout with score below threshold is logged with alerted=False, skip_reason='below_threshold'.
        weak_inst = _instrument("WEAKBO")
        weak_candle = Candle(weak_inst.instrument_key, candle.timestamp, "1m", 104.8, 105.3, 104.5, 105.2, 500, vwap=105.15)
        assert (
            await scanner.evaluate_completed_candle(
                weak_inst,
                weak_candle,
                {**baseline_with_daily, "tod_rvol_baseline_volume": None},
                {"ltp": 23900.0, "previous_close": 24000.0},
                {"ltp": 51800.0, "previous_close": 52000.0},
                {},
                recent_1m_bars=[Candle(weak_inst.instrument_key, low_bar.timestamp, "1m", 104.2, 104.5, 104.0, 104.2, 300)],
                current_price=105.2,
            )
            is None
        )

        # 3. Duplicate minute evaluation for ROUNDUP inserts at most one row.
        assert (
            await scanner.evaluate_completed_candle(
                inst,
                candle,
                baseline_with_daily,
                idx,
                sec,
                fut,
                recent_1m_bars=[low_bar, candle],
                current_price=105.12,
            )
            is None
        )

        cands = await repo.get_intraday_candidates()
        by_sym = {c["symbol"]: c for c in cands}
        assert len(cands) == 4
        assert by_sym["ROUNDUP"]["alerted"] is True
        assert by_sym["ROUNDUP"]["signal_id"] == sig.id
        assert by_sym["ROUNDUP"]["features"]["atr14"] == pytest.approx(2.4)
        assert by_sym["ROUNDUP"]["features"]["ema20"] == pytest.approx(102.0)
        assert by_sym["ROUNDUP"]["features"]["ema50"] == pytest.approx(100.0)
        assert by_sym["ROUNDUP"]["gates"]["ORB_BREAKOUT"]["passed"] is True
        assert by_sym["WEAKBO"]["alerted"] is False
        assert by_sym["WEAKBO"]["skip_reason"] == "below_threshold"
        assert by_sym["WEAKBO"]["gates"]["SCORE_THRESHOLD"]["passed"] is False
    finally:
        await db.close()


@pytest.mark.asyncio
async def test_candidate_log_failure_does_not_lose_alert_and_reraises_cancelled(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    import asyncio
    import logging

    db = Database(tmp_path / "intra_log_fail.db")
    await db.initialize()
    repo = ScannerRepository(db)
    settings = _settings()
    risk_mgr = PortfolioRiskManager(repo, settings, trading_day_provider=lambda: date(2026, 12, 21))
    scanner = IntradayScanner(settings, repo, risk_mgr)
    try:
        inst = _instrument("LOGFAIL")
        candle, baseline, idx, sec, fut = _bullish_inputs()
        candle = Candle(inst.instrument_key, candle.timestamp, "1m", candle.open, candle.high, candle.low, candle.close, candle.volume, vwap=candle.vwap)
        low_bar = Candle(inst.instrument_key, datetime(2026, 12, 21, 9, 25, tzinfo=IST), "1m", 104.2, 104.5, 104.0, 104.2, 300)

        async def _boom(candidate: object) -> bool:
            raise RuntimeError("sqlite disk full")

        monkeypatch.setattr(repo, "record_intraday_candidate", _boom)
        with caplog.at_level(logging.WARNING):
            sig = await scanner.evaluate_completed_candle(
                inst,
                candle,
                baseline,
                idx,
                sec,
                fut,
                recent_1m_bars=[low_bar, candle],
                current_price=105.2,
            )
        assert sig is not None
        assert sig.symbol == "LOGFAIL"
        assert await repo.get_signal_by_id(sig.id) is not None
        assert any("sqlite disk full" in rec.message for rec in caplog.records)

        # CancelledError must propagate rather than being swallowed.
        inst_cancel = _instrument("CANCELCO")
        cancel_candle = Candle(inst_cancel.instrument_key, candle.timestamp, "1m", candle.open, candle.high, candle.low, candle.close, candle.volume, vwap=candle.vwap)
        cancel_low = Candle(inst_cancel.instrument_key, low_bar.timestamp, "1m", 104.2, 104.5, 104.0, 104.2, 300)

        async def _cancel(candidate: object) -> bool:
            raise asyncio.CancelledError()

        monkeypatch.setattr(repo, "record_intraday_candidate", _cancel)
        with pytest.raises(asyncio.CancelledError):
            await scanner.evaluate_completed_candle(
                inst_cancel,
                cancel_candle,
                baseline,
                idx,
                sec,
                fut,
                recent_1m_bars=[cancel_low, cancel_candle],
                current_price=105.2,
            )
    finally:
        await db.close()


def test_resolve_index_state_deadband_and_intraday_open_alignment() -> None:
    from scanners.intraday import _resolve_index_state

    # Tiny noise around previous close (Dec 29 whipsaw: +0.014% / -0.014%) must be FLAT.
    assert _resolve_index_state({"ltp": 25394.15, "previous_close": 25390.65}) == "FLAT"
    assert _resolve_index_state({"ltp": 25387.00, "previous_close": 25390.65}) == "FLAT"
    # Even -0.049% when above/flat vs open -> FLAT.
    assert _resolve_index_state({"ltp": 25378.15, "previous_close": 25390.65, "open": 25370.00}) == "FLAT"
    # Above previous close (+0.10%) but BELOW intraday open -> FLAT (no bullish tailwind).
    assert _resolve_index_state({"ltp": 25416.0, "previous_close": 25390.65, "open": 25420.0}) == "FLAT"
    # Below previous close (-0.20%) but ABOVE intraday open -> FLAT (no bearish tailwind).
    assert _resolve_index_state({"ltp": 25340.0, "previous_close": 25390.65, "open": 25330.0}) == "FLAT"
    # True GREEN / RED agree with both previous close (beyond deadband) and intraday open.
    assert _resolve_index_state({"ltp": 25420.0, "previous_close": 25390.65, "open": 25401.30}) == "GREEN"
    assert _resolve_index_state({"ltp": 25330.0, "previous_close": 25390.65, "open": 25401.30}) == "RED"


@pytest.mark.asyncio
async def test_min_stop_pct_uses_trigger_level_and_ignores_price_chase(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    import logging

    db = Database(tmp_path / "intra_min_stop_chase.db")
    await db.initialize()
    repo = ScannerRepository(db)
    trading_day = date(2026, 12, 21)
    settings = _settings(INTRADAY_MIN_STOP_PCT="0.5", INTRADAY_MAX_CHASE_R="0.3")
    scanner = IntradayScanner(settings, repo, PortfolioRiskManager(repo, settings, trading_day_provider=lambda: trading_day))
    bull_idx = {"ltp": 24100.0, "open": 24000.0, "previous_close": 24000.0}
    bull_sec = {"ltp": 52200.0, "open": 52000.0, "previous_close": 52000.0}
    bull_fut = {"ltp": 1005.0, "previous_close": 1000.0, "oi": 105000, "previous_oi": 100000}
    bear_idx = {"ltp": 23900.0, "open": 24000.0, "previous_close": 24000.0}
    bear_sec = {"ltp": 51800.0, "open": 52000.0, "previous_close": 52000.0}
    bear_fut = {"ltp": 995.0, "previous_close": 1000.0, "oi": 105000, "previous_oi": 100000}
    t0934 = datetime(2026, 12, 21, 9, 34, tzinfo=IST)
    t0925 = datetime(2026, 12, 21, 9, 25, tzinfo=IST)
    try:
        # 1. Bullish exact prompt example: trigger_entry=1000.05, stop=995.30 (0.475% < 0.5%), chased entry=1001.25 (0.594%).
        inst_b_tight = Instrument("NSE_EQ|BTIGHT", "NSE_EQ", "EQ", "NSE", "BTIGHT", "BTIGHT", lot_size=1, tick_size=0.05, sector="IT")
        b_tight_bar = Candle(inst_b_tight.instrument_key, t0934, "1m", 1000.0, 1001.3, 999.8, 1001.25, 500, vwap=996.0)
        b_tight_low = Candle(inst_b_tight.instrument_key, t0925, "1m", 996.0, 996.5, 995.35, 996.0, 300)
        b_bl = {"orh": 999.0, "orl": 990.0, "pdh": 1000.0, "pdl": 989.0, "cumulative_volume": 6000.0, "tod_rvol_baseline_volume": 3000.0}
        skips_bt: list[str] = []
        with caplog.at_level(logging.INFO, logger="scanners.intraday"):
            assert (
                await scanner.evaluate_completed_candle(
                    inst_b_tight, b_tight_bar, b_bl, bull_idx, bull_sec, bull_fut,
                    recent_1m_bars=[b_tight_low, b_tight_bar], current_price=1001.25, on_skip=skips_bt.append,
                )
                is None
            )
        assert skips_bt == ["stop_too_tight"]
        assert any("0.475%" in r.getMessage() for r in caplog.records)

        # 2. Bullish wide structural stop passes even when chased; alert metadata uses entry_price risk.
        inst_b_ok = Instrument("NSE_EQ|BOK", "NSE_EQ", "EQ", "NSE", "BOK", "BOK", lot_size=1, tick_size=0.05, sector="IT")
        b_ok_bar = Candle(inst_b_ok.instrument_key, t0934, "1m", 1000.0, 1001.3, 999.8, 1001.25, 500, vwap=996.0)
        b_ok_low = Candle(inst_b_ok.instrument_key, t0925, "1m", 996.0, 996.5, 995.00, 996.0, 300)
        sig_b_ok = await scanner.evaluate_completed_candle(
            inst_b_ok, b_ok_bar, b_bl, bull_idx, bull_sec, bull_fut,
            recent_1m_bars=[b_ok_low, b_ok_bar], current_price=1001.25,
        )
        assert sig_b_ok is not None
        assert sig_b_ok.entry_price == pytest.approx(1001.25)
        assert sig_b_ok.stop_loss == pytest.approx(994.95)
        assert sig_b_ok.metadata["stop_distance_pct"] == pytest.approx(round((1001.25 - 994.95) / 1001.25 * 100, 2))

        # 3. Bearish mirror: trigger_entry=1000.00, stop=1004.75 (0.475% < 0.5%), chased entry=998.80 (0.596%).
        inst_s_tight = Instrument("NSE_EQ|STIGHT", "NSE_EQ", "EQ", "NSE", "STIGHT", "STIGHT", lot_size=1, tick_size=0.05, sector="IT")
        s_tight_bar = Candle(inst_s_tight.instrument_key, t0934, "1m", 1000.0, 1000.2, 998.7, 998.80, 500, vwap=1004.0)
        s_tight_high = Candle(inst_s_tight.instrument_key, t0925, "1m", 1004.0, 1004.70, 1003.5, 1004.0, 300)
        s_bl = {"orh": 1010.0, "orl": 1001.0, "pdh": 1011.0, "pdl": 1000.05, "cumulative_volume": 6000.0, "tod_rvol_baseline_volume": 3000.0}
        skips_st: list[str] = []
        assert (
            await scanner.evaluate_completed_candle(
                inst_s_tight, s_tight_bar, s_bl, bear_idx, bear_sec, bear_fut,
                recent_1m_bars=[s_tight_high, s_tight_bar], current_price=998.80, on_skip=skips_st.append,
            )
            is None
        )
        assert skips_st == ["stop_too_tight"]

        # 4. Bearish wide structural stop passes even when chased.
        inst_s_ok = Instrument("NSE_EQ|SOK", "NSE_EQ", "EQ", "NSE", "SOK", "SOK", lot_size=1, tick_size=0.05, sector="IT")
        s_ok_bar = Candle(inst_s_ok.instrument_key, t0934, "1m", 1000.0, 1000.2, 998.7, 998.80, 500, vwap=1004.0)
        s_ok_high = Candle(inst_s_ok.instrument_key, t0925, "1m", 1004.0, 1005.00, 1003.5, 1004.0, 300)
        sig_s_ok = await scanner.evaluate_completed_candle(
            inst_s_ok, s_ok_bar, s_bl, bear_idx, bear_sec, bear_fut,
            recent_1m_bars=[s_ok_high, s_ok_bar], current_price=998.80,
        )
        assert sig_s_ok is not None
        assert sig_s_ok.entry_price == pytest.approx(998.80)
        assert sig_s_ok.stop_loss == pytest.approx(1005.05)
        assert sig_s_ok.metadata["stop_distance_pct"] == pytest.approx(round((1005.05 - 998.80) / 998.80 * 100, 2))

        cands = {c["symbol"]: c for c in await repo.get_intraday_candidates(start_day=trading_day, end_day=trading_day)}
        assert cands["BTIGHT"]["features"]["trigger_stop_distance_pct"] == pytest.approx(0.475, abs=0.001)
        assert cands["BTIGHT"]["features"]["stop_distance_pct"] == pytest.approx(0.5943, abs=0.001)
        assert cands["BTIGHT"]["gates"]["MIN_STOP_PCT"]["passed"] is False
        assert "0.475%" in cands["BTIGHT"]["gates"]["MIN_STOP_PCT"]["reason"]
        assert cands["STIGHT"]["features"]["trigger_stop_distance_pct"] == pytest.approx(0.475, abs=0.001)
        assert cands["STIGHT"]["features"]["stop_distance_pct"] == pytest.approx(0.5957, abs=0.001)
        assert cands["STIGHT"]["gates"]["MIN_STOP_PCT"]["passed"] is False
        assert "0.475%" in cands["STIGHT"]["gates"]["MIN_STOP_PCT"]["reason"]
        assert cands["BOK"]["features"]["trigger_stop_distance_pct"] >= 0.5
        assert cands["SOK"]["features"]["trigger_stop_distance_pct"] >= 0.5
    finally:
        await db.close()
