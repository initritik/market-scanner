"""Unit and integration tests for IntradayScanner."""

from __future__ import annotations

from datetime import date, datetime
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
    bar_ts = ts or datetime(2026, 12, 21, 9, 45, tzinfo=IST)
    candle = Candle(
        instrument_key="NSE_EQ|HDFCBANK",
        timestamp=bar_ts,
        interval="15m",
        open=105.0,
        high=107.0,
        low=104.5,
        close=106.5,
        volume=3000,
        vwap=105.0,  # (106.5 - 105.0)/105.0 = +1.43% >= 0.15%
    )
    baseline = {
        "orh": 104.0,
        "orl": 99.0,
        "pdh": 105.0,
        "pdl": 98.0,
        "rvol_baseline_volume": 1500.0,  # RVOL = 2.0 >= 1.5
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

        sig = await scanner.evaluate_completed_candle(inst, candle, baseline, idx, sec, fut)
        assert sig is not None
        assert sig.direction == Direction.BULLISH
        assert sig.score == 5
        assert sig.target_2 is None
        # entry = ceil(max(104.0, 105.0) + 0.05) = 105.05
        # sl = floor(min(105.0, 104.5) - 0.05) = 104.45
        assert sig.entry_price == pytest.approx(105.05)
        assert sig.stop_loss == pytest.approx(104.45)
        assert sig.target_1 == pytest.approx(105.05 + 2.0 * (105.05 - 104.45))
        # Risk qty = floor(1000 / 0.60) = 1666; capped by INTRADAY_MAX_POSITION_VALUE_INR=100000 -> floor(100000 / 105.05) = 951
        assert sig.suggested_qty == 951
        assert sig.suggested_qty * sig.entry_price <= 100_000.0
        assert sig.metadata["scores"] == {
            "index_sector_alignment": 1,
            "opening_range_breakout": 1,
            "vwap_position": 1,
            "relative_volume": 1,
            "futures_oi_buildup": 1,
        }
        assert sig.metadata["orh"] == 104.0
        assert sig.metadata["pdl"] == 98.0
        assert sig.metadata["rvol"] == pytest.approx(2.0)
        assert sig.metadata["futures_oi"] == 105000
        assert sig.metadata["futures_oi_change"] == 5000

        # Duplicate prevention for same symbol, section, timeframe, and day
        dup_candle = Candle(
            instrument_key=candle.instrument_key,
            timestamp=datetime(2026, 12, 21, 10, 0, tzinfo=IST),
            interval="15m",
            open=105.5,
            high=108.0,
            low=105.0,
            close=107.5,
            volume=3500,
            vwap=105.5,
        )
        assert await scanner.evaluate_completed_candle(inst, dup_candle, baseline, idx, sec, fut) is None
        assert len(await repo.get_signals(date(2026, 12, 21), section="INTRADAY")) == 1

        # Bearish breakout on a different symbol
        bear_inst = _instrument("INFY")
        bear_candle = Candle(
            instrument_key=bear_inst.instrument_key,
            timestamp=datetime(2026, 12, 21, 10, 15, tzinfo=IST),
            interval="15m",
            open=98.0,
            high=98.5,
            low=95.5,
            close=96.0,
            volume=3000,
            vwap=97.5,  # (96.0 - 97.5)/97.5 = -1.54% <= -0.15%
        )
        bear_sig = await scanner.evaluate_completed_candle(
            bear_inst,
            bear_candle,
            baseline,
            {"ltp": 23900.0, "previous_close": 24000.0},
            {"ltp": 51800.0, "previous_close": 52000.0},
            {"ltp": 95.8, "previous_close": 98.0, "oi": 110000, "previous_oi": 100000},
        )
        assert bear_sig is not None
        assert bear_sig.direction == Direction.BEARISH
        assert bear_sig.score == -5
        assert bear_sig.entry_price == pytest.approx(97.95)  # floor(min(99, 98) - 0.05)
        assert bear_sig.stop_loss == pytest.approx(98.55)    # ceil(max(97.5, 98.5) + 0.05)
        assert bear_sig.target_2 is None
        assert bear_sig.target_1 == pytest.approx(97.95 - 2.0 * (98.55 - 97.95))
    finally:
        await db.close()


@pytest.mark.asyncio
async def test_threshold_boundaries_missing_oi_and_volume_rule(tmp_path: Path) -> None:
    db = Database(tmp_path / "intra_bounds.db")
    await db.initialize()
    repo = ScannerRepository(db)
    settings = _settings()
    risk_mgr = PortfolioRiskManager(repo, settings, trading_day_provider=lambda: date(2026, 12, 21))
    scanner = IntradayScanner(settings, repo, risk_mgr)
    try:
        inst = _instrument("TCS")
        candle, baseline, idx, sec, _ = _bullish_inputs()

        # Missing OI -> score = +4 (triggers)
        sig_4 = await scanner.evaluate_completed_candle(
            inst, candle, baseline, idx, sec, {"ltp": 107.0, "previous_close": 105.0}
        )
        assert sig_4 is not None and sig_4.score == 4
        assert sig_4.metadata["scores"]["futures_oi_buildup"] == 0

        # Score +3 (missing OI + weak RVOL) -> None
        low_vol_candle = Candle(
            instrument_key="NSE_EQ|RELIANCE",
            timestamp=datetime(2026, 12, 21, 9, 45, tzinfo=IST),
            interval="15m",
            open=105.0,
            high=107.0,
            low=104.5,
            close=106.5,
            volume=1000,  # RVOL = 0.67 < 1.5
            vwap=105.0,
        )
        assert (
            await scanner.evaluate_completed_candle(
                _instrument("RELIANCE"), low_vol_candle, baseline, idx, sec, {}
            )
            is None
        )

        # High volume with zero directional bias must NOT award volume point
        neutral_candle = Candle(
            instrument_key="NSE_EQ|SBIN",
            timestamp=datetime(2026, 12, 21, 9, 45, tzinfo=IST),
            interval="15m",
            open=101.0,
            high=102.0,
            low=100.0,
            close=101.0,  # inside ORH/ORL & PDH/PDL, == ATP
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
        # Outside window & midday window must return None
        for hh, mm in ((9, 15), (11, 30), (12, 15), (13, 15), (15, 0)):
            candle, baseline, idx, sec, fut = _bullish_inputs(datetime(2026, 12, 21, hh, mm, tzinfo=IST))
            assert await scanner.evaluate_completed_candle(inst, candle, baseline, idx, sec, fut) is None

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
async def test_intraday_position_value_cap_and_min_stop_pct(tmp_path: Path) -> None:
    db = Database(tmp_path / "intra_caps.db")
    await db.initialize()
    repo = ScannerRepository(db)
    trading_day = date(2026, 12, 21)
    try:
        # 1. Position value cap: entry ~4492.0, stop ~4465.0 (0.60% >= 0.5% default).
        #    Risk qty = floor(1000 / 27) = 37 (Rs 1,66,204); capped at floor(100000 / 4492) = 22.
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
        baseline = {"orh": 4490.0, "orl": 4450.0, "pdh": 4491.9, "pdl": 4440.0, "rvol_baseline_volume": 1000.0}
        idx = {"ltp": 24100.0, "previous_close": 24000.0}
        sec = {"ltp": 39100.0, "previous_close": 39000.0}
        fut = {"ltp": 4510.0, "previous_close": 4490.0, "oi": 55000, "previous_oi": 50000}

        wide_candle = Candle(
            instrument_key=inst.instrument_key,
            timestamp=datetime(2026, 12, 21, 9, 45, tzinfo=IST),
            interval="15m",
            open=4490.0,
            high=4508.0,
            low=4465.1,
            close=4505.0,
            volume=2000,
            vwap=4480.0,
        )
        sig = await scanner.evaluate_completed_candle(inst, wide_candle, baseline, idx, sec, fut)
        assert sig is not None
        assert sig.entry_price == pytest.approx(4492.0)
        assert sig.stop_loss == pytest.approx(4465.0)
        assert sig.suggested_qty == 22
        assert sig.suggested_qty * sig.entry_price <= 100_000.0

        # 2. Entry price above max_notional -> qty floors to 0 -> skipped.
        tiny_cap_settings = _settings(INTRADAY_MAX_POSITION_VALUE_INR="4000")
        tiny_scanner = IntradayScanner(
            tiny_cap_settings,
            repo,
            PortfolioRiskManager(repo, tiny_cap_settings, trading_day_provider=lambda: trading_day),
        )
        assert (
            await tiny_scanner.evaluate_completed_candle(
                _instrument("COSTLY"),
                wide_candle,
                baseline,
                idx,
                sec,
                fut,
            )
            is None
        )

        # 3. Tight stop (0.365% < 0.5% default) -> skipped with reason 'stop_too_tight'.
        tight_candle = Candle(
            instrument_key="NSE_EQ|TIGHTCO",
            timestamp=datetime(2026, 12, 21, 9, 45, tzinfo=IST),
            interval="15m",
            open=4490.0,
            high=4505.0,
            low=4475.7,
            close=4502.0,
            volume=2000,
            vwap=4480.0,
        )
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
                tight_inst, tight_candle, baseline, idx, sec, fut, on_skip=skip_reasons.append
            )
            is None
        )
        assert skip_reasons == ["stop_too_tight"]

        # 4. Exact boundary (stop distance == 0.50%) passes.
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
        boundary_baseline = {"orh": 199.0, "orl": 195.0, "pdh": 199.95, "pdl": 194.0, "rvol_baseline_volume": 1000.0}
        boundary_candle = Candle(
            instrument_key=boundary_inst.instrument_key,
            timestamp=datetime(2026, 12, 21, 9, 45, tzinfo=IST),
            interval="15m",
            open=200.0,
            high=201.5,
            low=199.05,  # stop = floor(199.05 - 0.05) = 199.00; entry = 200.00 -> exactly 0.50%
            close=201.0,
            volume=2000,
            vwap=199.5,
        )
        boundary_skips: list[str] = []
        boundary_sig = await scanner.evaluate_completed_candle(
            boundary_inst,
            boundary_candle,
            boundary_baseline,
            idx,
            sec,
            fut,
            on_skip=boundary_skips.append,
        )
        assert boundary_sig is not None
        assert boundary_sig.entry_price == pytest.approx(200.0)
        assert boundary_sig.stop_loss == pytest.approx(199.0)
        assert boundary_skips == []
    finally:
        await db.close()
