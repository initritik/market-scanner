"""Unit and integration tests for SwingScanner."""

from __future__ import annotations

from datetime import date, datetime, timedelta
from pathlib import Path

import pandas as pd
import pytest

from common.clock import IST
from common.errors import DataValidationError
from common.models import Candle, Direction, Instrument, SignalStatus
from config import Settings, load_settings
from indicators.technicals import calculate_atr
from risk.portfolio import PortfolioRiskManager
from scanners.swing import SwingScanner
from storage.db import Database
from storage.repositories import ScannerRepository


def _settings(**overrides: str) -> Settings:
    env = {
        "UPSTOX_ACCESS_TOKEN": "tok",
        "UPSTOX_TOKEN_EXPIRES_AT": "2027-01-15T03:30:00+05:30",
        "TELEGRAM_BOT_TOKEN": "123456:ABCDEFGHijklmnopqrstuvwxyz12345",
        "TELEGRAM_CHAT_ID": "999999",
        "SWING_RISK_INR": "2500",
        "SWING_MAX_POSITION_VALUE_INR": "100000",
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


def _bullish_swing_candles(key: str, count: int = 220) -> list[Candle]:
    """Construct a steady uptrend with small pullbacks so RSI14 sits in [55, 72] and breaks 20d high."""
    start = datetime(2026, 1, 1, 15, 30, tzinfo=IST)
    candles: list[Candle] = []
    price = 100.0
    for i in range(count):
        if i == count - 1:
            # Final breakout bar: clear 20-day high with strong institutional volume (> 1.5x avg)
            price += 2.5
            vol = 5000
        elif i % 3 == 0:
            price -= 1.2
            vol = 1000
        else:
            price += 1.0
            vol = 1000
        price = round(price, 2)
        open_p = round(price - 0.3, 2)
        high_p = round(price + 1.0, 2)
        low_p = round(open_p - 1.0, 2)
        candles.append(
            Candle(
                instrument_key=key,
                timestamp=start + timedelta(days=i),
                interval="1d",
                open=open_p,
                high=high_p,
                low=low_p,
                close=price,
                volume=vol,
            )
        )
    return candles


def _bearish_swing_candles(key: str, count: int = 220) -> list[Candle]:
    """Construct a steady downtrend with small bounces so RSI14 sits in [28, 45] and breaks 20d low."""
    start = datetime(2026, 1, 1, 15, 30, tzinfo=IST)
    candles: list[Candle] = []
    price = 500.0
    for i in range(count):
        if i == count - 1:
            price -= 8.0
            vol = 5000
        elif i % 3 == 0:
            price += 1.0
            vol = 1000
        else:
            price -= 1.2
            vol = 1000
        open_p = price + 0.3
        high_p = open_p + 1.0
        low_p = price - 1.0
        candles.append(
            Candle(
                instrument_key=key,
                timestamp=start + timedelta(days=i),
                interval="1d",
                open=open_p,
                high=high_p,
                low=low_p,
                close=price,
                volume=vol,
            )
        )
    return candles


def _flat_candles(key: str, price: float, count: int = 220) -> list[Candle]:
    start = datetime(2026, 1, 1, 15, 30, tzinfo=IST)
    return [
        Candle(
            instrument_key=key,
            timestamp=start + timedelta(days=i),
            interval="1d",
            open=price,
            high=price + 1.0,
            low=price - 1.0,
            close=price,
            volume=10_000,
        )
        for i in range(count)
    ]


@pytest.mark.asyncio
async def test_bullish_swing_signal_atr_sizing_and_metadata(tmp_path: Path) -> None:
    db = Database(tmp_path / "swing_bull.db")
    await db.initialize()
    repo = ScannerRepository(db)
    settings = _settings()
    risk_mgr = PortfolioRiskManager(repo, settings, trading_day_provider=lambda: date(2026, 8, 8))
    scanner = SwingScanner(settings, repo, risk_mgr, atr_multiplier=1.5)
    try:
        inst = _instrument("HDFCBANK")
        stock = _bullish_swing_candles(inst.instrument_key, 220)
        nifty = _flat_candles("NSE_INDEX|Nifty 50", 24000.0, 220)
        sector = _flat_candles("NSE_INDEX|Nifty Bank", 52000.0, 220)

        sig = await scanner.evaluate_symbol(inst, stock, nifty, sector)
        assert sig is not None
        assert sig.direction == Direction.BULLISH
        assert sig.score >= 4
        assert sig.metadata["scores"] == {
            "primary_trend": 1,
            "multi_week_structure": 1,
            "institutional_volume": 1,
            "momentum": 1,
            "relative_strength": 1,
        }
        assert sig.metadata["setup_type"] == "20D_BREAKOUT"
        assert sig.metadata["product"] == "CNC"
        assert sig.metadata["gtt_oco"]["manual_execution_required"] is True

        # Verify exact ATR14 and target calculations
        atr14 = float(
            calculate_atr(
                pd.Series([b.high for b in stock]),
                pd.Series([b.low for b in stock]),
                pd.Series([b.close for b in stock]),
                14,
            ).iloc[-1]
        )
        assert sig.metadata["atr14"] == pytest.approx(atr14)
        assert sig.entry_price == pytest.approx(round(stock[-1].high + 0.05, 2), abs=0.05)
        risk_r = sig.entry_price - sig.stop_loss
        assert sig.target_1 == pytest.approx(sig.entry_price + 2.0 * risk_r)
        assert sig.target_2 == pytest.approx(sig.entry_price + 3.0 * risk_r)
        assert sig.suggested_qty * sig.entry_price <= 100_000.0
        assert sig.suggested_qty <= int(2500.0 // risk_r)
        assert sig.metadata["entry_range"]["low"] < sig.entry_price < sig.metadata["entry_range"]["high"]

        # Missing sector data must return None
        assert await scanner.evaluate_symbol(_instrument("TCS"), stock, nifty, None) is None

        # Invalid ATR multiplier rejected
        with pytest.raises(DataValidationError):
            SwingScanner(settings, repo, risk_mgr, atr_multiplier=1.2)
        with pytest.raises(DataValidationError):
            SwingScanner(settings, repo, risk_mgr, atr_multiplier=2.5)
    finally:
        await db.close()


@pytest.mark.asyncio
async def test_bearish_swing_requires_fno_eligibility_and_scan_all(tmp_path: Path) -> None:
    db = Database(tmp_path / "swing_bear.db")
    await db.initialize()
    repo = ScannerRepository(db)
    settings = _settings()
    risk_mgr = PortfolioRiskManager(repo, settings, trading_day_provider=lambda: date(2026, 8, 8))
    try:
        inst = _instrument("WEAKCO")
        stock = _bearish_swing_candles(inst.instrument_key, 220)
        nifty = _flat_candles("NSE_INDEX|Nifty 50", 24000.0, 220)
        sector = _flat_candles("NSE_INDEX|Nifty Bank", 52000.0, 220)

        # Not F&O-eligible -> bearish shortlist rejected
        cash_only_scanner = SwingScanner(settings, repo, risk_mgr, fno_eligible_symbols=set())
        assert await cash_only_scanner.evaluate_symbol(inst, stock, nifty, sector) is None

        # F&O-eligible -> bearish NRML futures shortlist accepted via scan_all
        async def fetch_daily(i: Instrument) -> list[Candle]:
            return stock

        async def fetch_nifty() -> list[Candle]:
            return nifty

        async def fetch_sector(key: str) -> list[Candle]:
            return sector

        fno_scanner = SwingScanner(
            settings,
            repo,
            risk_mgr,
            daily_candles_fetcher=fetch_daily,
            nifty_candles_fetcher=fetch_nifty,
            sector_candles_fetcher=fetch_sector,
            fno_eligible_symbols={"WEAKCO"},
        )
        found = await fno_scanner.scan_all([inst])
        assert len(found) == 1
        sig = found[0]
        assert sig.direction == Direction.BEARISH
        assert sig.score <= -4
        assert sig.metadata["product"] == "NRML"
        assert "FUTURES SELL" in sig.metadata["instructions"]
        risk_r = sig.stop_loss - sig.entry_price
        assert sig.target_1 == pytest.approx(sig.entry_price - 2.0 * risk_r)
        assert sig.target_2 == pytest.approx(sig.entry_price - 3.0 * risk_r)
    finally:
        await db.close()


@pytest.mark.asyncio
async def test_morning_gap_invalidation_and_incomplete_bar_exclusion(tmp_path: Path) -> None:
    db = Database(tmp_path / "swing_gap.db")
    await db.initialize()
    repo = ScannerRepository(db)
    settings = _settings()
    risk_mgr = PortfolioRiskManager(repo, settings, trading_day_provider=lambda: date(2026, 8, 8))
    scanner = SwingScanner(settings, repo, risk_mgr, exclude_incomplete_last=True)
    try:
        inst = _instrument("GAPTEST")
        stock = _bullish_swing_candles(inst.instrument_key, 220)
        # Append an incomplete dummy bar that must be excluded
        stock.append(
            Candle(
                instrument_key=inst.instrument_key,
                timestamp=stock[-1].timestamp + timedelta(days=1),
                interval="1d",
                open=999.0,
                high=1000.0,
                low=990.0,
                close=995.0,
                volume=100,
            )
        )
        nifty = _flat_candles("NSE_INDEX|Nifty 50", 24000.0, 221)
        sector = _flat_candles("NSE_INDEX|Nifty Bank", 52000.0, 221)

        sig = await scanner.evaluate_symbol(inst, stock, nifty, sector)
        assert sig is not None
        assert sig.entry_price < 500.0  # proved incomplete 995 bar was excluded

        # Valid opening price (1% gap up <= 2%)
        ok = await scanner.validate_morning_gap(sig, sig.entry_price * 1.01)
        assert ok["valid"] is True

        # Gap-up > 2% -> GAP_INVALIDATED in DB
        gap_bad = await scanner.validate_morning_gap(sig, sig.entry_price * 1.03)
        assert gap_bad["valid"] is False
        assert gap_bad["status"] == SignalStatus.GAP_INVALIDATED.value
        assert gap_bad["reason"] == "gap_up_exceeded"

        stored = await repo.get_signals(sig.trading_day, section="SWING")
        assert stored[0].status == SignalStatus.GAP_INVALIDATED

        # Open below stop-loss also invalidates
        sl_bad = await scanner.validate_morning_gap(sig, sig.stop_loss - 1.0)
        assert sl_bad["valid"] is False
        assert sl_bad["reason"] == "opened_below_stop_loss"
    finally:
        await db.close()
