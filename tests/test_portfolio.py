"""Async tests for PortfolioRiskManager using temporary SQLite databases."""

from __future__ import annotations

from datetime import date, datetime
from pathlib import Path

import pytest

from common.clock import IST
from common.models import (
    ActiveTrade,
    Direction,
    OptionLeg,
    Section,
    Signal,
    TradeAction,
    TradeStatus,
)
from config import Settings, load_settings
from risk.portfolio import PortfolioRiskManager
from storage.db import Database
from storage.repositories import ScannerRepository


def _settings(**overrides: str) -> Settings:
    env = {
        "UPSTOX_ACCESS_TOKEN": "tok",
        "UPSTOX_TOKEN_EXPIRES_AT": "2027-01-15T03:30:00+05:30",
        "TELEGRAM_BOT_TOKEN": "123456:ABCDEFGHijklmnopqrstuvwxyz12345",
        "TELEGRAM_CHAT_ID": "999999",
        "DAILY_MAX_LOSS_INR": "3000",
        "FNO_MAX_LOT_RISK_INR": "2000",
        "MAX_POSITIONS_PER_SECTOR": "2",
    }
    env.update(overrides)
    return load_settings(env)


@pytest.mark.asyncio
async def test_sector_concentration_warns_without_rejecting(tmp_path: Path) -> None:
    db = Database(tmp_path / "sector.db")
    await db.initialize()
    repo = ScannerRepository(db)
    manager = PortfolioRiskManager(repo, _settings())
    try:
        assert (await manager.check_sector_concentration("Banking"))["warning"] is False

        for idx in (1, 2):
            await repo.create_active_trade(
                ActiveTrade(
                    id=f"trd-{idx}",
                    signal_id=None,
                    section=Section.INTRADAY,
                    symbol=f"BANK{idx}",
                    instrument_key=f"NSE_EQ|BANK{idx}",
                    direction=Direction.BULLISH,
                    product="MIS",
                    entry_price=100.0,
                    quantity=10,
                    sector="Banking",
                    stop_loss=95.0,
                )
            )

        check = await manager.check_sector_concentration("Banking")
        assert check["active_count"] == 2
        assert check["warning"] is True
        assert check["allowed"] is True
        assert check["message"] is not None
    finally:
        await db.close()


@pytest.mark.asyncio
async def test_equity_and_multileg_fno_pnl_and_actions(tmp_path: Path) -> None:
    db = Database(tmp_path / "actions.db")
    await db.initialize()
    repo = ScannerRepository(db)
    manager = PortfolioRiskManager(repo, _settings())
    try:
        # Equity bullish trade: entry 100, SL 95 (1R = 5), qty 100
        await repo.create_active_trade(
            ActiveTrade(
                id="eq-1",
                signal_id=None,
                section=Section.INTRADAY,
                symbol="TESTEQ",
                instrument_key="NSE_EQ|TESTEQ",
                direction=Direction.BULLISH,
                product="MIS",
                entry_price=100.0,
                quantity=100,
                sector="IT",
                stop_loss=95.0,
            )
        )

        # Multi-leg F&O bull call spread (lot 50)
        long_leg = OptionLeg(
            instrument_key="NSE_FO|CE_24000",
            trading_symbol="NIFTY26DEC24000CE",
            expiry_date=date(2026, 12, 31),
            strike_price=24000.0,
            option_type="CE",
            side="BUY",
            lot_size=50,
            quantity=50,
            entry_price=120.0,
        )
        short_leg = OptionLeg(
            instrument_key="NSE_FO|CE_24200",
            trading_symbol="NIFTY26DEC24200CE",
            expiry_date=date(2026, 12, 31),
            strike_price=24200.0,
            option_type="CE",
            side="SELL",
            lot_size=50,
            quantity=50,
            entry_price=60.0,
        )
        await repo.create_active_trade(
            ActiveTrade(
                id="fno-1",
                signal_id=None,
                section=Section.FNO,
                symbol="NIFTY",
                instrument_key="NSE_INDEX|Nifty 50",
                direction=Direction.BULLISH,
                product="NRML",
                entry_price=60.0,
                quantity=50,
                sector="INDEX",
                legs=(long_leg, short_leg),
            )
        )

        # Equity hits +1R (105.0 -> +500 PnL); F&O spread drops to -2500 (breaches 2000 limit)
        actions = await manager.evaluate_trade_actions(
            {
                "NSE_EQ|TESTEQ": 105.0,
                "NSE_FO|CE_24000": 70.0,   # (70 - 120) * 50 = -2500
                "NSE_FO|CE_24200": 60.0,   # (60 - 60) * 50 = 0 -> basket = -2500
            }
        )
        by_id = {a["trade_id"]: a for a in actions}
        assert by_id["eq-1"]["action"] == TradeAction.TRAIL_SL_TO_COST.value
        assert by_id["eq-1"]["live_pnl"] == pytest.approx(500.0)
        assert by_id["eq-1"]["manual_execution_required"] is True

        assert by_id["fno-1"]["action"] == TradeAction.EXIT_NOW.value
        assert by_id["fno-1"]["live_pnl"] == pytest.approx(-2500.0)
        assert by_id["fno-1"]["manual_execution_required"] is True

        assert await manager.calculate_open_pnl() == pytest.approx(-2000.0)

        # Equity hits SL (94.0 -> EXIT_NOW)
        sl_actions = await manager.evaluate_trade_actions({"NSE_EQ|TESTEQ": 94.0})
        sl_by_id = {a["trade_id"]: a for a in sl_actions}
        assert sl_by_id["eq-1"]["action"] == TradeAction.EXIT_NOW.value
    finally:
        await db.close()


@pytest.mark.asyncio
async def test_daily_loss_lock_combines_realized_and_unrealized_pnl(tmp_path: Path) -> None:
    db = Database(tmp_path / "lock.db")
    await db.initialize()
    repo = ScannerRepository(db)
    trading_day = date(2026, 12, 21)
    manager = PortfolioRiskManager(
        repo,
        _settings(DAILY_MAX_LOSS_INR="3000"),
        trading_day_provider=lambda: trading_day,
    )
    try:
        # Closed trade today with realized loss -1800
        sig = Signal(
            id="sig-closed",
            timestamp=datetime(2026, 12, 21, 9, 30, tzinfo=IST),
            trading_day=trading_day,
            section=Section.INTRADAY,
            symbol="ABC",
            instrument_key="NSE_EQ|ABC",
            direction=Direction.BULLISH,
            timeframe="5m",
            score=4,
            entry_price=100.0,
            stop_loss=95.0,
        )
        await repo.insert_signal_if_new(sig)
        closed_rowid = await repo.create_active_trade(
            ActiveTrade(
                id="trd-closed",
                signal_id=sig.id,
                section=Section.INTRADAY,
                symbol="ABC",
                instrument_key="NSE_EQ|ABC",
                direction=Direction.BULLISH,
                product="MIS",
                entry_price=100.0,
                quantity=100,
                sector="IT",
                stop_loss=95.0,
            )
        )
        await repo.update_trade(
            closed_rowid,
            {
                "status": TradeStatus.CLOSED,
                "realized_pnl": -1800.0,
                "exit_price": 82.0,
                "closed_at": datetime(2026, 12, 21, 10, 0, tzinfo=IST),
            },
        )

        # Open trade with unrealized loss -1000 -> total -2800 (not yet locked)
        open_rowid = await repo.create_active_trade(
            ActiveTrade(
                id="trd-open",
                signal_id=None,
                section=Section.INTRADAY,
                symbol="XYZ",
                instrument_key="NSE_EQ|XYZ",
                direction=Direction.BULLISH,
                product="MIS",
                entry_price=200.0,
                quantity=100,
                sector="Auto",
                stop_loss=180.0,
            )
        )
        await repo.update_trade_pnl(open_rowid, -1000.0)
        assert await manager.is_daily_loss_locked() is False
        assert await manager.should_suppress_signal(Section.INTRADAY) is False

        # Open unrealized worsens to -1300 -> total -3100 <= -3000 -> LOCKED
        await repo.update_trade_pnl(open_rowid, -1300.0)
        assert await manager.is_daily_loss_locked() is True
        assert await manager.should_suppress_signal(Section.INTRADAY) is True
        assert await manager.should_suppress_signal(Section.FNO) is True
        assert await manager.should_suppress_signal(Section.SWING) is False

        # Lock persists in daily_controls
        control = await repo.get_daily_control(trading_day)
        assert control["daily_loss_locked"] is True
    finally:
        await db.close()
