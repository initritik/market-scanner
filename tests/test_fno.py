"""Comprehensive unit and integration tests for FNOScanner."""

from __future__ import annotations

import math
from datetime import date, datetime
from pathlib import Path
from typing import Any

import pytest

from common.clock import IST
from common.errors import DataValidationError
from common.models import Direction, Instrument
from config import Settings, load_settings
from risk.portfolio import PortfolioRiskManager
from scanners.fno import (
    REGIME_BREAKOUT,
    REGIME_HEDGING,
    REGIME_HIGH_IV,
    REGIME_NONE,
    REGIME_RANGE_EXPIRY,
    FNOScanner,
    calculate_rollover_percent,
)
from storage.db import Database
from storage.repositories import ScannerRepository


def _settings(**overrides: str) -> Settings:
    env = {
        "UPSTOX_ACCESS_TOKEN": "tok",
        "UPSTOX_TOKEN_EXPIRES_AT": "2027-01-15T03:30:00+05:30",
        "TELEGRAM_BOT_TOKEN": "123456:ABCDEFGHijklmnopqrstuvwxyz12345",
        "TELEGRAM_CHAT_ID": "999999",
        "FNO_MAX_LOT_RISK_INR": "5000",
        "FNO_POLL_INTERVAL_SECONDS": "300",
    }
    env.update(overrides)
    return load_settings(env)


def _opt(
    key: str,
    symbol: str,
    expiry: str,
    strike: float,
    opt_type: str,
    ltp: float,
    delta: float,
    *,
    iv: float = 14.0,
    oi: int = 100_000,
    prev_oi: int = 90_000,
    volume: int = 1000,
    bid: float | None = None,
    ask: float | None = None,
    lot_size: int = 50,
) -> dict[str, Any]:
    b = round(ltp - 0.1, 2) if bid is None else bid
    a = round(ltp + 0.1, 2) if ask is None else ask
    return {
        "instrument_key": key,
        "trading_symbol": symbol,
        "expiry": expiry,
        "strike_price": strike,
        "instrument_type": opt_type,
        "lot_size": lot_size,
        "market_data": {
            "ltp": ltp,
            "volume": volume,
            "oi": oi,
            "prev_oi": prev_oi,
            "bid_price": b,
            "ask_price": a,
        },
        "option_greeks": {
            "iv": iv,
            "delta": delta,
            "theta": -5.0,
            "gamma": 0.001,
            "vega": 8.0,
        },
    }


def _rich_chain(expiry: str = "2026-12-31") -> list[dict[str, Any]]:
    return [
        # Puts
        _opt("NSE_FO|P23500", "NIFTY23500PE", expiry, 23500.0, "PE", 15.0, -0.08, oi=200_000, bid=14.95, ask=15.05),
        _opt("NSE_FO|P23700", "NIFTY23700PE", expiry, 23700.0, "PE", 35.0, -0.20, oi=500_000),
        _opt("NSE_FO|P23800", "NIFTY23800PE", expiry, 23800.0, "PE", 55.0, -0.27, oi=300_000),
        _opt("NSE_FO|P24100", "NIFTY24100PE", expiry, 24100.0, "PE", 140.0, -0.60, oi=200_000),
        # Calls
        _opt("NSE_FO|C23900", "NIFTY23900CE", expiry, 23900.0, "CE", 150.0, 0.60, oi=200_000),
        _opt("NSE_FO|C24200", "NIFTY24200CE", expiry, 24200.0, "CE", 50.0, 0.27, oi=300_000),
        _opt("NSE_FO|C24300", "NIFTY24300CE", expiry, 24300.0, "CE", 30.0, 0.20, oi=500_000),
        _opt("NSE_FO|C24500", "NIFTY24500CE", expiry, 24500.0, "CE", 12.0, 0.08, oi=200_000, bid=11.95, ask=12.05),
    ]


def _nifty_index() -> Instrument:
    return Instrument(
        instrument_key="NSE_INDEX|Nifty 50",
        segment="NSE_INDEX",
        instrument_type="INDEX",
        exchange="NSE",
        trading_symbol="NIFTY",
        name="Nifty 50",
        lot_size=50,
    )


def _stock_inst(symbol: str = "HDFCBANK") -> Instrument:
    return Instrument(
        instrument_key=f"NSE_EQ|{symbol}",
        segment="NSE_EQ",
        instrument_type="EQ",
        exchange="NSE",
        trading_symbol=symbol,
        name=symbol,
        lot_size=50,
    )


@pytest.mark.asyncio
async def test_pcr_oi_walls_iv_rank_and_liquidity_filters(tmp_path: Path) -> None:
    db = Database(tmp_path / "fno_helpers.db")
    await db.initialize()
    repo = ScannerRepository(db)
    settings = _settings()
    scanner = FNOScanner(settings, repo, PortfolioRiskManager(repo, settings))
    try:
        # Poll interval bounds
        with pytest.raises(DataValidationError):
            FNOScanner(_settings(FNO_POLL_INTERVAL_SECONDS="120"), repo, PortfolioRiskManager(repo, settings))

        chain = _rich_chain()
        assert scanner.calculate_pcr(chain) == pytest.approx(1.0)
        assert math.isnan(scanner.calculate_pcr([c for c in chain if c["instrument_type"] == "PE"]))

        walls = scanner.calculate_oi_walls(chain)
        assert walls["max_call_oi_strike"] == 24300.0
        assert walls["max_put_oi_strike"] == 23700.0

        # IV Rank requires >= 20 observations
        assert scanner.calculate_iv_rank(18.0, [15.0] * 19) is None
        history = [10.0 + i for i in range(20)]  # min=10, max=29
        assert scanner.calculate_iv_rank(19.5, history) == pytest.approx(50.0)
        assert scanner.calculate_iv_rank(20.0, [15.0] * 25) is None  # flat range

        # Hard liquidity filter
        good = _opt("K1", "S1", "2026-12-31", 24000, "CE", 100.0, 0.50, bid=99.5, ask=100.5, volume=500)
        assert scanner.validate_option_liquidity(good) is True
        assert scanner.validate_option_liquidity(_opt("K", "S", "2026-12-31", 24000, "CE", 0.0, 0.5)) is False
        assert scanner.validate_option_liquidity(_opt("K", "S", "2026-12-31", 24000, "CE", 100.0, 0.5, bid=0.0)) is False
        assert scanner.validate_option_liquidity(_opt("K", "S", "2026-12-31", 24000, "CE", 100.0, 0.5, ask=0.0)) is False
        assert scanner.validate_option_liquidity(_opt("K", "S", "2026-12-31", 24000, "CE", 100.0, 0.5, bid=101.0, ask=100.0)) is False
        # Spread/LTP = 2/100 = 0.02 > 0.015
        assert scanner.validate_option_liquidity(_opt("K", "S", "2026-12-31", 24000, "CE", 100.0, 0.5, bid=99.0, ask=101.0)) is False
        # Volume < 500
        assert scanner.validate_option_liquidity(_opt("K", "S", "2026-12-31", 24000, "CE", 100.0, 0.5, volume=499)) is False
        # Missing Greeks
        no_greeks = {**good, "option_greeks": {"iv": 14.0, "delta": None}}
        assert scanner.validate_option_liquidity(no_greeks) is False
    finally:
        await db.close()


@pytest.mark.asyncio
async def test_all_four_regimes_buy_first_sequencing_and_rollover_guard(tmp_path: Path) -> None:
    db = Database(tmp_path / "fno_regimes.db")
    await db.initialize()
    repo = ScannerRepository(db)
    settings = _settings()
    scanner = FNOScanner(settings, repo, PortfolioRiskManager(repo, settings))
    chain = _rich_chain()
    try:
        # Regime 1: Strong directional breakout (bull call debit spread)
        r1 = scanner.classify_regime(
            {"futures_oi_change": 5000, "level_breakout": True, "pcr": 1.35, "india_vix": 12.0}
        )
        assert r1 == REGIME_BREAKOUT
        s1 = scanner.select_strategy(r1, {"pcr": 1.35, "use_debit_spread": True})
        assert s1 is not None and s1["name"] == "BULL_CALL_SPREAD"
        legs1 = scanner.build_option_legs(s1, chain, lot_size=50)
        assert [l["side"] for l in legs1] == ["BUY", "SELL"]
        assert legs1[0]["delta"] == pytest.approx(0.60)
        assert legs1[0]["execution_order"] == 1 and legs1[1]["execution_order"] == 2

        # Regime 2: High IV (India VIX > 15 works independently without IV Rank)
        r2 = scanner.classify_regime({"india_vix": 17.5, "iv_rank": None, "oi_writing_evidence": True, "pcr": 1.1})
        assert r2 == REGIME_HIGH_IV
        s2 = scanner.select_strategy(r2, {"pcr": 1.1})
        assert s2 is not None and s2["name"] == "BULL_PUT_CREDIT_SPREAD"
        legs2 = scanner.build_option_legs(s2, chain, lot_size=50)
        assert [l["side"] for l in legs2] == ["BUY", "SELL"]

        # Regime 3: Range-bound / actual expiry day Iron Condor (4 legs, BUY wings first)
        r3 = scanner.classify_regime(
            {
                "is_expiry_day": True,
                "spot": 24000.0,
                "max_put_oi_strike": 23700.0,
                "max_call_oi_strike": 24300.0,
                "pcr": 1.0,
                "india_vix": 12.0,
            }
        )
        assert r3 == REGIME_RANGE_EXPIRY
        s3 = scanner.select_strategy(r3, {"pcr": 1.0})
        assert s3 is not None and s3["name"] == "IRON_CONDOR"
        legs3 = scanner.build_option_legs(s3, chain, lot_size=50)
        assert len(legs3) == 4
        assert [l["side"] for l in legs3] == ["BUY", "BUY", "SELL", "SELL"]
        assert len({l["expiry"] for l in legs3}) == 1

        # Regime 4: Unavailable rollover history (< 3 months) stays disabled
        assert (
            scanner.classify_regime(
                {
                    "multi_session_buildup": True,
                    "front_month_oi": 4000,
                    "next_month_oi": 6000,
                    "preceding_rollovers": [45.0, 50.0],
                }
            )
            == REGIME_NONE
        )

        # Regime 4: With 3 preceding rollovers and current 60% > avg(45, 50, 55)=50%
        assert calculate_rollover_percent(4000, 6000) == pytest.approx(60.0)
        r4 = scanner.classify_regime(
            {
                "multi_session_buildup": True,
                "front_month_oi": 4000,
                "next_month_oi": 6000,
                "preceding_rollovers": [45.0, 50.0, 55.0],
            }
        )
        assert r4 == REGIME_HEDGING
        s4 = scanner.select_strategy(
            r4,
            {
                "preceding_rollovers": [45.0, 50.0, 55.0],
                "futures_price_change": 50.0,
                "futures_instrument_key": "NSE_FO|NIFTY_FUT",
                "futures_symbol": "NIFTY26DECFUT",
                "futures_ltp": 24050.0,
                "expiry": "2026-12-31",
            },
        )
        assert s4 is not None and s4["name"] == "PROTECTIVE_PUT_FUTURES"
        legs4 = scanner.build_option_legs(s4, chain, lot_size=50)
        assert [l["side"] for l in legs4] == ["BUY", "BUY"]
        assert {l["instrument_type"] for l in legs4} == {"FUT", "PE"}
    finally:
        await db.close()


@pytest.mark.asyncio
async def test_scan_underlying_ban_isolation_and_sizing(tmp_path: Path) -> None:
    db = Database(tmp_path / "fno_scan.db")
    await db.initialize()
    repo = ScannerRepository(db)
    settings = _settings(FNO_MAX_LOT_RISK_INR="15000")
    trading_dt = datetime(2026, 12, 21, 10, 30, tzinfo=IST)
    expiry = date(2026, 12, 31)

    async def fake_vix() -> float:
        return 17.0  # High IV regime

    async def fake_chain(client, underlying_key: str, exp: str) -> list[dict[str, Any]]:
        return _rich_chain(exp)

    async def fake_contracts(client, underlying_key: str) -> list[dict[str, Any]]:
        return [{"expiry": expiry.isoformat()}]

    risk_mgr = PortfolioRiskManager(repo, settings, trading_day_provider=lambda: trading_dt.date())
    scanner = FNOScanner(
        settings,
        repo,
        risk_mgr,
        banned_symbols={"HDFCBANK"},
        india_vix_provider=fake_vix,
        futures_state_provider=lambda u: {"ltp": 24020.0, "spot": 24000.0, "oi": 100000, "previous_oi": 90000},
        market_context_provider=lambda u: {"spot": 24000.0, "oi_writing_evidence": True, "direction": Direction.BULLISH},
        option_contracts_fetcher=fake_contracts,
        option_chain_fetcher=fake_chain,
        clock=lambda: trading_dt,
    )
    try:
        # Stock ban blocks banned equity, does NOT block unrelated index
        assert await scanner.scan_underlying(_stock_inst("HDFCBANK"), expiry) is None

        signals = await scanner.poll_all([_stock_inst("HDFCBANK"), _nifty_index()])
        assert len(signals) == 1
        sig = signals[0]
        assert sig.symbol == "NIFTY"
        assert sig.entry_price == 24000.0
        assert sig.stop_loss is None
        assert sig.target_1 is None
        assert sig.target_2 is None
        assert sig.metadata["iv_rank"] is None  # only 1 snapshot saved (< 20)
        assert sig.metadata["strategy_name"] == "BULL_PUT_CREDIT_SPREAD"
        assert [l["side"] for l in sig.metadata["legs"]] == ["BUY", "SELL"]
        assert sig.metadata["suggested_lots"] >= 1
        assert sig.metadata["manual_execution_required"] is True

        # IV snapshot persisted in SQLite
        iv_hist = await repo.get_iv_history("NSE_INDEX|Nifty 50", expiry)
        assert len(iv_hist) == 1
    finally:
        await db.close()


@pytest.mark.asyncio
async def test_scan_underlying_uses_contracts_cache_lot_size_and_symbol_never_underlying_one(
    tmp_path: Path,
) -> None:
    """Mirror live Upstox /v2/option/chain omitting lot_size & trading_symbol with index lot_size=1."""
    db = Database(tmp_path / "fno_live_schema.db")
    await db.initialize()
    repo = ScannerRepository(db)
    settings = _settings(FNO_MAX_LOT_RISK_INR="2000")
    early_dt = datetime(2026, 12, 29, 9, 35, tzinfo=IST)
    trading_dt = datetime(2026, 12, 29, 10, 0, tzinfo=IST)
    expiry = date(2026, 12, 29)
    expiry_iso = expiry.isoformat()

    # Exact Nifty Bank / Nifty 50 shape from Upstox BOD: lot_size=1 on NSE_INDEX row.
    banknifty = Instrument(
        instrument_key="NSE_INDEX|Nifty Bank",
        segment="NSE_INDEX",
        instrument_type="INDEX",
        exchange="NSE",
        trading_symbol="BANKNIFTY",
        name="Nifty Bank",
        lot_size=1,
    )

    def _live_opt(key: str, strike: float, otype: str, bid: float, ask: float, delta: float) -> dict[str, Any]:
        return {
            "instrument_key": key,
            "trading_symbol": None,
            "expiry": expiry_iso,
            "strike_price": strike,
            "instrument_type": otype,
            "lot_size": None,
            "market_data": {
                "ltp": round((bid + ask) / 2.0, 2),
                "volume": 100_000,
                "oi": 1_000_000,
                "prev_oi": 900_000,
                "bid_price": bid,
                "ask_price": ask,
            },
            "option_greeks": {"iv": 26.0, "delta": delta, "theta": -1.0, "gamma": 0.001, "vega": 2.0},
        }

    # Exact Dec 29 BANKNIFTY chain: credit=63.10 / 300 = 21.0% (< 25% min credit/width).
    low_credit_chain = [
        _live_opt("NSE_FO|59928", 62500.0, "PE", 15.50, 15.60, -0.07),
        _live_opt("NSE_FO|59934", 62800.0, "PE", 44.00, 44.15, -0.17),
        _live_opt("NSE_FO|59947", 63600.0, "CE", 50.35, 50.60, 0.20),
        _live_opt("NSE_FO|59953", 63900.0, "CE", 15.55, 15.65, 0.07),
    ]
    # Passing credit/width chain: credit = (52.00 + 58.00) - (15.60 + 15.65) = 78.75 / 300 = 26.25%.
    # Real max loss/lot = (300 - 78.75) * 30 = 6637.50.
    live_chain = [
        _live_opt("NSE_FO|59928", 62500.0, "PE", 15.50, 15.60, -0.07),
        _live_opt("NSE_FO|59934", 62800.0, "PE", 52.00, 52.15, -0.17),
        _live_opt("NSE_FO|59947", 63600.0, "CE", 58.00, 58.25, 0.20),
        _live_opt("NSE_FO|59953", 63900.0, "CE", 15.55, 15.65, 0.07),
    ]
    contracts_with_real_lot = [
        {"instrument_key": "NSE_FO|59928", "trading_symbol": "BANKNIFTY 62500 PE 29 DEC 26", "expiry": expiry_iso, "instrument_type": "PE", "lot_size": 30},
        {"instrument_key": "NSE_FO|59934", "trading_symbol": "BANKNIFTY 62800 PE 29 DEC 26", "expiry": expiry_iso, "instrument_type": "PE", "lot_size": 30},
        {"instrument_key": "NSE_FO|59947", "trading_symbol": "BANKNIFTY 63600 CE 29 DEC 26", "expiry": expiry_iso, "instrument_type": "CE", "lot_size": 30},
        {"instrument_key": "NSE_FO|59953", "trading_symbol": "BANKNIFTY 63900 CE 29 DEC 26", "expiry": expiry_iso, "instrument_type": "CE", "lot_size": 30},
    ]

    async def fake_vix() -> float:
        return 13.09

    async def fake_chain(client, underlying_key: str, exp: str) -> list[dict[str, Any]]:
        return live_chain

    async def fake_low_credit_chain(client, underlying_key: str, exp: str) -> list[dict[str, Any]]:
        return low_credit_chain

    async def fake_contracts(client, underlying_key: str) -> list[dict[str, Any]]:
        return contracts_with_real_lot

    risk_mgr = PortfolioRiskManager(repo, settings, trading_day_provider=lambda: trading_dt.date())
    scanner = FNOScanner(
        settings,
        repo,
        risk_mgr,
        india_vix_provider=fake_vix,
        futures_state_provider=lambda u: {"ltp": 63260.0, "spot": 63247.85, "oi": 100000, "previous_oi": 90000},
        market_context_provider=lambda u: {"spot": 63247.85},
        option_contracts_fetcher=fake_contracts,
        option_chain_fetcher=fake_chain,
        clock=lambda: trading_dt,
    )
    try:
        # Before 09:45 stabilization -> blocked (regime_none).
        scanner_early = FNOScanner(
            settings,
            repo,
            risk_mgr,
            india_vix_provider=fake_vix,
            futures_state_provider=lambda u: {"ltp": 63260.0, "spot": 63247.85, "oi": 100000, "previous_oi": 90000},
            market_context_provider=lambda u: {"spot": 63247.85},
            option_contracts_fetcher=fake_contracts,
            option_chain_fetcher=fake_chain,
            clock=lambda: early_dt,
        )
        assert await scanner_early.poll_all([banknifty]) == []
        assert scanner_early.last_poll_summary["skipped_by_reason"].get("regime_none") == 1

        # Credit/width 21.0% (< 25%) -> blocked (ic_credit_ratio_too_low).
        scanner_low_cr = FNOScanner(
            _settings(FNO_MAX_LOT_RISK_INR="10000"),
            repo,
            PortfolioRiskManager(repo, _settings(FNO_MAX_LOT_RISK_INR="10000"), trading_day_provider=lambda: trading_dt.date()),
            india_vix_provider=fake_vix,
            futures_state_provider=lambda u: {"ltp": 63260.0, "spot": 63247.85, "oi": 100000, "previous_oi": 90000},
            market_context_provider=lambda u: {"spot": 63247.85},
            option_contracts_fetcher=fake_contracts,
            option_chain_fetcher=fake_low_credit_chain,
            clock=lambda: trading_dt,
        )
        assert await scanner_low_cr.poll_all([banknifty]) == []
        assert scanner_low_cr.last_poll_summary["skipped_by_reason"].get("ic_credit_ratio_too_low") == 1

        # Budget Rs 2,000 cannot cover real max loss Rs 6,637.50/lot -> MUST be skipped (zero_lots).
        sigs = await scanner.poll_all([banknifty])
        assert sigs == []
        assert scanner.last_poll_summary is not None
        assert scanner.last_poll_summary["skipped_by_reason"].get("zero_lots") == 1

        # With Rs 10,000 budget: real lot_size=30, max_loss_per_lot=6637.50, suggested_lots=1, real trading symbols!
        rich_settings = _settings(FNO_MAX_LOT_RISK_INR="10000")
        scanner_rich = FNOScanner(
            rich_settings,
            repo,
            PortfolioRiskManager(repo, rich_settings, trading_day_provider=lambda: trading_dt.date()),
            india_vix_provider=fake_vix,
            futures_state_provider=lambda u: {"ltp": 63260.0, "spot": 63247.85, "oi": 100000, "previous_oi": 90000},
            market_context_provider=lambda u: {"spot": 63247.85},
            option_contracts_fetcher=fake_contracts,
            option_chain_fetcher=fake_chain,
            clock=lambda: trading_dt,
        )
        sigs_rich = await scanner_rich.poll_all([banknifty])
        assert len(sigs_rich) == 1
        meta = sigs_rich[0].metadata
        assert meta["lot_size"] == 30
        assert meta["suggested_lots"] == 1
        assert meta["max_loss_per_lot"] == pytest.approx(6637.50, abs=0.01)
        assert meta["total_max_loss"] == pytest.approx(6637.50, abs=0.01)
        assert meta["credit_to_width_pct"] == pytest.approx(26.25, abs=0.01)
        assert meta["breakeven_low"] == pytest.approx(62721.25, abs=0.01)
        assert meta["breakeven_high"] == pytest.approx(63678.75, abs=0.01)
        assert "management_rule" in meta
        assert all(leg["lot_size"] == 30 and leg["quantity"] == 30 for leg in meta["legs"])
        assert all("BANKNIFTY" in leg["trading_symbol"] for leg in meta["legs"])

        # Missing lot_size in both chain and contracts cache -> fail closed (invalid_lot_size), never use 1.
        async def no_lot_contracts(client, underlying_key: str) -> list[dict[str, Any]]:
            return [{"instrument_key": "NSE_FO|59928", "expiry": expiry_iso}]

        scanner_missing = FNOScanner(
            rich_settings,
            repo,
            PortfolioRiskManager(repo, rich_settings, trading_day_provider=lambda: trading_dt.date()),
            india_vix_provider=fake_vix,
            futures_state_provider=lambda u: {"ltp": 63260.0, "spot": 63247.85, "oi": 100000, "previous_oi": 90000},
            market_context_provider=lambda u: {"spot": 63247.85},
            option_contracts_fetcher=no_lot_contracts,
            option_chain_fetcher=fake_chain,
            clock=lambda: trading_dt,
        )
        assert await scanner_missing.poll_all([banknifty]) == []
        assert scanner_missing.last_poll_summary["skipped_by_reason"].get("invalid_lot_size") == 1
    finally:
        await db.close()
