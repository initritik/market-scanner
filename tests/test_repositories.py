"""Tests for ScannerRepository using temporary SQLite databases."""

from __future__ import annotations

import dataclasses
import sqlite3
from datetime import date, datetime, timedelta
from pathlib import Path

import pytest

from common.clock import IST
from common.errors import DataValidationError
from common.models import (
    ActiveTrade,
    Direction,
    Instrument,
    OptionLeg,
    Section,
    Signal,
    SignalStatus,
    TradeStatus,
)
from storage.db import Database
from storage.repositories import ScannerRepository


@pytest.mark.asyncio
async def test_instruments_and_baselines(
    tmp_path: Path,
    sample_equity_instrument: Instrument,
    sample_future_instrument: Instrument,
) -> None:
    db = Database(tmp_path / "repo_inst.db")
    await db.initialize()
    repo = ScannerRepository(db)
    try:
        count = await repo.upsert_instruments([sample_equity_instrument, sample_future_instrument])
        assert count == 2

        fetched = await repo.get_instrument(sample_equity_instrument.instrument_key)
        assert fetched == sample_equity_instrument

        assert await repo.get_instrument("NSE_EQ|DOES_NOT_EXIST") is None
        assert len(await repo.get_active_instruments()) == 2
        assert len(await repo.get_active_instruments(segment="NSE_EQ")) == 1
        assert len(await repo.get_active_instruments(segment="NSE_FO")) == 1

        # Deactivate future via upsert
        inactive_fut = dataclasses.replace(sample_future_instrument, active=False)
        await repo.upsert_instruments([inactive_fut])
        assert len(await repo.get_active_instruments(segment="NSE_FO")) == 0

        # Daily baseline upsert & update
        trade_day = date(2026, 12, 21)
        await repo.upsert_daily_baseline(
            {
                "instrument_key": sample_equity_instrument.instrument_key,
                "trade_date": trade_day,
                "pdh": 105.0,
                "pdl": 99.0,
                "pdc": 102.0,
                "is_complete": True,
            }
        )
        baseline = await repo.get_daily_baseline(sample_equity_instrument.instrument_key, trade_day)
        assert baseline is not None
        assert baseline["pdh"] == 105.0
        assert baseline["is_complete"] is True

        await repo.upsert_daily_baseline(
            {
                "instrument_key": sample_equity_instrument.instrument_key,
                "trade_date": trade_day,
                "pdh": 106.5,
                "is_complete": True,
            }
        )
        updated = await repo.get_daily_baseline(sample_equity_instrument.instrument_key, trade_day)
        assert updated is not None and updated["pdh"] == 106.5

        with pytest.raises(DataValidationError, match="Unknown"):
            await repo.upsert_daily_baseline(
                {"instrument_key": "NSE_EQ|X", "trade_date": trade_day, "bad_col": 1}
            )
    finally:
        await db.close()


@pytest.mark.asyncio
async def test_signal_duplicate_prevention_and_history_preservation(
    tmp_path: Path,
    sample_signal: Signal,
) -> None:
    db = Database(tmp_path / "repo_sig.db")
    await db.initialize()
    repo = ScannerRepository(db)
    try:
        sig_with_key = dataclasses.replace(sample_signal, metadata={"alert_key": "intraday:TESTBANK:1"})
        inserted, created = await repo.insert_signal_if_new(sig_with_key)
        assert created is True and inserted == sig_with_key

        # Duplicate alert_key with a different signal id is skipped safely
        duplicate = dataclasses.replace(sig_with_key, id="sig-test-002")
        dup_result, dup_created = await repo.insert_signal_if_new(duplicate)
        assert dup_created is False and dup_result is None

        # Duplicate primary key with a different alert_key must NOT be swallowed
        pk_collision = dataclasses.replace(
            sample_signal,
            metadata={"alert_key": "different-alert-key"},
        )
        with pytest.raises(sqlite3.IntegrityError):
            await repo.insert_signal_if_new(pk_collision)

        # Updating status preserves the historical signal record
        await repo.update_signal_status(sig_with_key.id, SignalStatus.IGNORED.value)
        signals = await repo.get_signals(sig_with_key.trading_day, section="INTRADAY")
        assert len(signals) == 1
        assert signals[0].id == sig_with_key.id
        assert signals[0].status == SignalStatus.IGNORED
        assert signals[0].timestamp.tzinfo is not None
    finally:
        await db.close()


@pytest.mark.asyncio
async def test_create_active_trade_transaction_updates_signal_and_rolls_back(
    tmp_path: Path,
    sample_signal: Signal,
    sample_option_leg: OptionLeg,
) -> None:
    db = Database(tmp_path / "repo_trade.db")
    await db.initialize()
    repo = ScannerRepository(db)
    try:
        await repo.insert_signal_if_new(sample_signal)

        trade = ActiveTrade(
            id="trd-001",
            signal_id=sample_signal.id,
            section=Section.FNO,
            symbol="TESTBANK",
            instrument_key="NSE_FO|TEST_OPT_CE_100",
            direction=Direction.BULLISH,
            product="NRML",
            entry_price=4.5,
            quantity=500,
            sector="Banking",
            stop_loss=3.0,
            target_1=7.0,
            target_2=9.0,
            legs=(sample_option_leg,),
        )
        trade_id = await repo.create_active_trade(trade)
        assert isinstance(trade_id, int)

        # Source signal is atomically marked TAKEN and preserved
        signals = await repo.get_signals(sample_signal.trading_day)
        assert len(signals) == 1
        assert signals[0].status == SignalStatus.TAKEN

        open_trades = await repo.get_active_trades(section="FNO")
        assert len(open_trades) == 1
        assert open_trades[0].legs == (sample_option_leg,)
        assert await repo.get_sector_position_count("Banking") == 1

        # PnL update and arbitrary validated column update
        await repo.update_trade_pnl(trade_id, 375.5)
        updated_open = await repo.get_active_trades()
        assert updated_open[0].live_pnl == 375.5

        with pytest.raises(DataValidationError, match="Disallowed"):
            await repo.update_trade(trade_id, {"id": "hijacked"})

        closed_at = datetime(2026, 12, 21, 15, 15, tzinfo=IST)
        await repo.update_trade(
            trade_id,
            {
                "status": TradeStatus.CLOSED,
                "realized_pnl": 500.0,
                "exit_price": 5.5,
                "closed_at": closed_at,
            },
        )
        assert await repo.get_active_trades() == []
        assert await repo.get_sector_position_count("Banking") == 0

        # Transaction rollback: referencing a missing signal must leave no orphan trade
        bad_trade = dataclasses.replace(trade, id="trd-rollback", signal_id="non-existent-signal")
        with pytest.raises(sqlite3.IntegrityError):
            await repo.create_active_trade(bad_trade)
        assert await repo.get_active_trades() == []
    finally:
        await db.close()


@pytest.mark.asyncio
async def test_mute_daily_controls_iv_history_oi_and_jobs(tmp_path: Path) -> None:
    db = Database(tmp_path / "repo_ops.db")
    await db.initialize()
    repo = ScannerRepository(db)
    try:
        day = date(2026, 12, 21)
        expiry = date(2026, 12, 31)

        # Symbol mute persistence
        assert await repo.is_symbol_muted(day, "INTRADAY", "TESTBANK") is False
        await repo.mute_symbol(day, "INTRADAY", "testbank", "earnings")
        assert await repo.is_symbol_muted(day, "INTRADAY", "TESTBANK") is True
        assert await repo.is_symbol_muted(day, "SWING", "TESTBANK") is False

        # Daily controls partial updates preserve omitted fields
        defaults = await repo.get_daily_control(day)
        assert defaults["mute_all"] is False and defaults["daily_loss_locked"] is False
        await repo.set_daily_control(day, mute_all=True)
        await repo.set_daily_control(day, daily_loss_locked=True)
        controls = await repo.get_daily_control(day)
        assert controls["mute_all"] is True and controls["daily_loss_locked"] is True
        await repo.set_daily_control(day, mute_all=False)
        controls_after = await repo.get_daily_control(day)
        assert controls_after["mute_all"] is False and controls_after["daily_loss_locked"] is True

        # IV history chronological order & limit
        for offset, iv in enumerate((15.0, 16.5, 17.2, 18.0)):
            await repo.save_iv_snapshot("NSE_EQ|T1", expiry, day - timedelta(days=3 - offset), iv)
        # Upsert latest snapshot
        await repo.save_iv_snapshot("NSE_EQ|T1", expiry, day, 19.5)
        assert await repo.get_iv_history("NSE_EQ|T1", expiry) == [15.0, 16.5, 17.2, 19.5]
        assert await repo.get_iv_history("NSE_EQ|T1", expiry, limit=2) == [17.2, 19.5]

        # Futures OI persistence & lookup strictly before trading day
        await repo.save_futures_oi("NSE_FO|F1", "TESTBANK", expiry, day - timedelta(days=2), 100.0, 120000.0)
        await repo.save_futures_oi("NSE_FO|F1", "TESTBANK", expiry, day, 102.5, 125000.0)
        row = await db.fetch_one(
            "SELECT closing_price, open_interest FROM futures_oi_history WHERE instrument_key = ? AND trading_day = ?",
            ("NSE_FO|F1", day.isoformat()),
        )
        assert row is not None
        assert row["closing_price"] == 102.5
        assert row["open_interest"] == 125000
        prev_oi = await repo.get_latest_futures_oi("NSE_FO|F1", before_date=day)
        assert prev_oi is not None
        assert prev_oi["trading_day"] == (day - timedelta(days=2)).isoformat()
        assert prev_oi["closing_price"] == 100.0
        assert prev_oi["open_interest"] == 120000
        assert await repo.get_latest_futures_oi("NSE_FO|F1", before_date=day - timedelta(days=2)) is None

        # Job run tracking & idempotency
        job_id = await repo.start_job("eod_sync", "eod_sync:2026-12-21")
        assert isinstance(job_id, int)
        assert await repo.start_job("eod_sync", "eod_sync:2026-12-21") is None
        await repo.finish_job(job_id, "COMPLETED", {"rows": 50})
        job_row = await db.fetch_one("SELECT status, detail_json, finished_at FROM job_runs WHERE rowid = ?", (job_id,))
        assert job_row is not None
        assert job_row["status"] == "COMPLETED"
        assert '"rows": 50' in job_row["detail_json"]
        assert job_row["finished_at"] is not None
    finally:
        await db.close()


@pytest.mark.asyncio
async def test_job_retry_statuses_interrupted_recovery_and_get_muted_symbols(tmp_path: Path) -> None:
    db = Database(tmp_path / "repo_recovery.db")
    await db.initialize()
    repo = ScannerRepository(db)
    day = date(2026, 12, 21)
    try:
        # Completed job cannot be reclaimed even with retry_statuses=("FAILED",).
        done_id = await repo.start_job("PREMARKET_INGESTION", f"PREMARKET_INGESTION:{day.isoformat()}")
        assert done_id is not None
        await repo.finish_job(done_id, "COMPLETED", {"ok": True})
        assert (
            await repo.start_job(
                "PREMARKET_INGESTION",
                f"PREMARKET_INGESTION:{day.isoformat()}",
                retry_statuses=("FAILED", "TOKEN_EXPIRED"),
            )
            is None
        )

        # FAILED job can be reclaimed with retry_statuses=("FAILED",).
        fail_id = await repo.start_job("SWING_EOD_SCAN", f"SWING_EOD_SCAN:{day.isoformat()}")
        assert fail_id is not None
        await repo.finish_job(fail_id, "FAILED", {"error": "RuntimeError"})
        assert await repo.start_job("SWING_EOD_SCAN", f"SWING_EOD_SCAN:{day.isoformat()}") is None
        retried_id = await repo.start_job(
            "SWING_EOD_SCAN",
            f"SWING_EOD_SCAN:{day.isoformat()}",
            retry_statuses=("FAILED",),
        )
        assert retried_id == fail_id
        assert await repo.get_job_status(f"SWING_EOD_SCAN:{day.isoformat()}") == "RUNNING"

        # Interrupted RUNNING job reset to FAILED and becomes retryable.
        stale_id = await repo.start_job("premarket", f"premarket:{day.isoformat()}")
        assert stale_id is not None
        reset_keys = await repo.mark_running_jobs_interrupted(day)
        assert sorted(reset_keys) == sorted([f"SWING_EOD_SCAN:{day.isoformat()}", f"premarket:{day.isoformat()}"])
        assert await repo.get_job_status(f"premarket:{day.isoformat()}") == "FAILED"
        assert await repo.get_job_status(f"PREMARKET_INGESTION:{day.isoformat()}") == "COMPLETED"

        # get_muted_symbols groups persisted mutes by section.
        await repo.mute_symbol(day, "INTRADAY", "infy", "manual")
        await repo.mute_symbol(day, "INTRADAY", "tcs", "manual")
        await repo.mute_symbol(day, "FNO", "nifty", "manual")
        grouped = await repo.get_muted_symbols(day)
        assert grouped == {
            "INTRADAY": frozenset({"INFY", "TCS"}),
            "FNO": frozenset({"NIFTY"}),
        }
    finally:
        await db.close()
