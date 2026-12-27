"""Async tests for the SQLite Database layer using temporary databases."""

from __future__ import annotations

import asyncio
import sqlite3
from pathlib import Path

import pytest

from storage.db import _V1_STATEMENTS, _migrate_v2, SCHEMA_VERSION, Database


@pytest.mark.asyncio
async def test_connect_sets_required_pragmas(tmp_path: Path) -> None:
    db_path = tmp_path / "pragmas.db"
    db = Database(db_path)
    await db.connect()
    try:
        journal = await db.fetch_one("PRAGMA journal_mode;")
        foreign_keys = await db.fetch_one("PRAGMA foreign_keys;")
        synchronous = await db.fetch_one("PRAGMA synchronous;")
        busy_timeout = await db.fetch_one("PRAGMA busy_timeout;")

        assert journal is not None and str(journal[0]).lower() == "wal"
        assert foreign_keys is not None and int(foreign_keys[0]) == 1
        assert synchronous is not None and int(synchronous[0]) == 1  # NORMAL
        assert busy_timeout is not None and int(busy_timeout[0]) == 5000
    finally:
        await db.close()


@pytest.mark.asyncio
async def test_initialize_creates_tables_indexes_and_user_version(tmp_path: Path) -> None:
    db_path = tmp_path / "schema.db"
    db = Database(db_path)
    await db.initialize()
    try:
        version_row = await db.fetch_one("PRAGMA user_version;")
        assert version_row is not None and int(version_row[0]) == SCHEMA_VERSION

        table_rows = await db.fetch_all(
            "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%';"
        )
        tables = {row["name"] for row in table_rows}
        assert tables == {
            "instruments",
            "daily_baselines",
            "signals_log",
            "active_trades",
            "muted_symbols",
            "option_iv_history",
            "futures_oi_history",
            "daily_controls",
            "fno_ban_status",
            "intraday_volume_baselines",
            "intraday_breakouts",
            "top_opportunities_seen",
            "intraday_candidates",
            "expiry_recommendations",
            "expiry_oi_snapshots",
            "expiry_sessions",
            "expiry_positions",
            "expiry_position_legs",
            "job_runs",
        }

        index_rows = await db.fetch_all(
            "SELECT name FROM sqlite_master WHERE type='index' AND name NOT LIKE 'sqlite_%';"
        )
        indexes = {row["name"] for row in index_rows}
        expected_indexes = {
            "idx_signals_log_trading_day_section",
            "idx_signals_log_symbol_timestamp",
            "idx_active_trades_status_section",
            "idx_active_trades_sector_status",
            "idx_daily_baselines_trade_date",
            "idx_option_iv_history_underlying_snapshot",
            "idx_futures_oi_history_symbol_trading_day",
        }
        assert expected_indexes.issubset(indexes)
    finally:
        await db.close()


@pytest.mark.asyncio
async def test_initialize_is_idempotent_and_preserves_data(tmp_path: Path) -> None:
    db_path = tmp_path / "idempotent.db"
    db = Database(db_path)
    await db.initialize()
    try:
        await db.execute(
            """
            INSERT INTO instruments (
                instrument_key, segment, instrument_type, exchange, trading_symbol, name,
                lot_size, active, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                "NSE_EQ|TEST_1",
                "NSE_EQ",
                "EQ",
                "NSE",
                "TEST1",
                "Test One",
                1,
                1,
                "2026-12-21T09:15:00+05:30",
            ),
        )
        # Re-running initialize should not drop or overwrite existing rows.
        await db.initialize()
        row = await db.fetch_one(
            "SELECT trading_symbol FROM instruments WHERE instrument_key = ?",
            ("NSE_EQ|TEST_1",),
        )
        assert row is not None and row["trading_symbol"] == "TEST1"
    finally:
        await db.close()

    # Reconnect and initialize again
    db2 = Database(db_path)
    await db2.initialize()
    try:
        row = await db2.fetch_one(
            "SELECT trading_symbol FROM instruments WHERE instrument_key = ?",
            ("NSE_EQ|TEST_1",),
        )
        assert row is not None and row["trading_symbol"] == "TEST1"
        await db2.checkpoint()
    finally:
        await db2.close()


@pytest.mark.asyncio
async def test_constraints_and_nullable_signal_levels(tmp_path: Path) -> None:
    db = Database(tmp_path / "constraints.db")
    await db.initialize()
    try:
        # F&O signal with nullable entry_price, stop_loss, target_1, target_2
        await db.execute(
            """
            INSERT INTO signals_log (
                id, timestamp, trading_day, section, symbol, instrument_key,
                direction, score, timeframe, entry_price, stop_loss, target_1, target_2,
                suggested_qty, metadata_json, status, graded_outcome, alert_key
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                "sig-1",
                "2026-12-21T10:00:00+05:30",
                "2026-12-21",
                "FNO",
                "TESTBANK",
                "NSE_FO|OPT_1",
                "BULLISH",
                4.0,
                "5m",
                None,
                None,
                None,
                None,
                250,
                "{}",
                "GENERATED",
                None,
                "alert-unique-1",
            ),
        )

        # Duplicate alert_key must fail
        with pytest.raises(sqlite3.IntegrityError):
            await db.execute(
                """
                INSERT INTO signals_log (
                    id, timestamp, trading_day, section, symbol, instrument_key,
                    direction, score, timeframe, status, alert_key
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    "sig-2",
                    "2026-12-21T10:05:00+05:30",
                    "2026-12-21",
                    "FNO",
                    "TESTBANK",
                    "NSE_FO|OPT_1",
                    "BULLISH",
                    4.0,
                    "5m",
                    "GENERATED",
                    "alert-unique-1",
                ),
            )

        # Foreign key enforcement on active_trades.signal_id
        with pytest.raises(sqlite3.IntegrityError):
            await db.execute(
                """
                INSERT INTO active_trades (
                    id, signal_id, section, symbol, instrument_key, direction,
                    product, entry_price, quantity, status, taken_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    "trd-bad",
                    "missing-signal-id",
                    "FNO",
                    "TESTBANK",
                    "NSE_FO|OPT_1",
                    "BULLISH",
                    "NRML",
                    10.0,
                    250,
                    "OPEN",
                    "2026-12-21T10:10:00+05:30",
                ),
            )

        # Composite PK on daily_baselines
        baseline_sql = """
            INSERT INTO daily_baselines (instrument_key, trade_date, is_complete, updated_at)
            VALUES (?, ?, ?, ?)
        """
        await db.execute(baseline_sql, ("NSE_EQ|T1", "2026-12-21", 1, "2026-12-21T08:00:00+05:30"))
        with pytest.raises(sqlite3.IntegrityError):
            await db.execute(baseline_sql, ("NSE_EQ|T1", "2026-12-21", 1, "2026-12-21T08:05:00+05:30"))

        # Unique constraints on muted_symbols, option_iv_history, futures_oi_history, job_runs
        muted_sql = """
            INSERT INTO muted_symbols (trading_day, section, symbol, reason, created_at)
            VALUES (?, ?, ?, ?, ?)
        """
        await db.execute(muted_sql, ("2026-12-21", "INTRADAY", "TESTBANK", "news", "2026-12-21T09:00:00+05:30"))
        with pytest.raises(sqlite3.IntegrityError):
            await db.execute(muted_sql, ("2026-12-21", "INTRADAY", "TESTBANK", "dup", "2026-12-21T09:01:00+05:30"))

        iv_sql = """
            INSERT INTO option_iv_history (underlying_key, expiry_date, snapshot_date, atm_iv, created_at)
            VALUES (?, ?, ?, ?, ?)
        """
        await db.execute(iv_sql, ("NSE_EQ|T1", "2026-12-31", "2026-12-21", 18.2, "2026-12-21T15:30:00+05:30"))
        with pytest.raises(sqlite3.IntegrityError):
            await db.execute(iv_sql, ("NSE_EQ|T1", "2026-12-31", "2026-12-21", 18.5, "2026-12-21T15:35:00+05:30"))

        oi_sql = """
            INSERT INTO futures_oi_history (
                symbol, instrument_key, expiry_date, trading_day, closing_price, open_interest, created_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?)
        """
        await db.execute(
            oi_sql, ("TESTBANK", "NSE_FO|F1", "2026-12-31", "2026-12-21", 100.5, 50000, "2026-12-21T15:30:00+05:30")
        )
        with pytest.raises(sqlite3.IntegrityError):
            await db.execute(
                oi_sql, ("TESTBANK", "NSE_FO|F1", "2026-12-31", "2026-12-21", 101.0, 50500, "2026-12-21T15:35:00+05:30")
            )

        job_sql = """
            INSERT INTO job_runs (id, job_name, run_key, status, started_at)
            VALUES (?, ?, ?, ?, ?)
        """
        await db.execute(job_sql, ("jr-1", "sync_master", "sync_master:2026-12-21", "OK", "2026-12-21T08:30:00+05:30"))
        with pytest.raises(sqlite3.IntegrityError):
            await db.execute(job_sql, ("jr-2", "sync_master", "sync_master:2026-12-21", "OK", "2026-12-21T08:31:00+05:30"))
    finally:
        await db.close()


@pytest.mark.asyncio
async def test_concurrent_writes_are_serialized(tmp_path: Path) -> None:
    db = Database(tmp_path / "concurrent.db")
    await db.initialize()
    try:
        async def insert_control(idx: int) -> None:
            await db.execute(
                """
                INSERT INTO daily_controls (trading_day, mute_all, daily_loss_locked, updated_at)
                VALUES (?, ?, ?, ?)
                """,
                (f"2026-12-{idx:02d}", 0, 0, "2026-12-21T09:00:00+05:30"),
            )

        await asyncio.gather(*(insert_control(i) for i in range(1, 21)))
        rows = await db.fetch_all("SELECT trading_day FROM daily_controls;")
        assert len(rows) == 20
    finally:
        await db.close()


@pytest.mark.asyncio
async def test_migrate_v1_adds_rvol_baseline_volume_preserving_rows(tmp_path: Path) -> None:
    db_path = tmp_path / "legacy_v1.db"
    conn = sqlite3.connect(str(db_path))
    try:
        for stmt in _V1_STATEMENTS:
            conn.execute(stmt)
        conn.execute(
            """
            INSERT INTO daily_baselines (
                instrument_key, trade_date, pdh, pdl, pdc, is_complete, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            ("NSE_EQ|OLD", "2026-12-21", 110.0, 95.0, 102.0, 1, "2026-12-21T08:45:00+05:30"),
        )
        conn.execute("PRAGMA user_version = 1;")
        conn.commit()
    finally:
        conn.close()

    db = Database(db_path)
    await db.initialize()
    try:
        version_row = await db.fetch_one("PRAGMA user_version;")
        assert version_row is not None and int(version_row[0]) == SCHEMA_VERSION == 9

        col_rows = await db.fetch_all("PRAGMA table_info(daily_baselines);")
        columns = {str(r["name"]) for r in col_rows}
        assert "rvol_baseline_volume" in columns

        row = await db.fetch_one(
            "SELECT pdh, pdl, pdc, rvol_baseline_volume, is_complete FROM daily_baselines WHERE instrument_key = ?",
            ("NSE_EQ|OLD",),
        )
        assert row is not None
        assert row["pdh"] == 110.0
        assert row["pdl"] == 95.0
        assert row["pdc"] == 102.0
        assert row["rvol_baseline_volume"] is None
        assert row["is_complete"] == 1

        # Re-initializing is idempotent
        await db.initialize()
        version_row2 = await db.fetch_one("PRAGMA user_version;")
        assert version_row2 is not None and int(version_row2[0]) == 9
    finally:
        await db.close()


@pytest.mark.asyncio
async def test_migrate_v2_adds_fno_ban_status_preserving_rows(tmp_path: Path) -> None:
    db_path = tmp_path / "legacy_v2.db"
    conn = sqlite3.connect(str(db_path))
    try:
        for stmt in _V1_STATEMENTS:
            conn.execute(stmt)
        conn.execute("ALTER TABLE daily_baselines ADD COLUMN rvol_baseline_volume REAL;")
        conn.execute(
            """
            INSERT INTO daily_baselines (
                instrument_key, trade_date, pdh, pdl, pdc, rvol_baseline_volume, is_complete, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
            ("NSE_EQ|KEEP", "2026-12-21", 120.0, 100.0, 110.0, 2500.0, 1, "2026-12-21T08:45:00+05:30"),
        )
        conn.execute("PRAGMA user_version = 2;")
        conn.commit()
    finally:
        conn.close()

    db = Database(db_path)
    await db.initialize()
    try:
        version_row = await db.fetch_one("PRAGMA user_version;")
        assert version_row is not None and int(version_row[0]) == SCHEMA_VERSION == 9

        table_row = await db.fetch_one(
            "SELECT name FROM sqlite_master WHERE type='table' AND name='fno_ban_status';"
        )
        assert table_row is not None

        bl = await db.fetch_one(
            "SELECT rvol_baseline_volume FROM daily_baselines WHERE instrument_key = ?",
            ("NSE_EQ|KEEP",),
        )
        assert bl is not None and bl["rvol_baseline_volume"] == 2500.0

        await db.initialize()
        version_row2 = await db.fetch_one("PRAGMA user_version;")
        assert version_row2 is not None and int(version_row2[0]) == 9
    finally:
        await db.close()


@pytest.mark.asyncio
async def test_migrate_v3_adds_intraday_volume_baselines_preserving_rows(tmp_path: Path) -> None:
    db_path = tmp_path / "legacy_v3.db"
    conn = sqlite3.connect(str(db_path))
    try:
        for stmt in _V1_STATEMENTS:
            conn.execute(stmt)
        conn.execute("ALTER TABLE daily_baselines ADD COLUMN rvol_baseline_volume REAL;")
        conn.execute(
            """
            CREATE TABLE fno_ban_status (
                trading_day TEXT PRIMARY KEY,
                fetched_ok INTEGER NOT NULL,
                banned_symbols_json TEXT NOT NULL DEFAULT '[]',
                error_message TEXT,
                updated_at TEXT NOT NULL
            )
            """
        )
        conn.execute(
            "INSERT INTO fno_ban_status (trading_day, fetched_ok, banned_symbols_json, updated_at) VALUES (?, ?, ?, ?)",
            ("2026-12-21", 1, '["IDEA"]', "2026-12-21T08:45:00+05:30"),
        )
        conn.execute("PRAGMA user_version = 3;")
        conn.commit()
    finally:
        conn.close()

    db = Database(db_path)
    await db.initialize()
    try:
        version_row = await db.fetch_one("PRAGMA user_version;")
        assert version_row is not None and int(version_row[0]) == SCHEMA_VERSION == 9

        table_row = await db.fetch_one(
            "SELECT name FROM sqlite_master WHERE type='table' AND name='intraday_volume_baselines';"
        )
        assert table_row is not None

        ban_row = await db.fetch_one("SELECT banned_symbols_json FROM fno_ban_status WHERE trading_day = ?", ("2026-12-21",))
        assert ban_row is not None and ban_row["banned_symbols_json"] == '["IDEA"]'

        sig_cols = {str(r["name"]) for r in await db.fetch_all("PRAGMA table_info(signals_log);")}
        assert "alert_sent_at" in sig_cols

        bo_table = await db.fetch_one(
            "SELECT name FROM sqlite_master WHERE type='table' AND name='intraday_breakouts';"
        )
        assert bo_table is not None

        top_table = await db.fetch_one(
            "SELECT name FROM sqlite_master WHERE type='table' AND name='top_opportunities_seen';"
        )
        assert top_table is not None

        await db.initialize()
        version_row2 = await db.fetch_one("PRAGMA user_version;")
        assert version_row2 is not None and int(version_row2[0]) == 9
    finally:
        await db.close()


@pytest.mark.asyncio
async def test_migrate_v6_adds_top_opportunities_seen_preserving_rows(tmp_path: Path) -> None:
    db_path = tmp_path / "legacy_v6.db"
    conn = sqlite3.connect(str(db_path))
    try:
        for stmt in _V1_STATEMENTS:
            conn.execute(stmt)
        conn.execute("ALTER TABLE daily_baselines ADD COLUMN rvol_baseline_volume REAL;")
        conn.execute(
            "CREATE TABLE fno_ban_status (trading_day TEXT PRIMARY KEY, fetched_ok INTEGER NOT NULL, banned_symbols_json TEXT NOT NULL DEFAULT '[]', error_message TEXT, updated_at TEXT NOT NULL)"
        )
        conn.execute(
            "CREATE TABLE intraday_volume_baselines (instrument_key TEXT NOT NULL, trade_date TEXT NOT NULL, cumulative_volume_json TEXT NOT NULL, sessions_used INTEGER NOT NULL, is_complete INTEGER NOT NULL DEFAULT 0, updated_at TEXT NOT NULL, PRIMARY KEY (instrument_key, trade_date))"
        )
        conn.execute("ALTER TABLE signals_log ADD COLUMN alert_sent_at TEXT;")
        conn.execute(
            "CREATE TABLE intraday_breakouts (trading_day TEXT NOT NULL, instrument_key TEXT NOT NULL, direction TEXT NOT NULL, first_breakout_at TEXT NOT NULL, PRIMARY KEY (trading_day, instrument_key, direction))"
        )
        conn.execute(
            "INSERT INTO intraday_breakouts (trading_day, instrument_key, direction, first_breakout_at) VALUES (?, ?, ?, ?)",
            ("2026-12-21", "NSE_EQ|KEEP", "BULLISH", "2026-12-21T09:34:00+05:30"),
        )
        conn.execute("PRAGMA user_version = 6;")
        conn.commit()
    finally:
        conn.close()

    db = Database(db_path)
    await db.initialize()
    try:
        v = await db.fetch_one("PRAGMA user_version;")
        assert v is not None and int(v[0]) == SCHEMA_VERSION == 9
        tbl = await db.fetch_one(
            "SELECT name FROM sqlite_master WHERE type='table' AND name='top_opportunities_seen';"
        )
        assert tbl is not None
        bo = await db.fetch_one(
            "SELECT first_breakout_at FROM intraday_breakouts WHERE instrument_key = ?",
            ("NSE_EQ|KEEP",),
        )
        assert bo is not None and bo["first_breakout_at"] == "2026-12-21T09:34:00+05:30"
    finally:
        await db.close()


@pytest.mark.asyncio
async def test_migrate_v7_adds_expiry_tables_preserving_rows(tmp_path: Path) -> None:
    db_path = tmp_path / "legacy_v7.db"
    conn = sqlite3.connect(str(db_path))
    try:
        for stmt in _V1_STATEMENTS:
            conn.execute(stmt)
        conn.execute("ALTER TABLE daily_baselines ADD COLUMN rvol_baseline_volume REAL;")
        conn.execute(
            "CREATE TABLE fno_ban_status (trading_day TEXT PRIMARY KEY, fetched_ok INTEGER NOT NULL, banned_symbols_json TEXT NOT NULL DEFAULT '[]', error_message TEXT, updated_at TEXT NOT NULL)"
        )
        conn.execute(
            "CREATE TABLE intraday_volume_baselines (instrument_key TEXT NOT NULL, trade_date TEXT NOT NULL, cumulative_volume_json TEXT NOT NULL, sessions_used INTEGER NOT NULL, is_complete INTEGER NOT NULL DEFAULT 0, updated_at TEXT NOT NULL, PRIMARY KEY (instrument_key, trade_date))"
        )
        conn.execute("ALTER TABLE signals_log ADD COLUMN alert_sent_at TEXT;")
        conn.execute(
            "CREATE TABLE intraday_breakouts (trading_day TEXT NOT NULL, instrument_key TEXT NOT NULL, direction TEXT NOT NULL, first_breakout_at TEXT NOT NULL, PRIMARY KEY (trading_day, instrument_key, direction))"
        )
        conn.execute(
            "CREATE TABLE top_opportunities_seen (trading_day TEXT NOT NULL, signal_id TEXT NOT NULL, seen_at TEXT NOT NULL, PRIMARY KEY (trading_day, signal_id))"
        )
        conn.execute(
            "INSERT INTO top_opportunities_seen (trading_day, signal_id, seen_at) VALUES (?, ?, ?)",
            ("2026-12-21", "sig-keep", "2026-12-21T09:45:00+05:30"),
        )
        conn.execute("PRAGMA user_version = 7;")
        conn.commit()
    finally:
        conn.close()

    db = Database(db_path)
    await db.initialize()
    try:
        v = await db.fetch_one("PRAGMA user_version;")
        assert v is not None and int(v[0]) == SCHEMA_VERSION == 9
        tables = {
            str(r["name"])
            for r in await db.fetch_all(
                "SELECT name FROM sqlite_master WHERE type='table' AND name LIKE 'expiry_%';"
            )
        }
        assert tables == {
            "expiry_recommendations",
            "expiry_oi_snapshots",
            "expiry_sessions",
            "expiry_positions",
            "expiry_position_legs",
        }
        kept = await db.fetch_one(
            "SELECT signal_id FROM top_opportunities_seen WHERE trading_day = ?",
            ("2026-12-21",),
        )
        assert kept is not None and kept["signal_id"] == "sig-keep"
    finally:
        await db.close()


@pytest.mark.asyncio
async def test_migrate_v8_adds_intraday_candidates_preserving_rows(tmp_path: Path) -> None:
    from storage.db import _migrate_v2, _migrate_v3, _migrate_v4, _migrate_v5, _migrate_v6, _migrate_v7, _migrate_v8
    from storage.repositories import ScannerRepository
    from common.models import Direction
    from datetime import date, datetime
    from common.clock import IST

    db_path = tmp_path / "legacy_v8.db"
    db = Database(db_path)
    await db.connect()
    try:
        conn = db._require_connection()
        for stmt in _V1_STATEMENTS:
            await conn.execute(stmt)
        await _migrate_v2(conn)
        await _migrate_v3(conn)
        await _migrate_v4(conn)
        await _migrate_v5(conn)
        await _migrate_v6(conn)
        await _migrate_v7(conn)
        await _migrate_v8(conn)
        await conn.execute(
            "INSERT INTO top_opportunities_seen (trading_day, signal_id, seen_at) VALUES (?, ?, ?)",
            ("2026-12-21", "sig-v8", "2026-12-21T09:45:00+05:30"),
        )
        await conn.execute("PRAGMA user_version = 8;")
        await conn.commit()
    finally:
        await db.close()

    db = Database(db_path)
    await db.initialize()
    try:
        v = await db.fetch_one("PRAGMA user_version;")
        assert v is not None and int(v[0]) == SCHEMA_VERSION == 9
        tbl = await db.fetch_one(
            "SELECT name FROM sqlite_master WHERE type='table' AND name='intraday_candidates';"
        )
        assert tbl is not None
        kept = await db.fetch_one(
            "SELECT signal_id FROM top_opportunities_seen WHERE trading_day = ?",
            ("2026-12-21",),
        )
        assert kept is not None and kept["signal_id"] == "sig-v8"

        repo = ScannerRepository(db)
        cand = {
            "timestamp": datetime(2026, 12, 21, 9, 35, 12, tzinfo=IST),
            "signal_candle_time": datetime(2026, 12, 21, 9, 34, tzinfo=IST),
            "trading_day": date(2026, 12, 21),
            "symbol": "HDFCBANK",
            "instrument_key": "NSE_EQ|HDFCBANK",
            "direction": Direction.BULLISH,
            "score": 5,
            "entry_price": 105.2,
            "trigger_level": 105.0,
            "stop_loss": 103.95,
            "target_1": 107.7,
            "suggested_qty": 800,
            "sector": "Nifty Bank",
            "features": {"rvol": 2.0, "atr14": 2.5},
            "gates": {"ORB_BREAKOUT": {"passed": True, "value": 1, "reason": "ok"}},
            "alerted": True,
        }
        assert await repo.record_intraday_candidate(cand) is True
        # Second insert for same (symbol, direction, minute) must be ignored.
        assert await repo.record_intraday_candidate({**cand, "timestamp": datetime(2026, 12, 21, 9, 35, 45, tzinfo=IST)}) is False
        rows = await repo.get_intraday_candidates()
        assert len(rows) == 1
        assert rows[0]["alerted"] is True
        assert rows[0]["features"]["atr14"] == 2.5
    finally:
        await db.close()


@pytest.mark.asyncio
async def test_operations_require_connection(tmp_path: Path) -> None:
    db_path = tmp_path / "closed.db"
    db = Database(db_path)
    with pytest.raises(RuntimeError, match="not connected"):
        await db.fetch_one("SELECT 1;")
    with pytest.raises(RuntimeError, match="not connected"):
        await db.execute("SELECT 1;")
    assert not db_path.exists()
