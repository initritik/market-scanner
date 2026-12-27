"""Async SQLite persistence layer with WAL mode, serialized writes, and versioned migrations."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

import aiosqlite

DEFAULT_DATABASE_PATH = Path("storage/scanner.db")
SCHEMA_VERSION = 9

_V1_STATEMENTS: tuple[str, ...] = (
    """
    CREATE TABLE IF NOT EXISTS instruments (
        instrument_key TEXT PRIMARY KEY,
        segment TEXT NOT NULL,
        instrument_type TEXT NOT NULL,
        exchange TEXT NOT NULL,
        trading_symbol TEXT NOT NULL,
        name TEXT NOT NULL,
        isin TEXT,
        underlying_symbol TEXT,
        underlying_key TEXT,
        expiry_date TEXT,
        lot_size INTEGER NOT NULL DEFAULT 1,
        tick_size REAL,
        sector TEXT,
        sector_index_key TEXT,
        active INTEGER NOT NULL DEFAULT 1,
        updated_at TEXT NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS daily_baselines (
        instrument_key TEXT NOT NULL,
        trade_date TEXT NOT NULL,
        pdh REAL,
        pdl REAL,
        pdc REAL,
        sma20_volume REAL,
        ema20 REAL,
        ema50 REAL,
        sma200 REAL,
        atr14 REAL,
        return20_pct REAL,
        rs_vs_nifty20_pct REAL,
        rs_vs_sector20_pct REAL,
        previous_futures_oi INTEGER,
        is_complete INTEGER NOT NULL DEFAULT 0,
        updated_at TEXT NOT NULL,
        PRIMARY KEY (instrument_key, trade_date)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS signals_log (
        id TEXT PRIMARY KEY,
        timestamp TEXT NOT NULL,
        trading_day TEXT NOT NULL,
        section TEXT NOT NULL,
        symbol TEXT NOT NULL,
        instrument_key TEXT NOT NULL,
        direction TEXT NOT NULL,
        score REAL NOT NULL,
        timeframe TEXT NOT NULL,
        entry_price REAL,
        stop_loss REAL,
        target_1 REAL,
        target_2 REAL,
        suggested_qty INTEGER NOT NULL DEFAULT 0,
        metadata_json TEXT NOT NULL DEFAULT '{}',
        status TEXT NOT NULL,
        graded_outcome TEXT,
        alert_key TEXT UNIQUE
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS active_trades (
        id TEXT PRIMARY KEY,
        signal_id TEXT REFERENCES signals_log(id) ON DELETE SET NULL,
        section TEXT NOT NULL,
        symbol TEXT NOT NULL,
        instrument_key TEXT NOT NULL,
        direction TEXT NOT NULL,
        product TEXT NOT NULL,
        entry_price REAL NOT NULL,
        quantity INTEGER NOT NULL,
        sector TEXT,
        stop_loss REAL,
        target_1 REAL,
        target_2 REAL,
        legs_json TEXT NOT NULL DEFAULT '[]',
        live_pnl REAL NOT NULL DEFAULT 0.0,
        realized_pnl REAL NOT NULL DEFAULT 0.0,
        trail_state TEXT NOT NULL DEFAULT 'INITIAL',
        entry_price_source TEXT,
        status TEXT NOT NULL,
        taken_at TEXT NOT NULL,
        closed_at TEXT,
        exit_price REAL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS muted_symbols (
        trading_day TEXT NOT NULL,
        section TEXT NOT NULL,
        symbol TEXT NOT NULL,
        reason TEXT,
        created_at TEXT NOT NULL,
        UNIQUE (trading_day, section, symbol)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS option_iv_history (
        underlying_key TEXT NOT NULL,
        expiry_date TEXT NOT NULL,
        snapshot_date TEXT NOT NULL,
        atm_iv REAL NOT NULL,
        created_at TEXT NOT NULL,
        UNIQUE (underlying_key, expiry_date, snapshot_date)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS futures_oi_history (
        symbol TEXT NOT NULL,
        instrument_key TEXT NOT NULL,
        expiry_date TEXT NOT NULL,
        trading_day TEXT NOT NULL,
        closing_price REAL NOT NULL,
        open_interest INTEGER NOT NULL,
        created_at TEXT NOT NULL,
        UNIQUE (instrument_key, trading_day)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS daily_controls (
        trading_day TEXT PRIMARY KEY,
        mute_all INTEGER NOT NULL DEFAULT 0,
        daily_loss_locked INTEGER NOT NULL DEFAULT 0,
        updated_at TEXT NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS job_runs (
        id TEXT PRIMARY KEY,
        job_name TEXT NOT NULL,
        run_key TEXT NOT NULL UNIQUE,
        status TEXT NOT NULL,
        started_at TEXT NOT NULL,
        finished_at TEXT,
        detail_json TEXT NOT NULL DEFAULT '{}'
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_signals_log_trading_day_section ON signals_log(trading_day, section)",
    "CREATE INDEX IF NOT EXISTS idx_signals_log_symbol_timestamp ON signals_log(symbol, timestamp)",
    "CREATE INDEX IF NOT EXISTS idx_active_trades_status_section ON active_trades(status, section)",
    "CREATE INDEX IF NOT EXISTS idx_active_trades_sector_status ON active_trades(sector, status)",
    "CREATE INDEX IF NOT EXISTS idx_daily_baselines_trade_date ON daily_baselines(trade_date)",
    "CREATE INDEX IF NOT EXISTS idx_option_iv_history_underlying_snapshot ON option_iv_history(underlying_key, snapshot_date)",
    "CREATE INDEX IF NOT EXISTS idx_futures_oi_history_symbol_trading_day ON futures_oi_history(symbol, trading_day)",
)


async def _migrate_v1(conn: aiosqlite.Connection) -> None:
    """Initial normalized schema and indexes (non-destructive)."""
    for statement in _V1_STATEMENTS:
        await conn.execute(statement)


async def _migrate_v2(conn: aiosqlite.Connection) -> None:
    """Add rvol_baseline_volume column to daily_baselines for existing databases."""
    async with conn.execute("PRAGMA table_info(daily_baselines);") as cursor:
        columns = {str(row[1]) for row in await cursor.fetchall()}
    if "rvol_baseline_volume" not in columns:
        await conn.execute("ALTER TABLE daily_baselines ADD COLUMN rvol_baseline_volume REAL;")


async def _migrate_v3(conn: aiosqlite.Connection) -> None:
    """Add fno_ban_status table to persist daily NSE F&O ban list fetch status."""
    await conn.execute(
        """
        CREATE TABLE IF NOT EXISTS fno_ban_status (
            trading_day TEXT PRIMARY KEY,
            fetched_ok INTEGER NOT NULL,
            banned_symbols_json TEXT NOT NULL DEFAULT '[]',
            error_message TEXT,
            updated_at TEXT NOT NULL
        )
        """
    )


async def _migrate_v4(conn: aiosqlite.Connection) -> None:
    """Add intraday_volume_baselines table for time-of-day cumulative RVOL."""
    await conn.execute(
        """
        CREATE TABLE IF NOT EXISTS intraday_volume_baselines (
            instrument_key TEXT NOT NULL,
            trade_date TEXT NOT NULL,
            cumulative_volume_json TEXT NOT NULL,
            sessions_used INTEGER NOT NULL,
            is_complete INTEGER NOT NULL DEFAULT 0,
            updated_at TEXT NOT NULL,
            PRIMARY KEY (instrument_key, trade_date)
        )
        """
    )


async def _migrate_v5(conn: aiosqlite.Connection) -> None:
    """Add alert_sent_at column to signals_log to grade strictly after alert delivery."""
    async with conn.execute("PRAGMA table_info(signals_log);") as cursor:
        columns = {str(row[1]) for row in await cursor.fetchall()}
    if "alert_sent_at" not in columns:
        await conn.execute("ALTER TABLE signals_log ADD COLUMN alert_sent_at TEXT;")


async def _migrate_v6(conn: aiosqlite.Connection) -> None:
    """Add intraday_breakouts table to persist first breakout timestamps per day/symbol/direction."""
    await conn.execute(
        """
        CREATE TABLE IF NOT EXISTS intraday_breakouts (
            trading_day TEXT NOT NULL,
            instrument_key TEXT NOT NULL,
            direction TEXT NOT NULL,
            first_breakout_at TEXT NOT NULL,
            PRIMARY KEY (trading_day, instrument_key, direction)
        )
        """
    )


async def _migrate_v7(conn: aiosqlite.Connection) -> None:
    """Add top_opportunities_seen table to track signals already surfaced in 15m digests."""
    await conn.execute(
        """
        CREATE TABLE IF NOT EXISTS top_opportunities_seen (
            trading_day TEXT NOT NULL,
            signal_id TEXT NOT NULL,
            seen_at TEXT NOT NULL,
            PRIMARY KEY (trading_day, signal_id)
        )
        """
    )


async def _migrate_v8(conn: aiosqlite.Connection) -> None:
    """Add isolated expiry-day tables (never shares alert_key, signals_log, or daily loss lock)."""
    statements = (
        """
        CREATE TABLE IF NOT EXISTS expiry_recommendations (
            id TEXT PRIMARY KEY,
            trading_day TEXT NOT NULL,
            index_symbol TEXT NOT NULL,
            index_key TEXT NOT NULL,
            expiry_date TEXT NOT NULL,
            created_at TEXT NOT NULL,
            valid_until TEXT NOT NULL,
            decision TEXT NOT NULL,
            strategy_name TEXT,
            direction TEXT,
            checks_passed INTEGER NOT NULL,
            checks_total INTEGER NOT NULL,
            checks_json TEXT NOT NULL,
            legs_json TEXT NOT NULL DEFAULT '[]',
            inputs_json TEXT NOT NULL,
            basket_json TEXT NOT NULL DEFAULT '{}',
            shadow_mode INTEGER NOT NULL DEFAULT 0,
            sent_to_telegram INTEGER NOT NULL DEFAULT 0,
            status TEXT NOT NULL DEFAULT 'ACTIVE',
            outcome_15m_json TEXT,
            outcome_30m_json TEXT,
            outcome_60m_json TEXT,
            outcome_1515_json TEXT,
            alert_key TEXT UNIQUE
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS expiry_oi_snapshots (
            trading_day TEXT NOT NULL,
            index_symbol TEXT NOT NULL,
            expiry_date TEXT NOT NULL,
            captured_at TEXT NOT NULL,
            spot REAL NOT NULL,
            pcr REAL,
            atm_iv REAL,
            atm_straddle REAL,
            india_vix REAL,
            max_pain REAL,
            call_wall REAL,
            put_wall REAL,
            atm_oi_total REAL,
            PRIMARY KEY (trading_day, index_symbol, captured_at)
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS expiry_sessions (
            trading_day TEXT PRIMARY KEY,
            recommendations_stopped INTEGER NOT NULL DEFAULT 0,
            stopped_reason TEXT,
            daily_realized_pnl_inr REAL NOT NULL DEFAULT 0.0,
            updated_at TEXT NOT NULL
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS expiry_positions (
            id TEXT PRIMARY KEY,
            recommendation_id TEXT REFERENCES expiry_recommendations(id) ON DELETE SET NULL,
            trading_day TEXT NOT NULL,
            index_symbol TEXT NOT NULL,
            index_key TEXT NOT NULL,
            expiry_date TEXT NOT NULL,
            exchange TEXT NOT NULL,
            strategy_name TEXT NOT NULL,
            direction TEXT NOT NULL,
            entry_spot REAL,
            planned_legs_json TEXT NOT NULL,
            entry_range_json TEXT,
            basket_json TEXT NOT NULL,
            status TEXT NOT NULL DEFAULT 'OPEN',
            realized_pnl REAL NOT NULL DEFAULT 0.0,
            last_status_sent_at TEXT,
            last_immediate_key TEXT,
            opened_at TEXT NOT NULL,
            closed_at TEXT
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS expiry_position_legs (
            id TEXT PRIMARY KEY,
            position_id TEXT NOT NULL REFERENCES expiry_positions(id) ON DELETE CASCADE,
            leg_number INTEGER NOT NULL,
            instrument_key TEXT NOT NULL,
            trading_symbol TEXT NOT NULL,
            exchange TEXT NOT NULL,
            option_type TEXT NOT NULL,
            side TEXT NOT NULL,
            strike_price REAL NOT NULL,
            expiry_date TEXT NOT NULL,
            lot_size INTEGER NOT NULL,
            planned_lots INTEGER NOT NULL,
            taken_lots INTEGER NOT NULL,
            entry_price REAL NOT NULL,
            stop_price REAL,
            min_target_price REAL,
            target_price REAL,
            trailed_to_min_target INTEGER NOT NULL DEFAULT 0,
            status TEXT NOT NULL DEFAULT 'OPEN',
            exit_price REAL,
            realized_pnl REAL NOT NULL DEFAULT 0.0,
            closed_at TEXT,
            UNIQUE (position_id, leg_number)
        )
        """,
        "CREATE INDEX IF NOT EXISTS idx_expiry_recs_day_idx ON expiry_recommendations(trading_day, index_symbol)",
        "CREATE INDEX IF NOT EXISTS idx_expiry_pos_status ON expiry_positions(status, trading_day)",
        "CREATE INDEX IF NOT EXISTS idx_expiry_legs_pos_status ON expiry_position_legs(position_id, status)",
    )
    for stmt in statements:
        await conn.execute(stmt)


async def _migrate_v9(conn: aiosqlite.Connection) -> None:
    """Add intraday_candidates table to log every breakout candidate reaching scoring."""
    statements = (
        """
        CREATE TABLE IF NOT EXISTS intraday_candidates (
            id TEXT PRIMARY KEY,
            timestamp TEXT NOT NULL,
            signal_candle_time TEXT NOT NULL,
            trading_day TEXT NOT NULL,
            symbol TEXT NOT NULL,
            instrument_key TEXT NOT NULL,
            direction TEXT NOT NULL,
            score REAL NOT NULL,
            entry_price REAL,
            trigger_level REAL,
            stop_loss REAL,
            target_1 REAL,
            suggested_qty INTEGER NOT NULL DEFAULT 0,
            sector TEXT,
            features_json TEXT NOT NULL DEFAULT '{}',
            gates_json TEXT NOT NULL DEFAULT '{}',
            alerted INTEGER NOT NULL DEFAULT 0,
            skip_reason TEXT,
            signal_id TEXT,
            UNIQUE (symbol, direction, timestamp)
        )
        """,
        "CREATE INDEX IF NOT EXISTS idx_intraday_candidates_day ON intraday_candidates(trading_day)",
        "CREATE INDEX IF NOT EXISTS idx_intraday_candidates_symbol_day ON intraday_candidates(trading_day, symbol)",
    )
    for stmt in statements:
        await conn.execute(stmt)


MIGRATIONS: tuple[tuple[int, Callable[[aiosqlite.Connection], Awaitable[None]]], ...] = (
    (1, _migrate_v1),
    (2, _migrate_v2),
    (3, _migrate_v3),
    (4, _migrate_v4),
    (5, _migrate_v5),
    (6, _migrate_v6),
    (7, _migrate_v7),
    (8, _migrate_v8),
    (9, _migrate_v9),
)


class Database:
    """Serialized async SQLite wrapper configured for WAL mode and safe migrations."""

    def __init__(self, path: Path | str = DEFAULT_DATABASE_PATH) -> None:
        self.path = Path(path)
        self._conn: aiosqlite.Connection | None = None
        self._write_lock = asyncio.Lock()

    def _require_connection(self) -> aiosqlite.Connection:
        if self._conn is None:
            raise RuntimeError("Database is not connected. Call connect() first.")
        return self._conn

    async def connect(self) -> None:
        """Open the SQLite connection and apply required runtime PRAGMAs."""
        if self._conn is not None:
            return

        if str(self.path) != ":memory:":
            self.path.parent.mkdir(parents=True, exist_ok=True)

        conn = await aiosqlite.connect(str(self.path))
        conn.row_factory = aiosqlite.Row
        await conn.execute("PRAGMA journal_mode=WAL;")
        await conn.execute("PRAGMA foreign_keys=ON;")
        await conn.execute("PRAGMA synchronous=NORMAL;")
        await conn.execute("PRAGMA busy_timeout=5000;")
        self._conn = conn

    async def initialize(self) -> None:
        """Run pending schema migrations idempotently without dropping existing data."""
        if self._conn is None:
            await self.connect()

        conn = self._require_connection()
        async with self._write_lock:
            async with conn.execute("PRAGMA user_version;") as cursor:
                row = await cursor.fetchone()
            current_version = int(row[0]) if row is not None else 0

            for version, migrate in MIGRATIONS:
                if version <= current_version:
                    continue
                try:
                    await migrate(conn)
                    await conn.execute(f"PRAGMA user_version = {version};")
                    await conn.commit()
                    current_version = version
                except Exception:
                    if conn.in_transaction:
                        await conn.rollback()
                    raise

    async def close(self) -> None:
        """Close the active database connection if open."""
        if self._conn is None:
            return
        conn = self._conn
        self._conn = None
        await conn.close()

    async def checkpoint(self) -> None:
        """Run a non-blocking WAL checkpoint."""
        conn = self._require_connection()
        async with self._write_lock:
            await conn.execute("PRAGMA wal_checkpoint(PASSIVE);")

    @asynccontextmanager
    async def transaction(self) -> AsyncIterator[aiosqlite.Connection]:
        """Run multiple operations atomically under the serialized write lock."""
        conn = self._require_connection()
        async with self._write_lock:
            if not conn.in_transaction:
                await conn.execute("BEGIN IMMEDIATE;")
            try:
                yield conn
                await conn.commit()
            except Exception:
                if conn.in_transaction:
                    await conn.rollback()
                raise

    async def execute(self, sql: str, parameters: tuple[Any, ...] = ()) -> aiosqlite.Cursor:
        """Execute a SQL statement serialized under the write lock and commit if needed."""
        conn = self._require_connection()
        async with self._write_lock:
            try:
                cursor = await conn.execute(sql, parameters)
                if conn.in_transaction:
                    await conn.commit()
                return cursor
            except Exception:
                if conn.in_transaction:
                    await conn.rollback()
                raise

    async def fetch_one(self, sql: str, parameters: tuple[Any, ...] = ()) -> aiosqlite.Row | None:
        """Fetch a single row for a query."""
        conn = self._require_connection()
        async with conn.execute(sql, parameters) as cursor:
            return await cursor.fetchone()

    async def fetch_all(self, sql: str, parameters: tuple[Any, ...] = ()) -> list[aiosqlite.Row]:
        """Fetch all rows for a query."""
        conn = self._require_connection()
        async with conn.execute(sql, parameters) as cursor:
            rows = await cursor.fetchall()
            return list(rows)
