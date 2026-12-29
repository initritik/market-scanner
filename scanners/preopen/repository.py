"""Isolated SQLite storage (storage/preopen.db) for the 09:10 IST pre-open scanner."""

from __future__ import annotations

import json
from collections.abc import Sequence
from datetime import date
from pathlib import Path
from typing import Any

from common.clock import now_ist
from common.models import Direction
from scanners.preopen.models import (
    PreopenBaseline,
    PreopenCandidate,
    PreopenDailyBar,
)
from storage.db import Database

_SCHEMA_STATEMENTS: tuple[str, ...] = (
    """
    CREATE TABLE IF NOT EXISTS preopen_daily_bars (
        instrument_key TEXT NOT NULL,
        trade_date TEXT NOT NULL,
        open REAL NOT NULL,
        high REAL NOT NULL,
        low REAL NOT NULL,
        close REAL NOT NULL,
        volume INTEGER NOT NULL,
        turnover REAL NOT NULL,
        PRIMARY KEY (instrument_key, trade_date)
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_preopen_daily_bars_date ON preopen_daily_bars(trade_date)",
    """
    CREATE TABLE IF NOT EXISTS preopen_baselines (
        instrument_key TEXT NOT NULL,
        as_of_date TEXT NOT NULL,
        symbol TEXT NOT NULL,
        payload_json TEXT NOT NULL,
        PRIMARY KEY (instrument_key, as_of_date)
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_preopen_baselines_date ON preopen_baselines(as_of_date)",
    """
    CREATE TABLE IF NOT EXISTS preopen_runs (
        trading_day TEXT PRIMARY KEY,
        morning_status TEXT,
        morning_sent_at TEXT,
        universe_scanned INTEGER NOT NULL DEFAULT 0,
        alerts_sent INTEGER NOT NULL DEFAULT 0,
        eod_status TEXT,
        eod_updated_at TEXT,
        detail_json TEXT NOT NULL DEFAULT '{}'
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS preopen_alerts (
        trading_day TEXT NOT NULL,
        instrument_key TEXT NOT NULL,
        rank_num INTEGER NOT NULL,
        symbol TEXT NOT NULL,
        direction TEXT NOT NULL,
        universe_bucket TEXT NOT NULL,
        rules_passed INTEGER NOT NULL,
        rules_applicable INTEGER NOT NULL,
        entry_price REAL,
        stop_loss REAL,
        target_1 REAL,
        suggested_qty INTEGER NOT NULL DEFAULT 0,
        is_calibrated INTEGER NOT NULL DEFAULT 0,
        calibration_json TEXT,
        features_json TEXT NOT NULL DEFAULT '{}',
        outcome_direction_hit INTEGER,
        open_0915 REAL,
        close_1515 REAL,
        outcome_source TEXT,
        graded_at TEXT,
        PRIMARY KEY (trading_day, instrument_key)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS preopen_meta (
        key TEXT PRIMARY KEY,
        value TEXT NOT NULL,
        updated_at TEXT NOT NULL
    )
    """,
)


class PreopenRepository:
    """Self-contained SQLite repository writing strictly to its own preopen database."""

    def __init__(self, db_path: Path | str) -> None:
        self._db = Database(db_path)

    async def initialize(self) -> None:
        await self._db.connect()
        async with self._db.transaction() as conn:
            for stmt in _SCHEMA_STATEMENTS:
                await conn.execute(stmt)

    async def close(self) -> None:
        await self._db.close()

    async def upsert_daily_bars(self, bars: Sequence[PreopenDailyBar]) -> int:
        if not bars:
            return 0
        rows = [
            (
                b.instrument_key,
                b.trade_date.isoformat(),
                float(b.open),
                float(b.high),
                float(b.low),
                float(b.close),
                int(b.volume),
                float(b.turnover),
            )
            for b in bars
        ]
        async with self._db.transaction() as conn:
            await conn.executemany(
                """
                INSERT INTO preopen_daily_bars (
                    instrument_key, trade_date, open, high, low, close, volume, turnover
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(instrument_key, trade_date) DO UPDATE SET
                    open = excluded.open,
                    high = excluded.high,
                    low = excluded.low,
                    close = excluded.close,
                    volume = excluded.volume,
                    turnover = excluded.turnover
                """,
                rows,
            )
        return len(rows)

    async def get_daily_bars(
        self,
        instrument_key: str,
        *,
        up_to_date: date | None = None,
        from_date: date | None = None,
    ) -> list[PreopenDailyBar]:
        clauses = ["instrument_key = ?"]
        params: list[Any] = [instrument_key]
        if from_date is not None:
            clauses.append("trade_date >= ?")
            params.append(from_date.isoformat())
        if up_to_date is not None:
            clauses.append("trade_date <= ?")
            params.append(up_to_date.isoformat())
        rows = await self._db.fetch_all(
            f"""
            SELECT instrument_key, trade_date, open, high, low, close, volume, turnover
            FROM preopen_daily_bars
            WHERE {' AND '.join(clauses)}
            ORDER BY trade_date ASC
            """,
            tuple(params),
        )
        return [
            PreopenDailyBar(
                instrument_key=str(r["instrument_key"]),
                trade_date=date.fromisoformat(str(r["trade_date"])),
                open=float(r["open"]),
                high=float(r["high"]),
                low=float(r["low"]),
                close=float(r["close"]),
                volume=int(r["volume"]),
                turnover=float(r["turnover"]),
            )
            for r in rows
        ]

    async def get_all_daily_bars_by_key(
        self,
        *,
        from_date: date | None = None,
        up_to_date: date | None = None,
    ) -> dict[str, list[PreopenDailyBar]]:
        clauses: list[str] = []
        params: list[Any] = []
        if from_date is not None:
            clauses.append("trade_date >= ?")
            params.append(from_date.isoformat())
        if up_to_date is not None:
            clauses.append("trade_date <= ?")
            params.append(up_to_date.isoformat())
        where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        rows = await self._db.fetch_all(
            f"""
            SELECT instrument_key, trade_date, open, high, low, close, volume, turnover
            FROM preopen_daily_bars
            {where_sql}
            ORDER BY instrument_key ASC, trade_date ASC
            """,
            tuple(params),
        )
        grouped: dict[str, list[PreopenDailyBar]] = {}
        for r in rows:
            key = str(r["instrument_key"])
            grouped.setdefault(key, []).append(
                PreopenDailyBar(
                    instrument_key=key,
                    trade_date=date.fromisoformat(str(r["trade_date"])),
                    open=float(r["open"]),
                    high=float(r["high"]),
                    low=float(r["low"]),
                    close=float(r["close"]),
                    volume=int(r["volume"]),
                    turnover=float(r["turnover"]),
                )
            )
        return grouped

    async def get_latest_bar_date(self, instrument_key: str) -> date | None:
        row = await self._db.fetch_one(
            "SELECT MAX(trade_date) AS max_d FROM preopen_daily_bars WHERE instrument_key = ?",
            (instrument_key,),
        )
        if row is None or row["max_d"] is None:
            return None
        return date.fromisoformat(str(row["max_d"]))

    async def get_latest_bar_summary(self) -> dict[str, tuple[date, int]]:
        """Return ``{instrument_key: (max_trade_date, bar_count)}`` in one SQL scan."""
        rows = await self._db.fetch_all(
            """
            SELECT instrument_key, MAX(trade_date) AS max_d, COUNT(*) AS cnt
            FROM preopen_daily_bars
            GROUP BY instrument_key
            """
        )
        out: dict[str, tuple[date, int]] = {}
        for r in rows:
            if r["max_d"] is not None:
                out[str(r["instrument_key"])] = (date.fromisoformat(str(r["max_d"])), int(r["cnt"]))
        return out

    async def get_trading_day_count(self) -> int:
        row = await self._db.fetch_one("SELECT COUNT(DISTINCT trade_date) AS cnt FROM preopen_daily_bars")
        return int(row["cnt"]) if row is not None and row["cnt"] is not None else 0

    async def get_meta(self, key: str) -> str | None:
        row = await self._db.fetch_one("SELECT value FROM preopen_meta WHERE key = ?", (key,))
        return str(row["value"]) if row is not None and row["value"] is not None else None

    async def set_meta(self, key: str, value: str) -> None:
        async with self._db.transaction() as conn:
            await conn.execute(
                """
                INSERT INTO preopen_meta (key, value, updated_at)
                VALUES (?, ?, ?)
                ON CONFLICT(key) DO UPDATE SET
                    value = excluded.value,
                    updated_at = excluded.updated_at
                """,
                (key, value, now_ist().isoformat()),
            )

    async def save_baselines(self, as_of_date: date, baselines: Sequence[PreopenBaseline]) -> int:
        if not baselines:
            return 0
        day_iso = as_of_date.isoformat()
        rows = []
        for b in baselines:
            payload = {
                "instrument_key": b.instrument_key,
                "symbol": b.symbol,
                "as_of_date": b.as_of_date.isoformat(),
                "sessions_used": b.sessions_used,
                "pdh": b.pdh,
                "pdl": b.pdl,
                "pdc": b.pdc,
                "ema20": b.ema20,
                "ema50": b.ema50,
                "sma200": b.sma200,
                "atr14": b.atr14,
                "avg_volume_20d": b.avg_volume_20d,
                "median_turnover_20d": b.median_turnover_20d,
                "prev_volume": b.prev_volume,
                "prev_rvol": b.prev_rvol,
                "prev_close_pos": b.prev_close_pos,
                "return_5d_pct": b.return_5d_pct,
                "return_20d_pct": b.return_20d_pct,
                "rs_5d_vs_nifty": b.rs_5d_vs_nifty,
                "rs_20d_vs_nifty": b.rs_20d_vs_nifty,
                "consec_up_days": b.consec_up_days,
                "consec_down_days": b.consec_down_days,
                "high_20d": b.high_20d,
                "low_20d": b.low_20d,
                "nr7": b.nr7,
                "is_fno_eligible": b.is_fno_eligible,
                "futures_oi_buildup": b.futures_oi_buildup,
                "tick_size": b.tick_size,
                "sector": b.sector,
            }
            rows.append((b.instrument_key, day_iso, b.symbol, json.dumps(payload, allow_nan=False)))
        async with self._db.transaction() as conn:
            await conn.executemany(
                """
                INSERT INTO preopen_baselines (instrument_key, as_of_date, symbol, payload_json)
                VALUES (?, ?, ?, ?)
                ON CONFLICT(instrument_key, as_of_date) DO UPDATE SET
                    symbol = excluded.symbol,
                    payload_json = excluded.payload_json
                """,
                rows,
            )
        return len(rows)

    async def load_latest_baselines(self, before_date: date) -> tuple[date | None, list[PreopenBaseline]]:
        row = await self._db.fetch_one(
            "SELECT MAX(as_of_date) AS max_d FROM preopen_baselines WHERE as_of_date < ?",
            (before_date.isoformat(),),
        )
        if row is None or row["max_d"] is None:
            return None, []
        latest_iso = str(row["max_d"])
        rows = await self._db.fetch_all(
            "SELECT payload_json FROM preopen_baselines WHERE as_of_date = ? ORDER BY symbol ASC",
            (latest_iso,),
        )
        out: list[PreopenBaseline] = []
        for r in rows:
            p = json.loads(str(r["payload_json"]))
            out.append(
                PreopenBaseline(
                    instrument_key=str(p["instrument_key"]),
                    symbol=str(p["symbol"]),
                    as_of_date=date.fromisoformat(str(p["as_of_date"])),
                    sessions_used=int(p["sessions_used"]),
                    pdh=float(p["pdh"]),
                    pdl=float(p["pdl"]),
                    pdc=float(p["pdc"]),
                    ema20=float(p["ema20"]) if p.get("ema20") is not None else None,
                    ema50=float(p["ema50"]) if p.get("ema50") is not None else None,
                    sma200=float(p["sma200"]) if p.get("sma200") is not None else None,
                    atr14=float(p["atr14"]),
                    avg_volume_20d=float(p["avg_volume_20d"]),
                    median_turnover_20d=float(p["median_turnover_20d"]),
                    prev_volume=int(p["prev_volume"]),
                    prev_rvol=float(p["prev_rvol"]) if p.get("prev_rvol") is not None else None,
                    prev_close_pos=float(p["prev_close_pos"]) if p.get("prev_close_pos") is not None else None,
                    return_5d_pct=float(p["return_5d_pct"]) if p.get("return_5d_pct") is not None else None,
                    return_20d_pct=float(p["return_20d_pct"]) if p.get("return_20d_pct") is not None else None,
                    rs_5d_vs_nifty=float(p["rs_5d_vs_nifty"]) if p.get("rs_5d_vs_nifty") is not None else None,
                    rs_20d_vs_nifty=float(p["rs_20d_vs_nifty"]) if p.get("rs_20d_vs_nifty") is not None else None,
                    consec_up_days=int(p.get("consec_up_days", 0)),
                    consec_down_days=int(p.get("consec_down_days", 0)),
                    high_20d=float(p["high_20d"]) if p.get("high_20d") is not None else None,
                    low_20d=float(p["low_20d"]) if p.get("low_20d") is not None else None,
                    nr7=bool(p.get("nr7", False)),
                    is_fno_eligible=bool(p.get("is_fno_eligible", False)),
                    futures_oi_buildup=int(p["futures_oi_buildup"]) if p.get("futures_oi_buildup") is not None else None,
                    tick_size=float(p.get("tick_size", 0.05)),
                    sector=str(p["sector"]) if p.get("sector") else None,
                )
            )
        return date.fromisoformat(latest_iso), out

    async def get_run(self, trading_day: date) -> dict[str, Any] | None:
        row = await self._db.fetch_one(
            "SELECT * FROM preopen_runs WHERE trading_day = ?",
            (trading_day.isoformat(),),
        )
        return dict(row) if row is not None else None

    async def record_morning_run(
        self,
        trading_day: date,
        *,
        status: str,
        universe_scanned: int,
        selected: Sequence[PreopenCandidate],
        detail: dict[str, Any] | None = None,
    ) -> None:
        sent_at = now_ist().isoformat()
        day_iso = trading_day.isoformat()
        async with self._db.transaction() as conn:
            await conn.execute(
                """
                INSERT INTO preopen_runs (
                    trading_day, morning_status, morning_sent_at, universe_scanned, alerts_sent, detail_json
                ) VALUES (?, ?, ?, ?, ?, ?)
                ON CONFLICT(trading_day) DO UPDATE SET
                    morning_status = excluded.morning_status,
                    morning_sent_at = excluded.morning_sent_at,
                    universe_scanned = excluded.universe_scanned,
                    alerts_sent = excluded.alerts_sent,
                    detail_json = excluded.detail_json
                """,
                (day_iso, status, sent_at, int(universe_scanned), len(selected), json.dumps(detail or {})),
            )
            for idx, cand in enumerate(selected, start=1):
                cal_json = (
                    json.dumps(
                        {
                            "universe_bucket": cand.calibration.universe_bucket,
                            "rule_tier": cand.calibration.rule_tier,
                            "wins": cand.calibration.wins,
                            "total": cand.calibration.total,
                            "hit_rate": cand.calibration.hit_rate,
                            "ci_low": cand.calibration.ci_low,
                            "ci_high": cand.calibration.ci_high,
                            "meets_threshold": cand.calibration.meets_threshold,
                        }
                    )
                    if cand.calibration is not None
                    else None
                )
                await conn.execute(
                    """
                    INSERT INTO preopen_alerts (
                        trading_day, instrument_key, rank_num, symbol, direction,
                        universe_bucket, rules_passed, rules_applicable,
                        entry_price, stop_loss, target_1, suggested_qty,
                        is_calibrated, calibration_json, features_json
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(trading_day, instrument_key) DO UPDATE SET
                        rank_num = excluded.rank_num,
                        direction = excluded.direction,
                        entry_price = excluded.entry_price,
                        stop_loss = excluded.stop_loss,
                        target_1 = excluded.target_1,
                        suggested_qty = excluded.suggested_qty,
                        is_calibrated = excluded.is_calibrated,
                        calibration_json = excluded.calibration_json,
                        features_json = excluded.features_json
                    """,
                    (
                        day_iso,
                        cand.instrument_key,
                        idx,
                        cand.symbol,
                        cand.direction.value,
                        cand.universe_bucket,
                        cand.rules_passed,
                        cand.rules_applicable,
                        cand.entry_price,
                        cand.stop_loss,
                        cand.target_1,
                        cand.suggested_qty,
                        1 if cand.is_calibrated else 0,
                        cal_json,
                        json.dumps(cand.features, allow_nan=False),
                    ),
                )

    async def mark_eod_done(self, trading_day: date, status: str) -> None:
        async with self._db.transaction() as conn:
            await conn.execute(
                """
                INSERT INTO preopen_runs (trading_day, eod_status, eod_updated_at)
                VALUES (?, ?, ?)
                ON CONFLICT(trading_day) DO UPDATE SET
                    eod_status = excluded.eod_status,
                    eod_updated_at = excluded.eod_updated_at
                """,
                (trading_day.isoformat(), status, now_ist().isoformat()),
            )

    async def get_ungraded_alerts(self, trading_day: date) -> list[dict[str, Any]]:
        rows = await self._db.fetch_all(
            """
            SELECT * FROM preopen_alerts
            WHERE trading_day = ? AND outcome_direction_hit IS NULL
            ORDER BY rank_num ASC
            """,
            (trading_day.isoformat(),),
        )
        return [dict(r) for r in rows]

    async def record_alert_grade(
        self,
        trading_day: date,
        instrument_key: str,
        *,
        open_0915: float,
        close_1515: float,
        direction: Direction,
        outcome_source: str,
    ) -> bool:
        hit = 1 if (close_1515 > open_0915 if direction == Direction.BULLISH else close_1515 < open_0915) else 0
        async with self._db.transaction() as conn:
            cursor = await conn.execute(
                """
                UPDATE preopen_alerts
                SET outcome_direction_hit = ?,
                    open_0915 = ?,
                    close_1515 = ?,
                    outcome_source = ?,
                    graded_at = ?
                WHERE trading_day = ? AND instrument_key = ? AND outcome_direction_hit IS NULL
                """,
                (
                    hit,
                    float(open_0915),
                    float(close_1515),
                    outcome_source,
                    now_ist().isoformat(),
                    trading_day.isoformat(),
                    instrument_key,
                ),
            )
        return cursor.rowcount == 1
