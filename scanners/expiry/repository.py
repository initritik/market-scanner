"""Asynchronous SQLite repository exclusively for isolated expiry-day tables."""

from __future__ import annotations

import json
import sqlite3
from collections.abc import Mapping, Sequence
from datetime import date, datetime
from typing import Any

import aiosqlite

from common.errors import DataValidationError
from scanners.expiry.models import ExpiryPosition, ExpiryPositionLeg
from storage.db import Database


def _dumps(value: Any) -> str:
    return json.dumps(value, allow_nan=False)


def _loads_dict(raw: str | None) -> dict[str, Any]:
    if not raw:
        return {}
    return dict(json.loads(raw))


def _loads_list(raw: str | None) -> list[dict[str, Any]]:
    if not raw:
        return []
    return list(json.loads(raw))


def _parse_ts(raw: str | None) -> datetime | None:
    if not raw:
        return None
    return datetime.fromisoformat(raw)


def _row_to_leg(row: aiosqlite.Row) -> ExpiryPositionLeg:
    return ExpiryPositionLeg(
        id=str(row["id"]),
        position_id=str(row["position_id"]),
        leg_number=int(row["leg_number"]),
        instrument_key=str(row["instrument_key"]),
        trading_symbol=str(row["trading_symbol"]),
        exchange=str(row["exchange"]),
        option_type=str(row["option_type"]),
        side=str(row["side"]),
        strike_price=float(row["strike_price"]),
        expiry_date=date.fromisoformat(str(row["expiry_date"])),
        lot_size=int(row["lot_size"]),
        planned_lots=int(row["planned_lots"]),
        taken_lots=int(row["taken_lots"]),
        entry_price=float(row["entry_price"]),
        stop_price=row["stop_price"],
        min_target_price=row["min_target_price"],
        target_price=row["target_price"],
        trailed_to_min_target=bool(row["trailed_to_min_target"]),
        status=str(row["status"]),
        exit_price=row["exit_price"],
        realized_pnl=float(row["realized_pnl"] or 0.0),
        closed_at=_parse_ts(row["closed_at"]),
    )


def _row_to_position(row: aiosqlite.Row, legs: Sequence[ExpiryPositionLeg]) -> ExpiryPosition:
    entry_range_raw = row["entry_range_json"]
    return ExpiryPosition(
        id=str(row["id"]),
        recommendation_id=row["recommendation_id"],
        trading_day=date.fromisoformat(str(row["trading_day"])),
        index_symbol=str(row["index_symbol"]),
        index_key=str(row["index_key"]),
        expiry_date=date.fromisoformat(str(row["expiry_date"])),
        exchange=str(row["exchange"]),
        strategy_name=str(row["strategy_name"]),
        direction=str(row["direction"]),
        entry_spot=row["entry_spot"],
        planned_legs=_loads_list(row["planned_legs_json"]),
        entry_range=json.loads(entry_range_raw) if entry_range_raw else None,
        basket=_loads_dict(row["basket_json"]),
        status=str(row["status"]),
        realized_pnl=float(row["realized_pnl"] or 0.0),
        last_status_sent_at=_parse_ts(row["last_status_sent_at"]),
        last_immediate_key=row["last_immediate_key"],
        opened_at=_parse_ts(row["opened_at"]),
        closed_at=_parse_ts(row["closed_at"]),
        legs=tuple(legs),
    )


class ExpiryRepository:
    """Isolated persistence over expiry_* tables (never touches signals_log or active_trades)."""

    def __init__(self, db: Database) -> None:
        self._db = db

    async def insert_recommendation_if_new(self, rec: Mapping[str, Any]) -> bool:
        try:
            await self._db.execute(
                """
                INSERT INTO expiry_recommendations (
                    id, trading_day, index_symbol, index_key, expiry_date,
                    created_at, valid_until, decision, strategy_name, direction,
                    checks_passed, checks_total, checks_json, legs_json,
                    inputs_json, basket_json, shadow_mode, sent_to_telegram,
                    status, alert_key
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    str(rec["id"]),
                    str(rec["trading_day"]),
                    str(rec["index_symbol"]),
                    str(rec["index_key"]),
                    str(rec["expiry_date"]),
                    str(rec["created_at"]),
                    str(rec["valid_until"]),
                    str(rec["decision"]),
                    rec.get("strategy_name"),
                    rec.get("direction"),
                    int(rec["checks_passed"]),
                    int(rec["checks_total"]),
                    _dumps(rec["checks"]),
                    _dumps(rec.get("legs") or []),
                    _dumps(rec["inputs"]),
                    _dumps(rec.get("basket") or {}),
                    1 if rec.get("shadow_mode") else 0,
                    1 if rec.get("sent_to_telegram") else 0,
                    str(rec.get("status") or ("NO_TRADE" if rec["decision"] == "NO_TRADE" else "ACTIVE")),
                    str(rec["alert_key"]),
                ),
            )
            return True
        except sqlite3.IntegrityError as exc:
            if "unique constraint failed: expiry_recommendations.alert_key" in str(exc).lower():
                return False
            raise

    async def get_recommendation(self, rec_id: str) -> dict[str, Any] | None:
        row = await self._db.fetch_one("SELECT * FROM expiry_recommendations WHERE id = ?", (rec_id,))
        if row is None:
            return None
        idx_key = str(row["index_key"])
        return {
            "id": str(row["id"]),
            "trading_day": str(row["trading_day"]),
            "index_symbol": str(row["index_symbol"]),
            "index_key": idx_key,
            "exchange": "BSE" if idx_key.upper().startswith("BSE") else "NSE",
            "expiry_date": str(row["expiry_date"]),
            "created_at": str(row["created_at"]),
            "valid_until": str(row["valid_until"]),
            "decision": str(row["decision"]),
            "strategy_name": row["strategy_name"],
            "direction": row["direction"],
            "checks_passed": int(row["checks_passed"]),
            "checks_total": int(row["checks_total"]),
            "checks": _loads_list(row["checks_json"]),
            "legs": _loads_list(row["legs_json"]),
            "inputs": _loads_dict(row["inputs_json"]),
            "basket": _loads_dict(row["basket_json"]),
            "shadow_mode": bool(row["shadow_mode"]),
            "sent_to_telegram": bool(row["sent_to_telegram"]),
            "status": str(row["status"]),
            "outcome_15m": _loads_dict(row["outcome_15m_json"]) if row["outcome_15m_json"] else None,
            "outcome_30m": _loads_dict(row["outcome_30m_json"]) if row["outcome_30m_json"] else None,
            "outcome_60m": _loads_dict(row["outcome_60m_json"]) if row["outcome_60m_json"] else None,
            "outcome_1515": _loads_dict(row["outcome_1515_json"]) if row["outcome_1515_json"] else None,
        }

    async def list_recommendations(self, trading_day: date) -> list[dict[str, Any]]:
        rows = await self._db.fetch_all(
            "SELECT id FROM expiry_recommendations WHERE trading_day = ? ORDER BY created_at ASC",
            (trading_day.isoformat(),),
        )
        out: list[dict[str, Any]] = []
        for row in rows:
            rec = await self.get_recommendation(str(row["id"]))
            if rec is not None:
                out.append(rec)
        return out

    async def mark_recommendation_status(self, rec_id: str, status: str) -> None:
        await self._db.execute(
            "UPDATE expiry_recommendations SET status = ? WHERE id = ?",
            (status, rec_id),
        )

    async def mark_recommendation_sent(self, rec_id: str) -> None:
        await self._db.execute(
            "UPDATE expiry_recommendations SET sent_to_telegram = 1 WHERE id = ?",
            (rec_id,),
        )

    async def update_recommendation_outcome(self, rec_id: str, horizon: str, payload: Mapping[str, Any]) -> None:
        col_map = {
            "15m": "outcome_15m_json",
            "30m": "outcome_30m_json",
            "60m": "outcome_60m_json",
            "1515": "outcome_1515_json",
        }
        col = col_map.get(horizon)
        if col is None:
            raise DataValidationError(f"Unsupported outcome horizon: {horizon}")
        await self._db.execute(
            f"UPDATE expiry_recommendations SET {col} = ? WHERE id = ? AND {col} IS NULL",
            (_dumps(dict(payload)), rec_id),
        )

    async def save_oi_snapshot(
        self,
        *,
        trading_day: date,
        index_symbol: str,
        expiry_date: str,
        captured_at: datetime,
        snapshot: Mapping[str, Any],
    ) -> None:
        await self._db.execute(
            """
            INSERT OR REPLACE INTO expiry_oi_snapshots (
                trading_day, index_symbol, expiry_date, captured_at,
                spot, pcr, atm_iv, atm_straddle, india_vix, max_pain,
                call_wall, put_wall, atm_oi_total
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                trading_day.isoformat(),
                index_symbol,
                expiry_date,
                captured_at.isoformat(),
                float(snapshot["spot"]),
                snapshot.get("pcr"),
                snapshot.get("atm_iv"),
                snapshot.get("atm_straddle"),
                snapshot.get("india_vix"),
                snapshot.get("max_pain"),
                snapshot.get("call_wall"),
                snapshot.get("put_wall"),
                snapshot.get("atm_oi_total"),
            ),
        )

    async def get_oi_snapshots(self, trading_day: date, index_symbol: str) -> list[dict[str, Any]]:
        rows = await self._db.fetch_all(
            """
            SELECT * FROM expiry_oi_snapshots
            WHERE trading_day = ? AND index_symbol = ?
            ORDER BY captured_at ASC
            """,
            (trading_day.isoformat(), index_symbol),
        )
        return [dict(r) for r in rows]

    async def get_session(self, trading_day: date) -> dict[str, Any]:
        row = await self._db.fetch_one(
            "SELECT * FROM expiry_sessions WHERE trading_day = ?",
            (trading_day.isoformat(),),
        )
        if row is None:
            return {
                "trading_day": trading_day.isoformat(),
                "recommendations_stopped": False,
                "stopped_reason": None,
                "daily_realized_pnl_inr": 0.0,
                "updated_at": None,
            }
        return {
            "trading_day": str(row["trading_day"]),
            "recommendations_stopped": bool(row["recommendations_stopped"]),
            "stopped_reason": row["stopped_reason"],
            "daily_realized_pnl_inr": float(row["daily_realized_pnl_inr"] or 0.0),
            "updated_at": row["updated_at"],
        }

    async def upsert_session(
        self,
        trading_day: date,
        now_dt: datetime,
        *,
        recommendations_stopped: bool | None = None,
        stopped_reason: str | None = None,
        add_realized_pnl: float = 0.0,
    ) -> dict[str, Any]:
        current = await self.get_session(trading_day)
        next_stopped = current["recommendations_stopped"] if recommendations_stopped is None else bool(recommendations_stopped)
        next_reason = current["stopped_reason"] if stopped_reason is None else stopped_reason
        next_pnl = float(current["daily_realized_pnl_inr"]) + float(add_realized_pnl)
        await self._db.execute(
            """
            INSERT INTO expiry_sessions (
                trading_day, recommendations_stopped, stopped_reason, daily_realized_pnl_inr, updated_at
            ) VALUES (?, ?, ?, ?, ?)
            ON CONFLICT(trading_day) DO UPDATE SET
                recommendations_stopped = excluded.recommendations_stopped,
                stopped_reason = excluded.stopped_reason,
                daily_realized_pnl_inr = excluded.daily_realized_pnl_inr,
                updated_at = excluded.updated_at
            """,
            (
                trading_day.isoformat(),
                1 if next_stopped else 0,
                next_reason,
                next_pnl,
                now_dt.isoformat(),
            ),
        )
        return await self.get_session(trading_day)

    async def create_position(
        self,
        position: ExpiryPosition,
        *,
        now_dt: datetime,
    ) -> None:
        async with self._db.transaction() as conn:
            await conn.execute(
                """
                INSERT INTO expiry_positions (
                    id, recommendation_id, trading_day, index_symbol, index_key,
                    expiry_date, exchange, strategy_name, direction, entry_spot,
                    planned_legs_json, entry_range_json, basket_json, status,
                    realized_pnl, opened_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    position.id,
                    position.recommendation_id,
                    position.trading_day.isoformat(),
                    position.index_symbol,
                    position.index_key,
                    position.expiry_date.isoformat(),
                    position.exchange,
                    position.strategy_name,
                    position.direction,
                    position.entry_spot,
                    _dumps(position.planned_legs),
                    _dumps(position.entry_range) if position.entry_range is not None else None,
                    _dumps(position.basket),
                    position.status,
                    position.realized_pnl,
                    now_dt.isoformat(),
                ),
            )
            for leg in position.legs:
                await conn.execute(
                    """
                    INSERT INTO expiry_position_legs (
                        id, position_id, leg_number, instrument_key, trading_symbol,
                        exchange, option_type, side, strike_price, expiry_date,
                        lot_size, planned_lots, taken_lots, entry_price,
                        stop_price, min_target_price, target_price,
                        trailed_to_min_target, status, realized_pnl
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        leg.id,
                        position.id,
                        leg.leg_number,
                        leg.instrument_key,
                        leg.trading_symbol,
                        leg.exchange,
                        leg.option_type,
                        leg.side,
                        leg.strike_price,
                        leg.expiry_date.isoformat(),
                        leg.lot_size,
                        leg.planned_lots,
                        leg.taken_lots,
                        leg.entry_price,
                        leg.stop_price,
                        leg.min_target_price,
                        leg.target_price,
                        1 if leg.trailed_to_min_target else 0,
                        leg.status,
                        leg.realized_pnl,
                    ),
                )
            if position.recommendation_id is not None:
                await conn.execute(
                    "UPDATE expiry_recommendations SET status = 'TAKEN' WHERE id = ?",
                    (position.recommendation_id,),
                )

    async def get_open_positions(self, trading_day: date | None = None) -> list[ExpiryPosition]:
        if trading_day is not None:
            rows = await self._db.fetch_all(
                "SELECT * FROM expiry_positions WHERE status = 'OPEN' AND trading_day = ? ORDER BY opened_at ASC",
                (trading_day.isoformat(),),
            )
        else:
            rows = await self._db.fetch_all(
                "SELECT * FROM expiry_positions WHERE status = 'OPEN' ORDER BY opened_at ASC"
            )
        positions: list[ExpiryPosition] = []
        for row in rows:
            leg_rows = await self._db.fetch_all(
                "SELECT * FROM expiry_position_legs WHERE position_id = ? ORDER BY leg_number ASC",
                (row["id"],),
            )
            positions.append(_row_to_position(row, [_row_to_leg(lr) for lr in leg_rows]))
        return positions

    async def get_position(self, position_id: str) -> ExpiryPosition | None:
        row = await self._db.fetch_one("SELECT * FROM expiry_positions WHERE id = ?", (position_id,))
        if row is None:
            return None
        leg_rows = await self._db.fetch_all(
            "SELECT * FROM expiry_position_legs WHERE position_id = ? ORDER BY leg_number ASC",
            (position_id,),
        )
        return _row_to_position(row, [_row_to_leg(lr) for lr in leg_rows])

    async def update_leg(self, leg_id: str, updates: Mapping[str, Any]) -> None:
        allowed = {
            "taken_lots",
            "entry_price",
            "stop_price",
            "min_target_price",
            "trailed_to_min_target",
            "status",
            "exit_price",
            "realized_pnl",
            "closed_at",
        }
        cols: list[str] = []
        vals: list[Any] = []
        for k, v in updates.items():
            if k not in allowed:
                raise DataValidationError(f"Disallowed expiry_position_legs column: {k}")
            if isinstance(v, datetime):
                v = v.isoformat()
            elif k == "trailed_to_min_target":
                v = 1 if v else 0
            cols.append(f"{k} = ?")
            vals.append(v)
        if not cols:
            return
        vals.append(leg_id)
        await self._db.execute(
            f"UPDATE expiry_position_legs SET {', '.join(cols)} WHERE id = ?",
            tuple(vals),
        )

    async def update_position(self, position_id: str, updates: Mapping[str, Any]) -> None:
        allowed = {
            "status",
            "realized_pnl",
            "basket_json",
            "last_status_sent_at",
            "last_immediate_key",
            "closed_at",
        }
        cols: list[str] = []
        vals: list[Any] = []
        for k, v in updates.items():
            if k not in allowed:
                raise DataValidationError(f"Disallowed expiry_positions column: {k}")
            if isinstance(v, datetime):
                v = v.isoformat()
            elif k == "basket_json" and not isinstance(v, str):
                v = _dumps(v)
            cols.append(f"{k} = ?")
            vals.append(v)
        if not cols:
            return
        vals.append(position_id)
        await self._db.execute(
            f"UPDATE expiry_positions SET {', '.join(cols)} WHERE id = ?",
            tuple(vals),
        )
