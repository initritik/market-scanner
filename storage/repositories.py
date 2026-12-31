"""Asynchronous repository layer wrapping all SQLite persistence operations."""

from __future__ import annotations

import json
import math
import sqlite3
from collections.abc import Collection, Mapping, Sequence
from datetime import date, datetime, time
from enum import StrEnum
from typing import Any
from uuid import uuid4

import aiosqlite

from common.clock import now_ist, to_ist
from common.errors import DataValidationError
from common.models import (
    ActiveTrade,
    Direction,
    GradedOutcome,
    Instrument,
    OptionLeg,
    Section,
    Signal,
    SignalStatus,
    TradeStatus,
)
from storage.db import Database

_BASELINE_COLUMNS: frozenset[str] = frozenset(
    {
        "instrument_key",
        "trade_date",
        "pdh",
        "pdl",
        "pdc",
        "sma20_volume",
        "ema20",
        "ema50",
        "sma200",
        "atr14",
        "return20_pct",
        "rs_vs_nifty20_pct",
        "rs_vs_sector20_pct",
        "previous_futures_oi",
        "rvol_baseline_volume",
        "is_complete",
        "updated_at",
    }
)

_BASELINE_OPTIONAL_COLUMNS: tuple[str, ...] = (
    "pdh",
    "pdl",
    "pdc",
    "sma20_volume",
    "ema20",
    "ema50",
    "sma200",
    "atr14",
    "return20_pct",
    "rs_vs_nifty20_pct",
    "rs_vs_sector20_pct",
    "previous_futures_oi",
    "rvol_baseline_volume",
)

_ALLOWED_TRADE_UPDATE_COLUMNS: frozenset[str] = frozenset(
    {
        "entry_price",
        "quantity",
        "sector",
        "product",
        "stop_loss",
        "target_1",
        "target_2",
        "legs_json",
        "live_pnl",
        "realized_pnl",
        "trail_state",
        "entry_price_source",
        "status",
        "closed_at",
        "exit_price",
    }
)


def _format_aware_timestamp(value: datetime) -> str:
    if not isinstance(value, datetime):
        raise DataValidationError(f"Expected datetime, got {type(value).__name__}.")
    if value.tzinfo is None or value.utcoffset() is None:
        raise DataValidationError("Timestamps stored in the database must be timezone-aware.")
    return value.isoformat()


def _parse_aware_timestamp(raw: str) -> datetime:
    iso_candidate = f"{raw[:-1]}+00:00" if raw.endswith(("Z", "z")) else raw
    parsed = datetime.fromisoformat(iso_candidate)
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise DataValidationError("Stored timestamp is missing timezone information.")
    return parsed


def _serialize_json(value: Mapping[str, Any] | list[Any], *, field_name: str) -> str:
    try:
        return json.dumps(value, allow_nan=False)
    except (TypeError, ValueError) as exc:
        raise DataValidationError(f"{field_name} must be strictly JSON serializable.") from exc


def _deserialize_json_dict(raw: str | None) -> dict[str, Any]:
    if not raw:
        return {}
    try:
        parsed = json.loads(raw)
    except json.JSONDecodeError as exc:
        raise DataValidationError("Corrupted JSON metadata in database.") from exc
    if not isinstance(parsed, dict):
        raise DataValidationError("Expected JSON object in database metadata column.")
    return parsed


def _serialize_legs(legs: Sequence[OptionLeg]) -> str:
    payload: list[dict[str, Any]] = []
    for leg in legs:
        if not isinstance(leg, OptionLeg):
            raise DataValidationError(f"Expected OptionLeg, got {type(leg).__name__}.")
        payload.append(
            {
                "instrument_key": leg.instrument_key,
                "trading_symbol": leg.trading_symbol,
                "expiry_date": leg.expiry_date.isoformat(),
                "strike_price": leg.strike_price,
                "option_type": leg.option_type,
                "side": leg.side,
                "delta": leg.delta,
                "iv": leg.iv,
                "ltp": leg.ltp,
                "bid_price": leg.bid_price,
                "ask_price": leg.ask_price,
                "volume": leg.volume,
                "oi": leg.oi,
                "prev_oi": leg.prev_oi,
                "lot_size": leg.lot_size,
                "quantity": leg.quantity,
                "entry_price": leg.entry_price,
            }
        )
    return _serialize_json(payload, field_name="legs")


def _deserialize_legs(raw: str | None) -> tuple[OptionLeg, ...]:
    if not raw:
        return ()
    try:
        parsed = json.loads(raw)
    except json.JSONDecodeError as exc:
        raise DataValidationError("Corrupted legs_json in database.") from exc
    if not isinstance(parsed, list):
        raise DataValidationError("Expected JSON array for legs_json.")
    legs: list[OptionLeg] = []
    for item in parsed:
        if not isinstance(item, dict):
            raise DataValidationError("Each option leg entry in legs_json must be an object.")
        legs.append(
            OptionLeg(
                instrument_key=item["instrument_key"],
                trading_symbol=item["trading_symbol"],
                expiry_date=date.fromisoformat(item["expiry_date"]),
                strike_price=item["strike_price"],
                option_type=item["option_type"],
                side=item["side"],
                delta=item.get("delta"),
                iv=item.get("iv"),
                ltp=item.get("ltp"),
                bid_price=item.get("bid_price"),
                ask_price=item.get("ask_price"),
                volume=item.get("volume", 0),
                oi=item.get("oi", 0),
                prev_oi=item.get("prev_oi", 0),
                lot_size=item.get("lot_size", 1),
                quantity=item.get("quantity", 1),
                entry_price=item.get("entry_price"),
            )
        )
    return tuple(legs)


def _row_to_instrument(row: aiosqlite.Row) -> Instrument:
    expiry_raw = row["expiry_date"]
    return Instrument(
        instrument_key=row["instrument_key"],
        segment=row["segment"],
        instrument_type=row["instrument_type"],
        exchange=row["exchange"],
        trading_symbol=row["trading_symbol"],
        name=row["name"],
        isin=row["isin"],
        underlying_symbol=row["underlying_symbol"],
        underlying_key=row["underlying_key"],
        expiry_date=date.fromisoformat(expiry_raw) if expiry_raw else None,
        lot_size=int(row["lot_size"]),
        tick_size=row["tick_size"],
        sector=row["sector"],
        sector_index_key=row["sector_index_key"],
        active=bool(row["active"]),
    )


def _row_to_signal(row: aiosqlite.Row) -> Signal:
    outcome_raw = row["graded_outcome"]
    sent_raw = row["alert_sent_at"] if "alert_sent_at" in row.keys() else None
    raw_score = row["score"]
    score: int | float = int(raw_score) if isinstance(raw_score, float) and raw_score.is_integer() else raw_score
    return Signal(
        id=row["id"],
        timestamp=_parse_aware_timestamp(row["timestamp"]),
        trading_day=date.fromisoformat(row["trading_day"]),
        section=Section(row["section"]),
        symbol=row["symbol"],
        instrument_key=row["instrument_key"],
        direction=Direction(row["direction"]),
        timeframe=row["timeframe"],
        score=score,
        entry_price=row["entry_price"],
        stop_loss=row["stop_loss"],
        target_1=row["target_1"],
        target_2=row["target_2"],
        suggested_qty=int(row["suggested_qty"]),
        metadata=_deserialize_json_dict(row["metadata_json"]),
        status=SignalStatus(row["status"]),
        graded_outcome=GradedOutcome(outcome_raw) if outcome_raw else None,
        alert_sent_at=_parse_aware_timestamp(sent_raw) if sent_raw else None,
    )


def _row_to_active_trade(row: aiosqlite.Row) -> ActiveTrade:
    return ActiveTrade(
        id=row["id"],
        signal_id=row["signal_id"],
        section=Section(row["section"]),
        symbol=row["symbol"],
        instrument_key=row["instrument_key"],
        direction=Direction(row["direction"]),
        product=row["product"],
        entry_price=row["entry_price"],
        quantity=int(row["quantity"]),
        sector=row["sector"],
        stop_loss=row["stop_loss"],
        target_1=row["target_1"],
        target_2=row["target_2"],
        legs=_deserialize_legs(row["legs_json"]),
        live_pnl=row["live_pnl"],
        realized_pnl=row["realized_pnl"],
        trail_state=row["trail_state"],
        status=TradeStatus(row["status"]),
    )


def _build_alert_key(signal: Signal) -> str:
    explicit = signal.metadata.get("alert_key")
    if isinstance(explicit, str) and explicit.strip():
        return explicit.strip()
    return (
        f"{signal.trading_day.isoformat()}:{signal.section.value}:"
        f"{signal.instrument_key}:{signal.direction.value}:"
        f"{signal.timeframe}:{signal.timestamp.isoformat()}"
    )


def _id_clause(identifier: int | str) -> tuple[str, int | str]:
    if isinstance(identifier, bool):
        raise DataValidationError("Identifier cannot be a boolean.")
    if isinstance(identifier, int):
        return "rowid = ?", identifier
    if isinstance(identifier, str) and identifier.strip():
        return "id = ?", identifier
    raise DataValidationError("Identifier must be a non-empty string or integer rowid.")


def _normalize_enum_value(value: str | StrEnum) -> str:
    if isinstance(value, StrEnum):
        return value.value
    if not isinstance(value, str) or not value.strip():
        raise DataValidationError("Value must be a non-empty string.")
    return value.strip().upper()


def _validate_finite_number(name: str, value: float | int) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise DataValidationError(f"{name} must be a finite number.")
    numeric = float(value)
    if not math.isfinite(numeric):
        raise DataValidationError(f"{name} must be finite.")
    return numeric


class ScannerRepository:
    """Async repository providing typed, parameterized persistence over SQLite."""

    def __init__(self, db: Database) -> None:
        self._db = db

    async def upsert_instruments(self, instruments: list[Instrument]) -> int:
        """Insert or update instruments in a single transaction; return row count."""
        if not instruments:
            return 0

        now_iso = _format_aware_timestamp(now_ist())
        sql = """
            INSERT INTO instruments (
                instrument_key, segment, instrument_type, exchange, trading_symbol,
                name, isin, underlying_symbol, underlying_key, expiry_date,
                lot_size, tick_size, sector, sector_index_key, active, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(instrument_key) DO UPDATE SET
                segment = excluded.segment,
                instrument_type = excluded.instrument_type,
                exchange = excluded.exchange,
                trading_symbol = excluded.trading_symbol,
                name = excluded.name,
                isin = excluded.isin,
                underlying_symbol = excluded.underlying_symbol,
                underlying_key = excluded.underlying_key,
                expiry_date = excluded.expiry_date,
                lot_size = excluded.lot_size,
                tick_size = excluded.tick_size,
                sector = excluded.sector,
                sector_index_key = excluded.sector_index_key,
                active = excluded.active,
                updated_at = excluded.updated_at
        """
        async with self._db.transaction() as conn:
            for inst in instruments:
                await conn.execute(
                    sql,
                    (
                        inst.instrument_key,
                        inst.segment,
                        inst.instrument_type,
                        inst.exchange,
                        inst.trading_symbol,
                        inst.name,
                        inst.isin,
                        inst.underlying_symbol,
                        inst.underlying_key,
                        inst.expiry_date.isoformat() if inst.expiry_date else None,
                        inst.lot_size,
                        inst.tick_size,
                        inst.sector,
                        inst.sector_index_key,
                        1 if inst.active else 0,
                        now_iso,
                    ),
                )
        return len(instruments)

    async def get_instrument(self, instrument_key: str) -> Instrument | None:
        """Fetch a single instrument by its instrument_key."""
        row = await self._db.fetch_one(
            "SELECT * FROM instruments WHERE instrument_key = ?",
            (instrument_key,),
        )
        return _row_to_instrument(row) if row is not None else None

    async def get_active_instruments(self, segment: str | None = None) -> list[Instrument]:
        """Return active instruments, optionally filtered by segment."""
        if segment is not None:
            rows = await self._db.fetch_all(
                "SELECT * FROM instruments WHERE active = 1 AND segment = ? ORDER BY trading_symbol",
                (segment,),
            )
        else:
            rows = await self._db.fetch_all(
                "SELECT * FROM instruments WHERE active = 1 ORDER BY segment, trading_symbol"
            )
        return [_row_to_instrument(row) for row in rows]

    async def get_open_trade_instrument_keys(self, *, include_underlyings: bool = True) -> set[str]:
        """Return unique instrument keys referenced by OPEN trades."""
        trades = await self.get_active_trades()
        keys: set[str] = set()
        for trade in trades:
            if trade.legs:
                for leg in trade.legs:
                    keys.add(leg.instrument_key)
                if include_underlyings:
                    keys.add(trade.instrument_key)
            else:
                keys.add(trade.instrument_key)
        return keys

    async def deactivate_instruments(
        self,
        *,
        keep_keys: set[str] | frozenset[str],
        protected_keys: set[str] | frozenset[str] = frozenset(),
        as_of: date,
        skip_option_deactivation_for_underlyings: set[str] | frozenset[str] = frozenset(),
    ) -> int:
        """Mark active instruments inactive when expired or absent from ``keep_keys``.

        Preserves all database rows/history, never deactivates ``protected_keys``,
        and leaves unexpired CE/PE contracts active when discovery failed for their underlying.
        """
        rows = await self._db.fetch_all(
            """
            SELECT instrument_key, segment, instrument_type, expiry_date, underlying_key
            FROM instruments
            WHERE active = 1
            """
        )
        to_deactivate: list[str] = []
        for row in rows:
            key = str(row["instrument_key"])
            if key in protected_keys:
                continue

            expiry_raw = row["expiry_date"]
            is_expired = bool(expiry_raw) and date.fromisoformat(str(expiry_raw)) < as_of
            if is_expired:
                to_deactivate.append(key)
                continue

            if key in keep_keys:
                continue

            if (
                row["segment"] in ("NSE_FO", "BSE_FO")
                and row["instrument_type"] in ("CE", "PE")
                and row["underlying_key"] in skip_option_deactivation_for_underlyings
            ):
                continue

            to_deactivate.append(key)

        if not to_deactivate:
            return 0

        now_iso = _format_aware_timestamp(now_ist())
        async with self._db.transaction() as conn:
            for key in to_deactivate:
                await conn.execute(
                    "UPDATE instruments SET active = 0, updated_at = ? WHERE instrument_key = ?",
                    (now_iso, key),
                )
        return len(to_deactivate)

    async def upsert_daily_baseline(self, baseline: dict[str, Any]) -> None:
        """Insert or update a daily baseline record."""
        if not isinstance(baseline, Mapping):
            raise DataValidationError("baseline must be a dictionary.")

        unknown = set(baseline.keys()) - _BASELINE_COLUMNS
        if unknown:
            raise DataValidationError(f"Unknown daily_baselines columns: {', '.join(sorted(unknown))}.")

        instrument_key = baseline.get("instrument_key")
        if not isinstance(instrument_key, str) or not instrument_key.strip():
            raise DataValidationError("baseline.instrument_key must be a non-empty string.")

        raw_trade_date = baseline.get("trade_date")
        if isinstance(raw_trade_date, date) and not isinstance(raw_trade_date, datetime):
            trade_date_iso = raw_trade_date.isoformat()
        elif isinstance(raw_trade_date, str) and raw_trade_date.strip():
            trade_date_iso = date.fromisoformat(raw_trade_date.strip()).isoformat()
        else:
            raise DataValidationError("baseline.trade_date must be a date or ISO date string.")

        raw_updated_at = baseline.get("updated_at")
        if raw_updated_at is None:
            updated_at_iso = _format_aware_timestamp(now_ist())
        elif isinstance(raw_updated_at, datetime):
            updated_at_iso = _format_aware_timestamp(raw_updated_at)
        elif isinstance(raw_updated_at, str) and raw_updated_at.strip():
            updated_at_iso = _format_aware_timestamp(_parse_aware_timestamp(raw_updated_at.strip()))
        else:
            raise DataValidationError("baseline.updated_at must be a timezone-aware datetime or ISO string.")

        is_complete = 1 if baseline.get("is_complete", False) else 0
        values = [baseline.get(col) for col in _BASELINE_OPTIONAL_COLUMNS]

        await self._db.execute(
            """
            INSERT INTO daily_baselines (
                instrument_key, trade_date,
                pdh, pdl, pdc, sma20_volume, ema20, ema50, sma200, atr14,
                return20_pct, rs_vs_nifty20_pct, rs_vs_sector20_pct, previous_futures_oi,
                rvol_baseline_volume, is_complete, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(instrument_key, trade_date) DO UPDATE SET
                pdh = excluded.pdh,
                pdl = excluded.pdl,
                pdc = excluded.pdc,
                sma20_volume = excluded.sma20_volume,
                ema20 = excluded.ema20,
                ema50 = excluded.ema50,
                sma200 = excluded.sma200,
                atr14 = excluded.atr14,
                return20_pct = excluded.return20_pct,
                rs_vs_nifty20_pct = excluded.rs_vs_nifty20_pct,
                rs_vs_sector20_pct = excluded.rs_vs_sector20_pct,
                previous_futures_oi = excluded.previous_futures_oi,
                rvol_baseline_volume = excluded.rvol_baseline_volume,
                is_complete = excluded.is_complete,
                updated_at = excluded.updated_at
            """,
            (instrument_key, trade_date_iso, *values, is_complete, updated_at_iso),
        )

    async def get_daily_baseline(self, instrument_key: str, trade_date: date) -> dict[str, Any] | None:
        """Fetch a daily baseline dictionary for the given instrument and date."""
        row = await self._db.fetch_one(
            "SELECT * FROM daily_baselines WHERE instrument_key = ? AND trade_date = ?",
            (instrument_key, trade_date.isoformat()),
        )
        if row is None:
            return None
        result = dict(row)
        result["is_complete"] = bool(result["is_complete"])
        return result

    async def count_daily_baselines(self, trade_date: date) -> int:
        """Return total number of daily_baselines rows stored for ``trade_date``."""
        row = await self._db.fetch_one(
            "SELECT COUNT(*) FROM daily_baselines WHERE trade_date = ?",
            (trade_date.isoformat(),),
        )
        return int(row[0]) if row is not None else 0

    async def upsert_intraday_volume_baseline(
        self,
        instrument_key: str,
        trade_date: date | str,
        cumulative_volume_by_minute: Mapping[str, float | int],
        *,
        sessions_used: int,
        is_complete: bool,
    ) -> None:
        """Upsert time-of-day cumulative 1m volume baseline for ``(instrument_key, trade_date)``."""
        if not isinstance(instrument_key, str) or not instrument_key.strip():
            raise DataValidationError("instrument_key must be a non-empty string.")
        if isinstance(trade_date, date) and not isinstance(trade_date, datetime):
            trade_date_iso = trade_date.isoformat()
        elif isinstance(trade_date, str) and trade_date.strip():
            trade_date_iso = date.fromisoformat(trade_date.strip()).isoformat()
        else:
            raise DataValidationError("trade_date must be a date or ISO date string.")
        if isinstance(sessions_used, bool) or not isinstance(sessions_used, int) or sessions_used < 0:
            raise DataValidationError("sessions_used must be a non-negative integer.")
        if not isinstance(cumulative_volume_by_minute, Mapping):
            raise DataValidationError("cumulative_volume_by_minute must be a mapping.")

        normalized_map: dict[str, float] = {}
        for minute_key, raw_val in cumulative_volume_by_minute.items():
            val = _validate_finite_number(f"cumulative_volume_by_minute[{minute_key}]", raw_val)
            if val < 0:
                raise DataValidationError(f"cumulative_volume_by_minute[{minute_key}] cannot be negative.")
            normalized_map[str(minute_key)] = val

        payload_json = _serialize_json(normalized_map, field_name="cumulative_volume_by_minute")
        updated_at_iso = _format_aware_timestamp(now_ist())
        await self._db.execute(
            """
            INSERT INTO intraday_volume_baselines (
                instrument_key, trade_date, cumulative_volume_json,
                sessions_used, is_complete, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?)
            ON CONFLICT(instrument_key, trade_date) DO UPDATE SET
                cumulative_volume_json = excluded.cumulative_volume_json,
                sessions_used = excluded.sessions_used,
                is_complete = excluded.is_complete,
                updated_at = excluded.updated_at
            """,
            (
                instrument_key.strip(),
                trade_date_iso,
                payload_json,
                sessions_used,
                1 if is_complete else 0,
                updated_at_iso,
            ),
        )

    async def get_intraday_volume_baseline(
        self,
        instrument_key: str,
        trade_date: date | str,
    ) -> dict[str, Any] | None:
        """Fetch time-of-day cumulative volume baseline for ``(instrument_key, trade_date)``."""
        if isinstance(trade_date, date) and not isinstance(trade_date, datetime):
            trade_date_iso = trade_date.isoformat()
        elif isinstance(trade_date, str) and trade_date.strip():
            trade_date_iso = date.fromisoformat(trade_date.strip()).isoformat()
        else:
            raise DataValidationError("trade_date must be a date or ISO date string.")
        row = await self._db.fetch_one(
            """
            SELECT instrument_key, trade_date, cumulative_volume_json,
                   sessions_used, is_complete, updated_at
            FROM intraday_volume_baselines
            WHERE instrument_key = ? AND trade_date = ?
            """,
            (instrument_key, trade_date_iso),
        )
        if row is None:
            return None
        parsed = _deserialize_json_dict(row["cumulative_volume_json"])
        return {
            "instrument_key": row["instrument_key"],
            "trade_date": row["trade_date"],
            "cumulative_volume_by_minute": {str(k): float(v) for k, v in parsed.items()},
            "sessions_used": int(row["sessions_used"]),
            "is_complete": bool(row["is_complete"]),
            "updated_at": row["updated_at"],
        }

    async def insert_signal_if_new(self, signal: Signal) -> tuple[Signal | None, bool]:
        """Insert a signal if its unique alert_key does not already exist.

        Returns ``(signal, True)`` when inserted, or ``(None, False)`` when
        skipped due to a duplicate ``alert_key``. Other integrity errors are re-raised.
        """
        alert_key = _build_alert_key(signal)
        timestamp_iso = _format_aware_timestamp(signal.timestamp)
        alert_sent_iso = _format_aware_timestamp(signal.alert_sent_at) if signal.alert_sent_at is not None else None
        metadata_json = _serialize_json(signal.metadata, field_name="metadata")

        try:
            await self._db.execute(
                """
                INSERT INTO signals_log (
                    id, timestamp, trading_day, section, symbol, instrument_key,
                    direction, score, timeframe, entry_price, stop_loss, target_1,
                    target_2, suggested_qty, metadata_json, status, graded_outcome,
                    alert_key, alert_sent_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    signal.id,
                    timestamp_iso,
                    signal.trading_day.isoformat(),
                    signal.section.value,
                    signal.symbol,
                    signal.instrument_key,
                    signal.direction.value,
                    float(signal.score),
                    signal.timeframe,
                    signal.entry_price,
                    signal.stop_loss,
                    signal.target_1,
                    signal.target_2,
                    signal.suggested_qty,
                    metadata_json,
                    signal.status.value,
                    signal.graded_outcome.value if signal.graded_outcome else None,
                    alert_key,
                    alert_sent_iso,
                ),
            )
            return signal, True
        except sqlite3.IntegrityError as exc:
            if "unique constraint failed: signals_log.alert_key" in str(exc).lower():
                return None, False
            raise

    @staticmethod
    def _extract_signal_sector(metadata: Mapping[str, Any]) -> str | None:
        raw = metadata.get("nifty_sector_name")
        if not (isinstance(raw, str) and raw.strip()):
            conc = metadata.get("sector_concentration")
            if isinstance(conc, Mapping):
                raw = conc.get("sector")
        if not (isinstance(raw, str) and raw.strip()):
            return None
        normalized = raw.strip().casefold()
        if normalized == "unknown" or normalized.endswith("(fallback)"):
            return None
        return normalized

    async def insert_intraday_signal_if_allowed(
        self,
        signal: Signal,
        *,
        max_per_day: int | None = None,
        max_per_sector_direction: int | None = None,
        max_before_midday: int | None = None,
        midday_start: time | None = None,
    ) -> tuple[Signal | None, str | None]:
        """Atomically enforce duplicate key, daily cap, pre-midday cap, and sector+direction cap, then insert.

        Returns ``(signal, None)`` when inserted, or ``(None, reason)`` where ``reason`` is
        ``"duplicate_alert"``, ``"daily_signal_cap"``, ``"pre_midday_signal_cap"``, or
        ``"sector_direction_cap"``.
        """
        alert_key = _build_alert_key(signal)
        trading_day_iso = signal.trading_day.isoformat()
        timestamp_iso = _format_aware_timestamp(signal.timestamp)
        alert_sent_iso = _format_aware_timestamp(signal.alert_sent_at) if signal.alert_sent_at is not None else None
        metadata_json = _serialize_json(signal.metadata, field_name="metadata")
        sector_norm = self._extract_signal_sector(signal.metadata)

        async with self._db.transaction() as conn:
            async with conn.execute(
                "SELECT 1 FROM signals_log WHERE alert_key = ? LIMIT 1",
                (alert_key,),
            ) as cursor:
                if await cursor.fetchone() is not None:
                    return None, "duplicate_alert"

            if max_per_day is not None and max_per_day > 0:
                async with conn.execute(
                    "SELECT COUNT(*) FROM signals_log WHERE trading_day = ? AND section = ?",
                    (trading_day_iso, Section.INTRADAY.value),
                ) as cursor:
                    row = await cursor.fetchone()
                if row is not None and int(row[0]) >= max_per_day:
                    return None, "daily_signal_cap"

            if (
                max_before_midday is not None
                and max_before_midday > 0
                and midday_start is not None
                and to_ist(signal.timestamp).timetz().replace(tzinfo=None) < midday_start
            ):
                async with conn.execute(
                    "SELECT timestamp FROM signals_log WHERE trading_day = ? AND section = ?",
                    (trading_day_iso, Section.INTRADAY.value),
                ) as cursor:
                    existing_ts_rows = await cursor.fetchall()
                pre_midday_count = 0
                for ts_row in existing_ts_rows:
                    parsed_ts = to_ist(_parse_aware_timestamp(str(ts_row["timestamp"])))
                    if parsed_ts.timetz().replace(tzinfo=None) < midday_start:
                        pre_midday_count += 1
                if pre_midday_count >= max_before_midday:
                    return None, "pre_midday_signal_cap"

            if (
                max_per_sector_direction is not None
                and max_per_sector_direction > 0
                and sector_norm is not None
            ):
                async with conn.execute(
                    """
                    SELECT metadata_json FROM signals_log
                    WHERE trading_day = ? AND section = ? AND direction = ?
                    """,
                    (trading_day_iso, Section.INTRADAY.value, signal.direction.value),
                ) as cursor:
                    existing_rows = await cursor.fetchall()
                same_sector_count = 0
                for existing in existing_rows:
                    existing_meta = _deserialize_json_dict(existing["metadata_json"])
                    if self._extract_signal_sector(existing_meta) == sector_norm:
                        same_sector_count += 1
                if same_sector_count >= max_per_sector_direction:
                    return None, "sector_direction_cap"

            try:
                await conn.execute(
                    """
                    INSERT INTO signals_log (
                        id, timestamp, trading_day, section, symbol, instrument_key,
                        direction, score, timeframe, entry_price, stop_loss, target_1,
                        target_2, suggested_qty, metadata_json, status, graded_outcome,
                        alert_key, alert_sent_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        signal.id,
                        timestamp_iso,
                        trading_day_iso,
                        signal.section.value,
                        signal.symbol,
                        signal.instrument_key,
                        signal.direction.value,
                        float(signal.score),
                        signal.timeframe,
                        signal.entry_price,
                        signal.stop_loss,
                        signal.target_1,
                        signal.target_2,
                        signal.suggested_qty,
                        metadata_json,
                        signal.status.value,
                        signal.graded_outcome.value if signal.graded_outcome else None,
                        alert_key,
                        alert_sent_iso,
                    ),
                )
            except sqlite3.IntegrityError as exc:
                if "unique constraint failed: signals_log.alert_key" in str(exc).lower():
                    return None, "duplicate_alert"
                raise
            return signal, None

    async def update_signal_status(self, signal_id: int | str, status: str | SignalStatus) -> None:
        """Update the lifecycle status of a persisted signal without deleting history."""
        normalized_status = SignalStatus(_normalize_enum_value(status)).value
        clause, value = _id_clause(signal_id)
        cursor = await self._db.execute(
            f"UPDATE signals_log SET status = ? WHERE {clause}",
            (normalized_status, value),
        )
        if cursor.rowcount == 0:
            raise DataValidationError(f"Signal not found for identifier: {signal_id}.")

    async def record_signal_alert_sent(self, signal_id: str, sent_at: datetime) -> bool:
        """Persist the first actual Telegram alert delivery timestamp for ``signal_id``."""
        if not isinstance(signal_id, str) or not signal_id.strip():
            raise DataValidationError("signal_id must be a non-empty string.")
        sent_iso = _format_aware_timestamp(sent_at)
        cursor = await self._db.execute(
            """
            UPDATE signals_log
            SET alert_sent_at = ?
            WHERE id = ? AND alert_sent_at IS NULL
            """,
            (sent_iso, signal_id.strip()),
        )
        return cursor.rowcount == 1

    async def get_signals_in_range(
        self,
        start_day: date,
        end_day: date,
        section: str | None = None,
    ) -> list[Signal]:
        """Return signals with ``start_day <= trading_day <= end_day``."""
        if section is not None:
            norm_section = Section(_normalize_enum_value(section)).value
            rows = await self._db.fetch_all(
                """
                SELECT * FROM signals_log
                WHERE trading_day >= ? AND trading_day <= ? AND section = ?
                ORDER BY trading_day ASC, timestamp ASC, rowid ASC
                """,
                (start_day.isoformat(), end_day.isoformat(), norm_section),
            )
        else:
            rows = await self._db.fetch_all(
                """
                SELECT * FROM signals_log
                WHERE trading_day >= ? AND trading_day <= ?
                ORDER BY trading_day ASC, timestamp ASC, rowid ASC
                """,
                (start_day.isoformat(), end_day.isoformat()),
            )
        return [_row_to_signal(row) for row in rows]

    async def get_signals(self, trading_day: date, section: str | None = None) -> list[Signal]:
        """Return signals for a trading day, optionally filtered by section."""
        if section is not None:
            norm_section = Section(_normalize_enum_value(section)).value
            rows = await self._db.fetch_all(
                """
                SELECT * FROM signals_log
                WHERE trading_day = ? AND section = ?
                ORDER BY timestamp ASC, rowid ASC
                """,
                (trading_day.isoformat(), norm_section),
            )
        else:
            rows = await self._db.fetch_all(
                """
                SELECT * FROM signals_log
                WHERE trading_day = ?
                ORDER BY timestamp ASC, rowid ASC
                """,
                (trading_day.isoformat(),),
            )
        return [_row_to_signal(row) for row in rows]

    async def get_signal_by_id(self, signal_id: str) -> Signal | None:
        """Fetch a single signal by its primary id."""
        row = await self._db.fetch_one(
            "SELECT * FROM signals_log WHERE id = ?",
            (signal_id,),
        )
        return _row_to_signal(row) if row is not None else None

    async def get_ungraded_signals(
        self,
        section: str | Section,
        *,
        up_to_day: date | None = None,
    ) -> list[Signal]:
        """Return signals for ``section`` whose ``graded_outcome`` is still NULL."""
        norm_section = Section(_normalize_enum_value(section)).value
        if up_to_day is not None:
            rows = await self._db.fetch_all(
                """
                SELECT * FROM signals_log
                WHERE section = ? AND graded_outcome IS NULL AND trading_day <= ?
                ORDER BY trading_day ASC, timestamp ASC, rowid ASC
                """,
                (norm_section, up_to_day.isoformat()),
            )
        else:
            rows = await self._db.fetch_all(
                """
                SELECT * FROM signals_log
                WHERE section = ? AND graded_outcome IS NULL
                ORDER BY trading_day ASC, timestamp ASC, rowid ASC
                """,
                (norm_section,),
            )
        return [_row_to_signal(row) for row in rows]

    async def update_signal_grade(
        self,
        signal_id: str,
        outcome: GradedOutcome | str,
        grading_details: Mapping[str, Any],
    ) -> bool:
        """Persist a final graded_outcome only if not already graded.

        Returns True when updated, or False if the signal was already finalized.
        """
        norm_outcome = GradedOutcome(_normalize_enum_value(outcome)).value
        async with self._db.transaction() as conn:
            async with conn.execute(
                "SELECT metadata_json, graded_outcome FROM signals_log WHERE id = ?",
                (signal_id,),
            ) as cursor:
                row = await cursor.fetchone()
            if row is None or row["graded_outcome"] is not None:
                return False

            metadata = _deserialize_json_dict(row["metadata_json"])
            metadata["grading"] = dict(grading_details)
            merged_json = _serialize_json(metadata, field_name="metadata")

            update_cursor = await conn.execute(
                """
                UPDATE signals_log
                SET graded_outcome = ?, metadata_json = ?
                WHERE id = ? AND graded_outcome IS NULL
                """,
                (norm_outcome, merged_json, signal_id),
            )
            return update_cursor.rowcount == 1

    async def create_active_trade(self, trade: ActiveTrade) -> int:
        """Atomically insert an active trade and mark its source signal as TAKEN."""
        legs_json = _serialize_legs(trade.legs)
        taken_at_iso = _format_aware_timestamp(now_ist())

        async with self._db.transaction() as conn:
            cursor = await conn.execute(
                """
                INSERT INTO active_trades (
                    id, signal_id, section, symbol, instrument_key, direction,
                    product, entry_price, quantity, sector, stop_loss, target_1,
                    target_2, legs_json, live_pnl, realized_pnl, trail_state,
                    entry_price_source, status, taken_at, closed_at, exit_price
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    trade.id,
                    trade.signal_id,
                    trade.section.value,
                    trade.symbol,
                    trade.instrument_key,
                    trade.direction.value,
                    trade.product,
                    trade.entry_price,
                    trade.quantity,
                    trade.sector,
                    trade.stop_loss,
                    trade.target_1,
                    trade.target_2,
                    legs_json,
                    trade.live_pnl,
                    trade.realized_pnl,
                    trade.trail_state,
                    None,
                    trade.status.value,
                    taken_at_iso,
                    None,
                    None,
                ),
            )
            trade_rowid = cursor.lastrowid
            if trade_rowid is None:
                raise DataValidationError("Failed to determine inserted active_trades rowid.")

            if trade.signal_id is not None:
                update_cursor = await conn.execute(
                    "UPDATE signals_log SET status = ? WHERE id = ?",
                    (SignalStatus.TAKEN.value, trade.signal_id),
                )
                if update_cursor.rowcount != 1:
                    raise DataValidationError(
                        f"Referenced signal '{trade.signal_id}' was not found; rolling back trade creation."
                    )

            return int(trade_rowid)

    async def get_active_trades(self, section: str | None = None) -> list[ActiveTrade]:
        """Return currently OPEN trades, optionally filtered by section."""
        if section is not None:
            norm_section = Section(_normalize_enum_value(section)).value
            rows = await self._db.fetch_all(
                """
                SELECT * FROM active_trades
                WHERE status = ? AND section = ?
                ORDER BY taken_at ASC, rowid ASC
                """,
                (TradeStatus.OPEN.value, norm_section),
            )
        else:
            rows = await self._db.fetch_all(
                """
                SELECT * FROM active_trades
                WHERE status = ?
                ORDER BY taken_at ASC, rowid ASC
                """,
                (TradeStatus.OPEN.value,),
            )
        return [_row_to_active_trade(row) for row in rows]

    async def update_trade_pnl(self, trade_id: int | str, live_pnl: float) -> None:
        """Update live unrealized PnL for an active trade."""
        numeric_pnl = _validate_finite_number("live_pnl", live_pnl)
        clause, value = _id_clause(trade_id)
        cursor = await self._db.execute(
            f"UPDATE active_trades SET live_pnl = ? WHERE {clause}",
            (numeric_pnl, value),
        )
        if cursor.rowcount == 0:
            raise DataValidationError(f"Active trade not found for identifier: {trade_id}.")

    async def update_trade(self, trade_id: int | str, updates: dict[str, Any]) -> None:
        """Update validated columns of an active trade using parameterized SQL."""
        if not isinstance(updates, Mapping) or not updates:
            raise DataValidationError("updates must be a non-empty dictionary.")

        prepared: dict[str, Any] = {}
        for key, raw_value in updates.items():
            if key == "legs":
                prepared["legs_json"] = _serialize_legs(raw_value)
                continue
            if key not in _ALLOWED_TRADE_UPDATE_COLUMNS:
                raise DataValidationError(f"Disallowed active_trades update column: {key}.")

            if isinstance(raw_value, StrEnum):
                prepared[key] = raw_value.value
            elif isinstance(raw_value, datetime):
                prepared[key] = _format_aware_timestamp(raw_value)
            elif isinstance(raw_value, date):
                prepared[key] = raw_value.isoformat()
            elif key == "legs_json" and isinstance(raw_value, list):
                prepared[key] = _serialize_json(raw_value, field_name="legs_json")
            elif key in ("live_pnl", "realized_pnl"):
                prepared[key] = _validate_finite_number(key, raw_value)
            elif key in ("entry_price", "stop_loss", "target_1", "target_2", "exit_price") and raw_value is not None:
                numeric = _validate_finite_number(key, raw_value)
                if numeric <= 0:
                    raise DataValidationError(f"{key} must be positive.")
                prepared[key] = numeric
            else:
                prepared[key] = raw_value

        set_sql = ", ".join(f"{col} = ?" for col in prepared)
        clause, id_value = _id_clause(trade_id)
        params = (*prepared.values(), id_value)
        cursor = await self._db.execute(
            f"UPDATE active_trades SET {set_sql} WHERE {clause}",
            params,
        )
        if cursor.rowcount == 0:
            raise DataValidationError(f"Active trade not found for identifier: {trade_id}.")

    async def get_sector_position_count(self, sector: str) -> int:
        """Count OPEN active trades belonging to the given sector."""
        row = await self._db.fetch_one(
            "SELECT COUNT(*) FROM active_trades WHERE sector = ? AND status = ?",
            (sector, TradeStatus.OPEN.value),
        )
        return int(row[0]) if row is not None else 0

    async def get_realized_pnl_for_day(self, trading_day: date) -> float:
        """Sum logged realized PnL for trades closed (or taken) on ``trading_day``."""
        prefix = f"{trading_day.isoformat()}%"
        row = await self._db.fetch_one(
            """
            SELECT COALESCE(SUM(realized_pnl), 0.0)
            FROM active_trades
            WHERE (closed_at IS NOT NULL AND closed_at LIKE ?)
               OR (closed_at IS NULL AND taken_at LIKE ?)
            """,
            (prefix, prefix),
        )
        return float(row[0]) if row is not None and row[0] is not None else 0.0

    async def get_trade_by_id(self, trade_id: str) -> ActiveTrade | None:
        """Fetch a single trade (open or closed) by its primary id."""
        row = await self._db.fetch_one(
            "SELECT * FROM active_trades WHERE id = ?",
            (trade_id,),
        )
        return _row_to_active_trade(row) if row is not None else None

    async def get_pnl_breakdown(self, trading_day: date) -> dict[str, Any]:
        """Return unrealized, realized, and combined P&L broken down by section."""
        prefix = f"{trading_day.isoformat()}%"
        by_section: dict[str, dict[str, float]] = {
            sec.value: {"unrealized": 0.0, "realized": 0.0} for sec in Section
        }

        open_rows = await self._db.fetch_all(
            "SELECT section, live_pnl FROM active_trades WHERE status = ?",
            (TradeStatus.OPEN.value,),
        )
        for row in open_rows:
            sec_key = str(row["section"])
            by_section.setdefault(sec_key, {"unrealized": 0.0, "realized": 0.0})
            by_section[sec_key]["unrealized"] += float(row["live_pnl"] or 0.0)

        realized_rows = await self._db.fetch_all(
            """
            SELECT section, realized_pnl FROM active_trades
            WHERE (closed_at IS NOT NULL AND closed_at LIKE ?)
               OR (closed_at IS NULL AND taken_at LIKE ?)
            """,
            (prefix, prefix),
        )
        for row in realized_rows:
            sec_key = str(row["section"])
            by_section.setdefault(sec_key, {"unrealized": 0.0, "realized": 0.0})
            by_section[sec_key]["realized"] += float(row["realized_pnl"] or 0.0)

        total_unrealized = sum(v["unrealized"] for v in by_section.values())
        total_realized = sum(v["realized"] for v in by_section.values())
        return {
            "trading_day": trading_day.isoformat(),
            "unrealized_pnl": total_unrealized,
            "realized_pnl": total_realized,
            "combined_pnl": total_unrealized + total_realized,
            "by_section": by_section,
        }

    async def mute_symbol(self, trading_day: date, section: str, symbol: str, reason: str) -> None:
        """Persist a symbol mute for a trading day and section."""
        norm_section = Section(_normalize_enum_value(section)).value
        norm_symbol = symbol.strip().upper()
        if not norm_symbol:
            raise DataValidationError("symbol must not be empty.")
        created_at = _format_aware_timestamp(now_ist())
        await self._db.execute(
            """
            INSERT INTO muted_symbols (trading_day, section, symbol, reason, created_at)
            VALUES (?, ?, ?, ?, ?)
            ON CONFLICT(trading_day, section, symbol) DO UPDATE SET
                reason = excluded.reason,
                created_at = excluded.created_at
            """,
            (trading_day.isoformat(), norm_section, norm_symbol, reason, created_at),
        )

    async def is_symbol_muted(self, trading_day: date, section: str, symbol: str) -> bool:
        """Return True if the symbol is muted for the given trading day and section."""
        norm_section = Section(_normalize_enum_value(section)).value
        norm_symbol = symbol.strip().upper()
        row = await self._db.fetch_one(
            """
            SELECT 1 FROM muted_symbols
            WHERE trading_day = ? AND section = ? AND symbol = ?
            LIMIT 1
            """,
            (trading_day.isoformat(), norm_section, norm_symbol),
        )
        return row is not None

    async def get_muted_symbols(self, trading_day: date) -> dict[str, frozenset[str]]:
        """Return muted symbols for ``trading_day`` grouped by section."""
        rows = await self._db.fetch_all(
            """
            SELECT section, symbol FROM muted_symbols
            WHERE trading_day = ?
            ORDER BY section ASC, symbol ASC
            """,
            (trading_day.isoformat(),),
        )
        grouped: dict[str, set[str]] = {}
        for row in rows:
            sec = str(row["section"])
            grouped.setdefault(sec, set()).add(str(row["symbol"]).strip().upper())
        return {sec: frozenset(syms) for sec, syms in grouped.items()}

    async def set_daily_control(
        self,
        trading_day: date,
        mute_all: bool | None = None,
        daily_loss_locked: bool | None = None,
    ) -> None:
        """Upsert daily control flags, preserving omitted (None) flags."""
        day_iso = trading_day.isoformat()
        updated_at = _format_aware_timestamp(now_ist())

        async with self._db.transaction() as conn:
            async with conn.execute(
                "SELECT mute_all, daily_loss_locked FROM daily_controls WHERE trading_day = ?",
                (day_iso,),
            ) as cursor:
                existing = await cursor.fetchone()

            next_mute_all = (
                bool(mute_all)
                if mute_all is not None
                else (bool(existing["mute_all"]) if existing is not None else False)
            )
            next_loss_locked = (
                bool(daily_loss_locked)
                if daily_loss_locked is not None
                else (bool(existing["daily_loss_locked"]) if existing is not None else False)
            )

            await conn.execute(
                """
                INSERT INTO daily_controls (trading_day, mute_all, daily_loss_locked, updated_at)
                VALUES (?, ?, ?, ?)
                ON CONFLICT(trading_day) DO UPDATE SET
                    mute_all = excluded.mute_all,
                    daily_loss_locked = excluded.daily_loss_locked,
                    updated_at = excluded.updated_at
                """,
                (day_iso, 1 if next_mute_all else 0, 1 if next_loss_locked else 0, updated_at),
            )

    async def get_daily_control(self, trading_day: date) -> dict[str, Any]:
        """Return daily control flags for a trading day (defaults when absent)."""
        day_iso = trading_day.isoformat()
        row = await self._db.fetch_one(
            "SELECT trading_day, mute_all, daily_loss_locked, updated_at FROM daily_controls WHERE trading_day = ?",
            (day_iso,),
        )
        if row is None:
            return {
                "trading_day": day_iso,
                "mute_all": False,
                "daily_loss_locked": False,
                "updated_at": None,
            }
        return {
            "trading_day": row["trading_day"],
            "mute_all": bool(row["mute_all"]),
            "daily_loss_locked": bool(row["daily_loss_locked"]),
            "updated_at": row["updated_at"],
        }

    async def save_fno_ban_status(
        self,
        trading_day: date,
        *,
        fetched_ok: bool,
        banned_symbols: Sequence[str] = (),
        error_message: str | None = None,
    ) -> None:
        """Upsert today's NSE F&O ban list and whether it was fetched successfully."""
        normalized = sorted({s.strip().upper() for s in banned_symbols if isinstance(s, str) and s.strip()})
        symbols_json = _serialize_json(normalized if fetched_ok else [], field_name="banned_symbols")
        updated_at = _format_aware_timestamp(now_ist())
        await self._db.execute(
            """
            INSERT INTO fno_ban_status (
                trading_day, fetched_ok, banned_symbols_json, error_message, updated_at
            ) VALUES (?, ?, ?, ?, ?)
            ON CONFLICT(trading_day) DO UPDATE SET
                fetched_ok = excluded.fetched_ok,
                banned_symbols_json = excluded.banned_symbols_json,
                error_message = excluded.error_message,
                updated_at = excluded.updated_at
            """,
            (
                trading_day.isoformat(),
                1 if fetched_ok else 0,
                symbols_json,
                error_message,
                updated_at,
            ),
        )

    async def get_fno_ban_status(self, trading_day: date) -> dict[str, Any]:
        """Return F&O ban status strictly for ``trading_day`` (never reuses earlier days)."""
        day_iso = trading_day.isoformat()
        row = await self._db.fetch_one(
            """
            SELECT trading_day, fetched_ok, banned_symbols_json, error_message, updated_at
            FROM fno_ban_status
            WHERE trading_day = ?
            """,
            (day_iso,),
        )
        if row is None:
            return {
                "trading_day": day_iso,
                "status": "MISSING",
                "fetched_ok": False,
                "banned_symbols": frozenset(),
                "count": 0,
                "error_message": None,
                "updated_at": None,
            }

        fetched_ok = bool(row["fetched_ok"])
        if not fetched_ok:
            return {
                "trading_day": row["trading_day"],
                "status": "FAILED",
                "fetched_ok": False,
                "banned_symbols": frozenset(),
                "count": 0,
                "error_message": row["error_message"],
                "updated_at": row["updated_at"],
            }

        try:
            parsed = json.loads(row["banned_symbols_json"] or "[]")
        except json.JSONDecodeError as exc:
            raise DataValidationError("Corrupted banned_symbols_json in fno_ban_status.") from exc
        if not isinstance(parsed, list):
            raise DataValidationError("Expected JSON list for banned_symbols_json in fno_ban_status.")
        symbols = frozenset(str(s).strip().upper() for s in parsed if str(s).strip())
        return {
            "trading_day": row["trading_day"],
            "status": "OK",
            "fetched_ok": True,
            "banned_symbols": symbols,
            "count": len(symbols),
            "error_message": None,
            "updated_at": row["updated_at"],
        }

    async def save_iv_snapshot(
        self,
        underlying_key: str,
        expiry_date: date,
        snapshot_date: date,
        atm_iv: float,
    ) -> None:
        """Upsert an ATM implied volatility snapshot."""
        numeric_iv = _validate_finite_number("atm_iv", atm_iv)
        if numeric_iv < 0:
            raise DataValidationError("atm_iv cannot be negative.")
        created_at = _format_aware_timestamp(now_ist())
        await self._db.execute(
            """
            INSERT INTO option_iv_history (
                underlying_key, expiry_date, snapshot_date, atm_iv, created_at
            ) VALUES (?, ?, ?, ?, ?)
            ON CONFLICT(underlying_key, expiry_date, snapshot_date) DO UPDATE SET
                atm_iv = excluded.atm_iv,
                created_at = excluded.created_at
            """,
            (
                underlying_key,
                expiry_date.isoformat(),
                snapshot_date.isoformat(),
                numeric_iv,
                created_at,
            ),
        )

    async def get_iv_history(
        self,
        underlying_key: str,
        expiry_date: date,
        limit: int = 252,
    ) -> list[float]:
        """Return up to ``limit`` most recent ATM IV values ordered chronologically (oldest to newest)."""
        if isinstance(limit, bool) or not isinstance(limit, int) or limit <= 0:
            raise DataValidationError("limit must be a positive integer.")
        rows = await self._db.fetch_all(
            """
            SELECT atm_iv FROM option_iv_history
            WHERE underlying_key = ? AND expiry_date = ?
            ORDER BY snapshot_date DESC
            LIMIT ?
            """,
            (underlying_key, expiry_date.isoformat(), limit),
        )
        return [float(row["atm_iv"]) for row in reversed(rows)]

    async def save_futures_oi(
        self,
        instrument_key: str,
        symbol: str,
        expiry_date: date,
        trading_day: date,
        closing_price: float,
        open_interest: float,
    ) -> None:
        """Upsert end-of-day futures closing price and open interest."""
        price = _validate_finite_number("closing_price", closing_price)
        if price <= 0:
            raise DataValidationError("closing_price must be positive.")
        oi_val = _validate_finite_number("open_interest", open_interest)
        if oi_val < 0:
            raise DataValidationError("open_interest cannot be negative.")
        stored_oi: int | float = int(oi_val) if oi_val.is_integer() else oi_val
        created_at = _format_aware_timestamp(now_ist())
        await self._db.execute(
            """
            INSERT INTO futures_oi_history (
                symbol, instrument_key, expiry_date, trading_day,
                closing_price, open_interest, created_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(instrument_key, trading_day) DO UPDATE SET
                symbol = excluded.symbol,
                expiry_date = excluded.expiry_date,
                closing_price = excluded.closing_price,
                open_interest = excluded.open_interest,
                created_at = excluded.created_at
            """,
            (
                symbol,
                instrument_key,
                expiry_date.isoformat(),
                trading_day.isoformat(),
                price,
                stored_oi,
                created_at,
            ),
        )

    async def get_latest_futures_oi(
        self,
        instrument_key: str,
        *,
        before_date: date,
    ) -> dict[str, Any] | None:
        """Return the most recent futures OI snapshot strictly before ``before_date``."""
        row = await self._db.fetch_one(
            """
            SELECT symbol, instrument_key, expiry_date, trading_day, closing_price, open_interest
            FROM futures_oi_history
            WHERE instrument_key = ? AND trading_day < ?
            ORDER BY trading_day DESC
            LIMIT 1
            """,
            (instrument_key, before_date.isoformat()),
        )
        return dict(row) if row is not None else None

    async def get_job_status(self, run_key: str) -> str | None:
        """Return the stored status for ``run_key``, or None if absent."""
        if not run_key.strip():
            raise DataValidationError("run_key must be a non-empty string.")
        row = await self._db.fetch_one(
            "SELECT status FROM job_runs WHERE run_key = ?",
            (run_key.strip(),),
        )
        return str(row["status"]) if row is not None else None

    async def mark_running_jobs_interrupted(
        self,
        trading_day: date | None = None,
    ) -> list[str]:
        """Mark jobs left in RUNNING state by a prior crash as FAILED so they can retry.

        When ``trading_day`` is provided, only keys ending in ``:YYYY-MM-DD`` for that
        date are updated. Returns the list of affected ``run_key`` values.
        """
        finished_at = _format_aware_timestamp(now_ist())
        detail_json = _serialize_json({"error": "interrupted_by_restart"}, field_name="details")
        async with self._db.transaction() as conn:
            if trading_day is not None:
                suffix = f"%:{trading_day.isoformat()}"
                async with conn.execute(
                    "SELECT run_key FROM job_runs WHERE status = 'RUNNING' AND run_key LIKE ?",
                    (suffix,),
                ) as cursor:
                    keys = [str(row["run_key"]) for row in await cursor.fetchall()]
                if keys:
                    await conn.execute(
                        """
                        UPDATE job_runs
                        SET status = 'FAILED', finished_at = ?, detail_json = ?
                        WHERE status = 'RUNNING' AND run_key LIKE ?
                        """,
                        (finished_at, detail_json, suffix),
                    )
            else:
                async with conn.execute(
                    "SELECT run_key FROM job_runs WHERE status = 'RUNNING'"
                ) as cursor:
                    keys = [str(row["run_key"]) for row in await cursor.fetchall()]
                if keys:
                    await conn.execute(
                        """
                        UPDATE job_runs
                        SET status = 'FAILED', finished_at = ?, detail_json = ?
                        WHERE status = 'RUNNING'
                        """,
                        (finished_at, detail_json),
                    )
        return sorted(keys)

    async def start_job(
        self,
        job_name: str,
        run_key: str,
        *,
        retry_statuses: Collection[str] = (),
    ) -> int | None:
        """Record the start of a job run; return None if ``run_key`` already exists.

        By default, any existing row for ``run_key`` blocks a duplicate run (including
        ``RUNNING``). Pass ``retry_statuses`` (e.g. ``("FAILED",)``) to atomically
        reclaim an existing row whose status is in that allowlist.
        """
        if not job_name.strip() or not run_key.strip():
            raise DataValidationError("job_name and run_key must be non-empty strings.")
        norm_name = job_name.strip()
        norm_key = run_key.strip()
        job_id = f"job-{uuid4().hex}"
        started_at = _format_aware_timestamp(now_ist())
        allowed_retry = tuple(sorted({s.strip().upper() for s in retry_statuses if s and s.strip()}))
        try:
            cursor = await self._db.execute(
                """
                INSERT INTO job_runs (id, job_name, run_key, status, started_at, detail_json)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                (job_id, norm_name, norm_key, "RUNNING", started_at, "{}"),
            )
            return int(cursor.lastrowid) if cursor.lastrowid is not None else None
        except sqlite3.IntegrityError as exc:
            if "unique constraint failed: job_runs.run_key" not in str(exc).lower():
                raise
            if not allowed_retry:
                return None
            placeholders = ", ".join("?" for _ in allowed_retry)
            async with self._db.transaction() as conn:
                upd = await conn.execute(
                    f"""
                    UPDATE job_runs
                    SET job_name = ?, status = 'RUNNING', started_at = ?, finished_at = NULL, detail_json = '{{}}'
                    WHERE run_key = ? AND UPPER(status) IN ({placeholders})
                    """,
                    (norm_name, started_at, norm_key, *allowed_retry),
                )
                if upd.rowcount != 1:
                    return None
                async with conn.execute(
                    "SELECT rowid FROM job_runs WHERE run_key = ?",
                    (norm_key,),
                ) as row_cursor:
                    row = await row_cursor.fetchone()
                return int(row[0]) if row is not None else None

    async def finish_job(
        self,
        job_id: int | str,
        status: str,
        details: dict[str, Any] | None = None,
    ) -> None:
        """Mark a job run finished with status and JSON-serialized details."""
        if not status.strip():
            raise DataValidationError("status must be a non-empty string.")
        finished_at = _format_aware_timestamp(now_ist())
        detail_json = _serialize_json(details if details is not None else {}, field_name="details")
        clause, value = _id_clause(job_id)
        cursor = await self._db.execute(
            f"UPDATE job_runs SET status = ?, finished_at = ?, detail_json = ? WHERE {clause}",
            (status.strip(), finished_at, detail_json, value),
        )
        if cursor.rowcount == 0:
            raise DataValidationError(f"Job run not found for identifier: {job_id}.")

    async def record_first_breakout(
        self,
        trading_day: date,
        instrument_key: str,
        direction: str | Direction,
        breakout_at: datetime,
    ) -> datetime:
        """Persist the earliest breakout 1m bar timestamp for ``(day, key, direction)``."""
        norm_dir = Direction(_normalize_enum_value(direction)).value
        norm_key = instrument_key.strip()
        if not norm_key:
            raise DataValidationError("instrument_key must be a non-empty string.")
        ts_iso = _format_aware_timestamp(breakout_at)
        day_iso = trading_day.isoformat()
        async with self._db.transaction() as conn:
            async with conn.execute(
                """
                SELECT first_breakout_at FROM intraday_breakouts
                WHERE trading_day = ? AND instrument_key = ? AND direction = ?
                """,
                (day_iso, norm_key, norm_dir),
            ) as cursor:
                row = await cursor.fetchone()
            if row is None:
                await conn.execute(
                    """
                    INSERT INTO intraday_breakouts (trading_day, instrument_key, direction, first_breakout_at)
                    VALUES (?, ?, ?, ?)
                    """,
                    (day_iso, norm_key, norm_dir, ts_iso),
                )
                return breakout_at
            existing_dt = _parse_aware_timestamp(str(row["first_breakout_at"]))
            if breakout_at < existing_dt:
                await conn.execute(
                    """
                    UPDATE intraday_breakouts
                    SET first_breakout_at = ?
                    WHERE trading_day = ? AND instrument_key = ? AND direction = ?
                    """,
                    (ts_iso, day_iso, norm_key, norm_dir),
                )
                return breakout_at
            return existing_dt

    async def get_first_breakout(
        self,
        trading_day: date,
        instrument_key: str,
        direction: str | Direction,
    ) -> datetime | None:
        """Return the earliest recorded breakout timestamp for ``(day, key, direction)``."""
        norm_dir = Direction(_normalize_enum_value(direction)).value
        row = await self._db.fetch_one(
            """
            SELECT first_breakout_at FROM intraday_breakouts
            WHERE trading_day = ? AND instrument_key = ? AND direction = ?
            """,
            (trading_day.isoformat(), instrument_key.strip(), norm_dir),
        )
        return _parse_aware_timestamp(str(row["first_breakout_at"])) if row is not None else None

    async def get_breakouts_for_day(self, trading_day: date) -> dict[tuple[str, str], datetime]:
        """Return all persisted first-breakout timestamps for ``trading_day``."""
        rows = await self._db.fetch_all(
            """
            SELECT instrument_key, direction, first_breakout_at FROM intraday_breakouts
            WHERE trading_day = ?
            """,
            (trading_day.isoformat(),),
        )
        return {
            (str(row["instrument_key"]), str(row["direction"])): _parse_aware_timestamp(str(row["first_breakout_at"]))
            for row in rows
        }

    async def get_graded_intraday_signals(self) -> list[Signal]:
        """Return all delivered, non-invalidated intraday signals with a graded outcome."""
        rows = await self._db.fetch_all(
            """
            SELECT * FROM signals_log
            WHERE section = ?
              AND alert_sent_at IS NOT NULL
              AND graded_outcome IS NOT NULL
              AND status NOT IN (?, ?)
            ORDER BY trading_day ASC, timestamp ASC, rowid ASC
            """,
            (
                Section.INTRADAY.value,
                SignalStatus.GAP_INVALIDATED.value,
                SignalStatus.INVALIDATED.value,
            ),
        )
        return [_row_to_signal(row) for row in rows]

    async def get_seen_top_opportunity_ids(self, trading_day: date) -> set[str]:
        """Return signal IDs already recorded as seen by the 15m top-opportunities digest."""
        rows = await self._db.fetch_all(
            "SELECT signal_id FROM top_opportunities_seen WHERE trading_day = ?",
            (trading_day.isoformat(),),
        )
        return {str(row["signal_id"]) for row in rows}

    async def mark_top_opportunities_seen(
        self,
        trading_day: date,
        signal_ids: Sequence[str],
        seen_at: datetime,
    ) -> None:
        """Persist signal IDs processed by the 15m top-opportunities digest (idempotent)."""
        if not signal_ids:
            return
        day_iso = trading_day.isoformat()
        seen_iso = _format_aware_timestamp(seen_at)
        async with self._db.transaction() as conn:
            for sid in signal_ids:
                if not isinstance(sid, str) or not sid.strip():
                    continue
                await conn.execute(
                    """
                    INSERT OR IGNORE INTO top_opportunities_seen (trading_day, signal_id, seen_at)
                    VALUES (?, ?, ?)
                    """,
                    (day_iso, sid.strip(), seen_iso),
                )

    async def record_intraday_candidate(self, candidate: Mapping[str, Any]) -> bool:
        """Persist an intraday breakout candidate (at most one row per symbol, direction, minute).

        Returns ``True`` if inserted, or ``False`` if ignored due to the uniqueness constraint.
        """
        if not isinstance(candidate, Mapping):
            raise DataValidationError("candidate must be a mapping.")

        cand_id = str(candidate.get("id") or f"cand-intra-{uuid4().hex}").strip()
        if not cand_id:
            raise DataValidationError("candidate.id must be a non-empty string.")

        raw_ts = candidate.get("timestamp")
        if not isinstance(raw_ts, datetime):
            raise DataValidationError("candidate.timestamp must be a timezone-aware datetime.")
        ts_min = raw_ts.replace(second=0, microsecond=0)
        ts_iso = _format_aware_timestamp(ts_min)

        raw_candle_ts = candidate.get("signal_candle_time")
        if not isinstance(raw_candle_ts, datetime):
            raise DataValidationError("candidate.signal_candle_time must be a timezone-aware datetime.")
        candle_ts_iso = _format_aware_timestamp(raw_candle_ts.replace(second=0, microsecond=0))

        raw_day = candidate.get("trading_day")
        if isinstance(raw_day, date) and not isinstance(raw_day, datetime):
            day_iso = raw_day.isoformat()
        elif isinstance(raw_day, str) and raw_day.strip():
            day_iso = date.fromisoformat(raw_day.strip()).isoformat()
        else:
            raise DataValidationError("candidate.trading_day must be a date or ISO date string.")

        symbol = str(candidate.get("symbol") or "").strip().upper()
        instrument_key = str(candidate.get("instrument_key") or "").strip()
        if not symbol or not instrument_key:
            raise DataValidationError("candidate.symbol and candidate.instrument_key are required.")

        direction = Direction(_normalize_enum_value(candidate["direction"])).value
        score = _validate_finite_number("candidate.score", candidate["score"])

        def _opt_num(name: str) -> float | None:
            val = candidate.get(name)
            if val is None:
                return None
            return _validate_finite_number(f"candidate.{name}", val)

        entry_price = _opt_num("entry_price")
        trigger_level = _opt_num("trigger_level")
        stop_loss = _opt_num("stop_loss")
        target_1 = _opt_num("target_1")
        raw_qty = candidate.get("suggested_qty", 0)
        if isinstance(raw_qty, bool) or not isinstance(raw_qty, int) or raw_qty < 0:
            raise DataValidationError("candidate.suggested_qty must be a non-negative integer.")
        sector = candidate.get("sector")
        if sector is not None and not isinstance(sector, str):
            sector = str(sector)

        features = candidate.get("features") or {}
        gates = candidate.get("gates") or {}
        if not isinstance(features, Mapping) or not isinstance(gates, Mapping):
            raise DataValidationError("candidate.features and candidate.gates must be mappings.")
        features_json = _serialize_json(dict(features), field_name="features")
        gates_json = _serialize_json(dict(gates), field_name="gates")

        alerted = 1 if candidate.get("alerted") else 0
        skip_reason = candidate.get("skip_reason")
        if skip_reason is not None:
            skip_reason = str(skip_reason)
        signal_id = candidate.get("signal_id")
        if signal_id is not None:
            signal_id = str(signal_id)

        cursor = await self._db.execute(
            """
            INSERT OR IGNORE INTO intraday_candidates (
                id, timestamp, signal_candle_time, trading_day, symbol,
                instrument_key, direction, score, entry_price, trigger_level,
                stop_loss, target_1, suggested_qty, sector, features_json,
                gates_json, alerted, skip_reason, signal_id
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                cand_id,
                ts_iso,
                candle_ts_iso,
                day_iso,
                symbol,
                instrument_key,
                direction,
                score,
                entry_price,
                trigger_level,
                stop_loss,
                target_1,
                raw_qty,
                sector,
                features_json,
                gates_json,
                alerted,
                skip_reason,
                signal_id,
            ),
        )
        return cursor.rowcount == 1

    async def get_intraday_candidates(
        self,
        *,
        start_day: date | None = None,
        end_day: date | None = None,
    ) -> list[dict[str, Any]]:
        """Return logged intraday candidates ordered chronologically."""
        clauses: list[str] = []
        params: list[Any] = []
        if start_day is not None:
            clauses.append("trading_day >= ?")
            params.append(start_day.isoformat())
        if end_day is not None:
            clauses.append("trading_day <= ?")
            params.append(end_day.isoformat())
        where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        rows = await self._db.fetch_all(
            f"""
            SELECT * FROM intraday_candidates
            {where_sql}
            ORDER BY trading_day ASC, timestamp ASC, id ASC
            """,
            tuple(params),
        )
        results: list[dict[str, Any]] = []
        for row in rows:
            raw_score = row["score"]
            score: int | float = int(raw_score) if isinstance(raw_score, float) and raw_score.is_integer() else raw_score
            results.append(
                {
                    "id": str(row["id"]),
                    "timestamp": _parse_aware_timestamp(str(row["timestamp"])),
                    "signal_candle_time": _parse_aware_timestamp(str(row["signal_candle_time"])),
                    "trading_day": date.fromisoformat(str(row["trading_day"])),
                    "symbol": str(row["symbol"]),
                    "instrument_key": str(row["instrument_key"]),
                    "direction": Direction(str(row["direction"])),
                    "score": score,
                    "entry_price": float(row["entry_price"]) if row["entry_price"] is not None else None,
                    "trigger_level": float(row["trigger_level"]) if row["trigger_level"] is not None else None,
                    "stop_loss": float(row["stop_loss"]) if row["stop_loss"] is not None else None,
                    "target_1": float(row["target_1"]) if row["target_1"] is not None else None,
                    "suggested_qty": int(row["suggested_qty"]),
                    "sector": str(row["sector"]) if row["sector"] is not None else None,
                    "features": _deserialize_json_dict(row["features_json"]),
                    "gates": _deserialize_json_dict(row["gates_json"]),
                    "alerted": bool(row["alerted"]),
                    "skip_reason": str(row["skip_reason"]) if row["skip_reason"] is not None else None,
                    "signal_id": str(row["signal_id"]) if row["signal_id"] is not None else None,
                }
            )
        return results
