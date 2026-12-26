"""Strongly typed shared domain models using standard-library dataclasses and enums."""

from __future__ import annotations

import json
import math
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import date, datetime
from enum import StrEnum
from typing import Any

from common.errors import DataValidationError

_VALID_OPTION_TYPES = frozenset({"CE", "PE"})
_VALID_OPTION_SIDES = frozenset({"BUY", "SELL"})


class Section(StrEnum):
    """Scanner module classification."""

    INTRADAY = "INTRADAY"
    SWING = "SWING"
    FNO = "FNO"


class Direction(StrEnum):
    """Directional bias of a signal or trade."""

    BULLISH = "BULLISH"
    BEARISH = "BEARISH"


class SignalStatus(StrEnum):
    """Lifecycle status of a generated signal."""

    GENERATED = "GENERATED"
    ALERTED = "ALERTED"
    IGNORED = "IGNORED"
    TAKEN = "TAKEN"
    GAP_INVALIDATED = "GAP_INVALIDATED"
    INVALIDATED = "INVALIDATED"
    CLOSED = "CLOSED"
    EXPIRED = "EXPIRED"


class GradedOutcome(StrEnum):
    """Historical evaluation outcome for a signal."""

    TARGET_HIT = "TARGET_HIT"
    STOP_LOSS_HIT = "STOP_LOSS_HIT"
    EXPIRED = "EXPIRED"
    NOT_TRIGGERED = "NOT_TRIGGERED"
    AMBIGUOUS = "AMBIGUOUS"


class TradeStatus(StrEnum):
    """Execution tracking status for an active trade."""

    OPEN = "OPEN"
    CLOSED = "CLOSED"


class TradeAction(StrEnum):
    """Recommended management action for an open trade."""

    NONE = "NONE"
    TRAIL_SL_TO_COST = "TRAIL_SL_TO_COST"
    EXIT_NOW = "EXIT_NOW"


def _require_non_empty_str(name: str, value: object) -> str:
    if not isinstance(value, str) or not value.strip():
        raise DataValidationError(f"{name} must be a non-empty string.")
    return value


def _validate_int(name: str, value: object, *, minimum: int | None = None, allow_none: bool = False) -> int | None:
    if value is None:
        if allow_none:
            return None
        raise DataValidationError(f"{name} must be an integer, got None.")
    if isinstance(value, bool) or not isinstance(value, int):
        raise DataValidationError(f"{name} must be an integer, got {type(value).__name__}.")
    if minimum is not None and value < minimum:
        raise DataValidationError(f"{name} must be >= {minimum}, got {value}.")
    return value


def _validate_finite_float(name: str, value: object, *, allow_none: bool = False) -> float | None:
    if value is None:
        if allow_none:
            return None
        raise DataValidationError(f"{name} must be a finite number, got None.")
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise DataValidationError(f"{name} must be a number, got {type(value).__name__}.")
    numeric = float(value)
    if not math.isfinite(numeric):
        raise DataValidationError(f"{name} must be finite, got {value}.")
    return numeric


def _validate_positive_price(name: str, value: object, *, allow_none: bool = False) -> float | None:
    numeric = _validate_finite_float(name, value, allow_none=allow_none)
    if numeric is None:
        return None
    if numeric <= 0:
        raise DataValidationError(f"{name} must be positive and finite, got {numeric}.")
    return numeric


def _validate_aware_datetime(name: str, value: object) -> datetime:
    if not isinstance(value, datetime):
        raise DataValidationError(f"{name} must be a datetime, got {type(value).__name__}.")
    if value.tzinfo is None or value.utcoffset() is None:
        raise DataValidationError(f"{name} must be timezone-aware.")
    return value


def _validate_date(name: str, value: object, *, allow_none: bool = False) -> date | None:
    if value is None:
        if allow_none:
            return None
        raise DataValidationError(f"{name} must be a date, got None.")
    if not isinstance(value, date):
        raise DataValidationError(f"{name} must be a date, got {type(value).__name__}.")
    return value


def _validate_enum(name: str, value: object, enum_cls: type[StrEnum], *, allow_none: bool = False) -> Any:
    if value is None:
        if allow_none:
            return None
        raise DataValidationError(f"{name} must be an instance of {enum_cls.__name__}, got None.")
    if not isinstance(value, enum_cls):
        raise DataValidationError(
            f"{name} must be an instance of {enum_cls.__name__}, got {type(value).__name__}."
        )
    return value


def _validate_json_metadata(value: object) -> dict[str, Any]:
    if not isinstance(value, Mapping):
        raise DataValidationError("metadata must be a mapping.")
    copied = dict(value)
    try:
        json.dumps(copied, allow_nan=False)
    except (TypeError, ValueError) as exc:
        raise DataValidationError("metadata must be strictly JSON serializable (no NaN/Infinity).") from exc
    return copied


@dataclass(frozen=True, slots=True)
class Instrument:
    """Normalized tradeable instrument or index record."""

    instrument_key: str
    segment: str
    instrument_type: str
    exchange: str
    trading_symbol: str
    name: str
    isin: str | None = None
    underlying_symbol: str | None = None
    underlying_key: str | None = None
    expiry_date: date | None = None
    lot_size: int = 1
    tick_size: float | None = None
    sector: str | None = None
    sector_index_key: str | None = None
    active: bool = True
    freeze_quantity: int | None = None

    def __post_init__(self) -> None:
        _require_non_empty_str("instrument_key", self.instrument_key)
        _require_non_empty_str("segment", self.segment)
        _require_non_empty_str("instrument_type", self.instrument_type)
        _require_non_empty_str("exchange", self.exchange)
        _require_non_empty_str("trading_symbol", self.trading_symbol)
        _require_non_empty_str("name", self.name)
        _validate_date("expiry_date", self.expiry_date, allow_none=True)
        _validate_int("lot_size", self.lot_size, minimum=1)
        tick_size = _validate_positive_price("tick_size", self.tick_size, allow_none=True)
        object.__setattr__(self, "tick_size", tick_size)
        if not isinstance(self.active, bool):
            raise DataValidationError("active must be a boolean.")
        _validate_int("freeze_quantity", self.freeze_quantity, minimum=0, allow_none=True)


@dataclass(frozen=True, slots=True)
class Candle:
    """OHLCV(+OI) bar with a timezone-aware exchange timestamp."""

    instrument_key: str
    timestamp: datetime
    interval: str
    open: float
    high: float
    low: float
    close: float
    volume: int
    vwap: float | None = None
    oi_open: int | None = None
    oi_close: int | None = None
    oi_delta: int | None = None

    def __post_init__(self) -> None:
        _require_non_empty_str("instrument_key", self.instrument_key)
        _validate_aware_datetime("timestamp", self.timestamp)
        _require_non_empty_str("interval", self.interval)

        open_p = _validate_positive_price("open", self.open)
        high_p = _validate_positive_price("high", self.high)
        low_p = _validate_positive_price("low", self.low)
        close_p = _validate_positive_price("close", self.close)
        assert open_p is not None and high_p is not None and low_p is not None and close_p is not None

        if high_p < low_p:
            raise DataValidationError("high must be greater than or equal to low.")
        if high_p < max(open_p, close_p):
            raise DataValidationError("high must be greater than or equal to open and close.")
        if low_p > min(open_p, close_p):
            raise DataValidationError("low must be less than or equal to open and close.")

        object.__setattr__(self, "open", open_p)
        object.__setattr__(self, "high", high_p)
        object.__setattr__(self, "low", low_p)
        object.__setattr__(self, "close", close_p)

        _validate_int("volume", self.volume, minimum=0)
        object.__setattr__(self, "vwap", _validate_positive_price("vwap", self.vwap, allow_none=True))
        _validate_int("oi_open", self.oi_open, minimum=0, allow_none=True)
        _validate_int("oi_close", self.oi_close, minimum=0, allow_none=True)
        _validate_int("oi_delta", self.oi_delta, allow_none=True)


@dataclass(frozen=True, slots=True)
class Tick:
    """Real-time market tick snapshot."""

    instrument_key: str
    timestamp: datetime
    ltp: float
    atp: float | None = None
    vtt: int | None = None
    oi: int | None = None
    previous_close: float | None = None
    volume_delta: int | None = None
    bid_price: float | None = None
    ask_price: float | None = None
    bid_qty: int | None = None
    ask_qty: int | None = None
    received_at: datetime | None = None

    def __post_init__(self) -> None:
        _require_non_empty_str("instrument_key", self.instrument_key)
        _validate_aware_datetime("timestamp", self.timestamp)
        object.__setattr__(self, "ltp", _validate_positive_price("ltp", self.ltp))
        object.__setattr__(self, "atp", _validate_positive_price("atp", self.atp, allow_none=True))
        object.__setattr__(
            self, "previous_close", _validate_positive_price("previous_close", self.previous_close, allow_none=True)
        )
        object.__setattr__(self, "bid_price", _validate_positive_price("bid_price", self.bid_price, allow_none=True))
        object.__setattr__(self, "ask_price", _validate_positive_price("ask_price", self.ask_price, allow_none=True))
        _validate_int("vtt", self.vtt, minimum=0, allow_none=True)
        _validate_int("oi", self.oi, minimum=0, allow_none=True)
        _validate_int("volume_delta", self.volume_delta, minimum=0, allow_none=True)
        _validate_int("bid_qty", self.bid_qty, minimum=0, allow_none=True)
        _validate_int("ask_qty", self.ask_qty, minimum=0, allow_none=True)
        if self.received_at is not None:
            _validate_aware_datetime("received_at", self.received_at)


@dataclass(frozen=True, slots=True)
class OptionLeg:
    """Single option contract leg within an F&O strategy or trade."""

    instrument_key: str
    trading_symbol: str
    expiry_date: date
    strike_price: float
    option_type: str
    side: str
    delta: float | None = None
    iv: float | None = None
    ltp: float | None = None
    bid_price: float | None = None
    ask_price: float | None = None
    volume: int = 0
    oi: int = 0
    prev_oi: int = 0
    lot_size: int = 1
    quantity: int = 1
    entry_price: float | None = None

    def __post_init__(self) -> None:
        _require_non_empty_str("instrument_key", self.instrument_key)
        _require_non_empty_str("trading_symbol", self.trading_symbol)
        _validate_date("expiry_date", self.expiry_date)
        object.__setattr__(self, "strike_price", _validate_positive_price("strike_price", self.strike_price))

        norm_option_type = _require_non_empty_str("option_type", self.option_type).strip().upper()
        if norm_option_type not in _VALID_OPTION_TYPES:
            raise DataValidationError(f"option_type must be CE or PE, got '{self.option_type}'.")
        object.__setattr__(self, "option_type", norm_option_type)

        norm_side = _require_non_empty_str("side", self.side).strip().upper()
        if norm_side not in _VALID_OPTION_SIDES:
            raise DataValidationError(f"side must be BUY or SELL, got '{self.side}'.")
        object.__setattr__(self, "side", norm_side)

        delta = _validate_finite_float("delta", self.delta, allow_none=True)
        if delta is not None and not (-1.0 <= delta <= 1.0):
            raise DataValidationError(f"delta must be within [-1.0, 1.0], got {delta}.")
        object.__setattr__(self, "delta", delta)

        iv = _validate_finite_float("iv", self.iv, allow_none=True)
        if iv is not None and iv < 0.0:
            raise DataValidationError(f"iv must be non-negative, got {iv}.")
        object.__setattr__(self, "iv", iv)

        ltp = _validate_positive_price("ltp", self.ltp, allow_none=True)
        bid = _validate_positive_price("bid_price", self.bid_price, allow_none=True)
        ask = _validate_positive_price("ask_price", self.ask_price, allow_none=True)
        entry = _validate_positive_price("entry_price", self.entry_price, allow_none=True)
        if bid is not None and ask is not None and ask < bid:
            raise DataValidationError("ask_price must be greater than or equal to bid_price.")

        object.__setattr__(self, "ltp", ltp)
        object.__setattr__(self, "bid_price", bid)
        object.__setattr__(self, "ask_price", ask)
        object.__setattr__(self, "entry_price", entry)

        _validate_int("volume", self.volume, minimum=0)
        _validate_int("oi", self.oi, minimum=0)
        _validate_int("prev_oi", self.prev_oi, minimum=0)

        lot_size = _validate_int("lot_size", self.lot_size, minimum=1)
        quantity = _validate_int("quantity", self.quantity, minimum=1)
        assert lot_size is not None and quantity is not None
        if quantity % lot_size != 0:
            raise DataValidationError(
                f"quantity ({quantity}) must be a positive multiple of lot_size ({lot_size})."
            )


@dataclass(frozen=True, slots=True)
class Signal:
    """Validated scanner alert candidate."""

    id: str
    timestamp: datetime
    trading_day: date
    section: Section
    symbol: str
    instrument_key: str
    direction: Direction
    timeframe: str
    score: int | float
    entry_price: float
    stop_loss: float | None = None
    target_1: float | None = None
    target_2: float | None = None
    suggested_qty: int = 1
    metadata: dict[str, Any] = field(default_factory=dict)
    status: SignalStatus = SignalStatus.GENERATED
    graded_outcome: GradedOutcome | None = None
    alert_sent_at: datetime | None = None

    def __post_init__(self) -> None:
        _require_non_empty_str("id", self.id)
        _validate_aware_datetime("timestamp", self.timestamp)
        _validate_date("trading_day", self.trading_day)
        _validate_enum("section", self.section, Section)
        _require_non_empty_str("symbol", self.symbol)
        _require_non_empty_str("instrument_key", self.instrument_key)
        _validate_enum("direction", self.direction, Direction)
        _require_non_empty_str("timeframe", self.timeframe)

        score = _validate_finite_float("score", self.score)
        assert score is not None
        if isinstance(self.score, int) and not isinstance(self.score, bool):
            object.__setattr__(self, "score", self.score)
        else:
            object.__setattr__(self, "score", score)

        object.__setattr__(self, "entry_price", _validate_positive_price("entry_price", self.entry_price))
        object.__setattr__(
            self, "stop_loss", _validate_positive_price("stop_loss", self.stop_loss, allow_none=True)
        )
        object.__setattr__(
            self, "target_1", _validate_positive_price("target_1", self.target_1, allow_none=True)
        )
        object.__setattr__(
            self, "target_2", _validate_positive_price("target_2", self.target_2, allow_none=True)
        )
        _validate_int("suggested_qty", self.suggested_qty, minimum=0)
        object.__setattr__(self, "metadata", _validate_json_metadata(self.metadata))
        _validate_enum("status", self.status, SignalStatus)
        _validate_enum("graded_outcome", self.graded_outcome, GradedOutcome, allow_none=True)
        if self.alert_sent_at is not None:
            _validate_aware_datetime("alert_sent_at", self.alert_sent_at)


@dataclass(frozen=True, slots=True)
class ActiveTrade:
    """Tracked manual position derived from a scanner signal."""

    id: str
    signal_id: str | None
    section: Section
    symbol: str
    instrument_key: str
    direction: Direction
    product: str
    entry_price: float
    quantity: int
    sector: str | None = None
    stop_loss: float | None = None
    target_1: float | None = None
    target_2: float | None = None
    legs: tuple[OptionLeg, ...] = ()
    live_pnl: float = 0.0
    realized_pnl: float = 0.0
    trail_state: str = "INITIAL"
    status: TradeStatus = TradeStatus.OPEN

    def __post_init__(self) -> None:
        _require_non_empty_str("id", self.id)
        if self.signal_id is not None:
            _require_non_empty_str("signal_id", self.signal_id)
        _validate_enum("section", self.section, Section)
        _require_non_empty_str("symbol", self.symbol)
        _require_non_empty_str("instrument_key", self.instrument_key)
        _validate_enum("direction", self.direction, Direction)
        _require_non_empty_str("product", self.product)

        object.__setattr__(self, "entry_price", _validate_positive_price("entry_price", self.entry_price))
        _validate_int("quantity", self.quantity, minimum=1)
        object.__setattr__(
            self, "stop_loss", _validate_positive_price("stop_loss", self.stop_loss, allow_none=True)
        )
        object.__setattr__(
            self, "target_1", _validate_positive_price("target_1", self.target_1, allow_none=True)
        )
        object.__setattr__(
            self, "target_2", _validate_positive_price("target_2", self.target_2, allow_none=True)
        )

        if isinstance(self.legs, (str, bytes)) or not isinstance(self.legs, Sequence):
            raise DataValidationError("legs must be a sequence of OptionLeg objects.")
        legs_tuple = tuple(self.legs)
        for leg in legs_tuple:
            if not isinstance(leg, OptionLeg):
                raise DataValidationError(f"All items in legs must be OptionLeg, got {type(leg).__name__}.")
        object.__setattr__(self, "legs", legs_tuple)

        object.__setattr__(self, "live_pnl", _validate_finite_float("live_pnl", self.live_pnl))
        object.__setattr__(self, "realized_pnl", _validate_finite_float("realized_pnl", self.realized_pnl))
        _require_non_empty_str("trail_state", self.trail_state)
        _validate_enum("status", self.status, TradeStatus)
