"""Domain models for the isolated expiry-day options module."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date, datetime
from enum import StrEnum
from typing import Any


class ExpiryVerdict(StrEnum):
    """Deterministic monitoring verdicts ordered by priority (first match wins)."""

    DATA_STALE = "DATA STALE: check Kite now"
    EXIT_NOW = "EXIT NOW"
    BOOK_PROFIT = "BOOK PROFIT"
    EXIT_AT_MIN_TARGET = "EXIT at minimum target or better"
    ADD = "ADD"
    WAIT_HOLD = "WAIT/HOLD"


@dataclass(frozen=True, slots=True)
class ExpiryCheckResult:
    """Result of one named expiry-day check (pass/fail + details)."""

    name: str
    passed: bool
    summary: str
    details: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "passed": self.passed,
            "summary": self.summary,
            "details": dict(self.details),
        }


@dataclass(frozen=True, slots=True)
class ExpiryLegPlan:
    """One leg in a 0..4-leg expiry-day recommendation (BUY hedges numbered first)."""

    leg_number: int
    instrument_key: str
    trading_symbol: str
    exchange: str
    option_type: str
    side: str
    strike_price: float
    expiry_date: str
    lot_size: int
    lots: int
    limit_price_low: float
    limit_price_high: float
    reference_price: float
    stop_price: float | None = None
    min_target_price: float | None = None
    target_price: float | None = None
    max_loss_inr: float = 0.0
    delta: float | None = None
    iv: float | None = None
    gamma: float | None = None
    theta: float | None = None
    bid_price: float | None = None
    ask_price: float | None = None
    oi: int | None = None
    volume: int | None = None
    bid_qty: int | None = None
    ask_qty: int | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "leg_number": self.leg_number,
            "instrument_key": self.instrument_key,
            "trading_symbol": self.trading_symbol,
            "exchange": self.exchange,
            "option_type": self.option_type,
            "side": self.side,
            "strike_price": self.strike_price,
            "expiry_date": self.expiry_date,
            "lot_size": self.lot_size,
            "lots": self.lots,
            "limit_price_low": self.limit_price_low,
            "limit_price_high": self.limit_price_high,
            "reference_price": self.reference_price,
            "stop_price": self.stop_price,
            "min_target_price": self.min_target_price,
            "target_price": self.target_price,
            "max_loss_inr": self.max_loss_inr,
            "delta": self.delta,
            "iv": self.iv,
            "gamma": self.gamma,
            "theta": self.theta,
            "bid_price": self.bid_price,
            "ask_price": self.ask_price,
            "oi": self.oi,
            "volume": self.volume,
            "bid_qty": self.bid_qty,
            "ask_qty": self.ask_qty,
        }


@dataclass(frozen=True, slots=True)
class ExpiryLegState:
    """Live monitoring snapshot of one open taken expiry leg."""

    leg_number: int
    instrument_key: str
    trading_symbol: str
    exchange: str
    option_type: str
    side: str
    strike_price: float
    lot_size: int
    planned_lots: int
    taken_lots: int
    entry_price: float
    executable_price: float | None
    price_source: str | None
    stop_price: float | None
    min_target_price: float | None
    target_price: float | None
    trailed_to_min_target: bool
    net_pnl_now: float | None
    charges_now: float | None
    data_age_seconds: float | None
    exit_action: str  # "SELL" (long) or "BUY BACK" (short)


@dataclass(frozen=True, slots=True)
class ExpiryVerdictResult:
    """Output of the deterministic first-match-wins expiry verdict evaluator."""

    verdict: ExpiryVerdict
    reason: str
    immediate: bool
    exit_order: list[dict[str, Any]] = field(default_factory=list)
    updated_stops: dict[int, float] = field(default_factory=dict)
    updated_basket_stop: float | None = None
    rule_index: int = 7


@dataclass(frozen=True, slots=True)
class ExpiryPositionLeg:
    """Persisted leg record inside an open or closed expiry position."""

    id: str
    position_id: str
    leg_number: int
    instrument_key: str
    trading_symbol: str
    exchange: str
    option_type: str
    side: str
    strike_price: float
    expiry_date: date
    lot_size: int
    planned_lots: int
    taken_lots: int
    entry_price: float
    stop_price: float | None = None
    min_target_price: float | None = None
    target_price: float | None = None
    trailed_to_min_target: bool = False
    status: str = "OPEN"
    exit_price: float | None = None
    realized_pnl: float = 0.0
    closed_at: datetime | None = None


@dataclass(frozen=True, slots=True)
class ExpiryPosition:
    """Persisted taken expiry basket with 1..4 user-selected legs."""

    id: str
    recommendation_id: str | None
    trading_day: date
    index_symbol: str
    index_key: str
    expiry_date: date
    exchange: str
    strategy_name: str
    direction: str
    entry_spot: float | None
    planned_legs: list[dict[str, Any]]
    entry_range: dict[str, float] | None
    basket: dict[str, Any]
    status: str = "OPEN"
    realized_pnl: float = 0.0
    last_status_sent_at: datetime | None = None
    last_immediate_key: str | None = None
    opened_at: datetime | None = None
    closed_at: datetime | None = None
    legs: tuple[ExpiryPositionLeg, ...] = ()
