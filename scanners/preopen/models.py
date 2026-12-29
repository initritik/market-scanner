"""Domain dataclasses for the isolated 09:10 IST pre-open scanner."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date, datetime
from typing import Any

from common.models import Direction


@dataclass(frozen=True, slots=True)
class PreopenInstrument:
    """Active regular NSE_EQ stock eligible for pre-open universe evaluation."""

    instrument_key: str
    symbol: str
    name: str
    isin: str | None = None
    tick_size: float = 0.05
    is_fno_eligible: bool = False
    sector: str | None = None
    sector_index_key: str | None = None


@dataclass(frozen=True, slots=True)
class PreopenDailyBar:
    """One completed daily OHLCV bar cached in storage/preopen.db."""

    instrument_key: str
    trade_date: date
    open: float
    high: float
    low: float
    close: float
    volume: int
    turnover: float


@dataclass(frozen=True, slots=True)
class PreopenBaseline:
    """Causal technical & liquidity baseline computed strictly from trade_date <= as_of_date."""

    instrument_key: str
    symbol: str
    as_of_date: date
    sessions_used: int
    pdh: float
    pdl: float
    pdc: float
    ema20: float | None
    ema50: float | None
    sma200: float | None
    atr14: float
    avg_volume_20d: float
    median_turnover_20d: float
    prev_volume: int
    prev_rvol: float | None
    prev_close_pos: float | None
    return_5d_pct: float | None
    return_20d_pct: float | None
    rs_5d_vs_nifty: float | None
    rs_20d_vs_nifty: float | None
    consec_up_days: int
    consec_down_days: int
    high_20d: float | None
    low_20d: float | None
    nr7: bool
    is_fno_eligible: bool = False
    futures_oi_buildup: int | None = None
    tick_size: float = 0.05
    sector: str | None = None


@dataclass(frozen=True, slots=True)
class PreopenQuote:
    """Batch quote snapshot from Upstox V3 /v3/market-quote/quotes."""

    instrument_key: str
    last_price: float | None
    previous_close: float | None
    volume: int | None
    total_buy_qty: float | None
    total_sell_qty: float | None
    lower_circuit: float | None
    upper_circuit: float | None
    bid_price: float | None = None
    ask_price: float | None = None
    timestamp: datetime | None = None


@dataclass(frozen=True, slots=True)
class PreopenCalibrationEntry:
    """Empirical out-of-sample directional accuracy for one (bucket, rule_tier)."""

    universe_bucket: str
    rule_tier: str
    wins: int
    total: int
    hit_rate: float
    ci_low: float
    ci_high: float
    meets_threshold: bool


@dataclass(frozen=True, slots=True)
class PreopenCandidate:
    """Evaluated pre-open setup for one stock on a trading day."""

    trading_day: date
    instrument_key: str
    symbol: str
    sector: str | None
    universe_bucket: str  # "fno_eligible" or "cash_only"
    direction: Direction
    hard_gates: dict[str, dict[str, Any]]
    rule_checks: dict[str, dict[str, Any]]
    rules_passed: int
    rules_applicable: int
    features: dict[str, Any] = field(default_factory=dict)
    entry_price: float | None = None
    stop_loss: float | None = None
    target_1: float | None = None
    suggested_qty: int = 0
    position_value: float | None = None
    risk_amount: float | None = None
    projected_net_profit: float | None = None
    projected_charges_target: float | None = None
    projected_net_loss: float | None = None
    projected_charges_stop: float | None = None
    calibration: PreopenCalibrationEntry | None = None
    is_calibrated: bool = False
    is_qualified: bool = False
    reject_reason: str | None = None
