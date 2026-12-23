"""Intraday 15-minute breakout scanner using the 5-factor Trading Sections Architecture."""

from __future__ import annotations

import logging
import math
from collections.abc import Callable
from datetime import time
from decimal import ROUND_CEILING, ROUND_FLOOR, Decimal
from typing import Any
from uuid import uuid4

from common.clock import to_ist
from common.models import Candle, Direction, Instrument, Section, Signal, SignalStatus
from config import Settings
from risk.portfolio import PortfolioRiskManager
from risk.sizing import calculate_equity_quantity, calculate_target
from storage.repositories import ScannerRepository

logger = logging.getLogger(__name__)

_DEFAULT_TICK_SIZE = 0.05
_INTRADAY_START = time(9, 30)
_INTRADAY_END = time(14, 45)


def ceil_to_tick(value: float, tick_size: float) -> float:
    """Round ``value`` upward to the nearest exact multiple of ``tick_size``."""
    dec_val = Decimal(str(value))
    dec_tick = Decimal(str(tick_size))
    rounded = (dec_val / dec_tick).to_integral_value(rounding=ROUND_CEILING) * dec_tick
    return float(rounded)


def floor_to_tick(value: float, tick_size: float) -> float:
    """Round ``value`` downward to the nearest exact multiple of ``tick_size``."""
    dec_val = Decimal(str(value))
    dec_tick = Decimal(str(tick_size))
    rounded = (dec_val / dec_tick).to_integral_value(rounding=ROUND_FLOOR) * dec_tick
    return float(rounded)


def _positive_float(value: Any) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        numeric = float(value)
    except (TypeError, ValueError):
        return None
    return numeric if math.isfinite(numeric) and numeric > 0 else None


def _finite_float(value: Any) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        numeric = float(value)
    except (TypeError, ValueError):
        return None
    return numeric if math.isfinite(numeric) else None


def _resolve_index_state(state: dict[str, Any] | None) -> str:
    """Classify an index/sector state dict as ``GREEN``, ``RED``, or ``FLAT``."""
    if not isinstance(state, dict):
        return "UNKNOWN"
    change_pct = _finite_float(state.get("change_pct"))
    if change_pct is None:
        ltp = _positive_float(state.get("ltp"))
        prev_close = _positive_float(state.get("previous_close"))
        if ltp is not None and prev_close is not None:
            change_pct = ((ltp - prev_close) / prev_close) * 100.0
    if change_pct is None:
        return "UNKNOWN"
    if change_pct > 0:
        return "GREEN"
    if change_pct < 0:
        return "RED"
    return "FLAT"


def _extract_opening_range(baseline: dict[str, Any]) -> tuple[float | None, float | None]:
    orh = _positive_float(baseline.get("orh"))
    orl = _positive_float(baseline.get("orl"))
    if orh is not None and orl is not None:
        return orh, orl
    nested = baseline.get("opening_range")
    if isinstance(nested, dict):
        orh = _positive_float(nested.get("high"))
        orl = _positive_float(nested.get("low"))
    return orh, orl


def _extract_futures_changes(futures_state: dict[str, Any] | None) -> tuple[float | None, float | None]:
    """Return ``(price_change, oi_change)`` or ``(None, None)`` when unavailable."""
    if not isinstance(futures_state, dict):
        return None, None

    price_change = _finite_float(futures_state.get("price_change"))
    if price_change is None:
        fut_ltp = _positive_float(futures_state.get("ltp"))
        fut_prev_close = _positive_float(futures_state.get("previous_close"))
        if fut_ltp is not None and fut_prev_close is not None:
            price_change = fut_ltp - fut_prev_close

    oi_change = _finite_float(futures_state.get("oi_change"))
    if oi_change is None:
        oi = _finite_float(futures_state.get("oi"))
        prev_oi = _finite_float(futures_state.get("previous_oi"))
        if oi is not None and prev_oi is not None and oi >= 0 and prev_oi >= 0:
            oi_change = oi - prev_oi

    return price_change, oi_change


class IntradayScanner:
    """Evaluates completed 15-minute candles and persists valid intraday breakout signals."""

    def __init__(
        self,
        settings: Settings,
        repository: ScannerRepository,
        risk_manager: PortfolioRiskManager,
        *,
        feed_is_safe: Callable[[], bool] | None = None,
        banned_symbols: set[str] | frozenset[str] | None = None,
    ) -> None:
        self._settings = settings
        self._repo = repository
        self._risk_manager = risk_manager
        self._feed_is_safe = feed_is_safe
        self._banned_symbols = frozenset(s.strip().upper() for s in (banned_symbols or ()))

    def _is_within_trading_window(self, bar_time: time) -> bool:
        if bar_time < _INTRADAY_START or bar_time > _INTRADAY_END:
            return False
        if self._settings.midday_start <= bar_time < self._settings.midday_end:
            return False
        return True

    async def evaluate_completed_candle(
        self,
        instrument: Instrument,
        candle: Candle,
        baseline: dict[str, Any],
        index_state: dict[str, Any],
        sector_state: dict[str, Any],
        futures_state: dict[str, Any],
        *,
        on_skip: Callable[[str], None] | None = None,
    ) -> Signal | None:
        """Evaluate a completed 15m candle; persist and return a Signal if triggered."""
        # Reject wrong intervals or explicitly incomplete candle/baseline data.
        if candle.interval != "15m":
            return None
        if not isinstance(baseline, dict) or not baseline:
            return None
        if baseline.get("candle_complete") is False:
            return None

        # Reject stale websocket data.
        if self._feed_is_safe is not None and not self._feed_is_safe():
            return None

        ts_ist = to_ist(candle.timestamp)
        trading_day = ts_ist.date()
        bar_time = ts_ist.timetz().replace(tzinfo=None)
        if not self._is_within_trading_window(bar_time):
            return None

        symbol_upper = instrument.trading_symbol.strip().upper()

        # Respect F&O ban restrictions, daily loss lockout, mute_all, and symbol mute.
        if symbol_upper in self._banned_symbols or baseline.get("is_banned") is True:
            return None
        if await self._risk_manager.should_suppress_signal(Section.INTRADAY):
            return None
        daily_control = await self._repo.get_daily_control(trading_day)
        if daily_control.get("mute_all"):
            return None
        if await self._repo.is_symbol_muted(trading_day, Section.INTRADAY.value, symbol_upper):
            return None

        # Required baseline levels and ATP proxy.
        pdh = _positive_float(baseline.get("pdh"))
        pdl = _positive_float(baseline.get("pdl"))
        orh, orl = _extract_opening_range(baseline)
        atp = _positive_float(candle.vwap)
        if pdh is None or pdl is None or orh is None or orl is None or atp is None:
            return None

        # 1. Index and sector alignment (+1 / -1 / 0)
        index_alignment = _resolve_index_state(index_state)
        sector_alignment = _resolve_index_state(sector_state)
        if index_alignment == "GREEN" and sector_alignment == "GREEN":
            score_index_sector = 1
        elif index_alignment == "RED" and sector_alignment == "RED":
            score_index_sector = -1
        else:
            score_index_sector = 0

        # 2. Opening range + PDH/PDL breakout (+1 / -1 / 0)
        if candle.close > orh and candle.close > pdh:
            score_orb = 1
        elif candle.close < orl and candle.close < pdl:
            score_orb = -1
        else:
            score_orb = 0

        # 3. VWAP (ATP) deviation (+1 / -1 / 0)
        vwap_deviation = (candle.close - atp) / atp
        if vwap_deviation >= self._settings.vwap_buffer_pct:
            score_vwap = 1
        elif vwap_deviation <= -self._settings.vwap_buffer_pct:
            score_vwap = -1
        else:
            score_vwap = 0

        # 5. Futures OI buildup (+1 / -1 / 0)
        raw_fut_oi = _finite_float(futures_state.get("oi")) if isinstance(futures_state, dict) else None
        fut_oi: int | float | None = None
        if raw_fut_oi is not None and raw_fut_oi >= 0:
            fut_oi = int(raw_fut_oi) if raw_fut_oi.is_integer() else raw_fut_oi
        fut_price_change, fut_oi_change = _extract_futures_changes(futures_state)
        if fut_price_change is not None and fut_oi_change is not None and fut_oi_change > 0:
            if fut_price_change > 0:
                score_futures_oi = 1
            elif fut_price_change < 0:
                score_futures_oi = -1
            else:
                score_futures_oi = 0
        else:
            score_futures_oi = 0

        # 4. Relative volume (+1 / -1 / 0) — NEVER awarded without a directional candidate.
        rvol_avg_vol = _positive_float(
            baseline.get("rvol_baseline_volume") or baseline.get("avg_volume_15m_20")
        )
        rvol: float | None = (candle.volume / rvol_avg_vol) if rvol_avg_vol is not None else None
        directional_bias = score_index_sector + score_orb + score_vwap + score_futures_oi
        if rvol is not None and rvol >= self._settings.rvol_threshold and directional_bias != 0:
            score_rvol = 1 if directional_bias > 0 else -1
        else:
            score_rvol = 0

        total_score = score_index_sector + score_orb + score_vwap + score_rvol + score_futures_oi
        threshold = self._settings.intraday_score_threshold
        if total_score >= threshold:
            direction = Direction.BULLISH
        elif total_score <= -threshold:
            direction = Direction.BEARISH
        else:
            return None

        tick_size = instrument.tick_size if instrument.tick_size and instrument.tick_size > 0 else _DEFAULT_TICK_SIZE
        tick_dec = Decimal(str(tick_size))
        if direction == Direction.BULLISH:
            entry_price = ceil_to_tick(float(Decimal(str(max(orh, pdh))) + tick_dec), tick_size)
            stop_loss = floor_to_tick(float(Decimal(str(min(atp, candle.low))) - tick_dec), tick_size)
            if stop_loss <= 0 or stop_loss >= entry_price:
                return None
        else:
            entry_price = floor_to_tick(float(Decimal(str(min(orl, pdl))) - tick_dec), tick_size)
            stop_loss = ceil_to_tick(float(Decimal(str(max(atp, candle.high))) + tick_dec), tick_size)
            if entry_price <= 0 or stop_loss <= entry_price:
                return None

        stop_distance_pct = float(
            (abs(Decimal(str(entry_price)) - Decimal(str(stop_loss))) / Decimal(str(entry_price)))
            * Decimal("100")
        )
        if stop_distance_pct < self._settings.intraday_min_stop_pct:
            logger.info(
                "Skipping intraday %s signal for %s: stop distance %.3f%% < min %.3f%% (entry=%.2f, stop=%.2f).",
                direction.value,
                symbol_upper,
                stop_distance_pct,
                self._settings.intraday_min_stop_pct,
                entry_price,
                stop_loss,
            )
            if on_skip is not None:
                on_skip("stop_too_tight")
            return None

        target_1 = calculate_target(entry_price, stop_loss, 2.0, direction)
        target_2 = None

        suggested_qty = calculate_equity_quantity(
            entry_price,
            stop_loss,
            self._settings.intraday_risk_inr,
            max_notional=self._settings.intraday_max_position_value_inr,
            direction=direction,
        )
        if suggested_qty <= 0:
            return None

        # Non-blocking sector concentration warning.
        concentration_info = (
            await self._risk_manager.check_sector_concentration(instrument.sector)
            if instrument.sector
            else None
        )

        alert_key = f"{trading_day.isoformat()}:{Section.INTRADAY.value}:{symbol_upper}:15m"
        metadata: dict[str, Any] = {
            "alert_key": alert_key,
            "orh": orh,
            "orl": orl,
            "pdh": pdh,
            "pdl": pdl,
            "atp": atp,
            "vwap_deviation": vwap_deviation,
            "rvol": rvol,
            "futures_oi": fut_oi,
            "futures_price_change": fut_price_change,
            "futures_oi_change": fut_oi_change,
            "index_alignment": index_alignment,
            "sector_alignment": sector_alignment,
            "scores": {
                "index_sector_alignment": score_index_sector,
                "opening_range_breakout": score_orb,
                "vwap_position": score_vwap,
                "relative_volume": score_rvol,
                "futures_oi_buildup": score_futures_oi,
            },
            "sector_concentration": concentration_info,
        }

        signal = Signal(
            id=f"sig-intra-{uuid4().hex}",
            timestamp=ts_ist,
            trading_day=trading_day,
            section=Section.INTRADAY,
            symbol=symbol_upper,
            instrument_key=instrument.instrument_key,
            direction=direction,
            timeframe="15m",
            score=total_score,
            entry_price=entry_price,
            stop_loss=stop_loss,
            target_1=target_1,
            target_2=target_2,
            suggested_qty=suggested_qty,
            metadata=metadata,
            status=SignalStatus.GENERATED,
            graded_outcome=None,
        )

        # Persist before returning/alerting; duplicate alert_key returns (None, False).
        persisted, created = await self._repo.insert_signal_if_new(signal)
        if not created:
            return None
        return persisted
