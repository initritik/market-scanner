"""Intraday 1-minute breakout scanner using the 5-factor Trading Sections Architecture."""

from __future__ import annotations

import logging
import math
from collections.abc import Callable, Sequence
from datetime import datetime, time, timedelta
from decimal import ROUND_CEILING, ROUND_FLOOR, Decimal
from typing import Any
from uuid import uuid4

from common.clock import to_ist
from common.models import Candle, Direction, Instrument, Section, Signal, SignalStatus
from config import Settings
from risk.charges import (
    calculate_equity_intraday_charges,
    calculate_min_target,
    charges_rates_from_settings,
    round_inr,
)
from risk.portfolio import PortfolioRiskManager
from risk.sizing import calculate_equity_quantity, calculate_target
from storage.repositories import ScannerRepository

logger = logging.getLogger(__name__)

_DEFAULT_TICK_SIZE = 0.05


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
    """Evaluates completed 1-minute candles and persists valid intraday breakout signals."""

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

    def _is_within_trading_window(self, alert_time: time) -> bool:
        if alert_time < self._settings.intraday_start or alert_time > self._settings.intraday_end:
            return False
        if self._settings.midday_start <= alert_time < self._settings.midday_end:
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
        recent_1m_bars: Sequence[Candle] | None = None,
        current_price: float | None = None,
        on_skip: Callable[[str], None] | None = None,
    ) -> Signal | None:
        """Evaluate a completed 1m candle; persist and return a Signal if triggered."""
        # Reject wrong intervals or explicitly incomplete candle/baseline data.
        if candle.interval != "1m":
            return None
        if not isinstance(baseline, dict) or not baseline:
            return None
        if baseline.get("candle_complete") is False:
            return None

        # Reject stale websocket data.
        if self._feed_is_safe is not None and not self._feed_is_safe():
            return None

        breakout_ts = to_ist(candle.timestamp)
        alert_ts = breakout_ts + timedelta(minutes=1)
        if alert_ts.date() != breakout_ts.date():
            return None
        trading_day = breakout_ts.date()
        alert_time = alert_ts.timetz().replace(tzinfo=None)

        # Record first 1m breakout close after opening range closes (09:30 IST),
        # including during the midday pause so midday breakouts cannot alert later.
        pdh = _positive_float(baseline.get("pdh"))
        pdl = _positive_float(baseline.get("pdl"))
        orh, orl = _extract_opening_range(baseline)
        or_end_dt = datetime.combine(trading_day, self._settings.market_open, tzinfo=breakout_ts.tzinfo) + timedelta(minutes=15)
        first_bull_breakout: datetime | None = None
        first_bear_breakout: datetime | None = None
        if pdh is not None and pdl is not None and orh is not None and orl is not None and breakout_ts >= or_end_dt:
            if candle.close > orh and candle.close > pdh:
                first_bull_breakout = await self._repo.record_first_breakout(
                    trading_day, instrument.instrument_key, Direction.BULLISH, breakout_ts
                )
            if candle.close < orl and candle.close < pdl:
                first_bear_breakout = await self._repo.record_first_breakout(
                    trading_day, instrument.instrument_key, Direction.BEARISH, breakout_ts
                )

        if not self._is_within_trading_window(alert_time):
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

        # 4. Time-of-day cumulative relative volume (+1 / -1 / 0) — NEVER awarded without a directional candidate.
        cumulative_volume = _positive_float(baseline.get("cumulative_volume"))
        tod_rvol_baseline = _positive_float(baseline.get("tod_rvol_baseline_volume"))
        rvol: float | None = (
            (cumulative_volume / tod_rvol_baseline)
            if (cumulative_volume is not None and tod_rvol_baseline is not None)
            else None
        )
        directional_bias = score_index_sector + score_orb + score_vwap + score_futures_oi
        if rvol is not None and rvol >= self._settings.rvol_threshold and directional_bias != 0:
            score_rvol = 1 if directional_bias > 0 else -1
        else:
            score_rvol = 0

        total_score = score_index_sector + score_orb + score_vwap + score_rvol + score_futures_oi
        threshold = self._settings.intraday_score_threshold
        if total_score >= threshold:
            if score_orb != 1:
                logger.info(
                    "Skipping intraday BULLISH candidate for %s (score=%d): no OR+PDH breakout close (close=%.2f, orh=%.2f, pdh=%.2f).",
                    symbol_upper,
                    total_score,
                    candle.close,
                    orh,
                    pdh,
                )
                if on_skip is not None:
                    on_skip("no_orb_breakout")
                return None
            direction = Direction.BULLISH
        elif total_score <= -threshold:
            if score_orb != -1:
                logger.info(
                    "Skipping intraday BEARISH candidate for %s (score=%d): no OR+PDL breakdown close (close=%.2f, orl=%.2f, pdl=%.2f).",
                    symbol_upper,
                    total_score,
                    candle.close,
                    orl,
                    pdl,
                )
                if on_skip is not None:
                    on_skip("no_orb_breakout")
                return None
            direction = Direction.BEARISH
        else:
            return None

        # Enforce freshness against the day's FIRST breakout close (not the current candle).
        first_breakout_ts = first_bull_breakout if direction == Direction.BULLISH else first_bear_breakout
        if first_breakout_ts is None:
            first_breakout_ts = await self._repo.get_first_breakout(
                trading_day, instrument.instrument_key, direction
            )
        if first_breakout_ts is None:
            first_breakout_ts = breakout_ts
        breakout_age_minutes = (alert_ts - to_ist(first_breakout_ts)).total_seconds() / 60.0
        if breakout_age_minutes > self._settings.intraday_max_breakout_age_minutes:
            logger.info(
                "Skipping intraday %s signal for %s: first breakout %s is %.1fm old (max %dm).",
                direction.value,
                symbol_upper,
                to_ist(first_breakout_ts).strftime("%H:%M"),
                breakout_age_minutes,
                self._settings.intraday_max_breakout_age_minutes,
            )
            if on_skip is not None:
                on_skip("stale_breakout")
            return None

        # Stop-loss references the low (high for bearish) of the last completed 15m of 1m bars.
        window_start = breakout_ts - timedelta(minutes=self._settings.intraday_stop_lookback_minutes - 1)
        stop_window_bars: list[Candle] = []
        if recent_1m_bars:
            for bar in recent_1m_bars:
                if bar.interval != "1m":
                    continue
                bar_ts = to_ist(bar.timestamp)
                if bar_ts.date() == trading_day and window_start <= bar_ts <= breakout_ts:
                    stop_window_bars.append(bar)
        if not any(to_ist(b.timestamp) == breakout_ts for b in stop_window_bars):
            stop_window_bars.append(candle)
        stop_ref_low = min(b.low for b in stop_window_bars)
        stop_ref_high = max(b.high for b in stop_window_bars)

        tick_size = instrument.tick_size if instrument.tick_size and instrument.tick_size > 0 else _DEFAULT_TICK_SIZE
        tick_dec = Decimal(str(tick_size))
        if direction == Direction.BULLISH:
            entry_price = ceil_to_tick(float(Decimal(str(max(orh, pdh))) + tick_dec), tick_size)
            stop_loss = floor_to_tick(float(Decimal(str(min(atp, stop_ref_low))) - tick_dec), tick_size)
            if stop_loss <= 0 or stop_loss >= entry_price:
                return None
        else:
            entry_price = floor_to_tick(float(Decimal(str(min(orl, pdl))) - tick_dec), tick_size)
            stop_loss = ceil_to_tick(float(Decimal(str(max(atp, stop_ref_high))) + tick_dec), tick_size)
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

        live_price = _positive_float(current_price) or candle.close
        risk_dec = abs(Decimal(str(entry_price)) - Decimal(str(stop_loss)))
        if direction == Direction.BULLISH:
            distance_from_entry_r = float((Decimal(str(live_price)) - Decimal(str(entry_price))) / risk_dec)
        else:
            distance_from_entry_r = float((Decimal(str(entry_price)) - Decimal(str(live_price))) / risk_dec)

        if distance_from_entry_r > self._settings.intraday_max_chase_r:
            logger.info(
                "Skipping intraday %s signal for %s: price %.2f is %.2fR beyond entry %.2f (max %.2fR).",
                direction.value,
                symbol_upper,
                live_price,
                distance_from_entry_r,
                entry_price,
                self._settings.intraday_max_chase_r,
            )
            if on_skip is not None:
                on_skip("chase_exceeded")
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

        # Projected charges and minimum break-even target (excludes slippage).
        rates = charges_rates_from_settings(self._settings)
        min_target_val: float | None = None
        min_target_charges: float | None = None
        min_target_net_pnl: float | None = None
        try:
            min_tgt_res = calculate_min_target(
                direction,
                entry_price,
                suggested_qty,
                tick_size=tick_size,
                min_net_profit=self._settings.intraday_min_net_profit_inr,
                rates=rates,
            )
            min_target_val = float(min_tgt_res.min_target)
            min_target_charges = float(round_inr(min_tgt_res.breakdown.total_charges))
            min_target_net_pnl = float(round_inr(min_tgt_res.breakdown.net_pnl))
        except Exception as exc:
            logger.warning(
                "Could not compute min_target for %s (entry=%.2f, qty=%d): %s",
                symbol_upper,
                entry_price,
                suggested_qty,
                exc,
            )

        tgt_bd = calculate_equity_intraday_charges(direction, entry_price, target_1, suggested_qty, rates=rates)
        sl_bd = calculate_equity_intraday_charges(direction, entry_price, stop_loss, suggested_qty, rates=rates)
        target_distance_pct = float(
            (abs(Decimal(str(target_1)) - Decimal(str(entry_price))) / Decimal(str(entry_price)))
            * Decimal("100")
        )
        projected_net_rr: float | None = (
            round(float(tgt_bd.net_pnl / (-sl_bd.net_pnl)), 2)
            if sl_bd.net_pnl < Decimal("0") and tgt_bd.net_pnl > Decimal("0")
            else None
        )

        # One intraday alert per symbol per day.
        alert_key = f"{trading_day.isoformat()}:{Section.INTRADAY.value}:{symbol_upper}"
        metadata: dict[str, Any] = {
            "alert_key": alert_key,
            "alert_time": alert_ts.isoformat(),
            "breakout_time": to_ist(first_breakout_ts).isoformat(),
            "signal_candle_time": breakout_ts.isoformat(),
            "breakout_age_minutes": round(breakout_age_minutes, 2),
            "current_price": live_price,
            "distance_from_entry_r": round(distance_from_entry_r, 4),
            "tick_size": float(tick_size),
            "stop_distance_pct": round(stop_distance_pct, 2),
            "target_distance_pct": round(target_distance_pct, 2),
            "min_target": min_target_val,
            "min_target_charges": min_target_charges,
            "min_target_net_pnl": min_target_net_pnl,
            "projected_net_profit_at_target": float(round_inr(tgt_bd.net_pnl)),
            "projected_charges_at_target": float(round_inr(tgt_bd.total_charges)),
            "projected_net_loss_at_stop": float(round_inr(-sl_bd.net_pnl)),
            "projected_charges_at_stop": float(round_inr(sl_bd.total_charges)),
            "projected_net_rr": projected_net_rr,
            "nifty_sector_name": instrument.sector,
            "orh": orh,
            "orl": orl,
            "pdh": pdh,
            "pdl": pdl,
            "atp": atp,
            "vwap_deviation": vwap_deviation,
            "rvol": rvol,
            "cumulative_volume": cumulative_volume,
            "tod_rvol_baseline_volume": tod_rvol_baseline,
            "stop_lookback_minutes": self._settings.intraday_stop_lookback_minutes,
            "stop_window_ref": stop_ref_low if direction == Direction.BULLISH else stop_ref_high,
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
            timestamp=alert_ts,
            trading_day=trading_day,
            section=Section.INTRADAY,
            symbol=symbol_upper,
            instrument_key=instrument.instrument_key,
            direction=direction,
            timeframe="1m",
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
