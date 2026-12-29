"""Intraday 1-minute breakout scanner using the 5-factor Trading Sections Architecture."""

from __future__ import annotations

import asyncio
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
from scanners.intraday_gates import (
    check_relative_strength,
    evaluate_quality_gates,
    gate_modes_from_settings,
)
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


_INDEX_FLAT_DEADBAND_PCT = 0.02


def _resolve_index_state(
    state: dict[str, Any] | None,
    *,
    deadband_pct: float = _INDEX_FLAT_DEADBAND_PCT,
) -> str:
    """Classify an index/sector state dict as ``GREEN``, ``RED``, or ``FLAT``.

    Applies a small deadband around previous close to prevent +/-0.01% whipsaws,
    and requires ``ltp`` to agree with intraday ``open`` when ``open`` is available.
    """
    if not isinstance(state, dict):
        return "UNKNOWN"
    ltp = _positive_float(state.get("ltp"))
    change_pct = _finite_float(state.get("change_pct"))
    if change_pct is None:
        prev_close = _positive_float(state.get("previous_close"))
        if ltp is not None and prev_close is not None:
            change_pct = ((ltp - prev_close) / prev_close) * 100.0
    if change_pct is None:
        return "UNKNOWN"
    if abs(change_pct) < deadband_pct:
        return "FLAT"
    day_open = _positive_float(state.get("open"))
    if change_pct > 0:
        if day_open is not None and ltp is not None and ltp <= day_open:
            return "FLAT"
        return "GREEN"
    if day_open is not None and ltp is not None and ltp >= day_open:
        return "FLAT"
    return "RED"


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


def _extract_today_open(baseline: dict[str, Any], explicit_open: float | None = None) -> float | None:
    direct = _positive_float(explicit_open)
    if direct is not None:
        return direct
    for key in ("today_open", "or_open"):
        val = _positive_float(baseline.get(key))
        if val is not None:
            return val
    nested = baseline.get("opening_range")
    if isinstance(nested, dict):
        return _positive_float(nested.get("open"))
    return None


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
        today_open: float | None = None,
        day_low: float | None = None,
        day_high: float | None = None,
        quote_state: dict[str, Any] | None = None,
        event_blocked_symbols: frozenset[str] | set[str] | None = None,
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
        score_ok = abs(total_score) >= threshold
        if total_score >= threshold:
            cand_direction = Direction.BULLISH
        elif total_score <= -threshold:
            cand_direction = Direction.BEARISH
        elif score_orb == 1:
            cand_direction = Direction.BULLISH
        elif score_orb == -1:
            cand_direction = Direction.BEARISH
        else:
            return None

        orb_ok = (score_orb == 1) if cand_direction == Direction.BULLISH else (score_orb == -1)

        # Enforce freshness against the day's FIRST breakout close (not the current candle).
        first_breakout_ts = first_bull_breakout if cand_direction == Direction.BULLISH else first_bear_breakout
        if first_breakout_ts is None:
            first_breakout_ts = await self._repo.get_first_breakout(
                trading_day, instrument.instrument_key, cand_direction
            )
        if first_breakout_ts is None:
            first_breakout_ts = breakout_ts
        breakout_age_minutes = (alert_ts - to_ist(first_breakout_ts)).total_seconds() / 60.0
        # When CONFIRM_5M is enforced, explicitly allow enough freshness for the 5m bar to close.
        effective_max_breakout_age_minutes = (
            max(
                self._settings.intraday_max_breakout_age_minutes,
                self._settings.intraday_confirm_5m_max_breakout_age_minutes,
            )
            if self._settings.intraday_gate_confirm_5m == "enforce"
            else self._settings.intraday_max_breakout_age_minutes
        )
        fresh_ok = breakout_age_minutes <= effective_max_breakout_age_minutes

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
        live_price = _positive_float(current_price) or candle.close

        if cand_direction == Direction.BULLISH:
            trigger_level = max(orh, pdh)
            trigger_level_entry = ceil_to_tick(float(Decimal(str(trigger_level)) + tick_dec), tick_size)
            stop_loss = floor_to_tick(float(Decimal(str(min(atp, stop_ref_low))) - tick_dec), tick_size)
            live_price_tick = ceil_to_tick(live_price, tick_size)
            entry_price = float(max(Decimal(str(trigger_level_entry)), Decimal(str(live_price_tick))))
            stop_valid = stop_loss > 0 and stop_loss < trigger_level_entry and stop_loss < entry_price
        else:
            trigger_level = min(orl, pdl)
            trigger_level_entry = floor_to_tick(float(Decimal(str(trigger_level)) - tick_dec), tick_size)
            stop_loss = ceil_to_tick(float(Decimal(str(max(atp, stop_ref_high))) + tick_dec), tick_size)
            live_price_tick = floor_to_tick(live_price, tick_size)
            entry_price = float(min(Decimal(str(trigger_level_entry)), Decimal(str(live_price_tick))))
            stop_valid = trigger_level_entry > 0 and entry_price > 0 and stop_loss > trigger_level_entry and stop_loss > entry_price

        distance_from_entry_r: float | None = None
        trigger_stop_distance_pct: float | None = None
        stop_distance_pct: float | None = None
        target_1: float | None = None
        target_distance_pct: float | None = None
        suggested_qty = 0
        min_stop_ok = False
        chase_ok = False

        if stop_valid:
            # Keep chase and minimum stop checks anchored to trigger_level_entry so price chase cannot widen a tight stop.
            trigger_risk_dec = abs(Decimal(str(trigger_level_entry)) - Decimal(str(stop_loss)))
            if cand_direction == Direction.BULLISH:
                distance_from_entry_r = float((Decimal(str(live_price)) - Decimal(str(trigger_level_entry))) / trigger_risk_dec)
            else:
                distance_from_entry_r = float((Decimal(str(trigger_level_entry)) - Decimal(str(live_price))) / trigger_risk_dec)
            chase_ok = distance_from_entry_r <= self._settings.intraday_max_chase_r

            trigger_stop_distance_pct = float(
                (trigger_risk_dec / Decimal(str(trigger_level_entry))) * Decimal("100")
            )
            min_stop_ok = trigger_stop_distance_pct >= self._settings.intraday_min_stop_pct

            # Quantity, target, min target, charges and alert stop distance use the actual entry_price.
            stop_distance_pct = float(
                (abs(Decimal(str(entry_price)) - Decimal(str(stop_loss))) / Decimal(str(entry_price)))
                * Decimal("100")
            )
            target_1 = calculate_target(entry_price, stop_loss, 2.0, cand_direction)
            target_distance_pct = float(
                (abs(Decimal(str(target_1)) - Decimal(str(entry_price))) / Decimal(str(entry_price)))
                * Decimal("100")
            )
            suggested_qty = calculate_equity_quantity(
                entry_price,
                stop_loss,
                self._settings.intraday_risk_inr,
                max_notional=self._settings.intraday_max_position_value_inr,
                direction=cand_direction,
            )

        candidate_gates: dict[str, dict[str, Any]] = {
            "SCORE_THRESHOLD": {
                "passed": score_ok,
                "value": total_score,
                "reason": "ok" if score_ok else f"|score| {abs(total_score)} < {threshold}",
            },
            "ORB_BREAKOUT": {
                "passed": orb_ok,
                "value": score_orb,
                "reason": "ok" if orb_ok else "no_orb_breakout",
            },
            "FRESH_BREAKOUT": {
                "passed": fresh_ok,
                "value": round(breakout_age_minutes, 2),
                "reason": "ok" if fresh_ok else f"age {breakout_age_minutes:.1f}m > {effective_max_breakout_age_minutes}m",
            },
            "MIN_STOP_PCT": {
                "passed": min_stop_ok if stop_valid else False,
                "value": round(trigger_stop_distance_pct, 4) if trigger_stop_distance_pct is not None else None,
                "reason": (
                    "stop_invalid"
                    if not stop_valid
                    else (
                        "ok"
                        if min_stop_ok
                        else f"trigger_stop {trigger_stop_distance_pct:.3f}% < {self._settings.intraday_min_stop_pct:.3f}%"
                    )
                ),
            },
            "CHASE_LIMIT": {
                "passed": chase_ok if stop_valid else False,
                "value": round(distance_from_entry_r, 4) if distance_from_entry_r is not None else None,
                "reason": (
                    "stop_invalid"
                    if not stop_valid
                    else ("ok" if chase_ok else f"chase {distance_from_entry_r:.2f}R > {self._settings.intraday_max_chase_r:.2f}R")
                ),
            },
        }

        resolved_today_open = _extract_today_open(baseline, today_open)
        resolved_day_low = _positive_float(day_low) if day_low is not None else _positive_float(baseline.get("day_low"))
        resolved_day_high = _positive_float(day_high) if day_high is not None else _positive_float(baseline.get("day_high"))
        quality_gates = evaluate_quality_gates(
            settings=self._settings,
            direction=cand_direction,
            symbol=symbol_upper,
            trading_day=trading_day,
            candle=candle,
            breakout_ts=breakout_ts,
            alert_ts=alert_ts,
            today_open=resolved_today_open,
            day_low=resolved_day_low,
            day_high=resolved_day_high,
            entry_price=entry_price if stop_valid else None,
            stop_loss=stop_loss if stop_valid else None,
            target_price=target_1,
            trigger_entry_price=trigger_level_entry if stop_valid else None,
            orh=orh,
            orl=orl,
            pdh=pdh,
            pdl=pdl,
            pdc=_finite_float(baseline.get("pdc")),
            ema20=_finite_float(baseline.get("ema20")),
            ema50=_finite_float(baseline.get("ema50")),
            atr14=_finite_float(baseline.get("atr14")),
            index_state=index_state,
            sector_state=sector_state,
            recent_1m_bars=recent_1m_bars,
            quote_state=quote_state,
            blocked_symbols=event_blocked_symbols,
        )
        candidate_gates.update(quality_gates)

        _, relative_strength, _ = check_relative_strength(
            cand_direction,
            candle.close,
            resolved_today_open,
            index_state.get("ltp") if isinstance(index_state, dict) else None,
            index_state.get("open") if isinstance(index_state, dict) else None,
            min_diff_pct=self._settings.intraday_rs_min_pct,
        )
        candidate_features: dict[str, Any] = {
            "orh": orh,
            "orl": orl,
            "pdh": pdh,
            "pdl": pdl,
            "pdc": _finite_float(baseline.get("pdc")),
            "atp": atp,
            "ema20": _finite_float(baseline.get("ema20")),
            "ema50": _finite_float(baseline.get("ema50")),
            "sma200": _finite_float(baseline.get("sma200")),
            "atr14": _finite_float(baseline.get("atr14")),
            "sma20_volume": _finite_float(baseline.get("sma20_volume")),
            "return20_pct": _finite_float(baseline.get("return20_pct")),
            "rs_vs_nifty20_pct": _finite_float(baseline.get("rs_vs_nifty20_pct")),
            "rs_vs_sector20_pct": _finite_float(baseline.get("rs_vs_sector20_pct")),
            "candle_open": _finite_float(candle.open),
            "candle_high": _finite_float(candle.high),
            "candle_low": _finite_float(candle.low),
            "candle_close": _finite_float(candle.close),
            "candle_volume": int(candle.volume),
            "live_price": live_price,
            "trigger_level": trigger_level,
            "trigger_level_entry": trigger_level_entry,
            "entry_price": entry_price if stop_valid else None,
            "stop_loss": stop_loss if stop_valid else None,
            "target_1": target_1,
            "suggested_qty": suggested_qty,
            "tick_size": float(tick_size),
            "breakout_age_minutes": round(breakout_age_minutes, 2),
            "effective_max_breakout_age_minutes": effective_max_breakout_age_minutes,
            "today_open": resolved_today_open,
            "day_low": resolved_day_low,
            "day_high": resolved_day_high,
            "distance_from_entry_r": round(distance_from_entry_r, 4) if distance_from_entry_r is not None else None,
            "trigger_stop_distance_pct": (
                round(trigger_stop_distance_pct, 4) if trigger_stop_distance_pct is not None else None
            ),
            "stop_distance_pct": round(stop_distance_pct, 4) if stop_distance_pct is not None else None,
            "target_distance_pct": round(target_distance_pct, 4) if target_distance_pct is not None else None,
            "stop_lookback_minutes": self._settings.intraday_stop_lookback_minutes,
            "stop_window_ref": stop_ref_low if cand_direction == Direction.BULLISH else stop_ref_high,
            "vwap_deviation": vwap_deviation,
            "rvol": rvol,
            "relative_strength": relative_strength,
            "cumulative_volume": cumulative_volume,
            "tod_rvol_baseline_volume": tod_rvol_baseline,
            "futures_oi": fut_oi,
            "futures_price_change": fut_price_change,
            "futures_oi_change": fut_oi_change,
            "index_alignment": index_alignment,
            "sector_alignment": sector_alignment,
            "index_ltp": _positive_float(index_state.get("ltp")) if isinstance(index_state, dict) else None,
            "index_previous_close": _positive_float(index_state.get("previous_close")) if isinstance(index_state, dict) else None,
            "sector_ltp": _positive_float(sector_state.get("ltp")) if isinstance(sector_state, dict) else None,
            "sector_previous_close": _positive_float(sector_state.get("previous_close")) if isinstance(sector_state, dict) else None,
            "total_score": total_score,
            "scores": {
                "index_sector_alignment": score_index_sector,
                "opening_range_breakout": score_orb,
                "vwap_position": score_vwap,
                "relative_volume": score_rvol,
                "futures_oi_buildup": score_futures_oi,
            },
        }

        async def _log_candidate(*, alerted: bool, skip_reason: str | None, signal_id: str | None = None) -> None:
            try:
                await self._repo.record_intraday_candidate(
                    {
                        "timestamp": alert_ts,
                        "signal_candle_time": breakout_ts,
                        "trading_day": trading_day,
                        "symbol": symbol_upper,
                        "instrument_key": instrument.instrument_key,
                        "direction": cand_direction,
                        "score": total_score,
                        "entry_price": entry_price if stop_valid else None,
                        "trigger_level": trigger_level,
                        "stop_loss": stop_loss if stop_valid else None,
                        "target_1": target_1,
                        "suggested_qty": suggested_qty,
                        "sector": instrument.sector,
                        "features": candidate_features,
                        "gates": candidate_gates,
                        "alerted": alerted,
                        "skip_reason": skip_reason,
                        "signal_id": signal_id,
                    }
                )
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.warning(
                    "Failed to record intraday candidate for %s (%s, alerted=%s): %s",
                    symbol_upper,
                    cand_direction.value,
                    alerted,
                    exc,
                )

        if not score_ok:
            await _log_candidate(alerted=False, skip_reason="below_threshold")
            return None

        if not orb_ok:
            if cand_direction == Direction.BULLISH:
                logger.info(
                    "Skipping intraday BULLISH candidate for %s (score=%d): no OR+PDH breakout close (close=%.2f, orh=%.2f, pdh=%.2f).",
                    symbol_upper,
                    total_score,
                    candle.close,
                    orh,
                    pdh,
                )
            else:
                logger.info(
                    "Skipping intraday BEARISH candidate for %s (score=%d): no OR+PDL breakdown close (close=%.2f, orl=%.2f, pdl=%.2f).",
                    symbol_upper,
                    total_score,
                    candle.close,
                    orl,
                    pdl,
                )
            await _log_candidate(alerted=False, skip_reason="no_orb_breakout")
            if on_skip is not None:
                on_skip("no_orb_breakout")
            return None

        direction = cand_direction

        if not fresh_ok:
            logger.info(
                "Skipping intraday %s signal for %s: first breakout %s is %.1fm old (max %dm).",
                direction.value,
                symbol_upper,
                to_ist(first_breakout_ts).strftime("%H:%M"),
                breakout_age_minutes,
                effective_max_breakout_age_minutes,
            )
            await _log_candidate(alerted=False, skip_reason="stale_breakout")
            if on_skip is not None:
                on_skip("stale_breakout")
            return None

        if not stop_valid:
            await _log_candidate(alerted=False, skip_reason="stop_invalid")
            return None

        assert distance_from_entry_r is not None
        assert trigger_stop_distance_pct is not None
        assert stop_distance_pct is not None
        assert target_1 is not None
        assert target_distance_pct is not None

        if not min_stop_ok:
            logger.info(
                "Skipping intraday %s signal for %s: trigger stop distance %.3f%% < min %.3f%% (trigger_entry=%.2f, entry=%.2f, stop=%.2f, entry_stop=%.3f%%).",
                direction.value,
                symbol_upper,
                trigger_stop_distance_pct,
                self._settings.intraday_min_stop_pct,
                trigger_level_entry,
                entry_price,
                stop_loss,
                stop_distance_pct,
            )
            await _log_candidate(alerted=False, skip_reason="stop_too_tight")
            if on_skip is not None:
                on_skip("stop_too_tight")
            return None

        if not chase_ok:
            logger.info(
                "Skipping intraday %s signal for %s: price %.2f is %.2fR beyond entry %.2f (max %.2fR).",
                direction.value,
                symbol_upper,
                live_price,
                distance_from_entry_r,
                trigger_level_entry,
                self._settings.intraday_max_chase_r,
            )
            await _log_candidate(alerted=False, skip_reason="chase_exceeded")
            if on_skip is not None:
                on_skip("chase_exceeded")
            return None

        target_2 = None
        if suggested_qty <= 0:
            await _log_candidate(alerted=False, skip_reason="qty_zero")
            return None

        # Enforce quality gates configured as "enforce" (False or None rejects).
        gate_modes = gate_modes_from_settings(self._settings)
        for gate_name, gate_res in quality_gates.items():
            if gate_modes.get(gate_name) != "enforce":
                continue
            if gate_res.get("passed") is not True:
                skip_code = f"gate_{gate_name.lower()}"
                logger.info(
                    "Skipping intraday %s signal for %s: gate %s rejected (passed=%s, value=%r, reason=%s).",
                    direction.value,
                    symbol_upper,
                    gate_name,
                    gate_res.get("passed"),
                    gate_res.get("value"),
                    gate_res.get("reason"),
                )
                await _log_candidate(alerted=False, skip_reason=skip_code)
                if on_skip is not None:
                    on_skip(skip_code)
                return None

        # Non-blocking sector concentration warning.
        concentration_info = (
            await self._risk_manager.check_sector_concentration(instrument.sector)
            if instrument.sector
            else None
        )

        # Projected charges and minimum break-even target (excludes slippage), using new entry_price.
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
        projected_net_rr: float | None = (
            round(float(tgt_bd.net_pnl / (-sl_bd.net_pnl)), 2)
            if sl_bd.net_pnl < Decimal("0") and tgt_bd.net_pnl > Decimal("0")
            else None
        )

        valid_until_ts = alert_ts + timedelta(minutes=self._settings.intraday_entry_valid_minutes)
        candidate_features.update(
            {
                "min_target": min_target_val,
                "min_target_charges": min_target_charges,
                "min_target_net_pnl": min_target_net_pnl,
                "projected_net_profit_at_target": float(round_inr(tgt_bd.net_pnl)),
                "projected_charges_at_target": float(round_inr(tgt_bd.total_charges)),
                "projected_net_loss_at_stop": float(round_inr(-sl_bd.net_pnl)),
                "projected_charges_at_stop": float(round_inr(sl_bd.total_charges)),
                "projected_net_rr": projected_net_rr,
            }
        )

        # One intraday alert per symbol per day.
        alert_key = f"{trading_day.isoformat()}:{Section.INTRADAY.value}:{symbol_upper}"
        metadata: dict[str, Any] = {
            "alert_key": alert_key,
            "alert_time": alert_ts.isoformat(),
            "breakout_time": to_ist(first_breakout_ts).isoformat(),
            "signal_candle_time": breakout_ts.isoformat(),
            "entry_valid_minutes": self._settings.intraday_entry_valid_minutes,
            "valid_until": valid_until_ts.isoformat(),
            "breakout_age_minutes": round(breakout_age_minutes, 2),
            "effective_max_breakout_age_minutes": effective_max_breakout_age_minutes,
            "trigger_level": trigger_level,
            "trigger_level_entry": trigger_level_entry,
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
            "relative_strength": relative_strength,
            "cumulative_volume": cumulative_volume,
            "tod_rvol_baseline_volume": tod_rvol_baseline,
            "stop_lookback_minutes": self._settings.intraday_stop_lookback_minutes,
            "stop_window_ref": stop_ref_low if direction == Direction.BULLISH else stop_ref_high,
            "futures_oi": fut_oi,
            "futures_price_change": fut_price_change,
            "futures_oi_change": fut_oi_change,
            "futures_oi_source": futures_state.get("oi_source") if isinstance(futures_state, dict) else None,
            "index_alignment": index_alignment,
            "sector_alignment": sector_alignment,
            "gates": quality_gates,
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

        # Atomically enforce duplicate alert_key, daily cap, pre-midday cap, and sector+direction cap.
        persisted, reject_reason = await self._repo.insert_intraday_signal_if_allowed(
            signal,
            max_per_day=self._settings.intraday_max_signals_per_day,
            max_per_sector_direction=self._settings.intraday_max_signals_per_sector_direction,
            max_before_midday=self._settings.intraday_max_signals_before_midday,
            midday_start=self._settings.midday_start,
        )
        if persisted is None:
            skip_code = reject_reason or "duplicate_alert"
            if skip_code in ("daily_signal_cap", "pre_midday_signal_cap", "sector_direction_cap"):
                logger.info(
                    "Skipping intraday %s signal for %s: %s reached (day_cap=%d, pre_midday_cap=%d, sector_dir_cap=%d).",
                    direction.value,
                    symbol_upper,
                    skip_code,
                    self._settings.intraday_max_signals_per_day,
                    self._settings.intraday_max_signals_before_midday,
                    self._settings.intraday_max_signals_per_sector_direction,
                )
            await _log_candidate(alerted=False, skip_reason=skip_code)
            if on_skip is not None and skip_code != "duplicate_alert":
                on_skip(skip_code)
            return None
        await _log_candidate(alerted=True, skip_reason=None, signal_id=persisted.id)
        return persisted
