"""F&O options and hedged futures scanner across four volatility/OI regimes."""

from __future__ import annotations

import contextvars
import logging
import math
from collections.abc import Awaitable, Callable
from datetime import date, datetime, time
from typing import Any
from uuid import uuid4

from common.clock import is_weekday, now_ist, to_ist
from common.errors import DataValidationError, UpstoxAPIError, UpstoxAuthenticationError
from common.logging_config import redact_secrets
from common.models import Direction, Instrument, Section, Signal, SignalStatus
from common.rate_limiter import PRIORITY_HIGH, PRIORITY_NORMAL, use_request_priority
from config import Settings
from risk.portfolio import PortfolioRiskManager
from risk.sizing import calculate_defined_strategy_max_loss, calculate_option_quantity
from storage.repositories import ScannerRepository
from upstox.options import get_option_chain, get_option_contracts
from upstox.rest_client import UpstoxRestClient

logger = logging.getLogger(__name__)
_current_skip_reason: contextvars.ContextVar[str | None] = contextvars.ContextVar(
    "fno_current_skip_reason", default=None
)

_FNO_START = time(9, 20)
_FNO_END = time(15, 0)
_RANGE_EXPIRY_MIN_TIME = time(9, 45)
_IC_MIN_CREDIT_WIDTH_RATIO = 0.25
_MIN_IV_HISTORY_OBS = 20
_MAX_IV_HISTORY_OBS = 252
_MIN_ROLLOVER_HISTORY_MONTHS = 3

REGIME_BREAKOUT = "STRONG_DIRECTIONAL_BREAKOUT"
REGIME_HIGH_IV = "HIGH_IV"
REGIME_RANGE_EXPIRY = "RANGE_BOUND_EXPIRY_DECAY"
REGIME_HEDGING = "INSTITUTIONAL_HEDGING"
REGIME_NONE = "NONE"


def _finite_float(value: Any) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        numeric = float(value)
    except (TypeError, ValueError):
        return None
    return numeric if math.isfinite(numeric) else None


def _positive_float(value: Any) -> float | None:
    numeric = _finite_float(value)
    return numeric if numeric is not None and numeric > 0 else None


def calculate_rollover_percent(front_month_oi: float, next_month_oi: float) -> float | None:
    """Compute ``next_month_oi / (front_month_oi + next_month_oi) * 100``."""
    front = _finite_float(front_month_oi)
    nxt = _finite_float(next_month_oi)
    if front is None or nxt is None or front < 0 or nxt < 0:
        return None
    total = front + nxt
    if total <= 0:
        return None
    return (nxt / total) * 100.0


def _order_legs_buy_first(legs: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Order execution sequence so all BUY hedge legs always precede SELL legs."""
    ordered = sorted(
        legs,
        key=lambda leg: (0 if leg["side"] == "BUY" else 1, leg["instrument_type"], leg.get("strike_price") or 0.0),
    )
    return [{**leg, "execution_order": idx} for idx, leg in enumerate(ordered, start=1)]


def _extract_atm_iv(option_chain: list[dict[str, Any]], spot: float) -> float | None:
    """Estimate near-ATM IV from valid chain entries closest to ``spot``."""
    candidates: list[tuple[float, float]] = []
    for opt in option_chain:
        strike = _positive_float(opt.get("strike_price"))
        iv = _finite_float((opt.get("option_greeks") or {}).get("iv"))
        if strike is not None and iv is not None and iv > 0:
            candidates.append((abs(strike - spot), iv))
    if not candidates:
        return None
    min_dist = min(dist for dist, _ in candidates)
    atm_ivs = [iv for dist, iv in candidates if dist == min_dist]
    return sum(atm_ivs) / len(atm_ivs)


def _has_nearby_oi_writing(option_chain: list[dict[str, Any]], spot: float) -> bool:
    """Return True if nearby strikes show positive OI additions (writing evidence)."""
    for opt in option_chain:
        strike = _positive_float(opt.get("strike_price"))
        md = opt.get("market_data") or {}
        oi = _finite_float(md.get("oi"))
        prev_oi = _finite_float(md.get("prev_oi"))
        if strike is None or oi is None or prev_oi is None:
            continue
        if abs(strike - spot) / spot <= 0.05 and (oi - prev_oi) > 0:
            return True
    return False


class FNOScanner:
    """Polls option chains and futures context to generate defined-risk F&O signals.

    Strictly advisory: builds sequenced BUY-first leg baskets for manual
    execution on Zerodha; never submits broker orders.
    """

    def __init__(
        self,
        settings: Settings,
        repository: ScannerRepository,
        risk_manager: PortfolioRiskManager,
        rest_client: UpstoxRestClient | None = None,
        *,
        banned_symbols: set[str] | frozenset[str] | None = None,
        fno_enabled: bool = True,
        india_vix_provider: Callable[[], Awaitable[float | None]] | None = None,
        futures_state_provider: Callable[[Instrument], dict[str, Any]] | None = None,
        market_context_provider: Callable[[Instrument], dict[str, Any]] | None = None,
        option_contracts_fetcher: Callable[..., Awaitable[list[dict[str, Any]]]] | None = None,
        option_chain_fetcher: Callable[..., Awaitable[list[dict[str, Any]]]] | None = None,
        clock: Callable[[], datetime] = now_ist,
    ) -> None:
        if not (180 <= settings.fno_poll_interval_seconds <= 300):
            raise DataValidationError(
                "fno_poll_interval_seconds must be configured between 180 (3m) and 300 (5m) seconds."
            )

        self._settings = settings
        self._repo = repository
        self._risk_manager = risk_manager
        self._rest_client = rest_client
        self._banned_symbols = frozenset(s.strip().upper() for s in (banned_symbols or ()))
        self._fno_enabled = fno_enabled
        self._india_vix_provider = india_vix_provider
        self._futures_state_provider = futures_state_provider
        self._market_context_provider = market_context_provider
        self._contracts_fetcher = option_contracts_fetcher or get_option_contracts
        self._chain_fetcher = option_chain_fetcher or get_option_chain
        self._clock = clock
        self._contracts_cache_day: date | None = None
        self._contracts_seeded_day: date | None = None
        self._contracts_cache: dict[str, list[dict[str, Any]]] = {}
        self._breakout_cooldowns: dict[str, datetime] = {}
        self._inflight_priority_keys: set[str] = set()
        self._first_trigger_at: dict[tuple[date, str, str], datetime] = {}
        self._last_skip_reason: str | None = None
        self.last_poll_summary: dict[str, Any] | None = None
        self.last_warmup_summary: dict[str, Any] | None = None

    def _set_skip_reason(self, reason: str | None) -> None:
        self._last_skip_reason = reason
        _current_skip_reason.set(reason)

    def _ensure_day_state(self, today: date) -> None:
        if self._contracts_cache_day != today:
            self._contracts_cache_day = today
            self._contracts_seeded_day = None
            self._contracts_cache.clear()
            self._breakout_cooldowns.clear()
            self._inflight_priority_keys.clear()
            self._first_trigger_at.clear()

    async def seed_contracts_cache_from_db(self, trading_day: date) -> int:
        """Seed today's contracts cache from active unexpired DB CE/PE rows (zero REST calls)."""
        self._ensure_day_state(trading_day)
        if self._contracts_seeded_day == trading_day:
            return len(self._contracts_cache)
        self._contracts_seeded_day = trading_day

        fo_instruments = await self._repo.get_active_instruments(segment="NSE_FO")
        grouped: dict[str, list[dict[str, Any]]] = {}
        for inst in fo_instruments:
            if not inst.active or inst.instrument_type not in ("CE", "PE"):
                continue
            if not inst.underlying_key or inst.expiry_date is None or inst.expiry_date < trading_day:
                continue
            grouped.setdefault(inst.underlying_key, []).append(
                {
                    "instrument_key": inst.instrument_key,
                    "trading_symbol": inst.trading_symbol,
                    "expiry": inst.expiry_date.isoformat(),
                    "instrument_type": inst.instrument_type,
                    "lot_size": inst.lot_size,
                }
            )
        seeded = 0
        for ukey, rows in grouped.items():
            if ukey not in self._contracts_cache:
                self._contracts_cache[ukey] = rows
                seeded += 1
        if seeded:
            logger.info("Seeded F&O contracts cache from DB for %d underlying(s) (%s).", seeded, trading_day.isoformat())
        return seeded

    def has_option_contracts(self, underlying_key: str, today: date) -> bool | None:
        """Return True/False when cached for ``today``, or None if not yet discovered."""
        if self._contracts_cache_day != today or underlying_key not in self._contracts_cache:
            return None
        return any(
            c.get("expiry") and date.fromisoformat(c["expiry"]) >= today
            for c in self._contracts_cache[underlying_key]
        )

    def _nearest_expiry_from_contracts(self, contracts: list[dict[str, Any]], today: date) -> date | None:
        expiries = sorted(
            {
                date.fromisoformat(c["expiry"])
                for c in contracts
                if c.get("expiry") and date.fromisoformat(c["expiry"]) >= today
            }
        )
        return expiries[0] if expiries else None

    async def warmup_contracts_cache(
        self,
        underlyings: list[Instrument],
        *,
        banned_symbols: set[str] | frozenset[str] | None = None,
        fno_enabled: bool | None = None,
    ) -> dict[str, Any]:
        """Pre-populate option contracts cache before 09:20 IST (DB first, then REST)."""
        started = to_ist(self._clock())
        today = started.date()
        cached_from_db = await self.seed_contracts_cache_from_db(today)
        fetched_rest = 0
        no_contracts = 0
        failed = 0

        with use_request_priority(PRIORITY_NORMAL):
            for underlying in underlyings:
                if not underlying.active:
                    continue
                if underlying.instrument_key in self._contracts_cache:
                    if self._nearest_expiry_from_contracts(self._contracts_cache[underlying.instrument_key], today) is None:
                        no_contracts += 1
                    continue
                try:
                    contracts = await self._contracts_fetcher(self._rest_client, underlying.instrument_key)
                except UpstoxAuthenticationError:
                    logger.error(
                        "F&O contract warmup aborted due to Upstox authentication error (401) for %s.",
                        underlying.trading_symbol,
                    )
                    raise
                except (UpstoxAPIError, DataValidationError) as exc:
                    failed += 1
                    logger.warning(
                        "F&O contract warmup failed for %s: %s",
                        underlying.trading_symbol,
                        redact_secrets(str(exc)),
                    )
                    continue
                fetched_rest += 1
                self._contracts_cache[underlying.instrument_key] = contracts
                if self._nearest_expiry_from_contracts(contracts, today) is None:
                    no_contracts += 1

        duration_s = max(0.0, (to_ist(self._clock()) - started).total_seconds())
        summary = {
            "trading_day": today.isoformat(),
            "cached_from_db": cached_from_db,
            "fetched_rest": fetched_rest,
            "no_contracts": no_contracts,
            "failed": failed,
            "duration_seconds": round(duration_s, 3),
        }
        self.last_warmup_summary = summary
        logger.info(
            "F&O contract warmup complete (%s): from_db=%d, fetched_rest=%d, no_contracts=%d, failed=%d, duration=%.2fs.",
            today.isoformat(),
            cached_from_db,
            fetched_rest,
            no_contracts,
            failed,
            duration_s,
        )
        return summary

    def try_register_breakout_trigger(
        self,
        underlying: Instrument,
        *,
        direction: str,
        candle_closed_at: datetime,
        now_ist_dt: datetime | None = None,
        banned_symbols: set[str] | frozenset[str] | None = None,
        fno_enabled: bool | None = None,
    ) -> dict[str, Any] | None:
        """Register a cheap streamed breakout trigger if eligible and outside cooldown."""
        if not self._settings.fno_alert_active:
            return None
        current_ist = to_ist(now_ist_dt or self._clock())
        if not self._is_within_trading_window(current_ist):
            return None
        if not underlying.active:
            return None
        if self._is_banned(underlying, banned_symbols=banned_symbols, fno_enabled=fno_enabled):
            return None

        today = current_ist.date()
        self._ensure_day_state(today)
        key = underlying.instrument_key
        if self.has_option_contracts(key, today) is False:
            return None
        if key in self._inflight_priority_keys:
            return None

        last_ts = self._breakout_cooldowns.get(key)
        if last_ts is not None:
            elapsed = (current_ist - last_ts).total_seconds()
            if elapsed < self._settings.fno_breakout_cooldown_seconds:
                return None

        norm_dir = direction.strip().upper()
        first_key = (today, key, norm_dir)
        first_triggered_at = self._first_trigger_at.setdefault(first_key, current_ist)
        self._breakout_cooldowns[key] = current_ist
        self._inflight_priority_keys.add(key)

        candle_closed_ist = to_ist(candle_closed_at)
        logger.info(
            "FNO trigger detected: symbol=%s key=%s direction=%s first_triggered_at=%s triggered_at=%s candle_closed_at=%s.",
            underlying.trading_symbol,
            key,
            norm_dir,
            first_triggered_at.isoformat(),
            current_ist.isoformat(),
            candle_closed_ist.isoformat(),
        )
        return {
            "underlying": underlying,
            "direction": norm_dir,
            "trading_day": today,
            "first_triggered_at": first_triggered_at,
            "triggered_at": current_ist,
            "candle_closed_at": candle_closed_ist,
        }

    def release_priority_inflight(self, instrument_key: str) -> None:
        """Clear in-flight guard once a priority trigger finishes evaluation."""
        self._inflight_priority_keys.discard(instrument_key)

    async def evaluate_priority_trigger(
        self,
        underlying: Instrument,
        trigger: dict[str, Any],
        *,
        banned_symbols: set[str] | frozenset[str] | None = None,
        fno_enabled: bool | None = None,
        on_signal: Callable[[Signal], Awaitable[None]] | None = None,
    ) -> Signal | None:
        """Evaluate a queued breakout trigger at high priority using unchanged F&O strategy logic."""
        key = underlying.instrument_key
        if not self._settings.fno_alert_active:
            self.release_priority_inflight(key)
            return None
        first_triggered_at: datetime = to_ist(trigger["first_triggered_at"])
        candle_closed_at: datetime = to_ist(trigger["candle_closed_at"])
        today: date = trigger["trading_day"]

        try:
            with use_request_priority(PRIORITY_HIGH):
                await self.seed_contracts_cache_from_db(today)
                if key in self._contracts_cache:
                    contracts = self._contracts_cache[key]
                else:
                    try:
                        contracts = await self._contracts_fetcher(self._rest_client, key)
                    except UpstoxAuthenticationError:
                        logger.error(
                            "F&O priority eval aborted due to 401 discovering contracts for %s.",
                            underlying.trading_symbol,
                        )
                        raise
                    except (UpstoxAPIError, DataValidationError) as exc:
                        logger.warning(
                            "F&O priority contract fetch failed for %s: %s",
                            underlying.trading_symbol,
                            redact_secrets(str(exc)),
                        )
                        return None
                    self._contracts_cache[key] = contracts

                nearest_expiry = self._nearest_expiry_from_contracts(contracts, today)
                if nearest_expiry is None:
                    self._set_skip_reason("no_contracts")
                    return None

                eval_started_at = to_ist(self._clock())
                latency_meta = {
                    "source": "priority_event",
                    "direction": trigger["direction"],
                    "candle_closed_at": candle_closed_at.isoformat(),
                    "first_triggered_at": first_triggered_at.isoformat(),
                    "triggered_at": to_ist(trigger["triggered_at"]).isoformat(),
                    "evaluated_at": eval_started_at.isoformat(),
                }
                sig = await self.scan_underlying(
                    underlying,
                    nearest_expiry,
                    banned_symbols=banned_symbols,
                    fno_enabled=fno_enabled,
                    trigger_metadata=latency_meta,
                )
                evaluated_at = to_ist(self._clock())
                trigger_to_eval_s = max(0.0, (evaluated_at - first_triggered_at).total_seconds())
                candle_to_eval_s = max(0.0, (evaluated_at - candle_closed_at).total_seconds())
                outcome = f"SIGNAL:{sig.metadata.get('strategy_name')}" if sig is not None else (_current_skip_reason.get() or "none")
                logger.info(
                    "FNO trigger evaluated: symbol=%s key=%s outcome=%s first_triggered_at=%s "
                    "evaluated_at=%s trigger_to_eval_s=%.3f candle_to_eval_s=%.3f.",
                    underlying.trading_symbol,
                    key,
                    outcome,
                    first_triggered_at.isoformat(),
                    evaluated_at.isoformat(),
                    trigger_to_eval_s,
                    candle_to_eval_s,
                )
                if sig is not None and on_signal is not None:
                    try:
                        await on_signal(sig)
                    except Exception as exc:
                        logger.error(
                            "F&O priority signal callback failed for %s: %s",
                            sig.symbol,
                            redact_secrets(str(exc)),
                        )
                return sig
        finally:
            self.release_priority_inflight(key)

    def _is_within_trading_window(self, current_ist: datetime) -> bool:
        if not is_weekday(current_ist.date()):
            return False
        t = current_ist.timetz().replace(tzinfo=None)
        return _FNO_START <= t <= _FNO_END

    def _is_banned(
        self,
        underlying: Instrument,
        *,
        banned_symbols: set[str] | frozenset[str] | None = None,
        fno_enabled: bool | None = None,
    ) -> bool:
        # Stock bans never apply to unrelated index options.
        if underlying.segment == "NSE_INDEX":
            return False
        enabled = self._fno_enabled if fno_enabled is None else bool(fno_enabled)
        if not enabled:
            return True
        active_bans = (
            frozenset(s.strip().upper() for s in banned_symbols)
            if banned_symbols is not None
            else self._banned_symbols
        )
        return underlying.trading_symbol.strip().upper() in active_bans

    def calculate_pcr(self, option_chain: list[dict[str, Any]]) -> float:
        """Compute Put-Call Ratio by total OI; returns NaN when call OI is zero/missing."""
        put_oi = 0.0
        call_oi = 0.0
        for opt in option_chain:
            opt_type = str(opt.get("instrument_type") or "").strip().upper()
            oi = _finite_float((opt.get("market_data") or {}).get("oi"))
            if oi is None or oi < 0:
                continue
            if opt_type == "PE":
                put_oi += oi
            elif opt_type == "CE":
                call_oi += oi
        if call_oi <= 0:
            return float("nan")
        return put_oi / call_oi

    def calculate_oi_walls(self, option_chain: list[dict[str, Any]]) -> dict[str, Any]:
        """Compute max Call OI resistance wall, max Put OI support wall, and OI changes."""
        call_by_strike: dict[float, float] = {}
        put_by_strike: dict[float, float] = {}
        call_oi_change = 0.0
        put_oi_change = 0.0

        for opt in option_chain:
            opt_type = str(opt.get("instrument_type") or "").strip().upper()
            strike = _positive_float(opt.get("strike_price"))
            md = opt.get("market_data") or {}
            oi = _finite_float(md.get("oi"))
            prev_oi = _finite_float(md.get("prev_oi"))
            if strike is None or oi is None or oi < 0:
                continue

            if opt_type == "CE":
                call_by_strike[strike] = call_by_strike.get(strike, 0.0) + oi
                if prev_oi is not None and prev_oi >= 0:
                    call_oi_change += oi - prev_oi
            elif opt_type == "PE":
                put_by_strike[strike] = put_by_strike.get(strike, 0.0) + oi
                if prev_oi is not None and prev_oi >= 0:
                    put_oi_change += oi - prev_oi

        max_call_strike = max(call_by_strike, key=call_by_strike.__getitem__) if call_by_strike else None
        max_put_strike = max(put_by_strike, key=put_by_strike.__getitem__) if put_by_strike else None

        return {
            "max_call_oi_strike": max_call_strike,
            "max_call_oi": call_by_strike[max_call_strike] if max_call_strike is not None else None,
            "max_put_oi_strike": max_put_strike,
            "max_put_oi": put_by_strike[max_put_strike] if max_put_strike is not None else None,
            "call_oi_change": call_oi_change,
            "put_oi_change": put_oi_change,
        }

    def calculate_iv_rank(self, current_iv: float, historical_iv: list[float]) -> float | None:
        """Calculate IV Rank over up to 252 observations; requires >= 20 valid samples."""
        curr = _finite_float(current_iv)
        if curr is None or curr < 0:
            return None

        valid = [v for raw in historical_iv[-_MAX_IV_HISTORY_OBS:] if (v := _finite_float(raw)) is not None and v >= 0]
        if len(valid) < _MIN_IV_HISTORY_OBS:
            return None

        iv_min = min(valid)
        iv_max = max(valid)
        if iv_max == iv_min:
            return None

        rank = ((curr - iv_min) / (iv_max - iv_min)) * 100.0
        return max(0.0, min(100.0, rank))

    def validate_option_liquidity(self, option: dict[str, Any], *, require_greeks: bool = True) -> bool:
        """Hard option-leg liquidity filter rejecting illiquid or incomplete quotes."""
        md = option.get("market_data")
        if not isinstance(md, dict):
            return False

        ltp = _positive_float(md.get("ltp"))
        bid = _positive_float(md.get("bid_price"))
        ask = _positive_float(md.get("ask_price"))
        volume = _finite_float(md.get("volume"))

        if ltp is None or bid is None or ask is None or volume is None:
            return False
        if ask < bid:
            return False
        if ((ask - bid) / ltp) > self._settings.fno_bid_ask_spread_limit_pct:
            return False
        if volume < self._settings.fno_min_option_volume:
            return False

        if require_greeks:
            greeks = option.get("option_greeks")
            if not isinstance(greeks, dict):
                return False
            delta = _finite_float(greeks.get("delta"))
            if delta is None or not (-1.0 <= delta <= 1.0):
                return False

        return True

    def classify_regime(self, market_data: dict[str, Any]) -> str:
        """Classify the underlying into one of the four defined F&O regimes."""
        pcr = _finite_float(market_data.get("pcr"))
        spot = _positive_float(market_data.get("spot"))
        india_vix = _finite_float(market_data.get("india_vix"))
        iv_rank = _finite_float(market_data.get("iv_rank"))
        fut_oi_change = _finite_float(market_data.get("futures_oi_change"))
        level_breakout = bool(market_data.get("level_breakout", False))
        oi_writing = bool(market_data.get("oi_writing_evidence", False))
        is_expiry_day = bool(market_data.get("is_expiry_day", False))
        max_call_strike = _positive_float(market_data.get("max_call_oi_strike"))
        max_put_strike = _positive_float(market_data.get("max_put_oi_strike"))

        is_high_iv = (
            (india_vix is not None and india_vix > self._settings.fno_high_iv_vix_threshold)
            or (iv_rank is not None and iv_rank > self._settings.fno_iv_rank_threshold)
        )

        # Regime 1: Strong directional breakout (low/moderate IV; requires India VIX and PCR agreement)
        breakout_direction = market_data.get("breakout_direction")
        norm_breakout_dir = breakout_direction.strip().upper() if isinstance(breakout_direction, str) else None
        pcr_matches_breakout = False
        if pcr is not None:
            if norm_breakout_dir == "BULLISH":
                pcr_matches_breakout = pcr > self._settings.fno_pcr_bullish
            elif norm_breakout_dir == "BEARISH":
                pcr_matches_breakout = pcr < self._settings.fno_pcr_bearish
            elif norm_breakout_dir is None:
                pcr_matches_breakout = (
                    pcr > self._settings.fno_pcr_bullish or pcr < self._settings.fno_pcr_bearish
                )

        if (
            india_vix is not None
            and not is_high_iv
            and fut_oi_change is not None
            and fut_oi_change > 0
            and level_breakout
            and pcr_matches_breakout
        ):
            return REGIME_BREAKOUT

        # Regime 2: High IV with OI writing evidence
        if is_high_iv and oi_writing:
            return REGIME_HIGH_IV

        # Regime 3: Range-bound / actual contract expiry day
        # Wait past opening volatility (09:45 IST when current_time is provided) and skip breakouts.
        current_time = market_data.get("current_time")
        after_opening_stabilization = (
            not isinstance(current_time, time) or current_time >= _RANGE_EXPIRY_MIN_TIME
        )
        if (
            is_expiry_day
            and after_opening_stabilization
            and not level_breakout
            and spot is not None
            and max_put_strike is not None
            and max_call_strike is not None
            and max_put_strike <= spot <= max_call_strike
            and pcr is not None
            and 0.95 <= pcr <= 1.05
        ):
            return REGIME_RANGE_EXPIRY

        # Regime 4: Institutional hedging / positional rollover (requires >= 3 prior rollovers)
        preceding_rollovers = market_data.get("preceding_rollovers")
        front_oi = _finite_float(market_data.get("front_month_oi"))
        next_oi = _finite_float(market_data.get("next_month_oi"))
        multi_session_buildup = bool(market_data.get("multi_session_buildup", False))
        if (
            multi_session_buildup
            and front_oi is not None
            and next_oi is not None
            and front_oi > 0
            and next_oi > 0
            and isinstance(preceding_rollovers, list)
            and len(preceding_rollovers) >= _MIN_ROLLOVER_HISTORY_MONTHS
        ):
            recent_three = [v for r in preceding_rollovers[-3:] if (v := _finite_float(r)) is not None]
            rollover_pct = calculate_rollover_percent(front_oi, next_oi)
            if (
                len(recent_three) == _MIN_ROLLOVER_HISTORY_MONTHS
                and rollover_pct is not None
                and rollover_pct > (sum(recent_three) / 3.0)
            ):
                return REGIME_HEDGING

        return REGIME_NONE

    def select_strategy(self, regime: str, market_data: dict[str, Any]) -> dict[str, Any] | None:
        """Select a defined-risk strategy specification for the given regime."""
        pcr = _finite_float(market_data.get("pcr"))

        if regime == REGIME_BREAKOUT:
            if pcr is None:
                return None
            if pcr > self._settings.fno_pcr_bullish:
                direction = Direction.BULLISH
                opt_type = "CE"
                name = "BULL_CALL_SPREAD" if market_data.get("use_debit_spread") else "LONG_CALL"
            elif pcr < self._settings.fno_pcr_bearish:
                direction = Direction.BEARISH
                opt_type = "PE"
                name = "BEAR_PUT_SPREAD" if market_data.get("use_debit_spread") else "LONG_PUT"
            else:
                return None

            specs = [
                {
                    "role": "PRIMARY",
                    "instrument_type": opt_type,
                    "side": "BUY",
                    "target_delta": 0.60,
                    "min_delta": 0.55,
                    "max_delta": 0.65,
                }
            ]
            if market_data.get("use_debit_spread"):
                specs.append(
                    {
                        "role": "HEDGE_SHORT",
                        "instrument_type": opt_type,
                        "side": "SELL",
                        "target_delta": 0.25,
                        "min_delta": 0.15,
                        "max_delta": 0.35,
                    }
                )
            return {"name": name, "regime": regime, "direction": direction, "leg_specs": specs}

        if regime == REGIME_HIGH_IV:
            explicit_dir = market_data.get("direction")
            if isinstance(explicit_dir, Direction):
                direction = explicit_dir
            elif pcr is not None and pcr >= 1.0:
                direction = Direction.BULLISH
            else:
                direction = Direction.BEARISH

            if direction == Direction.BULLISH:
                name = "BULL_PUT_CREDIT_SPREAD"
                opt_type = "PE"
            else:
                name = "BEAR_CALL_CREDIT_SPREAD"
                opt_type = "CE"

            return {
                "name": name,
                "regime": regime,
                "direction": direction,
                "leg_specs": [
                    {
                        "role": "SHORT_CREDIT",
                        "instrument_type": opt_type,
                        "side": "SELL",
                        "target_delta": 0.275,
                        "min_delta": 0.20,
                        "max_delta": 0.35,
                    },
                    {
                        "role": "WING_HEDGE",
                        "instrument_type": opt_type,
                        "side": "BUY",
                        "target_delta": 0.10,
                        "min_delta": 0.03,
                        "max_delta": 0.18,
                    },
                ],
            }

        if regime == REGIME_RANGE_EXPIRY:
            return {
                "name": "IRON_CONDOR",
                "regime": regime,
                "direction": Direction.BULLISH,
                "leg_specs": [
                    {
                        "role": "PUT_WING",
                        "instrument_type": "PE",
                        "side": "BUY",
                        "target_delta": 0.08,
                        "min_delta": 0.02,
                        "max_delta": 0.15,
                    },
                    {
                        "role": "PUT_SHORT",
                        "instrument_type": "PE",
                        "side": "SELL",
                        "target_delta": 0.20,
                        "min_delta": 0.12,
                        "max_delta": 0.30,
                    },
                    {
                        "role": "CALL_SHORT",
                        "instrument_type": "CE",
                        "side": "SELL",
                        "target_delta": 0.20,
                        "min_delta": 0.12,
                        "max_delta": 0.30,
                    },
                    {
                        "role": "CALL_WING",
                        "instrument_type": "CE",
                        "side": "BUY",
                        "target_delta": 0.08,
                        "min_delta": 0.02,
                        "max_delta": 0.15,
                    },
                ],
            }

        if regime == REGIME_HEDGING:
            preceding_rollovers = market_data.get("preceding_rollovers")
            if not isinstance(preceding_rollovers, list) or len(preceding_rollovers) < _MIN_ROLLOVER_HISTORY_MONTHS:
                return None
            fut_price_change = _finite_float(market_data.get("futures_price_change")) or 0.0
            direction = Direction.BULLISH if fut_price_change >= 0 else Direction.BEARISH
            if direction == Direction.BULLISH:
                name = "PROTECTIVE_PUT_FUTURES"
                opt_type = "PE"
                fut_side = "BUY"
            else:
                name = "PROTECTIVE_CALL_FUTURES"
                opt_type = "CE"
                fut_side = "SELL"

            return {
                "name": name,
                "regime": regime,
                "direction": direction,
                "futures_leg": {
                    "instrument_key": market_data.get("futures_instrument_key"),
                    "trading_symbol": market_data.get("futures_symbol"),
                    "entry_price": market_data.get("futures_ltp"),
                    "side": fut_side,
                    "instrument_type": "FUT",
                    "expiry": market_data.get("expiry"),
                },
                "leg_specs": [
                    {
                        "role": "PROTECTIVE_OPTION",
                        "instrument_type": opt_type,
                        "side": "BUY",
                        "target_delta": 0.20,
                        "min_delta": 0.10,
                        "max_delta": 0.35,
                    }
                ],
            }

        return None

    def _pick_by_delta(
        self,
        liquid_chain: list[dict[str, Any]],
        spec: dict[str, Any],
        used_keys: set[str],
    ) -> dict[str, Any] | None:
        opt_type = spec["instrument_type"]
        target = float(spec["target_delta"])
        min_d = float(spec["min_delta"])
        max_d = float(spec["max_delta"])

        matches: list[tuple[float, dict[str, Any]]] = []
        for opt in liquid_chain:
            if opt.get("instrument_key") in used_keys:
                continue
            if str(opt.get("instrument_type") or "").upper() != opt_type:
                continue
            delta = _finite_float((opt.get("option_greeks") or {}).get("delta"))
            if delta is None:
                continue
            abs_delta = abs(delta)
            if not (min_d <= abs_delta <= max_d):
                continue
            matches.append((abs(abs_delta - target), opt))

        if not matches:
            return None
        matches.sort(key=lambda pair: (pair[0], pair[1].get("strike_price") or 0.0))
        return matches[0][1]

    def build_option_legs(
        self,
        strategy: dict[str, Any],
        option_chain: list[dict[str, Any]],
        lot_size: int,
    ) -> list[dict[str, Any]]:
        """Select liquid option legs by delta and return them ordered BUY before SELL."""
        if not isinstance(lot_size, int) or isinstance(lot_size, bool) or lot_size <= 0:
            raise DataValidationError("lot_size must be a positive integer.")

        liquid_chain = [opt for opt in option_chain if self.validate_option_liquidity(opt, require_greeks=True)]
        if not liquid_chain:
            return []

        built: list[dict[str, Any]] = []
        used_keys: set[str] = set()
        expiries: set[str] = set()

        for spec in strategy.get("leg_specs", ()):
            picked = self._pick_by_delta(liquid_chain, spec, used_keys)
            if picked is None:
                # Never fall back to an illiquid or unhedged partial basket.
                return []
            used_keys.add(picked["instrument_key"])
            exp = str(picked.get("expiry") or "")
            if exp:
                expiries.add(exp)

            md = picked["market_data"]
            greeks = picked["option_greeks"]
            exec_price = (
                _positive_float(md.get("ask_price"))
                if spec["side"] == "BUY"
                else _positive_float(md.get("bid_price"))
            )
            if exec_price is None:
                return []
            built.append(
                {
                    "instrument_key": picked["instrument_key"],
                    "trading_symbol": picked.get("trading_symbol") or picked["instrument_key"],
                    "expiry": exp,
                    "strike_price": float(picked["strike_price"]),
                    "instrument_type": str(picked["instrument_type"]).upper(),
                    "option_type": str(picked["instrument_type"]).upper(),
                    "side": spec["side"],
                    "role": spec.get("role"),
                    "delta": float(greeks["delta"]),
                    "iv": _finite_float(greeks.get("iv")),
                    "ltp": float(md["ltp"]),
                    "entry_price": exec_price,
                    "bid_price": float(md["bid_price"]),
                    "ask_price": float(md["ask_price"]),
                    "volume": int(md["volume"]),
                    "oi": int(md["oi"]),
                    "prev_oi": int(md["prev_oi"]) if md.get("prev_oi") is not None else None,
                    "lot_size": lot_size,
                    "quantity": lot_size,
                }
            )

        # Enforce single expiry across all option legs in multi-leg strategies.
        if len(expiries) > 1:
            return []

        # Include hedged futures leg when Regime 4 is selected.
        fut_spec = strategy.get("futures_leg")
        if isinstance(fut_spec, dict):
            fut_price = _positive_float(fut_spec.get("entry_price"))
            fut_key = fut_spec.get("instrument_key")
            if fut_price is None or not fut_key:
                return []
            built.append(
                {
                    "instrument_key": str(fut_key),
                    "trading_symbol": str(fut_spec.get("trading_symbol") or fut_key),
                    "expiry": str(fut_spec.get("expiry") or ""),
                    "strike_price": None,
                    "instrument_type": "FUT",
                    "option_type": None,
                    "side": fut_spec["side"],
                    "role": "FUTURES",
                    "delta": 1.0 if fut_spec["side"] == "BUY" else -1.0,
                    "iv": None,
                    "ltp": fut_price,
                    "entry_price": fut_price,
                    "bid_price": None,
                    "ask_price": None,
                    "volume": None,
                    "oi": None,
                    "prev_oi": None,
                    "lot_size": lot_size,
                    "quantity": lot_size,
                }
            )

        # Verify proper Iron Condor / spread strike geometry (no inverted spreads).
        name = strategy.get("name", "")
        if name == "IRON_CONDOR":
            by_role = {leg["role"]: leg["strike_price"] for leg in built}
            if not (by_role["PUT_WING"] < by_role["PUT_SHORT"] < by_role["CALL_SHORT"] < by_role["CALL_WING"]):
                return []
        elif name == "BULL_CALL_SPREAD":
            by_role = {leg["role"]: leg["strike_price"] for leg in built}
            if not (by_role["PRIMARY"] < by_role["HEDGE_SHORT"]):
                return []
        elif name == "BEAR_PUT_SPREAD":
            by_role = {leg["role"]: leg["strike_price"] for leg in built}
            if not (by_role["PRIMARY"] > by_role["HEDGE_SHORT"]):
                return []
        elif name == "BULL_PUT_CREDIT_SPREAD":
            by_role = {leg["role"]: leg["strike_price"] for leg in built}
            if not (by_role["WING_HEDGE"] < by_role["SHORT_CREDIT"]):
                return []
        elif name == "BEAR_CALL_CREDIT_SPREAD":
            by_role = {leg["role"]: leg["strike_price"] for leg in built}
            if not (by_role["SHORT_CREDIT"] < by_role["WING_HEDGE"]):
                return []

        return _order_legs_buy_first(built)

    async def scan_underlying(
        self,
        underlying: Instrument,
        expiry_date: date,
        *,
        banned_symbols: set[str] | frozenset[str] | None = None,
        fno_enabled: bool | None = None,
        trigger_metadata: dict[str, Any] | None = None,
    ) -> Signal | None:
        """Scan one underlying/expiry, persist IV snapshot, and emit a sized Signal if valid."""
        self._set_skip_reason(None)
        current_ist = to_ist(self._clock())
        trading_day = current_ist.date()
        if not self._is_within_trading_window(current_ist):
            self._set_skip_reason("outside_window")
            return None
        if self._is_banned(underlying, banned_symbols=banned_symbols, fno_enabled=fno_enabled):
            self._set_skip_reason("banned")
            return None
        if await self._risk_manager.should_suppress_signal(Section.FNO):
            self._set_skip_reason("daily_loss_locked")
            return None

        symbol_upper = underlying.trading_symbol.strip().upper()
        daily_control = await self._repo.get_daily_control(trading_day)
        if daily_control.get("mute_all"):
            self._set_skip_reason("mute_all")
            return None
        if await self._repo.is_symbol_muted(trading_day, Section.FNO.value, symbol_upper):
            self._set_skip_reason("symbol_muted")
            return None

        if self._rest_client is None and self._chain_fetcher is get_option_chain:
            raise DataValidationError("rest_client or option_chain_fetcher is required.")

        # Read live spot quote when this underlying is scanned; skip stale/missing spot before chain REST call.
        ctx = self._market_context_provider(underlying) if self._market_context_provider else {}
        if self._market_context_provider is not None:
            spot = _positive_float(ctx.get("spot"))
            if spot is None:
                self._set_skip_reason("stale_or_missing_spot")
                return None
        else:
            spot = None

        option_chain = await self._chain_fetcher(
            self._rest_client, underlying.instrument_key, expiry_date.isoformat()
        )
        if not option_chain:
            self._set_skip_reason("empty_option_chain")
            return None

        # Read live futures quote right when evaluating this underlying.
        fut_state = self._futures_state_provider(underlying) if self._futures_state_provider else {}

        if spot is None:
            spot = _positive_float(fut_state.get("spot") or fut_state.get("ltp"))
        if spot is None:
            self._set_skip_reason("stale_or_missing_spot")
            return None

        # Enrich option chain legs from today's cached contract metadata (Upstox /v2/option/chain
        # omits both trading_symbol and lot_size) and NEVER fall back to cash/index underlying.lot_size.
        expiry_iso = expiry_date.isoformat()
        cached_contracts = (
            self._contracts_cache.get(underlying.instrument_key, ())
            if self._contracts_cache_day == trading_day
            else ()
        )
        contracts_by_key: dict[str, dict[str, Any]] = {}
        cached_expiry_lot_size: int | None = None
        for contract in cached_contracts:
            c_key = contract.get("instrument_key")
            c_exp = str(contract.get("expiry") or "")
            if isinstance(c_key, str) and c_key:
                contracts_by_key[c_key] = contract
            if c_exp == expiry_iso and cached_expiry_lot_size is None:
                c_lot = contract.get("lot_size")
                if isinstance(c_lot, int) and not isinstance(c_lot, bool) and c_lot > 0:
                    cached_expiry_lot_size = c_lot

        if contracts_by_key:
            enriched_chain: list[dict[str, Any]] = []
            for opt in option_chain:
                c_meta = contracts_by_key.get(opt.get("instrument_key"))
                if c_meta is not None and (not opt.get("trading_symbol") or not opt.get("lot_size")):
                    updated_opt = dict(opt)
                    if not updated_opt.get("trading_symbol") and c_meta.get("trading_symbol"):
                        updated_opt["trading_symbol"] = c_meta["trading_symbol"]
                    if not updated_opt.get("lot_size") and c_meta.get("lot_size"):
                        updated_opt["lot_size"] = c_meta["lot_size"]
                    enriched_chain.append(updated_opt)
                else:
                    enriched_chain.append(opt)
            option_chain = enriched_chain

        resolved_lot_size: int | None = None
        raw_ctx_lot = ctx.get("lot_size")
        if isinstance(raw_ctx_lot, int) and not isinstance(raw_ctx_lot, bool) and raw_ctx_lot > 0:
            resolved_lot_size = raw_ctx_lot
        if resolved_lot_size is None:
            for opt in option_chain:
                opt_lot = opt.get("lot_size")
                if (
                    str(opt.get("expiry") or "") == expiry_iso
                    and isinstance(opt_lot, int)
                    and not isinstance(opt_lot, bool)
                    and opt_lot > 0
                ):
                    resolved_lot_size = opt_lot
                    break
        if resolved_lot_size is None:
            resolved_lot_size = cached_expiry_lot_size
        # Reject missing or spot-like lot_size=1 for NSE options to prevent 30x-65x sizing errors.
        if resolved_lot_size is None or resolved_lot_size <= 0 or (
            underlying.segment in ("NSE_INDEX", "NSE_EQ") and resolved_lot_size <= 1
        ):
            logger.warning(
                "Skipping F&O signal for %s (%s): missing or invalid option lot_size=%r.",
                symbol_upper,
                expiry_iso,
                resolved_lot_size,
            )
            self._set_skip_reason("invalid_lot_size")
            return None
        lot_size = resolved_lot_size

        pcr = self.calculate_pcr(option_chain)
        walls = self.calculate_oi_walls(option_chain)
        atm_iv = _extract_atm_iv(option_chain, spot)
        if atm_iv is not None:
            await self._repo.save_iv_snapshot(underlying.instrument_key, expiry_date, trading_day, atm_iv)

        iv_history = await self._repo.get_iv_history(underlying.instrument_key, expiry_date, limit=252)
        iv_rank = self.calculate_iv_rank(atm_iv, iv_history) if atm_iv is not None else None
        india_vix = await self._india_vix_provider() if self._india_vix_provider else None

        fut_ltp = _positive_float(fut_state.get("ltp"))
        fut_prev_close = _positive_float(fut_state.get("previous_close"))
        fut_price_change = (fut_ltp - fut_prev_close) if (fut_ltp and fut_prev_close) else _finite_float(fut_state.get("price_change"))
        fut_basis = (fut_ltp - spot) if fut_ltp else None
        fut_oi = _finite_float(fut_state.get("oi"))
        fut_prev_oi = _finite_float(fut_state.get("previous_oi"))
        fut_oi_change = (fut_oi - fut_prev_oi) if (fut_oi is not None and fut_prev_oi is not None) else _finite_float(fut_state.get("oi_change"))

        oi_writing_evidence = bool(ctx.get("oi_writing_evidence")) or _has_nearby_oi_writing(option_chain, spot)
        is_expiry_day = expiry_date == trading_day

        market_data: dict[str, Any] = {
            **ctx,
            "spot": spot,
            "pcr": None if math.isnan(pcr) else pcr,
            "india_vix": india_vix,
            "atm_iv": atm_iv,
            "iv_rank": iv_rank,
            "futures_ltp": fut_ltp,
            "futures_price_change": fut_price_change,
            "futures_basis": fut_basis,
            "futures_oi_change": fut_oi_change,
            "futures_instrument_key": fut_state.get("instrument_key") or ctx.get("futures_instrument_key"),
            "futures_symbol": fut_state.get("trading_symbol") or ctx.get("futures_symbol"),
            "oi_writing_evidence": oi_writing_evidence,
            "is_expiry_day": is_expiry_day,
            "current_time": current_ist.timetz().replace(tzinfo=None),
            "expiry": expiry_date.isoformat(),
            **walls,
        }

        regime = self.classify_regime(market_data)
        if regime == REGIME_NONE:
            if (
                india_vix is None
                and bool(market_data.get("level_breakout"))
                and fut_oi_change is not None
                and fut_oi_change > 0
            ):
                logger.warning(
                    "Skipping breakout signal for %s: India VIX is unavailable.",
                    symbol_upper,
                )
                self._set_skip_reason("missing_vix_breakout_blocked")
            else:
                self._set_skip_reason("regime_none")
            return None

        strategy = self.select_strategy(regime, market_data)
        if strategy is None:
            self._set_skip_reason("no_strategy")
            return None

        legs = self.build_option_legs(strategy, option_chain, lot_size)
        if not legs:
            self._set_skip_reason("no_valid_legs")
            return None

        strategy_extras: dict[str, Any] = {}
        if strategy["name"] == "IRON_CONDOR":
            net_credit_per_unit = sum(
                float(leg["entry_price"]) if leg["side"] == "SELL" else -float(leg["entry_price"])
                for leg in legs
            )
            call_strikes = [float(leg["strike_price"]) for leg in legs if leg["instrument_type"] == "CE"]
            put_strikes = [float(leg["strike_price"]) for leg in legs if leg["instrument_type"] == "PE"]
            call_width = (max(call_strikes) - min(call_strikes)) if len(call_strikes) >= 2 else 0.0
            put_width = (max(put_strikes) - min(put_strikes)) if len(put_strikes) >= 2 else 0.0
            wing_width = max(call_width, put_width)
            credit_ratio = (net_credit_per_unit / wing_width) if wing_width > 0 else 0.0
            if net_credit_per_unit <= 0 or credit_ratio < _IC_MIN_CREDIT_WIDTH_RATIO:
                logger.info(
                    "Skipping IRON_CONDOR for %s: credit/width=%.1f%% < min=%.1f%% (credit=%.2f, width=%.2f).",
                    symbol_upper,
                    credit_ratio * 100.0,
                    _IC_MIN_CREDIT_WIDTH_RATIO * 100.0,
                    net_credit_per_unit,
                    wing_width,
                )
                self._set_skip_reason("ic_credit_ratio_too_low")
                return None
            short_put = next(
                (float(leg["strike_price"]) for leg in legs if leg["instrument_type"] == "PE" and leg["side"] == "SELL"),
                None,
            )
            short_call = next(
                (float(leg["strike_price"]) for leg in legs if leg["instrument_type"] == "CE" and leg["side"] == "SELL"),
                None,
            )
            strategy_extras = {
                "net_credit_per_unit": round(net_credit_per_unit, 2),
                "wing_width": round(wing_width, 2),
                "credit_to_width_pct": round(credit_ratio * 100.0, 2),
                "max_profit_per_lot": round(net_credit_per_unit * lot_size, 2),
                "breakeven_low": round(short_put - net_credit_per_unit, 2) if short_put is not None else None,
                "breakeven_high": round(short_call + net_credit_per_unit, 2) if short_call is not None else None,
                "management_rule": (
                    "Exit if spot breaches a short strike or basket loss reaches 1.5x credit received; "
                    "exit before 15:00 IST on expiry day (NSE settles on 15:00-15:30 avg)."
                ),
            }

        max_loss_per_lot = calculate_defined_strategy_max_loss(legs, spot, lot_size)
        if max_loss_per_lot is None or not math.isfinite(max_loss_per_lot) or max_loss_per_lot <= 0:
            logger.warning(
                "Skipping F&O signal for %s (%s): invalid max_loss_per_lot=%r.",
                symbol_upper,
                strategy["name"],
                max_loss_per_lot,
            )
            self._set_skip_reason("invalid_max_loss")
            return None

        total_qty = calculate_option_quantity(max_loss_per_lot, self._settings.fno_max_lot_risk_inr, lot_size)
        lots = total_qty // lot_size
        if lots <= 0:
            self._set_skip_reason("zero_lots")
            return None

        scaled_legs = [{**leg, "quantity": lots * lot_size} for leg in legs]
        liquid_count = sum(1 for opt in option_chain if self.validate_option_liquidity(opt, require_greeks=True))

        regime_reasons = {
            "regime": regime,
            "is_expiry_day": is_expiry_day,
            "india_vix": india_vix,
            "iv_rank": iv_rank,
            "pcr": None if math.isnan(pcr) else pcr,
            "oi_writing_evidence": oi_writing_evidence,
            "level_breakout": bool(market_data.get("level_breakout", False)),
            "futures_oi_change": fut_oi_change,
        }

        rollover_pct = (
            calculate_rollover_percent(market_data.get("front_month_oi"), market_data.get("next_month_oi"))
            if market_data.get("front_month_oi") is not None and market_data.get("next_month_oi") is not None
            else None
        )

        alert_key = f"{trading_day.isoformat()}:{Section.FNO.value}:{symbol_upper}:{expiry_date.isoformat()}:{strategy['name']}"
        latency_info = (
            {**trigger_metadata, "evaluated_at": to_ist(self._clock()).isoformat()}
            if trigger_metadata is not None
            else {
                "source": "sweep",
                "evaluated_at": to_ist(self._clock()).isoformat(),
            }
        )
        metadata: dict[str, Any] = {
            "alert_key": alert_key,
            "latency": latency_info,
            "regime": regime,
            "regime_reasons": regime_reasons,
            "strategy_name": strategy["name"],
            "spot_timestamp": market_data.get("spot_timestamp"),
            "expiry": expiry_date.isoformat(),
            "pcr": None if math.isnan(pcr) else pcr,
            "max_call_oi_strike": walls["max_call_oi_strike"],
            "max_call_oi": walls["max_call_oi"],
            "max_put_oi_strike": walls["max_put_oi_strike"],
            "max_put_oi": walls["max_put_oi"],
            "iv": atm_iv,
            "iv_rank": iv_rank,
            "delta": scaled_legs[0]["delta"],
            "futures_oi_change": fut_oi_change,
            "futures_basis": fut_basis,
            "rollover_percent": rollover_pct,
            "liquidity_checks": {
                "total_chain_options": len(option_chain),
                "liquid_options": liquid_count,
                "spread_limit_pct": self._settings.fno_bid_ask_spread_limit_pct,
                "min_volume": self._settings.fno_min_option_volume,
            },
            "legs": scaled_legs,
            "max_loss_per_lot": max_loss_per_lot,
            "total_max_loss": round(max_loss_per_lot * lots, 2),
            "suggested_lots": lots,
            "lot_size": lot_size,
            "manual_execution_required": True,
            **strategy_extras,
        }

        signal = Signal(
            id=f"sig-fno-{uuid4().hex}",
            timestamp=current_ist,
            trading_day=trading_day,
            section=Section.FNO,
            symbol=symbol_upper,
            instrument_key=underlying.instrument_key,
            direction=strategy["direction"],
            timeframe="5m",
            score=1,
            entry_price=spot,
            stop_loss=None,
            target_1=None,
            target_2=None,
            suggested_qty=lots * lot_size,
            metadata=metadata,
            status=SignalStatus.GENERATED,
            graded_outcome=None,
        )

        persisted, created = await self._repo.insert_signal_if_new(signal)
        if not created:
            self._set_skip_reason("duplicate_signal")
            return None
        return persisted

    async def poll_all(
        self,
        underlyings: list[Instrument],
        *,
        banned_symbols: set[str] | frozenset[str] | None = None,
        fno_enabled: bool | None = None,
        on_signal: Callable[[Signal], Awaitable[None]] | None = None,
    ) -> list[Signal]:
        """Discover actual expiry dates (DB/day-cached) and sweep all optionable underlyings."""
        if not self._settings.option_chain_alert_active:
            return []
        current_ist = to_ist(self._clock())
        if not self._is_within_trading_window(current_ist):
            return []

        today = current_ist.date()
        self._ensure_day_state(today)
        await self.seed_contracts_cache_from_db(today)

        signals: list[Signal] = []
        scanned = 0
        skipped = 0
        skipped_by_reason: dict[str, int] = {}

        def _skip(reason: str) -> None:
            nonlocal skipped
            skipped += 1
            skipped_by_reason[reason] = skipped_by_reason.get(reason, 0) + 1

        with use_request_priority(PRIORITY_NORMAL):
            for underlying in underlyings:
                if not underlying.active:
                    _skip("inactive")
                    continue
                if self._is_banned(underlying, banned_symbols=banned_symbols, fno_enabled=fno_enabled):
                    _skip("banned")
                    continue

                if underlying.instrument_key in self._contracts_cache:
                    contracts = self._contracts_cache[underlying.instrument_key]
                else:
                    try:
                        contracts = await self._contracts_fetcher(self._rest_client, underlying.instrument_key)
                    except UpstoxAuthenticationError:
                        logger.error(
                            "F&O poll aborted due to Upstox authentication error (401) discovering contracts for %s.",
                            underlying.trading_symbol,
                        )
                        raise
                    except (UpstoxAPIError, DataValidationError) as exc:
                        logger.warning(
                            "Contract discovery failed for %s: %s",
                            underlying.trading_symbol,
                            redact_secrets(str(exc)),
                        )
                        _skip("contract_fetch_failed")
                        continue
                    self._contracts_cache[underlying.instrument_key] = contracts

                nearest_expiry = self._nearest_expiry_from_contracts(contracts, today)
                if nearest_expiry is None:
                    _skip("no_contracts")
                    continue

                try:
                    sig = await self.scan_underlying(
                        underlying,
                        nearest_expiry,
                        banned_symbols=banned_symbols,
                        fno_enabled=fno_enabled,
                    )
                except UpstoxAuthenticationError:
                    logger.error(
                        "F&O poll aborted due to Upstox authentication error (401) scanning %s.",
                        underlying.trading_symbol,
                    )
                    raise
                except (UpstoxAPIError, DataValidationError) as exc:
                    logger.warning(
                        "F&O scan failed for %s; skipping underlying: %s",
                        underlying.trading_symbol,
                        redact_secrets(str(exc)),
                    )
                    _skip("scan_failed")
                    continue

                scanned += 1
                skip_reason = _current_skip_reason.get()
                if sig is not None:
                    signals.append(sig)
                    if on_signal is not None:
                        try:
                            await on_signal(sig)
                        except Exception as exc:
                            logger.error(
                                "F&O signal alert callback failed for %s: %s",
                                sig.symbol,
                                redact_secrets(str(exc)),
                            )
                elif skip_reason is not None:
                    skipped_by_reason[skip_reason] = skipped_by_reason.get(skip_reason, 0) + 1
                    skipped += 1

        duration_seconds = max(0.0, (to_ist(self._clock()) - current_ist).total_seconds())
        target_interval = int(self._settings.fno_poll_interval_seconds)
        est_revisit_seconds = max(duration_seconds, float(target_interval))
        sorted_reasons = dict(sorted(skipped_by_reason.items()))
        self.last_poll_summary = {
            "trading_day": today.isoformat(),
            "scanned": scanned,
            "skipped": skipped,
            "skipped_by_reason": sorted_reasons,
            "signals": len(signals),
            "duration_seconds": round(duration_seconds, 3),
            "target_interval_seconds": target_interval,
            "estimated_revisit_seconds": round(est_revisit_seconds, 3),
        }
        logger.info(
            "F&O poll summary (%s): scanned=%d, skipped=%d, signals=%d, duration=%.2fs, "
            "target_interval=%ds, estimated_revisit=%.2fs, skipped_by_reason=%s.",
            today.isoformat(),
            scanned,
            skipped,
            len(signals),
            duration_seconds,
            target_interval,
            est_revisit_seconds,
            sorted_reasons,
        )
        return signals
