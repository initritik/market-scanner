"""Isolated expiry-day orchestrator (NIFTY & SENSEX, dynamic expiry, zero calls on non-expiry days)."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable, Mapping, Sequence
from datetime import date, datetime, timedelta
from typing import Any
from uuid import uuid4

from common.clock import is_weekday, now_ist, to_ist
from common.errors import DataValidationError, UpstoxAPIError, UpstoxAuthenticationError
from common.logging_config import redact_secrets
from common.models import Candle, Instrument
from common.rate_limiter import PRIORITY_HIGH, use_request_priority
from config import Settings
from data.aggregator import CandleAggregator
from risk.charges import (
    calculate_option_round_trip_charges,
    charges_rates_from_settings,
    round_inr,
)
from scanners.expiry.checks import evaluate_expiry_snapshot
from scanners.expiry.models import ExpiryLegState, ExpiryPosition, ExpiryPositionLeg, ExpiryVerdict
from scanners.expiry.parser import parse_expiry_fills
from scanners.expiry.repository import ExpiryRepository
from scanners.expiry.verdict import evaluate_expiry_verdict
from storage.repositories import ScannerRepository
from upstox.instruments import SENSEX_INDEX_KEY
from upstox.options import get_option_chain

logger = logging.getLogger(__name__)

NIFTY_INDEX_KEY = "NSE_INDEX|Nifty 50"
INDEX_SPECS: dict[str, dict[str, str]] = {
    "NIFTY": {"key": NIFTY_INDEX_KEY, "exchange": "NSE", "segment": "NSE_FO"},
    "SENSEX": {"key": SENSEX_INDEX_KEY, "exchange": "BSE", "segment": "BSE_FO"},
}


def detect_expiring_indices_today(
    trading_day: date,
    fo_instruments: Sequence[Instrument],
) -> list[str]:
    """Detect which of NIFTY / SENSEX expire on ``trading_day`` strictly from contracts."""
    expiring: list[str] = []
    for symbol, spec in INDEX_SPECS.items():
        has_today = any(
            inst.active
            and inst.segment == spec["segment"]
            and inst.instrument_type in ("CE", "PE")
            and inst.expiry_date == trading_day
            and (
                inst.underlying_key == spec["key"]
                or (inst.underlying_symbol or "").strip().upper() == symbol
            )
            for inst in fo_instruments
        )
        if has_today:
            expiring.append(symbol)
    return expiring


class ExpiryManager:
    """Self-contained expiry-day scanner & live multi-leg position monitor.

    Completely isolated from Intraday, Swing, F&O, and PortfolioRiskManager:
    - On non-expiry days: zero API calls, zero subscriptions, zero messages.
    - All exceptions stay inside this manager (logged + alerted once).
    - Shares the Upstox REST rate limiter at PRIORITY_HIGH.
    """

    def __init__(
        self,
        settings: Settings,
        expiry_repo: ExpiryRepository,
        main_repo: ScannerRepository,
        aggregator: CandleAggregator,
        *,
        rest_client: Any = None,
        stream_manager: Any = None,
        option_chain_fetcher: Callable[..., Awaitable[list[dict[str, Any]]]] | None = None,
        india_vix_provider: Callable[[], Awaitable[float | None]] | None = None,
        send_recommendation: Callable[[dict[str, Any], Any], Awaitable[bool]] | None = None,
        send_status: Callable[[dict[str, Any]], Awaitable[bool]] | None = None,
        send_alert: Callable[[str], Awaitable[None]] | None = None,
        clock: Callable[[], datetime] = now_ist,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
        loop_interval_seconds: float = 15.0,
    ) -> None:
        self._settings = settings
        self._repo = expiry_repo
        self._main_repo = main_repo
        self._aggregator = aggregator
        self._rest_client = rest_client
        self._stream_manager = stream_manager
        self._chain_fetcher = option_chain_fetcher or get_option_chain
        self._india_vix_provider = india_vix_provider
        self._send_recommendation = send_recommendation
        self._send_status = send_status
        self._send_alert = send_alert
        self._clock = clock
        self._sleep = sleep
        self._loop_interval_seconds = max(0.01, float(loop_interval_seconds))

        self._selected_legs_by_rec: dict[str, set[int]] = {}
        self._last_scan_at: dict[str, datetime] = {}
        self._chain_cache: dict[str, tuple[datetime, list[dict[str, Any]]]] = {}
        self._last_error_alerted_day: date | None = None
        self._resumed_day: date | None = None
        self._task: asyncio.Task[None] | None = None
        self._running = False

    async def get_expiring_indices(self, trading_day: date) -> list[str]:
        """Inspect DB contracts only (zero REST calls) to determine today's expiring indices."""
        nse_fo = await self._main_repo.get_active_instruments(segment="NSE_FO")
        bse_fo = await self._main_repo.get_active_instruments(segment="BSE_FO")
        return detect_expiring_indices_today(trading_day, [*nse_fo, *bse_fo])

    async def resume_on_startup(self, trading_day: date) -> dict[str, Any]:
        """Reload open expiry positions and re-subscribe their legs + index keys after restart."""
        self._resumed_day = trading_day
        positions = await self._repo.get_open_positions(trading_day)
        keys: set[str] = set()
        for pos in positions:
            keys.add(pos.index_key)
            for leg in pos.legs:
                if leg.status == "OPEN":
                    keys.add(leg.instrument_key)
        if keys and self._stream_manager is not None:
            await self._stream_manager.subscribe_active_trade_instruments(sorted(keys))
        return {"open_positions": len(positions), "resubscribed_keys": sorted(keys)}

    def start(self) -> None:
        if self._running or not (self._settings.expiry_alerts_enabled or self._settings.expiry_shadow_mode):
            return
        self._running = True
        self._task = asyncio.create_task(self.run_loop(), name="expiry-day-manager")

    async def stop(self) -> None:
        self._running = False
        task = self._task
        self._task = None
        if task is not None and not task.done():
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass

    async def _alert_error_once(self, trading_day: date, exc: Exception) -> None:
        if self._last_error_alerted_day == trading_day:
            return
        self._last_error_alerted_day = trading_day
        if self._send_alert is not None:
            try:
                await self._send_alert(
                    f"Expiry module error ({trading_day.isoformat()}): {type(exc).__name__}. "
                    "Other scanners continue running unaffected."
                )
            except Exception as notify_exc:
                logger.error("Failed to send expiry error alert: %s", redact_secrets(str(notify_exc)))

    async def run_loop(self) -> None:
        """Isolated asyncio loop; catches and isolates all exceptions."""
        while self._running:
            try:
                await self.tick_once()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                today = to_ist(self._clock()).date()
                logger.exception("Isolated expiry task error (other scanners unaffected): %s", redact_secrets(str(exc)))
                await self._alert_error_once(today, exc)
            await self._sleep(self._loop_interval_seconds)

    async def _fetch_chain_cached(
        self,
        index_symbol: str,
        index_key: str,
        expiry_date: date,
        now_dt: datetime,
        *,
        max_age_seconds: float,
    ) -> tuple[datetime | None, list[dict[str, Any]]]:
        cached = self._chain_cache.get(index_symbol)
        if cached is not None:
            fetched_at, rows = cached
            if (now_dt - fetched_at).total_seconds() < max_age_seconds:
                return fetched_at, rows
        with use_request_priority(PRIORITY_HIGH):
            rows = await self._chain_fetcher(self._rest_client, index_key, expiry_date.isoformat())
        fetched_at = to_ist(self._clock())
        self._chain_cache[index_symbol] = (fetched_at, rows)
        return fetched_at, rows

    def _build_other_index_context(self, current_symbol: str, expiring_today: list[str]) -> dict[str, Any] | None:
        other = "SENSEX" if current_symbol == "NIFTY" else "NIFTY"
        other_key = INDEX_SPECS[other]["key"]
        quote = self._aggregator.get_latest_quote(other_key)
        return {
            "symbol": other,
            "spot": quote.get("ltp") if quote else None,
            "expiring_today": other in expiring_today,
        }

    async def scan_index_once(
        self,
        index_symbol: str,
        trading_day: date,
        now_dt: datetime,
        expiring_today: list[str],
    ) -> dict[str, Any]:
        spec = INDEX_SPECS[index_symbol]
        index_key = spec["key"]
        exchange = spec["exchange"]
        session = await self._repo.get_session(trading_day)

        fetched_at, chain = await self._fetch_chain_cached(
            index_symbol,
            index_key,
            trading_day,
            now_dt,
            max_age_seconds=0.0,  # fresh chain on every 15m recommendation scan
        )
        spot_quote = self._aggregator.get_latest_quote(index_key)
        spot = float(spot_quote["ltp"]) if (spot_quote and spot_quote.get("ltp") is not None) else None
        spot_ts = spot_quote.get("timestamp") if spot_quote else None
        if spot is None and chain:
            spot = next((float(o["underlying_spot_price"]) for o in chain if o.get("underlying_spot_price")), None)
            if spot is not None and spot_ts is None:
                spot_ts = fetched_at

        bars_1m = self._aggregator.get_recent_1m(index_key, limit=120)
        opening_range = self._aggregator.get_opening_range(index_key)
        baseline = await self._main_repo.get_daily_baseline(index_key, trading_day)
        india_vix = await self._india_vix_provider() if self._india_vix_provider is not None else None
        prev_snaps = await self._repo.get_oi_snapshots(trading_day, index_symbol)
        other_ctx = self._build_other_index_context(index_symbol, expiring_today)

        rec = evaluate_expiry_snapshot(
            index_symbol=index_symbol,
            index_key=index_key,
            exchange=exchange,
            expiry_date=trading_day,
            now_ist_dt=now_dt,
            spot=spot,
            spot_timestamp=spot_ts,
            chain_fetched_at=fetched_at,
            option_chain=chain,
            bars_1m=bars_1m,
            opening_range=opening_range,
            baseline=baseline,
            spot_atp=spot_quote.get("atp") if spot_quote else None,
            india_vix=india_vix,
            previous_snapshots=prev_snaps,
            other_index_context=other_ctx,
            daily_realized_pnl=float(session["daily_realized_pnl_inr"]),
            settings=self._settings,
        )

        # Save OI snapshot for 15m/30m deltas.
        if spot is not None and spot > 0:
            await self._repo.save_oi_snapshot(
                trading_day=trading_day,
                index_symbol=index_symbol,
                expiry_date=trading_day.isoformat(),
                captured_at=now_dt,
                snapshot=rec["snapshot"],
            )

        rec_id = f"xrec-{uuid4().hex[:12]}"
        slot_key = now_dt.strftime("%Y-%m-%d:%H:%M")
        is_shadow = bool(self._settings.expiry_shadow_mode or not self._settings.expiry_alerts_enabled)
        rec["id"] = rec_id
        rec["trading_day"] = trading_day.isoformat()
        rec["alert_key"] = f"EXPIRY:{slot_key}:{index_symbol}"
        rec["shadow_mode"] = is_shadow
        rec["sent_to_telegram"] = False
        rec["status"] = "SHADOW" if is_shadow else ("NO_TRADE" if rec["decision"] == "NO_TRADE" else "ACTIVE")

        inserted = await self._repo.insert_recommendation_if_new(rec)
        if not inserted:
            return rec

        self._selected_legs_by_rec[rec_id] = {int(l["leg_number"]) for l in rec["legs"]}
        logger.info(
            "Expiry scan %s (%s): decision=%s checks=%d/%d shadow=%s.",
            index_symbol,
            now_dt.strftime("%H:%M"),
            rec["decision"],
            rec["checks_passed"],
            rec["checks_total"],
            is_shadow,
        )

        if not is_shadow and self._send_recommendation is not None:
            sent = await self._send_recommendation(rec, self._selected_legs_by_rec[rec_id])
            if sent:
                rec["sent_to_telegram"] = True
                await self._repo.mark_recommendation_sent(rec_id)
        return rec

    async def _update_outcomes(self, trading_day: date, now_dt: datetime) -> None:
        recs = await self._repo.list_recommendations(trading_day)
        cur_time = now_dt.timetz().replace(tzinfo=None)
        for rec in recs:
            created = to_ist(datetime.fromisoformat(rec["created_at"]))
            idx_key = rec["index_key"]
            spot_q = self._aggregator.get_latest_quote(idx_key)
            spot_now = float(spot_q["ltp"]) if (spot_q and spot_q.get("ltp") is not None) else None
            if spot_now is None:
                continue
            entry_spot = (rec.get("inputs") or {}).get("spot")
            move = (spot_now - float(entry_spot)) if entry_spot else None
            payload = {
                "checked_at": now_dt.isoformat(),
                "spot": spot_now,
                "spot_move_from_signal": round(move, 2) if move is not None else None,
            }
            elapsed_min = (now_dt - created).total_seconds() / 60.0
            if elapsed_min >= 15 and rec.get("outcome_15m") is None:
                await self._repo.update_recommendation_outcome(rec["id"], "15m", payload)
            if elapsed_min >= 30 and rec.get("outcome_30m") is None:
                await self._repo.update_recommendation_outcome(rec["id"], "30m", payload)
            if elapsed_min >= 60 and rec.get("outcome_60m") is None:
                await self._repo.update_recommendation_outcome(rec["id"], "60m", payload)
            if cur_time >= self._settings.expiry_outcome_cutoff_time and rec.get("outcome_1515") is None:
                await self._repo.update_recommendation_outcome(rec["id"], "1515", payload)

    async def _build_position_status(
        self,
        pos: ExpiryPosition,
        now_dt: datetime,
        *,
        refresh_chain: bool = False,
    ) -> dict[str, Any]:
        open_legs = [leg for leg in pos.legs if leg.status == "OPEN"]
        chain_rows: list[dict[str, Any]] = []
        chain_ts: datetime | None = None
        if refresh_chain or pos.index_symbol in self._chain_cache:
            if refresh_chain:
                chain_ts, chain_rows = await self._fetch_chain_cached(
                    pos.index_symbol,
                    pos.index_key,
                    pos.expiry_date,
                    now_dt,
                    max_age_seconds=float(self._settings.expiry_chain_refresh_seconds),
                )
            else:
                chain_ts, chain_rows = self._chain_cache[pos.index_symbol]
        chain_by_key = {str(r["instrument_key"]): r for r in chain_rows}

        rates = charges_rates_from_settings(self._settings)
        leg_states: list[ExpiryLegState] = []
        total_net_pnl = 0.0
        all_priced = True
        max_age_seen: float | None = None

        for leg in open_legs:
            ws_q = self._aggregator.get_latest_quote(leg.instrument_key)
            chain_leg = chain_by_key.get(leg.instrument_key)
            cmd = (chain_leg or {}).get("market_data") or {}

            exec_price: float | None = None
            price_source: str | None = None
            quote_ts: datetime | None = None

            # Executable price: bid to SELL (long), ask to BUY BACK (short).
            if ws_q is not None:
                cand = ws_q.get("bid_price") if leg.side == "BUY" else ws_q.get("ask_price")
                if cand is not None and float(cand) > 0:
                    exec_price = float(cand)
                    price_source = "ws_bid" if leg.side == "BUY" else "ws_ask"
                    quote_ts = ws_q.get("timestamp")
            if exec_price is None and chain_leg is not None:
                cand = cmd.get("bid_price") if leg.side == "BUY" else cmd.get("ask_price")
                if cand is not None and float(cand) > 0:
                    exec_price = float(cand)
                    price_source = "chain_bid" if leg.side == "BUY" else "chain_ask"
                    quote_ts = chain_ts
            if exec_price is None and ws_q is not None and ws_q.get("ltp") is not None:
                exec_price = float(ws_q["ltp"])
                price_source = "ws_ltp"
                quote_ts = ws_q.get("timestamp")

            age_s = (to_ist(now_dt) - to_ist(quote_ts)).total_seconds() if quote_ts is not None else None
            if age_s is not None:
                max_age_seen = age_s if max_age_seen is None else max(max_age_seen, age_s)

            net_now: float | None = None
            charges_now: float | None = None
            if exec_price is not None:
                bd = calculate_option_round_trip_charges(
                    leg.side,
                    leg.entry_price,
                    exec_price,
                    leg.taken_lots * leg.lot_size,
                    exchange=leg.exchange,
                    rates=rates,
                )
                net_now = float(round_inr(bd.net_pnl))
                charges_now = float(round_inr(bd.total_charges))
                total_net_pnl += net_now
            else:
                all_priced = False

            leg_states.append(
                ExpiryLegState(
                    leg_number=leg.leg_number,
                    instrument_key=leg.instrument_key,
                    trading_symbol=leg.trading_symbol,
                    exchange=leg.exchange,
                    option_type=leg.option_type,
                    side=leg.side,
                    strike_price=leg.strike_price,
                    lot_size=leg.lot_size,
                    planned_lots=leg.planned_lots,
                    taken_lots=leg.taken_lots,
                    entry_price=leg.entry_price,
                    executable_price=exec_price,
                    price_source=price_source,
                    stop_price=leg.stop_price,
                    min_target_price=leg.min_target_price,
                    target_price=leg.target_price,
                    trailed_to_min_target=leg.trailed_to_min_target,
                    net_pnl_now=net_now,
                    charges_now=charges_now,
                    data_age_seconds=age_s,
                    exit_action="SELL" if leg.side == "BUY" else "BUY BACK",
                )
            )

        session = await self._repo.get_session(pos.trading_day)
        spot_q = self._aggregator.get_latest_quote(pos.index_key)
        spot_now = float(spot_q["ltp"]) if (spot_q and spot_q.get("ltp") is not None) else None
        spot_ts = spot_q.get("timestamp") if spot_q else None

        # Derive live trend/OI reversal & setup-validity from the same deterministic checks.
        trend_or_oi_reversed = False
        setup_still_valid = False
        if chain_rows and spot_now is not None and spot_now > 0:
            bars_1m = self._aggregator.get_recent_1m(pos.index_key, limit=120)
            opening_range = self._aggregator.get_opening_range(pos.index_key)
            baseline = await self._main_repo.get_daily_baseline(pos.index_key, pos.trading_day)
            prev_snaps = await self._repo.get_oi_snapshots(pos.trading_day, pos.index_symbol)
            live_eval = evaluate_expiry_snapshot(
                index_symbol=pos.index_symbol,
                index_key=pos.index_key,
                exchange=pos.exchange,
                expiry_date=pos.expiry_date,
                now_ist_dt=now_dt,
                spot=spot_now,
                spot_timestamp=spot_ts,
                chain_fetched_at=chain_ts,
                option_chain=chain_rows,
                bars_1m=bars_1m,
                opening_range=opening_range,
                baseline=baseline,
                spot_atp=spot_q.get("atp") if spot_q else None,
                india_vix=None,
                previous_snapshots=prev_snaps,
                other_index_context=None,
                daily_realized_pnl=float(session["daily_realized_pnl_inr"]),
                settings=self._settings,
            )
            chk_by_name = {c["name"]: c for c in live_eval["checks"]}
            trend_chk = chk_by_name.get("Trend") or {}
            oi_chk = chk_by_name.get("OI") or {}
            data_chk = chk_by_name.get("Data") or {}
            liq_chk = chk_by_name.get("Liquidity") or {}
            trend_bias = (trend_chk.get("details") or {}).get("bias")
            oi_bias = (oi_chk.get("details") or {}).get("oi_bias")
            opposite = "BEARISH" if pos.direction == "BULLISH" else "BULLISH"
            if trend_bias == opposite or oi_bias == opposite:
                trend_or_oi_reversed = True
            setup_still_valid = bool(
                data_chk.get("passed")
                and liq_chk.get("passed")
                and trend_bias == pos.direction
                and oi_bias == pos.direction
            )

        additional_loss_if_add_inr: float | None = None
        if any(ls.taken_lots < ls.planned_lots for ls in leg_states):
            extra_loss = 0.0
            for ls in leg_states:
                rem_lots = max(0, ls.planned_lots - ls.taken_lots)
                if rem_lots <= 0 or ls.executable_price is None:
                    continue
                add_qty = rem_lots * ls.lot_size
                exit_ref = (
                    ls.stop_price
                    if ls.stop_price is not None
                    else (0.0 if ls.side == "BUY" else ls.executable_price * 2.0)
                )
                bd_add = calculate_option_round_trip_charges(
                    ls.side,
                    ls.executable_price,
                    exit_ref,
                    add_qty,
                    exchange=ls.exchange,
                    rates=rates,
                )
                extra_loss += max(0.0, float(-bd_add.net_pnl))
            additional_loss_if_add_inr = round(extra_loss, 2)

        verdict_res = evaluate_expiry_verdict(
            now_ist_dt=now_dt,
            legs=leg_states,
            basket_net_pnl=round(total_net_pnl, 2) if all_priced else None,
            realized_pnl_today=float(session["daily_realized_pnl_inr"]),
            basket_target_net_profit=pos.basket.get("net_profit_at_target"),
            trade_max_loss_inr=self._settings.expiry_max_loss_per_trade_inr,
            daily_max_loss_inr=self._settings.expiry_max_loss_per_day_inr,
            max_data_age_seconds=float(self._settings.expiry_max_data_age_seconds),
            force_exit_time=self._settings.expiry_force_exit_time,
            trend_or_oi_reversed=trend_or_oi_reversed,
            setup_still_valid=setup_still_valid,
            spot_price=spot_now,
            entry_range=pos.entry_range,
            additional_loss_if_add_inr=additional_loss_if_add_inr,
        )

        # Persist trailing stop upgrades (half-target -> min_target).
        for leg_no, new_stop in verdict_res.updated_stops.items():
            target_leg = next((l for l in open_legs if l.leg_number == leg_no), None)
            if target_leg is not None:
                await self._repo.update_leg(
                    target_leg.id,
                    {"stop_price": new_stop, "trailed_to_min_target": True},
                )

        return {
            "position_id": pos.id,
            "index_symbol": pos.index_symbol,
            "strategy_name": pos.strategy_name,
            "timestamp": now_dt.isoformat(),
            "max_data_age_seconds": max_age_seen,
            "verdict": verdict_res.verdict.value,
            "reason": verdict_res.reason,
            "immediate": verdict_res.immediate,
            "rule_index": verdict_res.rule_index,
            "exit_order": verdict_res.exit_order,
            "basket_net_pnl": round(total_net_pnl, 2) if all_priced else None,
            "legs": [
                {
                    "leg_number": ls.leg_number,
                    "trading_symbol": ls.trading_symbol,
                    "exit_action": ls.exit_action,
                    "taken_lots": ls.taken_lots,
                    "planned_lots": ls.planned_lots,
                    "entry_price": ls.entry_price,
                    "executable_price": ls.executable_price,
                    "price_source": ls.price_source,
                    "stop_price": verdict_res.updated_stops.get(ls.leg_number, ls.stop_price),
                    "min_target_price": ls.min_target_price,
                    "net_pnl_now": ls.net_pnl_now,
                }
                for ls in leg_states
            ],
        }

    async def tick_once(self) -> dict[str, Any]:
        """Execute one isolated check cycle (no-op when disabled or on non-expiry days!)."""
        if not (self._settings.expiry_alerts_enabled or self._settings.expiry_shadow_mode):
            return {"active": False, "reason": "disabled"}
        now_dt = to_ist(self._clock())
        trading_day = now_dt.date()
        if not is_weekday(trading_day):
            return {"active": False, "reason": "weekend"}

        expiring = await self.get_expiring_indices(trading_day)
        open_positions = await self._repo.get_open_positions(trading_day)
        if not expiring and not open_positions:
            # Non-expiry day: ZERO API calls, ZERO subscriptions, ZERO messages!
            return {"active": False, "reason": "non_expiry_day"}

        if self._resumed_day != trading_day:
            await self.resume_on_startup(trading_day)

        cur_time = now_dt.timetz().replace(tzinfo=None)
        session = await self._repo.get_session(trading_day)
        recs_generated: list[dict[str, Any]] = []
        statuses_sent = 0

        # 1. 15-minute recommendations from 09:30 to 14:45 IST (INCLUDING 11:30-13:30 midday!).
        if (
            expiring
            and not session["recommendations_stopped"]
            and self._settings.expiry_scan_start <= cur_time <= self._settings.expiry_scan_end
        ):
            for idx_sym in expiring:
                last_at = self._last_scan_at.get(idx_sym)
                if last_at is None or (now_dt - last_at).total_seconds() >= self._settings.expiry_scan_interval_seconds:
                    self._last_scan_at[idx_sym] = now_dt
                    rec = await self.scan_index_once(idx_sym, trading_day, now_dt, expiring)
                    recs_generated.append(rec)

        # 2. Monitor open taken expiry positions (1m chain refresh, 2m status, immediate alerts).
        for pos in open_positions:
            snap = await self._build_position_status(pos, now_dt, refresh_chain=True)
            imm_key = f"{snap['rule_index']}:{snap['verdict']}"
            due_periodic = (
                pos.last_status_sent_at is None
                or (now_dt - pos.last_status_sent_at).total_seconds() >= self._settings.expiry_status_interval_seconds
            )
            send_immediate = bool(snap["immediate"]) and pos.last_immediate_key != imm_key
            if (due_periodic or send_immediate) and self._send_status is not None and not self._settings.expiry_shadow_mode:
                if await self._send_status(snap):
                    statuses_sent += 1
                    updates: dict[str, Any] = {"last_status_sent_at": now_dt}
                    if send_immediate:
                        updates["last_immediate_key"] = imm_key
                    await self._repo.update_position(pos.id, updates)

        # 3. Record outcomes after 15m, 30m, 60m, and at 15:15 IST.
        if expiring:
            await self._update_outcomes(trading_day, now_dt)

        return {
            "active": True,
            "expiring": expiring,
            "recommendations": recs_generated,
            "open_positions": len(open_positions),
            "statuses_sent": statuses_sent,
        }

    # ------------------------------------------------------------------
    # Prompt 4 Take Flow & Command Operations
    # ------------------------------------------------------------------

    def toggle_leg(self, rec_id: str, leg_no: int) -> set[int]:
        current = self._selected_legs_by_rec.setdefault(rec_id, set())
        if leg_no in current:
            current.remove(leg_no)
        else:
            current.add(leg_no)
        return set(current)

    def get_selected_legs(self, rec_id: str, rec: Mapping[str, Any]) -> set[int]:
        if rec_id not in self._selected_legs_by_rec:
            self._selected_legs_by_rec[rec_id] = {int(l["leg_number"]) for l in (rec.get("legs") or [])}
        return set(self._selected_legs_by_rec[rec_id])

    async def validate_rec_for_take(self, rec_id: str, now_dt: datetime | None = None) -> tuple[dict[str, Any] | None, str | None]:
        rec = await self._repo.get_recommendation(rec_id)
        if rec is None:
            return None, "Recommendation not found."
        if rec["decision"] != "TRADE" or not rec["legs"]:
            return None, "Recommendation is NO TRADE."
        if rec["status"] == "TAKEN":
            return None, "Recommendation was already marked taken."
        eff_now = to_ist(now_dt or self._clock())
        valid_until = to_ist(datetime.fromisoformat(rec["valid_until"]))
        if eff_now > valid_until:
            await self._repo.mark_recommendation_status(rec_id, "EXPIRED")
            return None, f"Recommendation expired at {valid_until.strftime('%H:%M IST')}."
        return rec, None

    async def mark_taken(
        self,
        rec_id: str,
        fills_text: str,
        *,
        selected_leg_nos: set[int] | None = None,
        now_dt: datetime | None = None,
    ) -> ExpiryPosition:
        eff_now = to_ist(now_dt or self._clock())
        rec, err = await self.validate_rec_for_take(rec_id, now_dt=eff_now)
        if err is not None or rec is None:
            raise DataValidationError(err or "Recommendation unavailable.")

        planned_by_no = {int(l["leg_number"]): l for l in rec["legs"]}
        selected = set(selected_leg_nos) if selected_leg_nos is not None else self.get_selected_legs(rec_id, rec)
        if not selected:
            raise DataValidationError("Select at least one leg before marking taken.")
        fills = parse_expiry_fills(
            fills_text,
            allowed_leg_numbers=planned_by_no.keys(),
            required_leg_numbers=selected,
        )

        rates = charges_rates_from_settings(self._settings)
        pos_id = f"xpos-{uuid4().hex[:10]}"
        legs: list[ExpiryPositionLeg] = []
        sub_keys: list[str] = [str(rec["index_key"])]
        for leg_no in sorted(selected):
            spec = planned_by_no[leg_no]
            fill_price, lots = fills[leg_no]
            qty = lots * int(spec["lot_size"])
            min_tgt = calculate_option_min_target_from_spec(
                str(spec["side"]), fill_price, qty, str(spec["exchange"]), rates
            )
            legs.append(
                ExpiryPositionLeg(
                    id=f"xleg-{uuid4().hex[:10]}",
                    position_id=pos_id,
                    leg_number=leg_no,
                    instrument_key=str(spec["instrument_key"]),
                    trading_symbol=str(spec["trading_symbol"]),
                    exchange=str(spec["exchange"]),
                    option_type=str(spec["option_type"]),
                    side=str(spec["side"]),
                    strike_price=float(spec["strike_price"]),
                    expiry_date=date.fromisoformat(str(spec["expiry_date"])),
                    lot_size=int(spec["lot_size"]),
                    planned_lots=int(spec["lots"]),
                    taken_lots=lots,
                    entry_price=fill_price,
                    stop_price=spec.get("stop_price"),
                    min_target_price=min_tgt,
                    target_price=spec.get("target_price"),
                    status="OPEN",
                )
            )
            sub_keys.append(str(spec["instrument_key"]))

        pos = ExpiryPosition(
            id=pos_id,
            recommendation_id=rec_id,
            trading_day=date.fromisoformat(str(rec["trading_day"])),
            index_symbol=str(rec["index_symbol"]),
            index_key=str(rec["index_key"]),
            expiry_date=date.fromisoformat(str(rec["expiry_date"])),
            exchange=str(rec.get("exchange") or INDEX_SPECS.get(str(rec["index_symbol"]), {}).get("exchange") or "NSE"),
            strategy_name=str(rec["strategy_name"]),
            direction=str(rec["direction"]),
            entry_spot=(rec.get("inputs") or {}).get("spot"),
            planned_legs=list(rec["legs"]),
            entry_range=(rec.get("basket") or {}).get("entry_spot_range"),
            basket=dict(rec.get("basket") or {}),
            status="OPEN",
            opened_at=eff_now,
            legs=tuple(legs),
        )
        await self._repo.create_position(pos, now_dt=eff_now)
        # Stop 15-minute recommendations for the rest of the day once taken!
        await self._repo.upsert_session(
            pos.trading_day,
            eff_now,
            recommendations_stopped=True,
            stopped_reason="Position marked taken",
        )
        if self._stream_manager is not None:
            await self._stream_manager.subscribe_active_trade_instruments(sorted(set(sub_keys)))
        return pos

    async def add_lots(self, leg_no: int, fill_price: float, lots: int, *, now_dt: datetime | None = None) -> ExpiryPositionLeg:
        if fill_price <= 0 or lots <= 0:
            raise DataValidationError("Price and lots must be positive.")
        eff_now = to_ist(now_dt or self._clock())
        positions = await self._repo.get_open_positions(eff_now.date())
        for pos in positions:
            leg = next((l for l in pos.legs if l.leg_number == leg_no and l.status == "OPEN"), None)
            if leg is None:
                continue
            # Never average down a losing leg!
            if (leg.side == "BUY" and fill_price < leg.entry_price) or (leg.side == "SELL" and fill_price > leg.entry_price):
                raise DataValidationError("Refusing to average down a losing leg.")
            new_lots = leg.taken_lots + lots
            new_entry = ((leg.entry_price * leg.taken_lots) + (fill_price * lots)) / new_lots
            rates = charges_rates_from_settings(self._settings)
            # Enforce expiry per-trade and daily loss limits before adding lots.
            projected_trade_loss = 0.0
            for open_leg in pos.legs:
                if open_leg.status != "OPEN":
                    continue
                eff_lots = new_lots if open_leg.id == leg.id else open_leg.taken_lots
                eff_entry = new_entry if open_leg.id == leg.id else open_leg.entry_price
                eff_exit = (
                    open_leg.stop_price
                    if open_leg.stop_price is not None
                    else (0.0 if open_leg.side == "BUY" else eff_entry * 2.0)
                )
                bd_leg = calculate_option_round_trip_charges(
                    open_leg.side,
                    eff_entry,
                    eff_exit,
                    eff_lots * open_leg.lot_size,
                    exchange=open_leg.exchange,
                    rates=rates,
                )
                projected_trade_loss += max(0.0, float(-bd_leg.net_pnl))
            trade_cap = self._settings.expiry_max_loss_per_trade_inr
            day_cap = self._settings.expiry_max_loss_per_day_inr
            if trade_cap is not None and projected_trade_loss > trade_cap:
                raise DataValidationError(
                    f"Add exceeds EXPIRY_MAX_LOSS_PER_TRADE_INR (₹{projected_trade_loss:,.2f} > ₹{trade_cap:,.2f})."
                )
            if day_cap is not None:
                session = await self._repo.get_session(eff_now.date())
                realized_today = float(session["daily_realized_pnl_inr"])
                if (projected_trade_loss - min(0.0, realized_today)) > day_cap:
                    raise DataValidationError(
                        f"Add exceeds EXPIRY_MAX_LOSS_PER_DAY_INR (cap ₹{day_cap:,.2f})."
                    )
            new_min_tgt = calculate_option_min_target_from_spec(
                leg.side, new_entry, new_lots * leg.lot_size, leg.exchange, rates
            )
            await self._repo.update_leg(
                leg.id,
                {"taken_lots": new_lots, "entry_price": round(new_entry, 4), "min_target_price": new_min_tgt},
            )
            updated = await self._repo.get_position(pos.id)
            assert updated is not None
            return next(l for l in updated.legs if l.id == leg.id)
        raise DataValidationError(f"No open expiry leg #{leg_no} found today.")

    async def exit_leg(self, leg_no: int, exit_price: float, *, now_dt: datetime | None = None) -> dict[str, Any]:
        if exit_price < 0:
            raise DataValidationError("Exit price cannot be negative.")
        eff_now = to_ist(now_dt or self._clock())
        positions = await self._repo.get_open_positions(eff_now.date())
        for pos in positions:
            leg = next((l for l in pos.legs if l.leg_number == leg_no and l.status == "OPEN"), None)
            if leg is None:
                continue
            bd = calculate_option_round_trip_charges(
                leg.side,
                leg.entry_price,
                exit_price,
                leg.taken_lots * leg.lot_size,
                exchange=leg.exchange,
                rates=charges_rates_from_settings(self._settings),
            )
            net_pnl = float(round_inr(bd.net_pnl))
            await self._repo.update_leg(
                leg.id,
                {"status": "CLOSED", "exit_price": exit_price, "realized_pnl": net_pnl, "closed_at": eff_now},
            )
            pos_realized = float(pos.realized_pnl) + net_pnl
            remaining_open = [l for l in pos.legs if l.id != leg.id and l.status == "OPEN"]
            pos_updates: dict[str, Any] = {"realized_pnl": round(pos_realized, 2)}
            unsub_keys = [leg.instrument_key]
            if not remaining_open:
                pos_updates["status"] = "CLOSED"
                pos_updates["closed_at"] = eff_now
                unsub_keys.append(pos.index_key)
            await self._repo.update_position(pos.id, pos_updates)
            await self._repo.upsert_session(pos.trading_day, eff_now, add_realized_pnl=net_pnl)
            if self._stream_manager is not None:
                await self._stream_manager.unsubscribe_instruments(unsub_keys)
            return {
                "position_id": pos.id,
                "leg_number": leg_no,
                "trading_symbol": leg.trading_symbol,
                "gross_pnl": float(round_inr(bd.gross_pnl)),
                "total_charges": float(round_inr(bd.total_charges)),
                "net_pnl": net_pnl,
                "position_closed": not remaining_open,
            }
        raise DataValidationError(f"No open expiry leg #{leg_no} found today.")

    async def stop_recommendations(self, trading_day: date | None = None, *, reason: str = "Stopped by user") -> dict[str, Any]:
        eff_now = to_ist(self._clock())
        day = trading_day or eff_now.date()
        return await self._repo.upsert_session(day, eff_now, recommendations_stopped=True, stopped_reason=reason)

    async def get_status_snapshots(self, *, now_dt: datetime | None = None) -> list[dict[str, Any]]:
        eff_now = to_ist(now_dt or self._clock())
        positions = await self._repo.get_open_positions(eff_now.date())
        return [await self._build_position_status(pos, eff_now, refresh_chain=False) for pos in positions]


def calculate_option_min_target_from_spec(
    side: str,
    entry_price: float,
    quantity: int,
    exchange: str,
    rates: Any,
) -> float:
    from scanners.expiry.checks import calculate_option_min_target

    return calculate_option_min_target(side, entry_price, quantity, exchange=exchange, rates=rates)
