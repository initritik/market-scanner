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
from common.models import Candle, Direction, Instrument
from common.rate_limiter import PRIORITY_HIGH, use_request_priority
from config import Settings
from data.aggregator import CandleAggregator
from risk.charges import (
    calculate_option_round_trip_charges,
    charges_rates_from_settings,
    round_inr,
)
from indicators.technicals import compute_daily_baseline
from scanners.expiry.checks import (
    _round_tick,
    compute_spread_basket_economics,
    evaluate_expiry_snapshot,
)
from scanners.expiry.models import ExpiryLegState, ExpiryPosition, ExpiryPositionLeg, ExpiryVerdict
from scanners.expiry.parser import parse_expiry_fills
from scanners.expiry.repository import ExpiryRepository
from scanners.expiry.verdict import evaluate_expiry_verdict
from storage.repositories import ScannerRepository
from upstox.candles import get_current_day_candles, get_daily_candles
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
        intraday_candle_fetcher: Callable[..., Awaitable[list[Candle]]] | None = None,
        daily_candle_fetcher: Callable[..., Awaitable[list[Candle]]] | None = None,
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
        self._intraday_fetcher = intraday_candle_fetcher
        self._daily_fetcher = daily_candle_fetcher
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
        self._missing_data_alerted: set[tuple[date, str]] = set()
        self._backfilled_indices_day: dict[str, date] = {}
        self._subscribed_expiry_index_keys: set[str] = set()
        self._resumed_day: date | None = None
        self._monitor_only: bool = False
        self._warned_monitor_only_day: date | None = None
        self._task: asyncio.Task[None] | None = None
        self._running = False

    async def has_open_positions(self, trading_day: date | None = None) -> bool:
        """Return True if any open expiry position exists (for ``trading_day`` or any day)."""
        return bool(await self._repo.get_open_positions(trading_day))

    async def get_open_position_keys(self, trading_day: date | None = None) -> set[str]:
        """Return index and open-leg instrument keys for all open expiry positions."""
        positions = await self._repo.get_open_positions(trading_day)
        keys: set[str] = set()
        for pos in positions:
            keys.add(pos.index_key)
            for leg in pos.legs:
                if leg.status == "OPEN":
                    keys.add(leg.instrument_key)
        return keys

    async def get_expiring_indices(self, trading_day: date) -> list[str]:
        """Inspect DB contracts only (zero REST calls) to determine today's expiring indices."""
        nse_fo = await self._main_repo.get_active_instruments(segment="NSE_FO")
        bse_fo = await self._main_repo.get_active_instruments(segment="BSE_FO")
        return detect_expiring_indices_today(trading_day, [*nse_fo, *bse_fo])

    async def _alert_missing_data_once(
        self,
        trading_day: date,
        index_symbol: str,
        missing_data: list[str],
    ) -> None:
        if not missing_data:
            return
        dedup_key = (trading_day, index_symbol)
        if dedup_key in self._missing_data_alerted:
            return
        self._missing_data_alerted.add(dedup_key)
        if self._send_alert is not None:
            try:
                await self._send_alert(
                    f"Expiry {index_symbol} ({trading_day.isoformat()}) missing data: "
                    f"{', '.join(missing_data)}. Recommendations will report this until data is available."
                )
            except Exception as notify_exc:
                logger.error("Failed to send missing-data alert: %s", redact_secrets(str(notify_exc)))

    async def _prepare_expiring_index(
        self,
        index_symbol: str,
        trading_day: date,
        now_dt: datetime,
    ) -> None:
        """Subscribe expiring index, backfill today's 1m candles + OR, and compute previous-day baseline."""
        if self._backfilled_indices_day.get(index_symbol) == trading_day:
            return
        index_key = INDEX_SPECS[index_symbol]["key"]
        self._subscribed_expiry_index_keys.add(index_key)
        self._aggregator.enable_full_session_1m(index_key)
        if self._stream_manager is not None:
            await self._stream_manager.subscribe_active_trade_instruments([index_key])

        # Backfill today's 1m candles (including opening range) when REST client or fetcher is available.
        if self._intraday_fetcher is not None or self._rest_client is not None:
            try:
                with use_request_priority(PRIORITY_HIGH):
                    if self._intraday_fetcher is not None:
                        candles_1m = await self._intraday_fetcher(self._rest_client, index_key)
                    else:
                        candles_1m = await get_current_day_candles(
                            self._rest_client, index_key, unit="minutes", interval=1
                        )
                if candles_1m:
                    self._aggregator.seed_intraday_candles(
                        index_key,
                        candles_1m,
                        trading_day=trading_day,
                        now=now_dt,
                    )
            except Exception as exc:
                logger.warning(
                    "Expiry intraday 1m backfill failed for %s: %s",
                    index_symbol,
                    redact_secrets(str(exc)),
                )

        # Compute and persist previous-day baseline if missing or incomplete (PDH/PDL/PDC).
        stored_bl = await self._main_repo.get_daily_baseline(index_key, trading_day)
        has_levels = (
            stored_bl is not None
            and stored_bl.get("pdh") is not None
            and stored_bl.get("pdl") is not None
            and stored_bl.get("pdc") is not None
        )
        if not has_levels and (self._daily_fetcher is not None or self._rest_client is not None):
            try:
                start_d = trading_day - timedelta(days=15)
                end_d = trading_day - timedelta(days=1)
                with use_request_priority(PRIORITY_HIGH):
                    if self._daily_fetcher is not None:
                        daily = await self._daily_fetcher(self._rest_client, index_key, start_d, end_d)
                    else:
                        daily = await get_daily_candles(self._rest_client, index_key, start_d, end_d)
                prior_bars = [c for c in daily if to_ist(c.timestamp).date() < trading_day]
                if prior_bars:
                    computed = compute_daily_baseline(prior_bars, prior_bars, min_required_candles=1)
                    if computed.get("pdh") is not None and computed.get("pdl") is not None:
                        await self._main_repo.upsert_daily_baseline(
                            {
                                "instrument_key": index_key,
                                "trade_date": trading_day.isoformat(),
                                "pdh": computed["pdh"],
                                "pdl": computed["pdl"],
                                "pdc": computed["pdc"],
                                "is_complete": 1,
                                "updated_at": to_ist(now_dt).isoformat(),
                            }
                        )
            except Exception as exc:
                logger.warning(
                    "Expiry daily baseline backfill failed for %s: %s",
                    index_symbol,
                    redact_secrets(str(exc)),
                )

        self._backfilled_indices_day[index_symbol] = trading_day

    async def resume_on_startup(
        self,
        trading_day: date,
        *,
        monitor_only: bool = False,
    ) -> dict[str, Any]:
        """Reload open expiry positions and re-subscribe legs (and expiring indices when active)."""
        self._resumed_day = trading_day
        now_dt = to_ist(self._clock())
        effective_monitor_only = bool(monitor_only or not self._settings.expiry_active)
        if not effective_monitor_only:
            expiring = await self.get_expiring_indices(trading_day)
            for idx_sym in expiring:
                await self._prepare_expiring_index(idx_sym, trading_day, now_dt)

        positions = await self._repo.get_open_positions(trading_day)
        if effective_monitor_only and not positions:
            positions = await self._repo.get_open_positions()
        keys: set[str] = set()
        for pos in positions:
            keys.add(pos.index_key)
            for leg in pos.legs:
                if leg.status == "OPEN":
                    keys.add(leg.instrument_key)
        if keys and self._stream_manager is not None:
            await self._stream_manager.subscribe_active_trade_instruments(sorted(keys))
        return {"open_positions": len(positions), "resubscribed_keys": sorted(keys)}

    def start(self, *, monitor_only: bool = False) -> None:
        self._monitor_only = bool(monitor_only)
        if self._running:
            return
        if not self._settings.expiry_active and not self._monitor_only:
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
        await self._prepare_expiring_index(index_symbol, trading_day, now_dt)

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

        bars_1m = self._aggregator.get_session_1m(index_key, trading_day=trading_day)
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

        # Explicitly report missing market data (1m bars, opening range, baseline, option chain).
        missing_data: list[str] = []
        if not chain:
            missing_data.append("option chain")
        if not bars_1m:
            missing_data.append("1m bars")
        or_end_time = (datetime.combine(trading_day, self._settings.market_open, tzinfo=now_dt.tzinfo) + timedelta(minutes=15)).timetz().replace(tzinfo=None)
        if now_dt.timetz().replace(tzinfo=None) >= or_end_time and opening_range is None:
            missing_data.append("opening range (09:15-09:30)")
        if baseline is None or baseline.get("pdh") is None or baseline.get("pdl") is None or baseline.get("pdc") is None:
            missing_data.append("previous-day baseline (PDH/PDL/PDC)")
        rec["missing_data"] = missing_data
        rec["inputs"]["missing_data"] = missing_data
        if missing_data:
            await self._alert_missing_data_once(trading_day, index_symbol, missing_data)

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
        is_shadow = self._settings.expiry_effective_shadow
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
        # Rich outcome tracking: spot move + executable exit price & net P&L after charges per leg/basket.
        rates = charges_rates_from_settings(self._settings)
        for rec in recs:
            created = to_ist(datetime.fromisoformat(rec["created_at"]))
            idx_sym = str(rec["index_symbol"])
            idx_key = rec["index_key"]
            spot_q = self._aggregator.get_latest_quote(idx_key)
            spot_now = float(spot_q["ltp"]) if (spot_q and spot_q.get("ltp") is not None) else None
            if spot_now is None:
                continue
            entry_spot = (rec.get("inputs") or {}).get("spot")
            move = (spot_now - float(entry_spot)) if entry_spot else None
            chain_by_key: dict[str, dict[str, Any]] = {}
            chain_ts: datetime | None = None
            if idx_sym in self._chain_cache:
                chain_ts, cached_rows = self._chain_cache[idx_sym]
                chain_by_key = {str(r["instrument_key"]): r for r in cached_rows}

            leg_outcomes: list[dict[str, Any]] = []
            basket_net_pnl = 0.0
            basket_charges = 0.0
            all_legs_priced = True
            rec_legs = rec.get("legs") or []
            for spec in rec_legs:
                ikey = str(spec["instrument_key"])
                side = str(spec["side"]).upper()
                qty = int(spec["lots"]) * int(spec["lot_size"])
                ref_entry = float(spec["reference_price"])
                exch = str(spec.get("exchange") or rec.get("exchange") or "NSE")
                ws_q = self._aggregator.get_latest_quote(ikey)
                chain_leg = chain_by_key.get(ikey)
                cmd = (chain_leg or {}).get("market_data") or {}
                cands: list[tuple[datetime, float, str]] = []
                if ws_q is not None:
                    c_px = ws_q.get("bid_price") if side == "BUY" else ws_q.get("ask_price")
                    c_ts = ws_q.get("book_updated_at") or ws_q.get("received_at") or ws_q.get("timestamp")
                    if c_px is not None and float(c_px) > 0 and c_ts is not None:
                        cands.append((to_ist(c_ts), float(c_px), "ws_bid" if side == "BUY" else "ws_ask"))
                if chain_leg is not None and chain_ts is not None:
                    c_px = cmd.get("bid_price") if side == "BUY" else cmd.get("ask_price")
                    if c_px is not None and float(c_px) > 0:
                        cands.append((to_ist(chain_ts), float(c_px), "chain_bid" if side == "BUY" else "chain_ask"))
                exit_px: float | None = None
                src: str | None = None
                if cands:
                    _, exit_px, src = max(cands, key=lambda x: x[0])
                elif ws_q is not None and ws_q.get("ltp") is not None:
                    exit_px = float(ws_q["ltp"])
                    src = "ws_ltp"
                elif chain_leg is not None and cmd.get("ltp") is not None:
                    exit_px = float(cmd["ltp"])
                    src = "chain_ltp"

                if exit_px is not None:
                    bd = calculate_option_round_trip_charges(side, ref_entry, exit_px, qty, exchange=exch, rates=rates)
                    net_p = float(round_inr(bd.net_pnl))
                    chg = float(round_inr(bd.total_charges))
                    basket_net_pnl += net_p
                    basket_charges += chg
                    leg_outcomes.append(
                        {
                            "leg_number": int(spec["leg_number"]),
                            "trading_symbol": str(spec.get("trading_symbol") or ikey),
                            "side": side,
                            "entry_price": ref_entry,
                            "exit_price": exit_px,
                            "price_source": src,
                            "charges": chg,
                            "net_pnl": net_p,
                        }
                    )
                else:
                    all_legs_priced = False
                    leg_outcomes.append(
                        {
                            "leg_number": int(spec["leg_number"]),
                            "trading_symbol": str(spec.get("trading_symbol") or ikey),
                            "side": side,
                            "entry_price": ref_entry,
                            "exit_price": None,
                            "price_source": None,
                            "charges": None,
                            "net_pnl": None,
                        }
                    )

            payload = {
                "checked_at": now_dt.isoformat(),
                "spot": spot_now,
                "spot_move_from_signal": round(move, 2) if move is not None else None,
                "legs": leg_outcomes,
                "basket_net_pnl": round(basket_net_pnl, 2) if (rec_legs and all_legs_priced) else None,
                "basket_charges": round(basket_charges, 2) if (rec_legs and all_legs_priced) else None,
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
                try:
                    chain_ts, chain_rows = await self._fetch_chain_cached(
                        pos.index_symbol,
                        pos.index_key,
                        pos.expiry_date,
                        now_dt,
                        max_age_seconds=float(self._settings.expiry_chain_refresh_seconds),
                    )
                except Exception as exc:
                    logger.warning(
                        "Expiry option-chain refresh failed for %s (falling back to WS/cache): %s",
                        pos.index_symbol,
                        redact_secrets(str(exc)),
                    )
                    if pos.index_symbol in self._chain_cache:
                        chain_ts, chain_rows = self._chain_cache[pos.index_symbol]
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

            # Executable price: bid to SELL (long), ask to BUY BACK (short).
            # Use book_updated_at/received_at for WS freshness and ALWAYS prefer the newer of WS vs chain!
            quote_candidates: list[tuple[datetime, float, str]] = []
            if ws_q is not None:
                cand = ws_q.get("bid_price") if leg.side == "BUY" else ws_q.get("ask_price")
                ws_ts = ws_q.get("book_updated_at") or ws_q.get("received_at") or ws_q.get("timestamp")
                if cand is not None and float(cand) > 0 and ws_ts is not None:
                    quote_candidates.append(
                        (to_ist(ws_ts), float(cand), "ws_bid" if leg.side == "BUY" else "ws_ask")
                    )
            if chain_leg is not None and chain_ts is not None:
                cand = cmd.get("bid_price") if leg.side == "BUY" else cmd.get("ask_price")
                if cand is not None and float(cand) > 0:
                    quote_candidates.append(
                        (to_ist(chain_ts), float(cand), "chain_bid" if leg.side == "BUY" else "chain_ask")
                    )

            exec_price: float | None = None
            price_source: str | None = None
            quote_ts: datetime | None = None
            if quote_candidates:
                quote_ts, exec_price, price_source = max(quote_candidates, key=lambda item: item[0])
            elif ws_q is not None and ws_q.get("ltp") is not None:
                exec_price = float(ws_q["ltp"])
                price_source = "ws_ltp"
                ws_ts = ws_q.get("received_at") or ws_q.get("timestamp")
                quote_ts = to_ist(ws_ts) if ws_ts is not None else None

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
            bars_1m = self._aggregator.get_session_1m(pos.index_key, trading_day=pos.trading_day)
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

        is_multi_leg = len(open_legs) >= 2
        basket_stop_val = pos.basket.get("basket_stop_value")
        basket_min_tgt_val = pos.basket.get("basket_min_target_value")
        basket_tgt_val = pos.basket.get("basket_target_value")
        basket_trailed = bool(pos.basket.get("basket_trailed"))
        basket_net_val: float | None = None
        if is_multi_leg and all_priced and open_legs:
            base_lots = min(ls.taken_lots for ls in leg_states)
            if base_lots > 0:
                basket_net_val = round(
                    sum(
                        (1.0 if ls.side == "BUY" else -1.0) * float(ls.executable_price) * ls.taken_lots
                        for ls in leg_states
                        if ls.executable_price is not None
                    )
                    / base_lots,
                    2,
                )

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
            is_multi_leg=is_multi_leg,
            basket_stop_value=basket_stop_val,
            basket_min_target_value=basket_min_tgt_val,
            basket_target_value=basket_tgt_val,
            basket_trailed=basket_trailed,
        )

        # Persist trailing stop upgrades (basket-level for spreads, leg-level for singles).
        if verdict_res.updated_basket_stop is not None:
            new_basket = dict(pos.basket)
            new_basket["basket_stop_value"] = verdict_res.updated_basket_stop
            new_basket["basket_trailed"] = True
            await self._repo.update_position(pos.id, {"basket_json": new_basket})
            basket_stop_val = verdict_res.updated_basket_stop
        else:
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
            "is_multi_leg": is_multi_leg,
            "basket_net_value": basket_net_val,
            "basket_stop_value": basket_stop_val,
            "basket_min_target_value": basket_min_tgt_val,
            "basket_target_value": basket_tgt_val,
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
                    "stop_price": None if is_multi_leg else verdict_res.updated_stops.get(ls.leg_number, ls.stop_price),
                    "min_target_price": None if is_multi_leg else ls.min_target_price,
                    "net_pnl_now": ls.net_pnl_now,
                }
                for ls in leg_states
            ],
        }

    async def tick_once(self) -> dict[str, Any]:
        """Execute one isolated check cycle (no-op when disabled w/o open positions or on non-expiry days)."""
        now_dt = to_ist(self._clock())
        trading_day = now_dt.date()
        is_active = self._settings.expiry_active
        if not is_active:
            open_positions = await self._repo.get_open_positions(trading_day)
            if not open_positions:
                open_positions = await self._repo.get_open_positions()
            if not open_positions:
                return {"active": False, "reason": "disabled"}
            if self._warned_monitor_only_day != trading_day:
                self._warned_monitor_only_day = trading_day
                logger.warning(
                    "Expiry alerts are disabled, but %d open expiry position(s) exist; "
                    "monitoring open positions only (no new scans or recommendations).",
                    len(open_positions),
                )
            if not is_weekday(trading_day):
                return {"active": False, "reason": "weekend"}
            monitor_only = True
            expiring: list[str] = []
            send_monitoring_alerts = not self._settings.expiry_shadow_mode
        else:
            if not is_weekday(trading_day):
                return {"active": False, "reason": "weekend"}
            monitor_only = bool(self._monitor_only)
            expiring = [] if monitor_only else await self.get_expiring_indices(trading_day)
            open_positions = await self._repo.get_open_positions(trading_day)
            if not expiring and not open_positions:
                # Non-expiry day: ZERO API calls, ZERO subscriptions, ZERO messages!
                return {"active": False, "reason": "non_expiry_day"}
            send_monitoring_alerts = not self._settings.expiry_effective_shadow

        if self._resumed_day != trading_day:
            await self.resume_on_startup(trading_day, monitor_only=monitor_only)

        cur_time = now_dt.timetz().replace(tzinfo=None)
        session = await self._repo.get_session(trading_day)
        recs_generated: list[dict[str, Any]] = []
        statuses_sent = 0

        # 1. 15-minute recommendations from 09:30 to 14:45 IST (INCLUDING 11:30-13:30 midday!).
        # Each scan is isolated so a failure never blocks position monitoring or outcomes.
        if (
            not monitor_only
            and expiring
            and not session["recommendations_stopped"]
            and self._settings.expiry_scan_start <= cur_time <= self._settings.expiry_scan_end
        ):
            for idx_sym in expiring:
                last_at = self._last_scan_at.get(idx_sym)
                if last_at is None or (now_dt - last_at).total_seconds() >= self._settings.expiry_scan_interval_seconds:
                    self._last_scan_at[idx_sym] = now_dt
                    try:
                        rec = await self.scan_index_once(idx_sym, trading_day, now_dt, expiring)
                        recs_generated.append(rec)
                    except asyncio.CancelledError:
                        raise
                    except Exception as exc:
                        logger.exception(
                            "Isolated expiry scan error for %s: %s",
                            idx_sym,
                            redact_secrets(str(exc)),
                        )
                        await self._alert_error_once(trading_day, exc)

        # 2. Monitor open taken expiry positions strictly during 09:15-15:30 IST.
        # After market close (15:30), send ONE reminder per position instead of 2m spam.
        in_market_hours = self._settings.market_open <= cur_time <= self._settings.market_close
        after_close = cur_time > self._settings.market_close
        for pos in open_positions:
            try:
                if after_close:
                    reminded_day = pos.basket.get("post_close_reminded_day")
                    if reminded_day != trading_day.isoformat() and send_monitoring_alerts:
                        new_basket = dict(pos.basket)
                        new_basket["post_close_reminded_day"] = trading_day.isoformat()
                        await self._repo.update_position(pos.id, {"basket_json": new_basket})
                        if self._send_alert is not None:
                            await self._send_alert(
                                f"Expiry {pos.index_symbol} position {pos.id} is still marked open "
                                f"after market close ({self._settings.market_close.strftime('%H:%M')} IST). "
                                "Please report your exit via /expiry_exit."
                            )
                    continue
                if not in_market_hours:
                    continue

                snap = await self._build_position_status(pos, now_dt, refresh_chain=True)
                imm_key = f"{snap['rule_index']}:{snap['verdict']}"
                due_periodic = (
                    pos.last_status_sent_at is None
                    or (now_dt - pos.last_status_sent_at).total_seconds() >= self._settings.expiry_status_interval_seconds
                )
                send_immediate = bool(snap["immediate"]) and pos.last_immediate_key != imm_key
                if (due_periodic or send_immediate) and self._send_status is not None and send_monitoring_alerts:
                    if await self._send_status(snap):
                        statuses_sent += 1
                        updates: dict[str, Any] = {"last_status_sent_at": now_dt}
                        if send_immediate:
                            updates["last_immediate_key"] = imm_key
                        await self._repo.update_position(pos.id, updates)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.exception(
                    "Isolated expiry monitoring error for %s: %s",
                    pos.id,
                    redact_secrets(str(exc)),
                )
                await self._alert_error_once(trading_day, exc)

        # 3. Record outcomes after 15m, 30m, 60m, and at 15:15 IST.
        if not monitor_only and expiring:
            try:
                await self._update_outcomes(trading_day, now_dt)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.exception("Isolated expiry outcome logging error: %s", redact_secrets(str(exc)))

        return {
            "active": True,
            "monitor_only": monitor_only,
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

    @staticmethod
    def validate_hedge_coverage(
        legs_specs: Sequence[Mapping[str, Any]],
        *,
        lots_by_leg: Mapping[int, int] | None = None,
    ) -> str | None:
        """Return an error string if any short option leg lacks matching long hedge lots (same option_type)."""
        long_lots: dict[str, int] = {}
        short_lots: dict[str, int] = {}
        for spec in legs_specs:
            opt_type = str(spec.get("option_type") or "").upper()
            side = str(spec.get("side") or "").upper()
            ln = int(spec["leg_number"])
            lots = int(lots_by_leg[ln]) if (lots_by_leg is not None and ln in lots_by_leg) else int(spec.get("lots") or spec.get("taken_lots") or 0)
            if side == "BUY":
                long_lots[opt_type] = long_lots.get(opt_type, 0) + lots
            elif side == "SELL":
                short_lots[opt_type] = short_lots.get(opt_type, 0) + lots
        for opt_type, s_lots in short_lots.items():
            l_lots = long_lots.get(opt_type, 0)
            if s_lots > 0 and l_lots == 0:
                return f"Cannot hold a naked short {opt_type} leg without its BUY hedge leg."
            if s_lots > l_lots:
                return f"Short {opt_type} lots ({s_lots}) cannot exceed long hedge {opt_type} lots ({l_lots})."
        return None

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
        hedge_err = self.validate_hedge_coverage([planned_by_no[n] for n in sorted(selected)])
        if hedge_err is not None:
            raise DataValidationError(hedge_err)
        fills = parse_expiry_fills(
            fills_text,
            allowed_leg_numbers=planned_by_no.keys(),
            required_leg_numbers=selected,
        )
        fill_lots_err = self.validate_hedge_coverage(
            [planned_by_no[n] for n in sorted(selected)],
            lots_by_leg={n: fills[n][1] for n in sorted(selected)},
        )
        if fill_lots_err is not None:
            raise DataValidationError(fill_lots_err)

        # Block a second open position for the same index symbol.
        index_symbol = str(rec["index_symbol"]).upper()
        for existing_pos in await self._repo.get_open_positions(eff_now.date()):
            if existing_pos.index_symbol.upper() == index_symbol:
                raise DataValidationError(
                    f"An expiry position for {index_symbol} is already open ({existing_pos.id}). "
                    "Close it before taking another."
                )

        rates = charges_rates_from_settings(self._settings)
        pos_id = f"xpos-{uuid4().hex[:10]}"
        legs: list[ExpiryPositionLeg] = []
        sub_keys: list[str] = [str(rec["index_key"])]
        is_multi_leg = len(selected) >= 2
        exchange = str(rec.get("exchange") or INDEX_SPECS.get(index_symbol, {}).get("exchange") or "NSE")
        direction = Direction.BULLISH if str(rec.get("direction") or "BULLISH").upper() == "BULLISH" else Direction.BEARISH

        for leg_no in sorted(selected):
            spec = planned_by_no[leg_no]
            fill_price, lots = fills[leg_no]
            qty = lots * int(spec["lot_size"])
            if is_multi_leg:
                stop_price: float | None = None
                target_price: float | None = None
                min_tgt: float | None = None
            else:
                stop_dist = max(0.05, fill_price * self._settings.expiry_leg_stop_pct)
                stop_price = max(0.05, _round_tick(fill_price - stop_dist, up=False))
                target_price = _round_tick(fill_price + stop_dist * (self._settings.expiry_min_net_rr + 0.3), up=True)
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
                    stop_price=stop_price,
                    min_target_price=min_tgt,
                    target_price=target_price,
                    status="OPEN",
                )
            )
            sub_keys.append(str(spec["instrument_key"]))

        # Recompute basket target/stop/min-target strictly from ACTUAL fills and taken lots.
        inputs = rec.get("inputs") or {}
        spot_val = float(inputs["spot"]) if inputs.get("spot") else 0.0
        implied_move = float(inputs["atm_straddle"]) if inputs.get("atm_straddle") else None
        recomputed_basket = dict(rec.get("basket") or {})
        if is_multi_leg and len(legs) == 2:
            buy_leg = next((l for l in legs if l.side == "BUY"), None)
            sell_leg = next((l for l in legs if l.side == "SELL"), None)
            if buy_leg is not None and sell_leg is not None:
                b_spec = planned_by_no[buy_leg.leg_number]
                s_spec = planned_by_no[sell_leg.leg_number]
                actual_qty = min(buy_leg.taken_lots, sell_leg.taken_lots) * buy_leg.lot_size
                econ = compute_spread_basket_economics(
                    buy_strike=buy_leg.strike_price,
                    sell_strike=sell_leg.strike_price,
                    buy_entry=buy_leg.entry_price,
                    sell_entry=sell_leg.entry_price,
                    buy_delta=float(b_spec["delta"]) if b_spec.get("delta") is not None else (0.5 if direction == Direction.BULLISH else -0.5),
                    sell_delta=float(s_spec["delta"]) if s_spec.get("delta") is not None else (0.25 if direction == Direction.BULLISH else -0.25),
                    buy_gamma=float(b_spec["gamma"]) if b_spec.get("gamma") is not None else 0.0,
                    sell_gamma=float(s_spec["gamma"]) if s_spec.get("gamma") is not None else 0.0,
                    direction=direction,
                    quantity=actual_qty,
                    exchange=exchange,
                    spot=spot_val or buy_leg.strike_price,
                    implied_move=implied_move,
                    leg_stop_pct=self._settings.expiry_leg_stop_pct,
                    rates=rates,
                )
                recomputed_basket = {
                    **recomputed_basket,
                    **econ,
                    "lots": min(buy_leg.taken_lots, sell_leg.taken_lots),
                    "lot_size": buy_leg.lot_size,
                    "quantity": actual_qty,
                    "basket_trailed": False,
                }
        elif len(legs) == 1:
            l0 = legs[0]
            actual_qty = l0.taken_lots * l0.lot_size
            assert l0.target_price is not None and l0.stop_price is not None
            tgt_bd = calculate_option_round_trip_charges(l0.side, l0.entry_price, l0.target_price, actual_qty, exchange=l0.exchange, rates=rates)
            stp_bd = calculate_option_round_trip_charges(l0.side, l0.entry_price, l0.stop_price, actual_qty, exchange=l0.exchange, rates=rates)
            recomputed_basket = {
                **recomputed_basket,
                "is_multi_leg": False,
                "lots": l0.taken_lots,
                "lot_size": l0.lot_size,
                "quantity": actual_qty,
                "entry_net_debit": round(l0.entry_price, 2),
                "basket_stop_value": l0.stop_price,
                "basket_min_target_value": l0.min_target_price,
                "basket_target_value": l0.target_price,
                "net_profit_at_target": float(round_inr(tgt_bd.net_pnl)),
                "target_charges": float(round_inr(tgt_bd.total_charges)),
                "stop_loss_inr": max(0.0, float(round_inr(-stp_bd.net_pnl))),
            }

        pos = ExpiryPosition(
            id=pos_id,
            recommendation_id=rec_id,
            trading_day=date.fromisoformat(str(rec["trading_day"])),
            index_symbol=index_symbol,
            index_key=str(rec["index_key"]),
            expiry_date=date.fromisoformat(str(rec["expiry_date"])),
            exchange=exchange,
            strategy_name=str(rec["strategy_name"]),
            direction=str(rec["direction"]),
            entry_spot=inputs.get("spot"),
            planned_legs=list(rec["legs"]),
            entry_range=(rec.get("basket") or {}).get("entry_spot_range"),
            basket=recomputed_basket,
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

    @staticmethod
    def _resolve_target_position(
        positions: Sequence[ExpiryPosition],
        index_symbol: str | None,
    ) -> ExpiryPosition:
        if not positions:
            raise DataValidationError("No open expiry positions found.")
        if index_symbol is not None and index_symbol.strip():
            norm = index_symbol.strip().upper()
            matches = [p for p in positions if p.index_symbol.upper() == norm]
            if not matches:
                raise DataValidationError(f"No open expiry position found for {norm}.")
            if len(matches) > 1:
                raise DataValidationError(f"Multiple open expiry positions found for {norm}.")
            return matches[0]
        if len(positions) > 1:
            names = ", ".join(sorted(p.index_symbol for p in positions))
            raise DataValidationError(
                f"Multiple expiry positions open ({names}). Specify the index name (NIFTY or SENSEX)."
            )
        return positions[0]

    async def add_lots(
        self,
        leg_no: int,
        fill_price: float,
        lots: int,
        *,
        index_symbol: str | None = None,
        now_dt: datetime | None = None,
    ) -> ExpiryPositionLeg:
        if fill_price <= 0 or lots <= 0:
            raise DataValidationError("Price and lots must be positive.")
        eff_now = to_ist(now_dt or self._clock())
        positions = await self._repo.get_open_positions(eff_now.date()) or await self._repo.get_open_positions()
        pos = self._resolve_target_position(positions, index_symbol)
        leg = next((l for l in pos.legs if l.leg_number == leg_no and l.status == "OPEN"), None)
        if leg is None:
            raise DataValidationError(f"No open expiry leg #{leg_no} found on {pos.index_symbol}.")
        # Never allow adding short lots beyond long hedge lots.
        if leg.side == "SELL":
            hedge_err = self.validate_hedge_coverage(
                [
                    {
                        "leg_number": ol.leg_number,
                        "option_type": ol.option_type,
                        "side": ol.side,
                        "lots": (ol.taken_lots + lots) if ol.id == leg.id else ol.taken_lots,
                    }
                    for ol in pos.legs
                    if ol.status == "OPEN"
                ]
            )
            if hedge_err is not None:
                raise DataValidationError(hedge_err)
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
        new_min_tgt = (
            calculate_option_min_target_from_spec(
                leg.side, new_entry, new_lots * leg.lot_size, leg.exchange, rates
            )
            if len([l for l in pos.legs if l.status == "OPEN"]) == 1
            else None
        )
        await self._repo.update_leg(
            leg.id,
            {"taken_lots": new_lots, "entry_price": round(new_entry, 4), "min_target_price": new_min_tgt},
        )
        updated = await self._repo.get_position(pos.id)
        assert updated is not None
        return next(l for l in updated.legs if l.id == leg.id)

    async def _release_position_keys(
        self,
        pos: ExpiryPosition,
        *,
        closed_leg_key: str,
        position_closed: bool,
    ) -> list[str]:
        """Release option/index keys only if unused by other expiry positions, F&O trades, or active scans."""
        if self._stream_manager is None:
            return []
        candidates: list[str] = [closed_leg_key]
        if position_closed and pos.index_key not in self._subscribed_expiry_index_keys:
            candidates.append(pos.index_key)

        still_used: set[str] = set()
        for other_pos in await self._repo.get_open_positions():
            if other_pos.id == pos.id:
                continue
            still_used.add(other_pos.index_key)
            for other_leg in other_pos.legs:
                if other_leg.status == "OPEN":
                    still_used.add(other_leg.instrument_key)
        still_used.update(await self._main_repo.get_open_trade_instrument_keys(include_underlyings=True))

        to_release = [k for k in dict.fromkeys(candidates) if k not in still_used]
        if to_release:
            await self._stream_manager.unsubscribe_instruments(to_release)
        return to_release

    async def exit_leg(
        self,
        leg_no: int,
        exit_price: float,
        *,
        index_symbol: str | None = None,
        now_dt: datetime | None = None,
    ) -> dict[str, Any]:
        if exit_price < 0:
            raise DataValidationError("Exit price cannot be negative.")
        eff_now = to_ist(now_dt or self._clock())
        positions = await self._repo.get_open_positions(eff_now.date()) or await self._repo.get_open_positions()
        pos = self._resolve_target_position(positions, index_symbol)
        leg = next((l for l in pos.legs if l.leg_number == leg_no and l.status == "OPEN"), None)
        if leg is None:
            raise DataValidationError(f"No open expiry leg #{leg_no} found on {pos.index_symbol}.")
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
        if not remaining_open:
            pos_updates["status"] = "CLOSED"
            pos_updates["closed_at"] = eff_now
        await self._repo.update_position(pos.id, pos_updates)
        await self._repo.upsert_session(pos.trading_day, eff_now, add_realized_pnl=net_pnl)
        await self._release_position_keys(
            pos,
            closed_leg_key=leg.instrument_key,
            position_closed=not remaining_open,
        )
        naked_short_warning: str | None = None
        if remaining_open and leg.side == "BUY":
            rem_long = sum(l.taken_lots for l in remaining_open if l.side == "BUY" and l.option_type == leg.option_type)
            rem_shorts = [l for l in remaining_open if l.side == "SELL" and l.option_type == leg.option_type]
            rem_short_lots = sum(l.taken_lots for l in rem_shorts)
            if rem_short_lots > rem_long:
                short_desc = ", ".join(f"{l.trading_symbol} ({l.taken_lots} lot(s))" for l in rem_shorts)
                naked_short_warning = (
                    f"URGENT: Hedge L{leg_no} ({leg.trading_symbol}) closed on {pos.index_symbol} — "
                    f"naked short exposure remains! BUY BACK the short leg now: {short_desc}."
                )
                if self._send_alert is not None:
                    try:
                        await self._send_alert(naked_short_warning)
                    except Exception as notify_exc:
                        logger.error("Failed to send naked-short urgent alert: %s", redact_secrets(str(notify_exc)))
        return {
            "position_id": pos.id,
            "index_symbol": pos.index_symbol,
            "leg_number": leg_no,
            "trading_symbol": leg.trading_symbol,
            "gross_pnl": float(round_inr(bd.gross_pnl)),
            "total_charges": float(round_inr(bd.total_charges)),
            "net_pnl": net_pnl,
            "position_closed": not remaining_open,
            "naked_short_warning": naked_short_warning,
        }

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
