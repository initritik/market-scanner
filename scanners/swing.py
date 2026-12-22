"""Swing trading scanner (15:45 IST EOD scan + 09:25 IST morning gap validation)."""

from __future__ import annotations

import logging
import math
from collections.abc import Awaitable, Callable
from datetime import date
from decimal import Decimal
from typing import Any
from uuid import uuid4

import pandas as pd

from common.clock import to_ist
from common.errors import DataValidationError, UpstoxAPIError, UpstoxAuthenticationError
from common.logging_config import redact_secrets
from common.models import Candle, Direction, Instrument, Section, Signal, SignalStatus
from config import Settings
from indicators.technicals import (
    MIN_SWING_DAILY_CANDLES,
    calculate_atr,
    calculate_ema,
    calculate_relative_strength,
    calculate_rsi,
    calculate_sma,
)
from risk.portfolio import PortfolioRiskManager
from risk.sizing import calculate_equity_quantity, calculate_target
from scanners.intraday import ceil_to_tick, floor_to_tick
from storage.repositories import ScannerRepository

logger = logging.getLogger(__name__)

_DEFAULT_TICK_SIZE = 0.05


def _dedupe_sorted_daily(candles: list[Candle], *, exclude_last_incomplete: bool = False) -> list[Candle]:
    if not candles:
        return []
    ordered = sorted(candles, key=lambda c: c.timestamp)
    if exclude_last_incomplete and ordered:
        ordered = ordered[:-1]
    by_day: dict[date, Candle] = {}
    for bar in ordered:
        by_day[to_ist(bar.timestamp).date()] = bar
    return [by_day[d] for d in sorted(by_day)]


def _filter_bars_up_to_date(
    candles: list[Candle],
    expected_date: date,
    *,
    exclude_last_incomplete: bool = False,
) -> tuple[list[Candle], bool, date | None]:
    bars = [
        bar
        for bar in _dedupe_sorted_daily(candles, exclude_last_incomplete=exclude_last_incomplete)
        if to_ist(bar.timestamp).date() <= expected_date
    ]
    if not bars:
        return [], False, None
    latest = to_ist(bars[-1].timestamp).date()
    return bars, latest == expected_date, latest


class SwingScanner:
    """Evaluates completed daily candles for 2-15 session swing setups.

    Strictly advisory: emits suggested GTT OCO levels and sizing for manual
    execution on Zerodha; never places or modifies broker orders.
    """

    def __init__(
        self,
        settings: Settings,
        repository: ScannerRepository,
        risk_manager: PortfolioRiskManager,
        *,
        daily_candles_fetcher: Callable[[Instrument], Awaitable[list[Candle]]] | None = None,
        nifty_candles_fetcher: Callable[[], Awaitable[list[Candle]]] | None = None,
        sector_candles_fetcher: Callable[[str], Awaitable[list[Candle]]] | None = None,
        fno_eligible_symbols: set[str] | frozenset[str] | None = None,
        banned_symbols: set[str] | frozenset[str] | None = None,
        atr_multiplier: float | None = None,
        exclude_incomplete_last: bool = False,
    ) -> None:
        self._settings = settings
        self._repo = repository
        self._risk_manager = risk_manager
        self._daily_fetcher = daily_candles_fetcher
        self._nifty_fetcher = nifty_candles_fetcher
        self._sector_fetcher = sector_candles_fetcher
        self._fno_eligible_symbols = frozenset(s.strip().upper() for s in (fno_eligible_symbols or ()))
        self._banned_symbols = frozenset(s.strip().upper() for s in (banned_symbols or ()))
        self._exclude_incomplete_last = exclude_incomplete_last
        self.last_scan_summary: dict[str, Any] | None = None

        chosen_atr = settings.swing_atr_multiplier if atr_multiplier is None else float(atr_multiplier)
        if not math.isfinite(chosen_atr) or not (1.5 <= chosen_atr <= settings.swing_max_atr_multiplier):
            raise DataValidationError(
                f"atr_multiplier ({chosen_atr}) must be within [1.5, {settings.swing_max_atr_multiplier}]."
            )
        self._atr_multiplier = chosen_atr

    def _is_short_futures_eligible(
        self,
        instrument: Instrument,
        *,
        fno_eligible_symbols: set[str] | frozenset[str] | None = None,
        banned_symbols: set[str] | frozenset[str] | None = None,
    ) -> bool:
        symbol_upper = instrument.trading_symbol.strip().upper()
        active_bans = (
            frozenset(s.strip().upper() for s in banned_symbols)
            if banned_symbols is not None
            else self._banned_symbols
        )
        if symbol_upper in active_bans:
            return False
        eligible = (
            frozenset(s.strip().upper() for s in fno_eligible_symbols)
            if fno_eligible_symbols is not None
            else self._fno_eligible_symbols
        )
        return instrument.instrument_type == "FUT" or symbol_upper in eligible

    async def scan_all(
        self,
        universe: list[Instrument],
        *,
        expected_date: date | None = None,
        fno_eligible_symbols: set[str] | frozenset[str] | None = None,
        banned_symbols: set[str] | frozenset[str] | None = None,
        on_signal: Callable[[Signal], Awaitable[None]] | None = None,
    ) -> list[Signal]:
        """Scan all instruments in ``universe`` using injected daily candle fetchers."""
        if self._daily_fetcher is None or self._nifty_fetcher is None:
            raise DataValidationError("scan_all requires daily_candles_fetcher and nifty_candles_fetcher.")

        eligible = [inst for inst in universe if inst.active and inst.segment != "NSE_INDEX"]
        scanned = 0
        skipped = 0
        failed_fetches = 0
        missing_today = 0
        failed_sectors: list[str] = []
        skipped_symbols: list[str] = []
        nifty_missing = False
        date_label = expected_date.isoformat() if expected_date is not None else "unspecified"

        try:
            nifty_candles = await self._nifty_fetcher()
        except UpstoxAuthenticationError:
            logger.error("Swing scan aborted due to Upstox authentication error (401) fetching Nifty candles.")
            raise
        except (UpstoxAPIError, DataValidationError) as exc:
            logger.warning("Skipping swing scan: Nifty daily candle fetch failed: %s", redact_secrets(str(exc)))
            nifty_candles = []

        if not nifty_candles:
            logger.warning("Skipping swing scan (%s): Nifty daily candles unavailable.", date_label)
            nifty_missing = True
        elif expected_date is not None:
            nifty_candles, has_today, latest = _filter_bars_up_to_date(
                nifty_candles,
                expected_date,
                exclude_last_incomplete=self._exclude_incomplete_last,
            )
            if not has_today:
                logger.warning(
                    "Skipping swing scan: Nifty daily candle missing for %s (latest: %s).",
                    date_label,
                    latest.isoformat() if latest is not None else "none",
                )
                nifty_missing = True

        if nifty_missing:
            skipped = len(eligible)
            missing_today = len(eligible)
            skipped_symbols = [inst.trading_symbol.strip().upper() for inst in eligible]
            self.last_scan_summary = {
                "trading_day": expected_date.isoformat() if expected_date is not None else None,
                "scanned": 0,
                "skipped": skipped,
                "signals": 0,
                "failed_fetches": 0,
                "missing_today": missing_today,
                "failed_sectors": failed_sectors,
                "skipped_symbols": skipped_symbols,
                "nifty_missing": True,
            }
            logger.info(
                "Swing scan summary (%s): scanned=0, skipped=%d, signals=0, nifty_missing=True.",
                date_label,
                skipped,
            )
            return []

        sector_cache: dict[str, list[Candle] | None] = {}
        signals: list[Signal] = []

        for inst in eligible:
            symbol_upper = inst.trading_symbol.strip().upper()
            sector_candles: list[Candle] | None = None

            if inst.sector_index_key and self._sector_fetcher is not None:
                if inst.sector_index_key not in sector_cache:
                    try:
                        fetched_sector = await self._sector_fetcher(inst.sector_index_key)
                    except UpstoxAuthenticationError:
                        logger.error(
                            "Swing scan aborted due to Upstox authentication error (401) fetching sector %s.",
                            inst.sector_index_key,
                        )
                        raise
                    except (UpstoxAPIError, DataValidationError) as exc:
                        logger.warning(
                            "Sector daily candle fetch failed for %s; skipping dependent symbols: %s",
                            inst.sector_index_key,
                            redact_secrets(str(exc)),
                        )
                        failed_sectors.append(inst.sector_index_key)
                        sector_cache[inst.sector_index_key] = None
                    else:
                        if not fetched_sector:
                            logger.warning(
                                "Sector %s returned no daily candles; skipping dependent symbols.",
                                inst.sector_index_key,
                            )
                            sector_cache[inst.sector_index_key] = None
                        elif expected_date is not None:
                            sector_bars, has_today, latest = _filter_bars_up_to_date(
                                fetched_sector,
                                expected_date,
                                exclude_last_incomplete=self._exclude_incomplete_last,
                            )
                            if not has_today:
                                logger.warning(
                                    "Skipping sector %s: daily candle missing for %s (latest: %s).",
                                    inst.sector_index_key,
                                    date_label,
                                    latest.isoformat() if latest is not None else "none",
                                )
                                sector_cache[inst.sector_index_key] = None
                            else:
                                sector_cache[inst.sector_index_key] = sector_bars
                        else:
                            sector_cache[inst.sector_index_key] = fetched_sector

                sector_candles = sector_cache[inst.sector_index_key]
                if sector_candles is None:
                    skipped += 1
                    skipped_symbols.append(symbol_upper)
                    if inst.sector_index_key not in failed_sectors:
                        missing_today += 1
                    continue
            elif expected_date is not None:
                logger.warning("Skipping %s: sector index mapping unavailable.", symbol_upper)
                skipped += 1
                skipped_symbols.append(symbol_upper)
                continue

            try:
                daily_candles = await self._daily_fetcher(inst)
            except UpstoxAuthenticationError:
                logger.error(
                    "Swing scan aborted due to Upstox authentication error (401) fetching %s.",
                    symbol_upper,
                )
                raise
            except (UpstoxAPIError, DataValidationError) as exc:
                logger.warning(
                    "Daily candle fetch failed for %s; skipping symbol: %s",
                    symbol_upper,
                    redact_secrets(str(exc)),
                )
                skipped += 1
                failed_fetches += 1
                skipped_symbols.append(symbol_upper)
                continue

            if expected_date is not None:
                daily_candles, has_today, latest = _filter_bars_up_to_date(
                    daily_candles,
                    expected_date,
                    exclude_last_incomplete=self._exclude_incomplete_last,
                )
                if not has_today:
                    logger.warning(
                        "Skipping %s: daily candle missing for %s (latest: %s).",
                        symbol_upper,
                        date_label,
                        latest.isoformat() if latest is not None else "none",
                    )
                    skipped += 1
                    missing_today += 1
                    skipped_symbols.append(symbol_upper)
                    continue

            sig = await self.evaluate_symbol(
                inst,
                daily_candles,
                nifty_candles,
                sector_candles,
                fno_eligible_symbols=fno_eligible_symbols,
                banned_symbols=banned_symbols,
            )
            scanned += 1
            if sig is not None:
                signals.append(sig)
                if on_signal is not None:
                    try:
                        await on_signal(sig)
                    except Exception as exc:
                        logger.error(
                            "Swing signal alert callback failed for %s: %s",
                            sig.symbol,
                            redact_secrets(str(exc)),
                        )

        self.last_scan_summary = {
            "trading_day": expected_date.isoformat() if expected_date is not None else None,
            "scanned": scanned,
            "skipped": skipped,
            "signals": len(signals),
            "failed_fetches": failed_fetches,
            "missing_today": missing_today,
            "failed_sectors": failed_sectors,
            "skipped_symbols": skipped_symbols,
            "nifty_missing": False,
        }
        logger.info(
            "Swing scan summary (%s): scanned=%d, skipped=%d, signals=%d, failed_fetches=%d, missing_today=%d, failed_sectors=%d.",
            date_label,
            scanned,
            skipped,
            len(signals),
            failed_fetches,
            missing_today,
            len(failed_sectors),
        )
        return signals

    async def evaluate_symbol(
        self,
        instrument: Instrument,
        daily_candles: list[Candle],
        nifty_candles: list[Candle],
        sector_candles: list[Candle] | None,
        *,
        fno_eligible_symbols: set[str] | frozenset[str] | None = None,
        banned_symbols: set[str] | frozenset[str] | None = None,
    ) -> Signal | None:
        """Evaluate one symbol across the 5 swing conditions; persist and return Signal if triggered."""
        # Missing sector data cannot satisfy the five-condition score.
        if not sector_candles or not nifty_candles:
            return None

        bars = _dedupe_sorted_daily(daily_candles, exclude_last_incomplete=self._exclude_incomplete_last)
        nifty_bars = _dedupe_sorted_daily(nifty_candles, exclude_last_incomplete=self._exclude_incomplete_last)
        sector_bars = _dedupe_sorted_daily(sector_candles, exclude_last_incomplete=self._exclude_incomplete_last)

        if len(bars) < MIN_SWING_DAILY_CANDLES or len(nifty_bars) < 21 or len(sector_bars) < 21:
            return None

        last_bar = bars[-1]
        ts_ist = to_ist(last_bar.timestamp)
        trading_day = ts_ist.date()
        symbol_upper = instrument.trading_symbol.strip().upper()

        daily_control = await self._repo.get_daily_control(trading_day)
        if daily_control.get("mute_all"):
            return None
        if await self._repo.is_symbol_muted(trading_day, Section.SWING.value, symbol_upper):
            return None

        close_s = pd.Series([float(b.close) for b in bars], dtype="float64")
        high_s = pd.Series([float(b.high) for b in bars], dtype="float64")
        low_s = pd.Series([float(b.low) for b in bars], dtype="float64")
        vol_s = pd.Series([float(b.volume) for b in bars], dtype="float64")

        nifty_close_s = pd.Series([float(b.close) for b in nifty_bars], dtype="float64")
        sector_close_s = pd.Series([float(b.close) for b in sector_bars], dtype="float64")

        ema20_s = calculate_ema(close_s, 20)
        ema50_s = calculate_ema(close_s, 50)
        sma200_s = calculate_sma(close_s, 200)
        rsi14_s = calculate_rsi(close_s, 14)
        atr14_s = calculate_atr(high_s, low_s, close_s, 14)

        ema20 = float(ema20_s.iloc[-1])
        prev_ema20 = float(ema20_s.iloc[-2])
        ema50 = float(ema50_s.iloc[-1])
        sma200 = float(sma200_s.iloc[-1])
        rsi14 = float(rsi14_s.iloc[-1])
        atr14 = float(atr14_s.iloc[-1])

        if not all(math.isfinite(v) for v in (ema20, prev_ema20, ema50, sma200, rsi14, atr14)):
            return None
        if atr14 <= 0:
            return None

        prev20_high = float(high_s.iloc[-21:-1].max())
        prev20_low = float(low_s.iloc[-21:-1].min())
        avg_vol_20d = float(vol_s.iloc[-21:-1].mean())
        if not (math.isfinite(avg_vol_20d) and avg_vol_20d > 0):
            return None
        daily_rvol = float(last_bar.volume) / avg_vol_20d

        # 1. Primary trend (+1 / -1 / 0)
        if last_bar.close > ema20 > ema50 > sma200:
            score_trend = 1
        elif last_bar.close < ema20 < ema50 < sma200:
            score_trend = -1
        else:
            score_trend = 0

        # 2. Multi-week structure (at most 1 point)
        setup_type = "NONE"
        if last_bar.close > prev20_high:
            score_structure = 1
            setup_type = "20D_BREAKOUT"
        elif ema20 > prev_ema20 and last_bar.low <= ema20 and last_bar.close > ema20:
            score_structure = 1
            setup_type = "EMA20_BOUNCE"
        elif last_bar.close < prev20_low:
            score_structure = -1
            setup_type = "20D_BREAKDOWN"
        elif ema20 < prev_ema20 and last_bar.high >= ema20 and last_bar.close < ema20:
            score_structure = -1
            setup_type = "EMA20_REJECTION"
        else:
            score_structure = 0

        # 3. Institutional volume (> 1.5x previous 20-day avg volume)
        if daily_rvol > self._settings.rvol_threshold:
            if score_structure > 0 or (score_structure == 0 and score_trend > 0):
                score_volume = 1
            elif score_structure < 0 or (score_structure == 0 and score_trend < 0):
                score_volume = -1
            else:
                score_volume = 0
        else:
            score_volume = 0

        # 4. Momentum (RSI14 inclusive ranges)
        if 55.0 <= rsi14 <= 72.0:
            score_momentum = 1
        elif 28.0 <= rsi14 <= 45.0:
            score_momentum = -1
        else:
            score_momentum = 0

        # 5. Relative strength vs Nifty 50 AND sector index
        rs = calculate_relative_strength(close_s, nifty_close_s, sector_close_s, periods=20)
        stock_ret = rs["return20_pct"]
        nifty_ret = rs["nifty_return20_pct"]
        sector_ret = rs["sector_return20_pct"]
        if stock_ret is None or nifty_ret is None or sector_ret is None:
            return None

        if stock_ret > nifty_ret and stock_ret > sector_ret:
            score_rs = 1
        elif stock_ret < nifty_ret and stock_ret < sector_ret:
            score_rs = -1
        else:
            score_rs = 0

        total_score = score_trend + score_structure + score_volume + score_momentum + score_rs
        threshold = self._settings.swing_score_threshold
        if total_score >= threshold:
            direction = Direction.BULLISH
        elif total_score <= -threshold:
            if not self._is_short_futures_eligible(
                instrument,
                fno_eligible_symbols=fno_eligible_symbols,
                banned_symbols=banned_symbols,
            ):
                return None
            direction = Direction.BEARISH
        else:
            return None

        tick_size = instrument.tick_size if instrument.tick_size and instrument.tick_size > 0 else _DEFAULT_TICK_SIZE
        entry_zone_half = self._settings.swing_entry_zone_atr_multiplier * atr14

        tick_dec = Decimal(str(tick_size))
        if direction == Direction.BULLISH:
            entry_price = ceil_to_tick(float(Decimal(str(last_bar.high)) + tick_dec), tick_size)
            stop_loss = floor_to_tick(entry_price - self._atr_multiplier * atr14, tick_size)
            if stop_loss <= 0 or stop_loss >= entry_price:
                return None
            product = "CNC"
        else:
            entry_price = floor_to_tick(float(Decimal(str(last_bar.low)) - tick_dec), tick_size)
            stop_loss = ceil_to_tick(entry_price + self._atr_multiplier * atr14, tick_size)
            if entry_price <= 0 or stop_loss <= entry_price:
                return None
            product = "NRML"

        target_1 = calculate_target(entry_price, stop_loss, 2.0, direction)
        target_2 = calculate_target(entry_price, stop_loss, 3.0, direction)

        entry_range = {
            "low": floor_to_tick(max(tick_size, entry_price - entry_zone_half), tick_size),
            "high": ceil_to_tick(entry_price + entry_zone_half, tick_size),
        }

        suggested_qty = calculate_equity_quantity(
            entry_price,
            stop_loss,
            self._settings.swing_risk_inr,
            max_notional=self._settings.swing_max_position_value_inr,
            direction=direction,
        )
        if suggested_qty <= 0:
            return None

        concentration_info = (
            await self._risk_manager.check_sector_concentration(instrument.sector)
            if instrument.sector
            else None
        )

        instructions = (
            f"CNC BUY {symbol_upper} qty={suggested_qty} trigger={entry_price:.2f} "
            f"(range {entry_range['low']:.2f}-{entry_range['high']:.2f}). Execute manually on Zerodha."
            if direction == Direction.BULLISH
            else f"NRML FUTURES SELL {symbol_upper} trigger={entry_price:.2f} "
            f"(range {entry_range['low']:.2f}-{entry_range['high']:.2f}). Size in lots manually on Zerodha."
        )

        gtt_oco = {
            "order_type": "GTT_OCO",
            "product": product,
            "trigger_price": entry_price,
            "stop_loss_trigger": stop_loss,
            "target_trigger": target_1,
            "target_2_reference": target_2,
            "manual_execution_required": True,
        }

        alert_key = f"{trading_day.isoformat()}:{Section.SWING.value}:{symbol_upper}:1d"
        metadata: dict[str, Any] = {
            "alert_key": alert_key,
            "setup_type": setup_type,
            "product": product,
            "entry_trigger": entry_price,
            "entry_range": entry_range,
            "stop_loss": stop_loss,
            "target_1": target_1,
            "target_2": target_2,
            "atr14": atr14,
            "atr_multiplier": self._atr_multiplier,
            "rsi14": rsi14,
            "daily_volume": int(last_bar.volume),
            "avg_volume_20d": avg_vol_20d,
            "daily_rvol": daily_rvol,
            "ema20": ema20,
            "ema50": ema50,
            "sma200": sma200,
            "return20_pct": stock_ret,
            "nifty_return20_pct": nifty_ret,
            "sector_return20_pct": sector_ret,
            "rs_vs_nifty20_pct": rs["rs_vs_nifty20_pct"],
            "rs_vs_sector20_pct": rs["rs_vs_sector20_pct"],
            "suggested_cnc_qty": suggested_qty if direction == Direction.BULLISH else None,
            "instructions": instructions,
            "gtt_oco": gtt_oco,
            "scores": {
                "primary_trend": score_trend,
                "multi_week_structure": score_structure,
                "institutional_volume": score_volume,
                "momentum": score_momentum,
                "relative_strength": score_rs,
            },
            "sector_concentration": concentration_info,
            "holding_horizon_sessions": {"min": 2, "max": self._settings.swing_max_holding_sessions},
        }

        signal = Signal(
            id=f"sig-swing-{uuid4().hex}",
            timestamp=ts_ist,
            trading_day=trading_day,
            section=Section.SWING,
            symbol=symbol_upper,
            instrument_key=instrument.instrument_key,
            direction=direction,
            timeframe="1d",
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

        persisted, created = await self._repo.insert_signal_if_new(signal)
        if not created:
            return None
        return persisted

    async def validate_morning_gap(self, signal: Signal, current_open: float) -> dict[str, Any]:
        """Validate a swing signal against the 09:25 IST opening price and persist invalidation."""
        if isinstance(current_open, bool) or not isinstance(current_open, (int, float)):
            raise DataValidationError("current_open must be a finite positive number.")
        open_price = float(current_open)
        if not math.isfinite(open_price) or open_price <= 0:
            raise DataValidationError("current_open must be finite and positive.")

        gap_pct = ((open_price - signal.entry_price) / signal.entry_price) * 100.0
        max_gap = self._settings.max_swing_gap_pct
        reason: str | None = None

        if signal.direction == Direction.BULLISH:
            if signal.stop_loss is not None and open_price < signal.stop_loss:
                reason = "opened_below_stop_loss"
            elif gap_pct > max_gap:
                reason = "gap_up_exceeded"
        else:
            if signal.stop_loss is not None and open_price > signal.stop_loss:
                reason = "opened_above_stop_loss"
            elif gap_pct < -max_gap:
                reason = "gap_down_exceeded"

        if reason is not None:
            await self._repo.update_signal_status(signal.id, SignalStatus.GAP_INVALIDATED)
            return {
                "signal_id": signal.id,
                "symbol": signal.symbol,
                "valid": False,
                "status": SignalStatus.GAP_INVALIDATED.value,
                "current_open": open_price,
                "entry_price": signal.entry_price,
                "gap_pct": gap_pct,
                "reason": reason,
            }

        return {
            "signal_id": signal.id,
            "symbol": signal.symbol,
            "valid": True,
            "status": signal.status.value,
            "current_open": open_price,
            "entry_price": signal.entry_price,
            "gap_pct": gap_pct,
            "reason": None,
        }
