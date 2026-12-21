"""Portfolio-level risk tracking, concentration warnings, and daily drawdown lock."""

from __future__ import annotations

import math
from collections.abc import Callable
from datetime import date
from typing import Any

from common.clock import current_trading_date
from common.models import ActiveTrade, Direction, OptionLeg, Section, TradeAction
from config import Settings
from storage.repositories import ScannerRepository


def _is_valid_price(value: Any) -> bool:
    return (
        not isinstance(value, bool)
        and isinstance(value, (int, float))
        and math.isfinite(float(value))
        and float(value) > 0
    )


def _compute_leg_pnl(leg: OptionLeg, current_price: float) -> float:
    assert leg.entry_price is not None
    if leg.side == "BUY":
        return (current_price - leg.entry_price) * leg.quantity
    return (leg.entry_price - current_price) * leg.quantity


def _compute_single_trade_pnl(trade: ActiveTrade, current_price: float) -> float:
    if trade.direction == Direction.BULLISH:
        return (current_price - trade.entry_price) * trade.quantity
    return (trade.entry_price - current_price) * trade.quantity


class PortfolioRiskManager:
    """Monitors portfolio exposure, live P&L, exit/trail recommendations, and daily loss lock.

    Strictly advisory: never places, modifies, or cancels broker orders.
    """

    def __init__(
        self,
        repository: ScannerRepository,
        settings: Settings,
        *,
        trading_day_provider: Callable[[], date] = current_trading_date,
    ) -> None:
        self._repo = repository
        self._settings = settings
        self._trading_day_provider = trading_day_provider

    async def check_sector_concentration(self, sector: str) -> dict[str, Any]:
        """Return a structured warning when active positions meet/exceed sector limit.

        Never automatically rejects solely on the concentration warning.
        """
        active_count = await self._repo.get_sector_position_count(sector)
        limit = self._settings.max_positions_per_sector
        warning = active_count >= limit
        message = (
            f"Sector concentration warning: {active_count} open positions already in {sector} "
            f"(limit {limit}). Review exposure manually before entering."
            if warning
            else None
        )
        return {
            "sector": sector,
            "active_count": active_count,
            "max_positions_per_sector": limit,
            "warning": warning,
            "allowed": True,
            "message": message,
        }

    async def calculate_open_pnl(self) -> float:
        """Sum live unrealized P&L across all OPEN active trades."""
        trades = await self._repo.get_active_trades()
        return float(sum(trade.live_pnl for trade in trades))

    async def update_active_trade_prices(self, prices: dict[str, float]) -> list[dict[str, Any]]:
        """Recompute and persist live P&L for OPEN trades using latest prices."""
        trades = await self._repo.get_active_trades()
        results: list[dict[str, Any]] = []

        for trade in trades:
            missing_keys: list[str] = []
            price_updated = False
            live_pnl = trade.live_pnl

            if trade.legs:
                leg_pnls: list[float] = []
                for leg in trade.legs:
                    leg_price = prices.get(leg.instrument_key)
                    if leg.entry_price is None or not _is_valid_price(leg_price):
                        missing_keys.append(leg.instrument_key)
                        continue
                    assert leg_price is not None
                    leg_pnls.append(_compute_leg_pnl(leg, float(leg_price)))

                if not missing_keys:
                    live_pnl = float(sum(leg_pnls))
                    await self._repo.update_trade_pnl(trade.id, live_pnl)
                    price_updated = True
            else:
                ltp = prices.get(trade.instrument_key)
                if _is_valid_price(ltp):
                    assert ltp is not None
                    live_pnl = float(_compute_single_trade_pnl(trade, float(ltp)))
                    await self._repo.update_trade_pnl(trade.id, live_pnl)
                    price_updated = True
                else:
                    missing_keys.append(trade.instrument_key)

            results.append(
                {
                    "trade_id": trade.id,
                    "signal_id": trade.signal_id,
                    "symbol": trade.symbol,
                    "section": trade.section.value,
                    "live_pnl": live_pnl,
                    "price_updated": price_updated,
                    "missing_keys": missing_keys,
                }
            )

        return results

    async def evaluate_trade_actions(self, prices: dict[str, float]) -> list[dict[str, Any]]:
        """Evaluate active trades and emit structured advisory recommendations for Telegram."""
        await self.update_active_trade_prices(prices)
        trades = await self._repo.get_active_trades()
        recommendations: list[dict[str, Any]] = []

        for trade in trades:
            action = TradeAction.NONE
            reason = "no_action"
            current_price: float | None = None
            message: str | None = None

            if trade.legs:
                all_legs_priced = all(
                    leg.entry_price is not None and _is_valid_price(prices.get(leg.instrument_key))
                    for leg in trade.legs
                )
                if not all_legs_priced:
                    reason = "missing_leg_prices"
                else:
                    basket_pnl = sum(
                        _compute_leg_pnl(leg, float(prices[leg.instrument_key]))
                        for leg in trade.legs
                    )
                    max_loss_limit = self._settings.fno_max_lot_risk_inr
                    if basket_pnl <= -max_loss_limit:
                        action = TradeAction.EXIT_NOW
                        reason = "fno_max_loss_breached"
                        message = (
                            f"EXIT_NOW {trade.symbol} ({trade.section.value}): "
                            f"basket P&L {basket_pnl:.2f} INR breached max-loss limit "
                            f"-{max_loss_limit:.2f} INR. Execute manually on Zerodha."
                        )
                    elif (
                        basket_pnl >= max_loss_limit
                        and trade.trail_state != TradeAction.TRAIL_SL_TO_COST.value
                    ):
                        action = TradeAction.TRAIL_SL_TO_COST
                        reason = "reached_1r"
                        message = (
                            f"TRAIL_SL_TO_COST {trade.symbol} ({trade.section.value}): "
                            f"basket P&L {basket_pnl:.2f} INR reached +1R "
                            f"(+{max_loss_limit:.2f} INR). Review manually on Zerodha."
                        )
                    live_pnl = float(basket_pnl)
                    recommendations.append(
                        {
                            "trade_id": trade.id,
                            "signal_id": trade.signal_id,
                            "symbol": trade.symbol,
                            "section": trade.section.value,
                            "direction": trade.direction.value,
                            "action": action.value,
                            "current_price": None,
                            "entry_price": trade.entry_price,
                            "stop_loss": trade.stop_loss,
                            "live_pnl": live_pnl,
                            "reason": reason,
                            "message": message,
                            "manual_execution_required": True,
                        }
                    )
                    continue

            ltp_raw = prices.get(trade.instrument_key)
            if not _is_valid_price(ltp_raw):
                reason = "missing_price"
            else:
                assert ltp_raw is not None
                current_price = float(ltp_raw)
                if trade.stop_loss is not None:
                    if trade.direction == Direction.BULLISH:
                        if current_price <= trade.stop_loss:
                            action = TradeAction.EXIT_NOW
                            reason = "stop_loss_hit"
                            message = (
                                f"EXIT_NOW {trade.symbol} ({trade.section.value}): "
                                f"LTP {current_price:.2f} hit stop-loss {trade.stop_loss:.2f}. "
                                "Execute manually on Zerodha."
                            )
                        else:
                            risk_distance = trade.entry_price - trade.stop_loss
                            if (
                                risk_distance > 0
                                and (current_price - trade.entry_price) >= risk_distance
                                and trade.trail_state != TradeAction.TRAIL_SL_TO_COST.value
                            ):
                                action = TradeAction.TRAIL_SL_TO_COST
                                reason = "reached_1r"
                                message = (
                                    f"TRAIL_SL_TO_COST {trade.symbol} ({trade.section.value}): "
                                    f"LTP {current_price:.2f} reached +1R from entry {trade.entry_price:.2f}. "
                                    "Update stop-loss manually on Zerodha."
                                )
                    else:
                        if current_price >= trade.stop_loss:
                            action = TradeAction.EXIT_NOW
                            reason = "stop_loss_hit"
                            message = (
                                f"EXIT_NOW {trade.symbol} ({trade.section.value}): "
                                f"LTP {current_price:.2f} hit stop-loss {trade.stop_loss:.2f}. "
                                "Execute manually on Zerodha."
                            )
                        else:
                            risk_distance = trade.stop_loss - trade.entry_price
                            if (
                                risk_distance > 0
                                and (trade.entry_price - current_price) >= risk_distance
                                and trade.trail_state != TradeAction.TRAIL_SL_TO_COST.value
                            ):
                                action = TradeAction.TRAIL_SL_TO_COST
                                reason = "reached_1r"
                                message = (
                                    f"TRAIL_SL_TO_COST {trade.symbol} ({trade.section.value}): "
                                    f"LTP {current_price:.2f} reached +1R from entry {trade.entry_price:.2f}. "
                                    "Update stop-loss manually on Zerodha."
                                )

            recommendations.append(
                {
                    "trade_id": trade.id,
                    "signal_id": trade.signal_id,
                    "symbol": trade.symbol,
                    "section": trade.section.value,
                    "direction": trade.direction.value,
                    "action": action.value,
                    "current_price": current_price,
                    "entry_price": trade.entry_price,
                    "stop_loss": trade.stop_loss,
                    "live_pnl": trade.live_pnl,
                    "reason": reason,
                    "message": message,
                    "manual_execution_required": True,
                }
            )

        return recommendations

    async def is_daily_loss_locked(self) -> bool:
        """Return True if today's realized + unrealized P&L breached the daily loss limit."""
        trading_day = self._trading_day_provider()
        control = await self._repo.get_daily_control(trading_day)
        if control["daily_loss_locked"]:
            return True

        realized_pnl = await self._repo.get_realized_pnl_for_day(trading_day)
        open_pnl = await self.calculate_open_pnl()
        total_daily_pnl = realized_pnl + open_pnl

        if total_daily_pnl <= -self._settings.daily_max_loss_inr:
            await self._repo.set_daily_control(trading_day, daily_loss_locked=True)
            return True

        return False

    async def should_suppress_signal(self, section: Section | str) -> bool:
        """Suppress new Intraday and F&O signals when the daily loss lock is active."""
        section_val = section.value if isinstance(section, Section) else str(section).strip().upper()
        if section_val in (Section.INTRADAY.value, Section.FNO.value):
            return await self.is_daily_loss_locked()
        return False
