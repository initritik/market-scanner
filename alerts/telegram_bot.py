"""Asynchronous Telegram bot using python-telegram-bot v20+ (no run_polling)."""

from __future__ import annotations

import asyncio
import html
import logging
import math
from collections.abc import Awaitable, Callable
from datetime import date, datetime
from typing import Any
from uuid import uuid4

from telegram import InlineKeyboardButton, InlineKeyboardMarkup, Update
from telegram.constants import ParseMode
from telegram.error import TelegramError
from telegram.ext import (
    Application,
    CallbackQueryHandler,
    CommandHandler,
    ContextTypes,
    ConversationHandler,
    MessageHandler,
    filters,
)

from alerts.formatter import (
    format_charges_breakdown,
    format_daily_summary,
    format_fno_alert,
    format_intraday_alert,
    format_positions,
    format_squareoff_reminder,
    format_status,
    format_swing_alert,
    format_top_opportunities,
    split_telegram_message,
)
from common.clock import current_trading_date, now_ist, to_ist
from common.errors import DataValidationError
from common.logging_config import redact_secrets
from common.models import (
    ActiveTrade,
    Direction,
    OptionLeg,
    Section,
    Signal,
    SignalStatus,
    TradeStatus,
)
from config import Settings
from risk.charges import (
    OptionLegRoundTrip,
    calculate_equity_intraday_charges,
    calculate_min_target,
    calculate_option_basket_charges,
    charges_rates_from_settings,
    infer_exchange_from_instrument_key,
    round_inr,
)
from risk.portfolio import PortfolioRiskManager
from risk.ranking import build_top_opportunities_report
from storage.repositories import ScannerRepository
from upstox.stream_manager import StreamManager

logger = logging.getLogger(__name__)

_AWAITING_FILL = 1
_PENDING_SIGNAL_KEY = "pending_signal_id"
_AWAITING_EXPIRY_FILL = 2
_PENDING_EXPIRY_REC_KEY = "pending_expiry_rec_id"


def parse_equity_fill(text: str) -> tuple[float, int]:
    """Parse ``<average_price> <quantity>`` (e.g., ``1234.50 50``)."""
    parts = text.strip().split()
    if len(parts) != 2:
        raise DataValidationError("Expected format: <average_price> <quantity> (e.g., 1234.50 50).")
    try:
        price = float(parts[0])
    except ValueError as exc:
        raise DataValidationError("Average price must be a positive number.") from exc
    if not math.isfinite(price) or price <= 0:
        raise DataValidationError("Average price must be finite and positive.")

    if not parts[1].isdigit():
        raise DataValidationError("Quantity must be a positive integer.")
    quantity = int(parts[1])
    if quantity <= 0:
        raise DataValidationError("Quantity must be greater than zero.")
    return price, quantity


def parse_fno_fills(text: str, expected_legs: list[dict[str, Any]]) -> list[OptionLeg]:
    """Parse ``instrument_key=average_price:quantity;...`` and validate every expected leg."""
    if not expected_legs:
        raise DataValidationError("Signal contains no expected F&O legs.")

    expected_by_key = {str(leg["instrument_key"]): leg for leg in expected_legs}
    raw_entries = [item.strip() for item in text.strip().split(";") if item.strip()]
    if not raw_entries:
        raise DataValidationError(
            "Expected format: instrument_key=average_price:quantity;instrument_key=average_price:quantity"
        )

    parsed_map: dict[str, tuple[float, int]] = {}
    for entry in raw_entries:
        if "=" not in entry:
            raise DataValidationError(f"Invalid leg fill entry '{entry}'; expected key=price:qty.")
        key_part, rhs = entry.split("=", 1)
        leg_key = key_part.strip()
        if not leg_key or leg_key not in expected_by_key:
            raise DataValidationError(f"Unexpected instrument_key '{leg_key}' in fill input.")
        if leg_key in parsed_map:
            raise DataValidationError(f"Duplicate fill provided for '{leg_key}'.")
        if ":" not in rhs:
            raise DataValidationError(f"Invalid price:qty pair for '{leg_key}'.")
        price_str, qty_str = rhs.split(":", 1)
        try:
            avg_price = float(price_str.strip())
        except ValueError as exc:
            raise DataValidationError(f"Invalid average price for '{leg_key}'.") from exc
        if not math.isfinite(avg_price) or avg_price <= 0:
            raise DataValidationError(f"Average price for '{leg_key}' must be finite and positive.")
        if not qty_str.strip().isdigit():
            raise DataValidationError(f"Quantity for '{leg_key}' must be a positive integer.")
        qty = int(qty_str.strip())
        parsed_map[leg_key] = (avg_price, qty)

    missing = set(expected_by_key.keys()) - set(parsed_map.keys())
    if missing:
        raise DataValidationError(f"Missing fills for leg(s): {', '.join(sorted(missing))}.")

    result: list[OptionLeg] = []
    for key, spec in expected_by_key.items():
        avg_price, qty = parsed_map[key]
        opt_type = str(spec.get("option_type") or spec.get("instrument_type") or "").upper()
        if opt_type not in ("CE", "PE"):
            raise DataValidationError(
                f"Leg '{key}' ({opt_type}) is not an option leg supported by OptionLeg fill tracking."
            )
        result.append(
            OptionLeg(
                instrument_key=key,
                trading_symbol=str(spec.get("trading_symbol") or key),
                expiry_date=date.fromisoformat(str(spec["expiry"])),
                strike_price=float(spec["strike_price"]),
                option_type=opt_type,
                side=str(spec["side"]).upper(),
                delta=spec.get("delta"),
                iv=spec.get("iv"),
                ltp=spec.get("ltp"),
                bid_price=spec.get("bid_price"),
                ask_price=spec.get("ask_price"),
                volume=int(spec.get("volume") or 0),
                oi=int(spec.get("oi") or 0),
                prev_oi=int(spec.get("prev_oi") or 0),
                lot_size=int(spec["lot_size"]),
                quantity=qty,
                entry_price=avg_price,
            )
        )
    return result


def parse_fno_exit_prices(text: str, legs: tuple[OptionLeg, ...]) -> dict[str, float]:
    """Parse ``instrument_key=exit_price;...`` validating all legs exist."""
    expected_keys = {leg.instrument_key for leg in legs}
    entries = [item.strip() for item in text.strip().split(";") if item.strip()]
    parsed: dict[str, float] = {}
    for entry in entries:
        if "=" not in entry:
            raise DataValidationError(f"Invalid exit price entry '{entry}'; expected key=exit_price.")
        k, v = entry.split("=", 1)
        leg_key = k.strip()
        if leg_key not in expected_keys:
            raise DataValidationError(f"Unexpected instrument_key '{leg_key}'.")
        try:
            exit_price = float(v.strip())
        except ValueError as exc:
            raise DataValidationError(f"Invalid exit price for '{leg_key}'.") from exc
        if not math.isfinite(exit_price) or exit_price <= 0:
            raise DataValidationError(f"Exit price for '{leg_key}' must be finite and positive.")
        parsed[leg_key] = exit_price

    missing = expected_keys - set(parsed.keys())
    if missing:
        raise DataValidationError(f"Missing exit prices for leg(s): {', '.join(sorted(missing))}.")
    return parsed


def _signal_keyboard(signal_id: str) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        [
            [
                InlineKeyboardButton("✅ Mark Taken on Kite", callback_data=f"TAKE:{signal_id}"),
                InlineKeyboardButton("❌ Ignore / Mute Today", callback_data=f"MUTE:{signal_id}"),
            ]
        ]
    )


class ScannerTelegramBot:
    """Async Telegram bot integrated with manual event-loop lifecycle."""

    def __init__(
        self,
        settings: Settings,
        repository: ScannerRepository,
        risk_manager: PortfolioRiskManager,
        *,
        stream_manager: StreamManager | None = None,
        status_provider: Callable[[], dict[str, Any]] | None = None,
        price_provider: Callable[[str], float | None] | None = None,
        expiry_manager: Any | None = None,
        on_open_trades_changed: Callable[[], Awaitable[None]] | None = None,
        application: Application | None = None,
        trading_day_provider: Callable[[], date] = current_trading_date,
        clock: Callable[[], datetime] = now_ist,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
        conversation_timeout_seconds: int = 300,
    ) -> None:
        self._settings = settings
        self._chat_id = str(settings.telegram_chat_id).strip()
        self._repo = repository
        self._risk_manager = risk_manager
        self._stream_manager = stream_manager
        self._status_provider = status_provider
        self._price_provider = price_provider
        self._expiry_manager = expiry_manager
        self._on_open_trades_changed = on_open_trades_changed
        self._trading_day_provider = trading_day_provider
        self._clock = clock
        self._sleep = sleep
        self._conversation_timeout_seconds = conversation_timeout_seconds
        self._sent_action_keys: set[tuple[str, str, str]] = set()
        self._sent_signal_ids: set[str] = set()

        self._app: Application = application or (
            Application.builder().token(settings.telegram_bot_token).build()
        )
        self._register_handlers()

    def __repr__(self) -> str:
        return f"ScannerTelegramBot(chat_id_configured={bool(self._chat_id)})"

    def _register_handlers(self) -> None:
        conv_handler = ConversationHandler(
            entry_points=[CallbackQueryHandler(self._handle_take_callback, pattern=r"^TAKE:")],
            states={
                _AWAITING_FILL: [
                    MessageHandler(filters.TEXT & ~filters.COMMAND, self._handle_fill_submission)
                ],
                ConversationHandler.TIMEOUT: [
                    MessageHandler(filters.ALL, self._handle_conversation_timeout),
                    CallbackQueryHandler(self._handle_conversation_timeout),
                ],
            },
            fallbacks=[CommandHandler("cancel", self._handle_cancel)],
            conversation_timeout=self._conversation_timeout_seconds,
            per_message=False,
        )

        expiry_conv_handler = ConversationHandler(
            entry_points=[CallbackQueryHandler(self._handle_expiry_take_callback, pattern=r"^XTAKE:")],
            states={
                _AWAITING_EXPIRY_FILL: [
                    MessageHandler(filters.TEXT & ~filters.COMMAND, self._handle_expiry_fill_submission)
                ],
                ConversationHandler.TIMEOUT: [
                    MessageHandler(filters.ALL, self._handle_conversation_timeout),
                    CallbackQueryHandler(self._handle_conversation_timeout),
                ],
            },
            fallbacks=[CommandHandler("cancel", self._handle_cancel)],
            conversation_timeout=self._conversation_timeout_seconds,
            per_message=False,
        )

        self._app.add_handler(conv_handler)
        self._app.add_handler(expiry_conv_handler)
        self._app.add_handler(CallbackQueryHandler(self._handle_expiry_leg_toggle, pattern=r"^XLEG:"))
        self._app.add_handler(CallbackQueryHandler(self._handle_mute_callback, pattern=r"^MUTE:"))
        self._app.add_handler(CallbackQueryHandler(self._handle_invalid_callback))

        self._app.add_handler(CommandHandler("start", self._cmd_start))
        self._app.add_handler(CommandHandler("status", self._cmd_status))
        self._app.add_handler(CommandHandler("positions", self._cmd_positions))
        self._app.add_handler(CommandHandler("pnl", self._cmd_pnl))
        self._app.add_handler(CommandHandler("watchlist", self._cmd_watchlist))
        self._app.add_handler(CommandHandler("top", self._cmd_top))
        self._app.add_handler(CommandHandler("mute_all", self._cmd_mute_all))
        self._app.add_handler(CommandHandler("unmute_all", self._cmd_unmute_all))
        self._app.add_handler(CommandHandler("close_trade", self._cmd_close_trade))
        self._app.add_handler(CommandHandler("expiry_add", self._cmd_expiry_add))
        self._app.add_handler(CommandHandler("expiry_exit", self._cmd_expiry_exit))
        self._app.add_handler(CommandHandler("expiry_stop", self._cmd_expiry_stop))
        self._app.add_handler(CommandHandler("expiry_status", self._cmd_expiry_status))

    def _is_authorized(self, update: Update) -> bool:
        chat = update.effective_chat
        return chat is not None and str(chat.id) == self._chat_id

    async def send_preopen_digest(self, html_text: str) -> bool:
        """Send the consolidated 09:10 IST pre-open HTML digest (auto-split if > 4096 chars)."""
        return await self._send_html(html_text)

    async def _send_html(
        self,
        text: str,
        *,
        reply_markup: InlineKeyboardMarkup | None = None,
        is_fresh: Callable[[], bool] | None = None,
    ) -> bool:
        chunks = split_telegram_message(text)
        max_retries = self._settings.telegram_send_retries
        base_delay = self._settings.telegram_retry_base_seconds
        for idx, chunk in enumerate(chunks):
            markup = reply_markup if idx == len(chunks) - 1 else None
            sent_chunk = False
            for attempt in range(max_retries + 1):
                if is_fresh is not None and not is_fresh():
                    return False
                try:
                    await self._app.bot.send_message(
                        chat_id=self._chat_id,
                        text=chunk,
                        parse_mode=ParseMode.HTML,
                        reply_markup=markup,
                    )
                    sent_chunk = True
                    break
                except (TelegramError, OSError) as exc:
                    if attempt >= max_retries:
                        logger.error(
                            "Telegram send failed after %d attempt(s): %s",
                            attempt + 1,
                            redact_secrets(str(exc)),
                        )
                        return False
                    delay = base_delay * (2**attempt)
                    logger.warning(
                        "Telegram send failed (attempt %d/%d); retrying in %.2fs: %s",
                        attempt + 1,
                        max_retries + 1,
                        delay,
                        redact_secrets(str(exc)),
                    )
                    await self._sleep(delay)
            if not sent_chunk:
                return False
        return True

    async def _safe_reply(self, update: Update, text: str) -> None:
        msg = update.effective_message
        if msg is None:
            return
        try:
            await msg.reply_text(text=text, parse_mode=ParseMode.HTML)
        except (TelegramError, OSError) as exc:
            logger.error("Telegram reply failed: %s", redact_secrets(str(exc)))

    # ------------------------------------------------------------------
    # Lifecycle (main.py owns the asyncio event loop — NO run_polling!)
    # ------------------------------------------------------------------

    async def start(self) -> None:
        """Initialize, start, and begin non-blocking polling."""
        await self._app.initialize()
        await self._app.start()
        if self._app.updater is not None:
            await self._app.updater.start_polling(drop_pending_updates=True)

    async def stop(self) -> None:
        """Gracefully stop polling and shut down the Telegram application."""
        if self._app.updater is not None and getattr(self._app.updater, "running", False):
            await self._app.updater.stop()
        await self._app.stop()
        await self._app.shutdown()

    # ------------------------------------------------------------------
    # Outbound API
    # ------------------------------------------------------------------

    async def send_signal(self, signal: Signal) -> bool:
        """Format and send a signal alert with retries, deduplication, and intraday staleness guard."""
        if signal.id in self._sent_signal_ids:
            return False

        is_fresh: Callable[[], bool] | None = None
        if signal.section == Section.INTRADAY:
            max_age = self._settings.intraday_max_alert_age_seconds

            def _check_fresh() -> bool:
                age = (to_ist(self._clock()) - to_ist(signal.timestamp)).total_seconds()
                if age > max_age:
                    logger.warning(
                        "Dropping stale intraday alert for %s (id=%s): age=%.1fs > max=%.1fs.",
                        signal.symbol,
                        signal.id,
                        age,
                        max_age,
                    )
                    return False
                return True

            if not _check_fresh():
                return False
            is_fresh = _check_fresh
            text = format_intraday_alert(
                signal,
                charges_config=charges_rates_from_settings(self._settings),
                min_net_profit=self._settings.intraday_min_net_profit_inr,
                entry_valid_minutes=self._settings.intraday_entry_valid_minutes,
            )
        elif signal.section == Section.SWING:
            text = format_swing_alert(signal)
        else:
            text = format_fno_alert(signal)

        delivered = await self._send_html(
            text,
            reply_markup=_signal_keyboard(signal.id),
            is_fresh=is_fresh,
        )
        if delivered:
            self._sent_signal_ids.add(signal.id)
            sent_ts = to_ist(self._clock())
            try:
                await self._repo.record_signal_alert_sent(signal.id, sent_ts)
            except Exception as exc:
                logger.warning(
                    "Failed to record alert_sent_at for signal %s: %s",
                    signal.id,
                    redact_secrets(str(exc)),
                )
        return delivered

    async def send_notification(self, message: str) -> None:
        """Send a plain escaped notification message."""
        await self._send_html(html.escape(message, quote=False))

    async def send_daily_summary(self, summary: dict[str, Any]) -> None:
        """Send the formatted end-of-day summary."""
        await self._send_html(format_daily_summary(summary))

    async def send_squareoff_reminder(self, trades: list[ActiveTrade]) -> None:
        """Send the formatted intraday square-off reminder."""
        await self._send_html(format_squareoff_reminder(trades))

    async def send_top_opportunities(self, report: dict[str, Any]) -> bool:
        """Send the formatted 15-minute TOP OPPORTUNITIES (projected) digest."""
        return await self._send_html(format_top_opportunities(report))

    async def send_expiry_recommendation(self, rec: dict[str, Any], selected_legs: set[int] | None = None) -> bool:
        """Send an expiry-day recommendation with per-leg XLEG:/XTAKE: buttons."""
        from scanners.expiry.formatter import build_expiry_keyboard, format_expiry_recommendation

        text = format_expiry_recommendation(rec)
        markup = (
            build_expiry_keyboard(rec["id"], rec.get("legs") or [], selected_legs=selected_legs)
            if rec.get("decision") == "TRADE"
            else None
        )
        return await self._send_html(text, reply_markup=markup)

    async def send_expiry_status(self, snapshot: dict[str, Any]) -> bool:
        """Send an expiry-day 2-minute or immediate monitoring status message."""
        from scanners.expiry.formatter import format_expiry_status

        return await self._send_html(format_expiry_status(snapshot))

    async def notify_trade_action(self, action: dict[str, Any]) -> None:
        """Deliver deduplicated advisory trade/risk recommendations (no auto-execution)."""
        action_name = str(action.get("action") or "NONE").upper()
        if action_name == "NONE":
            return

        dedup_key = (
            str(action.get("trade_id") or action.get("sector") or "SYSTEM"),
            action_name,
            str(action.get("reason") or ""),
        )
        if dedup_key in self._sent_action_keys:
            return
        self._sent_action_keys.add(dedup_key)

        message = action.get("message") or (
            f"{action_name}: {action.get('symbol', 'PORTFOLIO')} "
            f"({action.get('reason', 'review_required')}). Manual action on Kite required."
        )
        await self._send_html(f"🔔 <b>TRADE / RISK ADVISORY</b>\n{html.escape(str(message), quote=False)}")

    # ------------------------------------------------------------------
    # Inline Button Callbacks
    # ------------------------------------------------------------------

    async def _handle_invalid_callback(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        query = update.callback_query
        if query is None:
            return
        if not self._is_authorized(update):
            await query.answer("Unauthorized.", show_alert=True)
            return
        await query.answer("Invalid or unrecognized action.", show_alert=True)

    async def _handle_mute_callback(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        query = update.callback_query
        if query is None:
            return
        if not self._is_authorized(update):
            await query.answer("Unauthorized.", show_alert=True)
            return

        raw_data = query.data or ""
        parts = raw_data.split(":", 1)
        if len(parts) != 2 or not parts[1].strip():
            await query.answer("Invalid callback data.", show_alert=True)
            return

        signal_id = parts[1].strip()
        signal = await self._repo.get_signal_by_id(signal_id)
        if signal is None:
            await query.answer("Signal not found.", show_alert=True)
            return

        if signal.status in (SignalStatus.IGNORED, SignalStatus.TAKEN):
            await query.answer(f"Signal already {signal.status.value}.", show_alert=False)
            return

        await self._repo.update_signal_status(signal.id, SignalStatus.IGNORED)
        await self._repo.mute_symbol(
            self._trading_day_provider(),
            signal.section.value,
            signal.symbol,
            "Muted via Telegram",
        )
        await query.answer("Muted for today.", show_alert=False)
        await self._send_html(
            f"🔕 Ignored <b>{html.escape(signal.symbol)}</b> ({signal.section.value}) and muted for today."
        )

    async def _handle_take_callback(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> int:
        query = update.callback_query
        if query is None:
            return ConversationHandler.END
        if not self._is_authorized(update):
            await query.answer("Unauthorized.", show_alert=True)
            return ConversationHandler.END

        raw_data = query.data or ""
        parts = raw_data.split(":", 1)
        if len(parts) != 2 or not parts[1].strip():
            await query.answer("Invalid callback data.", show_alert=True)
            return ConversationHandler.END

        signal_id = parts[1].strip()
        signal = await self._repo.get_signal_by_id(signal_id)
        if signal is None:
            await query.answer("Signal not found.", show_alert=True)
            return ConversationHandler.END

        if signal.status in (SignalStatus.TAKEN, SignalStatus.IGNORED):
            await query.answer(f"Signal already {signal.status.value}.", show_alert=False)
            return ConversationHandler.END

        assert context.user_data is not None
        context.user_data[_PENDING_SIGNAL_KEY] = signal.id
        await query.answer("Enter actual fill details.", show_alert=False)

        if signal.section == Section.FNO:
            legs = signal.metadata.get("legs") or []
            example = ";".join(f"{leg['instrument_key']}=<price>:<qty>" for leg in legs)
            await self._send_html(
                f"Enter actual F&amp;O basket fills for <b>{html.escape(signal.symbol)}</b>:\n"
                f"<code>{html.escape(example)}</code>\nSend /cancel to abort."
            )
        else:
            await self._send_html(
                f"Enter actual filled average price and quantity for <b>{html.escape(signal.symbol)}</b>:\n"
                "<code>1234.50 50</code>\nSend /cancel to abort."
            )
        return _AWAITING_FILL

    async def _handle_fill_submission(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> int:
        if not self._is_authorized(update):
            return ConversationHandler.END

        assert context.user_data is not None
        signal_id = context.user_data.get(_PENDING_SIGNAL_KEY)
        if not signal_id:
            await self._safe_reply(update, "No pending trade confirmation found.")
            return ConversationHandler.END

        signal = await self._repo.get_signal_by_id(signal_id)
        if signal is None or signal.status in (SignalStatus.TAKEN, SignalStatus.IGNORED):
            context.user_data.pop(_PENDING_SIGNAL_KEY, None)
            await self._safe_reply(update, "Signal is no longer available for confirmation.")
            return ConversationHandler.END

        raw_text = (update.effective_message.text if update.effective_message else "") or ""
        try:
            if signal.section == Section.FNO:
                expected_legs = signal.metadata.get("legs") or []
                legs = parse_fno_fills(raw_text, expected_legs)
                avg_entry = sum(leg.entry_price or 0.0 for leg in legs) / len(legs)
                total_qty = legs[0].quantity
                trade_legs = tuple(legs)
                product = "NRML"
            else:
                avg_entry, total_qty = parse_equity_fill(raw_text)
                trade_legs = ()
                product = "MIS" if signal.section == Section.INTRADAY else "CNC"
        except DataValidationError as exc:
            await self._safe_reply(
                update,
                f"Invalid fill input: {html.escape(str(exc))}\nPlease retry or send /cancel.",
            )
            return _AWAITING_FILL

        sector_conc_meta = signal.metadata.get("sector_concentration")
        sector = (
            str(sector_conc_meta.get("sector"))
            if isinstance(sector_conc_meta, dict) and sector_conc_meta.get("sector")
            else None
        )

        # Check sector concentration before creating the trade (advisory warning only).
        conc_warning_msg: str | None = None
        if sector:
            conc = await self._risk_manager.check_sector_concentration(sector)
            if conc["warning"]:
                conc_warning_msg = conc["message"]

        trade = ActiveTrade(
            id=f"trd-{uuid4().hex[:12]}",
            signal_id=signal.id,
            section=signal.section,
            symbol=signal.symbol,
            instrument_key=signal.instrument_key,
            direction=signal.direction,
            product=product,
            entry_price=avg_entry,
            quantity=total_qty,
            sector=sector,
            stop_loss=signal.stop_loss,
            target_1=signal.target_1,
            target_2=signal.target_2,
            legs=trade_legs,
            status=TradeStatus.OPEN,
        )
        await self._repo.create_active_trade(trade)
        context.user_data.pop(_PENDING_SIGNAL_KEY, None)
        if self._on_open_trades_changed is not None:
            await self._on_open_trades_changed()

        if trade_legs and self._stream_manager is not None:
            leg_keys = [leg.instrument_key for leg in trade_legs]
            await self._stream_manager.subscribe_active_trade_instruments(leg_keys)
        elif not trade_legs and self._stream_manager is not None and not self._settings.needs_full_nse_stream:
            await self._stream_manager.subscribe_active_trade_instruments([trade.instrument_key])

        confirmation = (
            f"✅ Logged active trade <b>{html.escape(trade.id)}</b> for "
            f"<b>{html.escape(trade.symbol)}</b> ({trade.section.value} / {trade.product}) | "
            f"Entry ₹{avg_entry:,.2f} | Qty {total_qty}."
        )
        if not trade_legs:
            inst = await self._repo.get_instrument(signal.instrument_key)
            tick_size = (
                inst.tick_size
                if (inst is not None and inst.tick_size is not None and inst.tick_size > 0)
                else (
                    float(signal.metadata["tick_size"])
                    if isinstance(signal.metadata.get("tick_size"), (int, float))
                    and signal.metadata["tick_size"] > 0
                    else 0.05
                )
            )
            action_label = "SELL at or above" if signal.direction == Direction.BULLISH else "BUY BACK at or below"
            try:
                mt_res = calculate_min_target(
                    signal.direction,
                    avg_entry,
                    total_qty,
                    tick_size=tick_size,
                    min_net_profit=self._settings.intraday_min_net_profit_inr,
                    rates=charges_rates_from_settings(self._settings),
                )
                confirmation += (
                    f"\n<b>Minimum Target (no-loss after charges, projected): "
                    f"₹{float(mt_res.min_target):,.2f}  [{action_label}]</b> "
                    f"(charges ₹{float(round_inr(mt_res.breakdown.total_charges)):,.2f}, "
                    f"net ₹{float(round_inr(mt_res.breakdown.net_pnl)):+,.2f})"
                )
            except DataValidationError as exc:
                logger.warning("Could not recompute min_target for fill %s: %s", trade.id, exc)
                confirmation += f"\nMinimum Target: N/A ({html.escape(str(exc))})"
        if conc_warning_msg:
            confirmation += f"\n⚠️ {html.escape(conc_warning_msg)}"
        if product == "CNC":
            confirmation += "\n<i>Note: Minimum Target uses the configured intraday MIS charges schedule.</i>"
        confirmation += "\n<i>Charges exclude slippage. Tracking only — no order has been placed or modified.</i>"
        await self._safe_reply(update, confirmation)
        return ConversationHandler.END

    async def _handle_cancel(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> int:
        if not self._is_authorized(update):
            return ConversationHandler.END
        if context.user_data is not None:
            context.user_data.pop(_PENDING_SIGNAL_KEY, None)
            context.user_data.pop(_PENDING_EXPIRY_REC_KEY, None)
        await self._safe_reply(update, "Fill confirmation cancelled.")
        return ConversationHandler.END

    async def _handle_conversation_timeout(
        self, update: Update, context: ContextTypes.DEFAULT_TYPE
    ) -> int:
        if context.user_data is not None:
            context.user_data.pop(_PENDING_SIGNAL_KEY, None)
            context.user_data.pop(_PENDING_EXPIRY_REC_KEY, None)
        if self._is_authorized(update):
            await self._send_html("⌛ Fill confirmation timed out. Tap the button again if needed.")
        return ConversationHandler.END

    # ------------------------------------------------------------------
    # Commands
    # ------------------------------------------------------------------

    async def _cmd_start(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        if not self._is_authorized(update):
            return
        await self._safe_reply(
            update,
            "<b>market-scanner bot active</b>\n"
            "Commands: /status, /positions, /pnl, /watchlist, /top, /mute_all, /unmute_all, /close_trade\n"
            "<i>Manual execution on Kite only — no broker orders are placed automatically.</i>",
        )

    async def _cmd_status(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        if not self._is_authorized(update):
            return
        today = self._trading_day_provider()
        control = await self._repo.get_daily_control(today)
        ban_status = await self._repo.get_fno_ban_status(today)
        open_trades = await self._repo.get_active_trades()
        runtime = self._status_provider() if self._status_provider is not None else {}
        open_expiry_count = 0
        if self._expiry_manager is not None and hasattr(self._expiry_manager, "get_open_position_keys"):
            open_expiry_count = len(await self._expiry_manager.get_open_position_keys())
        stream_needed = self._settings.needs_stream or bool(open_trades) or open_expiry_count > 0

        status_payload = {
            "connected": self._stream_manager.is_connected() if self._stream_manager else runtime.get("connected"),
            "feed_age_seconds": (
                self._stream_manager.get_feed_age_seconds()
                if self._stream_manager
                else runtime.get("feed_age_seconds")
            ),
            "intraday_safe": (
                self._stream_manager.is_intraday_safe()
                if self._stream_manager
                else runtime.get("intraday_safe")
            ),
            "subscribed_count": (
                len(self._stream_manager.get_subscribed_keys())
                if self._stream_manager
                else runtime.get("subscribed_count")
            ),
            "open_trades_count": len(open_trades),
            "mute_all": control["mute_all"],
            "daily_loss_locked": control["daily_loss_locked"],
            "token_expiry_warning": runtime.get("token_expiry_warning"),
            "ban_list_status": ban_status["status"],
            "ban_list_count": ban_status["count"],
            "ban_list_needed": self._settings.needs_ban_list,
            "stream_needed": stream_needed,
            "sections": self._settings.section_states(),
            "expiry_shadow": self._settings.expiry_effective_shadow,
        }
        text = format_status(status_payload)
        extras: list[str] = []
        for label, key in (
            ("Upstox Auth", "upstox_auth_status"),
            ("Premarket", "premarket_status"),
            ("F&O Freshness", "fno_freshness"),
            ("Version", "version"),
        ):
            if runtime.get(key) is not None:
                extras.append(f"{label}: {html.escape(str(runtime[key]))}")
        if extras:
            text += "\n" + "\n".join(extras)
        await self._safe_reply(update, text)

    async def _cmd_positions(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        if not self._is_authorized(update):
            return
        trades = await self._repo.get_active_trades()
        await self._safe_reply(update, format_positions(trades))

    async def _cmd_pnl(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        if not self._is_authorized(update):
            return
        today = self._trading_day_provider()
        breakdown = await self._repo.get_pnl_breakdown(today)
        lines = [
            f"<b>P&amp;L SUMMARY ({today.isoformat()})</b>",
            "",
            f"Live Unrealized P&amp;L: ₹{breakdown['unrealized_pnl']:,.2f}",
            f"Logged Realized P&amp;L: ₹{breakdown['realized_pnl']:,.2f}",
            f"<b>Combined P&amp;L: ₹{breakdown['combined_pnl']:,.2f}</b>",
            "",
            "<b>By Section:</b>",
        ]
        for sec, vals in breakdown["by_section"].items():
            lines.append(
                f"• {sec}: Unrealized ₹{vals['unrealized']:,.2f} | Realized ₹{vals['realized']:,.2f}"
            )
        await self._safe_reply(update, "\n".join(lines))

    async def _cmd_watchlist(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        if not self._is_authorized(update):
            return
        today = self._trading_day_provider()
        signals = await self._repo.get_signals(today)
        if not signals:
            await self._safe_reply(update, f"<b>WATCHLIST ({today.isoformat()})</b>\nNo signals generated today.")
            return

        lines = [f"<b>WATCHLIST ({today.isoformat()})</b>", ""]
        for sig in signals:
            not_sent_tag = " (not sent)" if (sig.section == Section.INTRADAY and sig.alert_sent_at is None) else ""
            lines.append(
                f"• <b>{html.escape(sig.symbol)}</b> ({sig.section.value} {sig.direction.value}) | "
                f"Score {sig.score:+} | Status: {sig.status.value}{not_sent_tag}"
            )
        await self._safe_reply(update, "\n".join(lines))

    async def _cmd_top(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        if not self._is_authorized(update):
            return
        report = await build_top_opportunities_report(
            trading_day=self._trading_day_provider(),
            now_dt=to_ist(self._clock()),
            settings=self._settings,
            repository=self._repo,
            price_provider=self._price_provider,
            only_if_new=False,
        )
        await self._safe_reply(update, format_top_opportunities(report))

    async def _cmd_mute_all(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        if not self._is_authorized(update):
            return
        today = self._trading_day_provider()
        await self._repo.set_daily_control(today, mute_all=True)
        await self._safe_reply(update, f"🔕 All new alerts muted for {today.isoformat()}.")

    async def _cmd_unmute_all(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        if not self._is_authorized(update):
            return
        today = self._trading_day_provider()
        await self._repo.set_daily_control(today, mute_all=False)
        control = await self._repo.get_daily_control(today)
        msg = f"🔔 Alerts unmuted for {today.isoformat()}."
        if control["daily_loss_locked"]:
            msg += (
                "\n🚨 <b>Note:</b> Daily drawdown lockout is still active — "
                "new Intraday/F&amp;O signals remain suppressed today."
            )
        await self._safe_reply(update, msg)

    async def _cmd_close_trade(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        if not self._is_authorized(update):
            return
        args = context.args or []
        if len(args) < 2:
            await self._safe_reply(
                update,
                "Usage:\n"
                "• Equity: <code>/close_trade &lt;trade_id&gt; &lt;exit_price&gt;</code>\n"
                "• F&amp;O: <code>/close_trade &lt;trade_id&gt; key1=exit1;key2=exit2</code>",
            )
            return

        trade_id = args[0].strip()
        exit_input = " ".join(args[1:]).strip()
        trade = await self._repo.get_trade_by_id(trade_id)
        if trade is None:
            await self._safe_reply(update, f"Trade <b>{html.escape(trade_id)}</b> not found.")
            return
        if trade.status == TradeStatus.CLOSED:
            await self._safe_reply(update, f"Trade <b>{html.escape(trade_id)}</b> is already closed.")
            return

        rates = charges_rates_from_settings(self._settings)
        product_note: str | None = None
        try:
            if trade.legs:
                exit_map = parse_fno_exit_prices(exit_input, trade.legs)
                leg_inputs: list[OptionLegRoundTrip] = []
                for leg in trade.legs:
                    if leg.entry_price is None:
                        raise DataValidationError(f"Leg {leg.instrument_key} is missing entry_price.")
                    leg_inst = await self._repo.get_instrument(leg.instrument_key)
                    exchange = (
                        leg_inst.exchange
                        if (leg_inst is not None and leg_inst.exchange.strip().upper() in ("NSE", "BSE"))
                        else infer_exchange_from_instrument_key(leg.instrument_key)
                    )
                    leg_inputs.append(
                        OptionLegRoundTrip(
                            side_at_entry=leg.side,
                            entry_price=leg.entry_price,
                            exit_price=exit_map[leg.instrument_key],
                            quantity=leg.quantity,
                            exchange=exchange,
                        )
                    )
                breakdown = calculate_option_basket_charges(leg_inputs, rates=rates)
                stored_exit_price: float | None = None
            else:
                try:
                    exit_price = float(exit_input)
                except ValueError as exc:
                    raise DataValidationError("Exit price must be a positive number.") from exc
                if not math.isfinite(exit_price) or exit_price <= 0:
                    raise DataValidationError("Exit price must be finite and positive.")
                breakdown = calculate_equity_intraday_charges(
                    trade.direction,
                    trade.entry_price,
                    exit_price,
                    trade.quantity,
                    rates=rates,
                )
                stored_exit_price = exit_price
                if trade.product.strip().upper() == "CNC":
                    product_note = "CNC trade closed using configured intraday MIS charges schedule; verify delivery charges on Kite."
        except DataValidationError as exc:
            await self._safe_reply(update, f"Invalid close input: {html.escape(str(exc))}")
            return

        realized_pnl = float(round_inr(breakdown.net_pnl))
        await self._repo.update_trade(
            trade.id,
            {
                "status": TradeStatus.CLOSED,
                "realized_pnl": realized_pnl,
                "live_pnl": 0.0,
                "exit_price": stored_exit_price,
                "closed_at": self._clock(),
            },
        )
        if self._on_open_trades_changed is not None:
            await self._on_open_trades_changed()
        locked = await self._risk_manager.is_daily_loss_locked()
        lines = [
            f"✅ Closed <b>{html.escape(trade.id)}</b> ({html.escape(trade.symbol)})",
            *format_charges_breakdown(breakdown, product_note=product_note),
        ]
        if locked:
            lines.append("🚨 <b>Daily drawdown lockout active</b> — new Intraday/F&amp;O signals suppressed today.")
        await self._safe_reply(update, "\n".join(lines))

    # ------------------------------------------------------------------
    # Isolated Expiry-Day Callbacks (XLEG: / XTAKE:) & Commands
    # ------------------------------------------------------------------

    async def _handle_expiry_leg_toggle(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        from scanners.expiry.formatter import build_expiry_keyboard

        query = update.callback_query
        if query is None:
            return
        if not self._is_authorized(update):
            await query.answer("Unauthorized.", show_alert=True)
            return
        if self._expiry_manager is None:
            await query.answer("Expiry module not enabled.", show_alert=True)
            return

        parts = (query.data or "").split(":")
        if len(parts) != 3 or not parts[1].strip() or not parts[2].isdigit():
            await query.answer("Invalid leg toggle.", show_alert=True)
            return
        rec_id, leg_no = parts[1].strip(), int(parts[2])
        rec, err = await self._expiry_manager.validate_rec_for_take(rec_id, now_dt=to_ist(self._clock()))
        if err is not None or rec is None:
            await query.answer(err or "Unavailable.", show_alert=True)
            return

        self._expiry_manager.get_selected_legs(rec_id, rec)
        selected = self._expiry_manager.toggle_leg(rec_id, leg_no)
        await query.answer(f"Leg {leg_no} {'selected' if leg_no in selected else 'deselected'}.")
        markup = build_expiry_keyboard(rec_id, rec.get("legs") or [], selected_legs=selected)
        edit_fn = getattr(query, "edit_message_reply_markup", None)
        if callable(edit_fn) and markup is not None:
            try:
                await edit_fn(reply_markup=markup)
            except TelegramError:
                pass

    async def _handle_expiry_take_callback(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> int:
        query = update.callback_query
        if query is None:
            return ConversationHandler.END
        if not self._is_authorized(update):
            await query.answer("Unauthorized.", show_alert=True)
            return ConversationHandler.END
        if self._expiry_manager is None:
            await query.answer("Expiry module not enabled.", show_alert=True)
            return ConversationHandler.END

        parts = (query.data or "").split(":", 1)
        if len(parts) != 2 or not parts[1].strip():
            await query.answer("Invalid callback data.", show_alert=True)
            return ConversationHandler.END
        rec_id = parts[1].strip()
        rec, err = await self._expiry_manager.validate_rec_for_take(rec_id, now_dt=to_ist(self._clock()))
        if err is not None or rec is None:
            await query.answer(err or "Unavailable.", show_alert=True)
            return ConversationHandler.END

        selected = self._expiry_manager.get_selected_legs(rec_id, rec)
        if not selected:
            await query.answer("Toggle at least one leg first.", show_alert=True)
            return ConversationHandler.END
        planned_by_no = {int(l["leg_number"]): l for l in (rec.get("legs") or [])}
        hedge_err = self._expiry_manager.validate_hedge_coverage(
            [planned_by_no[n] for n in sorted(selected) if n in planned_by_no]
        )
        if hedge_err is not None:
            await query.answer(hedge_err, show_alert=True)
            return ConversationHandler.END

        assert context.user_data is not None
        context.user_data[_PENDING_EXPIRY_REC_KEY] = rec_id
        await query.answer("Enter actual fill price and lots.")
        example = ", ".join(f"{n}=112.5x2" for n in sorted(selected))
        await self._send_html(
            f"Enter actual fills for <b>{html.escape(rec['index_symbol'])}</b> selected leg(s) "
            f"{html.escape(str(sorted(selected)))}:\n"
            f"<code>{html.escape(example)}</code>\nSend /cancel to abort."
        )
        return _AWAITING_EXPIRY_FILL

    async def _handle_expiry_fill_submission(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> int:
        if not self._is_authorized(update):
            return ConversationHandler.END
        assert context.user_data is not None
        rec_id = context.user_data.get(_PENDING_EXPIRY_REC_KEY)
        if not rec_id or self._expiry_manager is None:
            await self._safe_reply(update, "No pending expiry fill confirmation found.")
            return ConversationHandler.END

        raw_text = (update.effective_message.text if update.effective_message else "") or ""
        try:
            pos = await self._expiry_manager.mark_taken(rec_id, raw_text, now_dt=to_ist(self._clock()))
        except DataValidationError as exc:
            await self._safe_reply(
                update,
                f"Invalid expiry fill: {html.escape(str(exc))}\nRetry (e.g. <code>1=112.5x2, 2=40x2</code>) or /cancel.",
            )
            return _AWAITING_EXPIRY_FILL

        context.user_data.pop(_PENDING_EXPIRY_REC_KEY, None)
        leg_lines = [
            f"• L{l.leg_number} {html.escape(l.side)} {html.escape(l.trading_symbol)}: "
            f"{l.taken_lots} lot(s) @ ₹{l.entry_price:,.2f} (MinTgt ₹{float(l.min_target_price or 0):,.2f})"
            for l in pos.legs
        ]
        await self._safe_reply(
            update,
            "\n".join(
                [
                    f"✅ Tracking expiry position <b>{html.escape(pos.id)}</b> ({html.escape(pos.index_symbol)}). "
                    "15-minute recommendations stopped for today.",
                    *leg_lines,
                    "<i>Tracking only — no order has been placed.</i>",
                ]
            ),
        )
        return ConversationHandler.END

    async def _cmd_expiry_add(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        if not self._is_authorized(update):
            return
        if self._expiry_manager is None:
            await self._safe_reply(update, "Expiry module not enabled.")
            return
        args = context.args or []
        if len(args) == 3:
            idx_sym, leg_arg, price_arg, lots_arg = None, args[0], args[1], args[2]
        elif len(args) == 4:
            idx_sym, leg_arg, price_arg, lots_arg = args[0], args[1], args[2], args[3]
        else:
            await self._safe_reply(
                update,
                "Usage: <code>/expiry_add [NIFTY|SENSEX] &lt;leg&gt; &lt;price&gt; &lt;lots&gt;</code>",
            )
            return
        try:
            leg = await self._expiry_manager.add_lots(
                int(leg_arg),
                float(price_arg),
                int(lots_arg),
                index_symbol=idx_sym,
                now_dt=to_ist(self._clock()),
            )
        except (ValueError, DataValidationError) as exc:
            await self._safe_reply(update, f"Could not add lots: {html.escape(str(exc))}")
            return
        min_tgt_str = f"₹{float(leg.min_target_price):,.2f}" if leg.min_target_price is not None else "basket-level"
        await self._safe_reply(
            update,
            f"✅ Updated L{leg.leg_number} {html.escape(leg.trading_symbol)}: "
            f"{leg.taken_lots} lot(s) @ avg ₹{leg.entry_price:,.2f} (MinTgt {min_tgt_str}).",
        )

    async def _cmd_expiry_exit(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        if not self._is_authorized(update):
            return
        if self._expiry_manager is None:
            await self._safe_reply(update, "Expiry module not enabled.")
            return
        args = context.args or []
        if len(args) == 2:
            idx_sym, leg_arg, price_arg = None, args[0], args[1]
        elif len(args) == 3:
            idx_sym, leg_arg, price_arg = args[0], args[1], args[2]
        else:
            await self._safe_reply(
                update,
                "Usage: <code>/expiry_exit [NIFTY|SENSEX] &lt;leg&gt; &lt;price&gt;</code>",
            )
            return
        try:
            res = await self._expiry_manager.exit_leg(
                int(leg_arg),
                float(price_arg),
                index_symbol=idx_sym,
                now_dt=to_ist(self._clock()),
            )
        except (ValueError, DataValidationError) as exc:
            await self._safe_reply(update, f"Could not exit leg: {html.escape(str(exc))}")
            return
        closed_note = " (position closed)" if res["position_closed"] else ""
        msg = (
            f"✅ Closed L{res['leg_number']} <b>{html.escape(res['trading_symbol'])}</b>{closed_note}\n"
            f"Gross P&amp;L: ₹{res['gross_pnl']:,.2f} | Charges: ₹{res['total_charges']:,.2f} | "
            f"<b>Net P&amp;L: ₹{res['net_pnl']:,.2f}</b>"
        )
        if res.get("naked_short_warning"):
            msg += f"\n\n🚨 <b>{html.escape(str(res['naked_short_warning']))}</b>"
        await self._safe_reply(update, msg)

    async def _cmd_expiry_stop(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        if not self._is_authorized(update):
            return
        if self._expiry_manager is None:
            await self._safe_reply(update, "Expiry module not enabled.")
            return
        await self._expiry_manager.stop_recommendations(self._trading_day_provider())
        await self._safe_reply(update, "🛑 Expiry-day recommendations stopped for today.")

    async def _cmd_expiry_status(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        from scanners.expiry.formatter import format_expiry_status

        if not self._is_authorized(update):
            return
        if self._expiry_manager is None:
            await self._safe_reply(update, "Expiry module not enabled.")
            return
        snaps = await self._expiry_manager.get_status_snapshots(now_dt=to_ist(self._clock()))
        if not snaps:
            await self._safe_reply(update, "No open expiry positions today.")
            return
        for snap in snaps:
            await self._safe_reply(update, format_expiry_status(snap))
