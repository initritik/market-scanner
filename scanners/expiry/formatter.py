"""Telegram HTML formatters and XLEG:/XTAKE: inline keyboards for expiry-day alerts."""

from __future__ import annotations

import html
import math
from collections.abc import Collection, Mapping
from datetime import datetime
from typing import Any

from telegram import InlineKeyboardButton, InlineKeyboardMarkup

from alerts.formatter import _clamp_for_single_message
from common.clock import to_ist


def _esc(value: Any) -> str:
    if value is None:
        return "N/A"
    text = str(value)
    return html.escape(text, quote=False) if text.strip() else "N/A"


def _fmt_inr(value: Any) -> str:
    if value is None or isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(float(value)):
        return "N/A"
    return f"₹{float(value):,.2f}"


def _fmt_num(value: Any, decimals: int = 2) -> str:
    if value is None or isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(float(value)):
        return "N/A"
    return f"{float(value):.{decimals}f}"


def _fmt_time(raw: Any) -> str:
    if isinstance(raw, datetime):
        return to_ist(raw).strftime("%H:%M IST")
    if isinstance(raw, str) and raw.strip():
        try:
            return to_ist(datetime.fromisoformat(raw.strip())).strftime("%H:%M IST")
        except ValueError:
            return _esc(raw)
    return "N/A"


def build_expiry_keyboard(
    rec_id: str,
    legs: list[dict[str, Any]],
    *,
    selected_legs: Collection[int] | None = None,
) -> InlineKeyboardMarkup | None:
    """Build per-leg toggle buttons (XLEG:) and Mark Taken button (XTAKE:)."""
    if not legs:
        return None
    selected = (
        {int(n) for n in selected_legs}
        if selected_legs is not None
        else {int(l["leg_number"]) for l in legs}
    )
    toggles: list[InlineKeyboardButton] = []
    for leg in legs:
        ln = int(leg["leg_number"])
        mark = "☑" if ln in selected else "☐"
        toggles.append(
            InlineKeyboardButton(
                f"{mark} L{ln} {leg['side']}",
                callback_data=f"XLEG:{rec_id}:{ln}",
            )
        )
    rows = [toggles[i : i + 2] for i in range(0, len(toggles), 2)]
    rows.append([InlineKeyboardButton("✅ Mark Taken on Kite", callback_data=f"XTAKE:{rec_id}")])
    return InlineKeyboardMarkup(rows)


def format_expiry_recommendation(rec: Mapping[str, Any]) -> str:
    """Format a TRADE or NO_TRADE expiry recommendation safely under Telegram's HTML limit."""
    decision = str(rec.get("decision") or "NO_TRADE")
    symbol = _esc(rec.get("index_symbol"))
    expiry = _esc(rec.get("expiry_date"))
    passed = int(rec.get("checks_passed") or 0)
    total = int(rec.get("checks_total") or 0)
    shadow_tag = " [SHADOW]" if rec.get("shadow_mode") else ""

    header = (
        f"<b>EXPIRY {decision}: {symbol} ({expiry}){shadow_tag}</b>\n"
        f"<b>Checks passed: {passed} of {total}</b>"
    )
    lines = [header, ""]

    inputs = rec.get("inputs") or {}
    other_ctx = inputs.get("other_index_context")
    if isinstance(other_ctx, dict) and other_ctx.get("symbol"):
        lines.append(
            f"Context ({_esc(other_ctx['symbol'])}): Spot {_fmt_num(other_ctx.get('spot'))} "
            f"({'EXPIRING' if other_ctx.get('expiring_today') else 'non-expiry context'})"
        )
        lines.append("")

    missing_data = rec.get("missing_data") or inputs.get("missing_data") or []
    if missing_data:
        lines.append(f"⚠️ <b>Missing data:</b> {_esc(', '.join(str(m) for m in missing_data))}")
        lines.append("")

    lines.append("<b>Checks:</b>")
    for chk in rec.get("checks") or []:
        icon = "✅" if chk.get("passed") else "❌"
        lines.append(f"{icon} <b>{_esc(chk.get('name'))}:</b> {_esc(chk.get('summary'))}")

    legs = rec.get("legs") or []
    basket = rec.get("basket") or {}
    lines.append("")
    if decision == "TRADE" and legs:
        lines.append(f"<b>Strategy:</b> {_esc(rec.get('strategy_name'))} ({_esc(rec.get('direction'))})")
        lines.append("<b>Legs (place BUY hedge legs first):</b>")
        for leg in legs:
            if basket.get("is_multi_leg"):
                lines.append(
                    f"{int(leg['leg_number'])}. <b>{_esc(leg['side'])}</b> {_esc(leg['trading_symbol'])} | "
                    f"{int(leg['lots'])} lot(s) (lot {int(leg['lot_size'])}) | "
                    f"Limit {_fmt_num(leg.get('limit_price_low'))}-{_fmt_num(leg.get('limit_price_high'))} | "
                    f"SL/Tgt: basket-level"
                )
            else:
                lines.append(
                    f"{int(leg['leg_number'])}. <b>{_esc(leg['side'])}</b> {_esc(leg['trading_symbol'])} | "
                    f"{int(leg['lots'])} lot(s) (lot {int(leg['lot_size'])}) | "
                    f"Limit {_fmt_num(leg.get('limit_price_low'))}-{_fmt_num(leg.get('limit_price_high'))} | "
                    f"SL {_fmt_num(leg.get('stop_price'))} | MinTgt {_fmt_num(leg.get('min_target_price'))} | "
                    f"Tgt {_fmt_num(leg.get('target_price'))} | MaxLoss {_fmt_inr(leg.get('max_loss_inr'))}"
                )
        if basket.get("is_multi_leg"):
            lines.append(
                f"<b>Basket Stop:</b> {_fmt_num(basket.get('basket_stop_value'))} | "
                f"<b>Basket Minimum Target:</b> {_fmt_num(basket.get('basket_min_target_value'))} | "
                f"<b>Basket Target:</b> {_fmt_num(basket.get('basket_target_value'))} "
                f"(net debit {_fmt_num(basket.get('entry_net_debit'))}, width {_fmt_num(basket.get('spread_width'))})"
            )
        lines.extend(
            [
                "",
                f"<b>Basket Net Profit at Target:</b> {_fmt_inr(basket.get('net_profit_at_target'))} "
                f"(charges {_fmt_inr(basket.get('target_charges'))})",
                f"<b>Basket Max Loss:</b> {_fmt_inr(basket.get('max_loss_inr'))} | "
                f"Net R:R: {_fmt_num(basket.get('net_rr'))}",
                f"Breakeven Spot: {_fmt_num(basket.get('breakeven_spot'))} | "
                f"Signal Time: {_fmt_time(rec.get('created_at'))} | "
                f"Valid Until: {_fmt_time(rec.get('valid_until'))}",
            ]
        )
    else:
        failed = [str(c.get("name")) for c in (rec.get("checks") or []) if not c.get("passed")]
        lines.append(f"<b>NO TRADE</b> — failed checks: {_esc(', '.join(failed) or 'setup conditions')}")
        lines.append(f"Signal Time: {_fmt_time(rec.get('created_at'))}")

    lines.extend(
        [
            "",
            "<i>Manual execution on Kite. Verify margin and prices on Kite. Charges exclude slippage. No order has been placed.</i>",
        ]
    )
    return _clamp_for_single_message("\n".join(lines))


def format_expiry_status(snapshot: Mapping[str, Any]) -> str:
    """Format the 2-minute / immediate expiry position monitoring status."""
    pos_sym = _esc(snapshot.get("index_symbol"))
    strategy = _esc(snapshot.get("strategy_name"))
    verdict = _esc(snapshot.get("verdict"))
    reason = _esc(snapshot.get("reason"))
    now_str = _fmt_time(snapshot.get("timestamp"))
    data_age = snapshot.get("max_data_age_seconds")
    age_str = f"{float(data_age):.1f}s" if isinstance(data_age, (int, float)) else "N/A"
    tag = "🚨 " if snapshot.get("immediate") else ""

    lines = [
        f"{tag}<b>EXPIRY STATUS: {pos_sym} ({strategy})</b>",
        f"Time: {_esc(now_str)} | Data Age: {_esc(age_str)}",
        f"<b>Verdict: {verdict}</b>",
        f"Reason: {reason}",
        "",
    ]

    is_multi_leg = bool(snapshot.get("is_multi_leg"))
    if is_multi_leg:
        lines.append(
            f"Basket Value: {_fmt_num(snapshot.get('basket_net_value'))} | "
            f"Basket Stop: {_fmt_num(snapshot.get('basket_stop_value'))} | "
            f"Basket Minimum Target: {_fmt_num(snapshot.get('basket_min_target_value'))} | "
            f"Basket Target: {_fmt_num(snapshot.get('basket_target_value'))}"
        )
        lines.append("")

    for leg in snapshot.get("legs") or []:
        price_note = f" ({_esc(leg.get('price_source'))})" if leg.get("price_source") else ""
        if is_multi_leg:
            lines.append(
                f"L{int(leg['leg_number'])}. <b>{_esc(leg['exit_action'])}</b> {_esc(leg['trading_symbol'])} "
                f"({int(leg['taken_lots'])}/{int(leg['planned_lots'])} lots) | "
                f"Entry {_fmt_num(leg.get('entry_price'))} | Now {_fmt_num(leg.get('executable_price'))}{price_note} | "
                f"SL/Tgt: basket-level | "
                f"Net P&amp;L {_fmt_inr(leg.get('net_pnl_now'))}"
            )
        else:
            lines.append(
                f"L{int(leg['leg_number'])}. <b>{_esc(leg['exit_action'])}</b> {_esc(leg['trading_symbol'])} "
                f"({int(leg['taken_lots'])}/{int(leg['planned_lots'])} lots) | "
                f"Entry {_fmt_num(leg.get('entry_price'))} | Now {_fmt_num(leg.get('executable_price'))}{price_note} | "
                f"SL {_fmt_num(leg.get('stop_price'))} | MinTgt {_fmt_num(leg.get('min_target_price'))} | "
                f"Net P&amp;L {_fmt_inr(leg.get('net_pnl_now'))}"
            )

    exit_order = snapshot.get("exit_order") or []
    if exit_order:
        lines.append("")
        lines.append("<b>Exit sequence (short legs before hedges):</b>")
        for step in exit_order:
            lines.append(
                f"  {_esc(step['action'])} L{int(step['leg_number'])} {_esc(step['trading_symbol'])} "
                f"({int(step['lots'])} lots @ ~{_fmt_num(step.get('executable_price'))})"
            )

    lines.extend(
        [
            "",
            f"<b>Basket Net P&amp;L (if closed NOW after charges): {_fmt_inr(snapshot.get('basket_net_pnl'))}</b>",
            "<i>Manual execution on Kite. No order has been placed.</i>",
        ]
    )
    return _clamp_for_single_message("\n".join(lines))
