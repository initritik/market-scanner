"""Centralized Telegram HTML alert formatter for all scanner sections."""

from __future__ import annotations

import html
import math
import re
from datetime import timedelta
from decimal import Decimal
from typing import Any

from common.clock import parse_exchange_timestamp, to_ist
from common.models import ActiveTrade, Direction, Signal
from risk.charges import (
    ChargesBreakdown,
    ChargesRates,
    calculate_equity_intraday_charges,
    calculate_min_target,
    round_inr,
)

TELEGRAM_MAX_MESSAGE_LENGTH = 4096
_UNAVAILABLE = "N/A"
_HTML_TOKEN_RE = re.compile(r"</?[a-zA-Z][a-zA-Z0-9-]*(?:\s+[^<>]*)?>|&[a-zA-Z0-9#]+;")
_OPEN_TAG_NAME_RE = re.compile(r"^<([a-zA-Z][a-zA-Z0-9-]*)")
_CLOSE_TAG_NAME_RE = re.compile(r"^</([a-zA-Z][a-zA-Z0-9-]*)\s*>$")
_VOID_TAGS = frozenset({"br", "hr"})


def _esc(value: Any) -> str:
    if value is None:
        return _UNAVAILABLE
    text = str(value)
    if not text.strip():
        return _UNAVAILABLE
    return html.escape(text, quote=False)


def _is_finite(value: Any) -> bool:
    if value is None or isinstance(value, bool):
        return False
    if isinstance(value, Decimal):
        return value.is_finite()
    return isinstance(value, (int, float)) and math.isfinite(float(value))


def _group_indian_integer(num: int) -> str:
    sign = "-" if num < 0 else ""
    digits = str(abs(num))
    if len(digits) <= 3:
        return f"{sign}{digits}"
    last3 = digits[-3:]
    rest = digits[:-3]
    groups: list[str] = []
    while len(rest) > 2:
        groups.append(rest[-2:])
        rest = rest[:-2]
    if rest:
        groups.append(rest)
    groups.reverse()
    return f"{sign}{','.join(groups)},{last3}"


def _fmt_inr(value: Any) -> str:
    if not _is_finite(value):
        return _UNAVAILABLE
    amount = float(value)
    sign = "-" if amount < 0 else ""
    abs_amt = abs(amount)
    int_part = int(abs_amt)
    dec_part = f"{abs_amt - int_part:.2f}"[1:]  # ".xx"
    if dec_part == ".100":
        int_part += 1
        dec_part = ".00"
    return f"{sign}₹{_group_indian_integer(int_part)}{dec_part}"


def _fmt_num(value: Any, decimals: int = 2, suffix: str = "") -> str:
    if not _is_finite(value):
        return _UNAVAILABLE
    return f"{float(value):.{decimals}f}{suffix}"


def _fmt_signed_num(value: Any, decimals: int = 2, suffix: str = "") -> str:
    if not _is_finite(value):
        return _UNAVAILABLE
    return f"{float(value):+.{decimals}f}{suffix}"


def _fmt_int(value: Any) -> str:
    if not _is_finite(value):
        return _UNAVAILABLE
    return _group_indian_integer(int(round(float(value))))


def _fmt_score(score: Any) -> str:
    if not _is_finite(score):
        return _UNAVAILABLE
    numeric = float(score)
    if numeric.is_integer():
        return f"{int(numeric):+d}/5"
    return f"{numeric:+.1f}/5"


def split_telegram_message(text: str, max_length: int = TELEGRAM_MAX_MESSAGE_LENGTH) -> list[str]:
    """Split a long Telegram message safely on line boundaries within ``max_length``."""
    if max_length < 1:
        raise ValueError("max_length must be >= 1.")
    if len(text) <= max_length:
        return [text]

    chunks: list[str] = []
    current_lines: list[str] = []
    current_len = 0

    for line in text.split("\n"):
        if len(line) > max_length:
            if current_lines:
                chunks.append("\n".join(current_lines))
                current_lines = []
                current_len = 0
            start = 0
            while start < len(line):
                chunks.append(line[start : start + max_length])
                start += max_length
            continue

        added_len = len(line) if not current_lines else len(line) + 1
        if current_len + added_len > max_length:
            chunks.append("\n".join(current_lines))
            current_lines = [line]
            current_len = len(line)
        else:
            current_lines.append(line)
            current_len += added_len

    if current_lines:
        chunks.append("\n".join(current_lines))

    return chunks


def _closing_tags(stack: list[str]) -> str:
    return "".join(f"</{tag}>" for tag in reversed(stack))


def _update_tag_stack(stack: list[str], token: str) -> None:
    if not token.startswith("<"):
        return
    if token.endswith("/>"):
        return
    close_match = _CLOSE_TAG_NAME_RE.match(token)
    if close_match:
        name = close_match.group(1).lower()
        for idx in range(len(stack) - 1, -1, -1):
            if stack[idx] == name:
                del stack[idx:]
                break
        return
    open_match = _OPEN_TAG_NAME_RE.match(token)
    if open_match:
        name = open_match.group(1).lower()
        if name not in _VOID_TAGS:
            stack.append(name)


def _tokenize_html_segment(text: str) -> list[str]:
    """Split text into indivisible HTML tags, entities, and plain characters."""
    tokens: list[str] = []
    pos = 0
    for match in _HTML_TOKEN_RE.finditer(text):
        start, end = match.span()
        if start > pos:
            tokens.extend(list(text[pos:start]))
        tokens.append(match.group(0))
        pos = end
    if pos < len(text):
        tokens.extend(list(text[pos:]))
    return tokens


def _clamp_for_single_message(text: str, max_length: int = TELEGRAM_MAX_MESSAGE_LENGTH) -> str:
    """Truncate HTML text within ``max_length`` without splitting tags/entities or leaving tags open."""
    if len(text) <= max_length:
        return text
    suffix = "\n<i>…(truncated; split with split_telegram_message for full output)</i>"
    if max_length <= len(suffix):
        return suffix[:max_length]

    budget = max_length - len(suffix)
    # First try fitting whole lines (cleanest break, avoids cutting mid-line markup).
    lines = text.split("\n")
    kept_lines: list[str] = []
    stack: list[str] = []
    used = 0
    for line in lines:
        sep_len = 1 if kept_lines else 0
        line_stack = list(stack)
        for tok in _tokenize_html_segment(line):
            if tok.startswith("<"):
                _update_tag_stack(line_stack, tok)
        closing_len = len(_closing_tags(line_stack))
        if used + sep_len + len(line) + closing_len <= budget:
            kept_lines.append(line)
            used += sep_len + len(line)
            stack = line_stack
        else:
            break

    if kept_lines:
        return "\n".join(kept_lines) + _closing_tags(stack) + suffix

    # Single oversized line: walk indivisible HTML tokens/entities so no tag/entity is split.
    kept_tokens: list[str] = []
    stack = []
    used = 0
    for tok in _tokenize_html_segment(text):
        next_stack = list(stack)
        if tok.startswith("<"):
            _update_tag_stack(next_stack, tok)
        closing_len = len(_closing_tags(next_stack))
        if used + len(tok) + closing_len > budget:
            break
        kept_tokens.append(tok)
        used += len(tok)
        stack = next_stack
    return "".join(kept_tokens) + _closing_tags(stack) + suffix


def _fmt_hhmm_ist(value: Any) -> str:
    if value is None:
        return _UNAVAILABLE
    if isinstance(value, str) and value.strip():
        try:
            dt_ist = to_ist(parse_exchange_timestamp(value.strip()))
            return dt_ist.strftime("%H:%M IST")
        except Exception:
            return _UNAVAILABLE
    return _UNAVAILABLE


def format_charges_breakdown(
    breakdown: ChargesBreakdown,
    *,
    product_note: str | None = None,
) -> list[str]:
    """Format an itemised charges breakdown in Telegram HTML."""
    lines = [
        f"Gross P&amp;L: {_fmt_inr(round_inr(breakdown.gross_pnl))}",
        "<b>Charges:</b>",
        f"  Brokerage: {_fmt_inr(round_inr(breakdown.brokerage))}",
        f"  STT: {_fmt_inr(round_inr(breakdown.stt))}",
        f"  Transaction: {_fmt_inr(round_inr(breakdown.transaction_charges))}",
        f"  SEBI: {_fmt_inr(round_inr(breakdown.sebi_charges))}",
        f"  IPFT: {_fmt_inr(round_inr(breakdown.ipft_charges))}",
        f"  Stamp Duty: {_fmt_inr(round_inr(breakdown.stamp_duty))}",
        f"  GST (18%): {_fmt_inr(round_inr(breakdown.gst))}",
        f"  <b>Total Charges: {_fmt_inr(round_inr(breakdown.total_charges))}</b>",
        f"<b>Net Realized P&amp;L: {_fmt_inr(round_inr(breakdown.net_pnl))}</b>",
    ]
    if product_note:
        lines.append(f"<i>{_esc(product_note)}</i>")
    return lines


def format_intraday_alert(
    signal: Signal,
    *,
    charges_config: ChargesRates | None = None,
    min_net_profit: Decimal | float | int | str = Decimal("0"),
    entry_valid_minutes: int = 10,
) -> str:
    """Format an Intraday signal into a Telegram HTML alert."""
    meta = signal.metadata
    is_bullish = signal.direction == Direction.BULLISH
    icon = "🟢" if is_bullish else "🔴"
    label = "BULLISH SETUP" if is_bullish else "BEARISH SETUP"
    alert_time_raw = meta.get("alert_time")
    alert_time_str = _fmt_hhmm_ist(alert_time_raw) if alert_time_raw else to_ist(signal.timestamp).strftime("%H:%M IST")
    breakout_time_str = _fmt_hhmm_ist(meta.get("breakout_time"))
    timing_line = f"Alert Time: {_esc(alert_time_str)} | Breakout Time: {_esc(breakout_time_str)}"
    if alert_time_raw and isinstance(meta.get("breakout_time"), str):
        try:
            a_dt = to_ist(parse_exchange_timestamp(str(alert_time_raw).strip()))
            b_dt = to_ist(parse_exchange_timestamp(str(meta["breakout_time"]).strip()))
            lag_mins = int(round((a_dt - b_dt).total_seconds() / 60.0))
            if lag_mins >= 2:
                timing_line = (
                    f"Alert Time (score crossed): {_esc(alert_time_str)} | "
                    f"First Breakout: {_esc(breakout_time_str)} (+{lag_mins}m lag)"
                )
        except Exception:
            pass

    sector_conc = meta.get("sector_concentration")
    nifty_sector_name = meta.get("nifty_sector_name")
    if not nifty_sector_name and isinstance(sector_conc, dict) and sector_conc.get("sector"):
        nifty_sector_name = sector_conc.get("sector")
    sector_status = meta.get("sector_alignment")

    position_value: float | None = None
    if _is_finite(signal.entry_price) and _is_finite(signal.suggested_qty):
        position_value = float(signal.entry_price) * int(signal.suggested_qty)

    risk_amount: float | None = None
    if (
        _is_finite(signal.entry_price)
        and _is_finite(signal.stop_loss)
        and _is_finite(signal.suggested_qty)
    ):
        risk_amount = abs(float(signal.entry_price) - float(signal.stop_loss)) * int(signal.suggested_qty)

    # Read projected economics from metadata, or compute on the fly if missing (e.g., legacy signals).
    min_target_val = meta.get("min_target")
    proj_net_profit = meta.get("projected_net_profit_at_target")
    proj_target_charges = meta.get("projected_charges_at_target")
    proj_net_loss = meta.get("projected_net_loss_at_stop")

    if (
        _is_finite(signal.entry_price)
        and _is_finite(signal.suggested_qty)
        and int(signal.suggested_qty) > 0
        and (
            min_target_val is None
            or proj_net_profit is None
            or proj_target_charges is None
            or proj_net_loss is None
        )
    ):
        tick_raw = meta.get("tick_size")
        tick_size = float(tick_raw) if (_is_finite(tick_raw) and float(tick_raw) > 0) else 0.05
        if min_target_val is None:
            try:
                mt_res = calculate_min_target(
                    signal.direction,
                    signal.entry_price,
                    int(signal.suggested_qty),
                    tick_size=tick_size,
                    min_net_profit=min_net_profit,
                    rates=charges_config,
                )
                min_target_val = mt_res.min_target
            except Exception:
                min_target_val = None
        if (proj_net_profit is None or proj_target_charges is None) and _is_finite(signal.target_1):
            tgt_bd = calculate_equity_intraday_charges(
                signal.direction,
                signal.entry_price,
                float(signal.target_1),
                int(signal.suggested_qty),
                rates=charges_config,
            )
            proj_net_profit = round_inr(tgt_bd.net_pnl)
            proj_target_charges = round_inr(tgt_bd.total_charges)
        if proj_net_loss is None and _is_finite(signal.stop_loss):
            sl_bd = calculate_equity_intraday_charges(
                signal.direction,
                signal.entry_price,
                float(signal.stop_loss),
                int(signal.suggested_qty),
                rates=charges_config,
            )
            proj_net_loss = round_inr(-sl_bd.net_pnl)

    min_target_action = "SELL at or above" if is_bullish else "BUY BACK at or below"

    futures_oi = meta.get("futures_oi")
    futures_oi_change = meta.get("futures_oi_change")
    # Omit "Futures OI: N/A" when OI change is known (e.g., older signals or callers supplying only oi_change).
    show_futures_oi_line = _is_finite(futures_oi) or not _is_finite(futures_oi_change)

    dist_r_val = meta.get("distance_from_entry_r")
    dist_r_str = _fmt_signed_num(dist_r_val, 2, "R")

    valid_until_raw = meta.get("valid_until")
    valid_until_hhmm: str | None = None
    if isinstance(valid_until_raw, str) and valid_until_raw.strip():
        try:
            valid_until_hhmm = to_ist(parse_exchange_timestamp(valid_until_raw.strip())).strftime("%H:%M")
        except Exception:
            valid_until_hhmm = None
    if valid_until_hhmm is None:
        raw_mins = meta.get("entry_valid_minutes")
        mins = int(raw_mins) if (_is_finite(raw_mins) and int(raw_mins) > 0) else entry_valid_minutes
        base_dt = to_ist(signal.timestamp)
        if isinstance(alert_time_raw, str) and alert_time_raw.strip():
            try:
                base_dt = to_ist(parse_exchange_timestamp(alert_time_raw.strip()))
            except Exception:
                pass
        valid_until_hhmm = (base_dt + timedelta(minutes=mins)).strftime("%H:%M")

    lines = [
        f"{icon} <b>{label}: {_esc(signal.symbol)}</b> (Score: {_fmt_score(signal.score)})",
        timing_line,
        f"<b>Nifty Sector: {_esc(nifty_sector_name)} ({_esc(sector_status)})</b>",
        "",
        f"Current Price: {_fmt_inr(meta.get('current_price'))} ({dist_r_str} past breakout level)",
        f"<b>Entry Trigger: {_fmt_inr(signal.entry_price)}</b>",
        f"Valid until {_esc(valid_until_hhmm)}, cancel if stop price trades first",
        f"VWAP / ATP: {_fmt_inr(meta.get('atp'))}",
        f"<b>Stop-Loss: {_fmt_inr(signal.stop_loss)}</b>",
        f"<b>Minimum Target (no-loss after charges, projected): {_fmt_inr(min_target_val)}  [{min_target_action}]</b>",
        f"<b>Target (1:2): {_fmt_inr(signal.target_1)}</b>",
        f"<b>Net profit at Target (projected): {_fmt_inr(proj_net_profit)} (charges {_fmt_inr(proj_target_charges)})</b>",
        f"Net loss at Stop-Loss (projected): {_fmt_inr(proj_net_loss)} (including charges)",
        f"<b>RVOL: {_fmt_num(meta.get('rvol'), 2, 'x')}</b>",
    ]
    if show_futures_oi_line:
        lines.append(f"Futures OI: {_fmt_int(futures_oi)}")
    lines.extend(
        [
            f"OI Change: {_fmt_int(futures_oi_change)}",
            f"Kite MIS Quantity: {_fmt_int(signal.suggested_qty)}",
            f"Position Value: {_fmt_inr(position_value)}",
            f"Risk Amount: {_fmt_inr(risk_amount)}",
        ]
    )

    gates = meta.get("gates")
    if isinstance(gates, dict) and gates:
        passed_count = sum(
            1 for info in gates.values() if isinstance(info, dict) and info.get("passed") is True
        )
        failed_count = sum(
            1 for info in gates.values() if isinstance(info, dict) and info.get("passed") is False
        )
        na_count = sum(
            1 for info in gates.values() if not isinstance(info, dict) or info.get("passed") is None
        )
        enforced_gates = [
            info for info in gates.values() if isinstance(info, dict) and info.get("mode") == "enforce"
        ]
        if enforced_gates:
            enforced_passed = sum(1 for info in enforced_gates if info.get("passed") is True)
            suffix = f" ({enforced_passed}/{len(enforced_gates)} enforced passed)"
        else:
            suffix = " (informational)"
        lines.append("")
        lines.append(
            f"Checks: {passed_count} passed, {failed_count} failed, {na_count} N/A{suffix}"
        )

    if isinstance(sector_conc, dict) and sector_conc.get("warning") and sector_conc.get("message"):
        lines.extend(["", f"⚠️ {_esc(sector_conc['message'])}"])

    lines.extend(
        [
            "",
            "<i>Manual execution on Kite. Verify margin requirements on Kite. Charges exclude slippage. No order has been placed.</i>",
        ]
    )
    return _clamp_for_single_message("\n".join(lines))


def format_top_opportunities(report: dict[str, Any]) -> str:
    """Format up to 3 still-valid intraday signals ranked by projected net profit."""
    items = report.get("items") or []
    trading_day = report.get("trading_day")
    header = f"<b>TOP OPPORTUNITIES (projected)</b> — {_esc(trading_day)}"
    if not items:
        return _clamp_for_single_message(
            "\n".join(
                [
                    header,
                    "",
                    "No still-valid intraday opportunities right now.",
                    "",
                    "<i>Manual execution on Kite. Charges exclude slippage. No order has been placed.</i>",
                ]
            )
        )

    lines = [header, ""]
    for idx, item in enumerate(items, start=1):
        net_rr = item.get("net_rr")
        rr_str = f"1:{float(net_rr):.2f}" if _is_finite(net_rr) else _UNAVAILABLE
        price_note = " (alert price)" if item.get("price_source") == "alert" else ""
        gates_total = int(item.get("gates_total") or 0)
        gates_part = f" | Gates: {int(item.get('gates_passed') or 0)}/{gates_total}" if gates_total > 0 else ""
        lines.append(
            f"<b>{idx}. {_esc(item.get('symbol'))} ({_esc(item.get('direction'))})</b> | "
            f"Score: {_fmt_score(item.get('score'))}{gates_part} | RVOL: {_fmt_num(item.get('rvol'), 2, 'x')}"
        )
        lines.append(
            f"   Price: {_fmt_inr(item.get('current_price'))}{price_note} | "
            f"Entry: {_fmt_inr(item.get('entry_price'))} | "
            f"SL: {_fmt_inr(item.get('stop_loss'))} ({_fmt_num(item.get('stop_pct'), 2, '%')}) | "
            f"Target: {_fmt_inr(item.get('target_1'))} ({_fmt_num(item.get('target_distance_pct'), 2, '%')})"
        )
        lines.append(
            f"   Net profit at Target (projected): {_fmt_inr(item.get('net_profit_at_target'))} "
            f"(charges {_fmt_inr(item.get('target_charges'))})"
        )
        lines.append(
            f"   Net loss at Stop-Loss (projected): {_fmt_inr(item.get('net_loss_at_stop'))} (including charges) | "
            f"Net R:R: {rr_str}"
        )
        hist = item.get("historical_score_stats")
        if isinstance(hist, dict):
            lines.append(
                f"   History ({_esc(item.get('score_bucket'))}, n={_fmt_int(hist.get('sample_size'))} triggered): "
                f"Target-hit rate {_fmt_num(hist.get('target_hit_rate_pct'), 1, '%')} | "
                f"Avg net R {_fmt_signed_num(hist.get('avg_net_r'), 2, 'R')}"
            )
        lines.append("")

    lines.append(
        "<i>Sorted by |score|, gates passed, RVOL, relative strength (direction-aligned). "
        "Projected figures exclude slippage. Manual execution on Kite; no order has been placed.</i>"
    )
    return _clamp_for_single_message("\n".join(lines))


def format_swing_alert(signal: Signal) -> str:
    """Format a Swing trading watchlist signal into a Telegram HTML alert."""
    meta = signal.metadata
    is_bullish = signal.direction == Direction.BULLISH
    icon = "📈" if is_bullish else "📉"

    sector_conc = meta.get("sector_concentration")
    sector_name = (
        sector_conc.get("sector")
        if isinstance(sector_conc, dict) and sector_conc.get("sector")
        else None
    )

    entry_range = meta.get("entry_range")
    if isinstance(entry_range, dict) and _is_finite(entry_range.get("low")) and _is_finite(entry_range.get("high")):
        entry_zone_str = f"{_fmt_inr(entry_range['low'])} - {_fmt_inr(entry_range['high'])}"
    else:
        entry_zone_str = _UNAVAILABLE

    rs_nifty = _fmt_signed_num(meta.get("rs_vs_nifty20_pct"), 2, "%")
    rs_sector = _fmt_signed_num(meta.get("rs_vs_sector20_pct"), 2, "%")
    est_capital: float | None = None
    if _is_finite(signal.entry_price) and _is_finite(signal.suggested_qty):
        est_capital = float(signal.entry_price) * int(signal.suggested_qty)

    kite_action = "CNC Limit + GTT OCO" if is_bullish else "NRML Futures (Short) + Manual SL/Target"

    lines = [
        f"{icon} <b>SWING WATCHLIST: {_esc(signal.symbol)}</b> (Score: {_fmt_score(signal.score)})",
        "",
        f"Scan Date: {_esc(signal.trading_day.isoformat())}",
        f"Sector: {_esc(sector_name)}",
        f"Setup Type: {_esc(meta.get('setup_type'))}",
        f"Entry Zone: {entry_zone_str}",
        f"Stop-Loss: {_fmt_inr(signal.stop_loss)}",
        f"Target 1 (1:2): {_fmt_inr(signal.target_1)}",
        f"Target 2 (1:3): {_fmt_inr(signal.target_2)}",
        f"ATR14: {_fmt_num(meta.get('atr14'))}",
        f"RSI14: {_fmt_num(meta.get('rsi14'))}",
        f"Daily Volume: {_fmt_int(meta.get('daily_volume'))} (RVOL {_fmt_num(meta.get('daily_rvol'), 2, 'x')})",
        f"Relative Strength: Nifty {rs_nifty} | Sector {rs_sector}",
        f"Kite CNC Quantity: {_fmt_int(meta.get('suggested_cnc_qty')) if is_bullish else 'N/A (Short Futures)'}",
        f"Estimated Capital: {_fmt_inr(est_capital)}",
        f"Kite Action: {_esc(kite_action)}",
        "",
        "<i>Manual execution on Kite. Verify margin requirements on Kite. No order has been placed.</i>",
    ]
    return _clamp_for_single_message("\n".join(lines))


def _fmt_ist_timestamp(value: Any) -> str:
    if value is None:
        return _UNAVAILABLE
    if isinstance(value, str) and value.strip():
        try:
            dt_ist = to_ist(parse_exchange_timestamp(value.strip()))
            return dt_ist.strftime("%Y-%m-%d %H:%M:%S IST")
        except Exception:
            return value.strip()
    return _UNAVAILABLE


def format_fno_alert(signal: Signal) -> str:
    """Format an F&O strategy signal into a Telegram HTML alert (BUY legs first)."""
    meta = signal.metadata
    legs = meta.get("legs") if isinstance(meta.get("legs"), list) else []
    ordered_legs = sorted(
        legs,
        key=lambda l: (
            l.get("execution_order", 99),
            0 if str(l.get("side", "")).upper() == "BUY" else 1,
        ),
    )

    is_expiry_day = bool((meta.get("regime_reasons") or {}).get("is_expiry_day"))
    iv_line = (
        f"IV (0DTE ATM): {_fmt_num(meta.get('iv'), 2, '%')} (inflated near expiry vs VIX)"
        if is_expiry_day
        else f"IV: {_fmt_num(meta.get('iv'), 2, '%')}"
    )
    lines = [
        f"<b>F&amp;O MARKET REGIME:</b> {_esc(meta.get('regime'))}",
        f"Underlying: <b>{_esc(signal.symbol)}</b>",
        f"Spot: {_fmt_inr(signal.entry_price)}",
        f"Spot Timestamp (IST): {_esc(_fmt_ist_timestamp(meta.get('spot_timestamp')))}",
        f"Expiry: {_esc(meta.get('expiry'))}",
        f"PCR: {_fmt_num(meta.get('pcr'))}",
        f"India VIX: {_fmt_num((meta.get('regime_reasons') or {}).get('india_vix'))}",
        iv_line,
        f"IV Rank: {_fmt_num(meta.get('iv_rank'), 2, '%')}",
        f"Max Call OI Wall: {_fmt_num(meta.get('max_call_oi_strike'), 2)} (OI {_fmt_int(meta.get('max_call_oi'))})",
        f"Max Put OI Wall: {_fmt_num(meta.get('max_put_oi_strike'), 2)} (OI {_fmt_int(meta.get('max_put_oi'))})",
        "",
        "<b>STRATEGY:</b>",
        f"Strategy Name: {_esc(meta.get('strategy_name'))}",
        "",
        "<b>BASKET LEGS:</b>",
    ]

    if not ordered_legs:
        lines.append("No legs available.")
    else:
        for idx, leg in enumerate(ordered_legs, start=1):
            side = _esc(str(leg.get("side", "")).upper())
            opt_type = _esc(leg.get("option_type") or leg.get("instrument_type"))
            strike_str = _fmt_num(leg.get("strike_price"), 2)
            lines.append(
                f"{idx}. <b>{side}</b> {_esc(leg.get('trading_symbol'))} | "
                f"Exp {_esc(leg.get('expiry'))} | Strike {strike_str} {opt_type} | "
                f"Lot {_fmt_int(leg.get('lot_size'))} | Qty {_fmt_int(leg.get('quantity'))} | "
                f"Bid {_fmt_num(leg.get('bid_price'))} / Ask {_fmt_num(leg.get('ask_price'))} | "
                f"Delta {_fmt_signed_num(leg.get('delta'), 2)}"
            )

    summary_lines = [
        "",
        f"Maximum Risk: {_fmt_inr(meta.get('max_loss_per_lot'))} / lot",
        f"Suggested Lots: {_fmt_int(meta.get('suggested_lots'))}",
    ]
    if _is_finite(meta.get("total_max_loss")):
        summary_lines.append(f"Total Max Risk: {_fmt_inr(meta.get('total_max_loss'))}")
    if _is_finite(meta.get("max_profit_per_lot")):
        credit_pct = _fmt_num(meta.get("credit_to_width_pct"), 1, "%")
        summary_lines.append(
            f"Max Profit (Credit): {_fmt_inr(meta.get('max_profit_per_lot'))} / lot "
            f"(credit/width {credit_pct})"
        )
    if _is_finite(meta.get("breakeven_low")) and _is_finite(meta.get("breakeven_high")):
        summary_lines.append(
            f"Breakevens: {_fmt_num(meta.get('breakeven_low'), 2)} – {_fmt_num(meta.get('breakeven_high'), 2)}"
        )
    if isinstance(meta.get("management_rule"), str) and meta["management_rule"].strip():
        summary_lines.append(f"Risk Rule: {_esc(meta['management_rule'])}")
    summary_lines.extend(
        [
            "Kite Product: NRML",
            "Kite Basket Instructions: Place all BUY hedge legs first, confirm fills, then execute SELL legs.",
            "",
            "• Manual execution on Kite.",
            "• Verify margin requirements on Kite.",
            "• No order has been placed.",
        ]
    )
    lines.extend(summary_lines)
    return "\n".join(lines)


def format_squareoff_reminder(trades: list[ActiveTrade]) -> str:
    """Format an end-of-day manual square-off reminder for open trades."""
    if not trades:
        return "<b>SQUARE-OFF REMINDER</b>\nNo open intraday positions to square off."

    lines = ["⏰ <b>SQUARE-OFF REMINDER</b>", ""]
    for trade in trades:
        lines.append(
            f"• <b>{_esc(trade.symbol)}</b> ({_esc(trade.section.value)} / {_esc(trade.product)}) | "
            f"Qty {_fmt_int(trade.quantity)} | Entry {_fmt_inr(trade.entry_price)} | "
            f"Live P&amp;L {_fmt_inr(trade.live_pnl)}"
        )
    lines.extend(["", "<i>Close MIS positions manually on Kite. No order has been placed.</i>"])
    return _clamp_for_single_message("\n".join(lines))


def _fmt_stats_block(title: str, stats: dict[str, Any]) -> list[str]:
    overall = stats.get("overall") if isinstance(stats.get("overall"), dict) else {}
    wr_str = _fmt_num(overall.get("win_rate_pct"), 1, "%")
    avg_r_str = _fmt_signed_num(overall.get("avg_r"), 2, "R")
    tot_r_str = _fmt_signed_num(overall.get("total_net_r"), 2, "R")
    lines = [
        f"<b>{_esc(title)}</b>",
        (
            f"Signals: {_fmt_int(overall.get('signals'))} | "
            f"Triggered: {_fmt_int(overall.get('triggered'))} | "
            f"Not Triggered: {_fmt_int(overall.get('not_triggered'))}"
        ),
        (
            f"Win Rate: {wr_str} | Avg R: {avg_r_str} | "
            f"Total Net R: {tot_r_str} | Net P&amp;L: {_fmt_inr(overall.get('total_net_pnl_inr'))}"
        ),
    ]
    by_score = stats.get("by_score") if isinstance(stats.get("by_score"), dict) else {}
    if by_score:
        lines.append("By Score:")
        for key, bucket in by_score.items():
            lines.append(
                f"  {_esc(key)}: sig={_fmt_int(bucket.get('signals'))} "
                f"trig={_fmt_int(bucket.get('triggered'))} "
                f"WR={_fmt_num(bucket.get('win_rate_pct'), 1, '%')} "
                f"avgR={_fmt_signed_num(bucket.get('avg_r'), 2, 'R')} "
                f"netR={_fmt_signed_num(bucket.get('total_net_r'), 2, 'R')}"
            )
    by_time = stats.get("by_time_bucket") if isinstance(stats.get("by_time_bucket"), dict) else {}
    if by_time:
        lines.append("By 15m Time:")
        for key, bucket in by_time.items():
            lines.append(
                f"  {_esc(key)}: sig={_fmt_int(bucket.get('signals'))} "
                f"trig={_fmt_int(bucket.get('triggered'))} "
                f"WR={_fmt_num(bucket.get('win_rate_pct'), 1, '%')} "
                f"avgR={_fmt_signed_num(bucket.get('avg_r'), 2, 'R')} "
                f"netR={_fmt_signed_num(bucket.get('total_net_r'), 2, 'R')}"
            )
    return lines


def format_daily_summary(summary: dict[str, Any]) -> str:
    """Format end-of-day scanner summary statistics including daily and 30-day splits."""
    banned = summary.get("banned_symbols")
    banned_str = ", ".join(_esc(s) for s in banned) if isinstance(banned, list) and banned else "None"
    lines = [
        f"<b>DAILY SUMMARY ({_esc(summary.get('trading_day'))})</b>",
        "",
        f"Intraday Signals: {_fmt_int(summary.get('intraday_count'))}",
        f"Swing Signals: {_fmt_int(summary.get('swing_count'))}",
        f"F&amp;O Signals: {_fmt_int(summary.get('fno_count'))}",
        f"Realized P&amp;L: {_fmt_inr(summary.get('realized_pnl'))}",
        f"Unrealized P&amp;L: {_fmt_inr(summary.get('unrealized_pnl'))}",
        f"Total P&amp;L: {_fmt_inr(summary.get('total_pnl'))}",
        f"Daily Loss Locked: {_esc(summary.get('daily_loss_locked'))}",
        f"F&amp;O Banned Symbols: {banned_str}",
    ]
    missing_data = summary.get("missing_data_count")
    if _is_finite(missing_data) and int(missing_data) > 0:
        lines.append(f"⚠️ Grading Missing Data: {_fmt_int(missing_data)}")
    not_sent = summary.get("not_sent_count")
    if _is_finite(not_sent) and int(not_sent) > 0:
        lines.append(f"Intraday Not Sent (excluded): {_fmt_int(not_sent)}")
    daily_stats = summary.get("daily_stats")
    if isinstance(daily_stats, dict):
        lines.extend(["", *_fmt_stats_block("Today Intraday Stats (net of costs)", daily_stats)])
    rolling_stats = summary.get("rolling_30d_stats")
    if isinstance(rolling_stats, dict):
        lines.extend(["", *_fmt_stats_block("Last 30 Days Intraday Stats (net of costs)", rolling_stats)])
    lines.extend(["", "<i>Manual execution on Kite. No order has been placed.</i>"])
    return "\n".join(lines)


def format_status(status: dict[str, Any]) -> str:
    """Format live runtime health and scanner status (never displays secrets)."""
    stream_disabled = status.get("stream_needed") is False and status.get("connected") is not True
    ban_disabled = status.get("ban_list_needed") is False
    lines = [
        "<b>SCANNER STATUS</b>",
        "",
        f"Feed Connected: {'disabled' if stream_disabled else _esc(status.get('connected'))}",
        f"Feed Age: {'disabled' if stream_disabled else _fmt_num(status.get('feed_age_seconds'), 1, 's')}",
        f"Intraday Safe: {'disabled' if stream_disabled else _esc(status.get('intraday_safe'))}",
        f"Subscribed Instruments: {'disabled' if stream_disabled else _fmt_int(status.get('subscribed_count'))}",
        f"Open Trades: {_fmt_int(status.get('open_trades_count'))}",
        f"Mute All: {_esc(status.get('mute_all'))}",
        f"Daily Loss Locked: {_esc(status.get('daily_loss_locked'))}",
        f"Token Expiry Warning: {_esc(status.get('token_expiry_warning'))}",
        (
            "F&amp;O Ban List: disabled"
            if ban_disabled
            else (
                f"F&amp;O Ban List: {_esc(status.get('ban_list_status'))} ({_fmt_int(status.get('ban_list_count'))})"
                if status.get("ban_list_status") is not None
                else "F&amp;O Ban List: N/A"
            )
        ),
    ]
    sections = status.get("sections")
    if isinstance(sections, dict) and sections:
        expiry_shadow = bool(status.get("expiry_shadow"))
        parts: list[str] = []
        for name, label in (
            ("intraday", "INTRADAY"),
            ("fno", "FNO"),
            ("option_chain", "OPTION_CHAIN"),
            ("swing", "SWING"),
            ("expiry", "EXPIRY"),
            ("preopen", "PREOPEN"),
        ):
            enabled = bool(sections.get(name))
            state_str = "ON (shadow)" if (name == "expiry" and enabled and expiry_shadow) else ("ON" if enabled else "OFF")
            parts.append(f"{label}={state_str}")
        lines.append(f"Sections: {', '.join(parts)}")
    return _clamp_for_single_message("\n".join(lines))


def format_positions(trades: list[ActiveTrade]) -> str:
    """Format currently open tracked positions and aggregate live P&L."""
    if not trades:
        return "<b>OPEN POSITIONS</b>\nNo open positions."

    total_pnl = sum(float(t.live_pnl) for t in trades if _is_finite(t.live_pnl))
    lines = ["<b>OPEN POSITIONS</b>", ""]
    for trade in trades:
        lines.append(
            f"• <b>{_esc(trade.symbol)}</b> ({_esc(trade.section.value)} {_esc(trade.direction.value)} / {_esc(trade.product)}) | "
            f"Qty {_fmt_int(trade.quantity)} | Entry {_fmt_inr(trade.entry_price)} | "
            f"SL {_fmt_inr(trade.stop_loss)} | T1 {_fmt_inr(trade.target_1)} | "
            f"P&amp;L {_fmt_inr(trade.live_pnl)} | Trail: {_esc(trade.trail_state)}"
        )
    lines.extend(["", f"<b>Total Open P&amp;L:</b> {_fmt_inr(total_pnl)}"])
    return _clamp_for_single_message("\n".join(lines))
