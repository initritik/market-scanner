"""HTML-escaped Telegram formatter for the consolidated 09:10 IST pre-open digest."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import date, datetime

from alerts.formatter import _esc, _fmt_inr, _fmt_int, _fmt_num
from common.clock import to_ist
from common.models import Direction
from scanners.preopen.models import PreopenCandidate


def _fmt_pct(value: float | None, *, signed: bool = False) -> str:
    if value is None:
        return "N/A"
    return f"{value:+.2f}%" if signed else f"{value:.2f}%"


def format_preopen_digest(
    *,
    trading_day: date,
    candidates: Sequence[PreopenCandidate],
    sent_at: datetime,
    universe_scanned: int,
    eligible_count: int,
    max_alerts: int = 8,
    min_confidence: float = 0.80,
    require_calibration: bool = True,
    calibration_loaded: bool = False,
) -> str:
    """Format the 09:10 IST Top-K consolidated pre-open digest (chunked later if > 4096 chars)."""
    sent_hhmm = to_ist(sent_at).strftime("%H:%M IST")
    threshold_pct = int(round(min_confidence * 100))
    lines = [
        f"<b>PRE-OPEN TOP ALERTS ({trading_day.isoformat()} | {sent_hhmm})</b>",
        f"Universe: {universe_scanned} scanned | {eligible_count} evaluated | Selected: {len(candidates)}/{max_alerts}",
    ]

    if not candidates:
        lines.append("")
        if require_calibration and not calibration_loaded:
            lines.append(
                f"0/{max_alerts} setups recommended: no out-of-sample calibration file loaded to verify "
                f"&gt;={threshold_pct}% directional accuracy (15:15 close vs 09:15 open). "
                "Run <code>tools/preopen_bootstrap.py</code> and <code>tools/preopen_backtest.py</code>, "
                "or set <code>PREOPEN_REQUIRE_CALIBRATION=false</code> to inspect uncalibrated setups manually."
            )
        elif require_calibration:
            lines.append(
                f"0/{max_alerts} setups met the verified &gt;={threshold_pct}% directional accuracy lower bound "
                "(Wilson 95% CI, N&gt;=100 out-of-sample). No alerts sent."
            )
        else:
            lines.append(f"0/{max_alerts} setups passed the pre-open rules and tradability checks today.")
        lines.append("")
        lines.append("<i>Pre-market scan only (continuous trading opens at 09:15 IST). No order has been placed.</i>")
        return "\n".join(lines)

    for idx, cand in enumerate(candidates, start=1):
        f = cand.features
        is_bull = cand.direction == Direction.BULLISH
        emoji = "🟢" if is_bull else "🔴"
        bucket_lbl = "F&amp;O" if cand.universe_bucket == "fno_eligible" else "Cash"
        sec_lbl = _esc(cand.sector or "N/A")

        if cand.is_calibrated and cand.calibration is not None:
            cal = cand.calibration
            conf_line = (
                f"OOS Dir Acc (15:15 vs 09:15): <b>{cal.hit_rate * 100:.1f}%</b> "
                f"(95% CI [{cal.ci_low * 100:.1f}%, {cal.ci_high * 100:.1f}%], N={cal.total})"
            )
        else:
            conf_line = (
                f"<b>UNCALIBRATED</b> (manual check — NOT {threshold_pct}% verified) | "
                f"Rules: {cand.rules_passed}/{cand.rules_applicable}"
            )

        stop_pct = (
            abs(cand.entry_price - cand.stop_loss) / cand.entry_price * 100.0
            if (cand.entry_price and cand.stop_loss)
            else None
        )
        tgt_pct = (
            abs(cand.target_1 - cand.entry_price) / cand.entry_price * 100.0
            if (cand.entry_price and cand.target_1)
            else None
        )
        po_vol_pct = (
            float(f["preopen_vol_ratio"]) * 100.0
            if f.get("preopen_vol_ratio") is not None
            else None
        )
        headroom_pct = f.get("uc_headroom_pct") if is_bull else f.get("lc_headroom_pct")
        turnover_cr = (
            float(f["median_turnover_20d"]) / 1e7
            if f.get("median_turnover_20d") is not None
            else None
        )
        trend_ok = cand.rule_checks.get("DAILY_TREND", {}).get("passed")
        trend_txt = "ALIGNED" if trend_ok is True else ("MIXED" if trend_ok is False else "N/A")
        rs5 = f.get("rs_5d_vs_nifty")
        rs20 = f.get("rs_20d_vs_nifty")
        imb = f.get("imbalance_ratio")
        imb_txt = f"{imb:+.2f}" if isinstance(imb, (int, float)) else "N/A"
        oi_line = ""
        if cand.universe_bucket == "fno_eligible":
            oi_val = f.get("futures_oi_buildup")
            oi_txt = "LONG BUILD" if oi_val == 1 else ("SHORT BUILD" if oi_val == -1 else "FLAT/N/A")
            oi_line = f" | F&amp;O OI: {oi_txt}"

        lines.extend(
            [
                "",
                f"<b>{idx}. {emoji} {cand.direction.value}: {_esc(cand.symbol)}</b> ({bucket_lbl} | {sec_lbl})",
                conf_line,
                f"Entry (IEP ref): <b>{_fmt_inr(cand.entry_price)}</b> | SL: <b>{_fmt_inr(cand.stop_loss)}</b> ({_fmt_pct(stop_pct)}) | Target (1:2): <b>{_fmt_inr(cand.target_1)}</b> ({_fmt_pct(tgt_pct)})",
                f"Net P&amp;L (proj): Target {_fmt_inr(cand.projected_net_profit)} (chg {_fmt_inr(cand.projected_charges_target)}) | SL -{_fmt_inr(cand.projected_net_loss)}",
                f"MIS Qty: {_fmt_int(cand.suggested_qty)} | Pos Val: {_fmt_inr(cand.position_value)} | Risk: {_fmt_inr(cand.risk_amount)}",
                f"Gap: {_fmt_pct(f.get('gap_pct'), signed=True)} ({_fmt_num(f.get('gap_atr'), 2)} ATR) | RVOL (prev day): <b>{_fmt_num(f.get('prev_rvol'), 2, 'x')}</b> | Pre-open Vol: {_fmt_pct(po_vol_pct)} of 20D avg",
                f"Imbalance: {imb_txt} | Trend: {trend_txt} | RS 5D/20D: {_fmt_pct(rs5, signed=True)} / {_fmt_pct(rs20, signed=True)}",
                f"Circuit Room: {_fmt_pct(headroom_pct)} | 20D Turnover: ₹{_fmt_num(turnover_cr, 1)} Cr{oi_line}",
            ]
        )

    lines.extend(
        [
            "",
            "<i>Pre-market setup only (continuous trading opens at 09:15 IST). Manual execution on Kite. Verify margins and 09:15 open/spread before entering. Charges exclude slippage. No order has been placed.</i>",
        ]
    )
    return "\n".join(lines)
