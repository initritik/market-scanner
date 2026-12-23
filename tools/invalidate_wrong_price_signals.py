"""Identify (and optionally invalidate) signals stored with paise-scaled tick_size prices.

Dry run by default: prints affected signals and any OPEN trades referencing a
wrong stop-loss without modifying the database. Pass ``--apply`` to mark
flagged signals as ``INVALIDATED`` so SignalGrader skips them. Never modifies
``active_trades`` or ``instruments``.
"""

from __future__ import annotations

import argparse
import json
import math
import sqlite3
import sys
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any

_IST = timezone(timedelta(hours=5, minutes=30), name="Asia/Kolkata")
_PROJECT_ROOT = Path(__file__).resolve().parent.parent
_DEFAULT_DB_PATH = _PROJECT_ROOT / "storage" / "scanner.db"
_SKIP_STATUSES = frozenset({"INVALIDATED", "GAP_INVALIDATED"})
_COMMON_PAISE_TICKS: tuple[float, ...] = (100.0, 50.0, 20.0, 10.0, 5.0, 1.0)
_EPS = 1e-6


def _positive_float(value: Any) -> float | None:
    if value is None or isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    numeric = float(value)
    return numeric if math.isfinite(numeric) and numeric > 0 else None


def _is_multiple(value: float, step: float) -> bool:
    d_val = Decimal(str(value))
    d_step = Decimal(str(step))
    if d_step <= 0:
        return False
    rem = abs(d_val % d_step)
    return rem < Decimal("0.0001") or (d_step - rem) < Decimal("0.0001")


def _candidate_ticks(inst_tick: float | None) -> tuple[tuple[float, ...], float, bool]:
    """Return ``(candidate_wrong_ticks_desc, expected_rupee_tick, inst_tick_is_wrong)``."""
    if inst_tick is not None and inst_tick >= 1.0:
        return (inst_tick,), inst_tick / 100.0, True

    candidates: set[float] = set(_COMMON_PAISE_TICKS)
    if inst_tick is not None:
        scaled = float(Decimal(str(inst_tick)) * Decimal("100"))
        if scaled >= 1.0:
            candidates.add(scaled)
        return tuple(sorted(candidates, reverse=True)), inst_tick, False

    return tuple(sorted(candidates, reverse=True)), 0.05, False


def _load_metadata(raw: str | None) -> dict[str, Any]:
    if not raw:
        return {}
    try:
        parsed = json.loads(raw)
    except json.JSONDecodeError:
        return {}
    return parsed if isinstance(parsed, dict) else {}


def detect_wrong_price_reason(
    signal_row: dict[str, Any],
    inst_tick: float | None,
) -> str | None:
    """Return a human-readable reason if a signal looks rounded with paise-scaled tick_size."""
    section = str(signal_row.get("section") or "").upper()
    if section not in ("INTRADAY", "SWING"):
        return None

    entry = _positive_float(signal_row.get("entry_price"))
    stop = _positive_float(signal_row.get("stop_loss"))
    if entry is None or stop is None:
        return None

    direction = str(signal_row.get("direction") or "").upper()
    if direction not in ("BULLISH", "BEARISH"):
        return None

    meta = _load_metadata(signal_row.get("metadata_json"))
    wrong_ticks, expected_tick, inst_is_wrong = _candidate_ticks(inst_tick)
    # Without an instrument tick, avoid flagging Rs 0.50 high-price ticks as wrong Rs 1.0 steps.
    min_gap_above_expected = (2.0 * expected_tick) if inst_tick is not None else 1.0

    if section == "INTRADAY":
        orh = _positive_float(meta.get("orh"))
        orl = _positive_float(meta.get("orl"))
        pdh = _positive_float(meta.get("pdh"))
        pdl = _positive_float(meta.get("pdl"))

        diff: float | None = None
        if direction == "BULLISH" and orh is not None and pdh is not None:
            diff = entry - max(orh, pdh)
        elif direction == "BEARISH" and orl is not None and pdl is not None:
            diff = min(orl, pdl) - entry

        for wrong_t in wrong_ticks:
            if not (_is_multiple(entry, wrong_t) and _is_multiple(stop, wrong_t)):
                continue
            if diff is not None:
                if (wrong_t - _EPS) <= diff < (2.0 * wrong_t + _EPS) and diff > (min_gap_above_expected + _EPS):
                    return (
                        f"entry gap {diff:.2f} matches paise tick {wrong_t:g} "
                        f"(expected rupee tick ~{expected_tick:g})"
                    )
            elif inst_is_wrong:
                return f"instruments.tick_size={inst_tick:g} (paise) and levels are multiples of {wrong_t:g}"
        return None

    # SWING signal checks
    atr14 = _positive_float(meta.get("atr14"))
    atr_mult = _positive_float(meta.get("atr_multiplier"))
    entry_range = meta.get("entry_range") if isinstance(meta.get("entry_range"), dict) else None
    range_low = _positive_float(entry_range.get("low")) if entry_range else None
    range_high = _positive_float(entry_range.get("high")) if entry_range else None

    for wrong_t in wrong_ticks:
        if not (_is_multiple(entry, wrong_t) and _is_multiple(stop, wrong_t)):
            continue
        if range_low is not None and not _is_multiple(range_low, wrong_t):
            continue
        if range_high is not None and not _is_multiple(range_high, wrong_t):
            continue

        if atr14 is not None and atr_mult is not None:
            excess = (entry - stop - atr_mult * atr14) if direction == "BULLISH" else (stop - entry - atr_mult * atr14)
            if -_EPS <= excess < (wrong_t + _EPS) and excess > (expected_tick + 1e-4):
                return (
                    f"stop rounding excess {excess:.2f} matches paise tick {wrong_t:g} "
                    f"(expected rupee tick ~{expected_tick:g})"
                )
        if inst_is_wrong:
            return f"instruments.tick_size={inst_tick:g} (paise) and levels are multiples of {wrong_t:g}"

    return None


def scan_and_invalidate(db_path: Path, *, apply: bool = False) -> dict[str, Any]:
    """Scan ``db_path`` for wrong-price signals and mark them INVALIDATED when ``apply=True``."""
    resolved = Path(db_path)
    if not resolved.is_file():
        raise FileNotFoundError(f"Database file not found: {resolved}")

    conn = sqlite3.connect(str(resolved))
    conn.row_factory = sqlite3.Row
    try:
        inst_ticks: dict[str, float | None] = {}
        for row in conn.execute("SELECT instrument_key, tick_size FROM instruments"):
            inst_ticks[str(row["instrument_key"])] = _positive_float(row["tick_size"])

        signal_rows = [
            dict(row)
            for row in conn.execute(
                """
                SELECT id, trading_day, timestamp, section, symbol, instrument_key,
                       direction, entry_price, stop_loss, target_1, target_2,
                       suggested_qty, metadata_json, status, graded_outcome
                FROM signals_log
                WHERE section IN ('INTRADAY', 'SWING')
                ORDER BY trading_day ASC, timestamp ASC, rowid ASC
                """
            )
        ]

        flagged: list[dict[str, Any]] = []
        flagged_by_id: dict[str, dict[str, Any]] = {}
        for sig in signal_rows:
            reason = detect_wrong_price_reason(sig, inst_ticks.get(str(sig["instrument_key"])))
            if reason is None:
                continue
            item = {**sig, "reason": reason}
            flagged.append(item)
            flagged_by_id[str(sig["id"])] = item

        open_trades_affected: list[dict[str, Any]] = []
        for row in conn.execute(
            """
            SELECT id, signal_id, section, symbol, direction, product,
                   entry_price, quantity, stop_loss, target_1, status
            FROM active_trades
            WHERE status = 'OPEN'
            ORDER BY taken_at ASC, rowid ASC
            """
        ):
            trade = dict(row)
            sig_id = trade.get("signal_id")
            if sig_id is None or str(sig_id) not in flagged_by_id:
                continue
            linked_sig = flagged_by_id[str(sig_id)]
            trade_sl = _positive_float(trade.get("stop_loss"))
            sig_sl = _positive_float(linked_sig.get("stop_loss"))
            uses_wrong_stop = (
                trade_sl is not None and sig_sl is not None and abs(trade_sl - sig_sl) < 1e-4
            )
            open_trades_affected.append(
                {
                    **trade,
                    "signal_stop_loss": sig_sl,
                    "uses_wrong_stop": uses_wrong_stop,
                    "signal_reason": linked_sig["reason"],
                }
            )

        to_invalidate = [s for s in flagged if str(s["status"]) not in _SKIP_STATUSES]
        invalidated_count = 0
        if apply and to_invalidate:
            now_iso = datetime.now(tz=_IST).isoformat()
            with conn:
                for sig in to_invalidate:
                    meta = _load_metadata(sig.get("metadata_json"))
                    meta["invalidation"] = {
                        "reason": "wrong_tick_size_paise_bug",
                        "detail": sig["reason"],
                        "previous_status": str(sig["status"]),
                        "invalidated_at": now_iso,
                    }
                    cursor = conn.execute(
                        """
                        UPDATE signals_log
                        SET status = 'INVALIDATED', metadata_json = ?
                        WHERE id = ? AND status NOT IN ('INVALIDATED', 'GAP_INVALIDATED')
                        """,
                        (json.dumps(meta, allow_nan=False), sig["id"]),
                    )
                    invalidated_count += cursor.rowcount

        already_invalidated = len(flagged) - len(to_invalidate)
        already_graded = sum(1 for s in flagged if s.get("graded_outcome") is not None)
        return {
            "db_path": str(resolved),
            "apply": apply,
            "flagged_signals": flagged,
            "to_invalidate_count": len(to_invalidate),
            "invalidated_count": invalidated_count,
            "already_invalidated_count": already_invalidated,
            "already_graded_count": already_graded,
            "open_trades_affected": open_trades_affected,
        }
    finally:
        conn.close()


def format_report(report: dict[str, Any]) -> str:
    """Format scan/invalidation results cleanly for stdout."""
    mode = "APPLY" if report["apply"] else "DRY RUN (no changes written)"
    lines = [
        f"Mode: {mode}",
        f"Database: {report['db_path']}",
        f"Wrong-price signals found: {len(report['flagged_signals'])}",
    ]
    for sig in report["flagged_signals"]:
        graded = sig["graded_outcome"] or "UNGRADED"
        tag = " [already skipped]" if str(sig["status"]) in _SKIP_STATUSES else ""
        lines.append(
            f"  - {sig['id']} | {sig['trading_day']} {sig['section']} {sig['symbol']} {sig['direction']} | "
            f"entry={sig['entry_price']} stop={sig['stop_loss']} t1={sig['target_1']} | "
            f"status={sig['status']}{tag} graded={graded} | {sig['reason']}"
        )

    if report["already_graded_count"]:
        lines.append(
            f"Note: {report['already_graded_count']} flagged signal(s) already had a graded_outcome "
            "(preserved; status marked INVALIDATED on --apply)."
        )

    if report["apply"]:
        lines.append(
            f"Marked INVALIDATED: {report['invalidated_count']} "
            f"(already skipped: {report['already_invalidated_count']})."
        )
    else:
        lines.append(
            f"Would mark INVALIDATED: {report['to_invalidate_count']} "
            f"(already skipped: {report['already_invalidated_count']}). Re-run with --apply to update."
        )

    trades = report["open_trades_affected"]
    lines.append(f"Open trades linked to wrong-price signals (untouched): {len(trades)}")
    for trade in trades:
        stop_note = (
            f"USES WRONG STOP ({trade['stop_loss']})"
            if trade["uses_wrong_stop"]
            else f"trade stop={trade['stop_loss']} differs from signal stop={trade['signal_stop_loss']}"
        )
        lines.append(
            f"  - {trade['id']} | signal={trade['signal_id']} | {trade['section']} {trade['symbol']} "
            f"{trade['direction']} {trade['product']} qty={trade['quantity']} entry={trade['entry_price']} | "
            f"{stop_note}"
        )

    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="List (and with --apply mark INVALIDATED) signals saved with paise-scaled tick_size prices."
    )
    parser.add_argument(
        "--db",
        type=Path,
        default=_DEFAULT_DB_PATH,
        help="Path to SQLite database (default: storage/scanner.db).",
    )
    parser.add_argument(
        "--apply",
        action="store_true",
        help="Mark flagged signals as INVALIDATED so they are not graded. Never modifies trades.",
    )
    args = parser.parse_args(argv)

    try:
        report = scan_and_invalidate(args.db, apply=args.apply)
    except FileNotFoundError as exc:
        print(str(exc), file=sys.stderr)
        return 1

    print(format_report(report))
    return 0


if __name__ == "__main__":
    sys.exit(main())
