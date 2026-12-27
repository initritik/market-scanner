"""Grade all logged intraday_candidates using the exact live grading function and compare passed vs failed per gate.

Run via:
    .venv\\Scripts\\python.exe tools\\candidate_report.py --db storage\\scanner.db
"""

from __future__ import annotations

import argparse
import asyncio
import sys
from collections.abc import Mapping, Sequence
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from common.clock import current_trading_date, to_ist
from common.errors import DataValidationError, UpstoxAPIError
from common.models import Candle, Direction, Section, Signal
from common.rate_limiter import AsyncRateLimiter
from config import Settings, load_settings
from jobs.grading import (
    MIN_SIGNIFICANT_SAMPLE,
    build_performance_stats,
    grade_intraday_signal_bars,
)
from jobs.premarket import _MAX_1M_HISTORY_RANGE_DAYS
from risk.charges import charges_rates_from_settings
from storage.db import Database
from storage.repositories import ScannerRepository
from upstox.candles import get_current_day_candles, get_intraday_candles
from upstox.rest_client import UpstoxRestClient

_CORE_SETUP_GATES: tuple[str, ...] = (
    "SCORE_THRESHOLD",
    "ORB_BREAKOUT",
    "FRESH_BREAKOUT",
    "MIN_STOP_PCT",
    "CHASE_LIMIT",
)


def _passes_all_core_gates(cand: Mapping[str, Any]) -> bool:
    gates = cand.get("gates")
    if not isinstance(gates, Mapping):
        return False
    for gate_key in _CORE_SETUP_GATES:
        entry = gates.get(gate_key)
        if not isinstance(entry, Mapping) or entry.get("passed") is not True:
            return False
    return True


def _select_one_row_per_setup(candidates: Sequence[Mapping[str, Any]]) -> list[Mapping[str, Any]]:
    """Group by (trading_day, symbol, direction) and pick one row per setup.

    Picks the first row where all 5 core gates pass; if none do, picks the first row.
    """
    groups: dict[tuple[date, str, str], list[Mapping[str, Any]]] = {}
    for cand in candidates:
        direction = cand["direction"] if isinstance(cand["direction"], Direction) else Direction(str(cand["direction"]))
        key = (cand["trading_day"], str(cand["symbol"]).strip().upper(), direction.value)
        groups.setdefault(key, []).append(cand)

    selected: list[Mapping[str, Any]] = []
    for key in sorted(groups):
        rows = sorted(
            groups[key],
            key=lambda c: (to_ist(c["timestamp"]), str(c.get("id") or "")),
        )
        chosen = next((row for row in rows if _passes_all_core_gates(row)), rows[0])
        selected.append(chosen)
    return selected


def _candidate_to_signal(cand: Mapping[str, Any], *, alert_delay_seconds: float) -> Signal | None:
    entry = cand.get("entry_price")
    stop = cand.get("stop_loss")
    target = cand.get("target_1")
    if entry is None or stop is None or target is None:
        return None
    if entry <= 0 or stop <= 0 or target <= 0:
        return None
    ts = to_ist(cand["timestamp"])
    sent_at = ts + timedelta(seconds=max(0.0, alert_delay_seconds))
    direction = cand["direction"] if isinstance(cand["direction"], Direction) else Direction(str(cand["direction"]))
    metadata: dict[str, Any] = {
        "nifty_sector_name": cand.get("sector"),
        "trigger_level": cand.get("trigger_level"),
        "skip_reason": cand.get("skip_reason"),
        "alerted": bool(cand.get("alerted")),
    }
    return Signal(
        id=str(cand["id"]),
        timestamp=ts,
        trading_day=cand["trading_day"],
        section=Section.INTRADAY,
        symbol=str(cand["symbol"]),
        instrument_key=str(cand["instrument_key"]),
        direction=direction,
        timeframe="1m",
        score=cand["score"],
        entry_price=float(entry),
        stop_loss=float(stop),
        target_1=float(target),
        suggested_qty=max(0, int(cand.get("suggested_qty") or 0)),
        metadata=metadata,
        alert_sent_at=sent_at,
    )


def evaluate_candidates_report(
    *,
    settings: Settings,
    candidates: Sequence[Mapping[str, Any]],
    intraday_1m_by_key: Mapping[str, Sequence[Candle]],
    alert_delay_seconds: float = 3.0,
) -> dict[str, Any]:
    """Deduplicate to one setup per (trading_day, symbol, direction), grade with ``grade_intraday_signal_bars``, and compare net R per gate."""
    raw_row_count = len(candidates)
    setups = _select_one_row_per_setup(candidates)
    charges_rates = charges_rates_from_settings(settings)
    graded_entries: list[tuple[Mapping[str, Any], Signal]] = []
    skipped_invalid = 0
    missing_data = 0

    for cand in setups:
        sig = _candidate_to_signal(cand, alert_delay_seconds=alert_delay_seconds)
        if sig is None:
            skipped_invalid += 1
            continue
        raw_bars = intraday_1m_by_key.get(sig.instrument_key, ())
        res = grade_intraday_signal_bars(sig, raw_bars, settings, charges_rates=charges_rates)
        if res is None:
            missing_data += 1
            continue
        outcome, details = res
        graded_sig = Signal(
            id=sig.id,
            timestamp=sig.timestamp,
            trading_day=sig.trading_day,
            section=sig.section,
            symbol=sig.symbol,
            instrument_key=sig.instrument_key,
            direction=sig.direction,
            timeframe=sig.timeframe,
            score=sig.score,
            entry_price=sig.entry_price,
            stop_loss=sig.stop_loss,
            target_1=sig.target_1,
            suggested_qty=sig.suggested_qty,
            metadata={**sig.metadata, "grading": details},
            graded_outcome=outcome,
            alert_sent_at=sig.alert_sent_at,
        )
        graded_entries.append((cand, graded_sig))

    all_signals = [sig for _, sig in graded_entries]
    overall = build_performance_stats(all_signals, market_open=settings.market_open)["overall"]
    alerted_sigs = [sig for cand, sig in graded_entries if cand.get("alerted")]
    not_alerted_sigs = [sig for cand, sig in graded_entries if not cand.get("alerted")]

    gate_names = sorted(
        {
            str(gate_name)
            for cand, _ in graded_entries
            for gate_name in (cand.get("gates") or {})
        }
    )
    by_gate: dict[str, dict[str, Any]] = {}
    for gate_name in gate_names:
        passed_sigs: list[Signal] = []
        failed_sigs: list[Signal] = []
        missing_sigs: list[Signal] = []
        for cand, sig in graded_entries:
            gate_entry = (cand.get("gates") or {}).get(gate_name)
            if not isinstance(gate_entry, Mapping):
                missing_sigs.append(sig)
                continue
            status = gate_entry.get("passed")
            if status is True:
                passed_sigs.append(sig)
            elif status is False:
                failed_sigs.append(sig)
            else:
                missing_sigs.append(sig)

        passed_stats = build_performance_stats(passed_sigs, market_open=settings.market_open)["overall"]
        failed_stats = build_performance_stats(failed_sigs, market_open=settings.market_open)["overall"]
        missing_stats = build_performance_stats(missing_sigs, market_open=settings.market_open)["overall"]
        delta_net_r: float | None = None
        if passed_stats["expectancy_net_r"] is not None and failed_stats["expectancy_net_r"] is not None:
            delta_net_r = round(passed_stats["expectancy_net_r"] - failed_stats["expectancy_net_r"], 4)
        by_gate[gate_name] = {
            "passed": passed_stats,
            "failed": failed_stats,
            "missing": missing_stats,
            "delta_net_r": delta_net_r,
        }

    return {
        "raw_row_count": raw_row_count,
        "setup_count": len(setups),
        "total_candidates": len(setups),
        "graded_candidates": len(graded_entries),
        "skipped_invalid": skipped_invalid,
        "missing_data": missing_data,
        "overall": overall,
        "alerted": build_performance_stats(alerted_sigs, market_open=settings.market_open)["overall"],
        "not_alerted": build_performance_stats(not_alerted_sigs, market_open=settings.market_open)["overall"],
        "by_gate": by_gate,
    }


async def _fetch_1m_for_candidates(
    client: UpstoxRestClient,
    instrument_key: str,
    start_day: date,
    end_day: date,
    *,
    today: date,
) -> list[Candle]:
    by_ts: dict[datetime, Candle] = {}
    hist_end = min(end_day, today - timedelta(days=1))
    if start_day <= hist_end:
        cursor = start_day
        while cursor <= hist_end:
            chunk_end = min(hist_end, cursor + timedelta(days=_MAX_1M_HISTORY_RANGE_DAYS))
            bars = await get_intraday_candles(client, instrument_key, "minutes", 1, cursor, chunk_end)
            for bar in bars:
                by_ts[to_ist(bar.timestamp)] = bar
            cursor = chunk_end + timedelta(days=1)
    if start_day <= today <= end_day:
        today_bars = await get_current_day_candles(client, instrument_key, "minutes", 1)
        for bar in today_bars:
            by_ts[to_ist(bar.timestamp)] = bar
    return [by_ts[ts] for ts in sorted(by_ts)]


async def run_candidate_report_from_db(
    *,
    settings: Settings,
    db_path: Path,
    start_day: date | None = None,
    end_day: date | None = None,
    alert_delay_seconds: float = 3.0,
) -> dict[str, Any]:
    """Load ``intraday_candidates`` from ``db_path``, fetch 1m bars via Upstox, and evaluate."""
    db = Database(db_path)
    await db.connect()
    try:
        repo = ScannerRepository(db)
        candidates = await repo.get_intraday_candidates(start_day=start_day, end_day=end_day)
    finally:
        await db.close()

    if not candidates:
        return evaluate_candidates_report(
            settings=settings,
            candidates=(),
            intraday_1m_by_key={},
            alert_delay_seconds=alert_delay_seconds,
        )

    days_by_key: dict[str, tuple[date, date]] = {}
    for cand in candidates:
        key = str(cand["instrument_key"])
        d = cand["trading_day"]
        if key not in days_by_key:
            days_by_key[key] = (d, d)
        else:
            lo, hi = days_by_key[key]
            days_by_key[key] = (min(lo, d), max(hi, d))

    today = current_trading_date()
    rate_limiter = AsyncRateLimiter(settings.api_min_interval_seconds)
    client = UpstoxRestClient(settings, rate_limiter=rate_limiter)
    bars_by_key: dict[str, list[Candle]] = {}
    try:
        for key, (lo, hi) in sorted(days_by_key.items()):
            try:
                bars_by_key[key] = await _fetch_1m_for_candidates(client, key, lo, hi, today=today)
            except (UpstoxAPIError, DataValidationError):
                bars_by_key[key] = []
    finally:
        await client.close()

    return evaluate_candidates_report(
        settings=settings,
        candidates=candidates,
        intraday_1m_by_key=bars_by_key,
        alert_delay_seconds=alert_delay_seconds,
    )


def _fmt_exp(stats: Mapping[str, Any]) -> str:
    exp = stats.get("expectancy_net_r")
    exp_str = f"{exp:+.4f}R" if exp is not None else "N/A"
    trig = int(stats.get("triggered", 0))
    wr = stats.get("win_rate_pct")
    wr_str = f"{wr:.1f}%" if wr is not None else "N/A"
    return f"trig={trig} WR={wr_str} expR={exp_str}"


def format_candidate_report(report: Mapping[str, Any]) -> str:
    """Format candidate report comparing passed vs failed expectancy per gate."""
    ov = report["overall"]
    lines = [
        (
            f"Candidates: raw_rows={report['raw_row_count']} setups={report['setup_count']} "
            f"graded={report['graded_candidates']} "
            f"skipped_invalid={report['skipped_invalid']} missing_data={report['missing_data']}"
        ),
    ]
    if ov["triggered"] < MIN_SIGNIFICANT_SAMPLE:
        lines.append(f"SAMPLE TOO SMALL ({ov['triggered']} triggered < {MIN_SIGNIFICANT_SAMPLE})")
    lines.append(f"Overall: {_fmt_exp(ov)}")
    lines.append(f"Alerted: {_fmt_exp(report['alerted'])}")
    lines.append(f"Not alerted: {_fmt_exp(report['not_alerted'])}")
    lines.append("By Gate (passed vs failed):")
    for gate_name, g in report.get("by_gate", {}).items():
        delta = g.get("delta_net_r")
        delta_str = f"{delta:+.4f}R" if delta is not None else "N/A"
        lines.append(
            f"  {gate_name}: PASS[{_fmt_exp(g['passed'])}] | "
            f"FAIL[{_fmt_exp(g['failed'])}] | MISS[{_fmt_exp(g['missing'])}] | delta={delta_str}"
        )
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Grade logged intraday_candidates and compare net R per gate.")
    parser.add_argument("--db", default="", help="SQLite database containing intraday_candidates (default: DATABASE_PATH).")
    parser.add_argument("--from", dest="from_date", default="", help="Optional start trading date (YYYY-MM-DD).")
    parser.add_argument("--to", dest="to_date", default="", help="Optional end trading date (YYYY-MM-DD).")
    parser.add_argument("--alert-delay-seconds", type=float, default=3.0, help="Simulated delay after alert minute.")
    args = parser.parse_args(argv)

    settings = load_settings()
    db_path = Path(args.db) if args.db.strip() else settings.database_path
    start_day = date.fromisoformat(args.from_date) if args.from_date.strip() else None
    end_day = date.fromisoformat(args.to_date) if args.to_date.strip() else None

    report = asyncio.run(
        run_candidate_report_from_db(
            settings=settings,
            db_path=db_path,
            start_day=start_day,
            end_day=end_day,
            alert_delay_seconds=args.alert_delay_seconds,
        )
    )
    print(format_candidate_report(report))
    return 0


if __name__ == "__main__":
    sys.exit(main())
