"""Zero-lookahead intraday replay tool using live IntradayScanner and SignalGrader.

Writes exclusively to a separate SQLite database and never sends Telegram messages.
Run via:
    .venv\\Scripts\\python.exe tools\\replay.py --from 2026-12-15 --to 2026-12-22 --db storage\\replay.db
"""

from __future__ import annotations

import argparse
import asyncio
import sys
from collections import deque
from collections.abc import Mapping, Sequence
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from common.clock import IST, is_weekday, to_ist
from common.errors import ConfigurationError
from common.models import Candle, Instrument, Section
from common.rate_limiter import AsyncRateLimiter
from config import Settings, load_settings
from indicators.technicals import calculate_tod_cumulative_rvol_baseline, compute_daily_baseline
from jobs.grading import SignalGrader, build_performance_stats
from jobs.premarket import _DAILY_CALENDAR_LOOKBACK_DAYS, _MAX_1M_HISTORY_RANGE_DAYS
from risk.portfolio import PortfolioRiskManager
from scanners.intraday import IntradayScanner
from storage.db import Database
from storage.repositories import ScannerRepository
from upstox.candles import get_daily_candles, get_intraday_candles
from upstox.rest_client import UpstoxRestClient

REPLAY_LIMITS: tuple[str, ...] = (
    "Upstox V3 historical 1m equity candles omit exchange-reported ATP/VWAP; replay computes causal cumulative typical-price VWAP from 09:15..t when vwap is missing.",
    "Historical intraday futures OI/LTP is not fetched by default, so futures_oi_buildup scores 0 unless futures bars are supplied (scores can be lower than live).",
    "Historical NSE F&O ban list, mute_all overrides, live WebSocket stale skips, and intrabar tick chase past bar close are not reproduced.",
    "Intrabar tick order inside a 1m OHLC bar is unknown; conservative stop-first resolution applies on same-bar conflicts.",
    "Upstox V3 1m history retention is limited to recent months and fetched in <= 27-day chunks under rate limits.",
)


def _iter_trading_days(start_day: date, end_day: date) -> list[date]:
    days: list[date] = []
    cursor = start_day
    while cursor <= end_day:
        if is_weekday(cursor):
            days.append(cursor)
        cursor += timedelta(days=1)
    return days


async def _fetch_1m_chunked(
    client: UpstoxRestClient,
    instrument_key: str,
    start_day: date,
    end_day: date,
) -> list[Candle]:
    by_ts: dict[datetime, Candle] = {}
    cursor = start_day
    while cursor <= end_day:
        chunk_end = min(end_day, cursor + timedelta(days=_MAX_1M_HISTORY_RANGE_DAYS))
        bars = await get_intraday_candles(client, instrument_key, "minutes", 1, cursor, chunk_end)
        for bar in bars:
            by_ts[to_ist(bar.timestamp)] = bar
        cursor = chunk_end + timedelta(days=1)
    return [by_ts[ts] for ts in sorted(by_ts)]


def _validate_separate_db(settings: Settings, replay_db_path: Path) -> Path:
    resolved_replay = replay_db_path.expanduser().resolve()
    if resolved_replay == settings.database_path.resolve():
        raise ConfigurationError(
            f"Replay database path ({resolved_replay}) must differ from live database path ({settings.database_path.resolve()})."
        )
    return resolved_replay


async def replay_days(
    *,
    settings: Settings,
    replay_db_path: Path,
    instruments: Sequence[Instrument],
    trading_days: Sequence[date],
    daily_bars_by_key: Mapping[str, Sequence[Candle]],
    intraday_1m_by_key: Mapping[str, Sequence[Candle]],
    benchmark_key: str | None = None,
    alert_delay_seconds: float = 3.0,
) -> dict[str, Any]:
    """Replay historical trading days strictly causally through IntradayScanner and SignalGrader."""
    target_db = _validate_separate_db(settings, replay_db_path)
    if target_db.exists():
        # Fresh replay DB avoids leaking signals across separate replay invocations.
        target_db.unlink()
    db = Database(target_db)
    await db.initialize()
    repo = ScannerRepository(db)

    try:
        await repo.upsert_instruments(list(instruments))
        equities = [i for i in instruments if i.active and i.segment == "NSE_EQ"]
        indices = [i for i in instruments if i.active and i.segment == "NSE_INDEX"]
        resolved_benchmark_key = benchmark_key or (indices[0].instrument_key if indices else None)

        # Pre-index 1m bars by (instrument_key, trading_day, timestamp_ist) without exposing future bars.
        bars_by_key_day: dict[str, dict[date, dict[datetime, Candle]]] = {}
        for inst in instruments:
            per_day: dict[date, dict[datetime, Candle]] = {}
            for raw in intraday_1m_by_key.get(inst.instrument_key, ()):
                if raw.interval != "1m":
                    continue
                ts_ist = to_ist(raw.timestamp)
                t_only = ts_ist.timetz().replace(tzinfo=None)
                if t_only < settings.market_open or t_only >= settings.market_close:
                    continue
                per_day.setdefault(ts_ist.date(), {})[ts_ist] = raw
            bars_by_key_day[inst.instrument_key] = per_day

        daily_reports: list[dict[str, Any]] = []
        all_replay_signals = []

        for day in sorted(d for d in trading_days if is_weekday(d)):
            risk_mgr = PortfolioRiskManager(repo, settings, trading_day_provider=lambda d=day: d)
            scanner = IntradayScanner(settings, repo, risk_mgr, feed_is_safe=lambda: True)

            # 1. Baselines strictly from days < D (zero look-ahead).
            prev_daily_by_key: dict[str, list[Candle]] = {
                inst.instrument_key: sorted(
                    (b for b in daily_bars_by_key.get(inst.instrument_key, ()) if to_ist(b.timestamp).date() < day),
                    key=lambda b: b.timestamp,
                )
                for inst in instruments
            }
            nifty_prev_daily = prev_daily_by_key.get(resolved_benchmark_key or "", [])

            eq_baselines: dict[str, dict[str, Any]] = {}
            eq_rvol_baselines: dict[str, dict[str, Any]] = {}
            idx_pdc: dict[str, float] = {}

            for idx_inst in indices:
                hist = prev_daily_by_key.get(idx_inst.instrument_key, [])
                if hist:
                    idx_pdc[idx_inst.instrument_key] = float(hist[-1].close)

            for eq in equities:
                hist = prev_daily_by_key.get(eq.instrument_key, [])
                if not hist:
                    continue
                sector_hist = prev_daily_by_key.get(eq.sector_index_key or "", []) or None
                computed = compute_daily_baseline(hist, nifty_prev_daily, sector_hist)
                if computed.get("pdh") is None or computed.get("pdl") is None:
                    continue
                eq_baselines[eq.instrument_key] = computed
                await repo.upsert_daily_baseline(
                    {
                        "instrument_key": eq.instrument_key,
                        "trade_date": day,
                        "pdh": computed["pdh"],
                        "pdl": computed["pdl"],
                        "pdc": computed["pdc"],
                        "is_complete": bool(computed.get("is_complete")),
                    }
                )

                # Historical 1m bars strictly before day D for time-of-day cumulative RVOL.
                past_1m = [
                    bar
                    for prev_d, day_map in bars_by_key_day.get(eq.instrument_key, {}).items()
                    if prev_d < day
                    for bar in day_map.values()
                ]
                eq_rvol_baselines[eq.instrument_key] = calculate_tod_cumulative_rvol_baseline(
                    past_1m,
                    sessions=settings.intraday_rvol_lookback_sessions,
                    market_open=settings.market_open,
                    market_close=settings.market_close,
                )

            # 2. Gather unique minute timestamps on day D across all equities/indices.
            timestamps = sorted(
                {
                    ts
                    for inst in instruments
                    for ts in bars_by_key_day.get(inst.instrument_key, {}).get(day, ())
                }
            )
            if not timestamps:
                continue

            or_start = datetime.combine(day, settings.market_open, tzinfo=IST)
            or_end = or_start + timedelta(minutes=15)

            latest_idx_price: dict[str, float] = {}
            cum_vol: dict[str, int] = {eq.instrument_key: 0 for eq in equities}
            cum_pv: dict[str, float] = {eq.instrument_key: 0.0 for eq in equities}
            or_bars: dict[str, list[Candle]] = {eq.instrument_key: [] for eq in equities}
            recent_1m: dict[str, deque[Candle]] = {
                eq.instrument_key: deque(maxlen=settings.intraday_stop_lookback_minutes) for eq in equities
            }

            # 3. Minute-by-minute causal replay.
            for ts in timestamps:
                alert_ts = ts + timedelta(minutes=1)
                sim_sent_at = alert_ts + timedelta(seconds=max(0.0, alert_delay_seconds))

                for idx_inst in indices:
                    idx_bar = bars_by_key_day.get(idx_inst.instrument_key, {}).get(day, {}).get(ts)
                    if idx_bar is not None:
                        latest_idx_price[idx_inst.instrument_key] = float(idx_bar.close)

                index_state: dict[str, Any] = {}
                if resolved_benchmark_key and resolved_benchmark_key in latest_idx_price and resolved_benchmark_key in idx_pdc:
                    index_state = {
                        "ltp": latest_idx_price[resolved_benchmark_key],
                        "previous_close": idx_pdc[resolved_benchmark_key],
                    }

                for eq in equities:
                    bar = bars_by_key_day.get(eq.instrument_key, {}).get(day, {}).get(ts)
                    if bar is None:
                        continue
                    key = eq.instrument_key
                    cum_vol[key] += bar.volume
                    typical = (bar.high + bar.low + bar.close) / 3.0
                    cum_pv[key] += typical * bar.volume
                    causal_vwap = bar.vwap if bar.vwap is not None else ((cum_pv[key] / cum_vol[key]) if cum_vol[key] > 0 else bar.close)
                    causal_bar = Candle(
                        instrument_key=key,
                        timestamp=ts,
                        interval="1m",
                        open=bar.open,
                        high=bar.high,
                        low=bar.low,
                        close=bar.close,
                        volume=bar.volume,
                        vwap=causal_vwap,
                        oi_open=bar.oi_open,
                        oi_close=bar.oi_close,
                        oi_delta=bar.oi_delta,
                    )
                    if or_start <= ts < or_end:
                        or_bars[key].append(causal_bar)
                    recent_1m[key].append(causal_bar)

                    # Opening range is only visible after 09:30 IST.
                    if alert_ts < or_end or not or_bars[key]:
                        continue
                    base_row = eq_baselines.get(key)
                    if base_row is None:
                        continue

                    rvol_info = eq_rvol_baselines.get(key)
                    tod_val: float | None = None
                    if rvol_info is not None and rvol_info.get("is_complete"):
                        tod_val = rvol_info["baseline_by_minute"].get(ts.strftime("%H:%M"))

                    baseline = {
                        "pdh": base_row["pdh"],
                        "pdl": base_row["pdl"],
                        "orh": max(b.high for b in or_bars[key]),
                        "orl": min(b.low for b in or_bars[key]),
                        "cumulative_volume": cum_vol[key],
                        "tod_rvol_baseline_volume": tod_val,
                    }

                    sec_key = eq.sector_index_key
                    sector_state: dict[str, Any] = {}
                    if sec_key and sec_key in latest_idx_price and sec_key in idx_pdc:
                        sector_state = {
                            "ltp": latest_idx_price[sec_key],
                            "previous_close": idx_pdc[sec_key],
                        }

                    sig = await scanner.evaluate_completed_candle(
                        instrument=eq,
                        candle=causal_bar,
                        baseline=baseline,
                        index_state=index_state,
                        sector_state=sector_state,
                        futures_state={},
                        recent_1m_bars=list(recent_1m[key]),
                        current_price=causal_bar.close,
                    )
                    if sig is not None:
                        await repo.record_signal_alert_sent(sig.id, sim_sent_at)

            # 4. Grade day D's replay signals strictly after simulated alert_sent_at up to square-off.
            async def _fetch_day_1m(sig: Any, d: date) -> list[Candle]:
                return list(bars_by_key_day.get(sig.instrument_key, {}).get(d, {}).values())

            grader = SignalGrader(settings, repo, intraday_1m_fetcher=_fetch_day_1m)
            grade_counts = await grader.grade_intraday_signals(day)
            day_signals = await repo.get_signals(day, section=Section.INTRADAY.value)
            all_replay_signals.extend(day_signals)
            daily_reports.append(
                {
                    "trading_day": day.isoformat(),
                    "grade_counts": grade_counts,
                    "stats": build_performance_stats(day_signals, market_open=settings.market_open),
                }
            )

        return {
            "replay_db_path": str(target_db),
            "trading_days": [d.isoformat() for d in trading_days if is_weekday(d)],
            "daily_reports": daily_reports,
            "overall_stats": build_performance_stats(all_replay_signals, market_open=settings.market_open),
            "limits": list(REPLAY_LIMITS),
        }
    finally:
        await db.close()


async def run_replay_from_upstox(
    *,
    settings: Settings,
    source_db_path: Path,
    replay_db_path: Path,
    start_day: date,
    end_day: date,
    symbols: Sequence[str] | None = None,
    alert_delay_seconds: float = 3.0,
) -> dict[str, Any]:
    """Load instrument metadata read-only from ``source_db_path`` and replay from Upstox history."""
    _validate_separate_db(settings, replay_db_path)
    src_db = Database(source_db_path)
    await src_db.connect()
    try:
        src_repo = ScannerRepository(src_db)
        all_eq = await src_repo.get_active_instruments(segment="NSE_EQ")
        all_idx = await src_repo.get_active_instruments(segment="NSE_INDEX")
    finally:
        await src_db.close()

    if symbols:
        wanted = {s.strip().upper() for s in symbols if s.strip()}
        selected_eq = [inst for inst in all_eq if inst.trading_symbol.strip().upper() in wanted]
    else:
        selected_eq = all_eq

    sector_keys = {inst.sector_index_key for inst in selected_eq if inst.sector_index_key}
    benchmark = next((i for i in all_idx if i.name.strip().casefold() == "nifty 50"), None)
    selected_idx = [
        i for i in all_idx if (benchmark is not None and i.instrument_key == benchmark.instrument_key) or i.instrument_key in sector_keys
    ]
    instruments = [*selected_idx, *selected_eq]

    daily_start = start_day - timedelta(days=_DAILY_CALENDAR_LOOKBACK_DAYS)
    minute_start = start_day - timedelta(days=max(20, settings.intraday_rvol_lookback_sessions * 2))

    rate_limiter = AsyncRateLimiter(settings.api_min_interval_seconds)
    client = UpstoxRestClient(settings, rate_limiter=rate_limiter)
    daily_bars_by_key: dict[str, list[Candle]] = {}
    intraday_1m_by_key: dict[str, list[Candle]] = {}
    try:
        for inst in instruments:
            daily_bars_by_key[inst.instrument_key] = await get_daily_candles(
                client, inst.instrument_key, daily_start, end_day
            )
            intraday_1m_by_key[inst.instrument_key] = await _fetch_1m_chunked(
                client, inst.instrument_key, minute_start, end_day
            )
    finally:
        await client.close()

    return await replay_days(
        settings=settings,
        replay_db_path=replay_db_path,
        instruments=instruments,
        trading_days=_iter_trading_days(start_day, end_day),
        daily_bars_by_key=daily_bars_by_key,
        intraday_1m_by_key=intraday_1m_by_key,
        benchmark_key=benchmark.instrument_key if benchmark is not None else None,
        alert_delay_seconds=alert_delay_seconds,
    )


def format_replay_report(report: dict[str, Any]) -> str:
    """Format replay output with score/time splits and explicit limitations."""
    stats = report["overall_stats"]
    ov = stats["overall"]
    wr = f"{ov['win_rate_pct']:.1f}%" if ov["win_rate_pct"] is not None else "N/A"
    avg_r = f"{ov['avg_r']:+.2f}R" if ov["avg_r"] is not None else "N/A"
    lines = [
        f"Replay DB: {report['replay_db_path']}",
        f"Trading days: {', '.join(report['trading_days']) or 'none'}",
        (
            f"Overall: signals={ov['signals']} triggered={ov['triggered']} "
            f"not_triggered={ov['not_triggered']} wins={ov['wins']} losses={ov['losses']} "
            f"expired={ov['expired']} WR={wr} avgR={avg_r} "
            f"netR={ov['total_net_r']:+.2f}R netPnL={ov['total_net_pnl_inr']:.2f} INR"
        ),
        "By Score:",
    ]
    for key, b in stats["by_score"].items():
        b_wr = f"{b['win_rate_pct']:.1f}%" if b["win_rate_pct"] is not None else "N/A"
        b_r = f"{b['avg_r']:+.2f}R" if b["avg_r"] is not None else "N/A"
        lines.append(f"  {key}: sig={b['signals']} trig={b['triggered']} WR={b_wr} avgR={b_r} netR={b['total_net_r']:+.2f}R")
    lines.append("By 15m Time:")
    for key, b in stats["by_time_bucket"].items():
        b_wr = f"{b['win_rate_pct']:.1f}%" if b["win_rate_pct"] is not None else "N/A"
        b_r = f"{b['avg_r']:+.2f}R" if b["avg_r"] is not None else "N/A"
        lines.append(f"  {key}: sig={b['signals']} trig={b['triggered']} WR={b_wr} avgR={b_r} netR={b['total_net_r']:+.2f}R")
    lines.append("LIMITS:")
    for lim in report["limits"]:
        lines.append(f"  - {lim}")
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Causal intraday replay using Upstox 1m history (no Telegram).")
    parser.add_argument("--from", dest="from_date", required=True, help="Start trading date (YYYY-MM-DD).")
    parser.add_argument("--to", dest="to_date", required=True, help="End trading date (YYYY-MM-DD).")
    parser.add_argument("--symbols", default="", help="Comma-separated NSE equity symbols (default: all active).")
    parser.add_argument("--db", default="storage/replay.db", help="Separate replay SQLite database path.")
    parser.add_argument("--source-db", default="", help="Read-only source DB for instruments (default: DATABASE_PATH).")
    parser.add_argument("--alert-delay-seconds", type=float, default=3.0, help="Simulated delay after candle close.")
    args = parser.parse_args(argv)

    settings = load_settings()
    start_day = date.fromisoformat(args.from_date)
    end_day = date.fromisoformat(args.to_date)
    symbols = [s.strip() for s in args.symbols.split(",") if s.strip()] or None
    source_db = Path(args.source_db) if args.source_db.strip() else settings.database_path
    replay_db = Path(args.db)

    report = asyncio.run(
        run_replay_from_upstox(
            settings=settings,
            source_db_path=source_db,
            replay_db_path=replay_db,
            start_day=start_day,
            end_day=end_day,
            symbols=symbols,
            alert_delay_seconds=args.alert_delay_seconds,
        )
    )
    print(format_replay_report(report))
    return 0


if __name__ == "__main__":
    sys.exit(main())
