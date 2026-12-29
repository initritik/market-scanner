"""Strict O(N*D) walk-forward backtest & Wilson 95% calibration builder for the pre-open scanner.

Splits cached daily history into oldest 2/3 (train) and newest 1/3 (holdout), measures
empirical directional accuracy (daily close vs open proxy) per (universe_bucket, rules_k),
and writes settings/preopen_calibration.json atomically.

Run via:
    .venv\\Scripts\\python.exe tools\\preopen_backtest.py --db storage\\preopen.db
"""

from __future__ import annotations

import argparse
import asyncio
import json
import math
import statistics
import sys
from collections import defaultdict, deque
from datetime import date
from pathlib import Path
from typing import Any

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from common.models import Direction
from config import Settings, load_settings
from scanners.preopen.calibration import wilson_confidence_interval
from scanners.preopen.models import PreopenBaseline, PreopenDailyBar, PreopenQuote
from scanners.preopen.repository import PreopenRepository
from scanners.preopen.rules import evaluate_preopen_candidate
from scanners.preopen.universe import load_regular_nse_eq_universe


def _build_nifty_returns_by_day(nifty_bars: list[PreopenDailyBar]) -> tuple[dict[date, PreopenDailyBar], dict[date, tuple[float | None, float | None]]]:
    ordered = sorted((b for b in nifty_bars if b.close > 0), key=lambda b: b.trade_date)
    by_day: dict[date, PreopenDailyBar] = {}
    rets: dict[date, tuple[float | None, float | None]] = {}
    closes: list[float] = []
    for idx, bar in enumerate(ordered):
        by_day[bar.trade_date] = bar
        closes.append(bar.close)
        r5 = ((bar.close - closes[idx - 5]) / closes[idx - 5]) * 100.0 if idx >= 5 and closes[idx - 5] > 0 else None
        r20 = ((bar.close - closes[idx - 20]) / closes[idx - 20]) * 100.0 if idx >= 20 and closes[idx - 20] > 0 else None
        rets[bar.trade_date] = (r5, r20)
    return by_day, rets


def _iter_incremental_baselines(
    instrument_key: str,
    symbol: str,
    bars: list[PreopenDailyBar],
    nifty_rets_by_day: dict[date, tuple[float | None, float | None]],
    *,
    is_fno_eligible: bool,
    tick_size: float,
    min_sessions: int = 25,
):
    """Yield ``(next_day_bar, causal_baseline_from_prev_day)`` in O(len(bars)) time."""
    hist = sorted((b for b in bars if b.close > 0 and b.high >= b.low), key=lambda b: b.trade_date)
    if len(hist) <= min_sessions:
        return

    ema20: float | None = None
    ema20_sum = 0.0
    ema50: float | None = None
    ema50_sum = 0.0
    sma200_win: deque[float] = deque(maxlen=200)
    sma200_sum = 0.0

    tr_sum = 0.0
    atr14: float | None = None

    vol_win_20: deque[int] = deque(maxlen=20)
    vol_sum_20 = 0
    high_win_20: deque[float] = deque(maxlen=20)
    low_win_20: deque[float] = deque(maxlen=20)
    turnover_win_20: deque[float] = deque(maxlen=20)
    ranges_7: deque[float] = deque(maxlen=7)

    closes: list[float] = []
    consec_up = 0
    consec_down = 0
    alpha20 = 2.0 / 21.0
    alpha50 = 2.0 / 51.0

    for i in range(len(hist) - 1):
        bar = hist[i]
        c = bar.close

        # Update running EMAs & SMA200 strictly using bars[0..i].
        if i < 20:
            ema20_sum += c
            if i == 19:
                ema20 = ema20_sum / 20.0
        else:
            assert ema20 is not None
            ema20 = alpha20 * c + (1.0 - alpha20) * ema20

        if i < 50:
            ema50_sum += c
            if i == 49:
                ema50 = ema50_sum / 50.0
        else:
            assert ema50 is not None
            ema50 = alpha50 * c + (1.0 - alpha50) * ema50

        if len(sma200_win) == 200:
            sma200_sum -= sma200_win[0]
        sma200_win.append(c)
        sma200_sum += c
        sma200 = (sma200_sum / 200.0) if len(sma200_win) == 200 else None

        # Wilder ATR14 matching compute_preopen_baseline.
        if i >= 1:
            prev_c = hist[i - 1].close
            tr = max(bar.high - bar.low, abs(bar.high - prev_c), abs(bar.low - prev_c))
            if i <= 14:
                tr_sum += tr
                if i == 14:
                    atr14 = tr_sum / 14.0
            else:
                assert atr14 is not None
                atr14 = ((atr14 * 13.0) + tr) / 14.0

            if c > prev_c:
                consec_up += 1
                consec_down = 0
            elif c < prev_c:
                consec_down += 1
                consec_up = 0
            else:
                consec_up = 0
                consec_down = 0

        # Capture prior-20 window BEFORE pushing bar i so prev_rvol & high/low_20d match compute_preopen_baseline.
        prior_20_len = len(vol_win_20)
        avg_vol_20 = (vol_sum_20 / prior_20_len) if prior_20_len > 0 else 0.0
        high_20d = max(high_win_20) if prior_20_len > 0 else None
        low_20d = min(low_win_20) if prior_20_len > 0 else None

        turnover_i = bar.turnover if bar.turnover > 0 else c * bar.volume
        turnover_win_20.append(turnover_i)
        rng = bar.high - bar.low
        ranges_7.append(rng)
        closes.append(c)

        if i + 1 >= min_sessions and atr14 is not None and math.isfinite(atr14) and atr14 > 0 and prior_20_len > 0:
            prev_rvol = (bar.volume / avg_vol_20) if avg_vol_20 > 0 else None
            prev_close_pos = ((c - bar.low) / rng) if rng > 0 else 0.5
            ret_5d = ((c - closes[i - 5]) / closes[i - 5]) * 100.0 if i >= 5 and closes[i - 5] > 0 else None
            ret_20d = ((c - closes[i - 20]) / closes[i - 20]) * 100.0 if i >= 20 and closes[i - 20] > 0 else None
            n_r5, n_r20 = nifty_rets_by_day.get(bar.trade_date, (None, None))
            rs_5d = (ret_5d - n_r5) if (ret_5d is not None and n_r5 is not None) else None
            rs_20d = (ret_20d - n_r20) if (ret_20d is not None and n_r20 is not None) else None
            nr7 = len(ranges_7) == 7 and ranges_7[-1] <= min(list(ranges_7)[:-1])
            median_to = float(statistics.median(turnover_win_20))

            baseline = PreopenBaseline(
                instrument_key=instrument_key,
                symbol=symbol,
                as_of_date=bar.trade_date,
                sessions_used=i + 1,
                pdh=bar.high,
                pdl=bar.low,
                pdc=c,
                ema20=ema20,
                ema50=ema50,
                sma200=sma200,
                atr14=atr14,
                avg_volume_20d=avg_vol_20,
                median_turnover_20d=median_to,
                prev_volume=int(bar.volume),
                prev_rvol=prev_rvol,
                prev_close_pos=prev_close_pos,
                return_5d_pct=ret_5d,
                return_20d_pct=ret_20d,
                rs_5d_vs_nifty=rs_5d,
                rs_20d_vs_nifty=rs_20d,
                consec_up_days=consec_up,
                consec_down_days=consec_down,
                high_20d=high_20d,
                low_20d=low_20d,
                nr7=nr7,
                is_fno_eligible=is_fno_eligible,
                futures_oi_buildup=None,
                tick_size=tick_size if tick_size > 0 else 0.05,
                sector=None,
            )
            yield hist[i + 1], baseline

        # Advance rolling prior-20 window for the next iteration.
        if len(vol_win_20) == 20:
            vol_sum_20 -= vol_win_20[0]
        vol_win_20.append(bar.volume)
        vol_sum_20 += bar.volume
        high_win_20.append(bar.high)
        low_win_20.append(bar.low)


def run_walkforward_backtest(
    *,
    settings: Settings,
    bars_by_key: dict[str, list[PreopenDailyBar]],
    nifty_key: str | None,
    fno_keys: set[str],
    symbols_by_key: dict[str, str],
    tick_by_key: dict[str, float],
    min_sample: int = 100,
) -> dict[str, Any]:
    """Run causal O(N*D) walk-forward backtest strictly over cached daily OHLCV bars.

    NOTE: Historical Upstox daily bars do NOT contain 09:08 pre-open order-book
    imbalance (total_buy_qty/total_sell_qty) or matched pre-open volume; those two
    rules evaluate as N/A here and daily close vs open proxies 15:15 vs 09:15.
    """
    all_days = sorted({b.trade_date for bars in bars_by_key.values() for b in bars})
    if len(all_days) < 35:
        return {
            "source": "daily_ohlcv_walkforward_no_auction_imbalance",
            "trading_days": len(all_days),
            "buckets": {},
            "note": "Insufficient trading days (<35) for walk-forward calibration.",
        }

    eval_days = all_days[25:]
    split_idx = max(1, (len(eval_days) * 2) // 3)
    train_days = set(eval_days[:split_idx])
    holdout_days = set(eval_days[split_idx:])

    nifty_sorted = bars_by_key.get(nifty_key, []) if nifty_key else []
    nifty_by_day, nifty_rets_by_day = _build_nifty_returns_by_day(nifty_sorted)
    nifty_days = sorted(nifty_by_day)
    nifty_prev_day_map = {
        nifty_days[i]: nifty_days[i - 1]
        for i in range(1, len(nifty_days))
    }

    nifty_quotes_by_day: dict[date, PreopenQuote] = {}
    if nifty_key:
        for d in nifty_days:
            prev_d = nifty_prev_day_map.get(d)
            if prev_d is None:
                continue
            nifty_quotes_by_day[d] = PreopenQuote(
                instrument_key=nifty_key,
                last_price=nifty_by_day[d].open,
                previous_close=nifty_by_day[prev_d].close,
                volume=None,
                total_buy_qty=None,
                total_sell_qty=None,
                lower_circuit=None,
                upper_circuit=None,
            )

    train_stats: dict[str, dict[str, list[int]]] = defaultdict(lambda: defaultdict(lambda: [0, 0]))
    holdout_stats: dict[str, dict[str, list[int]]] = defaultdict(lambda: defaultdict(lambda: [0, 0]))

    for key, bars in bars_by_key.items():
        if key == nifty_key:
            continue
        is_fno = key in fno_keys
        sym = symbols_by_key.get(key, key)
        tick = tick_by_key.get(key, 0.05)

        for today_bar, bl in _iter_incremental_baselines(
            key, sym, bars, nifty_rets_by_day, is_fno_eligible=is_fno, tick_size=tick
        ):
            day = today_bar.trade_date
            in_holdout = day in holdout_days
            if not in_holdout and day not in train_days:
                continue
            if today_bar.open <= 0:
                continue

            quote = PreopenQuote(
                instrument_key=key,
                last_price=today_bar.open,
                previous_close=bl.pdc,
                volume=None,
                total_buy_qty=None,
                total_sell_qty=None,
                lower_circuit=None,
                upper_circuit=None,
            )
            cand = evaluate_preopen_candidate(
                trading_day=day,
                baseline=bl,
                quote=quote,
                settings=settings,
                nifty_quote=nifty_quotes_by_day.get(day),
                require_auction_volume=False,
                require_calibration=False,
                min_uncalibrated_rules=0,
            )
            if cand is None:
                continue
            if any(info.get("passed") is not True for info in cand.hard_gates.values()):
                continue
            hit = (
                1
                if (
                    today_bar.close > today_bar.open
                    if cand.direction == Direction.BULLISH
                    else today_bar.close < today_bar.open
                )
                else 0
            )
            tier = f"rules_{cand.rules_passed}"
            target = holdout_stats if in_holdout else train_stats
            target[cand.universe_bucket][tier][0] += hit
            target[cand.universe_bucket][tier][1] += 1

    buckets_out: dict[str, dict[str, dict[str, Any]]] = {}
    for bucket in sorted(set(train_stats) | set(holdout_stats)):
        buckets_out[bucket] = {}
        tiers = sorted(set(train_stats[bucket]) | set(holdout_stats[bucket]))
        for tier in tiers:
            h_wins, h_total = holdout_stats[bucket][tier]
            t_wins, t_total = train_stats[bucket][tier]
            ci_lo, ci_hi = wilson_confidence_interval(h_wins, h_total)
            buckets_out[bucket][tier] = {
                "wins": h_wins,
                "total": h_total,
                "hit_rate": round(h_wins / h_total, 4) if h_total > 0 else 0.0,
                "ci_low": round(ci_lo, 4),
                "ci_high": round(ci_hi, 4),
                "meets_80pct": h_total >= min_sample and ci_lo >= settings.preopen_min_confidence,
                "train_wins": t_wins,
                "train_total": t_total,
                "train_hit_rate": round(t_wins / t_total, 4) if t_total > 0 else 0.0,
            }

    return {
        "source": "daily_ohlcv_walkforward_no_auction_imbalance",
        "trading_days": len(all_days),
        "train_days": len(train_days),
        "holdout_days": len(holdout_days),
        "min_sample": min_sample,
        "min_confidence": settings.preopen_min_confidence,
        "note": (
            "Calibrated strictly on holdout (newest 1/3). Historical pre-open auction "
            "imbalance/volume are unavailable in daily OHLCV bars; daily close vs open proxies 15:15 vs 09:15."
        ),
        "buckets": buckets_out,
    }


def write_calibration_atomic(output_path: Path, payload: dict[str, Any]) -> None:
    """Atomically write calibration JSON so a crash mid-write never corrupts it."""
    dest = Path(output_path)
    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp = dest.with_suffix(f"{dest.suffix}.tmp")
    tmp.write_text(json.dumps(payload, indent=2), encoding="utf-8")
    tmp.replace(dest)


def format_calibration_summary(report: dict[str, Any]) -> str:
    """Format a concise HTML-safe Telegram summary of holdout calibration results."""
    pct = int(round(float(report.get("min_confidence", 0.80)) * 100))
    lines = [
        f"<b>PRE-OPEN CALIBRATION UPDATE</b>",
        f"Days: {report.get('trading_days', 0)} (train {report.get('train_days', 0)}, holdout {report.get('holdout_days', 0)})",
    ]
    buckets = report.get("buckets") or {}
    if not buckets:
        lines.append("Insufficient history (&lt;35 trading days) to calibrate yet.")
        return "\n".join(lines)

    any_cleared = False
    for bucket, tiers in sorted(buckets.items()):
        label = "F&amp;O" if bucket == "fno_eligible" else "Cash"
        top_tiers = sorted(tiers.items(), key=lambda kv: int(kv[0].split("_")[-1]), reverse=True)[:4]
        for tier, info in top_tiers:
            if int(info.get("total", 0)) <= 0:
                continue
            cleared = bool(info.get("meets_80pct"))
            any_cleared = any_cleared or cleared
            tag = f"CLEARS &gt;={pct}%" if cleared else f"below {pct}%"
            lines.append(
                f"{label} {tier}: {info['hit_rate'] * 100:.1f}% "
                f"(95% CI [{info['ci_low'] * 100:.1f}%, {info['ci_high'] * 100:.1f}%], N={info['total']}) — {tag}"
            )
    if not any_cleared:
        lines.append(f"No rule tier currently clears &gt;={pct}% Wilson 95% lower bound (N&gt;={report.get('min_sample', 100)}).")
    lines.append("<i>Note: daily OHLCV backtest excludes historical 09:08 auction imbalance.</i>")
    return "\n".join(lines)


async def _run_from_db(db_path: Path, output_path: Path, *, min_sample: int) -> dict[str, Any]:
    settings = load_settings()
    repo = PreopenRepository(db_path)
    await repo.initialize()
    try:
        bars_by_key = await repo.get_all_daily_bars_by_key()
    finally:
        await repo.close()

    cache_dir = PROJECT_ROOT / "storage" / "cache"
    bod_path = cache_dir / "NSE.json.gz"
    fno_keys: set[str] = set()
    symbols_by_key: dict[str, str] = {}
    tick_by_key: dict[str, float] = {}
    nifty_key: str | None = None
    if bod_path.is_file():
        equities, idx_map = load_regular_nse_eq_universe(bod_path)
        nifty_key = idx_map.get("Nifty 50")
        for eq in equities:
            symbols_by_key[eq.instrument_key] = eq.symbol
            tick_by_key[eq.instrument_key] = eq.tick_size
            if eq.is_fno_eligible:
                fno_keys.add(eq.instrument_key)

    result = run_walkforward_backtest(
        settings=settings,
        bars_by_key=bars_by_key,
        nifty_key=nifty_key,
        fno_keys=fno_keys,
        symbols_by_key=symbols_by_key,
        tick_by_key=tick_by_key,
        min_sample=min_sample,
    )
    write_calibration_atomic(output_path, result)
    return result


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Walk-forward directional backtest for pre-open rules.")
    parser.add_argument("--db", default="", help="Pre-open SQLite DB (default: PREOPEN_DATABASE_PATH).")
    parser.add_argument("--out", default="", help="Output calibration JSON (default: PREOPEN_CALIBRATION_PATH).")
    parser.add_argument("--min-sample", type=int, default=100, help="Min holdout sample size per bucket.")
    args = parser.parse_args(argv)
    settings = load_settings()
    db_path = Path(args.db) if args.db.strip() else settings.preopen_database_path
    out_path = Path(args.out) if args.out.strip() else settings.preopen_calibration_path
    report = asyncio.run(_run_from_db(db_path, out_path, min_sample=args.min_sample))
    print(json.dumps(report, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
