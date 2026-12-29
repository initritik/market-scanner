"""One-time resumable historical daily candle loader for storage/preopen.db.

Fetches daily OHLCV bars for all active regular NSE_EQ stocks plus Nifty 50 while
respecting Upstox's historical candle limits (<= 500/min, <= 2,000/30 min).

Run via:
    .venv\\Scripts\\python.exe tools\\preopen_bootstrap.py --days 330
"""

from __future__ import annotations

import argparse
import asyncio
import sys
from datetime import date, timedelta
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from common.clock import current_trading_date, to_ist
from common.errors import DataValidationError, UpstoxAPIError
from common.rate_limiter import AsyncRateLimiter
from config import load_settings
from scanners.preopen.features import compute_preopen_baseline
from scanners.preopen.models import PreopenBaseline, PreopenDailyBar
from scanners.preopen.repository import PreopenRepository
from scanners.preopen.universe import load_regular_nse_eq_universe
from upstox.candles import get_daily_candles
from upstox.rest_client import UpstoxRestClient


async def run_bootstrap(
    *,
    days: int = 330,
    end_day: date | None = None,
    limit: int = 0,
    min_interval_seconds: float = 1.1,
) -> dict[str, int]:
    settings = load_settings()
    cache_dir = PROJECT_ROOT / "storage" / "cache"
    bod_path = cache_dir / "NSE.json.gz"
    target_end = end_day or (current_trading_date() - timedelta(days=1))
    start_day = target_end - timedelta(days=max(60, days))

    equities, index_by_name = load_regular_nse_eq_universe(
        bod_path,
        as_of=target_end,
        nifty500_csv_path=cache_dir / "ind_nifty500list.csv",
        sector_map_path=PROJECT_ROOT / "settings" / "sector_map.json",
    )
    if limit > 0:
        equities = equities[:limit]

    nifty_key = index_by_name.get("Nifty 50")
    targets: list[tuple[str, str]] = [(eq.instrument_key, eq.symbol) for eq in equities]
    if nifty_key:
        targets.insert(0, (nifty_key, "Nifty 50"))

    repo = PreopenRepository(settings.preopen_database_path)
    await repo.initialize()
    limiter = AsyncRateLimiter(max(min_interval_seconds, 0.95))
    client = UpstoxRestClient(settings, rate_limiter=limiter)
    fetched = 0
    skipped = 0
    failed = 0
    total_bars = 0
    try:
        for idx, (key, sym) in enumerate(targets, start=1):
            latest = await repo.get_latest_bar_date(key)
            if latest is not None and latest >= target_end - timedelta(days=3):
                skipped += 1
                continue
            fetch_from = max(start_day, latest + timedelta(days=1)) if latest is not None else start_day
            try:
                candles = await get_daily_candles(client, key, fetch_from, target_end)
            except (UpstoxAPIError, DataValidationError) as exc:
                failed += 1
                print(f"[{idx}/{len(targets)}] FAIL {sym} ({key}): {exc}", flush=True)
                continue
            bars = [
                PreopenDailyBar(
                    instrument_key=key,
                    trade_date=to_ist(c.timestamp).date(),
                    open=float(c.open),
                    high=float(c.high),
                    low=float(c.low),
                    close=float(c.close),
                    volume=int(c.volume),
                    turnover=float(c.close) * int(c.volume),
                )
                for c in candles
                if c.close > 0
            ]
            total_bars += await repo.upsert_daily_bars(bars)
            fetched += 1
            if idx % 50 == 0 or idx == len(targets):
                print(
                    f"[{idx}/{len(targets)}] fetched={fetched} skipped={skipped} failed={failed} bars={total_bars}",
                    flush=True,
                )

        # Build baselines for the latest cached trading day.
        bars_by_key = await repo.get_all_daily_bars_by_key(from_date=start_day, up_to_date=target_end)
        nifty_hist = bars_by_key.get(nifty_key, []) if nifty_key else []
        latest_day = max((b.trade_date for b in nifty_hist), default=target_end)
        baselines: list[PreopenBaseline] = []
        for eq in equities:
            hist = bars_by_key.get(eq.instrument_key)
            if not hist:
                continue
            bl = compute_preopen_baseline(
                eq.instrument_key,
                eq.symbol,
                hist,
                nifty_hist,
                as_of_date=latest_day,
                is_fno_eligible=eq.is_fno_eligible,
                tick_size=eq.tick_size,
                sector=eq.sector,
            )
            if bl is not None:
                baselines.append(bl)
        baselines_saved = await repo.save_baselines(latest_day, baselines)
        print(f"Saved {baselines_saved} baselines as of {latest_day.isoformat()}.", flush=True)
    finally:
        await client.close()
        await repo.close()

    return {"fetched": fetched, "skipped": skipped, "failed": failed, "bars": total_bars}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Bootstrap daily OHLCV history into storage/preopen.db.")
    parser.add_argument("--days", type=int, default=330, help="Calendar lookback days (default: 330).")
    parser.add_argument("--to", dest="end_date", default="", help="Optional end date YYYY-MM-DD.")
    parser.add_argument("--limit", type=int, default=0, help="Optional cap on instruments (0 = all).")
    parser.add_argument("--min-interval", type=float, default=1.1, help="Seconds between REST calls.")
    args = parser.parse_args(argv)
    end_day = date.fromisoformat(args.end_date) if args.end_date.strip() else None
    asyncio.run(
        run_bootstrap(
            days=args.days,
            end_day=end_day,
            limit=args.limit,
            min_interval_seconds=args.min_interval,
        )
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
