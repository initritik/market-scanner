"""Force-rerun premarket ingestion for today and print key instrument tick sizes.

Refuses to run during market hours (09:15-15:30 IST on weekdays) unless --force is passed.
Usage:
    .venv\\Scripts\\python.exe tools\\run_premarket.py
    .venv\\Scripts\\python.exe tools\\run_premarket.py --force
"""

from __future__ import annotations

import argparse
import asyncio
import sys
from collections.abc import Awaitable, Callable, Sequence
from datetime import date, datetime
from pathlib import Path
from typing import Any

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from common.clock import current_trading_date, is_weekday, now_ist, to_ist
from common.rate_limiter import AsyncRateLimiter
from config import Settings, load_settings
from jobs.premarket import run_premarket
from storage.db import Database
from storage.repositories import ScannerRepository
from upstox.rest_client import UpstoxRestClient

INSPECT_SYMBOLS: tuple[str, ...] = ("RELIANCE", "ACUTAAS", "MANKIND")


def _is_market_hours(now_dt: datetime, settings: Settings) -> bool:
    ist_dt = to_ist(now_dt)
    if not is_weekday(ist_dt.date()):
        return False
    t_only = ist_dt.timetz().replace(tzinfo=None)
    return settings.market_open <= t_only < settings.market_close


async def execute_forced_premarket(
    settings: Settings,
    *,
    trading_date: date | None = None,
    force: bool = False,
    now_dt: datetime | None = None,
    cache_dir: Path | None = None,
    notify: Callable[[str], Awaitable[None]] | None = None,
    symbols: Sequence[str] = INSPECT_SYMBOLS,
    **premarket_kwargs: Any,
) -> dict[str, Any]:
    """Run premarket even if already COMPLETED, then inspect tick sizes for key symbols."""
    current_dt = to_ist(now_dt) if now_dt is not None else now_ist()
    if _is_market_hours(current_dt, settings) and not force:
        raise RuntimeError(
            "Refusing to run premarket during market hours "
            f"({settings.market_open.strftime('%H:%M')}-{settings.market_close.strftime('%H:%M')} IST). "
            "Pass --force to override."
        )

    effective_date = trading_date or current_trading_date()
    effective_cache = cache_dir or (settings.database_path.parent / "cache")
    db = Database(settings.database_path)
    await db.initialize()
    repo = ScannerRepository(db)
    rate_limiter = AsyncRateLimiter(settings.api_min_interval_seconds)
    client = UpstoxRestClient(settings, rate_limiter=rate_limiter)

    async def _default_notify(msg: str) -> None:
        print(msg)

    try:
        pm_result = await run_premarket(
            settings,
            client,
            repo,
            notify or _default_notify,
            trading_date=effective_date,
            cache_dir=effective_cache,
            force=True,
            **premarket_kwargs,
        )
        # Reconcile scheduler run_key so status matches if run manually.
        active_eq = await repo.get_active_instruments(segment="NSE_EQ")
        by_symbol = {inst.trading_symbol.strip().upper(): inst for inst in active_eq}
        inspected: dict[str, dict[str, Any]] = {}
        for sym in symbols:
            inst = by_symbol.get(sym.strip().upper())
            inspected[sym.strip().upper()] = (
                {
                    "instrument_key": inst.instrument_key,
                    "tick_size": inst.tick_size,
                    "sector": inst.sector,
                    "sector_index_key": inst.sector_index_key,
                }
                if inst is not None
                else {"found": False, "tick_size": None}
            )
        return {"premarket": pm_result, "inspected": inspected}
    finally:
        await client.close()
        await db.close()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Force re-run today's premarket ingestion and inspect tick_size.")
    parser.add_argument("--force", action="store_true", help="Allow running during live market hours.")
    parser.add_argument("--date", default="", help="Override trading date (YYYY-MM-DD, default: today IST).")
    args = parser.parse_args(argv)

    settings = load_settings()
    target_day = date.fromisoformat(args.date) if args.date.strip() else None
    try:
        outcome = asyncio.run(
            execute_forced_premarket(settings, trading_date=target_day, force=args.force)
        )
    except RuntimeError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1

    print("Tick sizes after premarket:")
    for sym, info in outcome["inspected"].items():
        if info.get("found") is False:
            print(f"  {sym}: NOT FOUND in active NSE_EQ")
        else:
            print(
                f"  {sym}: tick_size={info['tick_size']} "
                f"(sector={info['sector']}, key={info['instrument_key']})"
            )
    return 0


if __name__ == "__main__":
    sys.exit(main())
