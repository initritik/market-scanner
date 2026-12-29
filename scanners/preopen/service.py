"""Isolated background service orchestrating 09:10 IST alerts, low-CPU auto-bootstrap, and auto-calibration."""

from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import Awaitable, Callable
from datetime import date, datetime, time, timedelta
from pathlib import Path
from typing import Any

from common.clock import IST, is_weekday, now_ist, to_ist
from common.errors import DataValidationError, UpstoxAPIError
from common.logging_config import redact_secrets
from common.models import Direction
from common.rate_limiter import PRIORITY_NORMAL, use_request_priority
from config import PROJECT_ROOT, Settings
from scanners.intraday_gates import load_event_blocklist
from scanners.preopen.calibration import load_calibration
from scanners.preopen.features import compute_preopen_baseline
from scanners.preopen.formatter import format_preopen_digest
from scanners.preopen.models import PreopenBaseline, PreopenDailyBar
from scanners.preopen.quotes import get_daily_ohlc_batched, get_full_quotes_batched
from scanners.preopen.repository import PreopenRepository
from scanners.preopen.rules import evaluate_preopen_universe
from scanners.preopen.universe import load_regular_nse_eq_universe
from tools.preopen_backtest import (
    format_calibration_summary,
    run_walkforward_backtest,
    write_calibration_atomic,
)
from upstox.candles import get_daily_candles, get_intraday_candles
from upstox.rest_client import UpstoxRestClient

logger = logging.getLogger(__name__)

_SCAN_TIME = time(9, 8, 15)
_DISPATCH_TIME = time(9, 10, 0)
_DISPATCH_GRACE_END = time(9, 14, 0)
_BOOTSTRAP_START = time(11, 30, 0)
_BOOTSTRAP_END = time(13, 25, 0)
_EOD_TIME = time(16, 0, 0)
_NIFTY_INDEX_NAME = "Nifty 50"
_DEFAULT_BOOTSTRAP_CALENDAR_DAYS = 330
_MIN_COMPLETE_BARS = 25
_EOD_CATCHUP_MAX_MISSING = 10
_CALIBRATION_MIN_DAYS = 35
_MAX_IDLE_SLEEP_SECONDS = 60.0


def _is_holiday_from_cache(cache_dir: Path, trading_day: date) -> bool:
    path = cache_dir / f"holidays_{trading_day.year}.json"
    if not path.is_file():
        return False
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return False
    holidays = payload.get("holidays") if isinstance(payload, dict) else None
    return isinstance(holidays, dict) and trading_day.isoformat() in holidays


def _seconds_until_next_checkpoint(cur_time: time) -> float:
    """Compute a light idle sleep duration to the next active window (capped at 60s)."""
    checkpoints = (_SCAN_TIME, _BOOTSTRAP_START, _EOD_TIME)
    cur_sec = cur_time.hour * 3600 + cur_time.minute * 60 + cur_time.second
    for cp in checkpoints:
        cp_sec = cp.hour * 3600 + cp.minute * 60 + cp.second
        if cp_sec > cur_sec:
            return min(_MAX_IDLE_SLEEP_SECONDS, max(1.0, float(cp_sec - cur_sec)))
    return _MAX_IDLE_SLEEP_SECONDS


class PreopenService:
    """Self-contained loop running sharp 09:10 IST alerts, midday bootstrap, and EOD updates."""

    def __init__(
        self,
        settings: Settings,
        rest_client: UpstoxRestClient,
        *,
        repository: PreopenRepository | None = None,
        send_digest: Callable[[str], Awaitable[Any]] | None = None,
        banned_symbols_provider: Callable[[], frozenset[str] | set[str] | None] | None = None,
        cache_dir: Path | None = None,
        clock: Callable[[], datetime] = now_ist,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ) -> None:
        self._settings = settings
        self._client = rest_client
        self._repo = repository or PreopenRepository(settings.preopen_database_path)
        self._send_digest = send_digest
        self._banned_provider = banned_symbols_provider
        self._cache_dir = cache_dir or (PROJECT_ROOT / "storage" / "cache")
        self._clock = clock
        self._sleep = sleep
        self._initialized = False
        self._task: asyncio.Task[None] | None = None
        self._stop_event = asyncio.Event()
        self._last_digest_text: str | None = None
        self._last_status: dict[str, Any] = {"enabled": settings.preopen_alerts_enabled}
        self._failed_bootstrap_today: tuple[date | None, set[str]] = (None, set())

    async def initialize(self) -> None:
        if self._initialized:
            return
        await self._repo.initialize()
        self._initialized = True

    def start(self) -> None:
        if not self._settings.preopen_alerts_enabled:
            return
        if self._task is not None and not self._task.done():
            return
        self._stop_event.clear()
        self._task = asyncio.create_task(self._run_loop(), name="preopen-scanner-loop")

    async def stop(self) -> None:
        self._stop_event.set()
        if self._task is not None:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
            self._task = None
        if self._initialized:
            await self._repo.close()
            self._initialized = False

    def get_status(self) -> dict[str, Any]:
        return dict(self._last_status)

    def get_last_digest(self) -> str | None:
        return self._last_digest_text

    def _load_universe(self, trading_day: date):
        bod_path = self._cache_dir / "NSE.json.gz"
        if not bod_path.is_file():
            return [], {}
        return load_regular_nse_eq_universe(
            bod_path,
            as_of=trading_day,
            nifty500_csv_path=self._cache_dir / "ind_nifty500list.csv",
            sector_map_path=PROJECT_ROOT / "settings" / "sector_map.json",
        )

    async def _run_loop(self) -> None:
        try:
            await self.initialize()
        except Exception as exc:
            logger.exception("Failed to initialize PreopenService DB: %s", redact_secrets(str(exc)))
            return

        while not self._stop_event.is_set():
            sleep_for = _MAX_IDLE_SLEEP_SECONDS
            try:
                now_dt = to_ist(self._clock())
                today = now_dt.date()
                if is_weekday(today) and not _is_holiday_from_cache(self._cache_dir, today):
                    cur_time = now_dt.timetz().replace(tzinfo=None)
                    if _SCAN_TIME <= cur_time <= _DISPATCH_GRACE_END:
                        run = await self._repo.get_run(today)
                        if run is None or run.get("morning_status") is None:
                            await self.run_morning_scan(today, wait_until_dispatch=True)
                    elif _BOOTSTRAP_START <= cur_time < _BOOTSTRAP_END:
                        boot_day = await self._repo.get_meta("last_bootstrap_complete_day")
                        if boot_day != today.isoformat():
                            await self.run_bootstrap_window(today, stop_at_time=_BOOTSTRAP_END)
                    elif cur_time >= _EOD_TIME:
                        run = await self._repo.get_run(today)
                        if run is None or run.get("eod_status") is None:
                            await self.run_eod_update_and_grade(today)
                    else:
                        sleep_for = _seconds_until_next_checkpoint(cur_time)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.exception("PreopenService loop error: %s", redact_secrets(str(exc)))

            try:
                await asyncio.wait_for(self._stop_event.wait(), timeout=sleep_for)
            except asyncio.TimeoutError:
                continue

    async def _fetch_missing_history(
        self,
        equities,
        nifty_key: str | None,
        trading_day: date,
        *,
        stop_at_time: time | None = None,
        max_instruments: int | None = None,
        daily_fetcher=None,
    ) -> dict[str, int]:
        """Fetch missing daily OHLCV history with PRIORITY_NORMAL pacing and single-query resume."""
        fetch_fn = daily_fetcher or get_daily_candles
        target_end = trading_day - timedelta(days=1)
        start_day = target_end - timedelta(days=_DEFAULT_BOOTSTRAP_CALENDAR_DAYS)
        summary = await self._repo.get_latest_bar_summary()

        failed_day, failed_keys = self._failed_bootstrap_today
        if failed_day != trading_day:
            failed_keys = set()
            self._failed_bootstrap_today = (trading_day, failed_keys)

        targets: list[tuple[str, str]] = []
        if nifty_key:
            targets.append((nifty_key, _NIFTY_INDEX_NAME))
        targets.extend((eq.instrument_key, eq.symbol) for eq in equities)

        missing: list[tuple[str, str, date]] = []
        for key, sym in targets:
            if key in failed_keys:
                continue
            info = summary.get(key)
            if info is not None:
                latest_d, bar_count = info
                if bar_count >= _MIN_COMPLETE_BARS and latest_d >= target_end - timedelta(days=4):
                    continue
                fetch_from = start_day if bar_count < _MIN_COMPLETE_BARS else max(start_day, latest_d + timedelta(days=1))
            else:
                fetch_from = start_day
            if fetch_from <= target_end:
                missing.append((key, sym, fetch_from))

        if not missing:
            return {"fetched": 0, "failed": 0, "remaining": 0, "bars": 0}

        batch = missing[:max_instruments] if max_instruments is not None and max_instruments > 0 else missing
        fetched = 0
        failed = 0
        total_bars = 0
        processed = 0

        with use_request_priority(PRIORITY_NORMAL):
            for key, sym, fetch_from in batch:
                if self._stop_event.is_set():
                    break
                if stop_at_time is not None:
                    now_t = to_ist(self._clock()).timetz().replace(tzinfo=None)
                    if now_t >= stop_at_time:
                        break
                processed += 1
                try:
                    candles = await fetch_fn(self._client, key, fetch_from, target_end)
                except (UpstoxAPIError, DataValidationError) as exc:
                    failed += 1
                    failed_keys.add(key)
                    logger.warning("Pre-open bootstrap failed for %s (%s): %s", sym, key, redact_secrets(str(exc)))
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
                total_bars += await self._repo.upsert_daily_bars(bars)
                fetched += 1

        remaining = max(0, len(missing) - processed)
        return {"fetched": fetched, "failed": failed, "remaining": remaining, "bars": total_bars}

    async def _rebuild_baselines_for_day(self, equities, nifty_key: str | None, as_of_day: date) -> int:
        hist_start = as_of_day - timedelta(days=360)
        bars_by_key = await self._repo.get_all_daily_bars_by_key(
            from_date=hist_start, up_to_date=as_of_day
        )
        nifty_hist = bars_by_key.get(nifty_key, []) if nifty_key else []
        new_baselines: list[PreopenBaseline] = []
        for eq in equities:
            hist = bars_by_key.get(eq.instrument_key)
            if not hist:
                continue
            bl = compute_preopen_baseline(
                eq.instrument_key,
                eq.symbol,
                hist,
                nifty_hist,
                as_of_date=as_of_day,
                is_fno_eligible=eq.is_fno_eligible,
                tick_size=eq.tick_size,
                sector=eq.sector,
            )
            if bl is not None:
                new_baselines.append(bl)
        return await self._repo.save_baselines(as_of_day, new_baselines)

    async def run_calibration(
        self,
        trading_day: date,
        *,
        equities=None,
        nifty_key: str | None = None,
        min_sample: int = 100,
    ) -> dict[str, Any]:
        """Run O(N*D) walk-forward backtest in a worker thread, write JSON atomically, notify once."""
        await self.initialize()
        if equities is None or nifty_key is None:
            loaded_eq, idx_map = self._load_universe(trading_day)
            if equities is None:
                equities = loaded_eq
            if nifty_key is None:
                nifty_key = idx_map.get(_NIFTY_INDEX_NAME)

        bars_by_key = await self._repo.get_all_daily_bars_by_key()
        fno_keys = {eq.instrument_key for eq in equities if eq.is_fno_eligible}
        symbols_by_key = {eq.instrument_key: eq.symbol for eq in equities}
        tick_by_key = {eq.instrument_key: eq.tick_size for eq in equities}

        report = await asyncio.to_thread(
            run_walkforward_backtest,
            settings=self._settings,
            bars_by_key=bars_by_key,
            nifty_key=nifty_key,
            fno_keys=fno_keys,
            symbols_by_key=symbols_by_key,
            tick_by_key=tick_by_key,
            min_sample=min_sample,
        )
        write_calibration_atomic(self._settings.preopen_calibration_path, report)
        await self._repo.set_meta("last_calibration_day", trading_day.isoformat())
        if self._send_digest is not None:
            await self._send_digest(format_calibration_summary(report))
        return report

    async def run_bootstrap_window(
        self,
        trading_day: date,
        *,
        stop_at_time: time | None = _BOOTSTRAP_END,
        max_instruments: int | None = None,
        daily_fetcher=None,
        min_calibration_sample: int = 100,
    ) -> dict[str, Any]:
        """Resumably fetch missing history in midday pause; auto-calibrate once complete."""
        await self.initialize()
        equities, index_by_name = self._load_universe(trading_day)
        if not equities:
            return {"status": "MISSING_BOD", "fetched": 0, "failed": 0, "remaining": 0, "calibrated": False}
        nifty_key = index_by_name.get(_NIFTY_INDEX_NAME)
        res = await self._fetch_missing_history(
            equities,
            nifty_key,
            trading_day,
            stop_at_time=stop_at_time,
            max_instruments=max_instruments,
            daily_fetcher=daily_fetcher,
        )
        calibrated = False
        baselines_saved = 0
        if res["remaining"] == 0:
            await self._repo.set_meta("last_bootstrap_complete_day", trading_day.isoformat())
            as_of = trading_day - timedelta(days=1)
            if res["fetched"] > 0:
                baselines_saved = await self._rebuild_baselines_for_day(equities, nifty_key, as_of)
            last_cal = await self._repo.get_meta("last_calibration_day")
            needs_cal = (
                (not self._settings.preopen_calibration_path.is_file() or last_cal is None)
                and await self._repo.get_trading_day_count() >= _CALIBRATION_MIN_DAYS
            )
            if needs_cal:
                await self.run_calibration(
                    trading_day,
                    equities=equities,
                    nifty_key=nifty_key,
                    min_sample=min_calibration_sample,
                )
                calibrated = True
        return {
            "status": "COMPLETED" if res["remaining"] == 0 else "PARTIAL",
            **res,
            "baselines_saved": baselines_saved,
            "calibrated": calibrated,
        }

    async def run_morning_scan(
        self,
        trading_day: date,
        *,
        wait_until_dispatch: bool = True,
    ) -> dict[str, Any]:
        """Run the batch pre-open scan for all cached NSE_EQ baselines and send Top 0-8 at 09:10 IST."""
        await self.initialize()
        as_of_date, baselines = await self._repo.load_latest_baselines(trading_day)
        _, index_by_name = self._load_universe(trading_day)

        nifty_key = index_by_name.get(_NIFTY_INDEX_NAME)
        needed_sectors = {b.sector for b in baselines if b.sector}
        sector_keys_by_name = {
            name: index_by_name[name] for name in needed_sectors if name in index_by_name
        }

        query_keys = [b.instrument_key for b in baselines]
        if nifty_key:
            query_keys.append(nifty_key)
        query_keys.extend(sector_keys_by_name.values())

        quotes_by_key = await get_full_quotes_batched(self._client, query_keys) if query_keys else {}
        nifty_quote = quotes_by_key.get(nifty_key) if nifty_key else None
        sector_quotes = {
            name: quotes_by_key[key]
            for name, key in sector_keys_by_name.items()
            if key in quotes_by_key
        }

        calibration = load_calibration(self._settings.preopen_calibration_path)
        blocked_symbols = load_event_blocklist(self._settings.event_blocklist_path, trading_day)
        banned_symbols = self._banned_provider() if self._banned_provider is not None else None

        selected, all_evaluated = evaluate_preopen_universe(
            trading_day=trading_day,
            baselines=baselines,
            quotes_by_key=quotes_by_key,
            settings=self._settings,
            nifty_quote=nifty_quote,
            sector_quotes_by_name=sector_quotes,
            blocked_symbols=blocked_symbols,
            banned_symbols=banned_symbols,
            calibration=calibration,
            max_alerts=self._settings.preopen_max_alerts,
            require_calibration=self._settings.preopen_require_calibration,
            min_confidence=self._settings.preopen_min_confidence,
        )

        if wait_until_dispatch:
            target_dt = datetime.combine(trading_day, _DISPATCH_TIME, tzinfo=IST)
            remaining = (target_dt - to_ist(self._clock())).total_seconds()
            if 0 < remaining <= 120:
                await self._sleep(remaining)

        sent_at = to_ist(self._clock())
        digest = format_preopen_digest(
            trading_day=trading_day,
            candidates=selected,
            sent_at=sent_at,
            universe_scanned=len(baselines),
            eligible_count=len(all_evaluated),
            max_alerts=self._settings.preopen_max_alerts,
            min_confidence=self._settings.preopen_min_confidence,
            require_calibration=self._settings.preopen_require_calibration,
            calibration_loaded=calibration is not None,
        )
        self._last_digest_text = digest

        if self._send_digest is not None:
            await self._send_digest(digest)

        status = "SENT" if baselines else "NO_BASELINES"
        detail = {
            "baselines_as_of": as_of_date.isoformat() if as_of_date else None,
            "quotes_received": len(quotes_by_key),
            "evaluated": len(all_evaluated),
            "selected": len(selected),
            "calibration_loaded": calibration is not None,
        }
        await self._repo.record_morning_run(
            trading_day,
            status=status,
            universe_scanned=len(baselines),
            selected=selected,
            detail=detail,
        )
        self._last_status = {"enabled": True, "trading_day": trading_day.isoformat(), **detail}
        return self._last_status

    async def run_eod_update_and_grade(
        self,
        trading_day: date,
        *,
        daily_fetcher=None,
        min_calibration_sample: int = 100,
    ) -> dict[str, Any]:
        """Append today's daily OHLCV bars in 500-key batches, grade alerts, catch up missing stocks, and refresh."""
        await self.initialize()
        equities, index_by_name = self._load_universe(trading_day)
        if not equities:
            await self._repo.mark_eod_done(trading_day, "MISSING_BOD")
            return {"status": "MISSING_BOD", "bars_updated": 0, "baselines_saved": 0, "graded": 0, "calibrated": False}

        nifty_key = index_by_name.get(_NIFTY_INDEX_NAME)
        all_keys = [eq.instrument_key for eq in equities]
        if nifty_key:
            all_keys.append(nifty_key)

        daily_bars_map = await get_daily_ohlc_batched(self._client, all_keys, trading_day)
        bars_updated = await self._repo.upsert_daily_bars(list(daily_bars_map.values()))

        # Gently catch up a small batch of newly listed or previously missing stocks.
        catchup_res = await self._fetch_missing_history(
            equities,
            nifty_key,
            trading_day,
            max_instruments=_EOD_CATCHUP_MAX_MISSING,
            daily_fetcher=daily_fetcher,
        )

        # Grade today's ungraded pre-open alerts against 15:15 close vs 09:15 open.
        graded = 0
        ungraded = await self._repo.get_ungraded_alerts(trading_day)
        for alert in ungraded:
            key = str(alert["instrument_key"])
            direction = Direction(str(alert["direction"]))
            open_0915: float | None = None
            close_1515: float | None = None
            outcome_source = "daily_ohlc_fallback"
            try:
                bars_1m = await get_intraday_candles(
                    self._client, key, "minutes", 1, trading_day, trading_day
                )
                valid_1m = sorted(
                    (
                        b
                        for b in bars_1m
                        if to_ist(b.timestamp).date() == trading_day
                        and time(9, 15) <= to_ist(b.timestamp).timetz().replace(tzinfo=None) < time(15, 15)
                    ),
                    key=lambda b: b.timestamp,
                )
                if valid_1m:
                    open_0915 = float(valid_1m[0].open)
                    close_1515 = float(valid_1m[-1].close)
                    outcome_source = "1m_0915_to_1515"
            except Exception as exc:
                logger.warning("Pre-open 1m grading fetch failed for %s: %s", key, redact_secrets(str(exc)))

            if (open_0915 is None or close_1515 is None) and key in daily_bars_map:
                d_bar = daily_bars_map[key]
                open_0915 = float(d_bar.open)
                close_1515 = float(d_bar.close)
                outcome_source = "daily_ohlc_fallback"

            if open_0915 is not None and close_1515 is not None:
                if await self._repo.record_alert_grade(
                    trading_day,
                    key,
                    open_0915=open_0915,
                    close_1515=close_1515,
                    direction=direction,
                    outcome_source=outcome_source,
                ):
                    graded += 1

        baselines_saved = await self._rebuild_baselines_for_day(equities, nifty_key, trading_day)

        # Auto-calibrate weekly (Friday EOD) or if calibration JSON is missing and history >= 35 days.
        calibrated = False
        last_cal = await self._repo.get_meta("last_calibration_day")
        is_friday = trading_day.weekday() == 4
        cal_missing = not self._settings.preopen_calibration_path.is_file()
        if last_cal != trading_day.isoformat() and (is_friday or cal_missing):
            if await self._repo.get_trading_day_count() >= _CALIBRATION_MIN_DAYS:
                await self.run_calibration(
                    trading_day,
                    equities=equities,
                    nifty_key=nifty_key,
                    min_sample=min_calibration_sample,
                )
                calibrated = True

        await self._repo.mark_eod_done(trading_day, "COMPLETED")
        return {
            "status": "COMPLETED",
            "bars_updated": bars_updated,
            "catchup_fetched": catchup_res["fetched"],
            "baselines_saved": baselines_saved,
            "graded": graded,
            "calibrated": calibrated,
        }
