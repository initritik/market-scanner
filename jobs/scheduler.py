"""APScheduler 3.x AsyncIOScheduler orchestration for all market-scanner jobs."""

from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import Awaitable, Callable, Collection
from datetime import date, datetime, time, timedelta
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

from apscheduler.schedulers.asyncio import AsyncIOScheduler
from apscheduler.triggers.cron import CronTrigger

from alerts.telegram_bot import ScannerTelegramBot
from common.clock import is_weekday, now_ist, to_ist
from common.errors import UpstoxAuthenticationError
from common.logging_config import redact_secrets
from common.models import Candle, Section, Signal
from config import PROJECT_ROOT, Settings
from jobs.grading import SignalGrader
from storage.db import Database
from storage.repositories import ScannerRepository

logger = logging.getLogger(__name__)

IST_ZONE = ZoneInfo("Asia/Kolkata")
_FNO_POLL_START_TIME = time(9, 20)
_FNO_POLL_STOP_TIME = time(15, 0)


def _default_holiday_checker(cache_dir: Path) -> Callable[[date], Awaitable[bool]]:
    async def _is_holiday(trading_day: date) -> bool:
        path = cache_dir / f"holidays_{trading_day.year}.json"
        if not path.is_file():
            return False
        try:
            payload = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            return False
        holidays = payload.get("holidays") if isinstance(payload, dict) else None
        return isinstance(holidays, dict) and trading_day.isoformat() in holidays

    return _is_holiday


def _next_intraday_bucket(
    now_ist_dt: datetime,
    *,
    market_open: time,
    market_close: time,
    interval_minutes: int,
    wake_offset_seconds: float,
) -> tuple[datetime, datetime, datetime]:
    """Return ``(bucket_start, bucket_end, wake_at)`` for the next bucket whose wake time is strictly after ``now_ist_dt``."""
    now_dt = to_ist(now_ist_dt)
    wake_offset = timedelta(seconds=max(0.0, wake_offset_seconds))
    step = timedelta(minutes=interval_minutes)
    day = now_dt.date()

    for _ in range(14):
        if is_weekday(day):
            anchor = datetime.combine(day, market_open, tzinfo=IST_ZONE)
            close_dt = datetime.combine(day, market_close, tzinfo=IST_ZONE)
            if now_dt < anchor + step + wake_offset:
                bucket_start = anchor
                bucket_end = anchor + step
                if bucket_end <= close_dt:
                    return bucket_start, bucket_end, bucket_end + wake_offset
            else:
                elapsed_s = (now_dt - wake_offset - anchor).total_seconds()
                k = int(elapsed_s // (interval_minutes * 60)) + 1
                if k < 1:
                    k = 1
                bucket_end = anchor + timedelta(minutes=k * interval_minutes)
                while bucket_end + wake_offset <= now_dt:
                    bucket_end += step
                if bucket_end <= close_dt:
                    return bucket_end - step, bucket_end, bucket_end + wake_offset
        day += timedelta(days=1)

    # Defensive fallback (unreachable on calendar with weekdays).
    anchor = datetime.combine(now_dt.date() + timedelta(days=1), market_open, tzinfo=IST_ZONE)
    return anchor, anchor + step, anchor + step + wake_offset


class ScannerScheduler:
    """Coordinates scheduled jobs and event-driven 1m intraday scanning in IST."""

    def __init__(
        self,
        settings: Settings,
        database: Database,
        repository: ScannerRepository,
        *,
        premarket_job: Callable[[], Awaitable[dict[str, Any]]] | None = None,
        ban_retry_job: Callable[[], Awaitable[Any]] | None = None,
        start_stream_job: Callable[[], Awaitable[None]] | None = None,
        stop_stream_job: Callable[[], Awaitable[None]] | None = None,
        fno_contract_warmup_job: Callable[[], Awaitable[Any]] | None = None,
        fno_poll_job: Callable[[], Awaitable[list[Signal]]] | None = None,
        fno_candle_handler: Callable[[Candle], Awaitable[None]] | None = None,
        swing_gap_job: Callable[[], Awaitable[None]] | None = None,
        swing_scan_job: Callable[[], Awaitable[list[Signal]]] | None = None,
        readiness_check_job: Callable[[], Awaitable[Any]] | None = None,
        backup_job: Callable[[], Awaitable[Any]] | None = None,
        top_opportunities_job: Callable[[], Awaitable[Any]] | None = None,
        intraday_candle_handler: Callable[[Candle], Awaitable[Signal | None]] | None = None,
        intraday_bucket_handler: Callable[[datetime, datetime], Awaitable[dict[str, Any]]] | None = None,
        trade_action_handler: Callable[[Candle], Awaitable[None]] | None = None,
        has_open_positions_checker: Callable[[], Awaitable[bool]] | None = None,
        stream_needed_for_open_positions: bool = False,
        grader: SignalGrader | None = None,
        telegram_bot: ScannerTelegramBot | None = None,
        holiday_checker: Callable[[date], Awaitable[bool]] | None = None,
        cache_dir: Path | None = None,
        clock: Callable[[], datetime] = now_ist,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
        misfire_grace_time: int = 120,
    ) -> None:
        self._settings = settings
        self._db = database
        self._repo = repository
        self._premarket_job = premarket_job
        self._ban_retry_job = ban_retry_job
        self._start_stream_job = start_stream_job
        self._stop_stream_job = stop_stream_job
        self._fno_contract_warmup_job = fno_contract_warmup_job
        self._fno_poll_job = fno_poll_job
        self._fno_candle_handler = fno_candle_handler
        self._swing_gap_job = swing_gap_job
        self._swing_scan_job = swing_scan_job
        self._readiness_check_job = readiness_check_job
        self._backup_job = backup_job
        self._top_opportunities_job = top_opportunities_job
        self._intraday_candle_handler = intraday_candle_handler
        self._intraday_bucket_handler = intraday_bucket_handler
        self._trade_action_handler = trade_action_handler
        self._has_open_positions_checker = has_open_positions_checker
        self._stream_needed_for_open_positions = bool(stream_needed_for_open_positions)
        self._alerted_job_failures: set[tuple[str, str]] = set()
        self._grader = grader
        self._telegram_bot = telegram_bot
        self._clock = clock
        self._sleep = sleep
        self._misfire_grace_time = misfire_grace_time
        self._holiday_checker = holiday_checker or _default_holiday_checker(
            cache_dir or (PROJECT_ROOT / "storage" / "cache")
        )

        self._scheduler = AsyncIOScheduler(
            timezone=IST_ZONE,
            job_defaults={
                "max_instances": 1,
                "coalesce": True,
                "misfire_grace_time": misfire_grace_time,
            },
        )
        self._configured = False
        self._fno_poll_task: asyncio.Task[None] | None = None
        self._fno_poll_lock = asyncio.Lock()
        self._intraday_bucket_task: asyncio.Task[None] | None = None
        self._processed_intraday_buckets: set[tuple[date, datetime]] = set()

    def _cron(self, hour: int, minute: int) -> CronTrigger:
        return CronTrigger(
            day_of_week="mon-fri",
            hour=hour,
            minute=minute,
            timezone=IST_ZONE,
        )

    def configure(self) -> None:
        """Register enabled Monday-Friday IST scheduled jobs with max_instances=1."""
        if self._configured:
            return

        stream_enabled = self._settings.needs_stream or self._stream_needed_for_open_positions
        candidates: tuple[tuple[bool, str, int, int, Callable[[], Awaitable[Any]]], ...] = (
            (self._settings.needs_premarket, "PREMARKET_INGESTION", 8, 45, self._run_premarket),
            (self._settings.needs_ban_list, "FNO_BAN_RETRY_0900", 9, 0, self._run_ban_retry_0900),
            (
                stream_enabled,
                "START_WEBSOCKET_STREAM",
                self._settings.stream_start_time.hour,
                self._settings.stream_start_time.minute,
                self._run_start_stream,
            ),
            (self._settings.needs_ban_list, "FNO_BAN_RETRY_0910", 9, 10, self._run_ban_retry_0910),
            (True, "READINESS_CHECK", 9, 12, self._run_readiness_check),
            (
                self._settings.needs_fno_warmup,
                "FNO_CONTRACT_WARMUP",
                self._settings.fno_contract_warmup_time.hour,
                self._settings.fno_contract_warmup_time.minute,
                self._run_fno_contract_warmup,
            ),
            (self._settings.option_chain_alert_active, "START_FNO_POLLING", 9, 20, self._run_start_fno_polling),
            (self._settings.swing_alert_active, "SWING_GAP_INVALIDATION", 9, 25, self._run_swing_gap_invalidation),
            (True, "MIS_SQUAREOFF_REMINDER", 15, 5, self._run_squareoff_reminder),
            (stream_enabled, "STOP_MARKET_STREAM", 15, 30, self._run_stop_stream),
            (self._settings.swing_alert_active, "SWING_EOD_SCAN", 15, 45, self._run_swing_eod_scan),
            (True, "DAILY_SIGNAL_GRADING_AND_REPORT", 15, 50, self._run_daily_grading_and_report),
            (True, "DAILY_DATABASE_BACKUP", 15, 55, self._run_daily_backup),
            (True, "FINAL_DATABASE_CHECKPOINT", 16, 25, self._run_final_checkpoint),
        )

        for enabled, job_id, hour, minute, handler in candidates:
            if not enabled:
                continue
            self._scheduler.add_job(
                handler,
                trigger=self._cron(hour, minute),
                id=job_id,
                name=job_id,
                replace_existing=True,
                max_instances=1,
                coalesce=True,
                misfire_grace_time=self._misfire_grace_time,
            )

        if self._settings.intraday_alert_active and self._settings.intraday_interval_minutes == 1:
            self._scheduler.add_job(
                self._run_top_opportunities,
                trigger=CronTrigger(
                    day_of_week="mon-fri",
                    hour="9-14",
                    minute="0,15,30,45",
                    timezone=IST_ZONE,
                ),
                id="TOP_OPPORTUNITIES_DIGEST",
                name="TOP_OPPORTUNITIES_DIGEST",
                replace_existing=True,
                max_instances=1,
                coalesce=True,
                misfire_grace_time=self._misfire_grace_time,
            )

        self._configured = True

    async def _is_stream_needed(self) -> bool:
        """Return True if any section or open trade/expiry position needs the WebSocket stream."""
        if self._settings.needs_stream:
            return True
        if self._has_open_positions_checker is not None:
            return bool(await self._has_open_positions_checker())
        return self._stream_needed_for_open_positions

    def start(self) -> None:
        """Configure (if needed) and start the AsyncIOScheduler."""
        if not self._configured:
            self.configure()
        if not self._scheduler.running:
            self._scheduler.start()
        if (
            self._settings.intraday_alert_active
            and self._settings.intraday_interval_minutes > 1
            and self._intraday_bucket_handler is not None
            and (self._intraday_bucket_task is None or self._intraday_bucket_task.done())
        ):
            self._intraday_bucket_task = asyncio.create_task(
                self._intraday_bucket_loop(), name="intraday-bucket-loop"
            )

    async def shutdown(self) -> None:
        """Stop bucket loop and F&O polling, shut down scheduler cleanly, and checkpoint SQLite."""
        await self._stop_intraday_bucket_loop()
        await self._stop_fno_polling()

        if self._scheduler.running:
            self._scheduler.shutdown(wait=True)

        try:
            await self._db.checkpoint()
        except RuntimeError:
            # Database already closed by caller.
            pass

    def get_registered_job_ids(self) -> list[str]:
        """Return IDs of all registered scheduled jobs."""
        return [job.id for job in self._scheduler.get_jobs()]

    async def is_holiday(self, trading_day: date) -> bool:
        """Return True if ``trading_day`` is an NSE trading holiday."""
        return await self._holiday_checker(trading_day)

    async def run_job_with_guard(
        self,
        job_name: str,
        coro_factory: Callable[[], Awaitable[Any]],
        *,
        check_holiday: bool = True,
        run_key: str | None = None,
        retry_statuses: Collection[str] = ("FAILED",),
    ) -> Any:
        """Run a scheduled job idempotently with holiday check and exception isolation."""
        current_ist = to_ist(self._clock())
        trading_day = current_ist.date()

        if not is_weekday(trading_day):
            return None
        if check_holiday and await self._holiday_checker(trading_day):
            logger.info("Skipping %s on NSE holiday %s.", job_name, trading_day.isoformat())
            return None

        deterministic_key = run_key or f"{job_name}:{trading_day.isoformat()}"
        job_id = await self._repo.start_job(
            job_name,
            deterministic_key,
            retry_statuses=retry_statuses,
        )
        if job_id is None:
            logger.info("Duplicate run prevented for %s (%s).", job_name, deterministic_key)
            return None

        try:
            outcome = await coro_factory()
            final_status = "COMPLETED"
            detail: dict[str, Any] = {"trading_day": trading_day.isoformat()}
            if job_name == "PREMARKET_INGESTION" and isinstance(outcome, dict):
                if outcome.get("token_expired"):
                    final_status = "TOKEN_EXPIRED"
                elif not outcome.get("market_open"):
                    final_status = "SKIPPED_WEEKEND" if not is_weekday(trading_day) else "SKIPPED_HOLIDAY"
            await self._repo.finish_job(job_id, final_status, detail)
            return outcome
        except Exception as exc:
            exc_type = type(exc).__name__
            safe_error = redact_secrets(str(exc))
            logger.exception("Scheduled job %s failed: %s", job_name, safe_error)
            await self._repo.finish_job(job_id, "FAILED", {"error": exc_type})
            alert_key = (deterministic_key, exc_type)
            if self._telegram_bot is not None and alert_key not in self._alerted_job_failures:
                skip_dup = (
                    job_name == "PREMARKET_INGESTION"
                    and await self._repo.get_job_status(f"premarket:{trading_day.isoformat()}") == "FAILED"
                ) or (
                    job_name == "SWING_EOD_SCAN"
                    and isinstance(exc, UpstoxAuthenticationError)
                )
                self._alerted_job_failures.add(alert_key)
                if not skip_dup:
                    try:
                        await self._telegram_bot.send_notification(
                            f"Scheduled job FAILED: {job_name} ({trading_day.isoformat()}): {exc_type}."
                        )
                    except Exception as notify_exc:
                        logger.error(
                            "Failed to send Telegram job-failure alert for %s: %s",
                            job_name,
                            redact_secrets(str(notify_exc)),
                        )
            return None

    # ------------------------------------------------------------------
    # Event-driven Intraday Handler (completed 1m candles only)
    # ------------------------------------------------------------------

    async def on_completed_candle(self, candle: Candle) -> Signal | None:
        """Dispatch completed 1m candles to F&O breakout trigger and IntradayScanner."""
        if candle.interval != "1m":
            return None
        ts_ist = to_ist(candle.timestamp)
        if not is_weekday(ts_ist.date()):
            return None
        if await self._holiday_checker(ts_ist.date()):
            return None

        alert_ts = ts_ist + timedelta(minutes=1)
        if alert_ts.date() != ts_ist.date():
            return None
        alert_time = alert_ts.timetz().replace(tzinfo=None)

        # Event-driven F&O breakout check runs across full 09:20-15:00 IST (incl. midday & indices).
        if (
            self._settings.fno_alert_active
            and self._fno_candle_handler is not None
            and _FNO_POLL_START_TIME <= alert_time <= _FNO_POLL_STOP_TIME
        ):
            try:
                await self._fno_candle_handler(candle)
            except Exception as exc:
                logger.exception("F&O candle handler failed: %s", redact_secrets(str(exc)))

        if alert_time < self._settings.intraday_start or alert_time > self._settings.intraday_end:
            return None

        # Open-trade advisories run regardless of INTRADAY_ALERT_ACTIVE, in the same time window.
        if self._trade_action_handler is not None:
            try:
                await self._trade_action_handler(candle)
            except Exception as exc:
                logger.exception("Trade action candle handler failed: %s", redact_secrets(str(exc)))

        if (
            not self._settings.intraday_alert_active
            or self._settings.intraday_interval_minutes > 1
            or self._intraday_candle_handler is None
        ):
            return None

        try:
            return await self._intraday_candle_handler(candle)
        except Exception as exc:
            logger.exception("Intraday candle handler failed: %s", redact_secrets(str(exc)))
            return None

    # ------------------------------------------------------------------
    # Clock-driven Intraday Bucket Loop (active when N > 1)
    # ------------------------------------------------------------------

    async def _stop_intraday_bucket_loop(self) -> None:
        task = self._intraday_bucket_task
        self._intraday_bucket_task = None
        if task is not None and not task.done():
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass

    def _is_bucket_emit_window(self, bucket_end: datetime) -> bool:
        bucket_end_time = to_ist(bucket_end).timetz().replace(tzinfo=None)
        if bucket_end_time < self._settings.intraday_start or bucket_end_time > self._settings.intraday_end:
            return False
        if (
            self._settings.intraday_midday_pause_enabled
            and self._settings.midday_start <= bucket_end_time < self._settings.midday_end
        ):
            return False
        or_end_time = (
            datetime.combine(bucket_end.date(), self._settings.market_open, tzinfo=IST_ZONE)
            + timedelta(minutes=15)
        ).timetz().replace(tzinfo=None)
        if bucket_end_time <= or_end_time and not self._settings.intraday_allow_pre_or_signals:
            return False
        return True

    async def _intraday_bucket_loop(self) -> None:
        if not self._settings.intraday_alert_active or self._settings.intraday_interval_minutes <= 1:
            return
        interval_minutes = self._settings.intraday_interval_minutes
        wake_offset_seconds = max(0.0, float(self._settings.candle_close_grace_seconds)) + 2.0

        while True:
            now_dt = to_ist(self._clock())
            bucket_start, bucket_end, wake_at = _next_intraday_bucket(
                now_dt,
                market_open=self._settings.market_open,
                market_close=self._settings.market_close,
                interval_minutes=interval_minutes,
                wake_offset_seconds=wake_offset_seconds,
            )
            bucket_key = (bucket_end.date(), bucket_end)
            if bucket_key in self._processed_intraday_buckets:
                step_dt = bucket_end + timedelta(seconds=wake_offset_seconds + 0.001)
                bucket_start, bucket_end, wake_at = _next_intraday_bucket(
                    step_dt,
                    market_open=self._settings.market_open,
                    market_close=self._settings.market_close,
                    interval_minutes=interval_minutes,
                    wake_offset_seconds=wake_offset_seconds,
                )
                bucket_key = (bucket_end.date(), bucket_end)

            sleep_seconds = max(0.0, (wake_at - now_dt).total_seconds())
            if sleep_seconds > 0:
                await self._sleep(sleep_seconds)

            cur_dt = to_ist(self._clock())
            if cur_dt < wake_at:
                # Guard against early wakeups without re-running or skipping buckets.
                continue
            if bucket_key in self._processed_intraday_buckets:
                continue
            self._processed_intraday_buckets.add(bucket_key)
            # Prune prior-day keys to keep memory bounded.
            today_key_day = bucket_end.date()
            if len(self._processed_intraday_buckets) > 512:
                self._processed_intraday_buckets = {
                    item for item in self._processed_intraday_buckets if item[0] == today_key_day
                }

            if not is_weekday(bucket_end.date()) or await self._holiday_checker(bucket_end.date()):
                continue

            if self._intraday_bucket_handler is not None:
                try:
                    await self._intraday_bucket_handler(bucket_start, bucket_end)
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    logger.exception(
                        "Intraday bucket handler failed (%s-%s): %s",
                        bucket_start.strftime("%H:%M"),
                        bucket_end.strftime("%H:%M"),
                        redact_secrets(str(exc)),
                    )

            if self._is_bucket_emit_window(bucket_end):
                await self._run_top_opportunities_for_bucket(bucket_end)

    async def _run_top_opportunities_for_bucket(self, bucket_end: datetime) -> Any:
        if not self._settings.intraday_alert_active or self._top_opportunities_job is None:
            return None
        trading_day = to_ist(bucket_end).date()
        slot = to_ist(bucket_end).strftime("%H%M")
        return await self.run_job_with_guard(
            "TOP_OPPORTUNITIES_DIGEST",
            self._top_opportunities_job,
            run_key=f"TOP_OPPORTUNITIES_DIGEST:{trading_day.isoformat()}:{slot}",
        )

    # ------------------------------------------------------------------
    # F&O Polling Task (09:20-15:00 IST, non-overlapping)
    # ------------------------------------------------------------------

    async def _stop_fno_polling(self) -> None:
        task = self._fno_poll_task
        self._fno_poll_task = None
        if task is not None and not task.done():
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass

    async def _fno_polling_loop(self) -> None:
        if not self._settings.option_chain_alert_active:
            return
        interval = max(180, min(300, int(self._settings.fno_poll_interval_seconds)))
        while True:
            cycle_start = to_ist(self._clock())
            if not is_weekday(cycle_start.date()):
                return
            current_time = cycle_start.timetz().replace(tzinfo=None)
            if current_time >= _FNO_POLL_STOP_TIME:
                logger.info("Stopping F&O polling loop at %s IST.", current_time.strftime("%H:%M"))
                return

            if self._fno_poll_job is not None and not self._fno_poll_lock.locked():
                async with self._fno_poll_lock:
                    try:
                        await self._fno_poll_job()
                    except Exception as exc:
                        logger.exception("F&O polling cycle failed: %s", redact_secrets(str(exc)))

            # Measure cadence from cycle START rather than sleeping a full interval after cycle end.
            cycle_end = to_ist(self._clock())
            elapsed = max(0.0, (cycle_end - cycle_start).total_seconds())
            remaining = max(0.0, interval - elapsed)
            logger.info(
                "F&O sweep cadence: elapsed=%.2fs, target_interval=%ds, sleep_remaining=%.2fs.",
                elapsed,
                interval,
                remaining,
            )
            if remaining > 0:
                await self._sleep(remaining)
            else:
                await asyncio.sleep(0)

    # ------------------------------------------------------------------
    # Scheduled Job Wrappers
    # ------------------------------------------------------------------

    async def _run_premarket(self) -> Any:
        if not self._settings.needs_premarket or self._premarket_job is None:
            return None
        return await self.run_job_with_guard(
            "PREMARKET_INGESTION",
            self._premarket_job,
            check_holiday=False,
            retry_statuses=("FAILED", "TOKEN_EXPIRED"),
        )

    async def _run_ban_retry_0900(self) -> Any:
        return await self._run_ban_retry("FNO_BAN_RETRY_0900")

    async def _run_ban_retry_0910(self) -> Any:
        return await self._run_ban_retry("FNO_BAN_RETRY_0910")

    async def _run_ban_retry(self, job_name: str) -> Any:
        if not self._settings.needs_ban_list or self._ban_retry_job is None:
            return None
        trading_day = to_ist(self._clock()).date()
        status = await self._repo.get_fno_ban_status(trading_day)
        if status["fetched_ok"]:
            return None
        # Premarket fetches the ban list near its end; do not race it while it is still running.
        premarket_status = await self._repo.get_job_status(f"PREMARKET_INGESTION:{trading_day.isoformat()}")
        if premarket_status == "RUNNING":
            return None
        return await self.run_job_with_guard(job_name, self._ban_retry_job)

    async def _run_start_stream(self, *, allow_restart: bool = False) -> Any:
        if self._start_stream_job is None or not await self._is_stream_needed():
            return None
        retry = ("FAILED", "COMPLETED") if allow_restart else ("FAILED",)
        return await self.run_job_with_guard(
            "START_WEBSOCKET_STREAM",
            self._start_stream_job,
            retry_statuses=retry,
        )

    async def _run_fno_contract_warmup(self) -> Any:
        if not self._settings.needs_fno_warmup or self._fno_contract_warmup_job is None:
            return None
        return await self.run_job_with_guard("FNO_CONTRACT_WARMUP", self._fno_contract_warmup_job)

    async def _run_start_fno_polling(self, *, allow_restart: bool = False) -> Any:
        if not self._settings.option_chain_alert_active:
            return None

        async def _launch() -> None:
            if self._fno_poll_task is not None and not self._fno_poll_task.done():
                return
            self._fno_poll_task = asyncio.create_task(self._fno_polling_loop(), name="fno-polling-loop")

        retry = ("FAILED", "COMPLETED") if allow_restart else ("FAILED",)
        return await self.run_job_with_guard(
            "START_FNO_POLLING",
            _launch,
            retry_statuses=retry,
        )

    async def _run_swing_gap_invalidation(self) -> Any:
        if not self._settings.swing_alert_active or self._swing_gap_job is None:
            return None
        return await self.run_job_with_guard("SWING_GAP_INVALIDATION", self._swing_gap_job)

    async def _run_squareoff_reminder(self) -> Any:
        async def _remind() -> None:
            intraday_trades = await self._repo.get_active_trades(section=Section.INTRADAY.value)
            fno_trades = await self._repo.get_active_trades(section=Section.FNO.value)
            combined = [*intraday_trades, *fno_trades]
            if self._telegram_bot is not None:
                await self._telegram_bot.send_squareoff_reminder(combined)

        return await self.run_job_with_guard("MIS_SQUAREOFF_REMINDER", _remind)

    async def _run_stop_stream(self) -> Any:
        if not await self._is_stream_needed():
            return None

        async def _stop() -> None:
            await self._stop_fno_polling()
            if self._stop_stream_job is not None:
                await self._stop_stream_job()

        return await self.run_job_with_guard("STOP_MARKET_STREAM", _stop)

    async def _run_swing_eod_scan(self) -> Any:
        if not self._settings.swing_alert_active or self._swing_scan_job is None:
            return None
        return await self.run_job_with_guard("SWING_EOD_SCAN", self._swing_scan_job)

    async def _run_daily_grading_and_report(self) -> Any:
        if self._grader is None:
            return None

        async def _grade_and_report() -> dict[str, Any]:
            trading_day = to_ist(self._clock()).date()
            await self._grader.grade_all(trading_day)
            summary = await self._grader.build_daily_summary(trading_day)
            if self._telegram_bot is not None:
                await self._telegram_bot.send_daily_summary(summary)
            return summary

        return await self.run_job_with_guard("DAILY_SIGNAL_GRADING_AND_REPORT", _grade_and_report)

    async def _run_readiness_check(self) -> Any:
        if self._readiness_check_job is None:
            return None
        return await self.run_job_with_guard("READINESS_CHECK", self._readiness_check_job)

    async def _run_daily_backup(self) -> Any:
        if self._backup_job is None:
            return None
        return await self.run_job_with_guard(
            "DAILY_DATABASE_BACKUP", self._backup_job, check_holiday=False
        )

    async def _run_final_checkpoint(self) -> Any:
        async def _checkpoint() -> None:
            await self._db.checkpoint()

        return await self.run_job_with_guard(
            "FINAL_DATABASE_CHECKPOINT", _checkpoint, check_holiday=False
        )

    async def _run_top_opportunities(self) -> Any:
        if not self._settings.intraday_alert_active or self._top_opportunities_job is None:
            return None
        current_ist = to_ist(self._clock())
        trading_day = current_ist.date()
        current_time = current_ist.timetz().replace(tzinfo=None)
        if current_time < self._settings.intraday_start or current_time > self._settings.intraday_end:
            return None
        # Keep 11:30 so signals from 11:15..11:29 are summarized; skip ticks inside midday pause.
        if (
            self._settings.intraday_midday_pause_enabled
            and self._settings.midday_start < current_time <= self._settings.midday_end
        ):
            return None
        slot = current_time.strftime("%H%M")
        return await self.run_job_with_guard(
            "TOP_OPPORTUNITIES_DIGEST",
            self._top_opportunities_job,
            run_key=f"TOP_OPPORTUNITIES_DIGEST:{trading_day.isoformat()}:{slot}",
        )
