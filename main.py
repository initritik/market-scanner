"""Single asynchronous entry point and lifecycle coordinator for market-scanner."""

from __future__ import annotations

import asyncio
import logging
import signal
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from alerts.telegram_bot import ScannerTelegramBot
from common.clock import current_trading_date
from common.logging_config import configure_logging, redact_secrets
from common.models import Candle, Section
from common.rate_limiter import AsyncRateLimiter
from config import Settings, load_settings
from data.aggregator import CandleAggregator
from jobs.grading import SignalGrader
from jobs.premarket import _check_token_status, run_premarket
from jobs.scheduler import ScannerScheduler
from risk.portfolio import PortfolioRiskManager
from scanners.fno import FNOScanner
from scanners.intraday import IntradayScanner
from scanners.swing import SwingScanner
from storage.db import Database
from storage.repositories import ScannerRepository
from upstox.candles import get_daily_candles, get_intraday_candles
from upstox.rest_client import UpstoxRestClient
from upstox.stream_manager import StreamManager

logger = logging.getLogger(__name__)


@dataclass
class ApplicationContext:
    """Container holding all wired runtime services for the scanner process."""

    settings: Settings
    database: Database
    repository: ScannerRepository
    upstox_client: UpstoxRestClient
    telegram_bot: ScannerTelegramBot
    aggregator: CandleAggregator
    stream_manager: StreamManager
    scheduler: ScannerScheduler
    intraday_scanner: IntradayScanner
    swing_scanner: SwingScanner
    fno_scanner: FNOScanner
    grader: SignalGrader


def _flush_log_handlers() -> None:
    root = logging.getLogger()
    for handler in list(root.handlers):
        try:
            handler.flush()
        except Exception:
            pass


def _register_signal_handlers(
    loop: asyncio.AbstractEventLoop,
    shutdown_event: asyncio.Event,
) -> list[tuple[signal.Signals, Any]]:
    """Register SIGINT and SIGTERM handlers safely across Unix and Windows."""
    previous: list[tuple[signal.Signals, Any]] = []

    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, shutdown_event.set)
        except (NotImplementedError, RuntimeError, ValueError):
            try:
                old_handler = signal.getsignal(sig)
                signal.signal(sig, lambda signum, frame, ev=shutdown_event: loop.call_soon_threadsafe(ev.set))
                previous.append((sig, old_handler))
            except (ValueError, OSError):
                # Not in main thread or signal unsupported on this platform.
                pass

    return previous


def _restore_signal_handlers(previous: list[tuple[signal.Signals, Any]]) -> None:
    for sig, handler in previous:
        try:
            signal.signal(sig, handler)
        except (ValueError, OSError):
            pass


async def build_application(settings: Settings) -> ApplicationContext:
    """Initialize storage, clients, scanners, aggregator, bot, stream manager, and scheduler."""
    # 1. Ensure storage and cache directories exist.
    db_path = Path(settings.database_path)
    cache_dir = db_path.parent / "cache"
    db_path.parent.mkdir(parents=True, exist_ok=True)
    cache_dir.mkdir(parents=True, exist_ok=True)

    # 2. Initialize SQLite database and repository.
    database = Database(db_path)
    await database.initialize()
    repository = ScannerRepository(database)

    # 3. Shared rate limiter + Upstox REST client (Analytics Token, no OAuth).
    rate_limiter = AsyncRateLimiter(settings.api_min_interval_seconds)
    upstox_client = UpstoxRestClient(settings, rate_limiter=rate_limiter)

    # 4. Risk manager & memory-efficient CandleAggregator.
    risk_manager = PortfolioRiskManager(repository, settings)
    aggregator = CandleAggregator(
        market_open=settings.market_open,
        market_close=settings.market_close,
    )

    # Shared runtime state updated by pre-market job and read by /status.
    token_expired, token_warning, _days_left = _check_token_status(settings, current_trading_date())
    initial_auth_status = (
        "EXPIRED" if token_expired else ("EXPIRING_SOON" if token_warning else "CONFIGURED")
    )
    runtime_state: dict[str, Any] = {
        "premarket_status": "PENDING",
        "token_expiry_warning": token_warning,
        "upstox_auth_status": initial_auth_status,
        "fno_freshness": "PENDING",
        "fno_enabled": not token_expired,
        "banned_symbols": set(),
    }
    shutting_down = False
    scheduler_ref: dict[str, ScannerScheduler] = {}
    pending_tasks: set[asyncio.Task[Any]] = set()

    def _track_task(coro: Awaitable[Any], *, name: str) -> None:
        if shutting_down:
            return
        task = asyncio.create_task(coro, name=name)  # type: ignore[arg-type]
        pending_tasks.add(task)
        task.add_done_callback(pending_tasks.discard)

    # 5. Telegram bot (wired before StreamManager so notify callback is available).
    telegram_bot = ScannerTelegramBot(
        settings,
        repository,
        risk_manager,
        status_provider=lambda: dict(runtime_state),
    )

    # 6. Candle completion dispatcher -> IntradayScanner (completed 15m bars only).
    async def _on_candles_emitted(candles: list[Candle]) -> None:
        if shutting_down:
            return
        sched = scheduler_ref.get("scheduler")
        for bar in candles:
            if bar.interval == "15m" and sched is not None:
                await sched.on_completed_candle(bar)

    # 7. Real-time WebSocket StreamManager.
    stream_manager = StreamManager(
        settings,
        aggregator,
        notify=telegram_bot.send_notification,
        on_candles=_on_candles_emitted,
    )
    telegram_bot._stream_manager = stream_manager

    # 8. Scanner engines & grading engine.
    intraday_scanner = IntradayScanner(
        settings,
        repository,
        risk_manager,
        feed_is_safe=stream_manager.is_intraday_safe,
    )
    swing_scanner = SwingScanner(settings, repository, risk_manager)
    fno_scanner = FNOScanner(
        settings,
        repository,
        risk_manager,
        rest_client=upstox_client,
    )
    grader = SignalGrader(
        settings,
        repository,
        intraday_1m_fetcher=lambda sig, day: get_intraday_candles(
            upstox_client, sig.instrument_key, "minutes", 1, day, day
        ),
        daily_candles_fetcher=lambda sig, start, end: get_daily_candles(
            upstox_client, sig.instrument_key, start, end
        ),
    )

    # 9. Scheduler job callbacks.
    async def _premarket_job() -> dict[str, Any]:
        result = await run_premarket(
            settings,
            upstox_client,
            repository,
            telegram_bot.send_notification,
            cache_dir=cache_dir,
        )
        runtime_state["premarket_status"] = "COMPLETED" if result.get("market_open") else "CLOSED"
        runtime_state["token_expiry_warning"] = bool(result.get("token_expiry_warning"))
        if result.get("token_expired"):
            runtime_state["upstox_auth_status"] = "EXPIRED"
        elif result.get("token_expiry_warning"):
            runtime_state["upstox_auth_status"] = "EXPIRING_SOON"
        else:
            runtime_state["upstox_auth_status"] = "OK"
        runtime_state["fno_enabled"] = bool(result.get("fno_enabled", False))
        runtime_state["banned_symbols"] = set(result.get("banned_symbols") or ())
        return result

    async def _start_stream_job() -> None:
        if shutting_down:
            return
        active_instruments = await repository.get_active_instruments()
        keys = [inst.instrument_key for inst in active_instruments]
        if keys:
            await stream_manager.start(keys)

    async def _stop_stream_job() -> None:
        await stream_manager.stop()

    async def _fno_poll_job():
        if shutting_down:
            return []
        active_eq = await repository.get_active_instruments(segment="NSE_EQ")
        active_idx = await repository.get_active_instruments(segment="NSE_INDEX")
        underlyings = [*active_idx, *active_eq]
        signals = await fno_scanner.poll_all(underlyings)
        runtime_state["fno_freshness"] = "FRESH"
        for sig in signals:
            await telegram_bot.send_signal(sig)
        return signals

    async def _swing_gap_job() -> None:
        if shutting_down:
            return
        swing_signals = await repository.get_ungraded_signals(Section.SWING)
        for sig in swing_signals:
            latest = aggregator.get_latest_price(sig.instrument_key)
            if latest is not None:
                await swing_scanner.validate_morning_gap(sig, latest)

    async def _swing_scan_job():
        if shutting_down:
            return []
        active_eq = await repository.get_active_instruments(segment="NSE_EQ")
        signals = await swing_scanner.scan_all(active_eq)
        for sig in signals:
            await telegram_bot.send_signal(sig)
        return signals

    async def _intraday_candle_handler(candle: Candle):
        if shutting_down:
            return None
        inst = await repository.get_instrument(candle.instrument_key)
        if inst is None:
            return None

        trading_day = current_trading_date()
        baseline = await repository.get_daily_baseline(inst.instrument_key, trading_day) or {}
        opening_range = aggregator.get_opening_range(inst.instrument_key)
        if opening_range is not None:
            baseline["orh"] = opening_range["high"]
            baseline["orl"] = opening_range["low"]

        latest_price = aggregator.get_latest_price(inst.instrument_key)
        if latest_price is not None:
            actions = await risk_manager.evaluate_trade_actions({inst.instrument_key: latest_price})
            for action in actions:
                await telegram_bot.notify_trade_action(action)

        signal = await intraday_scanner.evaluate_completed_candle(
            instrument=inst,
            candle=candle,
            baseline=baseline,
            index_state={},
            sector_state={},
            futures_state={},
        )
        if signal is not None:
            await telegram_bot.send_signal(signal)
        return signal

    scheduler = ScannerScheduler(
        settings,
        database,
        repository,
        premarket_job=_premarket_job,
        start_stream_job=_start_stream_job,
        stop_stream_job=_stop_stream_job,
        fno_poll_job=_fno_poll_job,
        swing_gap_job=_swing_gap_job,
        swing_scan_job=_swing_scan_job,
        intraday_candle_handler=_intraday_candle_handler,
        grader=grader,
        telegram_bot=telegram_bot,
        cache_dir=cache_dir,
    )
    scheduler.configure()
    scheduler_ref["scheduler"] = scheduler

    return ApplicationContext(
        settings=settings,
        database=database,
        repository=repository,
        upstox_client=upstox_client,
        telegram_bot=telegram_bot,
        aggregator=aggregator,
        stream_manager=stream_manager,
        scheduler=scheduler,
        intraday_scanner=intraday_scanner,
        swing_scanner=swing_scanner,
        fno_scanner=fno_scanner,
        grader=grader,
    )


async def _shutdown_application(ctx: ApplicationContext, *, send_notice: bool = True) -> None:
    """Execute the deterministic shutdown sequence without leaving open resources."""
    # 1-3. Stop APScheduler and wait for any running jobs.
    try:
        await ctx.scheduler.shutdown()
    except Exception as exc:
        logger.error("Error shutting down scheduler: %s", redact_secrets(str(exc)))

    # 4. Disconnect MarketDataStreamerV3.
    try:
        await ctx.stream_manager.stop()
    except Exception as exc:
        logger.error("Error stopping stream manager: %s", redact_secrets(str(exc)))

    # 5. Send optional Telegram shutdown notification.
    if send_notice:
        try:
            await ctx.telegram_bot.send_notification("market-scanner shutting down gracefully.")
        except Exception as exc:
            logger.error("Error sending shutdown notification: %s", redact_secrets(str(exc)))

    # 6-8. Stop Telegram polling, stop, and shut down Application.
    try:
        await ctx.telegram_bot.stop()
    except Exception as exc:
        logger.error("Error stopping Telegram bot: %s", redact_secrets(str(exc)))

    # 9. Close Upstox REST client.
    try:
        await ctx.upstox_client.close()
    except Exception as exc:
        logger.error("Error closing Upstox REST client: %s", redact_secrets(str(exc)))

    # 10-11. Checkpoint SQLite WAL and close SQLite connection.
    try:
        await ctx.database.checkpoint()
    except Exception as exc:
        logger.error("Error checkpointing SQLite WAL: %s", redact_secrets(str(exc)))
    try:
        await ctx.database.close()
    except Exception as exc:
        logger.error("Error closing SQLite database: %s", redact_secrets(str(exc)))

    # 12. Flush logging handlers.
    _flush_log_handlers()


async def run_application(
    settings: Settings | None = None,
    *,
    shutdown_event: asyncio.Event | None = None,
    context_builder: Callable[[Settings], Awaitable[ApplicationContext]] | None = None,
) -> None:
    """Start, run, and gracefully tear down the scanner on a single asyncio event loop."""
    resolved_settings = settings or load_settings()
    configure_logging(resolved_settings.log_path, resolved_settings.log_level)

    event = shutdown_event or asyncio.Event()
    loop = asyncio.get_running_loop()
    prev_handlers = _register_signal_handlers(loop, event)

    builder = context_builder or build_application
    ctx: ApplicationContext | None = None
    try:
        ctx = await builder(resolved_settings)
        await ctx.telegram_bot.start()
        ctx.scheduler.start()
        await ctx.telegram_bot.send_notification(
            "market-scanner online and ready (manual Kite execution only)."
        )
        await event.wait()
    except Exception as exc:
        logger.exception("Fatal runtime error in market-scanner: %s", redact_secrets(str(exc)))
        raise
    finally:
        _restore_signal_handlers(prev_handlers)
        if ctx is not None:
            await _shutdown_application(ctx, send_notice=True)
        else:
            _flush_log_handlers()


def main() -> None:
    """Application entry point — calls asyncio.run exactly once."""
    asyncio.run(run_application())


if __name__ == "__main__":
    main()
