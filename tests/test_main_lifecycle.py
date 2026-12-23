"""Lifecycle tests for main.py startup, runtime exception, SIGTERM, and graceful cleanup."""

from __future__ import annotations

import asyncio
import logging
import os
import signal
import sys
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

from datetime import timedelta

import pytest

from common.clock import current_trading_date
from config import Settings, load_settings
from main import ApplicationContext, build_application, run_application


def _temp_settings(tmp_path: Path, expires_at: str | None = None) -> Settings:
    default_expiry = f"{(current_trading_date() + timedelta(days=30)).isoformat()}T03:30:00+05:30"
    return load_settings(
        {
            "UPSTOX_ACCESS_TOKEN": "secret-token-xyz",
            "UPSTOX_TOKEN_EXPIRES_AT": expires_at or default_expiry,
            "TELEGRAM_BOT_TOKEN": "123456:ABCDEFGHijklmnopqrstuvwxyz12345",
            "TELEGRAM_CHAT_ID": "999999",
            "DATABASE_PATH": str(tmp_path / "storage" / "scanner.db"),
            "LOG_PATH": str(tmp_path / "logs" / "scanner.log"),
        }
    )


def _restore_logging() -> None:
    root = logging.getLogger()
    for handler in list(root.handlers):
        if getattr(handler, "_market_scanner_file_handler", False):
            root.removeHandler(handler)
            handler.close()


def _make_mock_context(settings: Settings, call_order: list[str]) -> ApplicationContext:
    def _record(name: str):
        async def _fn(*args, **kwargs):
            call_order.append(name)

        return AsyncMock(side_effect=_fn)

    def _record_sync(name: str):
        def _fn(*args, **kwargs):
            call_order.append(name)

        return MagicMock(side_effect=_fn)

    return ApplicationContext(
        settings=settings,
        database=SimpleNamespace(checkpoint=_record("db.checkpoint"), close=_record("db.close")),  # type: ignore[arg-type]
        repository=SimpleNamespace(),  # type: ignore[arg-type]
        upstox_client=SimpleNamespace(close=_record("upstox.close")),  # type: ignore[arg-type]
        telegram_bot=SimpleNamespace(
            start=_record("tg.start"),
            stop=_record("tg.stop"),
            send_notification=_record("tg.notify"),
        ),  # type: ignore[arg-type]
        aggregator=SimpleNamespace(),  # type: ignore[arg-type]
        stream_manager=SimpleNamespace(stop=_record("stream.stop")),  # type: ignore[arg-type]
        scheduler=SimpleNamespace(
            start=_record_sync("sched.start"),
            shutdown=_record("sched.shutdown"),
        ),  # type: ignore[arg-type]
        intraday_scanner=SimpleNamespace(),  # type: ignore[arg-type]
        swing_scanner=SimpleNamespace(),  # type: ignore[arg-type]
        fno_scanner=SimpleNamespace(),  # type: ignore[arg-type]
        grader=SimpleNamespace(),  # type: ignore[arg-type]
    )


@pytest.mark.asyncio
async def test_build_application_wires_all_components(tmp_path: Path) -> None:
    settings = _temp_settings(tmp_path)
    ctx = await build_application(settings)
    try:
        assert isinstance(ctx, ApplicationContext)
        assert settings.database_path.is_file()
        assert (settings.database_path.parent / "cache").is_dir()
        assert len(ctx.scheduler.get_registered_job_ids()) == 13
        assert ctx.telegram_bot._stream_manager is ctx.stream_manager
        assert ctx.telegram_bot._status_provider is not None
        initial_status = ctx.telegram_bot._status_provider()
        assert initial_status["upstox_auth_status"] == "CONFIGURED"
        assert initial_status["token_expiry_warning"] is False
        assert ctx.stream_manager.is_intraday_safe() is False
    finally:
        await ctx.scheduler.shutdown()
        await ctx.stream_manager.stop()
        await ctx.upstox_client.close()
        await ctx.database.close()
        _restore_logging()


@pytest.mark.asyncio
async def test_run_application_startup_shutdown_order_and_sigterm(tmp_path: Path) -> None:
    settings = _temp_settings(tmp_path)
    order: list[str] = []
    shutdown_event = asyncio.Event()

    async def builder(cfg: Settings) -> ApplicationContext:
        order.append("build")
        return _make_mock_context(cfg, order)

    async def trigger_sigterm() -> None:
        await asyncio.sleep(0.05)
        if sys.platform != "win32":
            os.kill(os.getpid(), signal.SIGTERM)
        else:
            handler = signal.getsignal(signal.SIGTERM)
            if callable(handler):
                handler(signal.SIGTERM, None)
            else:
                shutdown_event.set()

    try:
        trigger_task = asyncio.create_task(trigger_sigterm())
        await asyncio.wait_for(
            run_application(settings, shutdown_event=shutdown_event, context_builder=builder),
            timeout=10.0,
        )
        await asyncio.wait_for(trigger_task, timeout=5.0)

        assert order == [
            "build",
            "tg.start",
            "sched.start",
            "tg.notify",       # readiness message
            "sched.shutdown",  # 1. stop scheduler & wait
            "stream.stop",     # 2. disconnect stream
            "tg.notify",       # 3. shutdown notice
            "tg.stop",         # 4. stop polling & shutdown TG app
            "upstox.close",    # 5. close REST client
            "db.checkpoint",   # 6. checkpoint WAL
            "db.close",        # 7. close SQLite
        ]
    finally:
        _restore_logging()


@pytest.mark.asyncio
async def test_run_application_cleans_up_on_runtime_exception(tmp_path: Path) -> None:
    settings = _temp_settings(tmp_path)
    order: list[str] = []

    async def builder(cfg: Settings) -> ApplicationContext:
        ctx = _make_mock_context(cfg, order)
        ctx.telegram_bot.start = AsyncMock(side_effect=RuntimeError("tg init failed"))
        return ctx

    try:
        with pytest.raises(RuntimeError, match="tg init failed"):
            await run_application(settings, context_builder=builder)

        # Every resource teardown step still executes on fatal error
        assert "sched.shutdown" in order
        assert "stream.stop" in order
        assert "tg.stop" in order
        assert "upstox.close" in order
        assert "db.checkpoint" in order
        assert "db.close" in order
        assert order.index("sched.shutdown") < order.index("db.close")
    finally:
        _restore_logging()
