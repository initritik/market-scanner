"""Tests for operational hardening: readiness check, failure/crash alerts, and SQLite backups."""

from __future__ import annotations

import json
import sqlite3
from collections import namedtuple
from datetime import date, datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock

import pytest

from common.clock import IST
from config import load_settings
from jobs.scheduler import ScannerScheduler
from main import _process_state_path, build_application, format_readiness_message
from storage.backup import backup_database
from storage.db import Database
from storage.repositories import ScannerRepository

_DAY = date(2026, 12, 21)
_DiskUsage = namedtuple("_DiskUsage", ["total", "used", "free"])


def _settings(tmp_path: Path, *, expires_at: str = "2027-01-20T03:30:00+05:30", cooldown: str = "900") -> Any:
    return load_settings(
        {
            "UPSTOX_ACCESS_TOKEN": "super-secret-upstox-tok",
            "UPSTOX_TOKEN_EXPIRES_AT": expires_at,
            "TELEGRAM_BOT_TOKEN": "123456:ABCDEFGHijklmnopqrstuvwxyz12345",
            "TELEGRAM_CHAT_ID": "999999",
            "DATABASE_PATH": str(tmp_path / "storage" / "ops.db"),
            "LOG_PATH": str(tmp_path / "logs" / "ops.log"),
            "BACKUP_RETENTION_COUNT": "7",
            "MIN_FREE_DISK_MB": "500",
            "CRASH_ALERT_COOLDOWN_SECONDS": cooldown,
        }
    )


@pytest.mark.asyncio
async def test_fetch_historical_1m_v2_fallback() -> None:
    from main import _fetch_historical_1m_with_v2_fallback

    calls: list[str] = []

    class FakeClient:
        async def get_json(self, path: str, params: Any = None) -> dict[str, Any]:
            calls.append(path)
            if path.startswith("/v3/"):
                return {"status": "success", "data": {"candles": []}}
            return {
                "status": "success",
                "data": {"candles": [["2026-12-29T15:29:00+05:30", 100.0, 101.0, 99.5, 100.5, 1234]]},
            }

    bars = await _fetch_historical_1m_with_v2_fallback(FakeClient(), "NSE_EQ|TEST", date(2026, 12, 29))  # type: ignore[arg-type]
    assert len(calls) == 2
    assert calls[0].startswith("/v3/historical-candle/")
    assert calls[1].startswith("/v2/historical-candle/") and "/1minute/2026-12-29/2026-12-29" in calls[1]
    assert len(bars) == 1 and bars[0].close == 100.5


def test_format_readiness_message_ok_and_issues_never_leaks_token() -> None:
    ok_msg = format_readiness_message(
        trading_day=_DAY,
        token_days_left=30,
        token_expired=False,
        premarket_status="COMPLETED",
        ban_status={"status": "OK", "fetched_ok": True, "count": 2},
        baseline_count=200,
        stream_connected=True,
    )
    assert "READINESS CHECK (2026-12-21 09:12 IST)" in ok_msg
    assert "Token Days Left: 30" in ok_msg
    assert "Premarket Status: COMPLETED" in ok_msg
    assert "F&O Ban List: OK (2 banned)" in ok_msg
    assert "Daily Baselines: 200" in ok_msg
    assert "Stream Connected: True" in ok_msg
    assert "Status: OK" in ok_msg
    assert "super-secret-upstox-tok" not in ok_msg

    bad_msg = format_readiness_message(
        trading_day=_DAY,
        token_days_left=-1,
        token_expired=True,
        premarket_status="FAILED",
        ban_status={"status": "MISSING", "fetched_ok": False, "count": 0},
        baseline_count=0,
        stream_connected=False,
    )
    assert "ISSUES:" in bad_msg
    assert "token expired" in bad_msg.lower()
    assert "Premarket status is FAILED" in bad_msg
    assert "F&O ban list unavailable" in bad_msg
    assert "No daily baselines" in bad_msg
    assert "NOT connected" in bad_msg


@pytest.mark.asyncio
async def test_readiness_job_and_job_failure_alert_dedup(tmp_path: Path) -> None:
    settings = _settings(tmp_path)
    ctx = await build_application(settings)
    sent: list[str] = []

    async def capture_send(**kwargs: Any) -> None:
        sent.append(str(kwargs["text"]))

    try:
        ctx.scheduler._clock = lambda: datetime(2026, 12, 21, 9, 12, tzinfo=IST)
        ctx.telegram_bot._app = SimpleNamespace(bot=SimpleNamespace(send_message=capture_send))  # type: ignore[assignment]

        # Readiness job runs cleanly and flags missing premarket/ban/baselines/stream.
        await ctx.scheduler._run_readiness_check()
        assert len(sent) == 1
        assert "READINESS CHECK (2026-12-21 09:12 IST)" in sent[0]
        assert "Intraday Caps: max_day=" in sent[0]
        assert "Intraday Gates: enforce=" in sent[0]
        assert "F&amp;O / Expiry: fno_max_lot_risk=" in sent[0]
        assert "ISSUES:" in sent[0]
        assert "super-secret-upstox-tok" not in sent[0]

        # Job failure sends ONE Telegram alert even if retried and failing repeatedly with same error.
        sent.clear()

        async def boom() -> None:
            raise RuntimeError("disk boom")

        await ctx.scheduler.run_job_with_guard("SWING_EOD_SCAN", boom)
        await ctx.scheduler.run_job_with_guard("SWING_EOD_SCAN", boom)
        assert len(sent) == 1
        assert "Scheduled job FAILED: SWING_EOD_SCAN" in sent[0]
        assert "RuntimeError" in sent[0]
    finally:
        await ctx.scheduler.shutdown()
        await ctx.stream_manager.stop()
        await ctx.upstox_client.close()
        await ctx.database.close()


@pytest.mark.asyncio
async def test_job_failure_alert_survives_telegram_error_without_loop(tmp_path: Path) -> None:
    db = Database(tmp_path / "sched_fail_tg.db")
    await db.initialize()
    repo = ScannerRepository(db)
    tg = SimpleNamespace(send_notification=AsyncMock(side_effect=RuntimeError("tg down")))
    sched = ScannerScheduler(
        _settings(tmp_path),
        db,
        repo,
        telegram_bot=tg,  # type: ignore[arg-type]
        clock=lambda: datetime(2026, 12, 21, 15, 45, tzinfo=IST),
    )
    try:
        async def boom() -> None:
            raise ValueError("bad data")

        assert await sched.run_job_with_guard("JOB_X", boom) is None
        assert await sched.run_job_with_guard("JOB_X", boom) is None
        assert tg.send_notification.await_count == 1
    finally:
        await sched.shutdown()
        await db.close()


@pytest.mark.asyncio
async def test_crash_restart_alert_and_cooldown_anti_loop(tmp_path: Path) -> None:
    settings = _settings(tmp_path, cooldown="900")
    state_path = _process_state_path(settings)
    state_path.parent.mkdir(parents=True, exist_ok=True)
    state_path.write_text(json.dumps({"running": True, "pid": 1234}), encoding="utf-8")

    ctx = await build_application(settings)
    sent: list[str] = []

    async def capture_send(**kwargs: Any) -> None:
        sent.append(str(kwargs["text"]))

    try:
        now_ref = [datetime(2026, 12, 21, 8, 20, tzinfo=IST)]
        ctx.scheduler._clock = lambda: now_ref[0]
        ctx.scheduler._premarket_job = AsyncMock(return_value={"market_open": True, "token_expired": False})
        ctx.telegram_bot._app = SimpleNamespace(bot=SimpleNamespace(send_message=capture_send))  # type: ignore[assignment]
        assert ctx.recover_on_startup is not None

        # First unclean restart sends crash warning and records timestamp.
        r1 = await ctx.recover_on_startup()
        assert r1["crash_restart_detected"] is True
        assert r1["crash_alert_suppressed"] is False
        assert len(sent) == 1
        assert "CRASH" in sent[0].upper() or "Unclean prior exit" in sent[0]

        # Crash loop 60s later inside 900s cooldown suppresses duplicate Telegram message.
        now_ref[0] = datetime(2026, 12, 21, 8, 21, tzinfo=IST)
        r2 = await ctx.recover_on_startup()
        assert r2["crash_restart_detected"] is True
        assert r2["crash_alert_suppressed"] is True
        assert len(sent) == 1

        # After cooldown expires (1020s later), crash alert is allowed again.
        now_ref[0] = datetime(2026, 12, 21, 8, 37, tzinfo=IST)
        r3 = await ctx.recover_on_startup()
        assert r3["crash_alert_suppressed"] is False
        assert len(sent) == 2
    finally:
        await ctx.scheduler.shutdown()
        await ctx.stream_manager.stop()
        await ctx.upstox_client.close()
        await ctx.database.close()


@pytest.mark.asyncio
async def test_sqlite_backup_api_retention_7_and_low_disk_warning(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    db_path = tmp_path / "storage" / "live.db"
    backup_dir = tmp_path / "storage" / "backups"
    db = Database(db_path)
    await db.initialize()
    try:
        # Insert a marker row to verify backup contains real committed data.
        await db.execute(
            "INSERT INTO daily_controls (trading_day, mute_all, daily_loss_locked, updated_at) VALUES (?, ?, ?, ?)",
            ("2026-12-21", 1, 0, "2026-12-21T09:00:00+05:30"),
        )
        # Seed 8 older backups; backing up 2026-12-21 creates #9 and should prune 2 oldest -> keep 7.
        backup_dir.mkdir(parents=True, exist_ok=True)
        for day_num in range(13, 21):
            (backup_dir / f"scanner_2026-12-{day_num:02d}.db").write_bytes(b"old")

        # Mock low disk space (100 MB free < 500 MB threshold).
        monkeypatch.setattr(
            "storage.backup.shutil.disk_usage",
            lambda _p: _DiskUsage(total=20 * 1024**3, used=19 * 1024**3, free=100 * 1024**2),
        )

        res = await backup_database(
            db,
            backup_dir=backup_dir,
            trading_day=_DAY,
            keep=7,
            min_free_disk_mb=500.0,
        )
        assert res["integrity"] == "ok"
        assert res["retained_count"] == 7
        assert sorted(res["pruned"]) == ["scanner_2026-12-13.db", "scanner_2026-12-14.db"]
        assert res["low_disk_warning"] is True
        assert res["free_disk_mb"] == pytest.approx(100.0)

        remaining = sorted(p.name for p in backup_dir.glob("scanner_*.db"))
        assert remaining == [f"scanner_2026-12-{d:02d}.db" for d in range(15, 22)]

        # Open backup independently via sqlite3 and confirm integrity + data.
        bk = sqlite3.connect(str(backup_dir / "scanner_2026-12-21.db"))
        try:
            assert bk.execute("PRAGMA integrity_check;").fetchone()[0] == "ok"
            row = bk.execute("SELECT mute_all FROM daily_controls WHERE trading_day='2026-12-21'").fetchone()
            assert row is not None and row[0] == 1
        finally:
            bk.close()
    finally:
        await db.close()
