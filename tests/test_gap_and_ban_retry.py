"""Gap-past-target grading and ban-retry/premarket race."""

from __future__ import annotations

from datetime import datetime
from pathlib import Path

import pytest

from common.clock import IST
from common.models import Candle, Direction, GradedOutcome
from config import load_settings
from jobs.grading import _evaluate_triggered_bars
from jobs.scheduler import ScannerScheduler
from storage.db import Database
from storage.repositories import ScannerRepository


@pytest.mark.parametrize(
    ("direction", "open_", "stop", "target"),
    [(Direction.BULLISH, 112.0, 98.0, 104.0), (Direction.BEARISH, 88.0, 102.0, 96.0)],
)
def test_gap_past_target_is_not_a_trade(
    direction: Direction, open_: float, stop: float, target: float
) -> None:
    bar = Candle("k", datetime(2026, 12, 22, tzinfo=IST), "1d", open_, open_ + 3, open_ - 3, open_, 1)
    result = _evaluate_triggered_bars(direction, [bar], 100.0, stop, target)
    assert result["outcome"] == GradedOutcome.NOT_TRIGGERED
    assert result["triggered"] is False
    assert result["resolution"] == "gapped_past_target"


@pytest.mark.asyncio
async def test_ban_retry_waits_for_running_premarket(tmp_path: Path) -> None:
    db = Database(tmp_path / "ban.db")
    await db.initialize()
    repo = ScannerRepository(db)
    calls: list[int] = []

    async def ban_retry() -> dict[str, object]:
        calls.append(1)
        return {}

    async def no_holiday(_day: object) -> bool:
        return False

    settings = load_settings(
        {
            "UPSTOX_ACCESS_TOKEN": "x",
            "UPSTOX_TOKEN_EXPIRES_AT": "2027-06-01T00:00:00+05:30",
            "TELEGRAM_BOT_TOKEN": "x",
            "TELEGRAM_CHAT_ID": "1",
        }
    )
    scheduler = ScannerScheduler(
        settings,
        db,
        repo,
        ban_retry_job=ban_retry,
        clock=lambda: datetime(2026, 12, 24, 9, 0, tzinfo=IST),
        holiday_checker=no_holiday,
    )
    try:
        await repo.start_job("PREMARKET_INGESTION", "PREMARKET_INGESTION:2026-12-24")
        await scheduler._run_ban_retry_0900()
        assert calls == []

        await db.execute("UPDATE job_runs SET status = 'COMPLETED'")
        await scheduler._run_ban_retry_0910()
        assert calls == [1]
    finally:
        await db.close()
