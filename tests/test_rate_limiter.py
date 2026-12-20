"""Tests for AsyncRateLimiter spacing and concurrency safety."""

from __future__ import annotations

import asyncio

import pytest

from common.errors import DataValidationError
from common.rate_limiter import AsyncRateLimiter


class _FakeClock:
    def __init__(self) -> None:
        self.now = 100.0
        self.sleeps: list[float] = []

    def clock(self) -> float:
        return self.now

    async def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.now += seconds


@pytest.mark.asyncio
async def test_rate_limiter_enforces_default_conservative_interval() -> None:
    fake = _FakeClock()
    limiter = AsyncRateLimiter(clock=fake.clock, sleep=fake.sleep)
    assert limiter.min_interval_seconds == 1.1

    await limiter.acquire()
    assert fake.sleeps == []

    await limiter.acquire()
    assert len(fake.sleeps) == 1
    assert fake.sleeps[0] == pytest.approx(1.1)

    fake.now += 0.5
    await limiter.acquire()
    assert fake.sleeps[1] == pytest.approx(0.6)

    fake.now += 2.0
    await limiter.acquire()
    assert len(fake.sleeps) == 2


@pytest.mark.asyncio
async def test_rate_limiter_is_concurrency_safe() -> None:
    fake = _FakeClock()
    limiter = AsyncRateLimiter(min_interval_seconds=1.1, clock=fake.clock, sleep=fake.sleep)
    timestamps: list[float] = []

    async def worker() -> None:
        await limiter.acquire()
        timestamps.append(fake.now)

    await asyncio.gather(*(worker() for _ in range(4)))
    assert len(timestamps) == 4
    deltas = [timestamps[i] - timestamps[i - 1] for i in range(1, len(timestamps))]
    assert all(delta == pytest.approx(1.1) for delta in deltas)


@pytest.mark.parametrize("bad_interval", [0, -1.0, float("nan"), float("inf")])
def test_rate_limiter_rejects_invalid_interval(bad_interval: float) -> None:
    with pytest.raises(DataValidationError):
        AsyncRateLimiter(min_interval_seconds=bad_interval)
