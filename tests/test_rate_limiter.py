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


@pytest.mark.asyncio
async def test_rate_limiter_priority_jumps_ahead_preserving_spacing() -> None:
    from common.rate_limiter import PRIORITY_HIGH, PRIORITY_NORMAL

    now = 100.0
    gate = asyncio.Event()
    order: list[tuple[str, float]] = []

    def clock() -> float:
        return now

    async def sleep(seconds: float) -> None:
        nonlocal now
        if not gate.is_set():
            await gate.wait()
        now += seconds

    limiter = AsyncRateLimiter(min_interval_seconds=1.1, clock=clock, sleep=sleep)
    # First slot acquired immediately (sets _last_acquired = 100.0).
    await limiter.acquire(priority=PRIORITY_NORMAL)

    # Holder takes slot #2 and waits on gate while sweep + priority waiters queue up.
    async def holder() -> None:
        await limiter.acquire(priority=PRIORITY_NORMAL)
        order.append(("holder", now))

    async def waiter(name: str, prio: int) -> None:
        await limiter.acquire(priority=prio)
        order.append((name, now))

    t_holder = asyncio.create_task(holder())
    await asyncio.sleep(0)
    t_sweep1 = asyncio.create_task(waiter("sweep1", PRIORITY_NORMAL))
    t_sweep2 = asyncio.create_task(waiter("sweep2", PRIORITY_NORMAL))
    await asyncio.sleep(0)
    t_prio = asyncio.create_task(waiter("priority", PRIORITY_HIGH))
    await asyncio.sleep(0)

    gate.set()
    await asyncio.gather(t_holder, t_sweep1, t_sweep2, t_prio)

    assert [name for name, _ in order] == ["holder", "priority", "sweep1", "sweep2"]
    timestamps = [ts for _, ts in order]
    deltas = [timestamps[i] - timestamps[i - 1] for i in range(1, len(timestamps))]
    assert all(delta == pytest.approx(1.1) for delta in deltas)


@pytest.mark.asyncio
async def test_rate_limiter_cancelled_waiter_passes_slot_ownership() -> None:
    now = 10.0
    gate = asyncio.Event()

    async def sleep(seconds: float) -> None:
        nonlocal now
        if not gate.is_set():
            await gate.wait()
        now += seconds

    limiter = AsyncRateLimiter(min_interval_seconds=1.0, clock=lambda: now, sleep=sleep)
    await limiter.acquire()
    t1 = asyncio.create_task(limiter.acquire())
    await asyncio.sleep(0)
    t2 = asyncio.create_task(limiter.acquire(priority=0))
    t3 = asyncio.create_task(limiter.acquire(priority=1))
    await asyncio.sleep(0)
    t2.cancel()
    gate.set()
    with pytest.raises(asyncio.CancelledError):
        await t2
    await asyncio.wait_for(asyncio.gather(t1, t3), timeout=2.0)
