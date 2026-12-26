"""Concurrency-safe, priority-aware async rate limiter for outbound REST requests."""

from __future__ import annotations

import asyncio
import contextlib
import contextvars
import heapq
import math
import time
from collections.abc import Awaitable, Callable, Iterator

from common.errors import DataValidationError

PRIORITY_HIGH = 0
PRIORITY_NORMAL = 1

_request_priority: contextvars.ContextVar[int] = contextvars.ContextVar(
    "upstox_request_priority", default=PRIORITY_NORMAL
)


def current_request_priority() -> int:
    """Return the active async-task request priority (smaller number = higher priority)."""
    return _request_priority.get()


@contextlib.contextmanager
def use_request_priority(priority: int) -> Iterator[None]:
    """Temporarily set the outbound REST rate-limiter priority for the current task."""
    token = _request_priority.set(int(priority))
    try:
        yield
    finally:
        _request_priority.reset(token)


class AsyncRateLimiter:
    """Enforces a minimum spacing interval between consecutive async acquisitions.

    Lower ``priority`` values (e.g., ``PRIORITY_HIGH = 0``) are dispatched ahead of
    higher values (e.g., ``PRIORITY_NORMAL = 1``) while strictly preserving
    ``min_interval_seconds`` spacing across all callers. Default interval of 1.1s
    stays conservatively within Upstox's standard API limits (50/sec, 500/min,
    2,000/30 min).
    """

    def __init__(
        self,
        min_interval_seconds: float = 1.1,
        *,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ) -> None:
        if isinstance(min_interval_seconds, bool) or not isinstance(min_interval_seconds, (int, float)):
            raise DataValidationError("min_interval_seconds must be a positive finite number.")
        interval = float(min_interval_seconds)
        if not math.isfinite(interval) or interval <= 0:
            raise DataValidationError("min_interval_seconds must be a positive finite number.")

        self.min_interval_seconds = interval
        self._clock = clock
        self._sleep = sleep
        self._last_acquired: float | None = None
        self._in_flight_slot = False
        self._seq = 0
        self._waiters: list[tuple[int, int, asyncio.Future[None]]] = []

    def _wake_next(self) -> None:
        while self._waiters:
            _prio, _seq, fut = heapq.heappop(self._waiters)
            if not fut.done():
                fut.set_result(None)
                return
        self._in_flight_slot = False

    async def acquire(self, priority: int | None = None) -> None:
        """Wait for the next paced slot, honoring lower-numeric priority first."""
        eff_priority = current_request_priority() if priority is None else int(priority)
        loop = asyncio.get_running_loop()

        if self._in_flight_slot:
            fut: asyncio.Future[None] = loop.create_future()
            self._seq += 1
            heapq.heappush(self._waiters, (eff_priority, self._seq, fut))
            try:
                await fut
            except asyncio.CancelledError:
                if fut.done() and not fut.cancelled():
                    # Slot ownership had been handed to us; pass it immediately to the next waiter.
                    self._wake_next()
                raise
        else:
            self._in_flight_slot = True

        try:
            now = self._clock()
            if self._last_acquired is not None:
                wait_seconds = self.min_interval_seconds - (now - self._last_acquired)
                if wait_seconds > 0:
                    await self._sleep(wait_seconds)
                    now = self._clock()
            self._last_acquired = now
        finally:
            self._wake_next()
