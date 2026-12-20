"""Concurrency-safe async rate limiter for outbound REST requests."""

from __future__ import annotations

import asyncio
import math
import time
from collections.abc import Awaitable, Callable

from common.errors import DataValidationError


class AsyncRateLimiter:
    """Enforces a minimum spacing interval between consecutive async acquisitions.

    Default interval of 1.1s stays conservatively within Upstox's documented
    standard API limits (50/sec, 500/min, 2,000/30 min).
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
        self._lock = asyncio.Lock()
        self._last_acquired: float | None = None

    async def acquire(self) -> None:
        """Wait if necessary so consecutive requests stay spaced by min_interval_seconds."""
        async with self._lock:
            now = self._clock()
            if self._last_acquired is not None:
                elapsed = now - self._last_acquired
                wait_seconds = self.min_interval_seconds - elapsed
                if wait_seconds > 0:
                    await self._sleep(wait_seconds)
                    now = self._clock()
            self._last_acquired = now
