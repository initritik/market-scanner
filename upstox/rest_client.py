"""Resilient asynchronous Upstox REST client using httpx.AsyncClient."""

from __future__ import annotations

import asyncio
import email.utils
import logging
from collections.abc import Awaitable, Callable
from datetime import datetime, timezone
from typing import Any

import httpx

from common.errors import UpstoxAPIError, UpstoxAuthenticationError, UpstoxRateLimitError
from common.rate_limiter import AsyncRateLimiter, PRIORITY_NORMAL, current_request_priority
from config import Settings

logger = logging.getLogger(__name__)

BASE_URL = "https://api.upstox.com"
_RECOVERABLE_STATUS_CODES = frozenset({429, 500, 502, 503, 504})


def _parse_retry_after(header_value: str | None, max_backoff_seconds: float) -> float | None:
    """Parse HTTP Retry-After header (delta-seconds or HTTP-date), bounded to max_backoff_seconds."""
    if not header_value:
        return None
    raw = header_value.strip()
    if not raw:
        return None
    try:
        delay = float(raw)
        return max(0.0, min(delay, max_backoff_seconds))
    except ValueError:
        pass
    try:
        target = email.utils.parsedate_to_datetime(raw)
    except (TypeError, ValueError, IndexError):
        return None
    if target.tzinfo is None:
        target = target.replace(tzinfo=timezone.utc)
    delta = (target - datetime.now(tz=timezone.utc)).total_seconds()
    return max(0.0, min(delta, max_backoff_seconds))


class UpstoxRestClient:
    """Async Upstox REST client backed by an Analytics Token from Settings.

    Does not perform OAuth login or token refresh.
    """

    def __init__(
        self,
        settings: Settings,
        *,
        rate_limiter: AsyncRateLimiter | None = None,
        transport: httpx.AsyncBaseTransport | None = None,
        base_url: str = BASE_URL,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
        backoff_base_seconds: float = 1.0,
        max_backoff_seconds: float = 30.0,
    ) -> None:
        self._base_url = base_url.rstrip("/")
        self._timeout_seconds = float(settings.api_timeout_seconds)
        self._max_retries = int(settings.max_api_retries)
        self._rate_limiter = rate_limiter or AsyncRateLimiter(settings.api_min_interval_seconds)
        self._sleep = sleep
        self._backoff_base_seconds = float(backoff_base_seconds)
        self._max_backoff_seconds = float(max_backoff_seconds)
        self._transport = transport
        # Keep token exclusively in private client headers; never log or interpolate it.
        self._headers = {
            "Authorization": f"Bearer {settings.upstox_access_token}",
            "Accept": "application/json",
        }
        self._client: httpx.AsyncClient | None = None

    def __repr__(self) -> str:
        return (
            f"UpstoxRestClient(base_url={self._base_url!r}, "
            f"timeout_seconds={self._timeout_seconds!r}, "
            f"max_retries={self._max_retries!r})"
        )

    def _ensure_client(self) -> httpx.AsyncClient:
        if self._client is None:
            self._client = httpx.AsyncClient(
                base_url=self._base_url,
                headers=self._headers,
                timeout=httpx.Timeout(self._timeout_seconds),
                transport=self._transport,
            )
        return self._client

    async def __aenter__(self) -> UpstoxRestClient:
        self._ensure_client()
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, traceback: Any) -> None:
        await self.close()

    async def close(self) -> None:
        """Close the underlying httpx.AsyncClient."""
        if self._client is not None:
            client = self._client
            self._client = None
            await client.aclose()

    def _compute_backoff(self, attempt: int, retry_after_header: str | None = None) -> float:
        parsed_retry_after = _parse_retry_after(retry_after_header, self._max_backoff_seconds)
        if parsed_retry_after is not None:
            return parsed_retry_after
        return min(self._backoff_base_seconds * (2 ** attempt), self._max_backoff_seconds)

    def _validate_json_response(self, response: httpx.Response, path: str) -> dict[str, Any]:
        try:
            payload = response.json()
        except ValueError as exc:
            raise UpstoxAPIError(f"Invalid JSON response from Upstox endpoint {path}.") from exc

        if not isinstance(payload, dict):
            raise UpstoxAPIError(f"Expected JSON object from Upstox endpoint {path}.")

        status_field = payload.get("status")
        if status_field == "error":
            raise UpstoxAPIError(f"Upstox API returned error status for {path}.")
        if status_field is not None and status_field != "success":
            raise UpstoxAPIError(f"Unexpected Upstox response status '{status_field}' for {path}.")
        if payload.get("errors") and status_field != "success":
            raise UpstoxAPIError(f"Upstox API response contained errors for {path}.")

        return payload

    async def get_json(
        self,
        path: str,
        params: dict[str, Any] | None = None,
        *,
        priority: int | None = None,
    ) -> dict[str, Any]:
        """Perform a rate-limited GET request and return the validated JSON object."""
        if not path.startswith("/"):
            raise UpstoxAPIError("Upstox endpoint path must start with '/'.")

        client = self._ensure_client()
        max_attempts = self._max_retries + 1
        eff_priority = current_request_priority() if priority is None else int(priority)

        for attempt in range(max_attempts):
            if priority is None and eff_priority == PRIORITY_NORMAL:
                await self._rate_limiter.acquire()
            else:
                await self._rate_limiter.acquire(priority=eff_priority)
            try:
                response = await client.get(path, params=params)
            except (httpx.TimeoutException, httpx.TransportError) as exc:
                if attempt < self._max_retries:
                    delay = self._compute_backoff(attempt)
                    logger.warning(
                        "Transient transport error on %s (attempt %d/%d); retrying in %.2fs.",
                        path,
                        attempt + 1,
                        max_attempts,
                        delay,
                    )
                    await self._sleep(delay)
                    continue
                raise UpstoxAPIError(
                    f"Network error while calling Upstox endpoint {path}: {type(exc).__name__}."
                ) from exc

            status_code = response.status_code

            if status_code == 401:
                raise UpstoxAuthenticationError(
                    f"Upstox authentication failed (HTTP 401) for {path}."
                )

            if status_code in _RECOVERABLE_STATUS_CODES:
                if attempt < self._max_retries:
                    delay = self._compute_backoff(attempt, response.headers.get("Retry-After"))
                    logger.warning(
                        "Recoverable HTTP %d on %s (attempt %d/%d); retrying in %.2fs.",
                        status_code,
                        path,
                        attempt + 1,
                        max_attempts,
                        delay,
                    )
                    await self._sleep(delay)
                    continue

                if status_code == 429:
                    raise UpstoxRateLimitError(
                        f"Upstox rate limit exceeded (HTTP 429) for {path} after {max_attempts} attempts."
                    )
                raise UpstoxAPIError(
                    f"Upstox server error (HTTP {status_code}) for {path} after {max_attempts} attempts."
                )

            if 400 <= status_code < 500:
                raise UpstoxAPIError(f"Upstox request failed (HTTP {status_code}) for {path}.")

            if status_code >= 500:
                raise UpstoxAPIError(f"Upstox server error (HTTP {status_code}) for {path}.")

            if not (200 <= status_code < 300):
                raise UpstoxAPIError(f"Unexpected HTTP status {status_code} for {path}.")

            return self._validate_json_response(response, path)

        raise UpstoxAPIError(f"Failed to complete request to Upstox endpoint {path}.")
