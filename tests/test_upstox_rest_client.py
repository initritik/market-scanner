"""Mocked httpx tests for UpstoxRestClient."""

from __future__ import annotations

import httpx
import pytest

from common.errors import UpstoxAPIError, UpstoxAuthenticationError, UpstoxRateLimitError
from common.rate_limiter import AsyncRateLimiter
from config import Settings, load_settings
from upstox.rest_client import UpstoxRestClient

_SECRET_TOKEN = "very-secret-analytics-token-xyz"


def _settings(**overrides: str) -> Settings:
    env = {
        "UPSTOX_ACCESS_TOKEN": _SECRET_TOKEN,
        "UPSTOX_TOKEN_EXPIRES_AT": "2027-01-15T03:30:00+05:30",
        "TELEGRAM_BOT_TOKEN": "123456:ABCDEFGHijklmnopqrstuvwxyz12345",
        "TELEGRAM_CHAT_ID": "999999",
        "API_TIMEOUT_SECONDS": "10",
        "MAX_API_RETRIES": "3",
    }
    env.update(overrides)
    return load_settings(env)


def _instant_limiter() -> AsyncRateLimiter:
    now = 0.0

    def clock() -> float:
        return now

    async def sleep(delay: float) -> None:
        nonlocal now
        now += delay

    return AsyncRateLimiter(min_interval_seconds=1.1, clock=clock, sleep=sleep)


@pytest.mark.asyncio
async def test_client_attaches_bearer_token_and_masks_repr() -> None:
    captured_auth: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        captured_auth.append(request.headers.get("Authorization", ""))
        return httpx.Response(200, json={"status": "success", "data": {"ok": True}})

    client = UpstoxRestClient(
        _settings(),
        rate_limiter=_instant_limiter(),
        transport=httpx.MockTransport(handler),
    )
    assert _SECRET_TOKEN not in repr(client)

    async with client:
        payload = await client.get_json("/v2/test")
    assert payload == {"status": "success", "data": {"ok": True}}
    assert captured_auth == [f"Bearer {_SECRET_TOKEN}"]


@pytest.mark.asyncio
async def test_401_raises_authentication_error_without_retry_or_secret_leak() -> None:
    attempts = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        return httpx.Response(401, json={"status": "error", "errors": []})

    async with UpstoxRestClient(
        _settings(),
        rate_limiter=_instant_limiter(),
        transport=httpx.MockTransport(handler),
    ) as client:
        with pytest.raises(UpstoxAuthenticationError) as exc_info:
            await client.get_json("/v2/option/chain")
    assert attempts == 1
    assert _SECRET_TOKEN not in str(exc_info.value)


@pytest.mark.asyncio
async def test_non_recoverable_4xx_does_not_retry() -> None:
    attempts = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        return httpx.Response(400, json={"status": "error"})

    async with UpstoxRestClient(
        _settings(),
        rate_limiter=_instant_limiter(),
        transport=httpx.MockTransport(handler),
    ) as client:
        with pytest.raises(UpstoxAPIError, match="400"):
            await client.get_json("/v2/bad")
    assert attempts == 1


@pytest.mark.asyncio
async def test_429_respects_retry_after_and_succeeds() -> None:
    attempts = 0
    sleeps: list[float] = []

    async def fake_sleep(delay: float) -> None:
        sleeps.append(delay)

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            return httpx.Response(429, headers={"Retry-After": "2.5"}, json={"status": "error"})
        return httpx.Response(200, json={"status": "success", "data": []})

    async with UpstoxRestClient(
        _settings(),
        rate_limiter=_instant_limiter(),
        transport=httpx.MockTransport(handler),
        sleep=fake_sleep,
    ) as client:
        result = await client.get_json("/v2/option/contract")

    assert result["status"] == "success"
    assert attempts == 2
    assert sleeps == [2.5]


@pytest.mark.asyncio
async def test_429_exhausts_max_retries_and_raises_rate_limit_error() -> None:
    attempts = 0
    sleeps: list[float] = []

    async def fake_sleep(delay: float) -> None:
        sleeps.append(delay)

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        return httpx.Response(429, json={"status": "error"})

    async with UpstoxRestClient(
        _settings(MAX_API_RETRIES="3"),
        rate_limiter=_instant_limiter(),
        transport=httpx.MockTransport(handler),
        sleep=fake_sleep,
        backoff_base_seconds=1.0,
        max_backoff_seconds=10.0,
    ) as client:
        with pytest.raises(UpstoxRateLimitError):
            await client.get_json("/v2/option/chain")

    assert attempts == 4  # 1 initial + 3 retries
    assert sleeps == [1.0, 2.0, 4.0]


@pytest.mark.asyncio
async def test_5xx_retries_with_bounded_backoff_and_succeeds() -> None:
    attempts = 0
    sleeps: list[float] = []

    async def fake_sleep(delay: float) -> None:
        sleeps.append(delay)

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        if attempts <= 2:
            return httpx.Response(503, text="Service Unavailable")
        return httpx.Response(200, json={"status": "success", "data": {"candles": []}})

    async with UpstoxRestClient(
        _settings(MAX_API_RETRIES="3"),
        rate_limiter=_instant_limiter(),
        transport=httpx.MockTransport(handler),
        sleep=fake_sleep,
        backoff_base_seconds=2.0,
        max_backoff_seconds=3.0,
    ) as client:
        data = await client.get_json("/v3/historical-candle/test")

    assert data["status"] == "success"
    assert attempts == 3
    assert sleeps == [2.0, 3.0]


@pytest.mark.asyncio
async def test_rejects_error_payload_and_invalid_json_on_200() -> None:
    def error_handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"status": "error", "errors": [{"message": "bad"}]})

    async with UpstoxRestClient(
        _settings(),
        rate_limiter=_instant_limiter(),
        transport=httpx.MockTransport(error_handler),
    ) as client:
        with pytest.raises(UpstoxAPIError, match="error status"):
            await client.get_json("/v2/test")

    def bad_json_handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, text="<html>not json</html>")

    async with UpstoxRestClient(
        _settings(),
        rate_limiter=_instant_limiter(),
        transport=httpx.MockTransport(bad_json_handler),
    ) as client:
        with pytest.raises(UpstoxAPIError, match="Invalid JSON"):
            await client.get_json("/v2/test")
