"""Mocked tests for Upstox V3 historical candles client."""

from __future__ import annotations

from datetime import date

import httpx
import pytest

from common.clock import IST
from common.errors import DataValidationError
from common.rate_limiter import AsyncRateLimiter
from config import load_settings
from upstox.candles import get_daily_candles, get_intraday_candles
from upstox.rest_client import UpstoxRestClient


def _make_client(handler) -> UpstoxRestClient:
    settings = load_settings(
        {
            "UPSTOX_ACCESS_TOKEN": "token-abc",
            "UPSTOX_TOKEN_EXPIRES_AT": "2027-01-15T03:30:00+05:30",
            "TELEGRAM_BOT_TOKEN": "123456:ABCDEFGHijklmnopqrstuvwxyz12345",
            "TELEGRAM_CHAT_ID": "999999",
        }
    )
    now = 0.0

    def clock() -> float:
        return now

    async def sleep(delay: float) -> None:
        nonlocal now
        now += delay

    limiter = AsyncRateLimiter(min_interval_seconds=0.01, clock=clock, sleep=sleep)
    return UpstoxRestClient(settings, rate_limiter=limiter, transport=httpx.MockTransport(handler))


@pytest.mark.asyncio
async def test_get_daily_candles_encodes_key_and_handles_absent_oi() -> None:
    requested_raw_paths: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requested_raw_paths.append(request.url.raw_path.decode("ascii"))
        return httpx.Response(
            200,
            json={
                "status": "success",
                "data": {
                    # Upstox returns newest-first; client sorts chronologically ascending.
                    "candles": [
                        ["2026-12-21T00:00:00+05:30", 102.0, 105.0, 101.0, 104.0, 20000],
                        ["2026-12-18T00:00:00+05:30", 100.0, 103.0, 99.0, 102.0, 15000, None],
                    ]
                },
            },
        )

    async with _make_client(handler) as client:
        candles = await get_daily_candles(
            client,
            "NSE_EQ|INE002A01018",
            date(2026, 12, 18),
            date(2026, 12, 21),
        )

    assert requested_raw_paths == [
        "/v3/historical-candle/NSE_EQ%7CINE002A01018/days/1/2026-12-21/2026-12-18"
    ]
    assert len(candles) == 2
    assert candles[0].timestamp.day == 18
    assert candles[1].timestamp.day == 21
    assert candles[0].timestamp.tzinfo == IST
    assert candles[0].interval == "1d"
    assert candles[0].oi_close is None
    assert candles[1].oi_close is None


@pytest.mark.asyncio
async def test_get_intraday_candles_parses_oi_and_encodes_spaces() -> None:
    requested_raw_paths: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requested_raw_paths.append(request.url.raw_path.decode("ascii"))
        return httpx.Response(
            200,
            json={
                "status": "success",
                "data": {
                    "candles": [
                        ["2026-12-21T09:20:00+05:30", 24010.0, 24050.0, 24000.0, 24040.0, 5000, 125000],
                        ["2026-12-21T09:15:00+05:30", 24000.0, 24020.0, 23990.0, 24010.0, 4200, 120000],
                    ]
                },
            },
        )

    async with _make_client(handler) as client:
        candles = await get_intraday_candles(
            client,
            "NSE_FO|NIFTY FUT",
            "minutes",
            5,
            "2026-12-21",
            "2026-12-21",
        )

    assert requested_raw_paths == [
        "/v3/historical-candle/NSE_FO%7CNIFTY%20FUT/minutes/5/2026-12-21/2026-12-21"
    ]
    assert len(candles) == 2
    assert candles[0].interval == "5m"
    assert candles[0].oi_close == 120000
    assert candles[1].oi_close == 125000


@pytest.mark.asyncio
async def test_candle_validation_rejects_malformed_array_and_bad_dates() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={"status": "success", "data": {"candles": [["2026-12-21T09:15:00+05:30", 100.0, 101.0]]}},
        )

    async with _make_client(handler) as client:
        with pytest.raises(DataValidationError, match="Malformed candle"):
            await get_daily_candles(client, "NSE_EQ|X", "2026-12-21", "2026-12-21")

        with pytest.raises(DataValidationError, match="from_date"):
            await get_daily_candles(client, "NSE_EQ|X", "2026-12-22", "2026-12-21")
