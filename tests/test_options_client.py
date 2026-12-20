"""Mocked tests for Upstox V2 option contracts and option chain client."""

from __future__ import annotations

import httpx
import pytest

from common.errors import DataValidationError
from common.rate_limiter import AsyncRateLimiter
from config import load_settings
from upstox.options import get_option_chain, get_option_contracts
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
async def test_get_option_contracts_normalizes_and_validates() -> None:
    captured_params: list[dict[str, str]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        captured_params.append(dict(request.url.params))
        return httpx.Response(
            200,
            json={
                "status": "success",
                "data": [
                    {
                        "instrument_key": "NSE_FO|12345",
                        "trading_symbol": "NIFTY26DEC24000CE",
                        "expiry": "2026-12-31",
                        "strike_price": 24000.0,
                        "instrument_type": "CE",
                        "lot_size": 75,
                    }
                ],
            },
        )

    async with _make_client(handler) as client:
        contracts = await get_option_contracts(client, "NSE_INDEX|Nifty 50", "2026-12-31")

    assert captured_params == [
        {"instrument_key": "NSE_INDEX|Nifty 50", "expiry_date": "2026-12-31"}
    ]
    assert contracts == [
        {
            "instrument_key": "NSE_FO|12345",
            "trading_symbol": "NIFTY26DEC24000CE",
            "expiry": "2026-12-31",
            "strike_price": 24000.0,
            "instrument_type": "CE",
            "lot_size": 75,
        }
    ]


@pytest.mark.asyncio
async def test_get_option_contracts_rejects_missing_required_field() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "status": "success",
                "data": [
                    {
                        "instrument_key": "NSE_FO|12345",
                        "trading_symbol": "NIFTY26DEC24000CE",
                        "expiry": "2026-12-31",
                        "strike_price": 24000.0,
                        "instrument_type": "CE",
                        # lot_size intentionally missing
                    }
                ],
            },
        )

    async with _make_client(handler) as client:
        with pytest.raises(DataValidationError, match="lot_size"):
            await get_option_contracts(client, "NSE_INDEX|Nifty 50")


@pytest.mark.asyncio
async def test_get_option_chain_normalizes_calls_and_puts() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.path == "/v2/option/chain"
        return httpx.Response(
            200,
            json={
                "status": "success",
                "data": [
                    {
                        "expiry": "2026-12-31",
                        "strike_price": 24000.0,
                        "call_options": {
                            "instrument_key": "NSE_FO|CALL_24000",
                            "trading_symbol": "NIFTY26DEC24000CE",
                            "lot_size": 75,
                            "market_data": {
                                "ltp": 150.5,
                                "volume": 12000,
                                "oi": 500000,
                                "prev_oi": 450000,
                                "bid_price": 150.0,
                                "ask_price": 151.0,
                            },
                            "option_greeks": {
                                "iv": 14.2,
                                "delta": 0.52,
                                "theta": -8.1,
                                "gamma": 0.0012,
                                "vega": 11.4,
                            },
                        },
                        "put_options": {
                            "instrument_key": "NSE_FO|PUT_24000",
                            "market_data": {
                                "ltp": 135.0,
                                "volume": 9500,
                                "oi": 600000,
                                "prev_oi": None,
                                "bid_price": 134.5,
                                "ask_price": 135.5,
                            },
                            "option_greeks": {
                                "iv": 14.8,
                                "delta": -0.48,
                                "theta": -7.9,
                                "gamma": 0.0011,
                                "vega": 11.2,
                            },
                        },
                    }
                ],
            },
        )

    async with _make_client(handler) as client:
        chain = await get_option_chain(client, "NSE_INDEX|Nifty 50", "2026-12-31")

    assert len(chain) == 2
    ce, pe = chain
    assert ce["instrument_key"] == "NSE_FO|CALL_24000"
    assert ce["instrument_type"] == "CE"
    assert ce["trading_symbol"] == "NIFTY26DEC24000CE"
    assert ce["lot_size"] == 75
    assert ce["market_data"]["ltp"] == 150.5
    assert ce["option_greeks"]["delta"] == 0.52

    assert pe["instrument_key"] == "NSE_FO|PUT_24000"
    assert pe["instrument_type"] == "PE"
    assert pe["trading_symbol"] is None
    assert pe["lot_size"] is None
    assert pe["market_data"]["prev_oi"] is None


@pytest.mark.asyncio
async def test_get_option_chain_rejects_missing_greek_field() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "status": "success",
                "data": [
                    {
                        "expiry": "2026-12-31",
                        "strike_price": 24000.0,
                        "call_options": {
                            "instrument_key": "NSE_FO|CALL_24000",
                            "market_data": {
                                "ltp": 150.5,
                                "volume": 12000,
                                "oi": 500000,
                                "prev_oi": 450000,
                                "bid_price": 150.0,
                                "ask_price": 151.0,
                            },
                            "option_greeks": {
                                "iv": 14.2,
                                "delta": 0.52,
                                "theta": -8.1,
                                "gamma": 0.0012,
                                # vega intentionally missing
                            },
                        },
                    }
                ],
            },
        )

    async with _make_client(handler) as client:
        with pytest.raises(DataValidationError, match="vega"):
            await get_option_chain(client, "NSE_INDEX|Nifty 50", "2026-12-31")
