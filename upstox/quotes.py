"""Upstox V3 market quote LTP client."""

from __future__ import annotations

import math
from collections.abc import Sequence

from common.errors import DataValidationError, UpstoxAPIError
from upstox.rest_client import UpstoxRestClient

_MAX_LTP_KEYS_PER_REQUEST = 500


async def get_ltp_quotes(
    client: UpstoxRestClient,
    instrument_keys: Sequence[str],
) -> dict[str, float]:
    """Fetch last traded prices via GET /v3/market-quote/ltp (max 500 keys/request)."""
    cleaned = [key.strip() for key in dict.fromkeys(instrument_keys) if isinstance(key, str) and key.strip()]
    if not cleaned:
        return {}
    if len(cleaned) > _MAX_LTP_KEYS_PER_REQUEST:
        raise DataValidationError(
            f"Too many instrument keys ({len(cleaned)}) for /v3/market-quote/ltp (max {_MAX_LTP_KEYS_PER_REQUEST})."
        )

    payload = await client.get_json(
        "/v3/market-quote/ltp",
        params={"instrument_key": ",".join(cleaned)},
    )
    data = payload.get("data")
    if not isinstance(data, dict):
        raise UpstoxAPIError("Upstox LTP quote response is missing 'data' object.")

    prices: dict[str, float] = {}
    for response_key, entry in data.items():
        if not isinstance(entry, dict):
            continue
        raw_price = entry.get("last_price")
        if isinstance(raw_price, bool) or not isinstance(raw_price, (int, float)):
            continue
        price = float(raw_price)
        if not math.isfinite(price) or price <= 0:
            continue
        token = entry.get("instrument_token")
        if isinstance(token, str) and token.strip():
            prices[token.strip()] = price
        else:
            # Upstox keys response entries with ':' instead of '|'.
            prices[str(response_key).replace(":", "|", 1)] = price

    return prices
