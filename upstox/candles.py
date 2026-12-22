"""Upstox V3 historical candle client and parser."""

from __future__ import annotations

import math
from collections.abc import Sequence
from datetime import date
from typing import Any
from urllib.parse import quote

from common.clock import parse_exchange_timestamp
from common.errors import DataValidationError, UpstoxAPIError
from common.models import Candle
from upstox.rest_client import UpstoxRestClient

_ALLOWED_V3_UNITS = frozenset({"minutes", "hours", "days", "weeks", "months"})
_ALLOWED_INTRADAY_V3_UNITS = frozenset({"minutes", "hours", "days"})
_UNIT_SUFFIX: dict[str, str] = {
    "minutes": "m",
    "hours": "h",
    "days": "d",
    "weeks": "w",
    "months": "M",
}


def _normalize_date(value: date | str, name: str) -> date:
    if isinstance(value, date):
        return value
    if isinstance(value, str) and value.strip():
        try:
            return date.fromisoformat(value.strip())
        except ValueError as exc:
            raise DataValidationError(f"Invalid ISO date for {name}: expected YYYY-MM-DD.") from exc
    raise DataValidationError(f"{name} must be a date or ISO date string.")


def _parse_non_negative_int(value: Any, name: str) -> int:
    if isinstance(value, bool):
        raise DataValidationError(f"{name} must be a non-negative integer, got bool.")
    if isinstance(value, int):
        if value < 0:
            raise DataValidationError(f"{name} must be non-negative, got {value}.")
        return value
    if isinstance(value, float) and math.isfinite(value) and value.is_integer() and value >= 0:
        return int(value)
    raise DataValidationError(f"{name} must be a non-negative integer, got {value!r}.")


def _parse_candle_rows(
    payload: dict[str, Any],
    instrument_key: str,
    interval_label: str,
) -> list[Candle]:
    data = payload.get("data")
    if not isinstance(data, dict):
        raise UpstoxAPIError("Upstox candle response is missing 'data' object.")

    raw_candles = data.get("candles")
    if not isinstance(raw_candles, list):
        raise UpstoxAPIError("Upstox candle response is missing 'data.candles' list.")

    parsed: list[Candle] = []
    for index, row in enumerate(raw_candles):
        if not isinstance(row, Sequence) or isinstance(row, (str, bytes)) or len(row) < 6:
            raise DataValidationError(
                f"Malformed candle array at index {index}: expected at least 6 elements."
            )

        timestamp = parse_exchange_timestamp(row[0])
        volume = _parse_non_negative_int(row[5], f"candle[{index}].volume")

        oi_close: int | None = None
        if len(row) >= 7 and row[6] is not None:
            oi_close = _parse_non_negative_int(row[6], f"candle[{index}].oi")

        parsed.append(
            Candle(
                instrument_key=instrument_key,
                timestamp=timestamp,
                interval=interval_label,
                open=row[1],
                high=row[2],
                low=row[3],
                close=row[4],
                volume=volume,
                oi_close=oi_close,
            )
        )

    parsed.sort(key=lambda c: c.timestamp)
    return parsed


async def get_daily_candles(
    client: UpstoxRestClient,
    instrument_key: str,
    from_date: date | str,
    to_date: date | str,
) -> list[Candle]:
    """Fetch daily OHLCV(+OI) candles using Upstox V3 historical candle endpoint."""
    if not isinstance(instrument_key, str) or not instrument_key.strip():
        raise DataValidationError("instrument_key must be a non-empty string.")
    start = _normalize_date(from_date, "from_date")
    end = _normalize_date(to_date, "to_date")
    if start > end:
        raise DataValidationError("from_date must not be later than to_date.")

    encoded_key = quote(instrument_key.strip(), safe="")
    path = f"/v3/historical-candle/{encoded_key}/days/1/{end.isoformat()}/{start.isoformat()}"
    payload = await client.get_json(path)
    return _parse_candle_rows(payload, instrument_key.strip(), "1d")


async def get_intraday_candles(
    client: UpstoxRestClient,
    instrument_key: str,
    unit: str,
    interval: int | str,
    from_date: date | str,
    to_date: date | str,
) -> list[Candle]:
    """Fetch intraday OHLCV(+OI) candles using Upstox V3 historical candle endpoint."""
    if not isinstance(instrument_key, str) or not instrument_key.strip():
        raise DataValidationError("instrument_key must be a non-empty string.")

    norm_unit = unit.strip().lower() if isinstance(unit, str) else ""
    if norm_unit not in _ALLOWED_V3_UNITS:
        raise DataValidationError(
            f"Unsupported candle unit '{unit}'. Expected one of: {', '.join(sorted(_ALLOWED_V3_UNITS))}."
        )

    if isinstance(interval, bool):
        raise DataValidationError("interval must be a positive integer.")
    try:
        interval_int = int(interval)
    except (TypeError, ValueError) as exc:
        raise DataValidationError("interval must be a positive integer.") from exc
    if interval_int <= 0:
        raise DataValidationError("interval must be greater than zero.")

    start = _normalize_date(from_date, "from_date")
    end = _normalize_date(to_date, "to_date")
    if start > end:
        raise DataValidationError("from_date must not be later than to_date.")

    encoded_key = quote(instrument_key.strip(), safe="")
    path = (
        f"/v3/historical-candle/{encoded_key}/{norm_unit}/{interval_int}/"
        f"{end.isoformat()}/{start.isoformat()}"
    )
    interval_label = f"{interval_int}{_UNIT_SUFFIX[norm_unit]}"
    payload = await client.get_json(path)
    return _parse_candle_rows(payload, instrument_key.strip(), interval_label)


async def get_current_day_candles(
    client: UpstoxRestClient,
    instrument_key: str,
    unit: str = "days",
    interval: int | str = 1,
) -> list[Candle]:
    """Fetch current trading day OHLCV(+OI) candles via Upstox V3 intraday endpoint."""
    if not isinstance(instrument_key, str) or not instrument_key.strip():
        raise DataValidationError("instrument_key must be a non-empty string.")

    norm_unit = unit.strip().lower() if isinstance(unit, str) else ""
    if norm_unit not in _ALLOWED_INTRADAY_V3_UNITS:
        raise DataValidationError(
            f"Unsupported intraday candle unit '{unit}'. "
            f"Expected one of: {', '.join(sorted(_ALLOWED_INTRADAY_V3_UNITS))}."
        )

    if isinstance(interval, bool):
        raise DataValidationError("interval must be a positive integer.")
    try:
        interval_int = int(interval)
    except (TypeError, ValueError) as exc:
        raise DataValidationError("interval must be a positive integer.") from exc

    if norm_unit == "days" and interval_int != 1:
        raise DataValidationError("interval must be 1 for intraday 'days' candles.")
    if norm_unit == "hours" and not (1 <= interval_int <= 5):
        raise DataValidationError("interval must be between 1 and 5 for intraday 'hours' candles.")
    if norm_unit == "minutes" and not (1 <= interval_int <= 300):
        raise DataValidationError("interval must be between 1 and 300 for intraday 'minutes' candles.")

    encoded_key = quote(instrument_key.strip(), safe="")
    path = f"/v3/historical-candle/intraday/{encoded_key}/{norm_unit}/{interval_int}"
    interval_label = f"{interval_int}{_UNIT_SUFFIX[norm_unit]}"
    payload = await client.get_json(path)
    return _parse_candle_rows(payload, instrument_key.strip(), interval_label)
