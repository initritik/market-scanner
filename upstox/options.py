"""Upstox V2 option contracts and option chain client and normalizer."""

from __future__ import annotations

import math
from datetime import date
from typing import Any

from common.errors import DataValidationError, UpstoxAPIError
from upstox.rest_client import UpstoxRestClient

_MARKET_DATA_FIELDS: tuple[str, ...] = ("ltp", "volume", "oi", "prev_oi", "bid_price", "ask_price")
_GREEK_FIELDS: tuple[str, ...] = ("iv", "delta", "theta", "gamma", "vega")
_VALID_OPTION_TYPES = frozenset({"CE", "PE"})


def _normalize_expiry(value: date | str, name: str = "expiry_date") -> str:
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, str) and value.strip():
        try:
            return date.fromisoformat(value.strip()).isoformat()
        except ValueError as exc:
            raise DataValidationError(f"Invalid ISO date for {name}: expected YYYY-MM-DD.") from exc
    raise DataValidationError(f"{name} must be a date or ISO date string.")


def _require_non_empty_str(container: dict[str, Any], key: str, context: str) -> str:
    if key not in container or container[key] is None:
        raise DataValidationError(f"Missing required field '{key}' in {context}.")
    value = container[key]
    if not isinstance(value, str) or not value.strip():
        raise DataValidationError(f"Field '{key}' in {context} must be a non-empty string.")
    return value.strip()


def _require_positive_number(container: dict[str, Any], key: str, context: str) -> float:
    if key not in container or container[key] is None:
        raise DataValidationError(f"Missing required field '{key}' in {context}.")
    value = container[key]
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise DataValidationError(f"Field '{key}' in {context} must be a number.")
    numeric = float(value)
    if not math.isfinite(numeric) or numeric <= 0:
        raise DataValidationError(f"Field '{key}' in {context} must be finite and positive.")
    return numeric


def _require_positive_int(container: dict[str, Any], key: str, context: str) -> int:
    if key not in container or container[key] is None:
        raise DataValidationError(f"Missing required field '{key}' in {context}.")
    value = container[key]
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        raise DataValidationError(f"Field '{key}' in {context} must be a positive integer.")
    return value


def _validate_optional_number(value: Any, name: str) -> float | int | None:
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise DataValidationError(f"Field '{name}' must be a finite number or null.")
    if not math.isfinite(float(value)):
        raise DataValidationError(f"Field '{name}' must be finite.")
    return value


def _extract_section_fields(
    container: dict[str, Any],
    section_name: str,
    required_fields: tuple[str, ...],
    context: str,
) -> dict[str, float | int | None]:
    if section_name not in container or not isinstance(container[section_name], dict):
        raise DataValidationError(f"Missing required object '{section_name}' in {context}.")
    section = container[section_name]
    normalized: dict[str, float | int | None] = {}
    for field_name in required_fields:
        if field_name not in section:
            raise DataValidationError(f"Missing required field '{section_name}.{field_name}' in {context}.")
        normalized[field_name] = _validate_optional_number(
            section[field_name], f"{context}.{section_name}.{field_name}"
        )
    return normalized


def _normalize_contract(raw: Any, index: int) -> dict[str, Any]:
    context = f"option_contract[{index}]"
    if not isinstance(raw, dict):
        raise DataValidationError(f"{context} must be an object.")

    instrument_type = _require_non_empty_str(raw, "instrument_type", context).upper()
    if instrument_type not in _VALID_OPTION_TYPES:
        raise DataValidationError(f"Invalid instrument_type '{instrument_type}' in {context}.")

    return {
        "instrument_key": _require_non_empty_str(raw, "instrument_key", context),
        "trading_symbol": _require_non_empty_str(raw, "trading_symbol", context),
        "expiry": _normalize_expiry(_require_non_empty_str(raw, "expiry", context), f"{context}.expiry"),
        "strike_price": _require_positive_number(raw, "strike_price", context),
        "instrument_type": instrument_type,
        "lot_size": _require_positive_int(raw, "lot_size", context),
    }


def _normalize_chain_leg(
    strike_row: dict[str, Any],
    side_key: str,
    inferred_type: str,
    index: int,
) -> dict[str, Any]:
    leg = strike_row[side_key]
    context = f"option_chain[{index}].{side_key}"
    if not isinstance(leg, dict):
        raise DataValidationError(f"{context} must be an object.")

    instrument_key = _require_non_empty_str(leg, "instrument_key", context)

    raw_expiry = leg.get("expiry", strike_row.get("expiry"))
    if not isinstance(raw_expiry, str) or not raw_expiry.strip():
        raise DataValidationError(f"Missing required field 'expiry' in {context}.")
    expiry = _normalize_expiry(raw_expiry, f"{context}.expiry")

    if "strike_price" in leg and leg["strike_price"] is not None:
        strike_price = _require_positive_number(leg, "strike_price", context)
    else:
        strike_price = _require_positive_number(strike_row, "strike_price", f"option_chain[{index}]")

    raw_type = leg.get("instrument_type", inferred_type)
    if not isinstance(raw_type, str) or raw_type.strip().upper() not in _VALID_OPTION_TYPES:
        raise DataValidationError(f"Invalid instrument_type in {context}.")
    instrument_type = raw_type.strip().upper()

    trading_symbol: str | None = None
    if "trading_symbol" in leg and leg["trading_symbol"] is not None:
        trading_symbol = _require_non_empty_str(leg, "trading_symbol", context)

    lot_size: int | None = None
    if "lot_size" in leg and leg["lot_size"] is not None:
        lot_size = _require_positive_int(leg, "lot_size", context)

    market_data = _extract_section_fields(leg, "market_data", _MARKET_DATA_FIELDS, context)
    raw_md = leg["market_data"]
    for opt_field in ("bid_qty", "ask_qty", "close_price"):
        if opt_field in raw_md:
            market_data[opt_field] = _validate_optional_number(
                raw_md[opt_field], f"{context}.market_data.{opt_field}"
            )
    option_greeks = _extract_section_fields(leg, "option_greeks", _GREEK_FIELDS, context)

    normalized_leg: dict[str, Any] = {
        "instrument_key": instrument_key,
        "trading_symbol": trading_symbol,
        "expiry": expiry,
        "strike_price": strike_price,
        "instrument_type": instrument_type,
        "lot_size": lot_size,
        "market_data": market_data,
        "option_greeks": option_greeks,
    }
    if "underlying_spot_price" in strike_row:
        normalized_leg["underlying_spot_price"] = _validate_optional_number(
            strike_row["underlying_spot_price"], f"option_chain[{index}].underlying_spot_price"
        )
    if "pcr" in strike_row:
        normalized_leg["pcr"] = _validate_optional_number(
            strike_row["pcr"], f"option_chain[{index}].pcr"
        )
    return normalized_leg


async def get_option_contracts(
    client: UpstoxRestClient,
    underlying_key: str,
    expiry_date: str | date | None = None,
) -> list[dict[str, Any]]:
    """Fetch and normalize option contracts via GET /v2/option/contract."""
    if not isinstance(underlying_key, str) or not underlying_key.strip():
        raise DataValidationError("underlying_key must be a non-empty string.")

    params: dict[str, Any] = {"instrument_key": underlying_key.strip()}
    if expiry_date is not None:
        params["expiry_date"] = _normalize_expiry(expiry_date)

    payload = await client.get_json("/v2/option/contract", params=params)
    data = payload.get("data")
    if not isinstance(data, list):
        raise UpstoxAPIError("Upstox option contract response is missing 'data' list.")

    return [_normalize_contract(item, idx) for idx, item in enumerate(data)]


async def get_option_chain(
    client: UpstoxRestClient,
    underlying_key: str,
    expiry_date: str | date,
) -> list[dict[str, Any]]:
    """Fetch and normalize the option chain via GET /v2/option/chain."""
    if not isinstance(underlying_key, str) or not underlying_key.strip():
        raise DataValidationError("underlying_key must be a non-empty string.")

    expiry_iso = _normalize_expiry(expiry_date)
    params = {"instrument_key": underlying_key.strip(), "expiry_date": expiry_iso}

    payload = await client.get_json("/v2/option/chain", params=params)
    data = payload.get("data")
    if not isinstance(data, list):
        raise UpstoxAPIError("Upstox option chain response is missing 'data' list.")

    normalized: list[dict[str, Any]] = []
    for idx, row in enumerate(data):
        if not isinstance(row, dict):
            raise DataValidationError(f"option_chain[{idx}] must be an object.")
        if "call_options" not in row and "put_options" not in row:
            raise DataValidationError(
                f"option_chain[{idx}] is missing both 'call_options' and 'put_options'."
            )
        if row.get("call_options") is not None:
            normalized.append(_normalize_chain_leg(row, "call_options", "CE", idx))
        if row.get("put_options") is not None:
            normalized.append(_normalize_chain_leg(row, "put_options", "PE", idx))

    return normalized
