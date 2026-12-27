"""Upstox NSE BOD instrument-master downloader, parser, and futures selector."""

from __future__ import annotations

import gzip
import json
import logging
import math
from datetime import date
from decimal import Decimal
from pathlib import Path
from typing import Any

import httpx

from common.clock import current_trading_date, parse_exchange_timestamp
from common.errors import DataValidationError, UpstoxAPIError
from common.models import Instrument

logger = logging.getLogger(__name__)

NSE_BOD_URL = "https://assets.upstox.com/market-quote/instruments/exchange/NSE.json.gz"
BSE_BOD_URL = "https://assets.upstox.com/market-quote/instruments/exchange/BSE.json.gz"
SENSEX_INDEX_KEY = "BSE_INDEX|SENSEX"
_ALLOWED_SEGMENTS: dict[str, frozenset[str]] = {
    "NSE_EQ": frozenset({"EQ"}),
    "NSE_INDEX": frozenset({"INDEX"}),
    "NSE_FO": frozenset({"FUT", "CE", "PE"}),
}
_ALLOWED_BSE_SENSEX_SEGMENTS: dict[str, frozenset[str]] = {
    "BSE_INDEX": frozenset({"INDEX"}),
    "BSE_FO": frozenset({"CE", "PE"}),
}
_INACTIVE_STATUSES = frozenset({"INACTIVE", "SUSPENDED", "DELISTED", "EXPIRED"})


def _looks_like_html(raw_bytes: bytes, content_type: str = "") -> bool:
    if "text/html" in content_type.lower():
        return True
    prefix = raw_bytes.lstrip()[:64].lower()
    return prefix.startswith((b"<html", b"<!doctype html", b"<!doctype", b"<head", b"<body"))


def _decode_gzip_json_list(raw_bytes: bytes, source_label: str) -> list[Any]:
    if _looks_like_html(raw_bytes):
        raise DataValidationError(f"{source_label} returned an HTML response instead of gzipped JSON.")
    if len(raw_bytes) < 2 or raw_bytes[:2] != b"\x1f\x8b":
        raise DataValidationError(f"{source_label} is not a valid gzip-compressed file.")
    try:
        decompressed = gzip.decompress(raw_bytes)
    except OSError as exc:
        raise DataValidationError(f"Failed to decompress gzip file {source_label}.") from exc

    if _looks_like_html(decompressed):
        raise DataValidationError(f"{source_label} decompressed to HTML instead of JSON.")

    try:
        payload = json.loads(decompressed.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise DataValidationError(f"Invalid JSON in instrument master file {source_label}.") from exc

    if not isinstance(payload, list):
        raise DataValidationError(f"Expected top-level JSON list in {source_label}.")
    return payload


async def download_nse_bod_file(
    destination: Path,
    *,
    url: str = NSE_BOD_URL,
    transport: httpx.AsyncBaseTransport | None = None,
    timeout_seconds: float = 30.0,
) -> Path:
    """Download and validate the gzip-compressed Upstox NSE BOD instrument master."""
    dest_path = Path(destination)
    dest_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = dest_path.with_suffix(f"{dest_path.suffix}.tmp")

    try:
        async with httpx.AsyncClient(
            timeout=httpx.Timeout(timeout_seconds),
            follow_redirects=True,
            transport=transport,
        ) as client:
            response = await client.get(url)
    except (httpx.TimeoutException, httpx.TransportError) as exc:
        raise UpstoxAPIError(f"Failed to download NSE BOD file: {type(exc).__name__}.") from exc

    if not (200 <= response.status_code < 300):
        raise UpstoxAPIError(f"NSE BOD download failed with HTTP {response.status_code}.")

    content_type = response.headers.get("Content-Type", "")
    raw_bytes = response.content
    if _looks_like_html(raw_bytes, content_type):
        raise DataValidationError("NSE BOD download returned an HTML error response.")

    # Validate gzip + JSON list structure before persisting atomically.
    _decode_gzip_json_list(raw_bytes, str(dest_path))

    tmp_path.write_bytes(raw_bytes)
    tmp_path.replace(dest_path)
    return dest_path.resolve()


def _parse_optional_positive_float(value: Any) -> float | None:
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    numeric = float(value)
    if not math.isfinite(numeric) or numeric <= 0:
        return None
    return numeric


def _parse_tick_size_rupees(value: Any) -> float | None:
    """Parse Upstox BOD ``tick_size`` (paise) and convert once to rupees."""
    tick_paise = _parse_optional_positive_float(value)
    if tick_paise is None:
        return None
    return float(Decimal(str(tick_paise)) / Decimal("100"))


def _parse_optional_non_negative_int(value: Any) -> int | None:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value if value >= 0 else None
    if isinstance(value, float) and math.isfinite(value) and value.is_integer() and value >= 0:
        return int(value)
    return None


def _parse_record(record: Any, as_of: date) -> Instrument | None:
    if not isinstance(record, dict):
        raise DataValidationError("Instrument record must be an object.")

    segment = str(record.get("segment") or "").strip().upper()
    if segment not in _ALLOWED_SEGMENTS:
        return None

    instrument_type = str(record.get("instrument_type") or "").strip().upper()
    if instrument_type not in _ALLOWED_SEGMENTS[segment]:
        return None

    instrument_key = record.get("instrument_key")
    if not isinstance(instrument_key, str) or not instrument_key.strip():
        raise DataValidationError("Missing required instrument_key.")

    exchange = str(record.get("exchange") or "NSE").strip().upper()
    trading_symbol = record.get("trading_symbol")
    if not isinstance(trading_symbol, str) or not trading_symbol.strip():
        raise DataValidationError(f"Missing trading_symbol for {instrument_key}.")

    raw_name = record.get("name")
    name = raw_name.strip() if isinstance(raw_name, str) and raw_name.strip() else trading_symbol.strip()

    raw_isin = record.get("isin")
    isin = raw_isin.strip().upper() if isinstance(raw_isin, str) and raw_isin.strip() else None

    raw_underlying_symbol = record.get("underlying_symbol")
    underlying_symbol = (
        raw_underlying_symbol.strip().upper()
        if isinstance(raw_underlying_symbol, str) and raw_underlying_symbol.strip()
        else None
    )

    raw_underlying_key = record.get("underlying_key")
    underlying_key = (
        raw_underlying_key.strip()
        if isinstance(raw_underlying_key, str) and raw_underlying_key.strip()
        else None
    )

    expiry_date: date | None = None
    if segment == "NSE_FO":
        raw_expiry = record.get("expiry")
        if raw_expiry is None or isinstance(raw_expiry, bool):
            raise DataValidationError(f"Missing expiry for F&O contract {instrument_key}.")
        expiry_date = parse_exchange_timestamp(raw_expiry).date()
        if expiry_date < as_of:
            # Ignore expired contracts.
            return None

    raw_lot_size = record.get("lot_size")
    if raw_lot_size is None:
        lot_size = 1
    else:
        parsed_lot = _parse_optional_non_negative_int(raw_lot_size)
        if parsed_lot is None or parsed_lot < 1:
            raise DataValidationError(f"Invalid lot_size for {instrument_key}.")
        lot_size = parsed_lot

    tick_size = _parse_tick_size_rupees(record.get("tick_size"))
    freeze_quantity = _parse_optional_non_negative_int(record.get("freeze_quantity"))

    active = True
    if record.get("active") is False:
        active = False
    raw_status = str(record.get("status") or "").strip().upper()
    if raw_status in _INACTIVE_STATUSES:
        active = False

    return Instrument(
        instrument_key=instrument_key.strip(),
        segment=segment,
        instrument_type=instrument_type,
        exchange=exchange,
        trading_symbol=trading_symbol.strip(),
        name=name,
        isin=isin,
        underlying_symbol=underlying_symbol,
        underlying_key=underlying_key,
        expiry_date=expiry_date,
        lot_size=lot_size,
        tick_size=tick_size,
        sector=None,
        sector_index_key=None,
        active=active,
        freeze_quantity=freeze_quantity,
    )


def parse_nse_bod_file(path: Path, *, as_of: date | None = None) -> list[Instrument]:
    """Parse an Upstox NSE.json.gz BOD file into validated Instrument records.

    Uses ``instrument_key`` as the unique identifier (never ``exchange_token``),
    ignores expired F&O contracts, and skips malformed records without corrupting
    valid entries.
    """
    file_path = Path(path)
    if not file_path.is_file():
        raise DataValidationError(f"Instrument master file does not exist: {file_path}.")

    raw_bytes = file_path.read_bytes()
    records = _decode_gzip_json_list(raw_bytes, str(file_path))
    effective_date = as_of or current_trading_date()

    parsed_by_key: dict[str, Instrument] = {}
    skipped_malformed = 0

    for idx, record in enumerate(records):
        try:
            instrument = _parse_record(record, effective_date)
        except (DataValidationError, KeyError, TypeError, ValueError) as exc:
            skipped_malformed += 1
            logger.warning("Skipping malformed BOD record at index %d: %s", idx, exc)
            continue

        if instrument is None:
            continue
        if instrument.instrument_key not in parsed_by_key:
            parsed_by_key[instrument.instrument_key] = instrument

    if skipped_malformed:
        logger.warning("Skipped %d malformed records while parsing %s.", skipped_malformed, file_path.name)

    return list(parsed_by_key.values())


def select_nearest_futures(instruments: list[Instrument], as_of: date) -> list[Instrument]:
    """Select the nearest valid (unexpired, active) futures contract for each underlying."""
    best_by_underlying: dict[str, Instrument] = {}

    for inst in instruments:
        if inst.segment != "NSE_FO" or inst.instrument_type != "FUT":
            continue
        if not inst.active or inst.expiry_date is None or inst.expiry_date < as_of:
            continue

        group_key = inst.underlying_key or inst.underlying_symbol
        if not group_key:
            continue

        current_best = best_by_underlying.get(group_key)
        if current_best is None:
            best_by_underlying[group_key] = inst
            continue

        assert current_best.expiry_date is not None
        if (inst.expiry_date, inst.instrument_key) < (current_best.expiry_date, current_best.instrument_key):
            best_by_underlying[group_key] = inst

    return sorted(
        best_by_underlying.values(),
        key=lambda item: (item.underlying_symbol or item.underlying_key or "", item.expiry_date or as_of, item.instrument_key),
    )


def select_near_and_next_futures(
    instruments: list[Instrument],
    as_of: date,
) -> dict[str, list[Instrument]]:
    """Select up to the first two unexpired active futures ([near, next]) per underlying.

    Leaves ``select_nearest_futures`` unchanged for F&O and expiry callers.
    """
    grouped: dict[str, list[Instrument]] = {}
    for inst in instruments:
        if inst.segment != "NSE_FO" or inst.instrument_type != "FUT":
            continue
        if not inst.active or inst.expiry_date is None or inst.expiry_date < as_of:
            continue
        group_key = inst.underlying_key or inst.underlying_symbol
        if not group_key:
            continue
        grouped.setdefault(group_key, []).append(inst)

    result: dict[str, list[Instrument]] = {}
    for group_key, contracts in grouped.items():
        contracts.sort(key=lambda item: (item.expiry_date or as_of, item.instrument_key))
        result[group_key] = contracts[:2]
    return result


async def download_bse_bod_file(
    destination: Path,
    *,
    url: str = BSE_BOD_URL,
    transport: httpx.AsyncBaseTransport | None = None,
    timeout_seconds: float = 30.0,
) -> Path:
    """Download and validate the gzip-compressed Upstox BSE BOD instrument master."""
    return await download_nse_bod_file(
        destination,
        url=url,
        transport=transport,
        timeout_seconds=timeout_seconds,
    )


def _parse_bse_sensex_record(record: Any, as_of: date) -> Instrument | None:
    if not isinstance(record, dict):
        raise DataValidationError("BSE instrument record must be an object.")

    segment = str(record.get("segment") or "").strip().upper()
    if segment not in _ALLOWED_BSE_SENSEX_SEGMENTS:
        return None
    instrument_type = str(record.get("instrument_type") or "").strip().upper()
    if instrument_type not in _ALLOWED_BSE_SENSEX_SEGMENTS[segment]:
        return None

    instrument_key = record.get("instrument_key")
    if not isinstance(instrument_key, str) or not instrument_key.strip():
        raise DataValidationError("Missing required instrument_key.")
    instrument_key = instrument_key.strip()

    raw_underlying_symbol = record.get("underlying_symbol")
    underlying_symbol = (
        raw_underlying_symbol.strip().upper()
        if isinstance(raw_underlying_symbol, str) and raw_underlying_symbol.strip()
        else None
    )
    raw_underlying_key = record.get("underlying_key")
    underlying_key = (
        raw_underlying_key.strip()
        if isinstance(raw_underlying_key, str) and raw_underlying_key.strip()
        else None
    )

    # Strictly restrict BSE ingestion to SENSEX index and SENSEX options only.
    if segment == "BSE_INDEX":
        if instrument_key != SENSEX_INDEX_KEY:
            return None
    else:
        if underlying_key != SENSEX_INDEX_KEY and underlying_symbol != "SENSEX":
            return None

    trading_symbol = record.get("trading_symbol")
    if not isinstance(trading_symbol, str) or not trading_symbol.strip():
        raise DataValidationError(f"Missing trading_symbol for {instrument_key}.")
    raw_name = record.get("name")
    name = raw_name.strip() if isinstance(raw_name, str) and raw_name.strip() else trading_symbol.strip()

    expiry_date: date | None = None
    if segment == "BSE_FO":
        raw_expiry = record.get("expiry")
        if raw_expiry is None or isinstance(raw_expiry, bool):
            raise DataValidationError(f"Missing expiry for BSE option {instrument_key}.")
        expiry_date = parse_exchange_timestamp(raw_expiry).date()
        if expiry_date < as_of:
            return None

    raw_lot_size = record.get("lot_size")
    if raw_lot_size is None:
        lot_size = 1
    else:
        parsed_lot = _parse_optional_non_negative_int(raw_lot_size)
        if parsed_lot is None or parsed_lot < 1:
            raise DataValidationError(f"Invalid lot_size for {instrument_key}.")
        lot_size = parsed_lot

    tick_size = _parse_tick_size_rupees(record.get("tick_size"))
    freeze_quantity = _parse_optional_non_negative_int(record.get("freeze_quantity"))
    active = True
    if record.get("active") is False:
        active = False
    if str(record.get("status") or "").strip().upper() in _INACTIVE_STATUSES:
        active = False

    return Instrument(
        instrument_key=instrument_key,
        segment=segment,
        instrument_type=instrument_type,
        exchange="BSE",
        trading_symbol=trading_symbol.strip(),
        name=name,
        isin=None,
        underlying_symbol="SENSEX" if segment == "BSE_FO" else underlying_symbol,
        underlying_key=SENSEX_INDEX_KEY if segment == "BSE_FO" else underlying_key,
        expiry_date=expiry_date,
        lot_size=lot_size,
        tick_size=tick_size,
        sector=None,
        sector_index_key=None,
        active=active,
        freeze_quantity=freeze_quantity,
    )


def parse_bse_sensex_bod_file(path: Path, *, as_of: date | None = None) -> list[Instrument]:
    """Parse Upstox BSE.json.gz keeping strictly BSE_INDEX|SENSEX and its unexpired CE/PE options."""
    file_path = Path(path)
    if not file_path.is_file():
        raise DataValidationError(f"BSE instrument master file does not exist: {file_path}.")
    records = _decode_gzip_json_list(file_path.read_bytes(), str(file_path))
    effective_date = as_of or current_trading_date()

    parsed_by_key: dict[str, Instrument] = {}
    skipped_malformed = 0
    for idx, record in enumerate(records):
        try:
            inst = _parse_bse_sensex_record(record, effective_date)
        except (DataValidationError, KeyError, TypeError, ValueError) as exc:
            skipped_malformed += 1
            logger.warning("Skipping malformed BSE BOD record at index %d: %s", idx, exc)
            continue
        if inst is None:
            continue
        if inst.instrument_key not in parsed_by_key:
            parsed_by_key[inst.instrument_key] = inst

    if skipped_malformed:
        logger.warning("Skipped %d malformed records while parsing %s.", skipped_malformed, file_path.name)
    return list(parsed_by_key.values())
