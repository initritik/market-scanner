"""Tests for Upstox NSE BOD instrument download, parsing, and nearest-future selection."""

from __future__ import annotations

import gzip
import json
from datetime import date, datetime
from pathlib import Path

import httpx
import pytest

from common.clock import IST
from common.errors import DataValidationError, UpstoxAPIError
from upstox.instruments import (
    download_nse_bod_file,
    parse_nse_bod_file,
    select_nearest_futures,
)


def _epoch_ms(y: int, m: int, d: int) -> int:
    return int(datetime(y, m, d, 15, 30, tzinfo=IST).timestamp() * 1000)


def _gz_bytes(payload: object) -> bytes:
    return gzip.compress(json.dumps(payload).encode("utf-8"))


def _sample_bod_records() -> list[dict]:
    return [
        # Valid EQ
        {
            "segment": "NSE_EQ",
            "instrument_type": "EQ",
            "exchange": "NSE",
            "instrument_key": "NSE_EQ|INE001A01036",
            "exchange_token": "1333",
            "trading_symbol": "HDFCBANK",
            "name": "HDFC BANK LTD",
            "isin": "INE001A01036",
            "lot_size": 1,
            "tick_size": 5.0,
        },
        # Duplicate instrument_key should be deduplicated
        {
            "segment": "NSE_EQ",
            "instrument_type": "EQ",
            "exchange": "NSE",
            "instrument_key": "NSE_EQ|INE001A01036",
            "exchange_token": "9999",
            "trading_symbol": "HDFCBANK_DUP",
            "name": "DUPLICATE",
            "isin": "INE001A01036",
            "lot_size": 1,
            "tick_size": 5.0,
        },
        # Valid EQ with 10 paise tick_size (Rs 0.10)
        {
            "segment": "NSE_EQ",
            "instrument_type": "EQ",
            "exchange": "NSE",
            "instrument_key": "NSE_EQ|INE000A01ACU",
            "trading_symbol": "ACUTAAS",
            "name": "ACUTAAS LTD",
            "isin": "INE000A01ACU",
            "lot_size": 1,
            "tick_size": 10,
        },
        # Valid INDEX (no tick_size)
        {
            "segment": "NSE_INDEX",
            "instrument_type": "INDEX",
            "exchange": "NSE",
            "instrument_key": "NSE_INDEX|Nifty 50",
            "trading_symbol": "Nifty 50",
            "name": "Nifty 50",
        },
        # Valid INDEX with tick_size in paise
        {
            "segment": "NSE_INDEX",
            "instrument_type": "INDEX",
            "exchange": "NSE",
            "instrument_key": "NSE_INDEX|Nifty Bank",
            "trading_symbol": "Nifty Bank",
            "name": "Nifty Bank",
            "tick_size": 5,
        },
        # Expired FUT (ignored)
        {
            "segment": "NSE_FO",
            "instrument_type": "FUT",
            "exchange": "NSE",
            "instrument_key": "NSE_FO|EXP_FUT",
            "trading_symbol": "HDFCBANK26NOVFUT",
            "name": "HDFCBANK",
            "underlying_symbol": "HDFCBANK",
            "underlying_key": "NSE_EQ|INE001A01036",
            "expiry": _epoch_ms(2026, 11, 26),
            "lot_size": 550,
            "tick_size": 5.0,
            "freeze_quantity": 27500,
        },
        # Far month FUT
        {
            "segment": "NSE_FO",
            "instrument_type": "FUT",
            "exchange": "NSE",
            "instrument_key": "NSE_FO|JAN_FUT",
            "trading_symbol": "HDFCBANK27JANFUT",
            "name": "HDFCBANK",
            "underlying_symbol": "HDFCBANK",
            "underlying_key": "NSE_EQ|INE001A01036",
            "expiry": _epoch_ms(2027, 1, 28),
            "lot_size": 550,
            "tick_size": 10,
            "freeze_quantity": 27500,
        },
        # Near month FUT
        {
            "segment": "NSE_FO",
            "instrument_type": "FUT",
            "exchange": "NSE",
            "instrument_key": "NSE_FO|DEC_FUT",
            "trading_symbol": "HDFCBANK26DECFUT",
            "name": "HDFCBANK",
            "underlying_symbol": "HDFCBANK",
            "underlying_key": "NSE_EQ|INE001A01036",
            "expiry": _epoch_ms(2026, 12, 31),
            "lot_size": 550,
            "tick_size": 5.0,
            "freeze_quantity": 27500,
        },
        # Valid CE option
        {
            "segment": "NSE_FO",
            "instrument_type": "CE",
            "exchange": "NSE",
            "instrument_key": "NSE_FO|DEC_CE",
            "trading_symbol": "HDFCBANK26DEC1700CE",
            "name": "HDFCBANK",
            "underlying_symbol": "HDFCBANK",
            "underlying_key": "NSE_EQ|INE001A01036",
            "expiry": _epoch_ms(2026, 12, 31),
            "lot_size": 550,
            "tick_size": 5.0,
        },
        # Valid PE option
        {
            "segment": "NSE_FO",
            "instrument_type": "PE",
            "exchange": "NSE",
            "instrument_key": "NSE_FO|DEC_PE",
            "trading_symbol": "HDFCBANK26DEC1700PE",
            "name": "HDFCBANK",
            "underlying_symbol": "HDFCBANK",
            "underlying_key": "NSE_EQ|INE001A01036",
            "expiry": _epoch_ms(2026, 12, 31),
            "lot_size": 550,
            "tick_size": 10,
        },
        # Malformed record (missing instrument_key) must be skipped safely
        {
            "segment": "NSE_EQ",
            "instrument_type": "EQ",
            "exchange": "NSE",
            "trading_symbol": "BROKEN",
        },
        # Malformed F&O record (missing expiry)
        {
            "segment": "NSE_FO",
            "instrument_type": "FUT",
            "exchange": "NSE",
            "instrument_key": "NSE_FO|NO_EXPIRY",
            "trading_symbol": "BROKENFUT",
        },
        # Suspended equity
        {
            "segment": "NSE_EQ",
            "instrument_type": "EQ",
            "exchange": "NSE",
            "instrument_key": "NSE_EQ|SUSPENDED",
            "trading_symbol": "OLDSHARE",
            "name": "OLD SHARE LTD",
            "isin": "INE999Z01099",
            "status": "SUSPENDED",
        },
    ]


@pytest.mark.asyncio
async def test_download_nse_bod_file_valid_and_rejects_html(tmp_path: Path) -> None:
    content = _gz_bytes(_sample_bod_records())

    def ok_handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, headers={"Content-Type": "application/gzip"}, content=content)

    dest = tmp_path / "NSE.json.gz"
    saved = await download_nse_bod_file(dest, transport=httpx.MockTransport(ok_handler))
    assert saved == dest.resolve()
    assert dest.exists()

    def html_handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            headers={"Content-Type": "text/html"},
            content=b"<!DOCTYPE html><html><body>Access Denied</body></html>",
        )

    with pytest.raises(DataValidationError, match="HTML"):
        await download_nse_bod_file(tmp_path / "bad.json.gz", transport=httpx.MockTransport(html_handler))

    def err_handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(503, text="unavailable")

    with pytest.raises(UpstoxAPIError, match="503"):
        await download_nse_bod_file(tmp_path / "err.json.gz", transport=httpx.MockTransport(err_handler))


def test_parse_nse_bod_file_and_select_nearest_futures(tmp_path: Path) -> None:
    bod_path = tmp_path / "NSE.json.gz"
    bod_path.write_bytes(_gz_bytes(_sample_bod_records()))

    as_of = date(2026, 12, 20)
    instruments = parse_nse_bod_file(bod_path, as_of=as_of)
    by_key = {inst.instrument_key: inst for inst in instruments}

    assert "NSE_EQ|INE001A01036" in by_key
    assert by_key["NSE_EQ|INE001A01036"].trading_symbol == "HDFCBANK"  # kept first, ignored dup
    assert by_key["NSE_EQ|INE001A01036"].tick_size == 0.05  # 5.0 paise -> Rs 0.05
    assert by_key["NSE_EQ|INE000A01ACU"].tick_size == 0.10  # 10 paise -> Rs 0.10
    assert "NSE_INDEX|Nifty 50" in by_key
    assert by_key["NSE_INDEX|Nifty 50"].tick_size is None
    assert by_key["NSE_INDEX|Nifty Bank"].tick_size == 0.05  # 5 paise -> Rs 0.05
    assert "NSE_FO|EXP_FUT" not in by_key  # expired ignored
    assert "NSE_FO|NO_EXPIRY" not in by_key  # malformed skipped
    assert by_key["NSE_FO|DEC_CE"].tick_size == 0.05
    assert by_key["NSE_FO|DEC_PE"].tick_size == 0.10
    assert by_key["NSE_FO|JAN_FUT"].tick_size == 0.10
    assert by_key["NSE_EQ|SUSPENDED"].active is False

    dec_fut = by_key["NSE_FO|DEC_FUT"]
    assert dec_fut.expiry_date == date(2026, 12, 31)
    assert dec_fut.lot_size == 550
    assert dec_fut.tick_size == 0.05
    assert dec_fut.freeze_quantity == 27500

    nearest = select_nearest_futures(instruments, as_of=as_of)
    assert len(nearest) == 1
    assert nearest[0].instrument_key == "NSE_FO|DEC_FUT"


def test_parse_nse_bod_file_rejects_html(tmp_path: Path) -> None:
    bad_file = tmp_path / "html.json.gz"
    bad_file.write_bytes(b"<html><body>Error</body></html>")
    with pytest.raises(DataValidationError, match="HTML"):
        parse_nse_bod_file(bad_file)
