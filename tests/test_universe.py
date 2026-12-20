"""Tests for Nifty 50 constituent refresh, target universe construction, and persistence."""

from __future__ import annotations

import os
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import httpx
import pytest

from common.errors import DataValidationError
from common.models import Instrument
from data.universe import (
    build_target_universe,
    persist_universe_instruments,
    refresh_nifty50_constituents,
)
from storage.db import Database
from storage.repositories import ScannerRepository

_SAMPLE_CSV = """\ufeffCompany Name,Industry,Symbol,Series,ISIN Code
HDFC Bank Ltd.,Banking,HDFCBANK,EQ,INE040A01034
Infosys Ltd.,Information Technology,INFY,EQ,INE009A01021
Conglomerate Corp.,Diversified,CONGLO,EQ,INE000D01001
"""


@pytest.mark.asyncio
async def test_refresh_nifty50_constituents_fetches_caches_and_rejects_stale_cache(tmp_path: Path) -> None:
    cache_path = tmp_path / "ind_nifty50list.csv"
    now = datetime(2026, 12, 21, 9, 0, tzinfo=timezone.utc)

    def ok_handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, headers={"Content-Type": "text/csv"}, text=_SAMPLE_CSV)

    constituents = await refresh_nifty50_constituents(
        "https://example.com/ind_nifty50list.csv",
        cache_path=cache_path,
        transport=httpx.MockTransport(ok_handler),
        now=now,
    )
    assert len(constituents) == 3
    assert constituents[0] == {"symbol": "HDFCBANK", "industry": "Banking", "isin": "INE040A01034"}
    assert cache_path.is_file()

    # Recent verified cache is allowed when remote fails with HTML error
    def html_handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, headers={"Content-Type": "text/html"}, text="<html>Blocked</html>")

    recent_mtime = (now - timedelta(hours=2)).timestamp()
    os.utime(cache_path, (recent_mtime, recent_mtime))
    cached = await refresh_nifty50_constituents(
        "https://example.com/ind_nifty50list.csv",
        cache_path=cache_path,
        max_cache_age_hours=24.0,
        transport=httpx.MockTransport(html_handler),
        now=now,
    )
    assert len(cached) == 3

    # Indefinitely stale cache must NOT be used silently
    stale_mtime = (now - timedelta(hours=48)).timestamp()
    os.utime(cache_path, (stale_mtime, stale_mtime))
    with pytest.raises(DataValidationError, match="stale"):
        await refresh_nifty50_constituents(
            "https://example.com/ind_nifty50list.csv",
            cache_path=cache_path,
            max_cache_age_hours=24.0,
            transport=httpx.MockTransport(html_handler),
            now=now,
        )


def _universe_instruments() -> list[Instrument]:
    expiry = date(2026, 12, 31)
    return [
        # Indices
        Instrument("NSE_INDEX|Nifty 50", "NSE_INDEX", "INDEX", "NSE", "Nifty 50", "Nifty 50"),
        Instrument("NSE_INDEX|Nifty Bank", "NSE_INDEX", "INDEX", "NSE", "Nifty Bank", "Nifty Bank"),
        Instrument("NSE_INDEX|Nifty IT", "NSE_INDEX", "INDEX", "NSE", "Nifty IT", "Nifty IT"),
        Instrument("NSE_INDEX|Nifty Auto", "NSE_INDEX", "INDEX", "NSE", "Nifty Auto", "Nifty Auto"),
        # Nifty 50 equities
        Instrument(
            "NSE_EQ|HDFCBANK", "NSE_EQ", "EQ", "NSE", "HDFCBANK", "HDFC Bank", isin="INE040A01034"
        ),
        Instrument(
            "NSE_EQ|INFY", "NSE_EQ", "EQ", "NSE", "INFY", "Infosys", isin="INE009A01021"
        ),
        Instrument(
            "NSE_EQ|CONGLO", "NSE_EQ", "EQ", "NSE", "CONGLO", "Conglomerate", isin="INE000D01001"
        ),
        # F&O-only equity outside Nifty 50 (override -> Nifty Auto)
        Instrument(
            "NSE_EQ|ASHOKLEY", "NSE_EQ", "EQ", "NSE", "ASHOKLEY", "Ashok Leyland", isin="INE208A01029"
        ),
        # Inactive equity (must be excluded)
        Instrument(
            "NSE_EQ|SUSP", "NSE_EQ", "EQ", "NSE", "SUSP", "Suspended", isin="INE000S01001", active=False
        ),
        # Nearest stock futures
        Instrument(
            "NSE_FO|HDFCBANK_FUT", "NSE_FO", "FUT", "NSE", "HDFCBANK26DECFUT", "HDFCBANK",
            underlying_symbol="HDFCBANK", underlying_key="NSE_EQ|HDFCBANK",
            expiry_date=expiry, lot_size=550,
        ),
        Instrument(
            "NSE_FO|ASHOKLEY_FUT", "NSE_FO", "FUT", "NSE", "ASHOKLEY26DECFUT", "ASHOKLEY",
            underlying_symbol="ASHOKLEY", underlying_key="NSE_EQ|ASHOKLEY",
            expiry_date=expiry, lot_size=5000,
        ),
        # Index option to ensure benchmark appears in option_chain_underlying_keys
        Instrument(
            "NSE_FO|NIFTY_CE", "NSE_FO", "CE", "NSE", "NIFTY26DEC24000CE", "NIFTY",
            underlying_symbol="NIFTY", underlying_key="NSE_INDEX|Nifty 50",
            expiry_date=expiry, lot_size=75,
        ),
        # Duplicate active equity to test deduplication
        Instrument(
            "NSE_EQ|INFY", "NSE_EQ", "EQ", "NSE", "INFY", "Infosys", isin="INE009A01021"
        ),
    ]


@pytest.mark.asyncio
async def test_build_target_universe_and_persist(tmp_path: Path) -> None:
    constituents = [
        {"symbol": "HDFCBANK", "industry": "Banking", "isin": "INE040A01034"},
        {"symbol": "INFY", "industry": "Information Technology", "isin": "INE009A01021"},
        {"symbol": "CONGLO", "industry": "Diversified", "isin": "INE000D01001"},
    ]
    sector_map = {
        "industry_to_sector_index": {
            "Banking": "Nifty Bank",
            "Information Technology": "Nifty IT",
        },
        "fno_symbol_overrides": {
            "ASHOKLEY": "Nifty Auto",
        },
    }
    universe = build_target_universe(
        _universe_instruments(),
        constituents,
        sector_map,
        as_of=date(2026, 12, 20),
    )

    eq_keys = {inst.instrument_key for inst in universe["equity_instruments"]}
    assert eq_keys == {"NSE_EQ|HDFCBANK", "NSE_EQ|INFY", "NSE_EQ|CONGLO", "NSE_EQ|ASHOKLEY"}
    assert "NSE_EQ|SUSP" not in eq_keys
    assert len(universe["equity_instruments"]) == 4  # deduplicated

    assert universe["sector_mapping"]["HDFCBANK"]["sector_index_key"] == "NSE_INDEX|Nifty Bank"
    assert universe["sector_mapping"]["INFY"]["sector_index_key"] == "NSE_INDEX|Nifty IT"
    assert universe["sector_mapping"]["ASHOKLEY"]["sector_index_key"] == "NSE_INDEX|Nifty Auto"
    assert universe["sector_mapping"]["CONGLO"]["sector"] == "UNKNOWN"
    assert universe["sector_mapping"]["CONGLO"]["sector_index_key"] is None

    assert {inst.instrument_key for inst in universe["fno_underlyings"]} == {
        "NSE_EQ|HDFCBANK",
        "NSE_EQ|ASHOKLEY",
    }
    assert set(universe["option_chain_underlying_keys"]) == {
        "NSE_EQ|HDFCBANK",
        "NSE_EQ|ASHOKLEY",
        "NSE_INDEX|Nifty 50",
    }
    assert len(universe["nearest_futures"]) == 2
    assert len(universe["index_instruments"]) == 4

    # Enforce maximum subscription count
    capped = build_target_universe(
        _universe_instruments(),
        constituents,
        sector_map,
        max_subscriptions=5,
        as_of=date(2026, 12, 20),
    )
    assert len(capped["subscription_keys"]) == 5
    assert capped["truncated"] is True

    # Persist through ScannerRepository into a temp SQLite database
    db = Database(tmp_path / "universe.db")
    await db.initialize()
    repo = ScannerRepository(db)
    try:
        persisted = await persist_universe_instruments(repo, universe)
        assert persisted == 10  # 4 indices + 4 equities + 2 futures
        hdfc = await repo.get_instrument("NSE_EQ|HDFCBANK")
        assert hdfc is not None
        assert hdfc.sector == "Nifty Bank"
        assert hdfc.sector_index_key == "NSE_INDEX|Nifty Bank"
    finally:
        await db.close()
