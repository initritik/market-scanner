"""Regular active NSE_EQ cash-equity universe loader from Upstox NSE.json.gz."""

from __future__ import annotations

import csv
import io
import json
import logging
from datetime import date
from decimal import Decimal
from pathlib import Path
from typing import Any

from common.clock import current_trading_date, parse_exchange_timestamp
from scanners.preopen.models import PreopenInstrument
from upstox.instruments import _decode_gzip_json_list

logger = logging.getLogger(__name__)

_ALLOWED_SERIES = frozenset({"", "EQ", "NORMAL"})
_INACTIVE_STATUSES = frozenset({"INACTIVE", "SUSPENDED", "DELISTED", "EXPIRED"})
_NON_EQ_SUFFIXES = (
    "-BE", "-BZ", "-SM", "-ST", "-IL", "-IT", "-BL", "-BT",
    "-GC", "-GS", "-TB", "-SG", "-RR", "-IV", "-RE", "-GB",
)


def _is_non_regular_symbol(symbol: str) -> bool:
    upper = symbol.strip().upper()
    if not upper:
        return True
    if upper.endswith(_NON_EQ_SUFFIXES):
        return True
    if "-" in upper:
        tail = upper.rsplit("-", 1)[1]
        if tail.startswith(("N", "Y", "Z", "T", "P", "W")) and len(tail) <= 3:
            return True
    return False


def _tick_rupees(value: Any) -> float:
    if value is None or isinstance(value, bool):
        return 0.05
    try:
        numeric = float(value)
    except (TypeError, ValueError):
        return 0.05
    if numeric <= 0:
        return 0.05
    return float(Decimal(str(numeric)) / Decimal("100"))


def _load_sector_lookup(
    nifty500_csv_path: Path | None,
    sector_map_path: Path | None,
) -> tuple[dict[str, str], dict[str, str]]:
    """Return ``(industry_by_isin, industry_by_symbol)`` and optional symbol overrides."""
    industry_by_isin: dict[str, str] = {}
    industry_by_symbol: dict[str, str] = {}
    overrides: dict[str, str] = {}
    industry_to_index: dict[str, str] = {}

    if sector_map_path is not None and sector_map_path.is_file():
        try:
            raw_map = json.loads(sector_map_path.read_text(encoding="utf-8"))
            if isinstance(raw_map, dict):
                raw_ind = raw_map.get("industry_to_sector_index") or {}
                if isinstance(raw_ind, dict):
                    industry_to_index = {
                        str(k).strip().casefold(): str(v).strip()
                        for k, v in raw_ind.items()
                        if v
                    }
                raw_ovr = raw_map.get("fno_symbol_overrides") or {}
                if isinstance(raw_ovr, dict):
                    overrides = {
                        str(k).strip().upper(): str(v).strip()
                        for k, v in raw_ovr.items()
                        if v
                    }
        except (OSError, json.JSONDecodeError) as exc:
            logger.warning("Pre-open failed to read sector_map.json: %s", exc)

    if nifty500_csv_path is not None and nifty500_csv_path.is_file():
        try:
            text = nifty500_csv_path.read_text(encoding="utf-8").lstrip("\ufeff")
            reader = csv.DictReader(io.StringIO(text))
            for row in reader:
                sym = str(row.get("Symbol") or "").strip().upper()
                isin = str(row.get("ISIN Code") or "").strip().upper()
                ind = str(row.get("Industry") or "").strip()
                mapped = industry_to_index.get(ind.casefold(), ind) if ind else ""
                if isin and mapped:
                    industry_by_isin[isin] = mapped
                if sym and mapped:
                    industry_by_symbol[sym] = mapped
        except OSError as exc:
            logger.warning("Pre-open failed to read Nifty 500 CSV: %s", exc)

    # Return combined lookups keyed by (sector_by_isin, sector_by_symbol with overrides applied).
    merged_by_symbol = {**industry_by_symbol, **overrides}
    return industry_by_isin, merged_by_symbol


def load_regular_nse_eq_universe(
    bod_path: Path,
    *,
    as_of: date | None = None,
    nifty500_csv_path: Path | None = None,
    sector_map_path: Path | None = None,
) -> tuple[list[PreopenInstrument], dict[str, str]]:
    """Load all active regular NSE_EQ ``EQ`` stocks plus NSE_INDEX key-by-name lookup.

    Filters out non-regular series (``BE``, ``BZ``, ``SM``, ``ST``, T2T/debt suffixes),
    inactive/suspended records, and non-``INE`` equity ISINs. Never restricts to Nifty 50.
    """
    path = Path(bod_path)
    if not path.is_file():
        raise FileNotFoundError(f"NSE BOD file not found: {path}")
    records = _decode_gzip_json_list(path.read_bytes(), str(path))
    effective_date = as_of or current_trading_date()

    # Pass 1: find all active F&O-eligible underlying keys & indices.
    fno_underlying_keys: set[str] = set()
    fno_underlying_symbols: set[str] = set()
    index_by_name: dict[str, str] = {}

    for rec in records:
        if not isinstance(rec, dict):
            continue
        segment = str(rec.get("segment") or "").strip().upper()
        inst_type = str(rec.get("instrument_type") or "").strip().upper()
        status = str(rec.get("status") or "").strip().upper()
        if rec.get("active") is False or status in _INACTIVE_STATUSES:
            continue

        if segment == "NSE_INDEX" and inst_type == "INDEX":
            name = str(rec.get("name") or rec.get("trading_symbol") or "").strip()
            key = str(rec.get("instrument_key") or "").strip()
            if name and key:
                index_by_name[name] = key
            continue

        if segment == "NSE_FO" and inst_type == "FUT":
            raw_exp = rec.get("expiry")
            if raw_exp is None or isinstance(raw_exp, bool):
                continue
            try:
                if parse_exchange_timestamp(raw_exp).date() < effective_date:
                    continue
            except Exception:
                continue
            uk = str(rec.get("underlying_key") or "").strip()
            us = str(rec.get("underlying_symbol") or "").strip().upper()
            if uk:
                fno_underlying_keys.add(uk)
            if us:
                fno_underlying_symbols.add(us)

    sector_by_isin, sector_by_symbol = _load_sector_lookup(nifty500_csv_path, sector_map_path)
    index_by_cf = {name.casefold(): key for name, key in index_by_name.items()}

    # Pass 2: collect all active regular NSE_EQ equities.
    seen_keys: set[str] = set()
    equities: list[PreopenInstrument] = []
    for rec in records:
        if not isinstance(rec, dict):
            continue
        if str(rec.get("segment") or "").strip().upper() != "NSE_EQ":
            continue
        if str(rec.get("instrument_type") or "").strip().upper() != "EQ":
            continue
        status = str(rec.get("status") or "").strip().upper()
        if rec.get("active") is False or status in _INACTIVE_STATUSES:
            continue

        raw_series = str(rec.get("security_type") or rec.get("series") or "").strip().upper()
        if raw_series not in _ALLOWED_SERIES:
            continue

        key = str(rec.get("instrument_key") or "").strip()
        sym = str(rec.get("trading_symbol") or "").strip().upper()
        if not key or key in seen_keys or _is_non_regular_symbol(sym):
            continue

        raw_isin = str(rec.get("isin") or "").strip().upper()
        if raw_isin and not raw_isin.startswith("INE"):
            # Skip ETFs/bonds/REITs/InvITs when ISIN identifies a non-corporate equity.
            if not raw_isin.startswith("IN9"):
                continue
        isin = raw_isin or None

        name = str(rec.get("name") or sym).strip()
        sector = (
            sector_by_symbol.get(sym)
            or (sector_by_isin.get(isin) if isin else None)
            or None
        )
        sector_idx_key = index_by_cf.get(sector.casefold()) if sector else None
        is_fno = key in fno_underlying_keys or sym in fno_underlying_symbols

        seen_keys.add(key)
        equities.append(
            PreopenInstrument(
                instrument_key=key,
                symbol=sym,
                name=name,
                isin=isin,
                tick_size=_tick_rupees(rec.get("tick_size")),
                is_fno_eligible=is_fno,
                sector=sector,
                sector_index_key=sector_idx_key,
            )
        )

    equities.sort(key=lambda item: item.symbol)
    return equities, index_by_name
