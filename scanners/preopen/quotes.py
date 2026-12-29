"""Batched Upstox V3 quote & daily OHLC fetchers for the pre-open universe."""

from __future__ import annotations

import math
from collections.abc import Sequence
from datetime import date, datetime
from typing import Any

from common.clock import parse_exchange_timestamp, to_ist
from common.errors import UpstoxAPIError
from common.rate_limiter import PRIORITY_HIGH, use_request_priority
from scanners.preopen.models import PreopenDailyBar, PreopenQuote
from upstox.rest_client import UpstoxRestClient

_MAX_BATCH_KEYS = 500


def _fin_float(value: Any) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        num = float(value)
    except (TypeError, ValueError):
        return None
    return num if math.isfinite(num) else None


def _pos_float(value: Any) -> float | None:
    num = _fin_float(value)
    return num if num is not None and num > 0 else None


def _non_neg_float(value: Any) -> float | None:
    num = _fin_float(value)
    return num if num is not None and num >= 0 else None


def _non_neg_int(value: Any) -> int | None:
    num = _non_neg_float(value)
    return int(round(num)) if num is not None else None


def _chunks(keys: Sequence[str], size: int) -> list[list[str]]:
    return [list(keys[i : i + size]) for i in range(0, len(keys), size)]


def _normalize_key(response_key: str, entry: dict[str, Any], requested_set: set[str]) -> str:
    token = entry.get("instrument_token")
    if isinstance(token, str) and token.strip():
        return token.strip()
    alt = str(response_key).replace(":", "|", 1)
    if alt in requested_set:
        return alt
    return str(response_key)


def _extract_top_price(depth: Any, side: str) -> float | None:
    if not isinstance(depth, dict):
        return None
    levels = depth.get(side)
    if not isinstance(levels, list) or not levels:
        return None
    first = levels[0]
    if not isinstance(first, dict):
        return None
    return _pos_float(first.get("price"))


def _extract_prev_close(entry: dict[str, Any], last_price: float | None) -> float | None:
    prev_ohlc = entry.get("prev_ohlc")
    if isinstance(prev_ohlc, dict):
        pc = _pos_float(prev_ohlc.get("close"))
        if pc is not None:
            return pc
    net_change = _fin_float(entry.get("net_change"))
    if last_price is not None and net_change is not None and (last_price - net_change) > 0:
        return last_price - net_change
    ohlc = entry.get("ohlc")
    if isinstance(ohlc, dict):
        pc = _pos_float(ohlc.get("close"))
        if pc is not None:
            return pc
    return None


def _extract_ts(entry: dict[str, Any]) -> datetime | None:
    raw = entry.get("timestamp") or entry.get("last_trade_time")
    if raw is None or isinstance(raw, bool):
        return None
    try:
        return to_ist(parse_exchange_timestamp(raw))
    except Exception:
        return None


async def get_full_quotes_batched(
    client: UpstoxRestClient,
    instrument_keys: Sequence[str],
    *,
    batch_size: int = _MAX_BATCH_KEYS,
    priority: int = PRIORITY_HIGH,
) -> dict[str, PreopenQuote]:
    """Fetch full market quotes in <=500-key batches via GET /v3/market-quote/quotes."""
    cleaned = [k.strip() for k in dict.fromkeys(instrument_keys) if isinstance(k, str) and k.strip()]
    if not cleaned:
        return {}
    eff_batch = max(1, min(int(batch_size), _MAX_BATCH_KEYS))
    requested_set = set(cleaned)
    results: dict[str, PreopenQuote] = {}

    with use_request_priority(priority):
        for batch in _chunks(cleaned, eff_batch):
            payload = await client.get_json(
                "/v3/market-quote/quotes",
                params={"instrument_key": ",".join(batch)},
            )
            data = payload.get("data")
            if not isinstance(data, dict):
                raise UpstoxAPIError("Upstox quotes response is missing 'data' object.")
            for resp_key, entry in data.items():
                if not isinstance(entry, dict):
                    continue
                key = _normalize_key(str(resp_key), entry, requested_set)
                last_price = _pos_float(entry.get("last_price"))
                prev_close = _extract_prev_close(entry, last_price)
                depth = entry.get("depth")
                results[key] = PreopenQuote(
                    instrument_key=key,
                    last_price=last_price,
                    previous_close=prev_close,
                    volume=_non_neg_int(entry.get("volume")),
                    total_buy_qty=_non_neg_float(entry.get("total_buy_quantity")),
                    total_sell_qty=_non_neg_float(entry.get("total_sell_quantity")),
                    lower_circuit=_pos_float(entry.get("lower_circuit_limit")),
                    upper_circuit=_pos_float(entry.get("upper_circuit_limit")),
                    bid_price=_extract_top_price(depth, "buy"),
                    ask_price=_extract_top_price(depth, "sell"),
                    timestamp=_extract_ts(entry),
                )
    return results


async def get_daily_ohlc_batched(
    client: UpstoxRestClient,
    instrument_keys: Sequence[str],
    trading_day: date,
    *,
    batch_size: int = _MAX_BATCH_KEYS,
) -> dict[str, PreopenDailyBar]:
    """Fetch finalized daily OHLCV bars in <=500-key batches via GET /v3/market-quote/ohlc."""
    cleaned = [k.strip() for k in dict.fromkeys(instrument_keys) if isinstance(k, str) and k.strip()]
    if not cleaned:
        return {}
    eff_batch = max(1, min(int(batch_size), _MAX_BATCH_KEYS))
    requested_set = set(cleaned)
    bars: dict[str, PreopenDailyBar] = {}

    for batch in _chunks(cleaned, eff_batch):
        payload = await client.get_json(
            "/v3/market-quote/ohlc",
            params={"instrument_key": ",".join(batch), "interval": "1d"},
        )
        data = payload.get("data")
        if not isinstance(data, dict):
            raise UpstoxAPIError("Upstox OHLC quote response is missing 'data' object.")
        for resp_key, entry in data.items():
            if not isinstance(entry, dict):
                continue
            key = _normalize_key(str(resp_key), entry, requested_set)
            ohlc = entry.get("live_ohlc") if isinstance(entry.get("live_ohlc"), dict) else entry.get("ohlc")
            if not isinstance(ohlc, dict):
                continue
            o = _pos_float(ohlc.get("open"))
            h = _pos_float(ohlc.get("high"))
            lo = _pos_float(ohlc.get("low"))
            c = _pos_float(ohlc.get("close")) or _pos_float(entry.get("last_price"))
            if o is None or h is None or lo is None or c is None:
                continue
            raw_vol = _non_neg_int(ohlc.get("volume"))
            if raw_vol is None:
                raw_vol = _non_neg_int(entry.get("volume")) or 0
            avg_price = _pos_float(entry.get("average_price")) or c
            turnover = float(avg_price * raw_vol)
            bars[key] = PreopenDailyBar(
                instrument_key=key,
                trade_date=trading_day,
                open=o,
                high=max(h, o, c),
                low=min(lo, o, c),
                close=c,
                volume=raw_vol,
                turnover=turnover,
            )
    return bars
