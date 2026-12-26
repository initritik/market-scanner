"""Tests for isolated BSE SENSEX ingestion, expiry-day checks, verdicts, take flow, and E2E isolation."""

from __future__ import annotations

import asyncio
import gzip
import json
import time as time_mod
from datetime import date, datetime, time, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock

import pytest
from telegram.ext import CallbackQueryHandler, ConversationHandler

from alerts.telegram_bot import _AWAITING_EXPIRY_FILL, ScannerTelegramBot
from common.clock import IST
from common.errors import DataValidationError
from common.models import Candle, Direction, Instrument, Section, Signal, Tick
from config import Settings, load_settings
from data.aggregator import CandleAggregator
from data.universe import build_target_universe, select_stream_subscriptions
from risk.charges import calculate_option_round_trip_charges, round_inr
from risk.portfolio import PortfolioRiskManager
from scanners.expiry.checks import calculate_option_min_target, evaluate_expiry_snapshot
from scanners.expiry.formatter import build_expiry_keyboard, format_expiry_recommendation, format_expiry_status
from scanners.expiry.models import ExpiryLegState, ExpiryVerdict
from scanners.expiry.parser import parse_expiry_fills
from scanners.expiry.repository import ExpiryRepository
from scanners.expiry.service import ExpiryManager, NIFTY_INDEX_KEY, detect_expiring_indices_today
from scanners.expiry.verdict import evaluate_expiry_verdict
from storage.db import Database
from storage.repositories import ScannerRepository
from upstox.instruments import SENSEX_INDEX_KEY, parse_bse_sensex_bod_file
from upstox.stream_manager import normalize_feed_message

_BOT_SECRET = "123456:ABCDEFGHijklmnopqrstuvwxyz12345"
_CHAT_ID = "999999"


def _settings(**overrides: str) -> Settings:
    env = {
        "UPSTOX_ACCESS_TOKEN": "tok",
        "UPSTOX_TOKEN_EXPIRES_AT": "2027-01-15T03:30:00+05:30",
        "TELEGRAM_BOT_TOKEN": _BOT_SECRET,
        "TELEGRAM_CHAT_ID": _CHAT_ID,
        "DAILY_MAX_LOSS_INR": "3000",
        "EXPIRY_ALERTS_ENABLED": "true",
        "EXPIRY_SHADOW_MODE": "false",
        "EXPIRY_MAX_LOSS_PER_TRADE_INR": "5000",
        "EXPIRY_MAX_LOSS_PER_DAY_INR": "10000",
        "EXPIRY_SPREAD_LIMIT_PCT": "0.015",
        "EXPIRY_MIN_OPTION_VOLUME": "500",
        "EXPIRY_MIN_OPTION_OI": "10000",
        "EXPIRY_MIN_TOP_BOOK_LOTS": "3",
        "EXPIRY_MIN_NET_RR": "1.5",
        "EXPIRY_MAX_DATA_AGE_SECONDS": "30",
    }
    env.update(overrides)
    return load_settings(env)


def _epoch_ms(dt: datetime) -> int:
    return int(dt.timestamp() * 1000)


def _make_option_row(
    *,
    key: str,
    symbol: str,
    opt_type: str,
    strike: float,
    expiry: str,
    lot_size: int = 25,
    bid: float = 100.0,
    ask: float = 101.0,
    oi: int = 50_000,
    prev_oi: int = 40_000,
    volume: int = 5_000,
    bid_qty: int | None = 150,
    ask_qty: int | None = 150,
    delta: float = 0.5,
    iv: float = 16.0,
    gamma: float = 0.004,
    theta: float = -12.0,
    spot: float = 24000.0,
) -> dict[str, Any]:
    md: dict[str, Any] = {
        "ltp": (bid + ask) / 2.0,
        "bid_price": bid,
        "ask_price": ask,
        "oi": oi,
        "prev_oi": prev_oi,
        "volume": volume,
    }
    if bid_qty is not None:
        md["bid_qty"] = bid_qty
    if ask_qty is not None:
        md["ask_qty"] = ask_qty
    return {
        "instrument_key": key,
        "trading_symbol": symbol,
        "instrument_type": opt_type,
        "strike_price": strike,
        "expiry": expiry,
        "lot_size": lot_size,
        "underlying_spot_price": spot,
        "market_data": md,
        "option_greeks": {"delta": delta, "iv": iv, "gamma": gamma, "theta": theta},
    }


def _bullish_nifty_chain(expiry: str = "2026-12-22", spot: float = 24050.0, lot_size: int = 25) -> list[dict[str, Any]]:
    return [
        _make_option_row(
            key="NSE_FO|N24000CE",
            symbol="NIFTY 24000 CE",
            opt_type="CE",
            strike=24000.0,
            expiry=expiry,
            lot_size=lot_size,
            bid=120.0,
            ask=121.0,
            oi=80_000,
            prev_oi=70_000,
            volume=15_000,
            delta=0.52,
            spot=spot,
        ),
        _make_option_row(
            key="NSE_FO|N24000PE",
            symbol="NIFTY 24000 PE",
            opt_type="PE",
            strike=24000.0,
            expiry=expiry,
            lot_size=lot_size,
            bid=115.0,
            ask=116.0,
            oi=120_000,
            prev_oi=80_000,
            volume=18_000,
            delta=-0.48,
            spot=spot,
        ),
        _make_option_row(
            key="NSE_FO|N24200CE",
            symbol="NIFTY 24200 CE",
            opt_type="CE",
            strike=24200.0,
            expiry=expiry,
            lot_size=lot_size,
            bid=55.0,
            ask=55.5,
            oi=90_000,
            prev_oi=85_000,
            volume=12_000,
            delta=0.25,
            spot=spot,
        ),
        _make_option_row(
            key="NSE_FO|N24200PE",
            symbol="NIFTY 24200 PE",
            opt_type="PE",
            strike=24200.0,
            expiry=expiry,
            lot_size=lot_size,
            bid=180.0,
            ask=181.5,
            oi=70_000,
            prev_oi=50_000,
            volume=8_000,
            delta=-0.72,
            spot=spot,
        ),
    ]


def _bullish_bars(instrument_key: str, day: date) -> list[Candle]:
    bars: list[Candle] = []
    base = 23900.0
    for i in range(45):
        ts = datetime.combine(day, time(9, 15), tzinfo=IST) + timedelta(minutes=i)
        o = base + i * 3.0
        bars.append(
            Candle(
                instrument_key=instrument_key,
                timestamp=ts,
                interval="1m",
                open=o,
                high=o + 5.0,
                low=o - 1.0,
                close=o + 4.0,
                volume=1000 + i * 10,
            )
        )
    return bars


class _FakeApp:
    def __init__(self) -> None:
        self.handlers: list[Any] = []
        self.bot = SimpleNamespace(send_message=AsyncMock())
        self.updater = SimpleNamespace(running=False, start_polling=AsyncMock(), stop=AsyncMock())
        self.initialize = AsyncMock()
        self.start = AsyncMock()
        self.stop = AsyncMock()
        self.shutdown = AsyncMock()

    def add_handler(self, handler: Any) -> None:
        self.handlers.append(handler)


class _FakeStream:
    def __init__(self) -> None:
        self.subscribed: list[str] = []
        self.unsubscribed: list[str] = []

    def is_connected(self) -> bool:
        return True

    def get_feed_age_seconds(self) -> float:
        return 0.5

    def is_intraday_safe(self) -> bool:
        return True

    def get_subscribed_keys(self) -> list[str]:
        return list(self.subscribed)

    async def subscribe_active_trade_instruments(self, keys: list[str]) -> None:
        self.subscribed.extend(keys)

    async def unsubscribe_instruments(self, keys: list[str]) -> None:
        self.unsubscribed.extend(keys)


def _fake_update(*, chat_id: str = _CHAT_ID, text: str = "", callback_data: str | None = None) -> Any:
    msg = SimpleNamespace(text=text, reply_text=AsyncMock())
    query = (
        SimpleNamespace(data=callback_data, answer=AsyncMock(), edit_message_reply_markup=AsyncMock())
        if callback_data is not None
        else None
    )
    return SimpleNamespace(
        effective_chat=SimpleNamespace(id=chat_id),
        effective_message=msg,
        callback_query=query,
    )


def _fake_context(args: list[str] | None = None, user_data: dict[str, Any] | None = None) -> Any:
    return SimpleNamespace(args=args or [], user_data={} if user_data is None else user_data)


# ---------------------------------------------------------------------------
# 1. BSE SENSEX parsing, universe isolation, stream top-of-book parsing
# ---------------------------------------------------------------------------


def test_parse_bse_sensex_bod_and_universe_isolation(tmp_path: Path) -> None:
    as_of = date(2026, 12, 24)
    future_exp = _epoch_ms(datetime(2026, 12, 31, 15, 30, tzinfo=IST))
    past_exp = _epoch_ms(datetime(2026, 12, 17, 15, 30, tzinfo=IST))
    records = [
        {"segment": "BSE_INDEX", "instrument_type": "INDEX", "instrument_key": SENSEX_INDEX_KEY, "trading_symbol": "SENSEX", "name": "BSE SENSEX"},
        {"segment": "BSE_INDEX", "instrument_type": "INDEX", "instrument_key": "BSE_INDEX|BANKEX", "trading_symbol": "BANKEX", "name": "BSE BANKEX"},
        {"segment": "BSE_FO", "instrument_type": "CE", "instrument_key": "BSE_FO|S1", "trading_symbol": "SENSEX 80000 CE", "underlying_key": SENSEX_INDEX_KEY, "underlying_symbol": "SENSEX", "expiry": future_exp, "lot_size": 25, "tick_size": 5.0},
        {"segment": "BSE_FO", "instrument_type": "PE", "instrument_key": "BSE_FO|S2_OLD", "trading_symbol": "SENSEX 79000 PE", "underlying_key": SENSEX_INDEX_KEY, "underlying_symbol": "SENSEX", "expiry": past_exp, "lot_size": 25, "tick_size": 5.0},
        {"segment": "BSE_FO", "instrument_type": "CE", "instrument_key": "BSE_FO|BANKEX1", "trading_symbol": "BANKEX 50000 CE", "underlying_key": "BSE_INDEX|BANKEX", "underlying_symbol": "BANKEX", "expiry": future_exp, "lot_size": 15, "tick_size": 5.0},
        {"segment": "BSE_EQ", "instrument_type": "A", "instrument_key": "BSE_EQ|INE001", "trading_symbol": "XYZ"},
    ]
    gz_path = tmp_path / "BSE.json.gz"
    gz_path.write_bytes(gzip.compress(json.dumps(records).encode("utf-8")))

    parsed = parse_bse_sensex_bod_file(gz_path, as_of=as_of)
    assert {i.instrument_key for i in parsed} == {SENSEX_INDEX_KEY, "BSE_FO|S1"}
    opt = next(i for i in parsed if i.instrument_key == "BSE_FO|S1")
    assert opt.exchange == "BSE"
    assert opt.lot_size == 25
    assert opt.tick_size == pytest.approx(0.05)

    # Confirm BSE instruments stay completely out of NSE Intraday/Swing/F&O universes & default stream list.
    nse_idx = Instrument(
        instrument_key=NIFTY_INDEX_KEY, segment="NSE_INDEX", instrument_type="INDEX", exchange="NSE",
        trading_symbol="Nifty 50", name="Nifty 50",
    )
    nse_eq = Instrument(
        instrument_key="NSE_EQ|INE001A", segment="NSE_EQ", instrument_type="EQ", exchange="NSE",
        trading_symbol="ABC", name="ABC", isin="INE001A",
    )
    uni = build_target_universe(
        [nse_idx, nse_eq, *parsed],
        [{"symbol": "ABC", "industry": "IT", "isin": "INE001A"}],
        {"industry_to_index": {}, "symbol_overrides": {}, "index_aliases": {}},
        as_of=as_of,
    )
    all_uni_keys = {
        *(i.instrument_key for i in uni["index_instruments"]),
        *(i.instrument_key for i in uni["equity_instruments"]),
        *(i.instrument_key for i in uni["nearest_futures"]),
        *uni["option_chain_underlying_keys"],
    }
    assert SENSEX_INDEX_KEY not in all_uni_keys
    assert "BSE_FO|S1" not in all_uni_keys

    subs = select_stream_subscriptions([nse_idx, nse_eq, *parsed], as_of=as_of)
    assert SENSEX_INDEX_KEY not in subs["subscription_keys"]
    assert "BSE_FO|S1" not in subs["subscription_keys"]


def test_stream_top_of_book_and_aggregator_quote() -> None:
    ts_dt = datetime(2026, 12, 22, 10, 0, 5, tzinfo=IST)
    payload = {
        "feeds": {
            "NSE_FO|N24000CE": {
                "fullFeed": {
                    "marketFF": {
                        "ltpc": {"ltp": 120.5, "ltt": _epoch_ms(ts_dt)},
                        "vtt": 1500,
                        "oi": 50000,
                        "atp": 118.2,
                        "marketLevel": {
                            "bidAskQuote": [{"bidP": 120.0, "askP": 121.0, "bidQ": 100, "askQ": 125}]
                        },
                    }
                }
            }
        }
    }
    ticks = normalize_feed_message(payload)
    assert len(ticks) == 1
    assert ticks[0].bid_price == 120.0
    assert ticks[0].ask_price == 121.0
    assert ticks[0].bid_qty == 100
    assert ticks[0].ask_qty == 125

    agg = CandleAggregator()
    agg.process_tick(ticks[0])
    quote = agg.get_latest_quote("NSE_FO|N24000CE")
    assert quote is not None
    assert quote["bid_price"] == 120.0
    assert quote["ask_price"] == 121.0
    assert quote["bid_qty"] == 100
    assert quote["ask_qty"] == 125
    assert quote["atp"] == 118.2


# ---------------------------------------------------------------------------
# 2. Dynamic expiry detection & non-expiry / disabled zero-call gates
# ---------------------------------------------------------------------------


def test_detect_expiring_indices_dynamically() -> None:
    mon_holiday_shifted = date(2026, 12, 21)
    wed_holiday_shifted = date(2026, 12, 23)
    both_day = date(2026, 12, 31)
    contracts = [
        Instrument("NSE_FO|N1", "NSE_FO", "CE", "NSE", "NIFTY CE", "NIFTY CE", underlying_key=NIFTY_INDEX_KEY, underlying_symbol="NIFTY", expiry_date=mon_holiday_shifted, lot_size=25),
        Instrument("BSE_FO|S1", "BSE_FO", "PE", "BSE", "SENSEX PE", "SENSEX PE", underlying_key=SENSEX_INDEX_KEY, underlying_symbol="SENSEX", expiry_date=wed_holiday_shifted, lot_size=25),
        Instrument("NSE_FO|N2", "NSE_FO", "CE", "NSE", "NIFTY CE2", "NIFTY CE2", underlying_key=NIFTY_INDEX_KEY, underlying_symbol="NIFTY", expiry_date=both_day, lot_size=25),
        Instrument("BSE_FO|S2", "BSE_FO", "CE", "BSE", "SENSEX CE2", "SENSEX CE2", underlying_key=SENSEX_INDEX_KEY, underlying_symbol="SENSEX", expiry_date=both_day, lot_size=25),
    ]
    assert detect_expiring_indices_today(mon_holiday_shifted, contracts) == ["NIFTY"]
    assert detect_expiring_indices_today(wed_holiday_shifted, contracts) == ["SENSEX"]
    assert detect_expiring_indices_today(both_day, contracts) == ["NIFTY", "SENSEX"]
    assert detect_expiring_indices_today(date(2026, 12, 22), contracts) == []


@pytest.mark.asyncio
async def test_non_expiry_day_and_disabled_make_zero_calls(tmp_path: Path) -> None:
    db = Database(tmp_path / "gate.db")
    await db.initialize()
    try:
        main_repo = ScannerRepository(db)
        exp_repo = ExpiryRepository(db)
        await main_repo.upsert_instruments(
            [
                Instrument("NSE_FO|N1", "NSE_FO", "CE", "NSE", "NIFTY CE", "NIFTY CE", underlying_key=NIFTY_INDEX_KEY, underlying_symbol="NIFTY", expiry_date=date(2026, 12, 29), lot_size=25)
            ]
        )
        chain_calls = AsyncMock(return_value=[])
        sent_recs = AsyncMock(return_value=True)
        sent_status = AsyncMock(return_value=True)
        stream = _FakeStream()

        mgr = ExpiryManager(
            _settings(),
            exp_repo,
            main_repo,
            CandleAggregator(),
            option_chain_fetcher=chain_calls,
            stream_manager=stream,
            send_recommendation=sent_recs,
            send_status=sent_status,
            clock=lambda: datetime(2026, 12, 22, 10, 0, tzinfo=IST),
        )
        res = await mgr.tick_once()
        assert res == {"active": False, "reason": "non_expiry_day"}
        assert chain_calls.call_count == 0
        assert sent_recs.call_count == 0
        assert sent_status.call_count == 0
        assert stream.subscribed == []

        # Disabled flag gate even on expiry day
        disabled_mgr = ExpiryManager(
            _settings(EXPIRY_ALERTS_ENABLED="false", EXPIRY_SHADOW_MODE="true"),
            exp_repo,
            main_repo,
            CandleAggregator(),
            option_chain_fetcher=chain_calls,
            send_recommendation=sent_recs,
            clock=lambda: datetime(2026, 12, 29, 10, 0, tzinfo=IST),
        )
        # Shadow mode still runs; both False disables completely
        both_off = ExpiryManager(
            load_settings(
                {
                    "UPSTOX_ACCESS_TOKEN": "tok",
                    "UPSTOX_TOKEN_EXPIRES_AT": "2027-01-15T03:30:00+05:30",
                    "TELEGRAM_BOT_TOKEN": _BOT_SECRET,
                    "TELEGRAM_CHAT_ID": _CHAT_ID,
                    "EXPIRY_ALERTS_ENABLED": "false",
                    "EXPIRY_SHADOW_MODE": "false",
                }
            ),
            exp_repo,
            main_repo,
            CandleAggregator(),
            option_chain_fetcher=chain_calls,
            clock=lambda: datetime(2026, 12, 29, 10, 0, tzinfo=IST),
        )
        assert await both_off.tick_once() == {"active": False, "reason": "disabled"}
        assert chain_calls.call_count == 0
        assert disabled_mgr is not None
    finally:
        await db.close()


# ---------------------------------------------------------------------------
# 3. Checks, NO_TRADE, forbidden words, shadow mode, and outcomes
# ---------------------------------------------------------------------------


def test_checks_trade_pass_sensex_proxy_and_no_forbidden_words() -> None:
    day = date(2026, 12, 22)
    now_dt = datetime(2026, 12, 22, 10, 0, 10, tzinfo=IST)
    settings = _settings()
    chain = _bullish_nifty_chain(day.isoformat(), spot=24050.0)
    bars = _bullish_bars(NIFTY_INDEX_KEY, day)
    rec = evaluate_expiry_snapshot(
        index_symbol="NIFTY",
        index_key=NIFTY_INDEX_KEY,
        exchange="NSE",
        expiry_date=day,
        now_ist_dt=now_dt,
        spot=24050.0,
        spot_timestamp=now_dt - timedelta(seconds=5),
        chain_fetched_at=now_dt - timedelta(seconds=3),
        option_chain=chain,
        bars_1m=bars,
        opening_range={"high": 23940.0, "low": 23890.0},
        baseline={"pdh": 23980.0, "pdl": 23800.0, "pdc": 23910.0},
        spot_atp=None,
        india_vix=14.2,
        previous_snapshots=[],
        other_index_context={"symbol": "SENSEX", "spot": 79500.0, "expiring_today": False},
        daily_realized_pnl=0.0,
        settings=settings,
    )
    assert rec["decision"] == "TRADE"
    assert rec["checks_passed"] == rec["checks_total"] == 7
    assert rec["legs"][0]["side"] == "BUY"  # BUY hedge leg listed first!
    oi_chk = next(c for c in rec["checks"] if c["name"] == "OI")
    assert oi_chk["details"]["max_pain_role"] == "context_only"
    assert "context only" in oi_chk["summary"]
    trend_chk = next(c for c in rec["checks"] if c["name"] == "Trend")
    assert trend_chk["details"]["vwap_source"] == "day_vwap"

    rendered = format_expiry_recommendation(rec)
    low_rendered = rendered.lower()
    assert "checks passed: 7 of 7" in low_rendered
    for banned in ("sure", "guaranteed", "surely profit"):
        assert banned not in low_rendered

    # SENSEX explicitly labels India VIX as Nifty-based proxy & fails when limits unset.
    unset_settings = load_settings(
        {
            "UPSTOX_ACCESS_TOKEN": "tok",
            "UPSTOX_TOKEN_EXPIRES_AT": "2027-01-15T03:30:00+05:30",
            "TELEGRAM_BOT_TOKEN": _BOT_SECRET,
            "TELEGRAM_CHAT_ID": _CHAT_ID,
            "EXPIRY_ALERTS_ENABLED": "false",
            "EXPIRY_SHADOW_MODE": "true",
        }
    )
    s_rec = evaluate_expiry_snapshot(
        index_symbol="SENSEX",
        index_key=SENSEX_INDEX_KEY,
        exchange="BSE",
        expiry_date=day,
        now_ist_dt=now_dt,
        spot=24050.0,
        spot_timestamp=now_dt - timedelta(seconds=5),
        chain_fetched_at=now_dt - timedelta(seconds=3),
        option_chain=chain,
        bars_1m=bars,
        opening_range={"high": 23940.0, "low": 23890.0},
        baseline={"pdh": 23980.0, "pdl": 23800.0, "pdc": 23910.0},
        spot_atp=None,
        india_vix=14.2,
        previous_snapshots=[],
        other_index_context=None,
        daily_realized_pnl=0.0,
        settings=unset_settings,
    )
    vol_chk = next(c for c in s_rec["checks"] if c["name"] == "Volatility")
    assert vol_chk["details"]["india_vix_is_proxy"] is True
    assert "Nifty-based proxy" in vol_chk["summary"]
    risk_chk = next(c for c in s_rec["checks"] if c["name"] == "Risk")
    assert risk_chk["passed"] is False
    assert "not configured" in risk_chk["summary"]
    assert s_rec["decision"] == "NO_TRADE"


def test_checks_fail_stale_liquidity_and_book_depth() -> None:
    day = date(2026, 12, 22)
    now_dt = datetime(2026, 12, 22, 10, 0, 10, tzinfo=IST)
    bad_chain = [
        _make_option_row(
            key="NSE_FO|CE1", symbol="CE1", opt_type="CE", strike=24000.0, expiry=day.isoformat(),
            bid=90.0, ask=100.0, oi=500, volume=10, bid_qty=25, ask_qty=25,
        ),
        _make_option_row(
            key="NSE_FO|PE1", symbol="PE1", opt_type="PE", strike=24000.0, expiry=day.isoformat(),
            bid=90.0, ask=100.0, oi=500, volume=10, bid_qty=25, ask_qty=25,
        ),
    ]
    rec = evaluate_expiry_snapshot(
        index_symbol="NIFTY",
        index_key=NIFTY_INDEX_KEY,
        exchange="NSE",
        expiry_date=day,
        now_ist_dt=now_dt,
        spot=24000.0,
        spot_timestamp=now_dt - timedelta(seconds=45),  # stale > 30s
        chain_fetched_at=now_dt - timedelta(seconds=5),
        option_chain=bad_chain,
        bars_1m=[],
        opening_range=None,
        baseline=None,
        spot_atp=24000.0,
        india_vix=15.0,
        previous_snapshots=[],
        other_index_context=None,
        daily_realized_pnl=0.0,
        settings=_settings(),
    )
    by_name = {c["name"]: c for c in rec["checks"]}
    assert by_name["Data"]["passed"] is False
    assert by_name["Liquidity"]["passed"] is False
    assert "3 lots" in by_name["Liquidity"]["summary"]
    assert by_name["Trend"]["details"]["vwap_source"] == "atp_proxy"
    assert rec["decision"] == "NO_TRADE"


# ---------------------------------------------------------------------------
# 4. Parser & all 7 deterministic verdict rules + trailing stop + exit order
# ---------------------------------------------------------------------------


def test_parse_expiry_fills_valid_and_invalid() -> None:
    assert parse_expiry_fills("1=112.5x2, 2=40x2", allowed_leg_numbers={1, 2}, required_leg_numbers={1, 2}) == {
        1: (112.5, 2),
        2: (40.0, 2),
    }
    for bad in ("", "1=112.5", "3=10x1", "1=0x1", "1=10x0", "1=10x1, 1=11x1"):
        with pytest.raises(DataValidationError):
            parse_expiry_fills(bad, allowed_leg_numbers={1, 2}, required_leg_numbers={1})
    with pytest.raises(DataValidationError, match="Missing fill"):
        parse_expiry_fills("1=112.5x2", allowed_leg_numbers={1, 2}, required_leg_numbers={1, 2})


def _leg_state(
    leg_no: int = 1,
    *,
    side: str = "BUY",
    entry: float = 100.0,
    exec_price: float | None = 110.0,
    stop: float | None = 70.0,
    min_tgt: float | None = 102.0,
    tgt: float | None = 160.0,
    age: float | None = 5.0,
    planned: int = 2,
    taken: int = 1,
    net_pnl: float | None = 200.0,
    trailed: bool = False,
) -> ExpiryLegState:
    return ExpiryLegState(
        leg_number=leg_no,
        instrument_key=f"NSE_FO|L{leg_no}",
        trading_symbol=f"NIFTY 24000 {'CE' if leg_no == 1 else 'PE'}",
        exchange="NSE",
        option_type="CE",
        side=side,
        strike_price=24000.0 + (leg_no - 1) * 200.0,
        lot_size=25,
        planned_lots=planned,
        taken_lots=taken,
        entry_price=entry,
        executable_price=exec_price,
        price_source="ws_bid" if side == "BUY" else "ws_ask",
        stop_price=stop,
        min_target_price=min_tgt,
        target_price=tgt,
        trailed_to_min_target=trailed,
        net_pnl_now=net_pnl,
        charges_now=50.0,
        data_age_seconds=age,
        exit_action="SELL" if side == "BUY" else "BUY BACK",
    )


def test_all_seven_verdict_rules_and_exit_order_and_trail() -> None:
    dt_mid = datetime(2026, 12, 22, 12, 30, tzinfo=IST)
    dt_late = datetime(2026, 12, 22, 15, 10, tzinfo=IST)
    buy_leg = _leg_state(1, side="BUY", exec_price=110.0)
    sell_leg = _leg_state(2, side="SELL", entry=50.0, exec_price=40.0, stop=70.0, min_tgt=48.0, tgt=10.0)

    # Rule 1: Stale data (> 30s) -> DATA STALE (never WAIT)
    r1 = evaluate_expiry_verdict(
        now_ist_dt=dt_mid,
        legs=[_leg_state(1, age=31.0), sell_leg],
        basket_net_pnl=100.0,
        realized_pnl_today=0.0,
        basket_target_net_profit=1000.0,
        trade_max_loss_inr=2000.0,
        daily_max_loss_inr=5000.0,
    )
    assert r1.rule_index == 1 and r1.verdict == ExpiryVerdict.DATA_STALE and r1.immediate is True
    assert [x["action"] for x in r1.exit_order] == ["BUY BACK", "SELL"]  # Short before hedge!

    # Rule 2: Stop hit / trade or daily max loss -> EXIT NOW
    # Single-leg uses leg-level stop; multi-leg spread uses basket-level stop (short leg ordered first!).
    r2_stop = evaluate_expiry_verdict(
        now_ist_dt=dt_mid,
        legs=[_leg_state(1, exec_price=69.0, stop=70.0)],
        basket_net_pnl=-500.0,
        realized_pnl_today=0.0,
        basket_target_net_profit=1000.0,
        trade_max_loss_inr=2000.0,
        daily_max_loss_inr=5000.0,
    )
    assert r2_stop.rule_index == 2 and r2_stop.verdict == ExpiryVerdict.EXIT_NOW and r2_stop.immediate is True

    r2_spread_stop = evaluate_expiry_verdict(
        now_ist_dt=dt_mid,
        legs=[_leg_state(1, exec_price=75.0), sell_leg],
        basket_net_pnl=-500.0,
        realized_pnl_today=0.0,
        basket_target_net_profit=1000.0,
        trade_max_loss_inr=2000.0,
        daily_max_loss_inr=5000.0,
        basket_stop_value=42.0,
    )
    assert r2_spread_stop.rule_index == 2 and r2_spread_stop.verdict == ExpiryVerdict.EXIT_NOW
    assert r2_spread_stop.exit_order[0]["side"] == "SELL"  # short leg first

    r2_daily = evaluate_expiry_verdict(
        now_ist_dt=dt_mid,
        legs=[buy_leg],
        basket_net_pnl=-1000.0,
        realized_pnl_today=-4000.0,
        basket_target_net_profit=1000.0,
        trade_max_loss_inr=5000.0,
        daily_max_loss_inr=5000.0,
    )
    assert r2_daily.rule_index == 2 and "daily max loss" in r2_daily.reason

    # Rule 3: Time >= 15:10 -> EXIT NOW (exercise STT)
    r3 = evaluate_expiry_verdict(
        now_ist_dt=dt_late,
        legs=[buy_leg, sell_leg],
        basket_net_pnl=200.0,
        realized_pnl_today=0.0,
        basket_target_net_profit=2000.0,
        trade_max_loss_inr=2000.0,
        daily_max_loss_inr=5000.0,
    )
    assert r3.rule_index == 3 and r3.verdict == ExpiryVerdict.EXIT_NOW
    assert "exercise STT" in r3.reason

    # Rule 4: Target hit -> BOOK PROFIT
    r4 = evaluate_expiry_verdict(
        now_ist_dt=dt_mid,
        legs=[_leg_state(1, exec_price=161.0, tgt=160.0)],
        basket_net_pnl=1500.0,
        realized_pnl_today=0.0,
        basket_target_net_profit=1000.0,
        trade_max_loss_inr=2000.0,
        daily_max_loss_inr=5000.0,
    )
    assert r4.rule_index == 4 and r4.verdict == ExpiryVerdict.BOOK_PROFIT and r4.immediate is True

    # Rule 5: Net >= 0 and reversed -> EXIT at minimum target or better
    r5 = evaluate_expiry_verdict(
        now_ist_dt=dt_mid,
        legs=[buy_leg],
        basket_net_pnl=0.0,
        realized_pnl_today=0.0,
        basket_target_net_profit=1000.0,
        trade_max_loss_inr=2000.0,
        daily_max_loss_inr=5000.0,
        trend_or_oi_reversed=True,
    )
    assert r5.rule_index == 5 and r5.verdict == ExpiryVerdict.EXIT_AT_MIN_TARGET

    # Rule 6: Valid setup, inside range, under planned, not losing, within limits -> ADD
    r6 = evaluate_expiry_verdict(
        now_ist_dt=dt_mid,
        legs=[_leg_state(1, taken=1, planned=2, net_pnl=100.0)],
        basket_net_pnl=100.0,
        realized_pnl_today=0.0,
        basket_target_net_profit=1000.0,
        trade_max_loss_inr=2000.0,
        daily_max_loss_inr=5000.0,
        setup_still_valid=True,
        spot_price=24050.0,
        entry_range={"low": 24000.0, "high": 24100.0},
        additional_loss_if_add_inr=500.0,
    )
    assert r6.rule_index == 6 and r6.verdict == ExpiryVerdict.ADD

    # Losing leg never triggers ADD (falls through to Rule 7 WAIT/HOLD)
    r6_no_avg = evaluate_expiry_verdict(
        now_ist_dt=dt_mid,
        legs=[_leg_state(1, taken=1, planned=2, net_pnl=-50.0)],
        basket_net_pnl=-50.0,
        realized_pnl_today=0.0,
        basket_target_net_profit=1000.0,
        trade_max_loss_inr=2000.0,
        daily_max_loss_inr=5000.0,
        setup_still_valid=True,
        spot_price=24050.0,
        entry_range={"low": 24000.0, "high": 24100.0},
        additional_loss_if_add_inr=500.0,
    )
    assert r6_no_avg.rule_index == 7 and r6_no_avg.verdict == ExpiryVerdict.WAIT_HOLD

    # Trailing stop raises stop to min_target once net profit >= half target
    r7_trail = evaluate_expiry_verdict(
        now_ist_dt=dt_mid,
        legs=[_leg_state(1, stop=70.0, min_tgt=102.0, net_pnl=600.0)],
        basket_net_pnl=600.0,
        realized_pnl_today=0.0,
        basket_target_net_profit=1000.0,
        trade_max_loss_inr=2000.0,
        daily_max_loss_inr=5000.0,
    )
    assert r7_trail.rule_index == 7
    assert r7_trail.updated_stops == {1: 102.0}
    assert "trailed" in r7_trail.reason.lower()


# ---------------------------------------------------------------------------
# 5. Telegram XLEG:/XTAKE: handlers, valid_until rejection, commands, restart
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_take_flow_commands_valid_until_and_restart_recovery(tmp_path: Path) -> None:
    day = date(2026, 12, 22)
    clock_state = [datetime(2026, 12, 22, 12, 0, tzinfo=IST)]
    db = Database(tmp_path / "expiry_flow.db")
    await db.initialize()
    try:
        settings = _settings()
        main_repo = ScannerRepository(db)
        exp_repo = ExpiryRepository(db)
        stream = _FakeStream()
        risk_mgr = PortfolioRiskManager(main_repo, settings, trading_day_provider=lambda: day)

        await main_repo.upsert_instruments(
            [
                Instrument("NSE_FO|N24000CE", "NSE_FO", "CE", "NSE", "NIFTY 24000 CE", "NIFTY 24000 CE", underlying_key=NIFTY_INDEX_KEY, underlying_symbol="NIFTY", expiry_date=day, lot_size=25),
                Instrument("NSE_FO|N24200CE", "NSE_FO", "CE", "NSE", "NIFTY 24200 CE", "NIFTY 24200 CE", underlying_key=NIFTY_INDEX_KEY, underlying_symbol="NIFTY", expiry_date=day, lot_size=25),
            ]
        )
        chain = _bullish_nifty_chain(day.isoformat(), spot=24050.0)
        sent_recs: list[dict[str, Any]] = []
        sent_statuses: list[dict[str, Any]] = []

        async def _send_rec(rec: dict[str, Any], sel: Any) -> bool:
            sent_recs.append(rec)
            return True

        async def _send_status(snap: dict[str, Any]) -> bool:
            sent_statuses.append(snap)
            return True

        agg2 = CandleAggregator()
        for b in _bullish_bars(NIFTY_INDEX_KEY, day):
            agg2.process_tick(Tick(instrument_key=NIFTY_INDEX_KEY, timestamp=b.timestamp, ltp=b.open, volume_delta=b.volume // 2))
            agg2.process_tick(Tick(instrument_key=NIFTY_INDEX_KEY, timestamp=b.timestamp + timedelta(seconds=30), ltp=b.close, volume_delta=b.volume // 2))
        agg2.process_tick(Tick(instrument_key=NIFTY_INDEX_KEY, timestamp=clock_state[0] - timedelta(seconds=2), ltp=24050.0, volume_delta=1000))
        await main_repo.upsert_daily_baseline(
            {"instrument_key": NIFTY_INDEX_KEY, "trade_date": day.isoformat(), "pdh": 23980.0, "pdl": 23800.0, "pdc": 23910.0, "is_complete": 1, "updated_at": clock_state[0].isoformat()}
        )

        mgr = ExpiryManager(
            settings,
            exp_repo,
            main_repo,
            agg2,
            option_chain_fetcher=AsyncMock(return_value=chain),
            india_vix_provider=AsyncMock(return_value=14.0),
            stream_manager=stream,
            send_recommendation=_send_rec,
            send_status=_send_status,
            clock=lambda: clock_state[0],
        )
        # Midday 12:00 STILL scans on expiry day!
        res = await mgr.tick_once()
        assert res["active"] is True
        assert len(sent_recs) == 1
        rec = sent_recs[0]
        db_rec = await exp_repo.get_recommendation(rec["id"])
        assert db_rec is not None and db_rec["sent_to_telegram"] is True

        fake_app = _FakeApp()
        bot = ScannerTelegramBot(
            settings,
            main_repo,
            risk_mgr,
            expiry_manager=mgr,
            application=fake_app,
            trading_day_provider=lambda: day,
            clock=lambda: clock_state[0],
        )
        # Verify XTAKE & XLEG handlers are registered BEFORE catch-all CallbackQueryHandler!
        catch_all_idx = next(
            i for i, h in enumerate(fake_app.handlers) if isinstance(h, CallbackQueryHandler) and h.pattern is None
        )
        xtake_idx = next(
            i
            for i, h in enumerate(fake_app.handlers)
            if isinstance(h, ConversationHandler)
            and any(isinstance(ep, CallbackQueryHandler) and "XTAKE" in str(getattr(ep.pattern, "pattern", "")) for ep in h.entry_points)
        )
        xleg_idx = next(
            i for i, h in enumerate(fake_app.handlers) if isinstance(h, CallbackQueryHandler) and "XLEG" in str(getattr(h.pattern, "pattern", ""))
        )
        assert xtake_idx < catch_all_idx and xleg_idx < catch_all_idx

        # Toggle leg 2 off, then tap XTAKE:
        upd_leg = _fake_update(callback_data=f"XLEG:{rec['id']}:2")
        await bot._handle_expiry_leg_toggle(upd_leg, _fake_context())
        assert mgr.get_selected_legs(rec["id"], rec) == {1}

        ctx = _fake_context()
        upd_take = _fake_update(callback_data=f"XTAKE:{rec['id']}")
        state = await bot._handle_expiry_take_callback(upd_take, ctx)
        assert state == _AWAITING_EXPIRY_FILL

        # Submit short-form fill for selected leg 1 only:
        upd_fill = _fake_update(text="1=120.5x1")
        end_state = await bot._handle_expiry_fill_submission(upd_fill, ctx)
        assert end_state == ConversationHandler.END
        assert set(stream.subscribed) == {NIFTY_INDEX_KEY, rec["legs"][0]["instrument_key"]}

        # 15m recommendations are now stopped for the day!
        sess = await exp_repo.get_session(day)
        assert sess["recommendations_stopped"] is True

        # Reject averaging down a losing leg via /expiry_add
        upd_add_bad = _fake_update()
        await bot._cmd_expiry_add(upd_add_bad, _fake_context(["1", "110.0", "1"]))
        assert "average down" in upd_add_bad.effective_message.reply_text.call_args.kwargs["text"].lower()

        # Reject exceeding EXPIRY_MAX_LOSS_PER_TRADE_INR via /expiry_add
        upd_add_cap = _fake_update()
        await bot._cmd_expiry_add(upd_add_cap, _fake_context(["1", "125.0", "5"]))
        assert "EXPIRY_MAX_LOSS_PER_TRADE_INR" in upd_add_cap.effective_message.reply_text.call_args.kwargs["text"]

        # Valid /expiry_add succeeds
        upd_add_ok = _fake_update()
        await bot._cmd_expiry_add(upd_add_ok, _fake_context(["1", "125.0", "1"]))
        assert "2 lot(s)" in upd_add_ok.effective_message.reply_text.call_args.kwargs["text"]

        # /expiry_status works
        agg2.process_tick(Tick(instrument_key=rec["legs"][0]["instrument_key"], timestamp=clock_state[0], ltp=126.0, bid_price=125.5, ask_price=126.5, bid_qty=100, ask_qty=100))
        upd_status = _fake_update()
        await bot._cmd_expiry_status(upd_status, _fake_context())
        assert "EXPIRY STATUS" in upd_status.effective_message.reply_text.call_args.kwargs["text"]

        # Restart recovery re-subscribes open leg + index!
        restart_stream = _FakeStream()
        restarted_mgr = ExpiryManager(
            settings,
            exp_repo,
            main_repo,
            agg2,
            stream_manager=restart_stream,
            clock=lambda: clock_state[0],
        )
        recov = await restarted_mgr.resume_on_startup(day)
        assert recov["open_positions"] == 1
        assert set(recov["resubscribed_keys"]) == {NIFTY_INDEX_KEY, rec["legs"][0]["instrument_key"]}

        # Assert exact NSE option charges net P&L in /expiry_exit & keyboard callback_data <= 64 bytes
        markup = build_expiry_keyboard(rec["id"], rec["legs"])
        assert markup is not None
        for row in markup.inline_keyboard:
            for btn in row:
                assert btn.callback_data is not None and len(btn.callback_data.encode("utf-8")) <= 64

        # /expiry_exit computes net P&L after NSE option charges, closes position & unsubscribes!
        upd_exit = _fake_update()
        await bot._cmd_expiry_exit(upd_exit, _fake_context(["1", "130.0"]))
        exit_text = upd_exit.effective_message.reply_text.call_args.kwargs["text"]
        assert "position closed" in exit_text
        expected_bd = calculate_option_round_trip_charges("BUY", 122.75, 130.0, 50, exchange="NSE")
        assert f"₹{float(round_inr(expected_bd.net_pnl)):,.2f}" in exit_text
        assert "Net P&amp;L:" in exit_text
        assert set(stream.unsubscribed) == {rec["legs"][0]["instrument_key"]}
        assert NIFTY_INDEX_KEY not in stream.unsubscribed
        # Confirm expiry loss/PnL NEVER touches PortfolioRiskManager's daily loss lock!
        assert await risk_mgr.is_daily_loss_locked() is False

        # Outcome logging at 15m/30m/60m/15:15
        clock_state[0] = datetime(2026, 12, 22, 15, 16, tzinfo=IST)
        agg2.process_tick(Tick(instrument_key=NIFTY_INDEX_KEY, timestamp=clock_state[0], ltp=24120.0, volume_delta=100))
        await mgr._update_outcomes(day, clock_state[0])
        updated_rec = await exp_repo.get_recommendation(rec["id"])
        assert updated_rec is not None
        assert updated_rec["outcome_15m"] is not None
        assert updated_rec["outcome_30m"] is not None
        assert updated_rec["outcome_60m"] is not None
        assert updated_rec["outcome_1515"] is not None

        # Reject taps past valid_until (tested on an untaken recommendation)
        expired_rec = dict(rec)
        expired_rec["id"] = "xrec-expired-test"
        expired_rec["alert_key"] = "EXPIRY:EXPIRED:TEST"
        expired_rec["status"] = "ACTIVE"
        expired_rec["valid_until"] = datetime(2026, 12, 22, 12, 10, tzinfo=IST).isoformat()
        await exp_repo.insert_recommendation_if_new(expired_rec)
        _, expired_err = await mgr.validate_rec_for_take(
            "xrec-expired-test", now_dt=datetime(2026, 12, 22, 12, 11, tzinfo=IST)
        )
        assert expired_err is not None and "expired" in expired_err.lower()

        # /expiry_stop command works cleanly
        upd_stop = _fake_update()
        await bot._cmd_expiry_stop(upd_stop, _fake_context())
        assert "stopped" in upd_stop.effective_message.reply_text.call_args.kwargs["text"].lower()
    finally:
        await db.close()


@pytest.mark.asyncio
async def test_simulated_expiry_day_e2e_isolation_and_crash_resilience(tmp_path: Path) -> None:
    """Simulated expiry day: Intraday + F&O + Expiry running together; expiry loss/crash stay isolated."""
    day = date(2026, 12, 22)
    now_dt = datetime(2026, 12, 22, 12, 0, tzinfo=IST)
    db = Database(tmp_path / "e2e_iso.db")
    await db.initialize()
    try:
        settings = _settings(DAILY_MAX_LOSS_INR="3000", EXPIRY_MAX_LOSS_PER_TRADE_INR="5000", EXPIRY_MAX_LOSS_PER_DAY_INR="10000")
        main_repo = ScannerRepository(db)
        exp_repo = ExpiryRepository(db)
        risk_mgr = PortfolioRiskManager(main_repo, settings, trading_day_provider=lambda: day)
        agg = CandleAggregator()

        # Record a huge expiry loss directly in expiry_sessions (exceeds DAILY_MAX_LOSS_INR=3000).
        await exp_repo.upsert_session(day, now_dt, add_realized_pnl=-8000.0)
        assert await risk_mgr.is_daily_loss_locked() is False  # Completely isolated!

        # Inject a crash inside ExpiryManager.tick_once; verify it alerts once and never stops other loops.
        alerts: list[str] = []
        crash_calls = 0

        async def _send_alert(msg: str) -> None:
            alerts.append(msg)

        mgr = ExpiryManager(
            settings,
            exp_repo,
            main_repo,
            agg,
            send_alert=_send_alert,
            clock=lambda: now_dt,
            loop_interval_seconds=0.01,
        )

        async def _boom() -> dict[str, Any]:
            nonlocal crash_calls
            crash_calls += 1
            raise RuntimeError("simulated expiry boom")

        mgr.tick_once = _boom  # type: ignore[method-assign]
        mgr.start()
        try:
            # Concurrently deliver Intraday & F&O alerts and verify latency + isolation.
            fake_app = _FakeApp()
            bot = ScannerTelegramBot(
                settings,
                main_repo,
                risk_mgr,
                expiry_manager=mgr,
                application=fake_app,
                trading_day_provider=lambda: day,
                clock=lambda: now_dt,
            )
            t0 = time_mod.monotonic()
            intraday_sig = Signal(
                id="sig-intra-e2e",
                timestamp=now_dt,
                trading_day=day,
                section=Section.INTRADAY,
                symbol="RELIANCE",
                instrument_key="NSE_EQ|REL",
                direction=Direction.BULLISH,
                timeframe="1m",
                score=5,
                entry_price=1000.0,
                stop_loss=990.0,
                target_1=1020.0,
                suggested_qty=100,
            )
            fno_sig = Signal(
                id="sig-fno-e2e",
                timestamp=now_dt,
                trading_day=day,
                section=Section.FNO,
                symbol="INFY",
                instrument_key="NSE_EQ|INFY",
                direction=Direction.BULLISH,
                timeframe="5m",
                score=4,
                entry_price=1500.0,
                suggested_qty=400,
            )
            _, inserted_intra = await main_repo.insert_signal_if_new(intraday_sig)
            _, inserted_fno = await main_repo.insert_signal_if_new(fno_sig)
            assert inserted_intra is True
            assert inserted_fno is True
            assert await bot.send_signal(intraday_sig) is True
            assert await bot.send_signal(fno_sig) is True
            elapsed_ms = (time_mod.monotonic() - t0) * 1000.0
            await asyncio.sleep(0.05)
        finally:
            await mgr.stop()

        assert crash_calls >= 2
        assert len(alerts) == 1  # Alerted ONCE per day despite repeated crashes!
        assert "RuntimeError" in alerts[0]
        assert fake_app.bot.send_message.call_count == 2
        assert elapsed_ms < 2000.0  # No material latency impact on other loops.
        saved = await main_repo.get_signals(day)
        assert {s.id for s in saved} == {"sig-intra-e2e", "sig-fno-e2e"}
        assert await risk_mgr.is_daily_loss_locked() is False
    finally:
        await db.close()
