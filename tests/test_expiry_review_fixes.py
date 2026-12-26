"""Regression tests for defects found in review of commit 57e1625 (Items 0-7)."""

from __future__ import annotations

import asyncio
import dataclasses
from datetime import date, datetime, time, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock

import pytest

from common.clock import IST
from common.models import Instrument, Tick
from config import PROJECT_ROOT, Settings, load_settings
from data.aggregator import CandleAggregator
from scanners.expiry.models import ExpiryPosition, ExpiryPositionLeg
from scanners.expiry.repository import ExpiryRepository
from scanners.expiry.service import ExpiryManager, NIFTY_INDEX_KEY
from storage.db import Database
from storage.repositories import ScannerRepository
from upstox.stream_manager import StreamManager


def _settings(**overrides: str) -> Settings:
    env = {
        "UPSTOX_ACCESS_TOKEN": "tok",
        "UPSTOX_TOKEN_EXPIRES_AT": "2027-01-15T03:30:00+05:30",
        "TELEGRAM_BOT_TOKEN": "123456:ABCDEFGHijklmnopqrstuvwxyz12345",
        "TELEGRAM_CHAT_ID": "999999",
        "DAILY_MAX_LOSS_INR": "3000",
        "EXPIRY_ALERTS_ENABLED": "true",
        "EXPIRY_SHADOW_MODE": "false",
        "EXPIRY_MAX_LOSS_PER_TRADE_INR": "5000",
        "EXPIRY_MAX_LOSS_PER_DAY_INR": "10000",
    }
    env.update(overrides)
    return load_settings(env)


class _FakeStreamer:
    def __init__(self, api_client: Any, keys: list[str]) -> None:
        self.keys = list(keys)
        self.handlers: dict[str, Any] = {}
        self.subscribe_calls: list[tuple[list[str], str]] = []
        self.unsubscribe_calls: list[list[str]] = []

    def on(self, event: str, handler: Any) -> None:
        self.handlers[event] = handler

    def auto_reconnect(self, enabled: bool) -> None:
        pass

    def connect(self) -> None:
        if "open" in self.handlers:
            self.handlers["open"]()

    def disconnect(self) -> None:
        pass

    def subscribe(self, keys: list[str], mode: str) -> None:
        self.subscribe_calls.append((list(keys), mode))

    def unsubscribe(self, keys: list[str]) -> None:
        self.unsubscribe_calls.append(list(keys))


def _parse_env_example() -> dict[str, str]:
    parsed: dict[str, str] = {}
    for raw in (PROJECT_ROOT / ".env.example").read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        parsed[k.strip()] = v.split("#", 1)[0].strip()
    return parsed


# ---------------------------------------------------------------------------
# Item 0: Safe default in .env.example
# ---------------------------------------------------------------------------


def test_item0_env_example_safe_defaults() -> None:
    env = _parse_env_example()
    assert env["EXPIRY_ALERTS_ENABLED"].lower() == "false"
    assert env["EXPIRY_SHADOW_MODE"].lower() == "true"


# ---------------------------------------------------------------------------
# Item 1: Closing an expiry position must never unsubscribe base NIFTY 50
#         or keys still used by another open expiry position / F&O trade
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_item1_closing_expiry_position_keeps_base_nifty_subscribed(tmp_path: Path) -> None:
    day = date(2026, 12, 22)
    now_dt = datetime(2026, 12, 22, 12, 0, tzinfo=IST)
    db = Database(tmp_path / "item1.db")
    await db.initialize()
    try:
        settings = _settings()
        main_repo = ScannerRepository(db)
        exp_repo = ExpiryRepository(db)
        agg = CandleAggregator()
        created: list[_FakeStreamer] = []

        def factory(api_client: Any, keys: list[str]) -> _FakeStreamer:
            s = _FakeStreamer(api_client, keys)
            created.append(s)
            return s

        async def fast_sleep(delay: float) -> None:
            await asyncio.sleep(0.005)

        sm = StreamManager(
            settings,
            agg,
            streamer_factory=factory,
            clock=lambda: now_dt,
            sleep=fast_sleep,
            heartbeat_interval_seconds=10.0,
        )
        await sm.start([NIFTY_INDEX_KEY, "NSE_EQ|RELIANCE"])
        for _ in range(50):
            if sm.is_connected():
                break
            await asyncio.sleep(0.01)
        assert NIFTY_INDEX_KEY in sm.get_subscribed_keys()

        # Simulate taking and closing a single-leg NIFTY expiry position.
        leg_key = "NSE_FO|N24000CE"
        pos = ExpiryPosition(
            id="xpos-item1",
            recommendation_id=None,
            trading_day=day,
            index_symbol="NIFTY",
            index_key=NIFTY_INDEX_KEY,
            expiry_date=day,
            exchange="NSE",
            strategy_name="LONG_CALL",
            direction="BULLISH",
            entry_spot=24000.0,
            planned_legs=[],
            entry_range=None,
            basket={},
            status="OPEN",
            opened_at=now_dt,
            legs=(
                ExpiryPositionLeg(
                    id="xleg-item1",
                    position_id="xpos-item1",
                    leg_number=1,
                    instrument_key=leg_key,
                    trading_symbol="NIFTY 24000 CE",
                    exchange="NSE",
                    option_type="CE",
                    side="BUY",
                    strike_price=24000.0,
                    expiry_date=day,
                    lot_size=25,
                    planned_lots=1,
                    taken_lots=1,
                    entry_price=100.0,
                    stop_price=70.0,
                    min_target_price=102.0,
                    target_price=160.0,
                ),
            ),
        )
        await exp_repo.create_position(pos, now_dt=now_dt)
        await sm.subscribe_active_trade_instruments([NIFTY_INDEX_KEY, leg_key])

        mgr = ExpiryManager(
            settings,
            exp_repo,
            main_repo,
            agg,
            stream_manager=sm,
            clock=lambda: now_dt,
        )
        await mgr.exit_leg(1, 110.0, now_dt=now_dt)

        assert NIFTY_INDEX_KEY in sm.get_subscribed_keys()
        assert leg_key not in sm.get_subscribed_keys()
        unsub_flat = [k for call in created[0].unsubscribe_calls for k in call]
        assert NIFTY_INDEX_KEY not in unsub_flat
        assert leg_key in unsub_flat
        await sm.stop()
    finally:
        await db.close()


@pytest.mark.asyncio
async def test_item1_exit_does_not_release_key_shared_with_open_fno_trade_or_other_expiry(tmp_path: Path) -> None:
    day = date(2026, 12, 22)
    now_dt = datetime(2026, 12, 22, 12, 0, tzinfo=IST)
    db = Database(tmp_path / "item1_shared.db")
    await db.initialize()
    try:
        settings = _settings()
        main_repo = ScannerRepository(db)
        exp_repo = ExpiryRepository(db)
        agg = CandleAggregator()
        sm = StreamManager(
            settings,
            agg,
            streamer_factory=lambda api, keys: _FakeStreamer(api, keys),
            clock=lambda: now_dt,
            sleep=lambda d: asyncio.sleep(0.005),
            heartbeat_interval_seconds=10.0,
        )
        shared_key = "NSE_FO|SHARED_OPT"
        await sm.start([NIFTY_INDEX_KEY])
        await sm.subscribe_active_trade_instruments([shared_key])

        # Another open expiry position uses the same option key.
        for pid, idx_sym, idx_key in (("xpos-a", "NIFTY", NIFTY_INDEX_KEY), ("xpos-b", "SENSEX", "BSE_INDEX|SENSEX")):
            await exp_repo.create_position(
                ExpiryPosition(
                    id=pid,
                    recommendation_id=None,
                    trading_day=day,
                    index_symbol=idx_sym,
                    index_key=idx_key,
                    expiry_date=day,
                    exchange="NSE" if idx_sym == "NIFTY" else "BSE",
                    strategy_name="LONG_CALL",
                    direction="BULLISH",
                    entry_spot=24000.0,
                    planned_legs=[],
                    entry_range=None,
                    basket={},
                    status="OPEN",
                    opened_at=now_dt,
                    legs=(
                        ExpiryPositionLeg(
                            id=f"leg-{pid}",
                            position_id=pid,
                            leg_number=1,
                            instrument_key=shared_key,
                            trading_symbol="OPT SHARED",
                            exchange="NSE",
                            option_type="CE",
                            side="BUY",
                            strike_price=24000.0,
                            expiry_date=day,
                            lot_size=25,
                            planned_lots=1,
                            taken_lots=1,
                            entry_price=100.0,
                        ),
                    ),
                ),
                now_dt=now_dt,
            )

        mgr = ExpiryManager(settings, exp_repo, main_repo, agg, stream_manager=sm, clock=lambda: now_dt)
        # Close only xpos-a's leg directly via position check; shared_key MUST stay subscribed!
        pos_a = await exp_repo.get_position("xpos-a")
        assert pos_a is not None
        await mgr._release_position_keys(pos_a, closed_leg_key=shared_key, position_closed=True)
        assert shared_key in sm.get_subscribed_keys()
        await sm.stop()
    finally:
        await db.close()


# ---------------------------------------------------------------------------
# Item 2: Spreads use basket-level stop/target/min-target/trail & consistent
#         same-direction delta/gamma pricing (never per-leg stop/target)
# ---------------------------------------------------------------------------


def test_item2_winning_spread_not_exit_and_losing_spread_beyond_basket_stop_exits() -> None:
    from scanners.expiry.models import ExpiryLegState, ExpiryVerdict
    from scanners.expiry.verdict import evaluate_expiry_verdict

    now_dt = datetime(2026, 12, 22, 12, 0, tzinfo=IST)
    # Exact defect reproduction: long 24000 CE 100 -> 130, short 24150 CE 40 -> 55 (net 60 -> 75, PROFIT!)
    long_leg = ExpiryLegState(
        leg_number=1,
        instrument_key="NSE_FO|N24000CE",
        trading_symbol="NIFTY24000CE",
        exchange="NSE",
        option_type="CE",
        side="BUY",
        strike_price=24000.0,
        lot_size=25,
        planned_lots=1,
        taken_lots=1,
        entry_price=100.0,
        executable_price=130.0,
        price_source="ws_bid",
        stop_price=70.0,  # even if legacy DB row carried a per-leg stop, spread MUST ignore it!
        min_target_price=102.0,
        target_price=160.0,
        trailed_to_min_target=False,
        net_pnl_now=700.0,
        charges_now=50.0,
        data_age_seconds=2.0,
        exit_action="SELL",
    )
    short_leg = ExpiryLegState(
        leg_number=2,
        instrument_key="NSE_FO|N24150CE",
        trading_symbol="NIFTY24150CE",
        exchange="NSE",
        option_type="CE",
        side="SELL",
        strike_price=24150.0,
        lot_size=25,
        planned_lots=1,
        taken_lots=1,
        entry_price=40.0,
        executable_price=55.0,  # above legacy per-leg short stop 52!
        price_source="ws_ask",
        stop_price=52.0,
        min_target_price=38.0,
        target_price=10.0,
        trailed_to_min_target=False,
        net_pnl_now=-425.0,
        charges_now=50.0,
        data_age_seconds=2.0,
        exit_action="BUY BACK",
    )
    win_res = evaluate_expiry_verdict(
        now_ist_dt=now_dt,
        legs=[long_leg, short_leg],
        basket_net_pnl=275.0,
        realized_pnl_today=0.0,
        basket_target_net_profit=1000.0,
        trade_max_loss_inr=5000.0,
        daily_max_loss_inr=10000.0,
        basket_stop_value=42.0,
        basket_min_target_value=64.0,
        basket_target_value=104.0,
    )
    assert win_res.verdict != ExpiryVerdict.EXIT_NOW
    assert win_res.verdict == ExpiryVerdict.WAIT_HOLD

    # Losing spread below basket_stop_value (net 75-35=40 <= 42) MUST exit!
    long_lose = dataclasses.replace(long_leg, executable_price=75.0, net_pnl_now=-675.0)
    short_lose = dataclasses.replace(short_leg, executable_price=35.0, net_pnl_now=75.0)
    lose_res = evaluate_expiry_verdict(
        now_ist_dt=now_dt,
        legs=[long_lose, short_lose],
        basket_net_pnl=-600.0,
        realized_pnl_today=0.0,
        basket_target_net_profit=1000.0,
        trade_max_loss_inr=5000.0,
        daily_max_loss_inr=10000.0,
        basket_stop_value=42.0,
        basket_min_target_value=64.0,
        basket_target_value=104.0,
    )
    assert lose_res.verdict == ExpiryVerdict.EXIT_NOW
    assert lose_res.rule_index == 2
    assert lose_res.exit_order[0]["side"] == "SELL"

    # Basket trailing: at >= 50% target profit, trail basket_stop_value to basket_min_target_value (no per-leg trail!)
    trail_res = evaluate_expiry_verdict(
        now_ist_dt=now_dt,
        legs=[long_leg, short_leg],
        basket_net_pnl=550.0,
        realized_pnl_today=0.0,
        basket_target_net_profit=1000.0,
        trade_max_loss_inr=5000.0,
        daily_max_loss_inr=10000.0,
        basket_stop_value=42.0,
        basket_min_target_value=64.0,
        basket_target_value=104.0,
    )
    assert trail_res.updated_stops == {}
    assert trail_res.updated_basket_stop == 64.0


def test_item2_spread_checks_model_same_direction_and_cap_target_by_width() -> None:
    from common.models import Candle
    from scanners.expiry.checks import evaluate_expiry_snapshot
    from scanners.expiry.formatter import format_expiry_status

    day = date(2026, 12, 22)
    now_dt = datetime(2026, 12, 22, 10, 0, tzinfo=IST)
    bars = [
        Candle(
            instrument_key=NIFTY_INDEX_KEY,
            timestamp=datetime.combine(day, time(9, 15), tzinfo=IST) + timedelta(minutes=i),
            interval="1m",
            open=23900.0 + i * 3.0,
            high=23905.0 + i * 3.0,
            low=23899.0 + i * 3.0,
            close=23904.0 + i * 3.0,
            volume=1000,
        )
        for i in range(45)
    ]
    # Vertical spread 24000 CE / 24150 CE (width = 150, debit = 100.5 - 40 = 60.5)
    chain = [
        {
            "instrument_key": "NSE_FO|24000CE",
            "trading_symbol": "NIFTY24000CE",
            "instrument_type": "CE",
            "strike_price": 24000.0,
            "expiry": day.isoformat(),
            "lot_size": 25,
            "underlying_spot_price": 24050.0,
            "market_data": {"ltp": 100.0, "bid_price": 99.5, "ask_price": 100.5, "oi": 90000, "prev_oi": 70000, "volume": 15000, "bid_qty": 150, "ask_qty": 150},
            "option_greeks": {"delta": 0.52, "iv": 16.0, "gamma": 0.004, "theta": -12.0},
        },
        {
            "instrument_key": "NSE_FO|24000PE",
            "trading_symbol": "NIFTY24000PE",
            "instrument_type": "PE",
            "strike_price": 24000.0,
            "expiry": day.isoformat(),
            "lot_size": 25,
            "underlying_spot_price": 24050.0,
            "market_data": {"ltp": 100.0, "bid_price": 99.5, "ask_price": 100.5, "oi": 130000, "prev_oi": 90000, "volume": 15000, "bid_qty": 150, "ask_qty": 150},
            "option_greeks": {"delta": -0.48, "iv": 16.0, "gamma": 0.004, "theta": -12.0},
        },
        {
            "instrument_key": "NSE_FO|24150CE",
            "trading_symbol": "NIFTY24150CE",
            "instrument_type": "CE",
            "strike_price": 24150.0,
            "expiry": day.isoformat(),
            "lot_size": 25,
            "underlying_spot_price": 24050.0,
            "market_data": {"ltp": 40.5, "bid_price": 40.0, "ask_price": 40.5, "oi": 95000, "prev_oi": 85000, "volume": 12000, "bid_qty": 150, "ask_qty": 150},
            "option_greeks": {"delta": 0.25, "iv": 15.0, "gamma": 0.003, "theta": -8.0},
        },
    ]
    rec = evaluate_expiry_snapshot(
        index_symbol="NIFTY",
        index_key=NIFTY_INDEX_KEY,
        exchange="NSE",
        expiry_date=day,
        now_ist_dt=now_dt,
        spot=24050.0,
        spot_timestamp=now_dt - timedelta(seconds=2),
        chain_fetched_at=now_dt - timedelta(seconds=2),
        option_chain=chain,
        bars_1m=bars,
        opening_range={"high": 23940.0, "low": 23890.0},
        baseline={"pdh": 23980.0, "pdl": 23800.0, "pdc": 23910.0},
        spot_atp=None,
        india_vix=14.0,
        previous_snapshots=[],
        other_index_context=None,
        daily_realized_pnl=0.0,
        settings=_settings(EXPIRY_MAX_LOSS_PER_TRADE_INR="10000", EXPIRY_MAX_LOSS_PER_DAY_INR="20000"),
    )
    basket = rec["basket"]
    assert basket["is_multi_leg"] is True
    width = 150.0
    debit = 100.5 - 40.0
    qty = basket["quantity"]
    max_possible_net = (width - debit) * qty - basket["target_charges"]
    assert basket["net_profit_at_target"] <= max_possible_net + 0.05
    assert basket["basket_target_value"] <= width
    assert basket["basket_stop_value"] < debit
    assert basket["basket_min_target_value"] >= debit
    # Spreads must NOT carry per-leg stop/target levels.
    for leg in rec["legs"]:
        assert leg["stop_price"] is None
        assert leg["target_price"] is None
        assert leg["min_target_price"] is None

    status_text = format_expiry_status(
        {
            "index_symbol": "NIFTY",
            "strategy_name": "BULL_CALL_SPREAD",
            "timestamp": now_dt.isoformat(),
            "max_data_age_seconds": 2.0,
            "verdict": "WAIT/HOLD",
            "reason": "OK",
            "immediate": False,
            "is_multi_leg": True,
            "basket_net_value": 75.0,
            "basket_stop_value": 42.0,
            "basket_min_target_value": 64.0,
            "basket_target_value": 104.0,
            "basket_net_pnl": 275.0,
            "legs": [],
        }
    )
    assert "Basket Stop" in status_text
    assert "Basket Minimum Target" in status_text
    assert "Basket Target" in status_text


# ---------------------------------------------------------------------------
# Item 3: SENSEX expiry subscribes index, backfills 1m + OR, computes baseline,
#         reports missing data explicitly, zero calls on non-expiry days
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_item3_sensex_expiry_subscribes_backfills_and_saves_baseline(tmp_path: Path) -> None:
    from common.models import Candle
    from upstox.instruments import SENSEX_INDEX_KEY

    day = date(2026, 12, 24)
    prev_day = date(2026, 12, 23)
    now_dt = datetime(2026, 12, 24, 10, 0, tzinfo=IST)
    db = Database(tmp_path / "item3.db")
    await db.initialize()
    try:
        settings = _settings()
        main_repo = ScannerRepository(db)
        exp_repo = ExpiryRepository(db)
        agg = CandleAggregator()
        sm = StreamManager(
            settings,
            agg,
            streamer_factory=lambda api, keys: _FakeStreamer(api, keys),
            clock=lambda: now_dt,
            sleep=lambda d: asyncio.sleep(0.005),
            heartbeat_interval_seconds=10.0,
        )
        await sm.start([NIFTY_INDEX_KEY])
        await main_repo.upsert_instruments(
            [
                Instrument("BSE_FO|S1", "BSE_FO", "CE", "BSE", "SENSEX 80000 CE", "SENSEX 80000 CE", underlying_key=SENSEX_INDEX_KEY, underlying_symbol="SENSEX", expiry_date=day, lot_size=25),
            ]
        )
        intraday_candles = [
            Candle(
                instrument_key=SENSEX_INDEX_KEY,
                timestamp=datetime.combine(day, time(9, 15), tzinfo=IST) + timedelta(minutes=i),
                interval="1m",
                open=79000.0 + i * 5.0,
                high=79010.0 + i * 5.0,
                low=78990.0 + i * 5.0,
                close=79005.0 + i * 5.0,
                volume=100,
            )
            for i in range(45)
        ]
        daily_candles = [
            Candle(
                instrument_key=SENSEX_INDEX_KEY,
                timestamp=datetime.combine(prev_day - timedelta(days=i), time(15, 30), tzinfo=IST),
                interval="1d",
                open=78900.0,
                high=79200.0,
                low=78800.0,
                close=79000.0,
                volume=0,
            )
            for i in range(5)
        ]
        intraday_fetcher = AsyncMock(return_value=intraday_candles)
        daily_fetcher = AsyncMock(return_value=daily_candles)
        chain_fetcher = AsyncMock(return_value=[])
        sent_recs: list[dict[str, Any]] = []
        alerts: list[str] = []

        mgr = ExpiryManager(
            settings,
            exp_repo,
            main_repo,
            agg,
            stream_manager=sm,
            option_chain_fetcher=chain_fetcher,
            intraday_candle_fetcher=intraday_fetcher,
            daily_candle_fetcher=daily_fetcher,
            send_recommendation=AsyncMock(side_effect=lambda rec, sel: (sent_recs.append(rec) or True)),
            send_alert=AsyncMock(side_effect=lambda msg: alerts.append(msg)),
            clock=lambda: now_dt,
        )
        await mgr.tick_once()

        assert SENSEX_INDEX_KEY in sm.get_subscribed_keys()
        assert intraday_fetcher.call_count == 1
        assert daily_fetcher.call_count == 1
        assert agg.get_opening_range(SENSEX_INDEX_KEY) is not None
        assert len(agg.get_recent_1m(SENSEX_INDEX_KEY, limit=100)) == 45
        bl = await main_repo.get_daily_baseline(SENSEX_INDEX_KEY, day)
        assert bl is not None and bl["pdh"] == 79200.0 and bl["pdl"] == 78800.0
        await sm.stop()
    finally:
        await db.close()


@pytest.mark.asyncio
async def test_item3_missing_sensex_data_reports_reason_and_alerts_once(tmp_path: Path) -> None:
    from scanners.expiry.formatter import format_expiry_recommendation
    from upstox.instruments import SENSEX_INDEX_KEY

    day = date(2026, 12, 24)
    now_dt = datetime(2026, 12, 24, 10, 0, tzinfo=IST)
    db = Database(tmp_path / "item3_missing.db")
    await db.initialize()
    try:
        settings = _settings()
        main_repo = ScannerRepository(db)
        exp_repo = ExpiryRepository(db)
        agg = CandleAggregator()
        await main_repo.upsert_instruments(
            [
                Instrument("BSE_FO|S1", "BSE_FO", "CE", "BSE", "SENSEX 80000 CE", "SENSEX 80000 CE", underlying_key=SENSEX_INDEX_KEY, underlying_symbol="SENSEX", expiry_date=day, lot_size=25),
            ]
        )
        sent_recs: list[dict[str, Any]] = []
        alerts: list[str] = []

        mgr = ExpiryManager(
            settings,
            exp_repo,
            main_repo,
            agg,
            option_chain_fetcher=AsyncMock(return_value=[]),
            intraday_candle_fetcher=AsyncMock(return_value=[]),
            daily_candle_fetcher=AsyncMock(return_value=[]),
            send_recommendation=AsyncMock(side_effect=lambda rec, sel: (sent_recs.append(rec) or True)),
            send_alert=AsyncMock(side_effect=lambda msg: alerts.append(msg)),
            clock=lambda: now_dt,
        )
        await mgr.tick_once()
        # Run a second scan 16 min later — missing-data Telegram alert must fire only ONCE per day.
        mgr._clock = lambda: now_dt + timedelta(minutes=16)
        await mgr.tick_once()

        assert len(sent_recs) == 2
        assert sent_recs[0]["missing_data"]
        text = format_expiry_recommendation(sent_recs[0])
        assert "Missing data" in text
        assert "1m bars" in text
        assert "baseline" in text.lower()
        assert len(alerts) == 1
        assert "SENSEX" in alerts[0]
    finally:
        await db.close()


# ---------------------------------------------------------------------------
# Item 4: Duplicate-ltt/LTP ticks MUST update bid/ask & book_updated_at/received_at
#         without changing candles/volume; monitoring picks newer of WS vs chain
# ---------------------------------------------------------------------------


def test_item4_duplicate_ltt_tick_updates_book_without_double_counting_volume() -> None:
    ltt = datetime(2026, 12, 22, 10, 0, 0, tzinfo=IST)
    recv1 = datetime(2026, 12, 22, 10, 0, 1, tzinfo=IST)
    recv2 = datetime(2026, 12, 22, 10, 0, 40, tzinfo=IST)
    agg = CandleAggregator()
    agg.process_tick(
        Tick(
            instrument_key="NSE_FO|OPT1",
            timestamp=ltt,
            ltp=100.0,
            vtt=500,
            bid_price=99.0,
            ask_price=101.0,
            bid_qty=100,
            ask_qty=100,
            received_at=recv1,
        )
    )
    # Exact same ltt & LTP, bid dropped 99 -> 60 (no new trade!)
    agg.process_tick(
        Tick(
            instrument_key="NSE_FO|OPT1",
            timestamp=ltt,
            ltp=100.0,
            vtt=500,
            bid_price=60.0,
            ask_price=62.0,
            bid_qty=250,
            ask_qty=200,
            received_at=recv2,
        )
    )
    quote = agg.get_latest_quote("NSE_FO|OPT1")
    assert quote is not None
    assert quote["bid_price"] == 60.0
    assert quote["ask_price"] == 62.0
    assert quote["bid_qty"] == 250
    assert quote["ask_qty"] == 200
    assert quote["timestamp"] == ltt  # Exchange timestamp preserved for candles!
    assert quote["book_updated_at"] == recv2
    assert quote["received_at"] == recv2
    assert agg.get_latest_1m("NSE_FO|OPT1") is None  # no extra candle emitted
    state = agg._states["NSE_FO|OPT1"]
    assert state.current_1m is not None and state.current_1m.volume == 0


@pytest.mark.asyncio
async def test_item4_position_status_prefers_newer_chain_quote_over_older_ws(tmp_path: Path) -> None:
    day = date(2026, 12, 22)
    t_ws = datetime(2026, 12, 22, 12, 0, 0, tzinfo=IST)
    t_chain = datetime(2026, 12, 22, 12, 0, 50, tzinfo=IST)
    t_now = datetime(2026, 12, 22, 12, 0, 55, tzinfo=IST)
    db = Database(tmp_path / "item4.db")
    await db.initialize()
    try:
        settings = _settings()
        main_repo = ScannerRepository(db)
        exp_repo = ExpiryRepository(db)
        agg = CandleAggregator()
        leg_key = "NSE_FO|N24000CE"
        agg.process_tick(
            Tick(
                instrument_key=leg_key,
                timestamp=t_ws,
                ltp=100.0,
                bid_price=99.0,
                ask_price=101.0,
                bid_qty=100,
                ask_qty=100,
                received_at=t_ws,
            )
        )
        pos = ExpiryPosition(
            id="xpos-item4",
            recommendation_id=None,
            trading_day=day,
            index_symbol="NIFTY",
            index_key=NIFTY_INDEX_KEY,
            expiry_date=day,
            exchange="NSE",
            strategy_name="LONG_CALL",
            direction="BULLISH",
            entry_spot=24000.0,
            planned_legs=[],
            entry_range=None,
            basket={},
            status="OPEN",
            opened_at=t_ws,
            legs=(
                ExpiryPositionLeg(
                    id="xleg-item4",
                    position_id="xpos-item4",
                    leg_number=1,
                    instrument_key=leg_key,
                    trading_symbol="NIFTY24000CE",
                    exchange="NSE",
                    option_type="CE",
                    side="BUY",
                    strike_price=24000.0,
                    expiry_date=day,
                    lot_size=25,
                    planned_lots=1,
                    taken_lots=1,
                    entry_price=100.0,
                    stop_price=70.0,
                    min_target_price=102.0,
                    target_price=160.0,
                ),
            ),
        )
        await exp_repo.create_position(pos, now_dt=t_ws)
        mgr = ExpiryManager(settings, exp_repo, main_repo, agg, clock=lambda: t_now)
        mgr._chain_cache["NIFTY"] = (
            t_chain,
            [
                {
                    "instrument_key": leg_key,
                    "market_data": {"bid_price": 80.0, "ask_price": 82.0, "ltp": 81.0},
                }
            ],
        )
        snap = await mgr._build_position_status(pos, t_now, refresh_chain=False)
        assert snap["legs"][0]["executable_price"] == 80.0
        assert snap["legs"][0]["price_source"] == "chain_bid"
        assert snap["verdict"] != "DATA STALE: check Kite now"
    finally:
        await db.close()


# ---------------------------------------------------------------------------
# Item 5: Take/add/exit hedge protection (never silently leave a naked short)
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_item5_reject_unhedged_take_and_add_and_alert_on_hedge_exit(tmp_path: Path) -> None:
    from common.errors import DataValidationError

    day = date(2026, 12, 22)
    now_dt = datetime(2026, 12, 22, 12, 0, tzinfo=IST)
    db = Database(tmp_path / "item5.db")
    await db.initialize()
    try:
        settings = _settings(EXPIRY_MAX_LOSS_PER_TRADE_INR="20000", EXPIRY_MAX_LOSS_PER_DAY_INR="40000")
        main_repo = ScannerRepository(db)
        exp_repo = ExpiryRepository(db)
        agg = CandleAggregator()
        alerts: list[str] = []
        mgr = ExpiryManager(
            settings,
            exp_repo,
            main_repo,
            agg,
            send_alert=AsyncMock(side_effect=lambda msg: alerts.append(msg)),
            clock=lambda: now_dt,
        )

        rec = {
            "id": "xrec-item5",
            "trading_day": day.isoformat(),
            "index_symbol": "NIFTY",
            "index_key": NIFTY_INDEX_KEY,
            "exchange": "NSE",
            "expiry_date": day.isoformat(),
            "created_at": now_dt.isoformat(),
            "valid_until": (now_dt + timedelta(minutes=10)).isoformat(),
            "decision": "TRADE",
            "strategy_name": "BULL_CALL_SPREAD",
            "direction": "BULLISH",
            "checks_passed": 7,
            "checks_total": 7,
            "checks": [],
            "legs": [
                {
                    "leg_number": 1,
                    "instrument_key": "NSE_FO|24000CE",
                    "trading_symbol": "NIFTY24000CE",
                    "exchange": "NSE",
                    "option_type": "CE",
                    "side": "BUY",
                    "strike_price": 24000.0,
                    "expiry_date": day.isoformat(),
                    "lot_size": 25,
                    "lots": 2,
                    "reference_price": 100.0,
                    "delta": 0.52,
                    "gamma": 0.004,
                },
                {
                    "leg_number": 2,
                    "instrument_key": "NSE_FO|24150CE",
                    "trading_symbol": "NIFTY24150CE",
                    "exchange": "NSE",
                    "option_type": "CE",
                    "side": "SELL",
                    "strike_price": 24150.0,
                    "expiry_date": day.isoformat(),
                    "lot_size": 25,
                    "lots": 2,
                    "reference_price": 40.0,
                    "delta": 0.25,
                    "gamma": 0.003,
                },
            ],
            "inputs": {"spot": 24050.0},
            "basket": {"is_multi_leg": True, "spread_width": 150.0, "entry_net_debit": 60.0},
            "shadow_mode": False,
            "sent_to_telegram": True,
            "status": "ACTIVE",
            "alert_key": "EXPIRY:ITEM5",
        }
        await exp_repo.insert_recommendation_if_new(rec)

        # 1. Reject taking short leg 2 alone without hedge leg 1
        with pytest.raises(DataValidationError, match="hedge|naked short"):
            await mgr.mark_taken("xrec-item5", "2=40x1", selected_leg_nos={2}, now_dt=now_dt)

        # 2. Reject taking more short lots than long lots
        with pytest.raises(DataValidationError, match="short|hedge"):
            await mgr.mark_taken("xrec-item5", "1=100x1, 2=40x2", selected_leg_nos={1, 2}, now_dt=now_dt)

        # 3. Valid hedged take succeeds
        await mgr.mark_taken("xrec-item5", "1=100x2, 2=40x2", selected_leg_nos={1, 2}, now_dt=now_dt)

        # 4. Reject /expiry_add making short lots exceed long lots (even at a favorable higher short price!)
        with pytest.raises(DataValidationError, match="short|hedge"):
            await mgr.add_lots(2, 42.0, 1, now_dt=now_dt)

        # 5. Reporting hedge exit while short is open MUST record exit AND send urgent BUY BACK alert!
        res = await mgr.exit_leg(1, 110.0, now_dt=now_dt)
        assert res["naked_short_warning"] is not None
        assert "BUY BACK" in res["naked_short_warning"]
        assert any("BUY BACK" in a and "NIFTY24150CE" in a for a in alerts)
    finally:
        await db.close()


# ---------------------------------------------------------------------------
# Item 6: Isolate scans & positions; chain fetch failure falls back to WS /
#         DATA STALE; monitor strictly 09:15-15:30 IST + 1 post-close reminder
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_item6_chain_failure_falls_back_to_ws_and_failed_scan_still_monitors(tmp_path: Path) -> None:
    day = date(2026, 12, 22)
    now_dt = datetime(2026, 12, 22, 12, 0, tzinfo=IST)
    db = Database(tmp_path / "item6.db")
    await db.initialize()
    try:
        settings = _settings()
        main_repo = ScannerRepository(db)
        exp_repo = ExpiryRepository(db)
        agg = CandleAggregator()
        leg_key = "NSE_FO|N24000CE"
        await main_repo.upsert_instruments(
            [
                Instrument("NSE_FO|N1", "NSE_FO", "CE", "NSE", "NIFTY CE", "NIFTY CE", underlying_key=NIFTY_INDEX_KEY, underlying_symbol="NIFTY", expiry_date=day, lot_size=25),
            ]
        )
        # Fresh WS quote present while chain REST raises.
        agg.process_tick(
            Tick(
                instrument_key=leg_key,
                timestamp=now_dt - timedelta(seconds=3),
                ltp=110.0,
                bid_price=109.5,
                ask_price=110.5,
                bid_qty=100,
                ask_qty=100,
                received_at=now_dt - timedelta(seconds=2),
            )
        )
        pos = ExpiryPosition(
            id="xpos-item6",
            recommendation_id=None,
            trading_day=day,
            index_symbol="NIFTY",
            index_key=NIFTY_INDEX_KEY,
            expiry_date=day,
            exchange="NSE",
            strategy_name="LONG_CALL",
            direction="BULLISH",
            entry_spot=24000.0,
            planned_legs=[],
            entry_range=None,
            basket={},
            status="OPEN",
            opened_at=now_dt - timedelta(minutes=30),
            legs=(
                ExpiryPositionLeg(
                    id="xleg-item6",
                    position_id="xpos-item6",
                    leg_number=1,
                    instrument_key=leg_key,
                    trading_symbol="NIFTY24000CE",
                    exchange="NSE",
                    option_type="CE",
                    side="BUY",
                    strike_price=24000.0,
                    expiry_date=day,
                    lot_size=25,
                    planned_lots=1,
                    taken_lots=1,
                    entry_price=100.0,
                    stop_price=70.0,
                    min_target_price=102.0,
                    target_price=160.0,
                ),
            ),
        )
        await exp_repo.create_position(pos, now_dt=now_dt - timedelta(minutes=30))
        statuses: list[dict[str, Any]] = []
        alerts: list[str] = []
        mgr = ExpiryManager(
            settings,
            exp_repo,
            main_repo,
            agg,
            option_chain_fetcher=AsyncMock(side_effect=RuntimeError("chain timeout")),
            send_status=AsyncMock(side_effect=lambda s: (statuses.append(s) or True)),
            send_alert=AsyncMock(side_effect=lambda m: alerts.append(m)),
            clock=lambda: now_dt,
        )
        res = await mgr.tick_once()
        # Scan failed, yet monitoring STILL ran using WS fallback!
        assert res["statuses_sent"] == 1
        assert statuses[0]["legs"][0]["executable_price"] == 109.5
        assert statuses[0]["legs"][0]["price_source"] == "ws_bid"

        # Now make WS quote stale (>30s) while chain still fails -> DATA STALE (never WAIT)!
        stale_now = now_dt + timedelta(seconds=60)
        snap = await mgr._build_position_status(pos, stale_now, refresh_chain=True)
        assert snap["verdict"] == "DATA STALE: check Kite now"
    finally:
        await db.close()


@pytest.mark.asyncio
async def test_item6_monitoring_stops_after_close_with_single_reminder(tmp_path: Path) -> None:
    day = date(2026, 12, 22)
    after_close = datetime(2026, 12, 22, 15, 31, tzinfo=IST)
    db = Database(tmp_path / "item6_close.db")
    await db.initialize()
    try:
        settings = _settings()
        main_repo = ScannerRepository(db)
        exp_repo = ExpiryRepository(db)
        agg = CandleAggregator()
        pos = ExpiryPosition(
            id="xpos-item6-close",
            recommendation_id=None,
            trading_day=day,
            index_symbol="NIFTY",
            index_key=NIFTY_INDEX_KEY,
            expiry_date=day,
            exchange="NSE",
            strategy_name="LONG_CALL",
            direction="BULLISH",
            entry_spot=24000.0,
            planned_legs=[],
            entry_range=None,
            basket={},
            status="OPEN",
            opened_at=datetime(2026, 12, 22, 11, 0, tzinfo=IST),
            legs=(
                ExpiryPositionLeg(
                    id="xleg-item6-close",
                    position_id="xpos-item6-close",
                    leg_number=1,
                    instrument_key="NSE_FO|N24000CE",
                    trading_symbol="NIFTY24000CE",
                    exchange="NSE",
                    option_type="CE",
                    side="BUY",
                    strike_price=24000.0,
                    expiry_date=day,
                    lot_size=25,
                    planned_lots=1,
                    taken_lots=1,
                    entry_price=100.0,
                ),
            ),
        )
        await exp_repo.create_position(pos, now_dt=datetime(2026, 12, 22, 11, 0, tzinfo=IST))
        statuses: list[dict[str, Any]] = []
        alerts: list[str] = []
        clock_ref = [after_close]
        mgr = ExpiryManager(
            settings,
            exp_repo,
            main_repo,
            agg,
            send_status=AsyncMock(side_effect=lambda s: (statuses.append(s) or True)),
            send_alert=AsyncMock(side_effect=lambda m: alerts.append(m)),
            clock=lambda: clock_ref[0],
        )
        # First tick after 15:30 sends ONE reminder and NO 2-minute status spam.
        await mgr.tick_once()
        # Second tick 10 minutes later sends NOTHING more.
        clock_ref[0] = after_close + timedelta(minutes=10)
        await mgr.tick_once()
        assert statuses == []
        assert len(alerts) == 1
        assert "still marked open" in alerts[0].lower()
        assert "/expiry_exit" in alerts[0]
    finally:
        await db.close()


# ---------------------------------------------------------------------------
# Item 7: Full-session 1m bars for expiring indices; duplicate-index block &
#         index disambiguation; recompute basket on actual fills; rich outcomes
# ---------------------------------------------------------------------------


def test_item7_full_session_1m_bars_for_expiring_index_preserves_intraday_limit() -> None:
    from common.models import Candle

    day = date(2026, 12, 22)
    agg = CandleAggregator()
    agg.enable_full_session_1m(NIFTY_INDEX_KEY)
    eq_key = "NSE_EQ|RELIANCE"
    now_dt = datetime(2026, 12, 22, 12, 40, tzinfo=IST)
    nifty_bars = [
        Candle(
            instrument_key=NIFTY_INDEX_KEY,
            timestamp=datetime.combine(day, time(9, 15), tzinfo=IST) + timedelta(minutes=i),
            interval="1m",
            open=24000.0 + i,
            high=24002.0 + i,
            low=23999.0 + i,
            close=24001.0 + i,
            volume=100,
        )
        for i in range(200)
    ]
    eq_bars = [
        Candle(
            instrument_key=eq_key,
            timestamp=datetime.combine(day, time(9, 15), tzinfo=IST) + timedelta(minutes=i),
            interval="1m",
            open=1000.0,
            high=1001.0,
            low=999.0,
            close=1000.5,
            volume=100,
        )
        for i in range(200)
    ]
    agg.seed_intraday_candles(NIFTY_INDEX_KEY, nifty_bars, trading_day=day, now=now_dt)
    agg.seed_intraday_candles(eq_key, eq_bars, trading_day=day, now=now_dt)

    # Full-session bars kept for expiring index; Intraday equity stays capped at 120.
    assert len(agg.get_session_1m(NIFTY_INDEX_KEY, trading_day=day)) == 200
    assert len(agg.get_recent_1m(eq_key, limit=300)) == 120


@pytest.mark.asyncio
async def test_item7_block_second_index_take_and_require_index_disambiguation(tmp_path: Path) -> None:
    from common.errors import DataValidationError

    day = date(2026, 12, 31)
    now_dt = datetime(2026, 12, 31, 12, 0, tzinfo=IST)
    db = Database(tmp_path / "item7_disamb.db")
    await db.initialize()
    try:
        settings = _settings(EXPIRY_MAX_LOSS_PER_TRADE_INR="20000", EXPIRY_MAX_LOSS_PER_DAY_INR="40000")
        main_repo = ScannerRepository(db)
        exp_repo = ExpiryRepository(db)
        agg = CandleAggregator()
        mgr = ExpiryManager(settings, exp_repo, main_repo, agg, clock=lambda: now_dt)

        def _make_rec(rec_id: str, idx: str, idx_key: str, exch: str, opt_key: str) -> dict[str, Any]:
            return {
                "id": rec_id,
                "trading_day": day.isoformat(),
                "index_symbol": idx,
                "index_key": idx_key,
                "exchange": exch,
                "expiry_date": day.isoformat(),
                "created_at": now_dt.isoformat(),
                "valid_until": (now_dt + timedelta(minutes=10)).isoformat(),
                "decision": "TRADE",
                "strategy_name": "LONG_CALL",
                "direction": "BULLISH",
                "checks_passed": 7,
                "checks_total": 7,
                "checks": [],
                "legs": [
                    {
                        "leg_number": 1,
                        "instrument_key": opt_key,
                        "trading_symbol": f"{idx} CE",
                        "exchange": exch,
                        "option_type": "CE",
                        "side": "BUY",
                        "strike_price": 24000.0,
                        "expiry_date": day.isoformat(),
                        "lot_size": 25,
                        "lots": 1,
                        "reference_price": 100.0,
                        "stop_price": 70.0,
                        "min_target_price": 102.0,
                        "target_price": 160.0,
                    }
                ],
                "inputs": {"spot": 24000.0},
                "basket": {"is_multi_leg": False, "net_profit_at_target": 1500.0},
                "shadow_mode": False,
                "sent_to_telegram": True,
                "status": "ACTIVE",
                "alert_key": f"EXPIRY:{rec_id}",
            }

        await exp_repo.insert_recommendation_if_new(_make_rec("r-n1", "NIFTY", NIFTY_INDEX_KEY, "NSE", "NSE_FO|N1"))
        await exp_repo.insert_recommendation_if_new(_make_rec("r-n2", "NIFTY", NIFTY_INDEX_KEY, "NSE", "NSE_FO|N2"))
        await exp_repo.insert_recommendation_if_new(_make_rec("r-s1", "SENSEX", "BSE_INDEX|SENSEX", "BSE", "BSE_FO|S1"))

        await mgr.mark_taken("r-n1", "1=100x1", now_dt=now_dt)
        # Second take for NIFTY while open MUST be blocked!
        with pytest.raises(DataValidationError, match="already open"):
            await mgr.mark_taken("r-n2", "1=100x1", now_dt=now_dt)

        # Taking SENSEX is allowed (different index).
        await mgr.mark_taken("r-s1", "1=100x1", now_dt=now_dt)

        # When both NIFTY & SENSEX are open, omitting index_symbol MUST fail!
        with pytest.raises(DataValidationError, match="NIFTY|SENSEX"):
            await mgr.add_lots(1, 105.0, 1, now_dt=now_dt)
        with pytest.raises(DataValidationError, match="NIFTY|SENSEX"):
            await mgr.exit_leg(1, 110.0, now_dt=now_dt)

        # Specifying SENSEX hits only SENSEX.
        res = await mgr.exit_leg(1, 110.0, index_symbol="SENSEX", now_dt=now_dt)
        assert res["trading_symbol"] == "SENSEX CE"
        remaining = await exp_repo.get_open_positions(day)
        assert [p.index_symbol for p in remaining] == ["NIFTY"]
    finally:
        await db.close()


@pytest.mark.asyncio
async def test_item7_partial_take_recomputes_basket_from_actual_fills(tmp_path: Path) -> None:
    day = date(2026, 12, 22)
    now_dt = datetime(2026, 12, 22, 12, 0, tzinfo=IST)
    db = Database(tmp_path / "item7_recompute.db")
    await db.initialize()
    try:
        settings = _settings(EXPIRY_MAX_LOSS_PER_TRADE_INR="20000", EXPIRY_MAX_LOSS_PER_DAY_INR="40000")
        main_repo = ScannerRepository(db)
        exp_repo = ExpiryRepository(db)
        agg = CandleAggregator()
        mgr = ExpiryManager(settings, exp_repo, main_repo, agg, clock=lambda: now_dt)

        rec = {
            "id": "r-partial",
            "trading_day": day.isoformat(),
            "index_symbol": "NIFTY",
            "index_key": NIFTY_INDEX_KEY,
            "exchange": "NSE",
            "expiry_date": day.isoformat(),
            "created_at": now_dt.isoformat(),
            "valid_until": (now_dt + timedelta(minutes=10)).isoformat(),
            "decision": "TRADE",
            "strategy_name": "BULL_CALL_SPREAD",
            "direction": "BULLISH",
            "checks_passed": 7,
            "checks_total": 7,
            "checks": [],
            "legs": [
                {
                    "leg_number": 1,
                    "instrument_key": "NSE_FO|24000CE",
                    "trading_symbol": "NIFTY24000CE",
                    "exchange": "NSE",
                    "option_type": "CE",
                    "side": "BUY",
                    "strike_price": 24000.0,
                    "expiry_date": day.isoformat(),
                    "lot_size": 25,
                    "lots": 4,
                    "reference_price": 100.0,
                    "delta": 0.52,
                    "gamma": 0.004,
                },
                {
                    "leg_number": 2,
                    "instrument_key": "NSE_FO|24150CE",
                    "trading_symbol": "NIFTY24150CE",
                    "exchange": "NSE",
                    "option_type": "CE",
                    "side": "SELL",
                    "strike_price": 24150.0,
                    "expiry_date": day.isoformat(),
                    "lot_size": 25,
                    "lots": 4,
                    "reference_price": 40.0,
                    "delta": 0.25,
                    "gamma": 0.003,
                },
            ],
            "inputs": {"spot": 24050.0, "atm_straddle": 200.0},
            "basket": {
                "is_multi_leg": True,
                "quantity": 100,
                "entry_net_debit": 60.0,
                "net_profit_at_target": 9999.0,  # stale planned value must NOT be copied!
                "basket_stop_value": 42.0,
                "basket_target_value": 120.0,
                "basket_min_target_value": 63.0,
            },
            "shadow_mode": False,
            "sent_to_telegram": True,
            "status": "ACTIVE",
            "alert_key": "EXPIRY:PARTIAL",
        }
        await exp_repo.insert_recommendation_if_new(rec)
        # User fills only 1 lot (qty 25) at worse entry debit 102 - 40 = 62!
        pos = await mgr.mark_taken("r-partial", "1=102x1, 2=40x1", now_dt=now_dt)
        assert pos.basket["quantity"] == 25
        assert pos.basket["entry_net_debit"] == 62.0
        assert pos.basket["net_profit_at_target"] != 9999.0
        assert pos.basket["net_profit_at_target"] <= (150.0 - 62.0) * 25 - pos.basket["target_charges"] + 0.05
        assert pos.basket["basket_min_target_value"] >= 62.0
        assert pos.basket["basket_stop_value"] < 62.0
    finally:
        await db.close()


@pytest.mark.asyncio
async def test_item7_outcomes_record_leg_executable_premiums_and_basket_net_pnl(tmp_path: Path) -> None:
    day = date(2026, 12, 22)
    t0 = datetime(2026, 12, 22, 10, 0, tzinfo=IST)
    t15 = t0 + timedelta(minutes=16)
    db = Database(tmp_path / "item7_outcomes.db")
    await db.initialize()
    try:
        settings = _settings()
        main_repo = ScannerRepository(db)
        exp_repo = ExpiryRepository(db)
        agg = CandleAggregator()
        agg.process_tick(Tick(instrument_key=NIFTY_INDEX_KEY, timestamp=t15, ltp=24120.0, received_at=t15))
        agg.process_tick(
            Tick(
                instrument_key="NSE_FO|24000CE",
                timestamp=t15,
                ltp=125.0,
                bid_price=124.0,
                ask_price=126.0,
                received_at=t15,
            )
        )
        mgr = ExpiryManager(settings, exp_repo, main_repo, agg, clock=lambda: t15)
        rec = {
            "id": "r-out",
            "trading_day": day.isoformat(),
            "index_symbol": "NIFTY",
            "index_key": NIFTY_INDEX_KEY,
            "exchange": "NSE",
            "expiry_date": day.isoformat(),
            "created_at": t0.isoformat(),
            "valid_until": (t0 + timedelta(minutes=10)).isoformat(),
            "decision": "TRADE",
            "strategy_name": "LONG_CALL",
            "direction": "BULLISH",
            "checks_passed": 7,
            "checks_total": 7,
            "checks": [],
            "legs": [
                {
                    "leg_number": 1,
                    "instrument_key": "NSE_FO|24000CE",
                    "trading_symbol": "NIFTY24000CE",
                    "exchange": "NSE",
                    "option_type": "CE",
                    "side": "BUY",
                    "strike_price": 24000.0,
                    "expiry_date": day.isoformat(),
                    "lot_size": 25,
                    "lots": 1,
                    "reference_price": 100.0,
                }
            ],
            "inputs": {"spot": 24050.0},
            "basket": {},
            "shadow_mode": True,
            "sent_to_telegram": False,
            "status": "SHADOW",
            "alert_key": "EXPIRY:OUT",
        }
        await exp_repo.insert_recommendation_if_new(rec)
        await mgr._update_outcomes(day, t15)
        saved = await exp_repo.get_recommendation("r-out")
        assert saved is not None and saved["outcome_15m"] is not None
        out15 = saved["outcome_15m"]
        assert out15["spot_move_from_signal"] == 70.0
        assert len(out15["legs"]) == 1
        assert out15["legs"][0]["exit_price"] == 124.0
        assert out15["basket_net_pnl"] is not None
        assert out15["basket_net_pnl"] > 0
    finally:
        await db.close()
