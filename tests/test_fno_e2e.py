"""End-to-end tests for FNOScanner wiring through build_application()."""

from __future__ import annotations

import logging
from datetime import date, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock

import httpx
import pytest

import main
from common.clock import IST
from common.errors import UpstoxAuthenticationError
from common.models import Direction, Instrument, Tick
from config import Settings, load_settings
from data.universe import build_target_universe, load_json_settings, select_stream_subscriptions
from main import ApplicationContext, build_application

_SECRET_TOKEN = "super-secret-fno-token-77777"
_TRADING_DAY = date(2026, 12, 21)  # Monday


def _test_settings(tmp_path: Path, **overrides: str) -> Settings:
    env = {
        "UPSTOX_ACCESS_TOKEN": _SECRET_TOKEN,
        "UPSTOX_TOKEN_EXPIRES_AT": "2027-02-01T03:30:00+05:30",
        "TELEGRAM_BOT_TOKEN": "123456:ABCDEFGHijklmnopqrstuvwxyz12345",
        "TELEGRAM_CHAT_ID": "999999",
        "DATABASE_PATH": str(tmp_path / "storage" / "scanner.db"),
        "LOG_PATH": str(tmp_path / "logs" / "scanner.log"),
        "UPSTOX_MIN_REQUEST_INTERVAL_SECONDS": "0.01",
        "MAX_API_RETRIES": "0",
        "FNO_MAX_LOT_RISK_INR": "15000",
        "FNO_POLL_INTERVAL_SECONDS": "300",
    }
    env.update(overrides)
    return load_settings(env)


async def _shutdown_ctx(ctx: ApplicationContext) -> None:
    await ctx.scheduler.shutdown()
    await ctx.stream_manager.stop()
    await ctx.upstox_client.close()
    await ctx.database.close()


def _opt(
    key: str,
    symbol: str,
    expiry: str,
    strike: float,
    opt_type: str,
    ltp: float,
    delta: float,
    *,
    iv: float = 14.0,
    oi: int = 100_000,
    prev_oi: int = 90_000,
    volume: int = 1000,
    bid: float | None = None,
    ask: float | None = None,
    lot_size: int = 50,
) -> dict[str, Any]:
    b = round(ltp - 0.1, 2) if bid is None else bid
    a = round(ltp + 0.1, 2) if ask is None else ask
    return {
        "instrument_key": key,
        "trading_symbol": symbol,
        "expiry": expiry,
        "strike_price": strike,
        "instrument_type": opt_type,
        "lot_size": lot_size,
        "market_data": {
            "ltp": ltp,
            "volume": volume,
            "oi": oi,
            "prev_oi": prev_oi,
            "bid_price": b,
            "ask_price": a,
        },
        "option_greeks": {
            "iv": iv,
            "delta": delta,
            "theta": -5.0,
            "gamma": 0.001,
            "vega": 8.0,
        },
    }


def _chain_row(call: dict[str, Any] | None = None, put: dict[str, Any] | None = None) -> dict[str, Any]:
    ref = call or put
    assert ref is not None
    row: dict[str, Any] = {"expiry": ref["expiry"], "strike_price": ref["strike_price"]}
    if call is not None:
        row["call_options"] = call
    if put is not None:
        row["put_options"] = put
    return row


def _bullish_chain(symbol: str, expiry: str = "2026-12-31", *, lot_size: int = 50) -> list[dict[str, Any]]:
    # Put OI (280k) / Call OI (200k) = 1.40 > 1.25
    return [
        _chain_row(
            call=_opt(f"NSE_FO|{symbol}_C1", f"{symbol}C1", expiry, 23900.0, "CE", 150.0, 0.60, oi=200_000, lot_size=lot_size),
            put=_opt(f"NSE_FO|{symbol}_P1", f"{symbol}P1", expiry, 23800.0, "PE", 55.0, -0.27, oi=280_000, lot_size=lot_size),
        ),
    ]


def _bearish_chain(symbol: str, expiry: str = "2026-12-31", *, lot_size: int = 50) -> list[dict[str, Any]]:
    # Put OI (120k) / Call OI (200k) = 0.60 < 0.75
    return [
        _chain_row(
            call=_opt(f"NSE_FO|{symbol}_C1", f"{symbol}C1", expiry, 24200.0, "CE", 50.0, 0.27, oi=200_000, lot_size=lot_size),
            put=_opt(f"NSE_FO|{symbol}_P1", f"{symbol}P1", expiry, 24100.0, "PE", 140.0, -0.60, oi=120_000, lot_size=lot_size),
        ),
    ]


def _credit_spread_chain(
    symbol: str,
    expiry: str = "2026-12-31",
    *,
    short_bid: float = 54.9,
    short_ask: float = 55.1,
    wing_bid: float = 14.9,
    wing_ask: float = 15.1,
    short_strike: float = 23800.0,
    wing_strike: float = 23500.0,
    lot_size: int = 50,
) -> list[dict[str, Any]]:
    # PCR = 300k / 200k = 1.5 >= 1.0 -> BULL_PUT_CREDIT_SPREAD
    return [
        _chain_row(
            call=_opt(f"NSE_FO|{symbol}_C_ATM", f"{symbol}CATM", expiry, 24000.0, "CE", 100.0, 0.50, iv=24.0, oi=200_000, lot_size=lot_size),
            put=_opt(
                f"NSE_FO|{symbol}_P_SHORT", f"{symbol}PS", expiry, short_strike, "PE",
                round((short_bid + short_ask) / 2, 2), -0.27, iv=24.0, oi=200_000,
                bid=short_bid, ask=short_ask, lot_size=lot_size,
            ),
        ),
        _chain_row(
            put=_opt(
                f"NSE_FO|{symbol}_P_WING", f"{symbol}PW", expiry, wing_strike, "PE",
                round((wing_bid + wing_ask) / 2, 2), -0.08, iv=24.0, oi=100_000,
                bid=wing_bid, ask=wing_ask, lot_size=lot_size,
            ),
        ),
    ]


def _seed_or(ctx: ApplicationContext, key: str, orh: float, orl: float, day: date = _TRADING_DAY) -> None:
    t0915 = datetime.combine(day, datetime.min.time(), tzinfo=IST) + timedelta(hours=9, minutes=15)
    t0925 = t0915 + timedelta(minutes=10)
    t0930 = t0915 + timedelta(minutes=15)
    mid = round((orh + orl) / 2.0, 2)
    ctx.aggregator.process_tick(Tick(key, t0915, orl))
    ctx.aggregator.process_tick(Tick(key, t0925, orh))
    ctx.aggregator.process_tick(Tick(key, t0930, mid))


def _live_tick(ctx: ApplicationContext, key: str, ts: datetime, ltp: float, *, oi: int | None = None) -> None:
    ctx.aggregator.process_tick(Tick(key, ts, ltp, oi=oi))


def _assert_risk_and_buy_first(sig, max_budget: float) -> None:
    legs = sig.metadata["legs"]
    seen_sell = False
    for leg in legs:
        if leg["side"] == "SELL":
            seen_sell = True
        elif seen_sell:
            raise AssertionError(f"BUY leg appeared after SELL leg in {sig.symbol}: {legs}")
    max_loss = sig.metadata["max_loss_per_lot"]
    lots = sig.metadata["suggested_lots"]
    assert max_loss > 0
    assert lots >= 1
    assert max_loss * lots <= max_budget


def _vix_response(value: float) -> httpx.Response:
    return httpx.Response(
        200,
        json={
            "status": "success",
            "data": {
                "NSE_INDEX:India VIX": {
                    "last_price": value,
                    "instrument_token": "NSE_INDEX|India VIX",
                    "ltq": 0,
                    "volume": 0,
                    "cp": 12.0,
                }
            },
        },
    )


def test_build_target_universe_includes_index_futures_and_india_vix() -> None:
    uni_cfg = load_json_settings(Path("settings/universe.json"))
    assert uni_cfg["indices"]["india_vix"] == "India VIX"
    expiry = date(2026, 12, 31)
    instruments = [
        Instrument("NSE_INDEX|Nifty 50", "NSE_INDEX", "INDEX", "NSE", "Nifty 50", "Nifty 50"),
        Instrument("NSE_INDEX|India VIX", "NSE_INDEX", "INDEX", "NSE", "India VIX", "India VIX"),
        Instrument(
            "NSE_FO|NIFTY_FUT", "NSE_FO", "FUT", "NSE", "NIFTY26DECFUT", "NIFTY",
            underlying_symbol="NIFTY", underlying_key="NSE_INDEX|Nifty 50", expiry_date=expiry, lot_size=50,
        ),
        Instrument("NSE_EQ|HDFCBANK", "NSE_EQ", "EQ", "NSE", "HDFCBANK", "HDFC Bank", isin="INE040A01034"),
    ]
    universe = build_target_universe(
        instruments,
        [{"symbol": "HDFCBANK", "industry": "Banking", "isin": "INE040A01034"}],
        {"industry_to_sector_index": {"Banking": "Nifty Bank"}, "fno_symbol_overrides": {}},
        universe_config=uni_cfg,
        as_of=_TRADING_DAY,
    )
    assert "NSE_INDEX|India VIX" in {i.instrument_key for i in universe["index_instruments"]}
    assert "NSE_FO|NIFTY_FUT" in {i.instrument_key for i in universe["nearest_futures"]}
    assert "NSE_INDEX|Nifty 50" not in {i.instrument_key for i in universe["fno_underlyings"]}

    plan = select_stream_subscriptions(
        [*universe["index_instruments"], *universe["equity_instruments"], *universe["nearest_futures"]],
        as_of=_TRADING_DAY,
        nifty50_isins={"INE040A01034"},
        max_subscriptions=3,
    )
    # Benchmark index paired right with its index future ahead of equities
    assert plan["subscription_keys"] == ["NSE_INDEX|Nifty 50", "NSE_FO|NIFTY_FUT", "NSE_INDEX|India VIX"]


@pytest.mark.asyncio
async def test_fno_poll_e2e_breakouts_high_iv_filters_caching_and_summary(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    monkeypatch.setattr(main, "current_trading_date", lambda: _TRADING_DAY)
    ctx = await build_application(_test_settings(tmp_path))
    try:
        poll_time = datetime(2026, 12, 21, 10, 30, tzinfo=IST)
        ctx.fno_scanner._clock = lambda: poll_time
        send_message = AsyncMock()
        ctx.telegram_bot._app = SimpleNamespace(bot=SimpleNamespace(send_message=send_message))  # type: ignore[assignment]

        expiry = date(2026, 12, 31)
        prev_day = _TRADING_DAY - timedelta(days=1)

        nifty = Instrument("NSE_INDEX|Nifty 50", "NSE_INDEX", "INDEX", "NSE", "NIFTY", "Nifty 50", lot_size=50)
        vix = Instrument("NSE_INDEX|India VIX", "NSE_INDEX", "INDEX", "NSE", "INDIAVIX", "India VIX")
        bear_co = Instrument("NSE_EQ|BEARCO", "NSE_EQ", "EQ", "NSE", "BEARCO", "Bear Co", lot_size=50)
        mismatch = Instrument("NSE_EQ|MISMATCH", "NSE_EQ", "EQ", "NSE", "MISMATCH", "Mismatch Co", lot_size=50)
        no_or = Instrument("NSE_EQ|NOOR", "NSE_EQ", "EQ", "NSE", "NOOR", "No OR Co", lot_size=50)
        no_fut = Instrument("NSE_EQ|NOFUT", "NSE_EQ", "EQ", "NSE", "NOFUT", "No Fut Co", lot_size=50)
        stale_co = Instrument("NSE_EQ|STALE", "NSE_EQ", "EQ", "NSE", "STALE", "Stale Co", lot_size=50)
        fail_co = Instrument("NSE_EQ|FAILCO", "NSE_EQ", "EQ", "NSE", "FAILCO", "Fail Co", lot_size=50)
        high_iv_co = Instrument("NSE_EQ|HIGHIV", "NSE_EQ", "EQ", "NSE", "HIGHIV", "High IV Co", lot_size=50)

        futures = [
            Instrument("NSE_FO|NIFTY_FUT", "NSE_FO", "FUT", "NSE", "NIFTY26DECFUT", "NIFTY", underlying_symbol="NIFTY", underlying_key=nifty.instrument_key, expiry_date=expiry, lot_size=50),
            Instrument("NSE_FO|BEARCO_FUT", "NSE_FO", "FUT", "NSE", "BEARCO26DECFUT", "BEARCO", underlying_symbol="BEARCO", underlying_key=bear_co.instrument_key, expiry_date=expiry, lot_size=50),
            Instrument("NSE_FO|MISMATCH_FUT", "NSE_FO", "FUT", "NSE", "MISMATCH26DECFUT", "MISMATCH", underlying_symbol="MISMATCH", underlying_key=mismatch.instrument_key, expiry_date=expiry, lot_size=50),
            Instrument("NSE_FO|NOOR_FUT", "NSE_FO", "FUT", "NSE", "NOOR26DECFUT", "NOOR", underlying_symbol="NOOR", underlying_key=no_or.instrument_key, expiry_date=expiry, lot_size=50),
            Instrument("NSE_FO|STALE_FUT", "NSE_FO", "FUT", "NSE", "STALE26DECFUT", "STALE", underlying_symbol="STALE", underlying_key=stale_co.instrument_key, expiry_date=expiry, lot_size=50),
            Instrument("NSE_FO|FAILCO_FUT", "NSE_FO", "FUT", "NSE", "FAILCO26DECFUT", "FAILCO", underlying_symbol="FAILCO", underlying_key=fail_co.instrument_key, expiry_date=expiry, lot_size=50),
            Instrument("NSE_FO|HIGHIV_FUT", "NSE_FO", "FUT", "NSE", "HIGHIV26DECFUT", "HIGHIV", underlying_symbol="HIGHIV", underlying_key=high_iv_co.instrument_key, expiry_date=expiry, lot_size=50),
        ]
        await ctx.repository.upsert_instruments([nifty, vix, bear_co, mismatch, no_or, no_fut, stale_co, fail_co, high_iv_co, *futures])
        await ctx.repository.save_fno_ban_status(_TRADING_DAY, fetched_ok=True, banned_symbols=[])

        for fut in futures:
            await ctx.repository.save_futures_oi(fut.instrument_key, fut.underlying_symbol or fut.trading_symbol, expiry, prev_day, 24000.0, 100_000)

        for eq in (nifty, bear_co, mismatch, no_or, no_fut, stale_co, fail_co, high_iv_co):
            await ctx.repository.upsert_daily_baseline(
                {"instrument_key": eq.instrument_key, "trade_date": _TRADING_DAY, "pdh": 24100.0, "pdl": 23900.0, "pdc": 24000.0, "is_complete": True}
            )

        # Opening ranges & live quotes (NIFTY bullish, BEARCO bearish, MISMATCH breakdown w/ bullish PCR, NOOR missing OR).
        for eq in (nifty, bear_co, mismatch, no_fut, fail_co, high_iv_co):
            _seed_or(ctx, eq.instrument_key, 24050.0, 23950.0)

        _live_tick(ctx, nifty.instrument_key, poll_time - timedelta(seconds=30), 24200.0)
        _live_tick(ctx, "NSE_FO|NIFTY_FUT", poll_time - timedelta(seconds=30), 24220.0, oi=110_000)

        _live_tick(ctx, bear_co.instrument_key, poll_time - timedelta(seconds=30), 23800.0)
        _live_tick(ctx, "NSE_FO|BEARCO_FUT", poll_time - timedelta(seconds=30), 23790.0, oi=110_000)

        _live_tick(ctx, mismatch.instrument_key, poll_time - timedelta(seconds=30), 23800.0)
        _live_tick(ctx, "NSE_FO|MISMATCH_FUT", poll_time - timedelta(seconds=30), 23790.0, oi=110_000)

        _live_tick(ctx, no_or.instrument_key, poll_time - timedelta(seconds=30), 24200.0)
        _live_tick(ctx, "NSE_FO|NOOR_FUT", poll_time - timedelta(seconds=30), 24210.0, oi=110_000)

        _live_tick(ctx, no_fut.instrument_key, poll_time - timedelta(seconds=30), 24200.0)

        _live_tick(ctx, stale_co.instrument_key, poll_time - timedelta(seconds=301), 24200.0)

        _live_tick(ctx, fail_co.instrument_key, poll_time - timedelta(seconds=30), 24200.0)
        _live_tick(ctx, "NSE_FO|FAILCO_FUT", poll_time - timedelta(seconds=30), 24210.0, oi=110_000)

        # HIGHIV stays inside range during cycle 1, then triggers HIGH_IV credit spread in cycle 2.
        _live_tick(ctx, high_iv_co.instrument_key, poll_time - timedelta(seconds=30), 24000.0)
        _live_tick(ctx, "NSE_FO|HIGHIV_FUT", poll_time - timedelta(seconds=30), 24010.0, oi=100_000)

        vix_state = {"value": 12.0}
        contract_calls: list[str] = []
        chain_calls: list[str] = []

        def handler(request: httpx.Request) -> httpx.Response:
            path = request.url.path
            if path == "/v3/market-quote/ltp":
                return _vix_response(vix_state["value"])
            if path == "/v2/option/contract":
                key = request.url.params["instrument_key"]
                contract_calls.append(key)
                if key == vix.instrument_key:
                    return httpx.Response(200, json={"status": "success", "data": []})
                return httpx.Response(
                    200,
                    json={
                        "status": "success",
                        "data": [
                            {
                                "instrument_key": f"NSE_FO|{key}_OPT",
                                "trading_symbol": "OPT",
                                "expiry": expiry.isoformat(),
                                "strike_price": 24000.0,
                                "instrument_type": "CE",
                                "lot_size": 50,
                            }
                        ],
                    },
                )
            if path == "/v2/option/chain":
                key = request.url.params["instrument_key"]
                chain_calls.append(key)
                if key == fail_co.instrument_key:
                    return httpx.Response(500, json={"status": "error"})
                if key == nifty.instrument_key:
                    return httpx.Response(200, json={"status": "success", "data": _bullish_chain("NIFTY")})
                if key == bear_co.instrument_key:
                    return httpx.Response(200, json={"status": "success", "data": _bearish_chain("BEARCO")})
                if key == mismatch.instrument_key:
                    # Breakdown with bullish PCR -> must give NO signal
                    return httpx.Response(200, json={"status": "success", "data": _bullish_chain("MISMATCH")})
                if key == high_iv_co.instrument_key:
                    return httpx.Response(200, json={"status": "success", "data": _credit_spread_chain("HIGHIV")})
                return httpx.Response(200, json={"status": "success", "data": _bullish_chain("OTHER")})
            raise AssertionError(f"Unexpected path: {path}")

        ctx.upstox_client._transport = httpx.MockTransport(handler)

        with caplog.at_level(logging.INFO):
            signals1 = await ctx.scheduler._fno_poll_job()

        assert {(s.symbol, s.direction, s.metadata["strategy_name"]) for s in signals1} == {
            ("NIFTY", Direction.BULLISH, "LONG_CALL"),
            ("BEARCO", Direction.BEARISH, "LONG_PUT"),
        }
        for sig in signals1:
            _assert_risk_and_buy_first(sig, 15000.0)
        assert stale_co.instrument_key not in chain_calls
        assert len(contract_calls) == 9  # 1 call per active underlying (cached after cycle 1)

        summary1 = ctx.fno_scanner.last_poll_summary
        assert summary1 is not None
        assert summary1["signals"] == 2
        assert summary1["skipped_by_reason"]["stale_or_missing_spot"] == 1
        assert summary1["skipped_by_reason"]["scan_failed"] == 1
        assert any("F&O poll summary" in rec.message and "signals=2" in rec.message for rec in caplog.records)

        # Cycle 2 (61s later so 60s VIX cache refreshes): VIX jumps to 18.0 -> HIGH_IV credit spread emitted; contract lists MUST be cached.
        contract_calls.clear()
        poll_time = poll_time + timedelta(seconds=61)
        vix_state["value"] = 18.0
        signals2 = await ctx.scheduler._fno_poll_job()
        assert ctx.drain_pipeline is not None
        await ctx.drain_pipeline()

        assert contract_calls == []
        high_iv_sigs = [s for s in signals2 if s.symbol == "HIGHIV"]
        assert len(high_iv_sigs) == 1
        assert high_iv_sigs[0].metadata["strategy_name"] == "BULL_PUT_CREDIT_SPREAD"
        _assert_risk_and_buy_first(high_iv_sigs[0], 15000.0)
        legs = high_iv_sigs[0].metadata["legs"]
        assert legs[0]["entry_price"] == pytest.approx(legs[0]["ask_price"])
        assert legs[1]["entry_price"] == pytest.approx(legs[1]["bid_price"])
        assert all(_SECRET_TOKEN not in rec.message for rec in caplog.records)
        assert all(_SECRET_TOKEN not in call.kwargs["text"] for call in send_message.await_args_list)
    finally:
        await _shutdown_ctx(ctx)


@pytest.mark.asyncio
@pytest.mark.parametrize("vix_mode", ["missing_instrument", "api_error"])
async def test_fno_missing_vix_blocks_breakout_and_logs_why(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    vix_mode: str,
) -> None:
    monkeypatch.setattr(main, "current_trading_date", lambda: _TRADING_DAY)
    ctx = await build_application(_test_settings(tmp_path))
    try:
        poll_time = datetime(2026, 12, 21, 10, 30, tzinfo=IST)
        ctx.fno_scanner._clock = lambda: poll_time
        ctx.telegram_bot._app = SimpleNamespace(bot=SimpleNamespace(send_message=AsyncMock()))  # type: ignore[assignment]
        expiry = date(2026, 12, 31)
        prev_day = _TRADING_DAY - timedelta(days=1)

        nifty = Instrument("NSE_INDEX|Nifty 50", "NSE_INDEX", "INDEX", "NSE", "NIFTY", "Nifty 50", lot_size=50)
        insts = [
            nifty,
            Instrument("NSE_FO|NIFTY_FUT", "NSE_FO", "FUT", "NSE", "NIFTY26DECFUT", "NIFTY", underlying_symbol="NIFTY", underlying_key=nifty.instrument_key, expiry_date=expiry, lot_size=50),
        ]
        if vix_mode == "api_error":
            insts.append(Instrument("NSE_INDEX|India VIX", "NSE_INDEX", "INDEX", "NSE", "INDIAVIX", "India VIX"))
        await ctx.repository.upsert_instruments(insts)
        await ctx.repository.save_futures_oi("NSE_FO|NIFTY_FUT", "NIFTY", expiry, prev_day, 24000.0, 100_000)
        await ctx.repository.upsert_daily_baseline(
            {"instrument_key": nifty.instrument_key, "trade_date": _TRADING_DAY, "pdh": 24100.0, "pdl": 23900.0, "pdc": 24000.0, "is_complete": True}
        )
        _seed_or(ctx, nifty.instrument_key, 24050.0, 23950.0)
        _live_tick(ctx, nifty.instrument_key, poll_time - timedelta(seconds=10), 24200.0)
        _live_tick(ctx, "NSE_FO|NIFTY_FUT", poll_time - timedelta(seconds=10), 24220.0, oi=110_000)

        def handler(request: httpx.Request) -> httpx.Response:
            if request.url.path == "/v3/market-quote/ltp":
                return httpx.Response(500, json={"status": "error"})
            if request.url.path == "/v2/option/contract":
                key = request.url.params["instrument_key"]
                if "India VIX" in key:
                    return httpx.Response(200, json={"status": "success", "data": []})
                return httpx.Response(
                    200,
                    json={"status": "success", "data": [{"instrument_key": "NSE_FO|N_OPT", "trading_symbol": "OPT", "expiry": expiry.isoformat(), "strike_price": 24000.0, "instrument_type": "CE", "lot_size": 50}]},
                )
            return httpx.Response(200, json={"status": "success", "data": _bullish_chain("NIFTY")})

        ctx.upstox_client._transport = httpx.MockTransport(handler)
        with caplog.at_level(logging.WARNING):
            signals = await ctx.scheduler._fno_poll_job()

        assert signals == []
        assert any("India VIX" in rec.message for rec in caplog.records)
        assert ctx.fno_scanner.last_poll_summary["skipped_by_reason"]["missing_vix_breakout_blocked"] == 1  # type: ignore[index]
    finally:
        await _shutdown_ctx(ctx)


@pytest.mark.asyncio
async def test_fno_quote_going_stale_mid_cycle(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(main, "current_trading_date", lambda: _TRADING_DAY)
    ctx = await build_application(_test_settings(tmp_path))
    try:
        clock_now = {"ts": datetime(2026, 12, 21, 10, 30, tzinfo=IST)}
        ctx.fno_scanner._clock = lambda: clock_now["ts"]
        ctx.telegram_bot._app = SimpleNamespace(bot=SimpleNamespace(send_message=AsyncMock()))  # type: ignore[assignment]
        expiry = date(2026, 12, 31)
        prev_day = _TRADING_DAY - timedelta(days=1)

        vix = Instrument("NSE_INDEX|India VIX", "NSE_INDEX", "INDEX", "NSE", "INDIAVIX", "India VIX")
        first_eq = Instrument("NSE_EQ|AAACORP", "NSE_EQ", "EQ", "NSE", "AAACORP", "AAA Corp", lot_size=50)
        second_eq = Instrument("NSE_EQ|ZZZCORP", "NSE_EQ", "EQ", "NSE", "ZZZCORP", "ZZZ Corp", lot_size=50)
        await ctx.repository.upsert_instruments(
            [
                vix, first_eq, second_eq,
                Instrument("NSE_FO|AAA_FUT", "NSE_FO", "FUT", "NSE", "AAAFUT", "AAA", underlying_symbol="AAACORP", underlying_key=first_eq.instrument_key, expiry_date=expiry, lot_size=50),
                Instrument("NSE_FO|ZZZ_FUT", "NSE_FO", "FUT", "NSE", "ZZZFUT", "ZZZ", underlying_symbol="ZZZCORP", underlying_key=second_eq.instrument_key, expiry_date=expiry, lot_size=50),
            ]
        )
        await ctx.repository.save_fno_ban_status(_TRADING_DAY, fetched_ok=True, banned_symbols=[])
        for fut_key, sym in (("NSE_FO|AAA_FUT", "AAACORP"), ("NSE_FO|ZZZ_FUT", "ZZZCORP")):
            await ctx.repository.save_futures_oi(fut_key, sym, expiry, prev_day, 24000.0, 100_000)
        for eq in (first_eq, second_eq):
            await ctx.repository.upsert_daily_baseline(
                {"instrument_key": eq.instrument_key, "trade_date": _TRADING_DAY, "pdh": 24100.0, "pdl": 23900.0, "pdc": 24000.0, "is_complete": True}
            )
            _seed_or(ctx, eq.instrument_key, 24050.0, 23950.0)
            _live_tick(ctx, eq.instrument_key, clock_now["ts"] - timedelta(seconds=10), 24200.0)
        _live_tick(ctx, "NSE_FO|AAA_FUT", clock_now["ts"] - timedelta(seconds=10), 24220.0, oi=110_000)
        _live_tick(ctx, "NSE_FO|ZZZ_FUT", clock_now["ts"] - timedelta(seconds=10), 24220.0, oi=110_000)

        chain_keys: list[str] = []
        orig_insert = ctx.repository.insert_signal_if_new

        async def insert_then_advance(sig):
            res = await orig_insert(sig)
            if sig.symbol == "AAACORP":
                # Advance clock past poll interval after AAACORP finishes -> ZZZCORP becomes stale mid-cycle.
                clock_now["ts"] = clock_now["ts"] + timedelta(seconds=301)
            return res

        monkeypatch.setattr(ctx.repository, "insert_signal_if_new", insert_then_advance)

        def handler(request: httpx.Request) -> httpx.Response:
            if request.url.path == "/v3/market-quote/ltp":
                return _vix_response(12.0)
            if request.url.path == "/v2/option/contract":
                key = request.url.params["instrument_key"]
                if "India VIX" in key:
                    return httpx.Response(200, json={"status": "success", "data": []})
                return httpx.Response(
                    200,
                    json={"status": "success", "data": [{"instrument_key": f"NSE_FO|{key}_OPT", "trading_symbol": "OPT", "expiry": expiry.isoformat(), "strike_price": 24000.0, "instrument_type": "CE", "lot_size": 50}]},
                )
            key = request.url.params["instrument_key"]
            chain_keys.append(key)
            if key == first_eq.instrument_key:
                return httpx.Response(200, json={"status": "success", "data": _bullish_chain("AAA")})
            raise AssertionError(f"ZZZCORP chain should not be fetched after spot went stale: {key}")

        ctx.upstox_client._transport = httpx.MockTransport(handler)
        signals = await ctx.scheduler._fno_poll_job()
        assert [s.symbol for s in signals] == ["AAACORP"]
        assert second_eq.instrument_key not in chain_keys
        assert ctx.fno_scanner.last_poll_summary["skipped_by_reason"]["stale_or_missing_spot"] == 1  # type: ignore[index]
    finally:
        await _shutdown_ctx(ctx)


@pytest.mark.asyncio
async def test_fno_bid_ask_sizing_and_zero_max_loss_skipped(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    monkeypatch.setattr(main, "current_trading_date", lambda: _TRADING_DAY)
    # Budget 5020: LTP 100 * 50 = 5000 (fits), executable ask 100.7 * 50 = 5035 (exceeds budget!).
    ctx = await build_application(_test_settings(tmp_path, FNO_MAX_LOT_RISK_INR="5020"))
    try:
        poll_time = datetime(2026, 12, 21, 10, 30, tzinfo=IST)
        ctx.fno_scanner._clock = lambda: poll_time
        ctx.telegram_bot._app = SimpleNamespace(bot=SimpleNamespace(send_message=AsyncMock()))  # type: ignore[assignment]
        expiry = date(2026, 12, 31)
        prev_day = _TRADING_DAY - timedelta(days=1)

        vix = Instrument("NSE_INDEX|India VIX", "NSE_INDEX", "INDEX", "NSE", "INDIAVIX", "India VIX")
        ask_cap = Instrument("NSE_EQ|ASKCAP", "NSE_EQ", "EQ", "NSE", "ASKCAP", "Ask Cap", lot_size=50)
        zero_loss = Instrument("NSE_EQ|ZEROLOSS", "NSE_EQ", "EQ", "NSE", "ZEROLOSS", "Zero Loss", lot_size=50)
        ok_credit = Instrument("NSE_EQ|OKCREDIT", "NSE_EQ", "EQ", "NSE", "OKCREDIT", "OK Credit", lot_size=50)
        await ctx.repository.upsert_instruments(
            [
                vix, ask_cap, zero_loss, ok_credit,
                Instrument("NSE_FO|ASKCAP_FUT", "NSE_FO", "FUT", "NSE", "ASKFUT", "ASK", underlying_symbol="ASKCAP", underlying_key=ask_cap.instrument_key, expiry_date=expiry, lot_size=50),
            ]
        )
        await ctx.repository.save_fno_ban_status(_TRADING_DAY, fetched_ok=True, banned_symbols=[])
        await ctx.repository.save_futures_oi("NSE_FO|ASKCAP_FUT", "ASKCAP", expiry, prev_day, 24000.0, 100_000)
        await ctx.repository.upsert_daily_baseline(
            {"instrument_key": ask_cap.instrument_key, "trade_date": _TRADING_DAY, "pdh": 24100.0, "pdl": 23900.0, "pdc": 24000.0, "is_complete": True}
        )
        _seed_or(ctx, ask_cap.instrument_key, 24050.0, 23950.0)
        _live_tick(ctx, ask_cap.instrument_key, poll_time - timedelta(seconds=10), 24200.0)
        _live_tick(ctx, "NSE_FO|ASKCAP_FUT", poll_time - timedelta(seconds=10), 24220.0, oi=110_000)
        _live_tick(ctx, zero_loss.instrument_key, poll_time - timedelta(seconds=10), 24000.0)
        _live_tick(ctx, ok_credit.instrument_key, poll_time - timedelta(seconds=10), 24000.0)

        vix_state = {"value": 12.0}

        def handler(request: httpx.Request) -> httpx.Response:
            if request.url.path == "/v3/market-quote/ltp":
                return _vix_response(vix_state["value"])
            if request.url.path == "/v2/option/contract":
                key = request.url.params["instrument_key"]
                if "India VIX" in key:
                    return httpx.Response(200, json={"status": "success", "data": []})
                return httpx.Response(
                    200,
                    json={"status": "success", "data": [{"instrument_key": f"NSE_FO|{key}_OPT", "trading_symbol": "OPT", "expiry": expiry.isoformat(), "strike_price": 24000.0, "instrument_type": "CE", "lot_size": 50}]},
                )
            key = request.url.params["instrument_key"]
            if key == ask_cap.instrument_key:
                chain = [
                    _chain_row(
                        call=_opt("NSE_FO|ASK_C", "ASKC", expiry.isoformat(), 23900.0, "CE", 100.0, 0.60, oi=200_000, bid=99.3, ask=100.7, lot_size=50),
                        put=_opt("NSE_FO|ASK_P", "ASKP", expiry.isoformat(), 23800.0, "PE", 55.0, -0.27, oi=280_000, lot_size=50),
                    )
                ]
                return httpx.Response(200, json={"status": "success", "data": chain})
            if key == zero_loss.instrument_key:
                # Credit (120.0 - 15.0 = 105.0) > wing width (23800 - 23700 = 100.0) -> max loss = 0.0
                chain = _credit_spread_chain(
                    "ZEROLOSS", short_bid=120.0, short_ask=120.5, wing_bid=14.9, wing_ask=15.0,
                    short_strike=23800.0, wing_strike=23700.0, lot_size=50,
                )
                return httpx.Response(200, json={"status": "success", "data": chain})
            if key == ok_credit.instrument_key:
                # Width = 100, credit = 55 - 15 = 40 -> max loss = 60 * 50 = 3000 <= 5020
                chain = _credit_spread_chain(
                    "OKCREDIT", short_bid=55.0, short_ask=55.2, wing_bid=14.9, wing_ask=15.0,
                    short_strike=23800.0, wing_strike=23700.0, lot_size=50,
                )
                return httpx.Response(200, json={"status": "success", "data": chain})
            return httpx.Response(200, json={"status": "success", "data": []})

        ctx.upstox_client._transport = httpx.MockTransport(handler)

        # Cycle 1 (low VIX): ASKCAP rejected because ask * lot_size = 5035 > 5020
        sigs1 = await ctx.scheduler._fno_poll_job()
        assert sigs1 == []
        assert ctx.fno_scanner.last_poll_summary["skipped_by_reason"]["zero_lots"] == 1  # type: ignore[index]

        # Cycle 2 (61s later so 60s VIX cache refreshes): ZEROLOSS skipped without crashing; OKCREDIT emits valid spread
        poll_time = poll_time + timedelta(seconds=61)
        vix_state["value"] = 18.0
        with caplog.at_level(logging.WARNING):
            sigs2 = await ctx.scheduler._fno_poll_job()
        assert [s.symbol for s in sigs2] == ["OKCREDIT"]
        assert sigs2[0].metadata["max_loss_per_lot"] == pytest.approx(3000.0)
        _assert_risk_and_buy_first(sigs2[0], 5020.0)
        assert ctx.fno_scanner.last_poll_summary["skipped_by_reason"]["invalid_max_loss"] == 1  # type: ignore[index]
        assert any("ZEROLOSS" in rec.message and "max_loss_per_lot" in rec.message for rec in caplog.records)
    finally:
        await _shutdown_ctx(ctx)


@pytest.mark.asyncio
async def test_fno_401_stops_cycle_and_surfaces(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(main, "current_trading_date", lambda: _TRADING_DAY)
    ctx = await build_application(_test_settings(tmp_path))
    try:
        ctx.fno_scanner._clock = lambda: datetime(2026, 12, 21, 10, 30, tzinfo=IST)
        send_message = AsyncMock()
        ctx.telegram_bot._app = SimpleNamespace(bot=SimpleNamespace(send_message=send_message))  # type: ignore[assignment]

        vix = Instrument("NSE_INDEX|India VIX", "NSE_INDEX", "INDEX", "NSE", "INDIAVIX", "India VIX")
        first_eq = Instrument("NSE_EQ|AAACORP", "NSE_EQ", "EQ", "NSE", "AAACORP", "AAA Corp", lot_size=50)
        second_eq = Instrument("NSE_EQ|ZZZCORP", "NSE_EQ", "EQ", "NSE", "ZZZCORP", "ZZZ Corp", lot_size=50)
        await ctx.repository.upsert_instruments([vix, first_eq, second_eq])
        await ctx.repository.save_fno_ban_status(_TRADING_DAY, fetched_ok=True, banned_symbols=[])

        requested: list[str] = []

        def handler(request: httpx.Request) -> httpx.Response:
            if request.url.path == "/v3/market-quote/ltp":
                return _vix_response(12.0)
            key = request.url.params["instrument_key"]
            requested.append(key)
            if key == first_eq.instrument_key:
                return httpx.Response(401, json={"status": "error"})
            return httpx.Response(200, json={"status": "success", "data": []})

        ctx.upstox_client._transport = httpx.MockTransport(handler)
        with pytest.raises(UpstoxAuthenticationError):
            await ctx.scheduler._fno_poll_job()

        assert second_eq.instrument_key not in requested
        assert ctx.telegram_bot._status_provider is not None
        assert ctx.telegram_bot._status_provider()["upstox_auth_status"] == "EXPIRED"
        sent_texts = [call.kwargs["text"] for call in send_message.await_args_list]
        assert len(sent_texts) == 1 and "HTTP 401" in sent_texts[0]
        assert _SECRET_TOKEN not in sent_texts[0]
    finally:
        await _shutdown_ctx(ctx)
