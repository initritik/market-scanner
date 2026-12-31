"""Tests for configurable intraday alert interval (INTRADAY_INTERVAL_MINUTES)."""

from __future__ import annotations

import asyncio
from datetime import date, datetime, time, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock

import pytest

from common.clock import IST
from common.errors import ConfigurationError
from common.models import Candle, Direction, Instrument, Section
from config import Settings, load_settings
from jobs.scheduler import ScannerScheduler
from main import ApplicationContext, build_application
from scanners.intraday import IntradayScanner
from storage.db import Database
from storage.repositories import ScannerRepository

_MON = date(2026, 12, 21)  # Monday
_SAT = date(2026, 12, 19)  # Saturday


def _settings(tmp_path: Path, **overrides: str) -> Settings:
    env = {
        "UPSTOX_ACCESS_TOKEN": "test-token-not-real",
        "UPSTOX_TOKEN_EXPIRES_AT": "2027-02-01T03:30:00+05:30",
        "TELEGRAM_BOT_TOKEN": "123456:ABCDEFGHijklmnopqrstuvwxyz12345",
        "TELEGRAM_CHAT_ID": "999999",
        "DATABASE_PATH": str(tmp_path / "storage" / "scanner.db"),
        "LOG_PATH": str(tmp_path / "logs" / "scanner.log"),
        "UPSTOX_MIN_REQUEST_INTERVAL_SECONDS": "0.01",
        "MAX_API_RETRIES": "0",
        "INTRADAY_RISK_INR": "1000",
        "INTRADAY_MAX_POSITION_VALUE_INR": "100000",
        "INTRADAY_MAX_SIGNALS_PER_DAY": "5",
        "INTRADAY_MAX_SIGNALS_PER_SECTOR_DIRECTION": "2",
        "DAILY_MAX_LOSS_INR": "3000",
        "FNO_ALERT_ACTIVE": "false",
        "OPTION_CHAIN_ALERT_ACTIVE": "false",
        "SWING_ALERT_ACTIVE": "false",
        "EXPIRY_ALERT_ACTIVE": "false",
        "PREOPEN_ALERT_ACTIVE": "false",
        "CANDLE_CLOSE_GRACE_SECONDS": "2.0",
    }
    env.update(overrides)
    return load_settings(env)


class _FakeClock:
    def __init__(self, start: datetime) -> None:
        self.now = start

    def __call__(self) -> datetime:
        return self.now

    async def sleep(self, seconds: float) -> None:
        self.now = self.now + timedelta(seconds=seconds)
        await asyncio.sleep(0)


async def _shutdown_ctx(ctx: ApplicationContext) -> None:
    await ctx.scheduler.shutdown()
    await ctx.stream_manager.stop()
    if ctx._stop_workers is not None:
        await ctx._stop_workers()
    await ctx.upstox_client.close()
    await ctx.database.close()


def _mk_eq(
    symbol: str,
    sector: str = "Nifty Bank",
    sector_key: str = "NSE_INDEX|Nifty Bank",
    tick_size: float = 0.05,
) -> Instrument:
    return Instrument(
        instrument_key=f"NSE_EQ|{symbol}",
        segment="NSE_EQ",
        instrument_type="EQ",
        exchange="NSE",
        trading_symbol=symbol,
        name=symbol,
        lot_size=1,
        tick_size=tick_size,
        sector=sector,
        sector_index_key=sector_key,
    )


def _mk_1m(
    key: str,
    ts: datetime,
    *,
    o: float = 100.0,
    h: float = 101.0,
    l: float = 99.0,
    c: float = 100.5,
    v: int = 100,
    vwap: float | None = 100.0,
) -> Candle:
    return Candle(
        instrument_key=key,
        timestamp=ts,
        interval="1m",
        open=o,
        high=h,
        low=l,
        close=c,
        volume=v,
        vwap=vwap,
    )


async def _seed_common_context(
    ctx: ApplicationContext,
    day: date,
    equities: list[Instrument],
    *,
    pdh: float = 105.0,
    pdl: float = 95.0,
    pdc: float = 100.0,
    atr14: float = 5.0,
    ema20: float = 98.0,
    ema50: float = 95.0,
    include_rvol_baseline: bool = True,
    tod_baseline_vol: float = 1000.0,
) -> None:
    nifty = Instrument(
        instrument_key="NSE_INDEX|Nifty 50",
        segment="NSE_INDEX",
        instrument_type="INDEX",
        exchange="NSE",
        trading_symbol="Nifty 50",
        name="Nifty 50",
    )
    bank = Instrument(
        instrument_key="NSE_INDEX|Nifty Bank",
        segment="NSE_INDEX",
        instrument_type="INDEX",
        exchange="NSE",
        trading_symbol="Nifty Bank",
        name="Nifty Bank",
    )
    it_idx = Instrument(
        instrument_key="NSE_INDEX|Nifty IT",
        segment="NSE_INDEX",
        instrument_type="INDEX",
        exchange="NSE",
        trading_symbol="Nifty IT",
        name="Nifty IT",
    )
    await ctx.repository.upsert_instruments([nifty, bank, it_idx, *equities])
    await ctx.repository.save_fno_ban_status(day, fetched_ok=True, banned_symbols=())

    await ctx.repository.upsert_daily_baseline(
        {"instrument_key": nifty.instrument_key, "trade_date": day, "pdh": 24100.0, "pdl": 23900.0, "pdc": 24000.0, "atr14": 200.0}
    )
    await ctx.repository.upsert_daily_baseline(
        {"instrument_key": bank.instrument_key, "trade_date": day, "pdh": 52100.0, "pdl": 51900.0, "pdc": 52000.0, "atr14": 400.0}
    )
    await ctx.repository.upsert_daily_baseline(
        {"instrument_key": it_idx.instrument_key, "trade_date": day, "pdh": 39100.0, "pdl": 38900.0, "pdc": 39000.0, "atr14": 300.0}
    )

    by_min = {
        (datetime.combine(day, time(9, 15), tzinfo=IST) + timedelta(minutes=m)).strftime("%H:%M"): tod_baseline_vol
        for m in range(375)
    }
    for eq in equities:
        await ctx.repository.upsert_daily_baseline(
            {
                "instrument_key": eq.instrument_key,
                "trade_date": day,
                "pdh": pdh,
                "pdl": pdl,
                "pdc": pdc,
                "atr14": atr14,
                "ema20": ema20,
                "ema50": ema50,
            }
        )
        if include_rvol_baseline:
            await ctx.repository.upsert_intraday_volume_baseline(
                eq.instrument_key, day, by_min, sessions_used=10, is_complete=True
            )


def _seed_bullish_indices(
    ctx: ApplicationContext,
    day: date,
    now_dt: datetime,
    *,
    with_or: bool = True,
) -> None:
    for key, base in (
        ("NSE_INDEX|Nifty 50", 24000.0),
        ("NSE_INDEX|Nifty Bank", 52000.0),
        ("NSE_INDEX|Nifty IT", 39000.0),
    ):
        state = ctx.aggregator._get_or_create_state(key)
        state.latest_price = base * 1.008
        state.previous_close = base
        state.last_timestamp = now_dt
        state.last_trade_date = day
        if with_or:
            state.opening_range = {
                "instrument_key": key,
                "trading_day": day,
                "start": datetime.combine(day, time(9, 15), tzinfo=IST),
                "end": datetime.combine(day, time(9, 30), tzinfo=IST),
                "open": base * 1.001,
                "high": base * 1.004,
                "low": base * 0.999,
                "close": base * 1.003,
                "volume": 1000,
            }


def _seed_stock_bars(
    ctx: ApplicationContext,
    key: str,
    day: date,
    bars: list[Candle],
    *,
    now_dt: datetime,
    orh: float | None = 104.5,
    orl: float | None = 101.0,
    or_open: float = 102.0,
) -> None:
    ctx.aggregator.seed_intraday_candles(key, bars, trading_day=day, now=now_dt)
    state = ctx.aggregator._get_or_create_state(key)
    state.latest_price = bars[-1].close
    state.last_timestamp = to_ts = bars[-1].timestamp
    state.last_trade_date = day
    state.book_updated_at = to_ts
    state.received_at = to_ts
    state.latest_bid_price = round(bars[-1].close - 0.02, 2)
    state.latest_ask_price = round(bars[-1].close + 0.02, 2)
    if orh is not None and orl is not None:
        state.opening_range = {
            "instrument_key": key,
            "trading_day": day,
            "start": datetime.combine(day, time(9, 15), tzinfo=IST),
            "end": datetime.combine(day, time(9, 30), tzinfo=IST),
            "open": or_open,
            "high": orh,
            "low": orl,
            "close": orh - 0.1,
            "volume": 1000,
        }


def _mark_safe(ctx: ApplicationContext, now_dt: datetime | None = None) -> None:
    ts = now_dt or datetime(2026, 12, 21, 9, 35, 4, tzinfo=IST)
    ctx.stream_manager._running = True
    ctx.stream_manager._connected = True
    ctx.stream_manager._last_tick_ts = ts
    ctx.stream_manager._clock = lambda t=ts: t


@pytest.mark.parametrize("raw_val", ["0", "-1", "61", "abc", "2.5", "true"])
def test_invalid_intraday_interval_raises_configuration_error(tmp_path: Path, raw_val: str) -> None:
    with pytest.raises(ConfigurationError):
        _settings(tmp_path, INTRADAY_INTERVAL_MINUTES=raw_val)


def test_aggregator_sizing_covers_interval_plus_largest_lookback(tmp_path: Path) -> None:
    # Build settings with N=60 and breakout lookback=80 -> need >= 141 bars.
    settings = _settings(
        tmp_path,
        INTRADAY_INTERVAL_MINUTES="60",
        INTRADAY_BREAKOUT_VOL_LOOKBACK="80",
        INTRADAY_BREAKOUT_VOL_MIN_BARS="15",
    )

    async def _run() -> None:
        ctx = await build_application(settings)
        try:
            assert ctx.aggregator._max_1m_bars >= 60 + 81
        finally:
            await _shutdown_ctx(ctx)

    asyncio.run(_run())


@pytest.mark.asyncio
async def test_n5_scheduler_runs_at_0920_0925_0930_and_skips_n1_and_cron(tmp_path: Path) -> None:
    settings = _settings(
        tmp_path,
        INTRADAY_INTERVAL_MINUTES="5",
        INTRADAY_START="09:20",
        INTRADAY_ALLOW_PRE_OR_SIGNALS="true",
    )
    db = Database(settings.database_path)
    await db.initialize()
    repo = ScannerRepository(db)
    clock = _FakeClock(datetime(2026, 12, 21, 9, 14, 0, tzinfo=IST))
    runs: list[tuple[datetime, datetime]] = []
    digest_runs: list[datetime] = []
    n1_calls = 0

    async def _bucket_handler(start: datetime, end: datetime) -> dict[str, Any]:
        runs.append((start, end))
        if len(runs) == 3:
            raise asyncio.CancelledError
        return {"evaluated": 0, "signals": 0}

    async def _n1_handler(candle: Candle) -> None:
        nonlocal n1_calls
        n1_calls += 1

    async def _digest_job() -> dict[str, Any]:
        digest_runs.append(clock.now)
        return {"has_new_signals": False, "items": []}

    sched = ScannerScheduler(
        settings,
        db,
        repo,
        intraday_candle_handler=_n1_handler,
        intraday_bucket_handler=_bucket_handler,
        top_opportunities_job=_digest_job,
        clock=clock,
        sleep=clock.sleep,
        holiday_checker=AsyncMock(return_value=False),
    )
    sched.configure()
    try:
        assert "TOP_OPPORTUNITIES_DIGEST" not in sched.get_registered_job_ids()
        # N=1 handler must NOT run when N>1.
        await sched.on_completed_candle(
            _mk_1m("NSE_EQ|TEST", datetime(2026, 12, 21, 9, 34, tzinfo=IST))
        )
        assert n1_calls == 0

        with pytest.raises(asyncio.CancelledError):
            await sched._intraday_bucket_loop()

        assert [(s.strftime("%H:%M"), e.strftime("%H:%M")) for s, e in runs] == [
            ("09:15", "09:20"),
            ("09:20", "09:25"),
            ("09:25", "09:30"),
        ]
        # Digest ran after 09:20 and 09:25 (09:30 raised CancelledError to stop loop).
        assert len(digest_runs) == 2
        assert digest_runs[0].strftime("%H:%M:%S") == "09:20:04"
        assert digest_runs[1].strftime("%H:%M:%S") == "09:25:04"
    finally:
        await sched.shutdown()
        await db.close()


@pytest.mark.asyncio
async def test_n5_first_minute_breakout_alerts_and_uses_first_breakout_bar_for_gates(tmp_path: Path) -> None:
    settings = _settings(
        tmp_path,
        INTRADAY_INTERVAL_MINUTES="5",
        INTRADAY_START="09:31",
        INTRADAY_MAX_BREAKOUT_AGE_MINUTES="3",  # smaller than N=5 -> must widen to max(3, 5)=5
        INTRADAY_BREAKOUT_VOL_LOOKBACK="5",
        INTRADAY_BREAKOUT_VOL_MIN_BARS="3",
        INTRADAY_BREAKOUT_VOL_MULTIPLIER="1.5",
        INTRADAY_CANDLE_QUALITY_CLOSE_PCT="0.30",
        INTRADAY_GATE_BREAKOUT_VOLUME="enforce",
        INTRADAY_GATE_CANDLE_QUALITY="enforce",
    )
    ctx = await build_application(settings)
    try:
        eq = _mk_eq("EARLY")
        await _seed_common_context(ctx, _MON, [eq], pdh=105.0, pdl=95.0, tod_baseline_vol=500.0)
        t0935 = datetime(2026, 12, 21, 9, 35, 4, tzinfo=IST)
        _mark_safe(ctx, t0935)
        ctx.scheduler._clock = lambda: t0935
        _seed_bullish_indices(ctx, _MON, t0935, with_or=True)

        # Prior 5 bars (09:25..09:29) with avg vol=100; 09:30 breaks out with high vol=300 & strong close;
        # 09:34 holds above ORH/PDH (105.8) but has low vol=50 & weak close in bottom of its range!
        bars = [
            _mk_1m(eq.instrument_key, datetime(2026, 12, 21, 9, m, tzinfo=IST), o=103.5, h=104.0, l=103.0, c=103.8, v=100, vwap=103.5)
            for m in range(25, 30)
        ] + [
            _mk_1m(eq.instrument_key, datetime(2026, 12, 21, 9, 30, tzinfo=IST), o=104.8, h=105.5, l=104.5, c=105.4, v=300, vwap=104.0),
            _mk_1m(eq.instrument_key, datetime(2026, 12, 21, 9, 31, tzinfo=IST), o=105.3, h=105.5, l=105.1, c=105.3, v=80, vwap=104.1),
            _mk_1m(eq.instrument_key, datetime(2026, 12, 21, 9, 32, tzinfo=IST), o=105.3, h=105.4, l=105.1, c=105.3, v=70, vwap=104.2),
            _mk_1m(eq.instrument_key, datetime(2026, 12, 21, 9, 33, tzinfo=IST), o=105.3, h=105.4, l=105.1, c=105.25, v=60, vwap=104.2),
            _mk_1m(eq.instrument_key, datetime(2026, 12, 21, 9, 34, tzinfo=IST), o=105.3, h=106.2, l=105.1, c=105.2, v=50, vwap=104.3),
        ]
        _seed_stock_bars(ctx, eq.instrument_key, _MON, bars, now_dt=t0935)

        b_start = datetime(2026, 12, 21, 9, 30, tzinfo=IST)
        b_end = datetime(2026, 12, 21, 9, 35, tzinfo=IST)
        res = await ctx.scheduler._intraday_bucket_handler(b_start, b_end)
        assert res["signals"] == 1

        sigs = await ctx.repository.get_signals(_MON, section=Section.INTRADAY.value)
        assert len(sigs) == 1
        sig = sigs[0]
        assert sig.timestamp == b_end
        assert sig.metadata["alert_time"] == b_end.isoformat()
        assert sig.metadata["effective_max_breakout_age_minutes"] == 5
        assert sig.metadata["gates"]["BREAKOUT_VOLUME"]["passed"] is True
        assert sig.metadata["gates"]["CANDLE_QUALITY"]["passed"] is True
        # 09:30 vol 300 / prior 5 avg 100 = 3.0x (NOT 09:34 vol 50).
        assert sig.metadata["gates"]["BREAKOUT_VOLUME"]["value"] == pytest.approx(3.0)

        # Verify subsequent bucket [09:35, 09:40) uses last_bar (09:39) when breakout started earlier.
        # Add bars where 09:35..09:38 have avg vol=100 and 09:39 has weak close/low vol -> rejected!
        eq2 = _mk_eq("CONT")
        await _seed_common_context(ctx, _MON, [eq2], pdh=105.0, pdl=95.0, tod_baseline_vol=500.0)
        t0940 = datetime(2026, 12, 21, 9, 40, 4, tzinfo=IST)
        _mark_safe(ctx, t0940)
        ctx.scheduler._clock = lambda: t0940
        _seed_bullish_indices(ctx, _MON, t0940, with_or=True)
        await ctx.repository.record_first_breakout(
            _MON, eq2.instrument_key, Direction.BULLISH, datetime(2026, 12, 21, 9, 32, tzinfo=IST)
        )
        # Allow age so only BREAKOUT_VOLUME/CANDLE_QUALITY decide.
        ctx.intraday_scanner._settings = load_settings(
            {
                "UPSTOX_ACCESS_TOKEN": "test-token-not-real",
                "UPSTOX_TOKEN_EXPIRES_AT": "2027-02-01T03:30:00+05:30",
                "TELEGRAM_BOT_TOKEN": "123456:ABCDEFGHijklmnopqrstuvwxyz12345",
                "TELEGRAM_CHAT_ID": "999999",
                "DATABASE_PATH": str(settings.database_path),
                "INTRADAY_INTERVAL_MINUTES": "5",
                "INTRADAY_MAX_BREAKOUT_AGE_MINUTES": "15",
                "INTRADAY_BREAKOUT_VOL_LOOKBACK": "5",
                "INTRADAY_BREAKOUT_VOL_MIN_BARS": "3",
                "INTRADAY_BREAKOUT_VOL_MULTIPLIER": "1.5",
                "INTRADAY_CANDLE_QUALITY_CLOSE_PCT": "0.30",
                "INTRADAY_GATE_BREAKOUT_VOLUME": "enforce",
                "INTRADAY_GATE_CANDLE_QUALITY": "enforce",
            }
        )
        cont_bars = [
            _mk_1m(eq2.instrument_key, datetime(2026, 12, 21, 9, m, tzinfo=IST), o=105.0, h=105.4, l=104.8, c=105.25, v=100, vwap=104.0)
            for m in range(30, 35)
        ] + [
            # 09:35 has huge volume & strong close, 09:39 (last_bar) has tiny volume & weak close.
            _mk_1m(eq2.instrument_key, datetime(2026, 12, 21, 9, 35, tzinfo=IST), o=105.1, h=105.5, l=105.0, c=105.45, v=500, vwap=104.1),
            _mk_1m(eq2.instrument_key, datetime(2026, 12, 21, 9, 36, tzinfo=IST), o=105.2, h=105.5, l=105.1, c=105.3, v=100, vwap=104.2),
            _mk_1m(eq2.instrument_key, datetime(2026, 12, 21, 9, 37, tzinfo=IST), o=105.2, h=105.5, l=105.1, c=105.3, v=100, vwap=104.2),
            _mk_1m(eq2.instrument_key, datetime(2026, 12, 21, 9, 38, tzinfo=IST), o=105.2, h=105.5, l=105.1, c=105.3, v=100, vwap=104.2),
            _mk_1m(eq2.instrument_key, datetime(2026, 12, 21, 9, 39, tzinfo=IST), o=105.3, h=106.5, l=105.1, c=105.25, v=50, vwap=104.3),
        ]
        _seed_stock_bars(ctx, eq2.instrument_key, _MON, cont_bars, now_dt=t0940)
        res2 = await ctx.scheduler._intraday_bucket_handler(
            datetime(2026, 12, 21, 9, 35, tzinfo=IST),
            datetime(2026, 12, 21, 9, 40, tzinfo=IST),
        )
        assert res2["signals"] == 0
        cands = await ctx.repository.get_intraday_candidates(start_day=_MON, end_day=_MON)
        cont_cand = [c for c in cands if c["symbol"] == "CONT"]
        assert cont_cand
        assert cont_cand[-1]["gates"]["BREAKOUT_VOLUME"]["passed"] is False
        assert cont_cand[-1]["gates"]["CANDLE_QUALITY"]["passed"] is False
    finally:
        await _shutdown_ctx(ctx)


@pytest.mark.asyncio
async def test_n5_breakout_falling_back_before_close_does_not_alert(tmp_path: Path) -> None:
    settings = _settings(tmp_path, INTRADAY_INTERVAL_MINUTES="5", INTRADAY_START="09:31")
    ctx = await build_application(settings)
    try:
        eq = _mk_eq("FADED")
        await _seed_common_context(ctx, _MON, [eq], pdh=105.0, pdl=95.0, tod_baseline_vol=200.0)
        t0935 = datetime(2026, 12, 21, 9, 35, 4, tzinfo=IST)
        _mark_safe(ctx, t0935)
        ctx.scheduler._clock = lambda: t0935
        _seed_bullish_indices(ctx, _MON, t0935, with_or=True)

        bars = [
            _mk_1m(eq.instrument_key, datetime(2026, 12, 21, 9, 30, tzinfo=IST), o=104.5, h=106.5, l=104.0, c=106.0, v=300, vwap=103.5),
            _mk_1m(eq.instrument_key, datetime(2026, 12, 21, 9, 34, tzinfo=IST), o=105.5, h=105.6, l=103.5, c=104.2, v=300, vwap=103.6),
        ]
        _seed_stock_bars(ctx, eq.instrument_key, _MON, bars, now_dt=t0935)

        res = await ctx.scheduler._intraday_bucket_handler(
            datetime(2026, 12, 21, 9, 30, tzinfo=IST),
            datetime(2026, 12, 21, 9, 35, tzinfo=IST),
        )
        assert res["signals"] == 0
        assert await ctx.repository.get_signals(_MON, section=Section.INTRADAY.value) == []
        # First breakout at 09:30 was STILL recorded!
        first_bo = await ctx.repository.get_first_breakout(_MON, eq.instrument_key, Direction.BULLISH)
        assert first_bo == datetime(2026, 12, 21, 9, 30, tzinfo=IST)
    finally:
        await _shutdown_ctx(ctx)


@pytest.mark.asyncio
async def test_n5_quiet_stock_without_last_minute_tick_still_evaluated(tmp_path: Path) -> None:
    settings = _settings(tmp_path, INTRADAY_INTERVAL_MINUTES="5", INTRADAY_START="09:31")
    ctx = await build_application(settings)
    try:
        eq = _mk_eq("QUIET")
        await _seed_common_context(ctx, _MON, [eq], pdh=105.0, pdl=95.0, tod_baseline_vol=200.0)
        t0935 = datetime(2026, 12, 21, 9, 35, 4, tzinfo=IST)
        _mark_safe(ctx, t0935)
        ctx.scheduler._clock = lambda: t0935
        _seed_bullish_indices(ctx, _MON, t0935, with_or=True)

        # Last bar is 09:32 (no trades at 09:33 or 09:34).
        bars = [
            _mk_1m(eq.instrument_key, datetime(2026, 12, 21, 9, 30, tzinfo=IST), o=104.5, h=105.4, l=104.0, c=105.2, v=200, vwap=103.5),
            _mk_1m(eq.instrument_key, datetime(2026, 12, 21, 9, 32, tzinfo=IST), o=105.1, h=105.4, l=105.0, c=105.25, v=250, vwap=103.8),
        ]
        _seed_stock_bars(ctx, eq.instrument_key, _MON, bars, now_dt=t0935)

        b_start = datetime(2026, 12, 21, 9, 30, tzinfo=IST)
        b_end = datetime(2026, 12, 21, 9, 35, tzinfo=IST)
        res = await ctx.scheduler._intraday_bucket_handler(b_start, b_end)
        assert res["evaluated"] == 1
        assert res["signals"] == 1

        sigs = await ctx.repository.get_signals(_MON, section=Section.INTRADAY.value)
        assert len(sigs) == 1
        assert sigs[0].timestamp == b_end
        assert sigs[0].metadata["signal_candle_time"] == datetime(2026, 12, 21, 9, 32, tzinfo=IST).isoformat()
        assert sigs[0].metadata["cumulative_volume"] == 450.0
    finally:
        await _shutdown_ctx(ctx)


@pytest.mark.asyncio
async def test_n5_no_duplicate_bucket_run_or_duplicate_alert(tmp_path: Path) -> None:
    settings = _settings(tmp_path, INTRADAY_INTERVAL_MINUTES="5", INTRADAY_START="09:31")
    ctx = await build_application(settings)
    try:
        eq = _mk_eq("DEDUP")
        await _seed_common_context(ctx, _MON, [eq], pdh=105.0, pdl=95.0, tod_baseline_vol=200.0)
        t0935 = datetime(2026, 12, 21, 9, 35, 4, tzinfo=IST)
        _mark_safe(ctx, t0935)
        ctx.scheduler._clock = lambda: t0935
        _seed_bullish_indices(ctx, _MON, t0935, with_or=True)

        bars = [
            _mk_1m(eq.instrument_key, datetime(2026, 12, 21, 9, 34, tzinfo=IST), o=104.5, h=105.4, l=104.0, c=105.25, v=500, vwap=103.5),
        ]
        _seed_stock_bars(ctx, eq.instrument_key, _MON, bars, now_dt=t0935)

        b_start = datetime(2026, 12, 21, 9, 30, tzinfo=IST)
        b_end = datetime(2026, 12, 21, 9, 35, tzinfo=IST)
        r1 = await ctx.scheduler._intraday_bucket_handler(b_start, b_end)
        r2 = await ctx.scheduler._intraday_bucket_handler(b_start, b_end)
        assert r1["signals"] == 1
        assert r2["signals"] == 0
        sigs = await ctx.repository.get_signals(_MON, section=Section.INTRADAY.value)
        assert len(sigs) == 1

        # Scheduler loop skips already-processed bucket key.
        seen_runs: list[datetime] = []
        clock = _FakeClock(datetime(2026, 12, 21, 9, 34, 0, tzinfo=IST))

        async def _fake_handler(start: datetime, end: datetime) -> dict[str, Any]:
            seen_runs.append(end)
            raise asyncio.CancelledError

        ctx.scheduler._clock = clock
        ctx.scheduler._sleep = clock.sleep
        ctx.scheduler._holiday_checker = AsyncMock(return_value=False)
        ctx.scheduler._intraday_bucket_handler = _fake_handler
        ctx.scheduler._processed_intraday_buckets.add((_MON, b_end))
        with pytest.raises(asyncio.CancelledError):
            await ctx.scheduler._intraday_bucket_loop()
        assert seen_runs == [datetime(2026, 12, 21, 9, 40, tzinfo=IST)]
    finally:
        await _shutdown_ctx(ctx)


@pytest.mark.asyncio
async def test_n5_ranking_decides_last_cap_slot(tmp_path: Path) -> None:
    settings = _settings(
        tmp_path,
        INTRADAY_INTERVAL_MINUTES="5",
        INTRADAY_START="09:31",
        INTRADAY_MAX_SIGNALS_PER_DAY="1",
        INTRADAY_MAX_SIGNALS_PER_SECTOR_DIRECTION="1",
        INTRADAY_SCORE_THRESHOLD="3",
        INTRADAY_GATE_DAILY_TREND="shadow",
        INTRADAY_GATE_CANDLE_QUALITY="shadow",
        INTRADAY_GATE_MARKET_TREND="off",
        INTRADAY_GATE_RELATIVE_STRENGTH="off",
        INTRADAY_GATE_GAP="off",
        INTRADAY_GATE_STOP_ATR="off",
        INTRADAY_GATE_ATR_ROOM="off",
        INTRADAY_GATE_BREAKOUT_VOLUME="off",
        INTRADAY_GATE_CONFIRM_5M="off",
        INTRADAY_GATE_VWAP_SLOPE="off",
        INTRADAY_GATE_SPREAD="off",
        INTRADAY_GATE_EVENT_BLOCK="off",
    )
    ctx = await build_application(settings)
    try:
        # Insert in unfavorable order: LOW first, then MID (same score, fewer gates), then BEST_RVOL, then HIGHEST_SCORE.
        eq_low = _mk_eq("AAA_LOW")
        eq_gates = _mk_eq("BBB_GATES")
        eq_rvol = _mk_eq("CCC_RVOL")
        await _seed_common_context(ctx, _MON, [eq_low, eq_gates, eq_rvol], pdh=105.0, pdl=95.0, tod_baseline_vol=200.0)
        # Override AAA_LOW daily trend to fail shadow gate so BBB_GATES beats it on gates_passed.
        await ctx.repository.upsert_daily_baseline(
            {
                "instrument_key": eq_low.instrument_key,
                "trade_date": _MON,
                "pdh": 105.0,
                "pdl": 95.0,
                "pdc": 90.0,
                "atr14": 5.0,
                "ema20": 98.0,
                "ema50": 95.0,
            }
        )
        t0935 = datetime(2026, 12, 21, 9, 35, 4, tzinfo=IST)
        _mark_safe(ctx, t0935)
        ctx.scheduler._clock = lambda: t0935
        _seed_bullish_indices(ctx, _MON, t0935, with_or=True)

        # AAA_LOW: score=4, fails DAILY_TREND (1 gate passed), rvol=2.0
        _seed_stock_bars(
            ctx, eq_low.instrument_key, _MON,
            [_mk_1m(eq_low.instrument_key, datetime(2026, 12, 21, 9, 34, tzinfo=IST), o=104.5, h=105.4, l=104.0, c=105.25, v=400, vwap=103.5)],
            now_dt=t0935,
        )
        # BBB_GATES: score=4, passes DAILY_TREND & CANDLE_QUALITY (2 gates), rvol=2.0
        _seed_stock_bars(
            ctx, eq_gates.instrument_key, _MON,
            [_mk_1m(eq_gates.instrument_key, datetime(2026, 12, 21, 9, 34, tzinfo=IST), o=104.5, h=105.4, l=104.0, c=105.25, v=400, vwap=103.5)],
            now_dt=t0935,
        )
        # CCC_RVOL: score=4, passes 2 gates, higher rvol=5.0 -> MUST WIN the single slot!
        _seed_stock_bars(
            ctx, eq_rvol.instrument_key, _MON,
            [_mk_1m(eq_rvol.instrument_key, datetime(2026, 12, 21, 9, 34, tzinfo=IST), o=104.5, h=105.4, l=104.0, c=105.25, v=1000, vwap=103.5)],
            now_dt=t0935,
        )

        res = await ctx.scheduler._intraday_bucket_handler(
            datetime(2026, 12, 21, 9, 30, tzinfo=IST),
            datetime(2026, 12, 21, 9, 35, tzinfo=IST),
        )
        assert res["evaluated"] == 3
        assert res["signals"] == 1
        sigs = await ctx.repository.get_signals(_MON, section=Section.INTRADAY.value)
        assert [s.symbol for s in sigs] == ["CCC_RVOL"]

        # Also check higher |score| beats higher rvol.
        settings2 = _settings(
            tmp_path / "score",
            INTRADAY_INTERVAL_MINUTES="5",
            INTRADAY_START="09:31",
            INTRADAY_MAX_SIGNALS_PER_DAY="1",
            INTRADAY_MAX_SIGNALS_PER_SECTOR_DIRECTION="1",
            INTRADAY_SCORE_THRESHOLD="3",
            INTRADAY_GATE_MARKET_TREND="off",
            INTRADAY_GATE_RELATIVE_STRENGTH="off",
            INTRADAY_GATE_DAILY_TREND="off",
            INTRADAY_GATE_GAP="off",
            INTRADAY_GATE_STOP_ATR="off",
            INTRADAY_GATE_ATR_ROOM="off",
            INTRADAY_GATE_CANDLE_QUALITY="off",
            INTRADAY_GATE_BREAKOUT_VOLUME="off",
            INTRADAY_GATE_CONFIRM_5M="off",
            INTRADAY_GATE_VWAP_SLOPE="off",
            INTRADAY_GATE_SPREAD="off",
            INTRADAY_GATE_EVENT_BLOCK="off",
        )
        ctx2 = await build_application(settings2)
        try:
            s_low = _mk_eq("LOW_SCORE")
            s_high = _mk_eq("HIGH_SCORE")
            await _seed_common_context(ctx2, _MON, [s_low, s_high], pdh=105.0, pdl=95.0, tod_baseline_vol=200.0)
            _mark_safe(ctx2, t0935)
            ctx2.scheduler._clock = lambda: t0935
            _seed_bullish_indices(ctx2, _MON, t0935, with_or=True)
            # LOW_SCORE: score=3 (no rvol point, vol=100 < 300)
            _seed_stock_bars(
                ctx2, s_low.instrument_key, _MON,
                [_mk_1m(s_low.instrument_key, datetime(2026, 12, 21, 9, 34, tzinfo=IST), o=104.5, h=105.4, l=104.0, c=105.25, v=100, vwap=103.5)],
                now_dt=t0935,
            )
            # HIGH_SCORE: score=4 (has rvol point, vol=400)
            _seed_stock_bars(
                ctx2, s_high.instrument_key, _MON,
                [_mk_1m(s_high.instrument_key, datetime(2026, 12, 21, 9, 34, tzinfo=IST), o=104.5, h=105.4, l=104.0, c=105.25, v=400, vwap=103.5)],
                now_dt=t0935,
            )
            r = await ctx2.scheduler._intraday_bucket_handler(
                datetime(2026, 12, 21, 9, 30, tzinfo=IST),
                datetime(2026, 12, 21, 9, 35, tzinfo=IST),
            )
            assert r["signals"] == 1
            sigs2 = await ctx2.repository.get_signals(_MON, section=Section.INTRADAY.value)
            assert [s.symbol for s in sigs2] == ["HIGH_SCORE"]
        finally:
            await _shutdown_ctx(ctx2)
    finally:
        await _shutdown_ctx(ctx)


@pytest.mark.asyncio
async def test_pre_or_flag_on_and_off_and_no_persisted_first_breakout(
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    # Pre-OR ON: PDH/PDL only, no missing_opening_range skip, no first breakout persisted,
    # and CONFIRM_5M=enforce rejects due to missing OR levels.
    settings_on = _settings(
        tmp_path / "on",
        INTRADAY_INTERVAL_MINUTES="5",
        INTRADAY_START="09:20",
        INTRADAY_ALLOW_PRE_OR_SIGNALS="true",
        INTRADAY_SCORE_THRESHOLD="3",
    )
    caplog.set_level("WARNING")
    ctx_on = await build_application(settings_on)
    try:
        assert any("INTRADAY_ALLOW_PRE_OR_SIGNALS=true" in r.message for r in caplog.records)
        eq = _mk_eq("PREOR")
        await _seed_common_context(ctx_on, _MON, [eq], pdh=105.0, pdl=95.0, tod_baseline_vol=200.0)
        t0920 = datetime(2026, 12, 21, 9, 20, 4, tzinfo=IST)
        _mark_safe(ctx_on, t0920)
        ctx_on.scheduler._clock = lambda: t0920
        _seed_bullish_indices(ctx_on, _MON, t0920, with_or=False)

        # No opening range yet!
        bars_pre = [
            _mk_1m(eq.instrument_key, datetime(2026, 12, 21, 9, 15, tzinfo=IST), o=102.0, h=104.0, l=101.8, c=103.5, v=200, vwap=103.0),
            _mk_1m(eq.instrument_key, datetime(2026, 12, 21, 9, 19, tzinfo=IST), o=104.8, h=105.4, l=104.0, c=105.25, v=400, vwap=103.5),
        ]
        _seed_stock_bars(ctx_on, eq.instrument_key, _MON, bars_pre, now_dt=t0920, orh=None, orl=None)
        res = await ctx_on.scheduler._intraday_bucket_handler(
            datetime(2026, 12, 21, 9, 15, tzinfo=IST),
            datetime(2026, 12, 21, 9, 20, tzinfo=IST),
        )
        assert res["signals"] == 1
        sigs = await ctx_on.repository.get_signals(_MON, section=Section.INTRADAY.value)
        assert len(sigs) == 1
        assert sigs[0].metadata.get("pre_or_signal") is True
        assert sigs[0].timestamp == datetime(2026, 12, 21, 9, 20, tzinfo=IST)
        # Pre-OR signal MUST NOT persist into intraday_breakouts!
        assert await ctx_on.repository.get_first_breakout(_MON, eq.instrument_key, Direction.BULLISH) is None
        # Confirm startup warning was logged.
        log_text = settings_on.log_path.read_text(encoding="utf-8") if settings_on.log_path.is_file() else ""
        # Also verify CONFIRM_5M=enforce rejects pre-OR signal cleanly (missing OR levels -> None).
        ctx_on.intraday_scanner._settings = load_settings(
            {
                "UPSTOX_ACCESS_TOKEN": "test-token-not-real",
                "UPSTOX_TOKEN_EXPIRES_AT": "2027-02-01T03:30:00+05:30",
                "TELEGRAM_BOT_TOKEN": "123456:ABCDEFGHijklmnopqrstuvwxyz12345",
                "TELEGRAM_CHAT_ID": "999999",
                "DATABASE_PATH": str(settings_on.database_path),
                "INTRADAY_INTERVAL_MINUTES": "5",
                "INTRADAY_START": "09:20",
                "INTRADAY_ALLOW_PRE_OR_SIGNALS": "true",
                "INTRADAY_SCORE_THRESHOLD": "3",
                "INTRADAY_GATE_CONFIRM_5M": "enforce",
            }
        )
        eq_enf = _mk_eq("PREENF")
        await _seed_common_context(ctx_on, _MON, [eq_enf], pdh=105.0, pdl=95.0, tod_baseline_vol=200.0)
        _seed_stock_bars(
            ctx_on, eq_enf.instrument_key, _MON,
            [_mk_1m(eq_enf.instrument_key, datetime(2026, 12, 21, 9, 19, tzinfo=IST), o=104.8, h=105.4, l=104.0, c=105.25, v=400, vwap=103.5)],
            now_dt=t0920, orh=None, orl=None,
        )
        res_enf = await ctx_on.scheduler._intraday_bucket_handler(
            datetime(2026, 12, 21, 9, 15, tzinfo=IST),
            datetime(2026, 12, 21, 9, 20, tzinfo=IST),
        )
        assert res_enf["signals"] == 0
        cands = await ctx_on.repository.get_intraday_candidates(start_day=_MON, end_day=_MON)
        enf_cand = [c for c in cands if c["symbol"] == "PREENF"]
        assert enf_cand and enf_cand[-1]["skip_reason"] == "gate_confirm_5m"
        assert log_text is not None
    finally:
        await _shutdown_ctx(ctx_on)

    # Pre-OR OFF: nothing emitted before 09:30 even with INTRADAY_START=09:20.
    settings_off = _settings(
        tmp_path / "off",
        INTRADAY_INTERVAL_MINUTES="5",
        INTRADAY_START="09:20",
        INTRADAY_ALLOW_PRE_OR_SIGNALS="false",
        INTRADAY_SCORE_THRESHOLD="3",
    )
    ctx_off = await build_application(settings_off)
    try:
        eq = _mk_eq("BLOCKPRE")
        await _seed_common_context(ctx_off, _MON, [eq], pdh=105.0, pdl=95.0, tod_baseline_vol=200.0)
        t0930 = datetime(2026, 12, 21, 9, 30, 4, tzinfo=IST)
        _mark_safe(ctx_off, t0930)
        ctx_off.scheduler._clock = lambda: t0930
        _seed_bullish_indices(ctx_off, _MON, t0930, with_or=False)
        _seed_stock_bars(
            ctx_off, eq.instrument_key, _MON,
            [_mk_1m(eq.instrument_key, datetime(2026, 12, 21, 9, 29, tzinfo=IST), o=104.8, h=105.4, l=104.0, c=105.25, v=400, vwap=103.5)],
            now_dt=t0930, orh=None, orl=None,
        )
        res_off = await ctx_off.scheduler._intraday_bucket_handler(
            datetime(2026, 12, 21, 9, 25, tzinfo=IST),
            datetime(2026, 12, 21, 9, 30, tzinfo=IST),
        )
        assert res_off["signals"] == 0
        assert await ctx_off.repository.get_signals(_MON, section=Section.INTRADAY.value) == []
    finally:
        await _shutdown_ctx(ctx_off)


@pytest.mark.asyncio
async def test_restart_mid_bucket_does_not_replay_past_buckets(tmp_path: Path) -> None:
    settings = _settings(
        tmp_path,
        INTRADAY_INTERVAL_MINUTES="5",
        INTRADAY_START="09:20",
        INTRADAY_ALLOW_PRE_OR_SIGNALS="true",
    )
    db = Database(settings.database_path)
    await db.initialize()
    repo = ScannerRepository(db)
    clock = _FakeClock(datetime(2026, 12, 21, 9, 22, 0, tzinfo=IST))
    runs: list[tuple[datetime, datetime]] = []

    async def _handler(start: datetime, end: datetime) -> dict[str, Any]:
        runs.append((start, end))
        raise asyncio.CancelledError

    sched = ScannerScheduler(
        settings,
        db,
        repo,
        intraday_bucket_handler=_handler,
        clock=clock,
        sleep=clock.sleep,
        holiday_checker=AsyncMock(return_value=False),
    )
    try:
        with pytest.raises(asyncio.CancelledError):
            await sched._intraday_bucket_loop()
        assert [(s.strftime("%H:%M"), e.strftime("%H:%M")) for s, e in runs] == [("09:20", "09:25")]
        assert clock.now.strftime("%H:%M:%S") == "09:25:04"
    finally:
        await sched.shutdown()
        await db.close()


@pytest.mark.asyncio
async def test_midday_pause_on_and_off_and_records_breakouts_during_pause(tmp_path: Path) -> None:
    # Pause ON: suppresses 12:00 emission, STILL records 11:58 breakout -> 13:35 rejects as stale!
    settings_on = _settings(
        tmp_path / "on",
        INTRADAY_INTERVAL_MINUTES="5",
        INTRADAY_MIDDAY_PAUSE_ENABLED="true",
        INTRADAY_MAX_BREAKOUT_AGE_MINUTES="5",
    )
    ctx_on = await build_application(settings_on)
    try:
        eq = _mk_eq("MIDDAY")
        await _seed_common_context(ctx_on, _MON, [eq], pdh=105.0, pdl=95.0, tod_baseline_vol=200.0)
        t1200 = datetime(2026, 12, 21, 12, 0, 4, tzinfo=IST)
        _mark_safe(ctx_on, t1200)
        ctx_on.scheduler._clock = lambda: t1200
        _seed_bullish_indices(ctx_on, _MON, t1200, with_or=True)
        _seed_stock_bars(
            ctx_on, eq.instrument_key, _MON,
            [_mk_1m(eq.instrument_key, datetime(2026, 12, 21, 11, 58, tzinfo=IST), o=104.5, h=105.4, l=104.0, c=105.25, v=400, vwap=103.5)],
            now_dt=t1200,
        )
        r_mid = await ctx_on.scheduler._intraday_bucket_handler(
            datetime(2026, 12, 21, 11, 55, tzinfo=IST),
            datetime(2026, 12, 21, 12, 0, tzinfo=IST),
        )
        assert r_mid["signals"] == 0
        assert await ctx_on.repository.get_first_breakout(_MON, eq.instrument_key, Direction.BULLISH) == datetime(
            2026, 12, 21, 11, 58, tzinfo=IST
        )

        # At 13:35, breakout from 11:58 is stale.
        t1335 = datetime(2026, 12, 21, 13, 35, 4, tzinfo=IST)
        _mark_safe(ctx_on, t1335)
        ctx_on.scheduler._clock = lambda: t1335
        _seed_bullish_indices(ctx_on, _MON, t1335, with_or=True)
        _seed_stock_bars(
            ctx_on, eq.instrument_key, _MON,
            [_mk_1m(eq.instrument_key, datetime(2026, 12, 21, 13, 34, tzinfo=IST), o=105.5, h=106.2, l=105.0, c=106.0, v=400, vwap=103.5)],
            now_dt=t1335,
        )
        r_after = await ctx_on.scheduler._intraday_bucket_handler(
            datetime(2026, 12, 21, 13, 30, tzinfo=IST),
            datetime(2026, 12, 21, 13, 35, tzinfo=IST),
        )
        assert r_after["signals"] == 0
    finally:
        await _shutdown_ctx(ctx_on)

    # Pause OFF: emits normally at 12:00.
    settings_off = _settings(
        tmp_path / "off",
        INTRADAY_INTERVAL_MINUTES="5",
        INTRADAY_MIDDAY_PAUSE_ENABLED="false",
    )
    ctx_off = await build_application(settings_off)
    try:
        eq = _mk_eq("MIDOFF")
        await _seed_common_context(ctx_off, _MON, [eq], pdh=105.0, pdl=95.0, tod_baseline_vol=200.0)
        t1200 = datetime(2026, 12, 21, 12, 0, 4, tzinfo=IST)
        _mark_safe(ctx_off, t1200)
        ctx_off.scheduler._clock = lambda: t1200
        _seed_bullish_indices(ctx_off, _MON, t1200, with_or=True)
        _seed_stock_bars(
            ctx_off, eq.instrument_key, _MON,
            [_mk_1m(eq.instrument_key, datetime(2026, 12, 21, 11, 59, tzinfo=IST), o=104.5, h=105.4, l=104.0, c=105.25, v=400, vwap=103.5)],
            now_dt=t1200,
        )
        r_off = await ctx_off.scheduler._intraday_bucket_handler(
            datetime(2026, 12, 21, 11, 55, tzinfo=IST),
            datetime(2026, 12, 21, 12, 0, tzinfo=IST),
        )
        assert r_off["signals"] == 1
    finally:
        await _shutdown_ctx(ctx_off)


@pytest.mark.asyncio
async def test_n7_and_n15_bucket_alignment_and_freshness(tmp_path: Path) -> None:
    # N=7 anchored at 09:15 -> 09:22, 09:29, 09:36.
    s7 = _settings(tmp_path / "n7", INTRADAY_INTERVAL_MINUTES="7", INTRADAY_START="09:20")
    db7 = Database(s7.database_path)
    await db7.initialize()
    repo7 = ScannerRepository(db7)
    clock7 = _FakeClock(datetime(2026, 12, 21, 9, 14, 0, tzinfo=IST))
    runs7: list[tuple[datetime, datetime]] = []

    async def _h7(start: datetime, end: datetime) -> dict[str, Any]:
        runs7.append((start, end))
        if len(runs7) == 3:
            raise asyncio.CancelledError
        return {}

    sched7 = ScannerScheduler(
        s7, db7, repo7, intraday_bucket_handler=_h7, clock=clock7, sleep=clock7.sleep, holiday_checker=AsyncMock(return_value=False)
    )
    try:
        with pytest.raises(asyncio.CancelledError):
            await sched7._intraday_bucket_loop()
        assert [(s.strftime("%H:%M"), e.strftime("%H:%M")) for s, e in runs7] == [
            ("09:15", "09:22"),
            ("09:22", "09:29"),
            ("09:29", "09:36"),
        ]
    finally:
        await sched7.shutdown()
        await db7.close()

    # N=15: 09:30 breakout still fresh at 09:45 (effective_max_breakout_age_minutes == 15).
    s15 = _settings(tmp_path / "n15", INTRADAY_INTERVAL_MINUTES="15", INTRADAY_MAX_BREAKOUT_AGE_MINUTES="5")
    ctx15 = await build_application(s15)
    try:
        eq = _mk_eq("FIFTEEN")
        await _seed_common_context(ctx15, _MON, [eq], pdh=105.0, pdl=95.0, tod_baseline_vol=200.0)
        t0945 = datetime(2026, 12, 21, 9, 45, 4, tzinfo=IST)
        _mark_safe(ctx15, t0945)
        ctx15.scheduler._clock = lambda: t0945
        _seed_bullish_indices(ctx15, _MON, t0945, with_or=True)
        bars = [
            _mk_1m(eq.instrument_key, datetime(2026, 12, 21, 9, 30, tzinfo=IST), o=104.5, h=105.4, l=104.0, c=105.25, v=300, vwap=103.5),
            _mk_1m(eq.instrument_key, datetime(2026, 12, 21, 9, 44, tzinfo=IST), o=105.1, h=105.4, l=105.0, c=105.3, v=300, vwap=103.6),
        ]
        _seed_stock_bars(ctx15, eq.instrument_key, _MON, bars, now_dt=t0945)
        res = await ctx15.scheduler._intraday_bucket_handler(
            datetime(2026, 12, 21, 9, 30, tzinfo=IST),
            datetime(2026, 12, 21, 9, 45, tzinfo=IST),
        )
        assert res["signals"] == 1
        sigs = await ctx15.repository.get_signals(_MON, section=Section.INTRADAY.value)
        assert sigs[0].timestamp == datetime(2026, 12, 21, 9, 45, tzinfo=IST)
        assert sigs[0].metadata["effective_max_breakout_age_minutes"] == 15
    finally:
        await _shutdown_ctx(ctx15)


@pytest.mark.asyncio
async def test_bucket_loop_skips_weekend_and_holiday_and_rechecks_stream_safety(tmp_path: Path) -> None:
    settings = _settings(tmp_path, INTRADAY_INTERVAL_MINUTES="5", INTRADAY_START="09:31")
    ctx = await build_application(settings)
    try:
        # Saturday advances straight to Monday 09:20.
        clock = _FakeClock(datetime(2026, 12, 19, 10, 0, tzinfo=IST))
        seen: list[datetime] = []

        async def _handler(start: datetime, end: datetime) -> dict[str, Any]:
            seen.append(end)
            raise asyncio.CancelledError

        ctx.scheduler._clock = clock
        ctx.scheduler._sleep = clock.sleep
        ctx.scheduler._holiday_checker = AsyncMock(return_value=False)
        ctx.scheduler._intraday_bucket_handler = _handler
        with pytest.raises(asyncio.CancelledError):
            await ctx.scheduler._intraday_bucket_loop()
        assert seen == [datetime(2026, 12, 21, 9, 20, tzinfo=IST)]

        # Holiday skips handler call cleanly.
        holiday_calls = 0

        async def _hol_handler(start: datetime, end: datetime) -> dict[str, Any]:
            nonlocal holiday_calls
            holiday_calls += 1
            return {}

        async def _hol_check(d: date) -> bool:
            if d == _MON:
                return True
            raise asyncio.CancelledError

        clock2 = _FakeClock(datetime(2026, 12, 21, 9, 14, tzinfo=IST))
        ctx.scheduler._clock = clock2
        ctx.scheduler._sleep = clock2.sleep
        ctx.scheduler._holiday_checker = _hol_check
        ctx.scheduler._intraday_bucket_handler = _hol_handler
        ctx.scheduler._processed_intraday_buckets.clear()
        with pytest.raises(asyncio.CancelledError):
            await ctx.scheduler._intraday_bucket_loop()
        assert holiday_calls == 0
    finally:
        await _shutdown_ctx(ctx)


@pytest.mark.asyncio
async def test_bucket_rechecks_stream_safety_and_n1_remains_unchanged(tmp_path: Path) -> None:
    s5 = _settings(tmp_path / "s5", INTRADAY_INTERVAL_MINUTES="5", INTRADAY_START="09:31")
    ctx5 = await build_application(s5)
    try:
        eq = _mk_eq("STALE")
        await _seed_common_context(ctx5, _MON, [eq], pdh=105.0, pdl=95.0, tod_baseline_vol=200.0)
        t0935 = datetime(2026, 12, 21, 9, 35, 4, tzinfo=IST)
        ctx5.scheduler._clock = lambda: t0935
        _seed_bullish_indices(ctx5, _MON, t0935, with_or=True)
        _seed_stock_bars(
            ctx5, eq.instrument_key, _MON,
            [_mk_1m(eq.instrument_key, datetime(2026, 12, 21, 9, 34, tzinfo=IST), o=104.5, h=106.0, l=104.0, c=105.8, v=400, vwap=103.5)],
            now_dt=t0935,
        )
        ctx5.stream_manager.is_intraday_safe = lambda: False  # type: ignore[method-assign]
        res = await ctx5.scheduler._intraday_bucket_handler(
            datetime(2026, 12, 21, 9, 30, tzinfo=IST),
            datetime(2026, 12, 21, 9, 35, tzinfo=IST),
        )
        assert res["signals"] == 0
        assert await ctx5.repository.get_signals(_MON, section=Section.INTRADAY.value) == []
    finally:
        await _shutdown_ctx(ctx5)

    # N=1 keeps cron + per-candle handler + no bucket loop.
    s1 = _settings(tmp_path / "s1")
    assert s1.intraday_interval_minutes == 1
    assert s1.intraday_allow_pre_or_signals is False
    assert s1.intraday_midday_pause_enabled is True
    db1 = Database(s1.database_path)
    await db1.initialize()
    repo1 = ScannerRepository(db1)
    calls = 0

    async def _n1(candle: Candle) -> None:
        nonlocal calls
        calls += 1

    sched1 = ScannerScheduler(
        s1, db1, repo1, intraday_candle_handler=_n1, holiday_checker=AsyncMock(return_value=False)
    )
    sched1.configure()
    try:
        assert "TOP_OPPORTUNITIES_DIGEST" in sched1.get_registered_job_ids()
        await sched1.on_completed_candle(_mk_1m("NSE_EQ|ONE", datetime(2026, 12, 21, 9, 34, tzinfo=IST)))
        assert calls == 1
        assert sched1._intraday_bucket_task is None
    finally:
        await sched1.shutdown()
        await db1.close()
