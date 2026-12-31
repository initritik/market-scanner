"""Tests for per-section .env on/off switches, shared-work gating, traps, and all-off lifecycle."""

from __future__ import annotations

import asyncio
import gzip
import json
import logging
from datetime import date, datetime, time, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock

import httpx
import pytest

import main
from alerts.formatter import format_status
from alerts.telegram_bot import ScannerTelegramBot
from common.clock import IST
from common.errors import ConfigurationError
from common.models import (
    ActiveTrade,
    Candle,
    Direction,
    Instrument,
    Section,
    Signal,
    Tick,
    TradeStatus,
)
from common.rate_limiter import AsyncRateLimiter
from config import Settings, load_settings
from data.aggregator import CandleAggregator
from jobs.premarket import run_premarket
from jobs.recovery import run_startup_recovery
from jobs.scheduler import ScannerScheduler
from main import ApplicationContext, build_application, format_readiness_message, run_application
from risk.portfolio import PortfolioRiskManager
from scanners.expiry.models import ExpiryPosition, ExpiryPositionLeg
from scanners.expiry.repository import ExpiryRepository
from scanners.expiry.service import ExpiryManager, NIFTY_INDEX_KEY
from scanners.fno import FNOScanner
from scanners.preopen.service import PreopenService
from storage.db import Database
from storage.repositories import ScannerRepository
from upstox.instruments import SENSEX_INDEX_KEY
from upstox.rest_client import UpstoxRestClient

_MON = date(2026, 12, 21)
_BOT_TOKEN = "123456:ABCDEFGHijklmnopqrstuvwxyz12345"
_CHAT_ID = "999999"


def _make_settings(tmp_path: Path | None = None, **overrides: str) -> Settings:
    env = {
        "UPSTOX_ACCESS_TOKEN": "tok-toggles",
        "UPSTOX_TOKEN_EXPIRES_AT": "2027-02-01T03:30:00+05:30",
        "TELEGRAM_BOT_TOKEN": _BOT_TOKEN,
        "TELEGRAM_CHAT_ID": _CHAT_ID,
        "UPSTOX_MIN_REQUEST_INTERVAL_SECONDS": "0.01",
    }
    if tmp_path is not None:
        env["DATABASE_PATH"] = str(tmp_path / "storage" / "toggles.db")
        env["LOG_PATH"] = str(tmp_path / "logs" / "toggles.log")
    env.update(overrides)
    return load_settings(env)


def _all_off_overrides(**extra: str) -> dict[str, str]:
    base = {
        "INTRADAY_ALERT_ACTIVE": "false",
        "FNO_ALERT_ACTIVE": "false",
        "OPTION_CHAIN_ALERT_ACTIVE": "false",
        "SWING_ALERT_ACTIVE": "false",
        "EXPIRY_ALERT_ACTIVE": "false",
        "PREOPEN_ALERT_ACTIVE": "false",
    }
    base.update(extra)
    return base


async def _close_ctx(ctx: ApplicationContext) -> None:
    await ctx.scheduler.shutdown()
    if ctx.expiry_manager is not None:
        await ctx.expiry_manager.stop()
    if ctx.preopen_service is not None:
        await ctx.preopen_service.stop()
    await ctx.stream_manager.stop()
    if ctx._stop_workers is not None:
        await ctx._stop_workers()
    await ctx.upstox_client.close()
    await ctx.database.close()


def _epoch_ms(y: int, m: int, d: int) -> int:
    return int(datetime(y, m, d, 15, 30, tzinfo=IST).timestamp() * 1000)


def _write_bod_gz(path: Path) -> Path:
    records = [
        {
            "segment": "NSE_INDEX",
            "instrument_type": "INDEX",
            "exchange": "NSE",
            "instrument_key": NIFTY_INDEX_KEY,
            "trading_symbol": "Nifty 50",
            "name": "Nifty 50",
        },
        {
            "segment": "NSE_INDEX",
            "instrument_type": "INDEX",
            "exchange": "NSE",
            "instrument_key": "NSE_INDEX|Nifty Bank",
            "trading_symbol": "Nifty Bank",
            "name": "Nifty Bank",
        },
        {
            "segment": "NSE_EQ",
            "instrument_type": "EQ",
            "exchange": "NSE",
            "instrument_key": "NSE_EQ|HDFCBANK",
            "trading_symbol": "HDFCBANK",
            "name": "HDFC Bank Ltd",
            "isin": "INE040A01034",
            "lot_size": 1,
            "tick_size": 5.0,
        },
        {
            "segment": "NSE_FO",
            "instrument_type": "FUT",
            "exchange": "NSE",
            "instrument_key": "NSE_FO|HDFCBANK_FUT",
            "trading_symbol": "HDFCBANK26DECFUT",
            "name": "HDFCBANK",
            "underlying_symbol": "HDFCBANK",
            "underlying_key": "NSE_EQ|HDFCBANK",
            "expiry": _epoch_ms(2026, 12, 31),
            "lot_size": 550,
            "tick_size": 10.0,
        },
        {
            "segment": "NSE_FO",
            "instrument_type": "CE",
            "exchange": "NSE",
            "instrument_key": "NSE_FO|NIFTY_26DEC24000CE",
            "trading_symbol": "NIFTY26DEC24000CE",
            "name": "NIFTY",
            "underlying_symbol": "NIFTY",
            "underlying_key": NIFTY_INDEX_KEY,
            "expiry": _epoch_ms(2026, 12, 31),
            "lot_size": 25,
            "tick_size": 5.0,
        },
    ]
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(gzip.compress(json.dumps(records).encode("utf-8")))
    return path


def _synthetic_daily(key: str, count: int = 210, *, with_oi: bool = False) -> list[Candle]:
    start = datetime(2026, 1, 1, 15, 30, tzinfo=IST)
    return [
        Candle(
            instrument_key=key,
            timestamp=start + timedelta(days=i),
            interval="1d",
            open=100.0 + i * 0.5,
            high=101.0 + i * 0.5,
            low=99.0 + i * 0.5,
            close=100.5 + i * 0.5,
            volume=10_000,
            oi_close=50_000 + i * 100 if with_oi else None,
        )
        for i in range(count)
    ]


def _synthetic_1m(key: str) -> list[Candle]:
    bars: list[Candle] = []
    for d in range(10):
        start = datetime(2026, 12, 7 + d, 9, 15, tzinfo=IST)
        for m in range(5):
            bars.append(
                Candle(key, start + timedelta(minutes=m), "1m", 100.0, 101.0, 99.0, 100.5, 100)
            )
    return bars


def _instant_client(settings: Settings, handler: Any) -> UpstoxRestClient:
    now = 0.0

    async def sleep(delay: float) -> None:
        nonlocal now
        now += delay

    limiter = AsyncRateLimiter(min_interval_seconds=0.001, clock=lambda: now, sleep=sleep)
    return UpstoxRestClient(settings, rate_limiter=limiter, transport=httpx.MockTransport(handler))


# ---------------------------------------------------------------------------
# 1. Settings parsing, backward compatibility, and shared-work truth table
# ---------------------------------------------------------------------------


def test_section_flag_defaults_and_invalid_bool() -> None:
    s = _make_settings()
    assert s.intraday_alert_active is True
    assert s.fno_alert_active is True
    assert s.option_chain_alert_active is True
    assert s.swing_alert_active is True
    assert s.expiry_alert_active is None
    assert s.preopen_alert_active is None
    assert s.expiry_active is False
    assert s.expiry_effective_shadow is False
    assert s.expiry_sends_suggestions is False
    assert s.preopen_active is False

    for bad_key in (
        "INTRADAY_ALERT_ACTIVE",
        "FNO_ALERT_ACTIVE",
        "OPTION_CHAIN_ALERT_ACTIVE",
        "SWING_ALERT_ACTIVE",
        "EXPIRY_ALERT_ACTIVE",
        "PREOPEN_ALERT_ACTIVE",
    ):
        with pytest.raises(ConfigurationError, match=bad_key):
            _make_settings(**{bad_key: "maybe"})


@pytest.mark.parametrize(
    ("new_val", "alerts_enabled", "shadow_mode", "exp_active", "exp_shadow", "exp_sends"),
    [
        # Unset -> legacy OR rule
        ("", "false", "false", False, False, False),
        ("", "false", "true", True, True, False),
        ("", "true", "false", True, False, True),
        ("", "true", "true", True, True, False),
        # Explicit false wins over both legacy keys
        ("false", "true", "true", False, False, False),
        ("false", "true", "false", False, False, False),
        ("false", "false", "true", False, False, False),
        # Explicit true activates; ALERTS_ENABLED=false forces shadow mode
        ("true", "false", "false", True, True, False),
        ("true", "false", "true", True, True, False),
        ("true", "true", "true", True, True, False),
        ("true", "true", "false", True, False, True),
    ],
)
def test_expiry_legacy_and_new_flag_matrix_and_max_loss_requirement(
    new_val: str,
    alerts_enabled: str,
    shadow_mode: str,
    exp_active: bool,
    exp_shadow: bool,
    exp_sends: bool,
) -> None:
    env: dict[str, str] = {
        "EXPIRY_ALERTS_ENABLED": alerts_enabled,
        "EXPIRY_SHADOW_MODE": shadow_mode,
    }
    if new_val:
        env["EXPIRY_ALERT_ACTIVE"] = new_val

    if exp_sends:
        with pytest.raises(ConfigurationError, match="EXPIRY_MAX_LOSS_PER_TRADE_INR"):
            _make_settings(**env)
        env["EXPIRY_MAX_LOSS_PER_TRADE_INR"] = "2000"
        env["EXPIRY_MAX_LOSS_PER_DAY_INR"] = "4000"

    s = _make_settings(**env)
    assert s.expiry_active is exp_active
    assert s.expiry_effective_shadow is exp_shadow
    assert s.expiry_sends_suggestions is exp_sends


def test_preopen_legacy_and_new_flag_precedence() -> None:
    assert _make_settings(PREOPEN_ALERTS_ENABLED="false").preopen_active is False
    assert _make_settings(PREOPEN_ALERTS_ENABLED="true").preopen_active is True
    assert _make_settings(PREOPEN_ALERT_ACTIVE="false", PREOPEN_ALERTS_ENABLED="true").preopen_active is False
    assert _make_settings(PREOPEN_ALERT_ACTIVE="true", PREOPEN_ALERTS_ENABLED="false").preopen_active is True


def test_shared_work_dependency_properties() -> None:
    all_off = _make_settings(**_all_off_overrides())
    assert not all_off.needs_premarket
    assert not all_off.needs_daily_baselines
    assert not all_off.needs_tod_rvol_baselines
    assert not all_off.needs_futures_oi
    assert not all_off.needs_option_contracts
    assert not all_off.needs_all_option_contracts
    assert not all_off.needs_bse_sensex
    assert not all_off.needs_fno_context
    assert not all_off.needs_fno_warmup
    assert not all_off.needs_india_vix
    assert not all_off.needs_ban_list
    assert not all_off.needs_stream
    assert not all_off.needs_full_nse_stream
    assert not all_off.needs_startup_backfill
    assert not all_off.needs_eval_pipeline

    intraday_only = _make_settings(**_all_off_overrides(INTRADAY_ALERT_ACTIVE="true"))
    assert intraday_only.needs_premarket
    assert intraday_only.needs_daily_baselines
    assert intraday_only.needs_tod_rvol_baselines
    assert intraday_only.needs_futures_oi
    assert not intraday_only.needs_option_contracts
    assert not intraday_only.needs_fno_context
    assert not intraday_only.needs_fno_warmup
    assert not intraday_only.needs_india_vix
    assert not intraday_only.needs_bse_sensex
    assert intraday_only.needs_ban_list
    assert intraday_only.needs_stream
    assert intraday_only.needs_startup_backfill

    fno_only = _make_settings(**_all_off_overrides(FNO_ALERT_ACTIVE="true"))
    assert fno_only.needs_daily_baselines
    assert not fno_only.needs_tod_rvol_baselines
    assert fno_only.needs_futures_oi
    assert fno_only.needs_all_option_contracts
    assert fno_only.needs_fno_context
    assert fno_only.needs_fno_warmup
    assert fno_only.needs_india_vix
    assert fno_only.needs_ban_list
    assert fno_only.needs_stream
    assert fno_only.needs_startup_backfill

    oc_only = _make_settings(**_all_off_overrides(OPTION_CHAIN_ALERT_ACTIVE="true"))
    assert oc_only.needs_daily_baselines
    assert not oc_only.needs_tod_rvol_baselines
    assert oc_only.needs_futures_oi
    assert oc_only.needs_all_option_contracts
    assert oc_only.needs_fno_context
    assert oc_only.needs_fno_warmup
    assert oc_only.needs_india_vix
    assert oc_only.needs_ban_list
    assert oc_only.needs_stream
    assert oc_only.needs_startup_backfill
    assert not oc_only.needs_eval_pipeline

    swing_only = _make_settings(**_all_off_overrides(SWING_ALERT_ACTIVE="true"))
    assert swing_only.needs_premarket
    assert not swing_only.needs_daily_baselines
    assert not swing_only.needs_tod_rvol_baselines
    assert not swing_only.needs_futures_oi
    assert not swing_only.needs_option_contracts
    assert not swing_only.needs_fno_context
    assert not swing_only.needs_india_vix
    assert swing_only.needs_ban_list
    assert swing_only.needs_stream
    assert not swing_only.needs_full_nse_stream
    assert not swing_only.needs_startup_backfill

    expiry_only = _make_settings(**_all_off_overrides(EXPIRY_ALERT_ACTIVE="true"))
    assert expiry_only.needs_premarket
    assert expiry_only.needs_daily_baselines
    assert not expiry_only.needs_tod_rvol_baselines
    assert not expiry_only.needs_futures_oi
    assert expiry_only.needs_option_contracts
    assert not expiry_only.needs_all_option_contracts
    assert expiry_only.needs_bse_sensex
    assert not expiry_only.needs_fno_context
    assert not expiry_only.needs_fno_warmup
    assert expiry_only.needs_india_vix
    assert not expiry_only.needs_ban_list
    assert expiry_only.needs_stream
    assert not expiry_only.needs_full_nse_stream
    assert expiry_only.needs_startup_backfill

    preopen_only = _make_settings(**_all_off_overrides(PREOPEN_ALERT_ACTIVE="true"))
    assert preopen_only.needs_premarket
    assert not preopen_only.needs_daily_baselines
    assert not preopen_only.needs_tod_rvol_baselines
    assert not preopen_only.needs_futures_oi
    assert not preopen_only.needs_option_contracts
    assert not preopen_only.needs_bse_sensex
    assert not preopen_only.needs_fno_context
    assert not preopen_only.needs_india_vix
    assert preopen_only.needs_ban_list
    assert not preopen_only.needs_stream
    assert not preopen_only.needs_startup_backfill


# ---------------------------------------------------------------------------
# 2. Premarket shared-work gating & Trap 4 (no unintended option deactivation)
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_premarket_skips_disabled_work_and_protects_unfetched_options(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import upstox.instruments as inst_mod

    async def _no_holidays(req: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"status": "success", "data": []})

    async def _fake_bod(dest: Path, **kwargs: Any) -> Path:
        return _write_bod_gz(dest)

    async def _fake_nifty(url: str, **kwargs: Any) -> list[dict[str, str]]:
        return [{"symbol": "HDFCBANK", "industry": "Banking", "isin": "INE040A01034"}]

    async def _fake_nifty500(url: str, **kwargs: Any) -> list[dict[str, str]]:
        return [{"symbol": "HDFCBANK", "industry": "Banking", "isin": "INE040A01034"}]

    # Case A: Intraday off, F&O + Option Chain on, Expiry off -> skips 1m RVOL & BSE, keeps existing BSE option active!
    db_a = Database(tmp_path / "pm_a.db")
    await db_a.initialize()
    repo_a = ScannerRepository(db_a)
    try:
        # Seed existing unexpired BSE_FO SENSEX option & BSE_INDEX|SENSEX.
        await repo_a.upsert_instruments(
            [
                Instrument(SENSEX_INDEX_KEY, "BSE_INDEX", "INDEX", "BSE", "SENSEX", "BSE SENSEX"),
                Instrument(
                    "BSE_FO|SENSEX_26DEC80000CE", "BSE_FO", "CE", "BSE", "SENSEX80000CE", "SENSEX80000CE",
                    underlying_key=SENSEX_INDEX_KEY, underlying_symbol="SENSEX",
                    expiry_date=date(2026, 12, 31), lot_size=25,
                ),
            ]
        )
        daily_spy = AsyncMock(side_effect=lambda c, k, s, e: _synthetic_daily(k, with_oi=k.endswith("_FUT")))
        rvol_spy = AsyncMock(return_value=[])
        contracts_spy = AsyncMock(return_value=[])
        ban_spy = AsyncMock(return_value=[])
        bse_spy = AsyncMock(side_effect=AssertionError("BSE BOD must not be downloaded when expiry is off"))
        monkeypatch.setattr(inst_mod, "download_bse_bod_file", bse_spy)

        s_a = _make_settings(
            tmp_path / "a",
            INTRADAY_ALERT_ACTIVE="false",
            EXPIRY_ALERT_ACTIVE="false",
            EXPIRY_ALERTS_ENABLED="true",
            EXPIRY_SHADOW_MODE="true",
        )
        async with _instant_client(s_a, _no_holidays) as client:
            res_a = await run_premarket(
                s_a, client, repo_a, AsyncMock(),
                trading_date=_MON, cache_dir=tmp_path / "cache_a",
                bod_downloader=_fake_bod, nifty_fetcher=_fake_nifty, nifty500_fetcher=_fake_nifty500,
                daily_candles_fetcher=daily_spy, intraday_candles_fetcher=rvol_spy,
                option_contracts_fetcher=contracts_spy, ban_list_fetcher=ban_spy,
            )
        assert res_a["market_open"] is True
        assert daily_spy.await_count > 0
        assert rvol_spy.await_count == 0
        assert bse_spy.await_count == 0
        assert ban_spy.await_count == 1
        assert {c.args[1] for c in contracts_spy.call_args_list} == {"NSE_EQ|HDFCBANK", NIFTY_INDEX_KEY}
        # Existing unexpired BSE_FO option must stay active (Trap 4)!
        sensex_opt = await repo_a.get_instrument("BSE_FO|SENSEX_26DEC80000CE")
        assert sensex_opt is not None and sensex_opt.active is True
    finally:
        await db_a.close()

    # Case B: Expiry ONLY -> index-only step 7, no RVOL, no futures OI, no ban list, protects stock NSE_FO options!
    db_b = Database(tmp_path / "pm_b.db")
    await db_b.initialize()
    repo_b = ScannerRepository(db_b)
    try:
        await repo_b.upsert_instruments(
            [
                Instrument(
                    "NSE_FO|HDFCBANK_26DEC1700CE", "NSE_FO", "CE", "NSE", "HDFCBANK1700CE", "HDFCBANK1700CE",
                    underlying_key="NSE_EQ|HDFCBANK", expiry_date=date(2026, 12, 31), lot_size=550,
                ),
            ]
        )
        daily_keys: list[str] = []

        async def _daily_rec(c: Any, k: str, s: Any, e: Any) -> list[Candle]:
            daily_keys.append(k)
            return _synthetic_daily(k)

        rvol_spy_b = AsyncMock(return_value=[])
        contracts_keys_b: list[str] = []

        async def _contracts_rec(c: Any, k: str) -> list[dict[str, Any]]:
            contracts_keys_b.append(k)
            return []

        ban_spy_b = AsyncMock(return_value=[])
        bse_path = tmp_path / "cache_b" / "BSE.json.gz"
        bse_path.parent.mkdir(parents=True, exist_ok=True)
        bse_path.write_bytes(
            gzip.compress(
                json.dumps([
                    {"segment": "BSE_INDEX", "instrument_type": "INDEX", "instrument_key": SENSEX_INDEX_KEY, "trading_symbol": "SENSEX", "name": "BSE SENSEX"}
                ]).encode("utf-8")
            )
        )
        bse_spy_b = AsyncMock(return_value=bse_path)
        monkeypatch.setattr(inst_mod, "download_bse_bod_file", bse_spy_b)

        s_b = _make_settings(tmp_path / "b", **_all_off_overrides(EXPIRY_ALERT_ACTIVE="true"))
        async with _instant_client(s_b, _no_holidays) as client:
            res_b = await run_premarket(
                s_b, client, repo_b, AsyncMock(),
                trading_date=_MON, cache_dir=tmp_path / "cache_b",
                bod_downloader=_fake_bod, nifty_fetcher=_fake_nifty, nifty500_fetcher=_fake_nifty500,
                daily_candles_fetcher=_daily_rec, intraday_candles_fetcher=rvol_spy_b,
                option_contracts_fetcher=_contracts_rec, ban_list_fetcher=ban_spy_b,
            )
        assert res_b["market_open"] is True
        assert rvol_spy_b.await_count == 0
        assert ban_spy_b.await_count == 0
        assert res_b["ban_list_skipped"] is True
        assert "NSE_FO|HDFCBANK_FUT" not in daily_keys  # step 6 skipped
        assert contracts_keys_b == [NIFTY_INDEX_KEY]  # index-only step 7
        assert bse_spy_b.await_count == 1
        # Stock option contract was NOT fetched -> MUST NOT be deactivated!
        stock_opt = await repo_b.get_instrument("NSE_FO|HDFCBANK_26DEC1700CE")
        assert stock_opt is not None and stock_opt.active is True
    finally:
        await db_b.close()

    # Case C: All off -> skips premarket entirely without writing job_runs or calling REST.
    db_c = Database(tmp_path / "pm_c.db")
    await db_c.initialize()
    repo_c = ScannerRepository(db_c)
    try:
        s_c = _make_settings(tmp_path / "c", **_all_off_overrides())
        rest_spy = AsyncMock(side_effect=AssertionError("Must not hit REST when all sections off"))
        async with _instant_client(s_c, rest_spy) as client:
            res_c = await run_premarket(s_c, client, repo_c, AsyncMock(), trading_date=_MON)
        assert res_c["skipped_reason"] == "all_sections_disabled"
        assert await repo_c.get_job_status(f"premarket:{_MON.isoformat()}") is None
    finally:
        await db_c.close()


# ---------------------------------------------------------------------------
# 3. Per-flag spy tests (each disabled section skips its work, others run)
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_intraday_off_skips_scanner_and_digest_but_keeps_trade_advisories_and_others(
    tmp_path: Path,
) -> None:
    """Trap 1 + Trap 7: open swing trade still gets advisory with intraday off; OR still builds."""
    settings = _make_settings(tmp_path, INTRADAY_ALERT_ACTIVE="false")
    ctx = await build_application(settings)
    try:
        registered = set(ctx.scheduler.get_registered_job_ids())
        assert "TOP_OPPORTUNITIES_DIGEST" not in registered
        assert "START_FNO_POLLING" in registered
        assert "FNO_CONTRACT_WARMUP" in registered
        assert "SWING_GAP_INVALIDATION" in registered
        assert "SWING_EOD_SCAN" in registered

        now_dt = datetime(2026, 12, 21, 9, 40, tzinfo=IST)
        ctx.scheduler._clock = lambda: now_dt
        ctx.telegram_bot._clock = lambda: now_dt

        # Spy on intraday scanner, F&O handler, and outbound alerts.
        intraday_spy = AsyncMock(return_value=None)
        ctx.intraday_scanner.evaluate_completed_candle = intraday_spy  # type: ignore[method-assign]
        fno_spy = AsyncMock(return_value=None)
        ctx.scheduler._fno_candle_handler = fno_spy
        sent_msgs: list[str] = []

        async def _capture(**kwargs: Any) -> None:
            sent_msgs.append(str(kwargs["text"]))

        ctx.telegram_bot._app = SimpleNamespace(bot=SimpleNamespace(send_message=_capture))  # type: ignore[assignment]

        # Seed open SWING trade with stop_loss = 98.0.
        eq = Instrument("NSE_EQ|SWINGCO", "NSE_EQ", "EQ", "NSE", "SWINGCO", "SWINGCO", tick_size=0.05)
        await ctx.repository.upsert_instruments([eq])
        await ctx.repository.create_active_trade(
            ActiveTrade(
                id="trd-swing-1",
                signal_id=None,
                section=Section.SWING,
                symbol="SWINGCO",
                instrument_key=eq.instrument_key,
                direction=Direction.BULLISH,
                product="CNC",
                entry_price=100.0,
                quantity=10,
                stop_loss=98.0,
                target_1=104.0,
                status=TradeStatus.OPEN,
            )
        )

        # Build opening range (Trap 7: must still work with intraday off!).
        ctx.aggregator.process_tick(Tick(eq.instrument_key, datetime(2026, 12, 21, 9, 15, tzinfo=IST), 100.0, vtt=100))
        ctx.aggregator.process_tick(Tick(eq.instrument_key, datetime(2026, 12, 21, 9, 29, tzinfo=IST), 101.0, vtt=200))
        ctx.aggregator.process_tick(Tick(eq.instrument_key, datetime(2026, 12, 21, 9, 30, tzinfo=IST), 100.5, vtt=300))
        assert ctx.aggregator.get_opening_range(eq.instrument_key) is not None

        # Push price below stop_loss=98.0 -> advisory must fire!
        ctx.aggregator.process_tick(Tick(eq.instrument_key, datetime(2026, 12, 21, 9, 39, tzinfo=IST), 97.0, vtt=400))

        # Outside intraday window (alert_time=09:30 < 09:31): advisory must NOT fire (same window as today).
        bar_early = Candle(eq.instrument_key, datetime(2026, 12, 21, 9, 29, tzinfo=IST), "1m", 98.0, 98.0, 97.0, 97.0, 100)
        await ctx.scheduler.on_completed_candle(bar_early)
        assert ctx.drain_pipeline is not None
        await ctx.drain_pipeline()
        assert sent_msgs == []
        assert fno_spy.await_count == 1  # F&O still runs inside 09:20-15:00!

        # Inside intraday window (alert_time=09:40): advisory fires, intraday scanner never called!
        bar_ok = Candle(eq.instrument_key, datetime(2026, 12, 21, 9, 39, tzinfo=IST), "1m", 98.0, 98.0, 97.0, 97.0, 100)
        await ctx.scheduler.on_completed_candle(bar_ok)
        await ctx.drain_pipeline()
        assert intraday_spy.await_count == 0
        assert fno_spy.await_count == 2
        assert any("EXIT_NOW" in m and "SWINGCO" in m for m in sent_msgs)

        # Calling _run_top_opportunities directly records NO job_runs row (Trap 5).
        assert await ctx.scheduler._run_top_opportunities() is None
        assert await ctx.repository.get_job_status(f"TOP_OPPORTUNITIES_DIGEST:{_MON.isoformat()}:0940") is None
    finally:
        await _close_ctx(ctx)


@pytest.mark.asyncio
async def test_fno_off_skips_priority_path_while_option_chain_sweep_runs(tmp_path: Path) -> None:
    settings = _make_settings(tmp_path, FNO_ALERT_ACTIVE="false", OPTION_CHAIN_ALERT_ACTIVE="true")
    ctx = await build_application(settings)
    try:
        assert ctx.scheduler._fno_candle_handler is None
        assert "START_FNO_POLLING" in ctx.scheduler.get_registered_job_ids()
        assert "FNO_CONTRACT_WARMUP" in ctx.scheduler.get_registered_job_ids()

        inst = Instrument("NSE_EQ|RELIANCE", "NSE_EQ", "EQ", "NSE", "RELIANCE", "RELIANCE", lot_size=250)
        now_dt = datetime(2026, 12, 21, 9, 35, tzinfo=IST)
        ctx.fno_scanner._clock = lambda: now_dt
        ctx.scheduler._clock = lambda: now_dt

        # Direct scanner calls are guarded when FNO_ALERT_ACTIVE=false.
        assert ctx.fno_scanner.try_register_breakout_trigger(
            inst, direction="BULLISH", candle_closed_at=now_dt, now_ist_dt=now_dt
        ) is None
        dummy_trig = {
            "trading_day": _MON,
            "first_triggered_at": now_dt,
            "triggered_at": now_dt,
            "candle_closed_at": now_dt,
            "direction": "BULLISH",
        }
        assert await ctx.fno_scanner.evaluate_priority_trigger(inst, dummy_trig) is None

        # Dispatching a candle never pushes onto fno_priority_queue or starts worker.
        bar = Candle(inst.instrument_key, datetime(2026, 12, 21, 9, 34, tzinfo=IST), "1m", 100, 102, 99, 101, 100)
        await ctx.scheduler.on_completed_candle(bar)
        assert ctx.fno_priority_queue is not None and ctx.fno_priority_queue.empty()
        assert ctx.get_pipeline_stats is not None
        assert ctx.get_pipeline_stats()["fno_priority_max_depth"] == 0

        # Meanwhile option_chain sweep (poll_all) IS still active and executes!
        chain_spy = AsyncMock(return_value=[])
        ctx.fno_scanner._chain_fetcher = chain_spy
        ctx.fno_scanner._contracts_cache_day = _MON
        ctx.fno_scanner._contracts_cache[inst.instrument_key] = [
            {"instrument_key": "NSE_FO|RC", "expiry": "2026-12-31", "instrument_type": "CE", "lot_size": 250}
        ]
        ctx.fno_scanner._market_context_provider = lambda _u: {"spot": 2500.0}
        await ctx.fno_scanner.poll_all([inst], banned_symbols=frozenset(), fno_enabled=True)
        assert chain_spy.await_count == 1
    finally:
        await _close_ctx(ctx)


@pytest.mark.asyncio
async def test_option_chain_off_skips_sweep_while_fno_priority_and_others_run(tmp_path: Path) -> None:
    settings = _make_settings(tmp_path, OPTION_CHAIN_ALERT_ACTIVE="false", FNO_ALERT_ACTIVE="true")
    ctx = await build_application(settings)
    try:
        assert "START_FNO_POLLING" not in ctx.scheduler.get_registered_job_ids()
        assert "FNO_CONTRACT_WARMUP" in ctx.scheduler.get_registered_job_ids()
        assert ctx.scheduler._fno_poll_job is None
        assert ctx.scheduler._fno_candle_handler is not None

        ctx.scheduler._clock = lambda: datetime(2026, 12, 21, 9, 25, tzinfo=IST)
        # Calling _run_start_fno_polling directly returns None without creating task or job_runs row.
        assert await ctx.scheduler._run_start_fno_polling() is None
        assert ctx.scheduler._fno_poll_task is None
        assert await ctx.repository.get_job_status(f"START_FNO_POLLING:{_MON.isoformat()}") is None

        # Direct poll_all returns [] with zero chain REST calls.
        chain_spy = AsyncMock(side_effect=AssertionError("poll_all must not fetch option chain when disabled"))
        ctx.fno_scanner._chain_fetcher = chain_spy
        inst = Instrument("NSE_EQ|TCS", "NSE_EQ", "EQ", "NSE", "TCS", "TCS", lot_size=175)
        assert await ctx.fno_scanner.poll_all([inst]) == []
        assert chain_spy.await_count == 0

        # _fno_polling_loop exits immediately if called directly.
        await ctx.scheduler._fno_polling_loop()

        # FNO breakout path still works.
        now_dt = datetime(2026, 12, 21, 9, 35, tzinfo=IST)
        ctx.fno_scanner._clock = lambda: now_dt
        trig = ctx.fno_scanner.try_register_breakout_trigger(
            inst, direction="BULLISH", candle_closed_at=now_dt, now_ist_dt=now_dt
        )
        assert trig is not None
    finally:
        await _close_ctx(ctx)


@pytest.mark.asyncio
async def test_swing_off_skips_gap_and_eod_and_does_not_record_completed(tmp_path: Path) -> None:
    settings = _make_settings(tmp_path, SWING_ALERT_ACTIVE="false")
    ctx = await build_application(settings)
    try:
        registered = set(ctx.scheduler.get_registered_job_ids())
        assert "SWING_GAP_INVALIDATION" not in registered
        assert "SWING_EOD_SCAN" not in registered
        assert "TOP_OPPORTUNITIES_DIGEST" in registered
        assert "START_FNO_POLLING" in registered

        gap_spy = AsyncMock(side_effect=AssertionError("validate_morning_gap must not run"))
        scan_spy = AsyncMock(side_effect=AssertionError("scan_all must not run"))
        ctx.swing_scanner.validate_morning_gap = gap_spy  # type: ignore[method-assign]
        ctx.swing_scanner.scan_all = scan_spy  # type: ignore[method-assign]

        ctx.scheduler._clock = lambda: datetime(2026, 12, 21, 9, 25, tzinfo=IST)
        assert await ctx.scheduler._run_swing_gap_invalidation() is None
        assert await ctx.repository.get_job_status(f"SWING_GAP_INVALIDATION:{_MON.isoformat()}") is None

        ctx.scheduler._clock = lambda: datetime(2026, 12, 21, 15, 45, tzinfo=IST)
        assert await ctx.scheduler._run_swing_eod_scan() is None
        assert await ctx.repository.get_job_status(f"SWING_EOD_SCAN:{_MON.isoformat()}") is None
        assert gap_spy.await_count == 0
        assert scan_spy.await_count == 0
    finally:
        await _close_ctx(ctx)


@pytest.mark.asyncio
async def test_preopen_off_wins_over_legacy_key(tmp_path: Path) -> None:
    settings = _make_settings(tmp_path, PREOPEN_ALERT_ACTIVE="false", PREOPEN_ALERTS_ENABLED="true")
    ctx = await build_application(settings)
    try:
        assert ctx.preopen_service is None
        # Direct PreopenService.start() is also a no-op.
        svc = PreopenService(settings, ctx.upstox_client, cache_dir=tmp_path / "cache")
        svc.start()
        assert svc._task is None
        await svc.stop()
    finally:
        await _close_ctx(ctx)


@pytest.mark.asyncio
async def test_expiry_only_lazy_vix_works_without_fno_context(tmp_path: Path) -> None:
    settings = _make_settings(
        tmp_path,
        **_all_off_overrides(EXPIRY_ALERT_ACTIVE="true"),
    )
    ctx = await build_application(settings)
    try:
        await ctx.repository.upsert_instruments(
            [Instrument("NSE_INDEX|India VIX", "NSE_INDEX", "INDEX", "NSE", "INDIAVIX", "India VIX")]
        )
        ctx.fno_scanner._clock = lambda: datetime(2026, 12, 21, 10, 0, tzinfo=IST)
        ctx.upstox_client._transport = httpx.MockTransport(
            lambda _req: httpx.Response(
                200,
                json={
                    "status": "success",
                    "data": {"NSE_INDEX:India VIX": {"last_price": 13.75, "instrument_token": "NSE_INDEX|India VIX"}},
                },
            )
        )
        assert ctx.expiry_manager is not None and ctx.expiry_manager._india_vix_provider is not None
        vix = await ctx.expiry_manager._india_vix_provider()
        assert vix == pytest.approx(13.75)
        assert ctx.fno_scanner.last_warmup_summary is None
    finally:
        await _close_ctx(ctx)


# ---------------------------------------------------------------------------
# 4. Trap 3: Open expiry position monitored when EXPIRY_ALERT_ACTIVE=false
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_open_expiry_position_monitored_when_expiry_off_with_warning(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    day = date(2026, 12, 22)
    now_dt = datetime(2026, 12, 22, 11, 0, tzinfo=IST)
    db = Database(tmp_path / "exp_open.db")
    await db.initialize()
    try:
        settings = _make_settings(
            EXPIRY_ALERT_ACTIVE="false",
            EXPIRY_ALERTS_ENABLED="true",
            EXPIRY_SHADOW_MODE="false",
            EXPIRY_MAX_LOSS_PER_TRADE_INR="5000",
            EXPIRY_MAX_LOSS_PER_DAY_INR="10000",
        )
        main_repo = ScannerRepository(db)
        exp_repo = ExpiryRepository(db)
        agg = CandleAggregator()
        leg_key = "NSE_FO|N24000CE"
        await main_repo.upsert_instruments(
            [
                Instrument(
                    leg_key, "NSE_FO", "CE", "NSE", "NIFTY24000CE", "NIFTY24000CE",
                    underlying_key=NIFTY_INDEX_KEY, underlying_symbol="NIFTY", expiry_date=day, lot_size=25,
                )
            ]
        )
        await exp_repo.create_position(
            ExpiryPosition(
                id="xpos-1",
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
                opened_at=now_dt - timedelta(minutes=10),
                legs=(
                    ExpiryPositionLeg(
                        id="xleg-1", position_id="xpos-1", leg_number=1, instrument_key=leg_key,
                        trading_symbol="NIFTY24000CE", exchange="NSE", option_type="CE", side="BUY",
                        strike_price=24000.0, expiry_date=day, lot_size=25, planned_lots=1, taken_lots=1,
                        entry_price=100.0, stop_price=70.0, min_target_price=102.0, target_price=160.0,
                    ),
                ),
            ),
            now_dt=now_dt - timedelta(minutes=10),
        )
        agg.process_tick(
            Tick(leg_key, now_dt - timedelta(seconds=2), 110.0, bid_price=109.5, ask_price=110.5, received_at=now_dt - timedelta(seconds=2))
        )
        rec_spy = AsyncMock(return_value=True)
        status_spy = AsyncMock(return_value=True)
        chain_spy = AsyncMock(return_value=[])
        stream_spy = SimpleNamespace(subscribe_active_trade_instruments=AsyncMock())

        mgr = ExpiryManager(
            settings, exp_repo, main_repo, agg,
            stream_manager=stream_spy,
            option_chain_fetcher=chain_spy,
            send_recommendation=rec_spy,
            send_status=status_spy,
            clock=lambda: now_dt,
        )
        with caplog.at_level(logging.WARNING):
            res = await mgr.tick_once()

        assert res["active"] is True
        assert res["monitor_only"] is True
        assert res["recommendations"] == []
        assert res["statuses_sent"] == 1
        assert rec_spy.await_count == 0
        assert status_spy.await_count == 1
        assert any("monitor" in r.message.lower() and "disabled" in r.message.lower() for r in caplog.records)
        # Ensure recommendations table stayed empty (no new scan generated).
        assert await exp_repo.list_recommendations(day) == []
    finally:
        await db.close()


# ---------------------------------------------------------------------------
# 5. Trap 6 + Trap 8: Recovery report, readiness check, and /status output
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_recovery_marks_disabled_sections_not_failed(tmp_path: Path) -> None:
    settings = _make_settings(tmp_path, **_all_off_overrides())
    ctx = await build_application(settings)
    try:
        ctx.scheduler._clock = lambda: datetime(2026, 12, 21, 11, 0, tzinfo=IST)
        sent: list[str] = []

        async def _capture(**kwargs: Any) -> None:
            sent.append(str(kwargs["text"]))

        ctx.telegram_bot._app = SimpleNamespace(bot=SimpleNamespace(send_message=_capture))  # type: ignore[assignment]
        backfill_spy = AsyncMock(side_effect=AssertionError("backfill must not run when disabled"))

        report = await run_startup_recovery(
            settings=settings,
            repository=ctx.repository,
            scheduler=ctx.scheduler,
            telegram_bot=ctx.telegram_bot,
            restore_state_fn=AsyncMock(return_value={"sent_alerts": 0, "muted_symbols": 0, "mute_all": False, "loss_locked": False, "open_trade_keys": 0, "ban_status": "DISABLED"}),
            backfill_fn=backfill_spy,
            clock=lambda: datetime(2026, 12, 21, 11, 0, tzinfo=IST),
            holiday_checker=AsyncMock(return_value=False),
        )
        assert backfill_spy.await_count == 0
        assert report["not_recovered"] == []
        for job_name in (
            "PREMARKET_INGESTION",
            "START_WEBSOCKET_STREAM",
            "INTRADAY_BACKFILL",
            "START_FNO_POLLING",
            "SWING_GAP_INVALIDATION",
            "SWING_EOD_SCAN",
        ):
            assert job_name in report["disabled"]
        assert "Disabled:" in report["message"]
        assert "Not recovered: none" in report["message"]
    finally:
        await _close_ctx(ctx)


@pytest.mark.asyncio
async def test_readiness_and_status_show_on_off_with_no_false_issues(tmp_path: Path) -> None:
    settings = _make_settings(
        tmp_path,
        **_all_off_overrides(EXPIRY_ALERT_ACTIVE="true"),
    )
    ctx = await build_application(settings)
    try:
        sent: list[str] = []

        async def _capture(**kwargs: Any) -> None:
            sent.append(str(kwargs["text"]))

        ctx.telegram_bot._app = SimpleNamespace(bot=SimpleNamespace(send_message=_capture))  # type: ignore[assignment]
        ctx.scheduler._clock = lambda: datetime(2026, 12, 21, 9, 12, tzinfo=IST)

        # Readiness with all off (except expiry shadow on non-expiry day):
        # no ban list issue, no stream issue!
        readiness = await ctx.scheduler._run_readiness_check()
        msg = readiness["message"]
        assert "F&O Ban List: disabled" in msg
        assert "Stream Connected: disabled" in msg
        assert "EXPIRY=ON (shadow)" in msg
        assert "INTRADAY=OFF" in msg
        assert "FNO=OFF" in msg
        assert "OPTION_CHAIN=OFF" in msg
        assert "SWING=OFF" in msg
        assert "PREOPEN=OFF" in msg
        assert "ban list unavailable" not in msg.lower()
        assert "not connected" not in msg.lower()

        # All-off readiness has zero issues at all!
        all_off_msg = format_readiness_message(
            trading_day=_MON,
            token_days_left=30,
            token_expired=False,
            premarket_status="DISABLED",
            ban_status={"status": "DISABLED", "fetched_ok": False, "count": 0},
            baseline_count=0,
            stream_connected=False,
            premarket_needed=False,
            ban_list_needed=False,
            baselines_needed=False,
            stream_needed=False,
            sections={
                "intraday": False, "fno": False, "option_chain": False,
                "swing": False, "expiry": False, "preopen": False,
            },
        )
        assert "Status: OK" in all_off_msg
        assert "ISSUES:" not in all_off_msg

        # /status command shows sections ON/OFF and disabled ban list/stream.
        all_off_settings = _make_settings(tmp_path / "all_off", **_all_off_overrides())
        ctx_off = await build_application(all_off_settings)
        try:
            upd = SimpleNamespace(
                effective_chat=SimpleNamespace(id=_CHAT_ID),
                effective_message=SimpleNamespace(reply_text=AsyncMock()),
            )
            await ctx_off.telegram_bot._cmd_status(upd, SimpleNamespace(args=[]))
            status_text = upd.effective_message.reply_text.call_args.kwargs["text"]
            assert "Feed Connected: disabled" in status_text
            assert "F&amp;O Ban List: disabled" in status_text
            assert "INTRADAY=OFF, FNO=OFF, OPTION_CHAIN=OFF, SWING=OFF, EXPIRY=OFF, PREOPEN=OFF" in status_text
        finally:
            await _close_ctx(ctx_off)
    finally:
        await _close_ctx(ctx)


# ---------------------------------------------------------------------------
# 6. Trap 9 + Trap 2: All sections off starts, notifies, keeps housekeeping, stops cleanly
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_all_sections_off_lifecycle_and_housekeeping_jobs(tmp_path: Path) -> None:
    settings = _make_settings(tmp_path, **_all_off_overrides())
    ctx = await build_application(settings)
    notices: list[str] = []
    shutdown_event = asyncio.Event()

    # Keep only the 5 always-on housekeeping jobs.
    assert set(ctx.scheduler.get_registered_job_ids()) == {
        "READINESS_CHECK",
        "MIS_SQUAREOFF_REMINDER",
        "DAILY_SIGNAL_GRADING_AND_REPORT",
        "DAILY_DATABASE_BACKUP",
        "FINAL_DATABASE_CHECKPOINT",
    }
    assert ctx.preopen_service is None

    # Mock Telegram polling & outbound delivery so run_application executes end-to-end offline.
    ctx.telegram_bot.start = AsyncMock()  # type: ignore[method-assign]
    ctx.telegram_bot.stop = AsyncMock()  # type: ignore[method-assign]
    ctx.telegram_bot.send_notification = AsyncMock(side_effect=lambda m: notices.append(str(m)))  # type: ignore[method-assign]
    ctx.scheduler._clock = lambda: datetime(2026, 12, 21, 10, 0, tzinfo=IST)

    # Seed an open trade and verify /positions and /close_trade still work.
    await ctx.repository.create_active_trade(
        ActiveTrade(
            id="trd-old-1", signal_id=None, section=Section.INTRADAY, symbol="INFY",
            instrument_key="NSE_EQ|INFY", direction=Direction.BULLISH, product="MIS",
            entry_price=1000.0, quantity=10, status=TradeStatus.OPEN,
        )
    )
    pos_upd = SimpleNamespace(
        effective_chat=SimpleNamespace(id=_CHAT_ID),
        effective_message=SimpleNamespace(reply_text=AsyncMock()),
    )
    await ctx.telegram_bot._cmd_positions(pos_upd, SimpleNamespace(args=[]))
    assert "INFY" in pos_upd.effective_message.reply_text.call_args.kwargs["text"]

    close_upd = SimpleNamespace(
        effective_chat=SimpleNamespace(id=_CHAT_ID),
        effective_message=SimpleNamespace(reply_text=AsyncMock()),
    )
    await ctx.telegram_bot._cmd_close_trade(close_upd, SimpleNamespace(args=["trd-old-1", "1010"]))
    closed = await ctx.repository.get_trade_by_id("trd-old-1")
    assert closed is not None and closed.status == TradeStatus.CLOSED

    async def _builder(_cfg: Settings) -> ApplicationContext:
        return ctx

    async def _stop_soon() -> None:
        await asyncio.sleep(0.05)
        shutdown_event.set()

    stopper = asyncio.create_task(_stop_soon())
    await asyncio.wait_for(
        run_application(settings, shutdown_event=shutdown_event, context_builder=_builder),
        timeout=10.0,
    )
    await stopper

    assert any("Startup recovery" in n for n in notices)
    assert any("shutting down gracefully" in n for n in notices)
    assert ctx.expiry_manager is not None and ctx.expiry_manager._task is None

    # Reopen DB after clean shutdown to verify no disabled jobs were recorded in job_runs.
    check_db = Database(settings.database_path)
    await check_db.initialize()
    check_repo = ScannerRepository(check_db)
    try:
        assert await check_repo.get_job_status(f"PREMARKET_INGESTION:{_MON.isoformat()}") is None
        assert await check_repo.get_job_status(f"START_WEBSOCKET_STREAM:{_MON.isoformat()}") is None
        assert await check_repo.get_job_status(f"START_FNO_POLLING:{_MON.isoformat()}") is None
        assert await check_repo.get_job_status(f"SWING_EOD_SCAN:{_MON.isoformat()}") is None
    finally:
        await check_db.close()
        root = logging.getLogger()
        for handler in list(root.handlers):
            if getattr(handler, "_market_scanner_file_handler", False):
                root.removeHandler(handler)
                handler.close()


@pytest.mark.asyncio
async def test_run_application_starts_expiry_monitor_only_when_open_position_exists(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    day = date(2026, 12, 22)
    now_dt = datetime(2026, 12, 22, 10, 0, tzinfo=IST)
    settings = _make_settings(tmp_path, **_all_off_overrides())
    ctx = await build_application(settings)
    exp_repo = ExpiryRepository(ctx.database)
    await exp_repo.create_position(
        ExpiryPosition(
            id="xpos-life",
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
                    id="xleg-life", position_id="xpos-life", leg_number=1, instrument_key="NSE_FO|N24000CE",
                    trading_symbol="NIFTY24000CE", exchange="NSE", option_type="CE", side="BUY",
                    strike_price=24000.0, expiry_date=day, lot_size=25, planned_lots=1, taken_lots=1,
                    entry_price=100.0, stop_price=70.0, min_target_price=102.0, target_price=160.0,
                ),
            ),
        ),
        now_dt=now_dt,
    )
    ctx.telegram_bot.start = AsyncMock()  # type: ignore[method-assign]
    ctx.telegram_bot.stop = AsyncMock()  # type: ignore[method-assign]
    ctx.telegram_bot.send_notification = AsyncMock()  # type: ignore[method-assign]
    ctx.scheduler._clock = lambda: now_dt
    assert ctx.expiry_manager is not None
    start_calls: list[bool] = []
    ctx.expiry_manager.start = lambda *, monitor_only=False: start_calls.append(monitor_only)  # type: ignore[method-assign]

    shutdown_event = asyncio.Event()

    async def _builder(_cfg: Settings) -> ApplicationContext:
        return ctx

    async def _stop_soon() -> None:
        await asyncio.sleep(0.05)
        shutdown_event.set()

    try:
        stopper = asyncio.create_task(_stop_soon())
        with caplog.at_level(logging.WARNING):
            await asyncio.wait_for(
                run_application(settings, shutdown_event=shutdown_event, context_builder=_builder),
                timeout=10.0,
            )
        await stopper
        assert start_calls == [True]
        # configure_logging replaces root handlers (including caplog), so inspect the log file directly.
        assert "monitor-only mode" in settings.log_path.read_text(encoding="utf-8")
    finally:
        root = logging.getLogger()
        for handler in list(root.handlers):
            if getattr(handler, "_market_scanner_file_handler", False):
                root.removeHandler(handler)
                handler.close()
