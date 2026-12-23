"""Production-readiness tests: safety, memory benchmark, SQLite/API resilience, and E2E flow."""

from __future__ import annotations

import ast
import ctypes
import json
import sys
import tracemalloc
from datetime import date, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import httpx
import pytest

from alerts.formatter import format_intraday_alert
from alerts.telegram_bot import ScannerTelegramBot
from common.clock import IST
from common.errors import DataValidationError, UpstoxAPIError
from common.models import Candle, Direction, GradedOutcome, Instrument, Section, SignalStatus, Tick
from common.rate_limiter import AsyncRateLimiter
from config import PROJECT_ROOT, load_settings
from data.aggregator import CandleAggregator
from jobs.grading import SignalGrader
from jobs.premarket import fetch_nse_fno_ban_list
from risk.portfolio import PortfolioRiskManager
from scanners.intraday import IntradayScanner
from storage.db import Database
from storage.repositories import ScannerRepository
from tools.check_memory import format_memory_report, inspect_memory
from upstox.rest_client import UpstoxRestClient


def _get_process_rss_mb() -> float | None:
    """Read current process RSS in MB without requiring psutil."""
    proc_status = Path("/proc/self/status")
    if proc_status.is_file():
        for line in proc_status.read_text(encoding="utf-8").splitlines():
            if line.startswith("VmRSS:"):
                return int(line.split()[1]) / 1024.0
    if sys.platform == "win32":
        class _PROCESS_MEMORY_COUNTERS(ctypes.Structure):
            _fields_ = [
                ("cb", ctypes.c_ulong),
                ("PageFaultCount", ctypes.c_ulong),
                ("PeakWorkingSetSize", ctypes.c_size_t),
                ("WorkingSetSize", ctypes.c_size_t),
                ("QuotaPeakPagedPoolUsage", ctypes.c_size_t),
                ("QuotaPagedPoolUsage", ctypes.c_size_t),
                ("QuotaPeakNonPagedPoolUsage", ctypes.c_size_t),
                ("QuotaNonPagedPoolUsage", ctypes.c_size_t),
                ("PagefileUsage", ctypes.c_size_t),
                ("PeakPagefileUsage", ctypes.c_size_t),
            ]

        counters = _PROCESS_MEMORY_COUNTERS()
        counters.cb = ctypes.sizeof(counters)
        kernel32 = ctypes.windll.kernel32
        psapi = ctypes.windll.psapi
        kernel32.GetCurrentProcess.restype = ctypes.c_void_p
        psapi.GetProcessMemoryInfo.argtypes = [ctypes.c_void_p, ctypes.POINTER(_PROCESS_MEMORY_COUNTERS), ctypes.c_ulong]
        psapi.GetProcessMemoryInfo.restype = ctypes.c_bool
        handle = kernel32.GetCurrentProcess()
        if psapi.GetProcessMemoryInfo(handle, ctypes.byref(counters), counters.cb):
            return counters.WorkingSetSize / (1024.0 * 1024.0)
    return None


def _production_py_files() -> list[Path]:
    excluded_dirs = {".venv", "tests", "__pycache__", ".pytest_cache", ".git"}
    files: list[Path] = []
    for path in PROJECT_ROOT.rglob("*.py"):
        if any(part in excluded_dirs for part in path.parts):
            continue
        files.append(path)
    return files


def test_no_forbidden_imports_dependencies_or_order_execution() -> None:
    forbidden_modules = {
        "kiteconnect",
        "playwright",
        "selenium",
        "pyotp",
        "celery",
        "redis",
        "psycopg",
        "psycopg2",
        "asyncpg",
        "sqlalchemy",
        "pydantic",
        "flask",
        "fastapi",
        "django",
        "psutil",
    }
    forbidden_order_calls = {"place_order", "modify_order", "cancel_order", "create_gtt", "place_gtt"}

    for py_file in _production_py_files():
        source = py_file.read_text(encoding="utf-8")
        tree = ast.parse(source, filename=str(py_file))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    top = alias.name.split(".")[0].lower()
                    assert top not in forbidden_modules, f"Forbidden import {alias.name} in {py_file}"
            elif isinstance(node, ast.ImportFrom) and node.module:
                top = node.module.split(".")[0].lower()
                assert top not in forbidden_modules, f"Forbidden import {node.module} in {py_file}"
            elif isinstance(node, ast.Call):
                if isinstance(node.func, ast.Attribute):
                    assert node.func.attr not in forbidden_order_calls, (
                        f"Forbidden order call {node.func.attr} in {py_file}"
                    )
                elif isinstance(node.func, ast.Name):
                    assert node.func.id not in forbidden_order_calls, (
                        f"Forbidden order call {node.func.id} in {py_file}"
                    )

    reqs = (PROJECT_ROOT / "requirements.txt").read_text(encoding="utf-8").lower()
    for banned in ("flask", "fastapi", "django", "redis", "celery", "psycopg", "asyncpg", "sqlalchemy", "pydantic", "playwright", "selenium", "pyotp", "kiteconnect", "psutil"):
        assert banned not in reqs, f"Forbidden dependency {banned} in requirements.txt"


def test_check_memory_tool_parses_proc_files(tmp_path: Path) -> None:
    proc_root = tmp_path / "proc"
    (proc_root / "self").mkdir(parents=True)
    (proc_root / "4242").mkdir(parents=True)
    (proc_root / "self" / "status").write_text(
        "Name:\tpython3\nPid:\t1234\nVmSize:\t  512000 kB\nVmRSS:\t  102400 kB\n",
        encoding="utf-8",
    )
    (proc_root / "4242" / "status").write_text(
        "Name:\tpython3\nPid:\t4242\nVmSize:\t  600000 kB\nVmRSS:\t  409600 kB\n",
        encoding="utf-8",
    )
    (proc_root / "meminfo").write_text(
        "MemAvailable:\t  409600 kB\nSwapTotal:\t 2097152 kB\nSwapFree:\t 1900000 kB\n",
        encoding="utf-8",
    )

    self_report = inspect_memory(proc_root=proc_root, budget_mb=350.0)
    assert self_report["pid"] == 1234
    assert self_report["rss_mb"] == pytest.approx(100.0)
    assert self_report["vms_mb"] == pytest.approx(500.0)
    assert self_report["system_available_mb"] == pytest.approx(400.0)
    assert self_report["swap_used_mb"] == pytest.approx((2097152 - 1900000) / 1024.0)
    assert self_report["within_budget"] is True
    assert "OK (within budget)" in format_memory_report(self_report)

    pid_report = inspect_memory(4242, proc_root=proc_root, budget_mb=350.0)
    assert pid_report["pid"] == 4242
    assert pid_report["rss_mb"] == pytest.approx(400.0)
    assert pid_report["within_budget"] is False
    assert "WARNING" in format_memory_report(pid_report)


def test_memory_benchmark_max_universe_stays_under_budget() -> None:
    universe_cfg = json.loads((PROJECT_ROOT / "settings" / "universe.json").read_text(encoding="utf-8"))
    max_subs = int(universe_cfg["streaming"]["max_stream_subscriptions"])
    keys = [f"NSE_EQ|BENCH_{i:04d}" for i in range(max_subs)]

    agg = CandleAggregator(max_1m_bars=120, max_15m_bars=40)
    base_ts = datetime(2026, 12, 21, 9, 15, 0, tzinfo=IST)

    tracemalloc.start()
    rss_before = _get_process_rss_mb()

    # Simulate 20 minutes of ticks across all 2,000 instruments (40,000 ticks -> closes 09:15-09:30 15m bar).
    for minute in range(20):
        ts = base_ts + timedelta(minutes=minute)
        for idx, key in enumerate(keys):
            price = 100.0 + (idx % 50) + minute * 0.1
            agg.process_tick(
                Tick(
                    instrument_key=key,
                    timestamp=ts,
                    ltp=price,
                    atp=price - 0.05,
                    vtt=1000 + minute * 100,
                )
            )

    current_alloc, peak_alloc = tracemalloc.get_traced_memory()
    tracemalloc.stop()
    rss_after = _get_process_rss_mb()

    # Verify bounded state and 15m candle emission for every instrument.
    assert len(agg._states) == max_subs
    assert agg.get_latest_15m(keys[0]) is not None
    assert peak_alloc / (1024.0 * 1024.0) < 120.0
    if rss_after is not None:
        print(f"\n[MEMORY BENCHMARK] universe={max_subs} rss_before={rss_before:.2f}MB rss_after={rss_after:.2f}MB tracemalloc_peak={peak_alloc / (1024*1024):.2f}MB")
        assert rss_after < 350.0


@pytest.mark.asyncio
async def test_api_resilience_timeout_and_missing_ban_file() -> None:
    settings = load_settings(
        {
            "UPSTOX_ACCESS_TOKEN": "top-secret-tok",
            "UPSTOX_TOKEN_EXPIRES_AT": "2027-01-15T03:30:00+05:30",
            "TELEGRAM_BOT_TOKEN": "123456:ABCDEFGHijklmnopqrstuvwxyz12345",
            "TELEGRAM_CHAT_ID": "999999",
            "MAX_API_RETRIES": "1",
        }
    )

    async def fast_sleep(delay: float) -> None:
        pass

    limiter = AsyncRateLimiter(min_interval_seconds=0.01, clock=lambda: 0.0, sleep=fast_sleep)

    def timeout_handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ReadTimeout("timed out")

    async with UpstoxRestClient(
        settings,
        rate_limiter=limiter,
        transport=httpx.MockTransport(timeout_handler),
        sleep=fast_sleep,
    ) as client:
        with pytest.raises(UpstoxAPIError, match="ReadTimeout"):
            await client.get_json("/v2/market/holidays")

    # HTML response from direct ban-list CSV URL must fail closed
    def html_ban_handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, headers={"Content-Type": "text/html"}, text="<html><body>Blocked</body></html>")

    with pytest.raises(DataValidationError, match="returned HTML"):
        await fetch_nse_fno_ban_list(
            "https://nsearchives.nseindia.com/content/fo/fo_secban.csv",
            trading_day=date(2026, 12, 21),
            transport=httpx.MockTransport(html_ban_handler),
        )


@pytest.mark.asyncio
async def test_sqlite_resilience_restart_unfinished_job_and_wal_recovery(tmp_path: Path) -> None:
    db_path = tmp_path / "resilience.db"
    db1 = Database(db_path)
    await db1.initialize()
    repo1 = ScannerRepository(db1)

    job_id = await repo1.start_job("premarket", "premarket:2026-12-21")
    assert job_id is not None
    await repo1.mute_symbol(date(2026, 12, 21), "INTRADAY", "IDEA", "manual")
    await db1.checkpoint()
    await db1.close()

    # Reopen after simulated restart: WAL recovered, mute persisted, duplicate job_run prevented
    db2 = Database(db_path)
    await db2.initialize()
    repo2 = ScannerRepository(db2)
    try:
        assert await repo2.is_symbol_muted(date(2026, 12, 21), "INTRADAY", "IDEA") is True
        assert await repo2.start_job("premarket", "premarket:2026-12-21") is None
        job_row = await db2.fetch_one("SELECT status FROM job_runs WHERE rowid = ?", (job_id,))
        assert job_row is not None and job_row["status"] == "RUNNING"
    finally:
        await db2.close()


@pytest.mark.asyncio
async def test_end_to_end_intraday_take_pnl_and_grading(tmp_path: Path) -> None:
    settings = load_settings(
        {
            "UPSTOX_ACCESS_TOKEN": "tok",
            "UPSTOX_TOKEN_EXPIRES_AT": "2027-01-15T03:30:00+05:30",
            "TELEGRAM_BOT_TOKEN": "123456:ABCDEFGHijklmnopqrstuvwxyz12345",
            "TELEGRAM_CHAT_ID": "999999",
            "INTRADAY_RISK_INR": "1000",
        }
    )
    db = Database(tmp_path / "e2e.db")
    await db.initialize()
    repo = ScannerRepository(db)
    trading_day = date(2026, 12, 21)
    risk_mgr = PortfolioRiskManager(repo, settings, trading_day_provider=lambda: trading_day)
    scanner = IntradayScanner(settings, repo, risk_mgr)
    agg = CandleAggregator()

    fake_app = SimpleNamespace(
        handlers=[],
        bot=SimpleNamespace(send_message=AsyncMock()),
        updater=SimpleNamespace(running=False, start_polling=AsyncMock(), stop=AsyncMock()),
        initialize=AsyncMock(),
        start=AsyncMock(),
        stop=AsyncMock(),
        shutdown=AsyncMock(),
        add_handler=lambda h: None,
    )
    bot = ScannerTelegramBot(
        settings,
        repo,
        risk_mgr,
        application=fake_app,  # type: ignore[arg-type]
        trading_day_provider=lambda: trading_day,
    )
    try:
        inst = Instrument(
            instrument_key="NSE_EQ|HDFCBANK",
            segment="NSE_EQ",
            instrument_type="EQ",
            exchange="NSE",
            trading_symbol="HDFCBANK",
            name="HDFC Bank",
            lot_size=1,
            tick_size=0.05,
            sector="Banking",
        )
        await repo.upsert_instruments([inst])

        # Feed ticks to produce 09:15-09:30 OR candle and 09:30-09:45 breakout candle
        agg.process_tick(Tick(inst.instrument_key, datetime(2026, 12, 21, 9, 15, tzinfo=IST), 100.0, vtt=1000, atp=100.0))
        agg.process_tick(Tick(inst.instrument_key, datetime(2026, 12, 21, 9, 25, tzinfo=IST), 103.0, vtt=2500, atp=101.5))
        emitted_or = agg.process_tick(Tick(inst.instrument_key, datetime(2026, 12, 21, 9, 30, tzinfo=IST), 102.5, vtt=3000, atp=102.5))
        assert any(b.interval == "15m" for b in emitted_or)
        or_data = agg.get_opening_range(inst.instrument_key)
        assert or_data is not None

        emitted_bo = agg.process_tick(Tick(inst.instrument_key, datetime(2026, 12, 21, 9, 34, tzinfo=IST), 104.3, vtt=6000, atp=103.5))
        emitted_close = agg.process_tick(Tick(inst.instrument_key, datetime(2026, 12, 21, 9, 35, tzinfo=IST), 104.3, vtt=6200, atp=103.5))
        bar_1m = next(b for b in emitted_close if b.interval == "1m")

        sig = await scanner.evaluate_completed_candle(
            inst,
            bar_1m,
            {
                "orh": or_data["high"],
                "orl": or_data["low"],
                "pdh": 104.0,
                "pdl": 99.0,
                "cumulative_volume": 6000.0,
                "tod_rvol_baseline_volume": 3000.0,
            },
            {"ltp": 24100.0, "previous_close": 24000.0},
            {"ltp": 52100.0, "previous_close": 52000.0},
            {"ltp": 107.0, "previous_close": 105.0, "oi": 105000, "previous_oi": 100000},
            recent_1m_bars=agg.get_recent_1m(inst.instrument_key, limit=15),
            current_price=104.3,
        )
        assert sig is not None
        assert "BULLISH SETUP: HDFCBANK" in format_intraday_alert(sig)

        # Simulate Telegram Mark Taken fill confirmation
        ctx = SimpleNamespace(args=[], user_data={})
        take_upd = SimpleNamespace(
            effective_chat=SimpleNamespace(id="999999"),
            effective_message=SimpleNamespace(text="", reply_text=AsyncMock()),
            callback_query=SimpleNamespace(data=f"TAKE:{sig.id}", answer=AsyncMock()),
        )
        await bot._handle_take_callback(take_upd, ctx)
        fill_upd = SimpleNamespace(
            effective_chat=SimpleNamespace(id="999999"),
            effective_message=SimpleNamespace(text=f"{sig.entry_price} 20", reply_text=AsyncMock()),
            callback_query=None,
        )
        await bot._handle_fill_submission(fill_upd, ctx)
        assert (await repo.get_signal_by_id(sig.id)).status == SignalStatus.TAKEN

        # Update active trade live P&L
        await risk_mgr.update_active_trade_prices({inst.instrument_key: sig.entry_price + 2.0})
        assert await risk_mgr.calculate_open_pnl() == pytest.approx(40.0)

        # Grade intraday signal -> TARGET_HIT (mark delivered first so unsent guard allows grading)
        await repo.record_signal_alert_sent(sig.id, sig.timestamp)

        async def fetch_1m(s, d):
            return [
                Candle(
                    inst.instrument_key,
                    s.timestamp + timedelta(minutes=5),
                    "1m",
                    sig.entry_price,
                    sig.target_1 + 1.0,
                    sig.entry_price,
                    sig.target_1 + 0.5,
                    2000,
                )
            ]

        grader = SignalGrader(settings, repo, intraday_1m_fetcher=fetch_1m)
        await grader.grade_all(trading_day)
        assert (await repo.get_signal_by_id(sig.id)).graded_outcome == GradedOutcome.TARGET_HIT
        summary = await grader.build_daily_summary(trading_day)
        assert summary["win_rate_pct"] == pytest.approx(100.0)
    finally:
        await db.close()
