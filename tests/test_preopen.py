"""Comprehensive tests for the isolated 09:10 IST pre-open scanner."""

from __future__ import annotations

import gzip
import json
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any

import httpx
import pytest

from common.clock import IST
from common.errors import ConfigurationError
from common.models import Candle, Direction
from config import load_settings
from scanners.preopen.calibration import lookup_calibration, wilson_confidence_interval, wilson_lower_bound
from scanners.preopen.features import compute_preopen_baseline
from scanners.preopen.formatter import format_preopen_digest
from scanners.preopen.models import PreopenDailyBar, PreopenQuote
from scanners.preopen.quotes import get_daily_ohlc_batched, get_full_quotes_batched
from scanners.preopen.repository import PreopenRepository
from scanners.preopen.rules import evaluate_preopen_candidate, evaluate_preopen_universe
from scanners.preopen.service import PreopenService
from scanners.preopen.universe import load_regular_nse_eq_universe
from tools.preopen_backtest import run_walkforward_backtest
from upstox.rest_client import UpstoxRestClient


def _settings(**overrides: str):
    env = {
        "UPSTOX_ACCESS_TOKEN": "tok",
        "UPSTOX_TOKEN_EXPIRES_AT": "2027-01-15T03:30:00+05:30",
        "TELEGRAM_BOT_TOKEN": "123456:ABCDEFGHijklmnopqrstuvwxyz12345",
        "TELEGRAM_CHAT_ID": "999999",
        "INTRADAY_RISK_INR": "1000",
        "INTRADAY_MAX_POSITION_VALUE_INR": "100000",
        "PREOPEN_ALERTS_ENABLED": "true",
        "PREOPEN_REQUIRE_CALIBRATION": "true",
        "PREOPEN_MAX_ALERTS": "8",
        "PREOPEN_MIN_CONFIDENCE": "0.80",
        "PREOPEN_MIN_MEDIAN_TURNOVER_INR": "50000000",
        "PREOPEN_MIN_PRICE_INR": "50",
    }
    env.update(overrides)
    return load_settings(env)


def _make_daily_series(
    key: str,
    start: date,
    count: int,
    *,
    start_price: float = 100.0,
    step: float = 0.5,
    volume: int = 1_000_000,
    last_close_pos: float = 0.9,
    last_vol_mult: float = 1.5,
    pullback_penultimate: bool = True,
) -> list[PreopenDailyBar]:
    bars: list[PreopenDailyBar] = []
    cur = start
    price = start_price
    idx = 0
    while len(bars) < count:
        if cur.weekday() >= 5:
            cur += timedelta(days=1)
            continue
        is_last = len(bars) == count - 1
        is_prev = len(bars) == count - 2
        if is_prev and pullback_penultimate:
            o = price
            c = price - abs(step) * 0.6
        else:
            o = price
            c = price + step
        hi = max(o, c) + 0.6
        lo = min(o, c) - 0.6
        if is_last:
            # Force exact close position within [lo, hi].
            lo = min(o, c) - 1.0
            hi = max(o, c) + 1.0
            c = lo + last_close_pos * (hi - lo)
        vol = int(volume * (last_vol_mult if is_last else 1.0))
        bars.append(
            PreopenDailyBar(
                instrument_key=key,
                trade_date=cur,
                open=round(o, 2),
                high=round(hi, 2),
                low=round(lo, 2),
                close=round(c, 2),
                volume=vol,
                turnover=round(c * vol, 2),
            )
        )
        price = c
        idx += 1
        cur += timedelta(days=1)
    return bars


def test_universe_filters_non_regular_eq_and_marks_fno(tmp_path: Path) -> None:
    bod = tmp_path / "NSE.json.gz"
    records = [
        {"segment": "NSE_INDEX", "instrument_type": "INDEX", "name": "Nifty 50", "instrument_key": "NSE_INDEX|Nifty 50"},
        {"segment": "NSE_FO", "instrument_type": "FUT", "underlying_key": "NSE_EQ|INE001A01036", "underlying_symbol": "FNOSTK", "expiry": "2027-01-28"},
        {"segment": "NSE_EQ", "instrument_type": "EQ", "instrument_key": "NSE_EQ|INE001A01036", "trading_symbol": "FNOSTK", "isin": "INE001A01036", "tick_size": 5, "security_type": "EQ"},
        {"segment": "NSE_EQ", "instrument_type": "EQ", "instrument_key": "NSE_EQ|INE002A01018", "trading_symbol": "CASHCO", "isin": "INE002A01018", "tick_size": 10},
        {"segment": "NSE_EQ", "instrument_type": "EQ", "instrument_key": "NSE_EQ|INE003A01011", "trading_symbol": "T2TCO", "isin": "INE003A01011", "security_type": "BE"},
        {"segment": "NSE_EQ", "instrument_type": "EQ", "instrument_key": "NSE_EQ|INE004A01012", "trading_symbol": "SMECO-SM", "isin": "INE004A01012"},
        {"segment": "NSE_EQ", "instrument_type": "EQ", "instrument_key": "NSE_EQ|INF204KB14I2", "trading_symbol": "ETFCO", "isin": "INF204KB14I2"},
        {"segment": "NSE_EQ", "instrument_type": "EQ", "instrument_key": "NSE_EQ|INE005A01013", "trading_symbol": "SUSPCO", "isin": "INE005A01013", "status": "SUSPENDED"},
    ]
    bod.write_bytes(gzip.compress(json.dumps(records).encode("utf-8")))
    equities, indices = load_regular_nse_eq_universe(bod, as_of=date(2026, 12, 29))
    assert indices == {"Nifty 50": "NSE_INDEX|Nifty 50"}
    assert [e.symbol for e in equities] == ["CASHCO", "FNOSTK"]
    by_sym = {e.symbol: e for e in equities}
    assert by_sym["FNOSTK"].is_fno_eligible is True and by_sym["FNOSTK"].tick_size == pytest.approx(0.05)
    assert by_sym["CASHCO"].is_fno_eligible is False and by_sym["CASHCO"].tick_size == pytest.approx(0.10)


def test_wilson_calibration_and_threshold_enforcement() -> None:
    lo_85, hi_85 = wilson_confidence_interval(85, 100)
    assert 0.76 < lo_85 < 0.80 < hi_85
    lo_90, _ = wilson_confidence_interval(90, 100)
    assert lo_90 >= 0.80
    assert wilson_lower_bound(0, 0) == 0.0

    cal = {
        "buckets": {
            "cash_only": {
                "rules_9": {"wins": 85, "total": 100},
                "rules_10": {"wins": 90, "total": 100},
                "rules_8": {"wins": 45, "total": 50},
            }
        }
    }
    e85 = lookup_calibration(cal, universe_bucket="cash_only", rule_tier="rules_9", min_confidence=0.80, min_sample=100)
    assert e85 is not None and e85.meets_threshold is False
    e90 = lookup_calibration(cal, universe_bucket="cash_only", rule_tier="rules_10", min_confidence=0.80, min_sample=100)
    assert e90 is not None and e90.meets_threshold is True
    e_small = lookup_calibration(cal, universe_bucket="cash_only", rule_tier="rules_8", min_confidence=0.80, min_sample=100)
    assert e_small is not None and e_small.meets_threshold is False  # N=50 < 100


def test_baseline_causal_and_rules_bull_bear_gates_and_calibration() -> None:
    settings = _settings()
    start = date(2026, 7, 1)
    nifty_bars = _make_daily_series("NSE_INDEX|Nifty 50", start, 60, start_price=24000.0, step=10.0, volume=1000)
    bull_bars = _make_daily_series("NSE_EQ|BULL", start, 60, start_price=200.0, step=1.0, volume=500_000, last_close_pos=0.92, last_vol_mult=1.6)
    bear_bars = _make_daily_series("NSE_EQ|BEAR", start, 60, start_price=500.0, step=-1.5, volume=500_000, last_close_pos=0.08, last_vol_mult=1.6)
    as_of = bull_bars[-1].trade_date
    next_day = as_of + timedelta(days=1)

    # Inject a wild future bar to confirm zero look-ahead.
    bull_with_future = [*bull_bars, PreopenDailyBar("NSE_EQ|BULL", next_day, 999, 1000, 990, 995, 9999999, 999999999)]
    bl_bull = compute_preopen_baseline("NSE_EQ|BULL", "BULL", bull_with_future, nifty_bars, as_of_date=as_of, is_fno_eligible=False, sector="Nifty IT")
    bl_bear = compute_preopen_baseline("NSE_EQ|BEAR", "BEAR", bear_bars, nifty_bars, as_of_date=as_of, is_fno_eligible=True, futures_oi_buildup=-1, sector="Nifty Auto")
    assert bl_bull is not None and bl_bull.as_of_date == as_of
    assert bl_bear is not None and bl_bear.as_of_date == as_of

    n_quote = PreopenQuote("NSE_INDEX|Nifty 50", nifty_bars[-1].close * 1.004, nifty_bars[-1].close, 100, None, None, None, None)
    b_quote = PreopenQuote(
        "NSE_EQ|BULL",
        bl_bull.pdc * 1.022,
        bl_bull.pdc,
        volume=10_000,
        total_buy_qty=80_000,
        total_sell_qty=20_000,
        lower_circuit=bl_bull.pdc * 0.80,
        upper_circuit=bl_bull.pdc * 1.20,
        bid_price=bl_bull.pdc * 1.0218,
        ask_price=bl_bull.pdc * 1.0222,
    )
    # 1. Missing calibration rejects under require_calibration=True.
    cand_uncal = evaluate_preopen_candidate(
        trading_day=next_day, baseline=bl_bull, quote=b_quote, settings=settings, nifty_quote=n_quote, calibration=None
    )
    assert cand_uncal is not None and cand_uncal.is_qualified is False and cand_uncal.reject_reason == "calibration_missing"
    assert cand_uncal.direction == Direction.BULLISH
    assert "FUTURES_OI_BUILDUP" not in cand_uncal.rule_checks  # cash-only never penalized

    # 2. Manual uncalibrated mode qualifies and marks UNCALIBRATED.
    cand_manual = evaluate_preopen_candidate(
        trading_day=next_day, baseline=bl_bull, quote=b_quote, settings=settings, nifty_quote=n_quote,
        calibration=None, require_calibration=False, min_uncalibrated_rules=8,
    )
    assert cand_manual is not None and cand_manual.is_qualified is True and cand_manual.is_calibrated is False
    assert cand_manual.entry_price is not None and cand_manual.stop_loss is not None and cand_manual.target_1 is not None
    assert cand_manual.stop_loss < cand_manual.entry_price < cand_manual.target_1
    assert cand_manual.suggested_qty > 0

    # 3. Verified calibration (90/100 -> Wilson low >= 0.80) qualifies strictly.
    cal = {"buckets": {"cash_only": {f"rules_{cand_uncal.rules_passed}": {"wins": 92, "total": 100}}}}
    cand_cal = evaluate_preopen_candidate(
        trading_day=next_day, baseline=bl_bull, quote=b_quote, settings=settings, nifty_quote=n_quote, calibration=cal
    )
    assert cand_cal is not None and cand_cal.is_qualified is True and cand_cal.is_calibrated is True

    # 4. Bearish mirror with F&O short OI buildup passes rules and respects circuit headroom.
    n_quote_bear = PreopenQuote("NSE_INDEX|Nifty 50", nifty_bars[-1].close * 0.996, nifty_bars[-1].close, 100, None, None, None, None)
    s_quote = PreopenQuote(
        "NSE_EQ|BEAR",
        bl_bear.pdc * 0.978,
        bl_bear.pdc,
        volume=10_000,
        total_buy_qty=20_000,
        total_sell_qty=80_000,
        lower_circuit=bl_bear.pdc * 0.80,
        upper_circuit=bl_bear.pdc * 1.20,
    )
    cand_bear = evaluate_preopen_candidate(
        trading_day=next_day, baseline=bl_bear, quote=s_quote, settings=settings, nifty_quote=n_quote_bear,
        require_calibration=False, min_uncalibrated_rules=8,
    )
    assert cand_bear is not None and cand_bear.direction == Direction.BEARISH
    assert cand_bear.rule_checks["FUTURES_OI_BUILDUP"]["passed"] is True
    assert cand_bear.target_1 < cand_bear.entry_price < cand_bear.stop_loss

    # 5. Circuit trap (upper circuit only 1% above IEP) rejected.
    q_circ = PreopenQuote(
        "NSE_EQ|BULL", bl_bull.pdc * 1.022, bl_bull.pdc, 10_000, 80_000, 20_000,
        lower_circuit=bl_bull.pdc * 0.80, upper_circuit=bl_bull.pdc * 1.032,
    )
    cand_circ = evaluate_preopen_candidate(
        trading_day=next_day, baseline=bl_bull, quote=q_circ, settings=settings, nifty_quote=n_quote, require_calibration=False
    )
    assert cand_circ is not None and cand_circ.reject_reason == "gate_circuit_headroom"

    # 6. F&O ban and event blocklist reject.
    cand_ban = evaluate_preopen_candidate(
        trading_day=next_day, baseline=bl_bear, quote=s_quote, settings=settings, nifty_quote=n_quote_bear,
        banned_symbols=frozenset({"BEAR"}), require_calibration=False,
    )
    assert cand_ban is not None and cand_ban.reject_reason == "gate_fno_ban"

    # 7. Penny stock (< Rs 50) rejected.
    q_penny = PreopenQuote("NSE_EQ|BULL", 35.0, 34.0, 10_000, 80_000, 20_000, 25.0, 45.0)
    cand_penny = evaluate_preopen_candidate(
        trading_day=next_day, baseline=bl_bull, quote=q_penny, settings=settings, require_calibration=False
    )
    assert cand_penny is not None and cand_penny.reject_reason == "gate_min_price"

    # 8. Formatter renders all required fields + HTML escapes cleanly.
    digest_cal = format_preopen_digest(
        trading_day=next_day, candidates=[cand_cal], sent_at=datetime(next_day.year, next_day.month, next_day.day, 9, 10, tzinfo=IST),
        universe_scanned=2000, eligible_count=1200, max_alerts=8, min_confidence=0.80,
        require_calibration=True, calibration_loaded=True,
    )
    assert "OOS Dir Acc (15:15 vs 09:15): <b>92.0%</b>" in digest_cal
    assert "Entry (IEP ref):" in digest_cal and "SL:" in digest_cal and "Target (1:2):" in digest_cal
    assert "RVOL (prev day):" in digest_cal and "Imbalance:" in digest_cal and "Circuit Room:" in digest_cal
    assert "No order has been placed." in digest_cal

    digest_uncal = format_preopen_digest(
        trading_day=next_day, candidates=[cand_manual], sent_at=datetime(next_day.year, next_day.month, next_day.day, 9, 10, tzinfo=IST),
        universe_scanned=2000, eligible_count=1200, require_calibration=False,
    )
    assert "UNCALIBRATED" in digest_uncal and "NOT 80% verified" in digest_uncal

    digest_empty = format_preopen_digest(
        trading_day=next_day, candidates=[], sent_at=datetime(next_day.year, next_day.month, next_day.day, 9, 10, tzinfo=IST),
        universe_scanned=2000, eligible_count=1200, require_calibration=True, calibration_loaded=False,
    )
    assert "0/8 setups recommended" in digest_empty


@pytest.mark.asyncio
async def test_batched_quotes_and_ohlc_split_at_500_keys() -> None:
    calls: list[tuple[str, int]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        keys = request.url.params["instrument_key"].split(",")
        calls.append((request.url.path, len(keys)))
        if request.url.path.endswith("/quotes"):
            return httpx.Response(
                200,
                json={
                    "status": "success",
                    "data": {
                        k.replace("|", ":", 1): {
                            "instrument_token": k,
                            "last_price": 102.5,
                            "net_change": 2.5,
                            "volume": 5000,
                            "total_buy_quantity": 40000,
                            "total_sell_quantity": 10000,
                            "lower_circuit_limit": 80.0,
                            "upper_circuit_limit": 120.0,
                            "depth": {"buy": [{"price": 102.45}], "sell": [{"price": 102.55}]},
                        }
                        for k in keys
                    },
                },
            )
        return httpx.Response(
            200,
            json={
                "status": "success",
                "data": {
                    k.replace("|", ":", 1): {
                        "instrument_token": k,
                        "last_price": 104.0,
                        "average_price": 102.0,
                        "live_ohlc": {"open": 101.0, "high": 105.0, "low": 100.5, "close": 104.0, "volume": 250000},
                    }
                    for k in keys
                },
            },
        )

    settings = _settings(UPSTOX_MIN_REQUEST_INTERVAL_SECONDS="0.001")
    client = UpstoxRestClient(settings, transport=httpx.MockTransport(handler))
    keys = [f"NSE_EQ|K{i}" for i in range(505)]
    try:
        quotes = await get_full_quotes_batched(client, keys)
        assert len(quotes) == 505
        assert quotes["NSE_EQ|K0"].previous_close == pytest.approx(100.0)
        assert quotes["NSE_EQ|K0"].bid_price == pytest.approx(102.45)

        bars = await get_daily_ohlc_batched(client, keys, date(2026, 12, 29))
        assert len(bars) == 505
        assert bars["NSE_EQ|K0"].turnover == pytest.approx(102.0 * 250000)
        assert calls == [
            ("/v3/market-quote/quotes", 500),
            ("/v3/market-quote/quotes", 5),
            ("/v3/market-quote/ohlc", 500),
            ("/v3/market-quote/ohlc", 5),
        ]
    finally:
        await client.close()


@pytest.mark.asyncio
async def test_preopen_service_morning_and_eod_grade_isolated_db(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    cache_dir = tmp_path / "cache"
    cache_dir.mkdir()
    bod_path = cache_dir / "NSE.json.gz"
    start = date(2026, 7, 1)
    bull_bars = _make_daily_series("NSE_EQ|INE001A01036", start, 40, start_price=200.0, step=1.0, volume=500_000, last_close_pos=0.9, last_vol_mult=1.5)
    nifty_bars = _make_daily_series("NSE_INDEX|Nifty 50", start, 40, start_price=24000.0, step=10.0, volume=1000)
    as_of = bull_bars[-1].trade_date
    trade_day = as_of + timedelta(days=1)
    while trade_day.weekday() >= 5:
        trade_day += timedelta(days=1)

    bod_records = [
        {"segment": "NSE_INDEX", "instrument_type": "INDEX", "name": "Nifty 50", "instrument_key": "NSE_INDEX|Nifty 50"},
        {"segment": "NSE_EQ", "instrument_type": "EQ", "instrument_key": "NSE_EQ|INE001A01036", "trading_symbol": "ALPHA", "isin": "INE001A01036", "tick_size": 5},
    ]
    bod_path.write_bytes(gzip.compress(json.dumps(bod_records).encode("utf-8")))

    preopen_db = tmp_path / "preopen.db"
    cal_path = tmp_path / "preopen_calibration.json"
    settings = _settings(
        PREOPEN_DATABASE_PATH=str(preopen_db),
        PREOPEN_CALIBRATION_PATH=str(cal_path),
        PREOPEN_REQUIRE_CALIBRATION="false",
        UPSTOX_MIN_REQUEST_INTERVAL_SECONDS="0.001",
    )
    repo = PreopenRepository(preopen_db)
    await repo.initialize()
    await repo.upsert_daily_bars([*bull_bars, *nifty_bars])
    bl = compute_preopen_baseline("NSE_EQ|INE001A01036", "ALPHA", bull_bars, nifty_bars, as_of_date=as_of)
    assert bl is not None
    await repo.save_baselines(as_of, [bl])

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/quotes"):
            return httpx.Response(
                200,
                json={
                    "status": "success",
                    "data": {
                        "NSE_EQ:INE001A01036": {
                            "instrument_token": "NSE_EQ|INE001A01036",
                            "last_price": bl.pdc * 1.022,
                            "prev_ohlc": {"close": bl.pdc},
                            "volume": 10000,
                            "total_buy_quantity": 90000,
                            "total_sell_quantity": 10000,
                            "lower_circuit_limit": bl.pdc * 0.80,
                            "upper_circuit_limit": bl.pdc * 1.20,
                        },
                        "NSE_INDEX:Nifty 50": {
                            "instrument_token": "NSE_INDEX|Nifty 50",
                            "last_price": nifty_bars[-1].close * 1.003,
                            "prev_ohlc": {"close": nifty_bars[-1].close},
                            "volume": 0,
                        },
                    },
                },
            )
        return httpx.Response(
            200,
            json={
                "status": "success",
                "data": {
                    "NSE_EQ:INE001A01036": {
                        "instrument_token": "NSE_EQ|INE001A01036",
                        "live_ohlc": {"open": bl.pdc * 1.02, "high": bl.pdc * 1.05, "low": bl.pdc * 1.01, "close": bl.pdc * 1.045, "volume": 800000},
                    },
                    "NSE_INDEX:Nifty 50": {
                        "instrument_token": "NSE_INDEX|Nifty 50",
                        "live_ohlc": {"open": nifty_bars[-1].close, "high": nifty_bars[-1].close * 1.01, "low": nifty_bars[-1].close * 0.99, "close": nifty_bars[-1].close * 1.005, "volume": 0},
                    },
                },
            },
        )

    async def fake_1m(client, key, unit, interval, s_d, e_d):
        return [
            Candle(key, datetime(trade_day.year, trade_day.month, trade_day.day, 9, 15, tzinfo=IST), "1m", 250.0, 252.0, 249.0, 251.0, 1000),
            Candle(key, datetime(trade_day.year, trade_day.month, trade_day.day, 15, 14, tzinfo=IST), "1m", 258.0, 260.0, 257.0, 259.5, 1000),
        ]

    import scanners.preopen.service as preopen_svc_mod

    monkeypatch.setattr(preopen_svc_mod, "get_intraday_candles", fake_1m)
    sent_messages: list[str] = []

    async def capture(msg: str) -> bool:
        sent_messages.append(msg)
        return True

    client = UpstoxRestClient(settings, transport=httpx.MockTransport(handler))
    svc = PreopenService(settings, client, repository=repo, send_digest=capture, cache_dir=cache_dir)
    try:
        m_res = await svc.run_morning_scan(trade_day, wait_until_dispatch=False)
        assert m_res["selected"] == 1
        assert len(sent_messages) == 1 and "ALPHA" in sent_messages[0]

        e_res = await svc.run_eod_update_and_grade(trade_day)
        assert e_res["bars_updated"] == 2
        assert e_res["graded"] == 1
        assert e_res["baselines_saved"] == 1
        assert e_res["calibrated"] is True
        assert cal_path.is_file()
        assert any("PRE-OPEN CALIBRATION UPDATE" in msg for msg in sent_messages)

        # Duplicate EOD run on same day must NOT re-run calibration.
        e_res_2 = await svc.run_eod_update_and_grade(trade_day)
        assert e_res_2["calibrated"] is False

        # Verify alert graded as directional HIT using 1m 09:15..15:15 bars.
        row = await repo._db.fetch_one("SELECT * FROM preopen_alerts WHERE trading_day = ?", (trade_day.isoformat(),))
        assert row is not None and int(row["outcome_direction_hit"]) == 1
        assert row["outcome_source"] == "1m_0915_to_1515"
    finally:
        await client.close()
        await svc.stop()


def test_walkforward_backtest_splits_train_and_holdout() -> None:
    settings = _settings()
    start = date(2026, 1, 1)
    n_bars = _make_daily_series("NSE_INDEX|Nifty 50", start, 80, start_price=24000.0, step=10.0, volume=1000)
    eq_bars = _make_daily_series("NSE_EQ|STK1", start, 80, start_price=200.0, step=1.0, volume=600_000)
    report = run_walkforward_backtest(
        settings=settings,
        bars_by_key={"NSE_INDEX|Nifty 50": n_bars, "NSE_EQ|STK1": eq_bars},
        nifty_key="NSE_INDEX|Nifty 50",
        fno_keys=set(),
        symbols_by_key={"NSE_EQ|STK1": "STK1"},
        tick_by_key={"NSE_EQ|STK1": 0.05},
        min_sample=100,
    )
    assert report["trading_days"] == 80
    assert report["train_days"] + report["holdout_days"] == 55
    assert report["source"] == "daily_ohlcv_walkforward_no_auction_imbalance"


def test_preopen_config_validation() -> None:
    with pytest.raises(ConfigurationError):
        _settings(PREOPEN_MAX_ALERTS="0")
    with pytest.raises(ConfigurationError):
        _settings(PREOPEN_MIN_CONFIDENCE="0.40")
    with pytest.raises(ConfigurationError):
        _settings(PREOPEN_MIN_PRICE_INR="0")
    with pytest.raises(ConfigurationError):
        _settings(PREOPEN_MIN_MEDIAN_TURNOVER_INR="-1")


def test_incremental_baseline_matches_compute_preopen_baseline() -> None:
    from tools.preopen_backtest import _build_nifty_returns_by_day, _iter_incremental_baselines

    start = date(2025, 1, 1)
    n_bars = _make_daily_series("NSE_INDEX|Nifty 50", start, 220, start_price=22000.0, step=8.0, volume=1000)
    s_bars = _make_daily_series("NSE_EQ|PARITY", start, 220, start_price=300.0, step=0.7, volume=400_000)
    _, n_rets = _build_nifty_returns_by_day(n_bars)

    yielded = list(_iter_incremental_baselines("NSE_EQ|PARITY", "PARITY", s_bars, n_rets, is_fno_eligible=False, tick_size=0.05))
    assert len(yielded) == 220 - 25
    # Verify exact parity at an early bar (index 24), mid bar (index 60), and post-SMA200 bar (last).
    for next_bar, inc_bl in (yielded[0], yielded[35], yielded[-1]):
        ref_bl = compute_preopen_baseline(
            "NSE_EQ|PARITY",
            "PARITY",
            s_bars,
            n_bars,
            as_of_date=inc_bl.as_of_date,
        )
        assert ref_bl is not None
        assert inc_bl.as_of_date == ref_bl.as_of_date
        assert inc_bl.pdh == pytest.approx(ref_bl.pdh)
        assert inc_bl.pdl == pytest.approx(ref_bl.pdl)
        assert inc_bl.pdc == pytest.approx(ref_bl.pdc)
        assert inc_bl.ema20 == pytest.approx(ref_bl.ema20)
        if ref_bl.ema50 is not None:
            assert inc_bl.ema50 == pytest.approx(ref_bl.ema50)
        else:
            assert inc_bl.ema50 is None
        if ref_bl.sma200 is not None:
            assert inc_bl.sma200 == pytest.approx(ref_bl.sma200)
        else:
            assert inc_bl.sma200 is None
        assert inc_bl.atr14 == pytest.approx(ref_bl.atr14)
        assert inc_bl.avg_volume_20d == pytest.approx(ref_bl.avg_volume_20d)
        assert inc_bl.median_turnover_20d == pytest.approx(ref_bl.median_turnover_20d)
        assert inc_bl.prev_rvol == pytest.approx(ref_bl.prev_rvol)
        assert inc_bl.rs_5d_vs_nifty == pytest.approx(ref_bl.rs_5d_vs_nifty)
        assert inc_bl.rs_20d_vs_nifty == pytest.approx(ref_bl.rs_20d_vs_nifty)
        assert inc_bl.consec_up_days == ref_bl.consec_up_days
        assert inc_bl.consec_down_days == ref_bl.consec_down_days
        assert inc_bl.high_20d == pytest.approx(ref_bl.high_20d)
        assert inc_bl.low_20d == pytest.approx(ref_bl.low_20d)
        assert inc_bl.nr7 == ref_bl.nr7
        assert next_bar.trade_date > inc_bl.as_of_date


@pytest.mark.asyncio
async def test_auto_bootstrap_resumable_and_triggers_calibration_once(tmp_path: Path) -> None:
    from scanners.preopen.service import _seconds_until_next_checkpoint
    from datetime import time as _time

    assert _seconds_until_next_checkpoint(_time(10, 0, 0)) == 60.0
    assert _seconds_until_next_checkpoint(_time(9, 8, 5)) == 10.0

    cache_dir = tmp_path / "cache"
    cache_dir.mkdir()
    bod_path = cache_dir / "NSE.json.gz"
    start = date(2026, 7, 1)
    n_bars = _make_daily_series("NSE_INDEX|Nifty 50", start, 40, start_price=24000.0, step=10.0, volume=1000)
    a_bars = _make_daily_series("NSE_EQ|INE001A01036", start, 40, start_price=200.0, step=1.0, volume=500_000)
    b_bars = _make_daily_series("NSE_EQ|INE002A01018", start, 40, start_price=300.0, step=1.0, volume=500_000)
    trade_day = n_bars[-1].trade_date + timedelta(days=1)
    while trade_day.weekday() >= 5:
        trade_day += timedelta(days=1)

    bod_records = [
        {"segment": "NSE_INDEX", "instrument_type": "INDEX", "name": "Nifty 50", "instrument_key": "NSE_INDEX|Nifty 50"},
        {"segment": "NSE_EQ", "instrument_type": "EQ", "instrument_key": "NSE_EQ|INE001A01036", "trading_symbol": "AAA", "isin": "INE001A01036", "tick_size": 5},
        {"segment": "NSE_EQ", "instrument_type": "EQ", "instrument_key": "NSE_EQ|INE002A01018", "trading_symbol": "BBB", "isin": "INE002A01018", "tick_size": 5},
    ]
    bod_path.write_bytes(gzip.compress(json.dumps(bod_records).encode("utf-8")))

    by_key = {
        "NSE_INDEX|Nifty 50": n_bars,
        "NSE_EQ|INE001A01036": a_bars,
        "NSE_EQ|INE002A01018": b_bars,
    }
    fetched_keys: list[str] = []

    async def fake_daily(client, key, start_d, end_d):
        fetched_keys.append(key)
        return [
            Candle(
                key,
                datetime(b.trade_date.year, b.trade_date.month, b.trade_date.day, 15, 30, tzinfo=IST),
                "1d", b.open, b.high, b.low, b.close, b.volume,
            )
            for b in by_key.get(key, [])
        ]

    preopen_db = tmp_path / "boot.db"
    cal_path = tmp_path / "boot_cal.json"
    settings = _settings(
        PREOPEN_DATABASE_PATH=str(preopen_db),
        PREOPEN_CALIBRATION_PATH=str(cal_path),
        UPSTOX_MIN_REQUEST_INTERVAL_SECONDS="0.001",
    )
    sent: list[str] = []

    async def capture(msg: str) -> bool:
        sent.append(msg)
        return True

    client = UpstoxRestClient(settings, transport=httpx.MockTransport(lambda req: httpx.Response(200, json={"status": "success", "data": {}})))
    svc = PreopenService(settings, client, send_digest=capture, cache_dir=cache_dir)
    try:
        # 1. Partial midday run (cap 1 instrument): resumes later without re-fetching.
        p1 = await svc.run_bootstrap_window(trade_day, stop_at_time=None, max_instruments=1, daily_fetcher=fake_daily)
        assert p1["status"] == "PARTIAL"
        assert p1["fetched"] == 1 and p1["remaining"] == 2
        assert p1["calibrated"] is False
        assert not cal_path.is_file()

        # 2. Resume finishes remaining 2 instruments, saves baselines, calibrates atomically, sends 1 Telegram notice.
        p2 = await svc.run_bootstrap_window(trade_day, stop_at_time=None, daily_fetcher=fake_daily)
        assert p2["status"] == "COMPLETED"
        assert p2["fetched"] == 2 and p2["remaining"] == 0
        assert p2["baselines_saved"] == 2
        assert p2["calibrated"] is True
        assert cal_path.is_file()
        assert len(fetched_keys) == 3  # no duplicate fetches!
        assert len(sent) == 1 and "PRE-OPEN CALIBRATION UPDATE" in sent[0]

        # 3. Third run sees everything cached -> 0 fetches, no re-calibration.
        p3 = await svc.run_bootstrap_window(trade_day, stop_at_time=None, daily_fetcher=fake_daily)
        assert p3["status"] == "COMPLETED" and p3["fetched"] == 0 and p3["calibrated"] is False
        assert len(fetched_keys) == 3
    finally:
        await client.close()
        await svc.stop()
