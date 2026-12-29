"""Tests for Task D ranking by projected net profit, validity filtering, and 100-signal history gate."""

from __future__ import annotations

from datetime import date, datetime, timedelta
from pathlib import Path

import pytest

from alerts.formatter import format_top_opportunities
from common.clock import IST
from common.models import Candle, Direction, GradedOutcome, Instrument, Section, Signal, SignalStatus
from config import Settings, load_settings
from risk.portfolio import PortfolioRiskManager
from risk.ranking import (
    build_top_opportunities_report,
    compute_historical_score_stats,
    rank_top_opportunities,
)
from scanners.intraday import IntradayScanner
from storage.db import Database
from storage.repositories import ScannerRepository

_DAY = date(2026, 12, 21)


def _settings(**overrides: str) -> Settings:
    env = {
        "UPSTOX_ACCESS_TOKEN": "tok",
        "UPSTOX_TOKEN_EXPIRES_AT": "2027-01-15T03:30:00+05:30",
        "TELEGRAM_BOT_TOKEN": "123456:ABCDEFGHijklmnopqrstuvwxyz12345",
        "TELEGRAM_CHAT_ID": "999999",
        "INTRADAY_RISK_INR": "1000",
        "INTRADAY_MAX_POSITION_VALUE_INR": "100000",
        "INTRADAY_MAX_CHASE_R": "0.3",
    }
    env.update(overrides)
    return load_settings(env)


def _sig(
    sig_id: str,
    symbol: str,
    entry: float,
    stop: float,
    target: float,
    qty: int,
    *,
    direction: Direction = Direction.BULLISH,
    score: int = 4,
    rvol: float | None = 2.0,
    gates_passed: int = 0,
    gates_total: int | None = None,
    relative_strength: float | None = None,
    status: SignalStatus = SignalStatus.GENERATED,
    current_price: float | None = None,
) -> Signal:
    meta: dict[str, object] = {
        "rvol": rvol,
        "current_price": entry if current_price is None else current_price,
    }
    total = gates_passed if gates_total is None else gates_total
    if total > 0:
        gates_map: dict[str, dict[str, object]] = {}
        start_idx = 0
        if relative_strength is not None:
            gates_map["RELATIVE_STRENGTH"] = {
                "passed": True,
                "value": relative_strength,
                "reason": "ok",
            }
            start_idx = 1
        for i in range(start_idx, total):
            gates_map[f"G{i}"] = {"passed": i < gates_passed, "value": i, "reason": "ok" if i < gates_passed else "fail"}
        meta["gates"] = gates_map
    elif relative_strength is not None:
        meta["relative_strength"] = relative_strength
    return Signal(
        id=sig_id,
        timestamp=datetime(2026, 12, 21, 9, 35, tzinfo=IST),
        trading_day=_DAY,
        section=Section.INTRADAY,
        symbol=symbol,
        instrument_key=f"NSE_EQ|{symbol}",
        direction=direction,
        timeframe="1m",
        score=score,
        entry_price=entry,
        stop_loss=stop,
        target_1=target,
        suggested_qty=qty,
        status=status,
        metadata=meta,
    )


def test_rank_filters_invalid_sorts_by_quality_and_caps_at_3() -> None:
    settings = _settings()
    # Tighter stop (lower net profit at target!) MUST STILL rank #1 because |score|=5 > 4!
    score5_tight = _sig(
        "s-score5", "TIGHT5", 1000.0, 995.0, 1010.0, 100,
        score=5, gates_passed=3, gates_total=5, rvol=1.5, relative_strength=0.4,
    )
    # Same |score|=5 (bearish -5), more gates passed (4 vs 3) -> ranks ABOVE score5_tight!
    score5_more_gates = _sig(
        "s-gates", "GATES5", 1000.0, 1005.0, 990.0, 100,
        direction=Direction.BEARISH, score=-5, gates_passed=4, gates_total=5, rvol=1.5, relative_strength=-0.6,
    )
    # Same |score|=5, same gates passed=4, higher RVOL (3.2 vs 1.5) -> #1!
    score5_rvol = _sig(
        "s-rvol", "RVOL5", 1000.0, 1020.0, 960.0, 50,
        direction=Direction.BEARISH, score=-5, gates_passed=4, gates_total=5, rvol=3.2, relative_strength=-0.4,
    )
    # Tie-breaker #4: relative strength (direction-aligned: bearish -1.8 beats -0.4, bullish +1.5 beats +0.5, missing last)
    rs_bear_strong = _sig(
        "s-rs-bs", "RS_BEAR_STRONG", 1000.0, 1020.0, 960.0, 50,
        direction=Direction.BEARISH, score=-4, gates_passed=3, gates_total=4, rvol=2.0, relative_strength=-1.8,
    )
    rs_bull_strong = _sig(
        "s-rs-ls", "RS_BULL_STRONG", 1000.0, 980.0, 1040.0, 50,
        direction=Direction.BULLISH, score=4, gates_passed=3, gates_total=4, rvol=2.0, relative_strength=1.5,
    )
    rs_bull_weak = _sig(
        "s-rs-lw", "RS_BULL_WEAK", 1000.0, 980.0, 1040.0, 50,
        direction=Direction.BULLISH, score=4, gates_passed=3, gates_total=4, rvol=2.0, relative_strength=0.5,
    )
    rs_missing = _sig(
        "s-rs-na", "RS_MISSING", 1000.0, 980.0, 1040.0, 50,
        direction=Direction.BULLISH, score=4, gates_passed=3, gates_total=4, rvol=2.0, relative_strength=None,
    )
    # Invalid signals (must be excluded):
    past_stop = _sig("s-sl", "PASTSL", 1000.0, 980.0, 1040.0, 50, score=5)
    past_tgt = _sig("s-tgt", "PASTTGT", 1000.0, 980.0, 1040.0, 50, score=5)
    chased = _sig("s-ch", "CHASED", 1000.0, 980.0, 1040.0, 50, score=5)  # 0.3R = 1006; 1007 is > 0.3R
    ignored = _sig("s-ig", "IGNORED", 1000.0, 980.0, 1040.0, 50, score=5, status=SignalStatus.IGNORED)

    prices = {
        "NSE_EQ|TIGHT5": 1000.5,
        "NSE_EQ|GATES5": 999.5,
        "NSE_EQ|RVOL5": 998.0,
        "NSE_EQ|RS_BEAR_STRONG": 998.0,
        "NSE_EQ|RS_BULL_STRONG": 1001.0,
        "NSE_EQ|RS_BULL_WEAK": 1001.0,
        "NSE_EQ|RS_MISSING": 1001.0,
        "NSE_EQ|PASTSL": 980.0,
        "NSE_EQ|PASTTGT": 1040.0,
        "NSE_EQ|CHASED": 1007.0,
        "NSE_EQ|IGNORED": 1001.0,
    }
    ranked_top3 = rank_top_opportunities(
        [score5_tight, score5_more_gates, score5_rvol, past_stop, past_tgt, chased, ignored],
        settings=settings,
        price_provider=prices.get,
        limit=3,
    )
    assert [r["symbol"] for r in ranked_top3] == ["RVOL5", "GATES5", "TIGHT5"]
    assert ranked_top3[0]["gates_passed"] == 4
    assert ranked_top3[2]["gates_passed"] == 3

    # Note: RS tie-break also verifies bearish -1.8 beats bullish +1.5 which beats +0.5 which beats missing.
    ranked_rs = rank_top_opportunities(
        [rs_missing, rs_bull_weak, rs_bull_strong, rs_bear_strong],
        settings=settings,
        price_provider=prices.get,
        limit=10,
    )
    assert [r["symbol"] for r in ranked_rs] == [
        "RS_BEAR_STRONG",
        "RS_BULL_STRONG",
        "RS_BULL_WEAK",
        "RS_MISSING",
    ]

    # Confirm rendered message avoids "best" / "most likely" and reflects new sort order & gates.
    msg = format_top_opportunities({"trading_day": _DAY.isoformat(), "items": ranked_top3})
    assert "best" not in msg.lower()
    assert "most likely" not in msg.lower()
    assert "Gates: 4/5" in msg
    assert "Sorted by |score|, gates passed, RVOL, relative strength" in msg


def test_historical_stats_gate_at_100_triggered_signals() -> None:
    def _graded(idx: int, score: int, outcome: GradedOutcome, net_r: float) -> Signal:
        day = date(2026, 9, 1) + timedelta(days=idx % 60)
        return Signal(
            id=f"hist-{idx}",
            timestamp=datetime(day.year, day.month, day.day, 9, 35, tzinfo=IST),
            trading_day=day,
            section=Section.INTRADAY,
            symbol=f"S{idx}",
            instrument_key=f"NSE_EQ|S{idx}",
            direction=Direction.BULLISH if score > 0 else Direction.BEARISH,
            timeframe="1m",
            score=score,
            entry_price=100.0,
            stop_loss=98.0 if score > 0 else 102.0,
            target_1=104.0 if score > 0 else 96.0,
            suggested_qty=10,
            alert_sent_at=datetime(day.year, day.month, day.day, 9, 35, 2, tzinfo=IST),
            graded_outcome=outcome,
            metadata={"grading": {"net_r": net_r}},
        )

    # 99 triggered (+ 5 NOT_TRIGGERED which must NOT count) -> NOT eligible!
    sigs_99 = [
        _graded(i, 5, GradedOutcome.TARGET_HIT if i % 2 == 0 else GradedOutcome.STOP_LOSS_HIT, 1.8 if i % 2 == 0 else -1.1)
        for i in range(99)
    ] + [_graded(200 + i, 5, GradedOutcome.NOT_TRIGGERED, 0.0) for i in range(5)]

    res_99 = compute_historical_score_stats(sigs_99)
    assert res_99["eligible"] is False
    assert res_99["total_triggered"] == 99
    assert res_99["by_score"] == {}

    # 100 triggered -> eligible!
    sigs_100 = sigs_99 + [_graded(99, 5, GradedOutcome.TARGET_HIT, 1.8)]
    res_100 = compute_historical_score_stats(sigs_100)
    assert res_100["eligible"] is True
    assert res_100["total_triggered"] == 100
    assert res_100["by_score"]["+5"]["sample_size"] == 100
    assert res_100["by_score"]["+5"]["target_hit_rate_pct"] == pytest.approx(51.0)
    assert res_100["by_score"]["+5"]["avg_net_r"] is not None


@pytest.mark.asyncio
async def test_digest_only_if_new_and_intraday_scanner_populates_projected_metadata(tmp_path: Path) -> None:
    db = Database(tmp_path / "ranking.db")
    await db.initialize()
    repo = ScannerRepository(db)
    settings = _settings()
    risk_mgr = PortfolioRiskManager(repo, settings, trading_day_provider=lambda: _DAY)
    scanner = IntradayScanner(settings, repo, risk_mgr)
    try:
        # 1. No signals -> digest has_new_signals=False
        empty = await build_top_opportunities_report(
            trading_day=_DAY,
            now_dt=datetime(2026, 12, 21, 9, 45, tzinfo=IST),
            settings=settings,
            repository=repo,
            only_if_new=True,
        )
        assert empty["has_new_signals"] is False and empty["items"] == []

        # 2. Scanner creates signal with projected min_target & charges metadata without altering strategy
        inst = Instrument(
            "NSE_EQ|ALPHA", "NSE_EQ", "EQ", "NSE", "ALPHA", "ALPHA",
            lot_size=1, tick_size=0.05, sector="Nifty IT", sector_index_key="NSE_INDEX|Nifty IT",
        )
        candle = Candle("NSE_EQ|ALPHA", datetime(2026, 12, 21, 9, 34, tzinfo=IST), "1m", 104.8, 105.3, 104.5, 105.2, 500, vwap=104.9)
        low_bar = Candle("NSE_EQ|ALPHA", datetime(2026, 12, 21, 9, 25, tzinfo=IST), "1m", 104.2, 104.5, 104.0, 104.3, 300)
        sig = await scanner.evaluate_completed_candle(
            inst,
            candle,
            {"orh": 104.0, "orl": 99.0, "pdh": 105.0, "pdl": 98.0, "cumulative_volume": 6000.0, "tod_rvol_baseline_volume": 3000.0},
            {"ltp": 24100.0, "previous_close": 24000.0},
            {"ltp": 39100.0, "previous_close": 39000.0},
            {"ltp": 107.0, "previous_close": 105.0, "oi": 105000, "previous_oi": 100000},
            recent_1m_bars=[low_bar, candle],
            current_price=105.2,
        )
        assert sig is not None
        assert sig.entry_price == pytest.approx(105.20)
        assert sig.stop_loss == pytest.approx(103.95)
        assert sig.target_1 == pytest.approx(105.20 + 2.0 * (105.20 - 103.95))
        assert sig.metadata["nifty_sector_name"] == "Nifty IT"
        assert sig.metadata["min_target"] > sig.entry_price
        assert sig.metadata["projected_net_profit_at_target"] > 0
        assert sig.metadata["projected_charges_at_target"] > 0
        assert sig.metadata["projected_net_loss_at_stop"] > 0

        # 3. Digest with only_if_new=True emits once (within valid_until 09:45), then suppresses until a new signal arrives.
        r1 = await build_top_opportunities_report(
            trading_day=_DAY,
            now_dt=datetime(2026, 12, 21, 9, 40, tzinfo=IST),
            settings=settings,
            repository=repo,
            price_provider=lambda _k: 105.2,
            only_if_new=True,
        )
        assert r1["has_new_signals"] is True
        assert [i["symbol"] for i in r1["items"]] == ["ALPHA"]

        r2 = await build_top_opportunities_report(
            trading_day=_DAY,
            now_dt=datetime(2026, 12, 21, 9, 42, tzinfo=IST),
            settings=settings,
            repository=repo,
            price_provider=lambda _k: 105.2,
            only_if_new=True,
        )
        assert r2["has_new_signals"] is False and r2["items"] == []

        # /top (only_if_new=False) STILL returns ALPHA while within valid_until (09:45)...
        r_cmd = await build_top_opportunities_report(
            trading_day=_DAY,
            now_dt=datetime(2026, 12, 21, 9, 44, tzinfo=IST),
            settings=settings,
            repository=repo,
            price_provider=lambda _k: 105.2,
            only_if_new=False,
        )
        assert [i["symbol"] for i in r_cmd["items"]] == ["ALPHA"]

        # ...and excludes ALPHA once valid_until has passed!
        r_expired = await build_top_opportunities_report(
            trading_day=_DAY,
            now_dt=datetime(2026, 12, 21, 9, 46, tzinfo=IST),
            settings=settings,
            repository=repo,
            price_provider=lambda _k: 105.2,
            only_if_new=False,
        )
        assert r_expired["items"] == []
    finally:
        await db.close()


def test_rank_excludes_expired_valid_until_and_ignores_shadow_gates_before_rvol() -> None:
    settings = _settings()
    now_dt = datetime(2026, 12, 21, 10, 0, tzinfo=IST)

    # Expired at 09:52 (must be excluded even though price is favorable/unchanged).
    expired_sig = Signal(
        id="exp-1",
        timestamp=datetime(2026, 12, 21, 9, 42, tzinfo=IST),
        trading_day=_DAY,
        section=Section.INTRADAY,
        symbol="EXPIRED",
        instrument_key="NSE_EQ|EXPIRED",
        direction=Direction.BEARISH,
        timeframe="1m",
        score=-4,
        entry_price=100.0,
        stop_loss=102.0,
        target_1=96.0,
        suggested_qty=50,
        metadata={"valid_until": datetime(2026, 12, 21, 9, 52, tzinfo=IST).isoformat(), "rvol": 3.0},
    )
    # Expired but TAKEN -> stays visible.
    taken_expired = Signal(
        id="exp-taken",
        timestamp=datetime(2026, 12, 21, 9, 42, tzinfo=IST),
        trading_day=_DAY,
        section=Section.INTRADAY,
        symbol="TAKENEXP",
        instrument_key="NSE_EQ|TAKENEXP",
        direction=Direction.BULLISH,
        timeframe="1m",
        score=4,
        entry_price=100.0,
        stop_loss=98.0,
        target_1=104.0,
        suggested_qty=50,
        status=SignalStatus.TAKEN,
        metadata={"valid_until": datetime(2026, 12, 21, 9, 52, tzinfo=IST).isoformat(), "rvol": 2.0},
    )
    # Low RVOL (0.34x) with 9 passed SHADOW gates must NOT beat high RVOL (2.46x) with 6 passed SHADOW gates.
    low_vol_shadow = Signal(
        id="sh-low",
        timestamp=datetime(2026, 12, 21, 9, 55, tzinfo=IST),
        trading_day=_DAY,
        section=Section.INTRADAY,
        symbol="LOWVOL",
        instrument_key="NSE_EQ|LOWVOL",
        direction=Direction.BEARISH,
        timeframe="1m",
        score=-4,
        entry_price=100.0,
        stop_loss=102.0,
        target_1=96.0,
        suggested_qty=50,
        metadata={
            "valid_until": datetime(2026, 12, 21, 10, 5, tzinfo=IST).isoformat(),
            "rvol": 0.34,
            "gates": {f"G{i}": {"passed": i < 9, "mode": "shadow"} for i in range(12)},
        },
    )
    high_vol_shadow = Signal(
        id="sh-high",
        timestamp=datetime(2026, 12, 21, 9, 55, tzinfo=IST),
        trading_day=_DAY,
        section=Section.INTRADAY,
        symbol="HIGHVOL",
        instrument_key="NSE_EQ|HIGHVOL",
        direction=Direction.BULLISH,
        timeframe="1m",
        score=4,
        entry_price=100.0,
        stop_loss=98.0,
        target_1=104.0,
        suggested_qty=50,
        metadata={
            "valid_until": datetime(2026, 12, 21, 10, 5, tzinfo=IST).isoformat(),
            "rvol": 2.46,
            "gates": {f"G{i}": {"passed": i < 6, "mode": "shadow"} for i in range(12)},
        },
    )
    ranked = rank_top_opportunities(
        [expired_sig, low_vol_shadow, taken_expired, high_vol_shadow],
        settings=settings,
        price_provider=lambda _k: 100.0,
        now_dt=now_dt,
        limit=10,
    )
    assert [r["symbol"] for r in ranked] == ["HIGHVOL", "TAKENEXP", "LOWVOL"]


def test_rank_measures_chase_from_trigger_level_entry_with_legacy_fallback() -> None:
    from alerts.formatter import format_intraday_alert

    settings = _settings(INTRADAY_MAX_CHASE_R="0.3")
    # Bullish: trigger_level_entry=100.0, stop=98.0 (chase risk=2.0).
    # Signal fired at live price 100.6 (0.30R past trigger_level_entry), so entry_price=100.6.
    # At current price 101.0: 0.50R past trigger_level_entry (>0.3R -> MUST be excluded),
    # even though only 0.154R past entry_price 100.6!
    bull_too_far = Signal(
        id="r-bull-far",
        timestamp=datetime(2026, 12, 21, 9, 35, tzinfo=IST),
        trading_day=_DAY,
        section=Section.INTRADAY,
        symbol="BULLFAR",
        instrument_key="NSE_EQ|BULLFAR",
        direction=Direction.BULLISH,
        timeframe="1m",
        score=5,
        entry_price=100.6,
        stop_loss=98.0,
        target_1=105.8,
        suggested_qty=100,
        metadata={"trigger_level_entry": 100.0, "current_price": 100.6, "rvol": 2.0},
    )
    # Exact boundary 100.6 is 0.30R past trigger_level_entry 100.0 -> allowed.
    bull_ok = Signal(
        id="r-bull-ok",
        timestamp=datetime(2026, 12, 21, 9, 35, tzinfo=IST),
        trading_day=_DAY,
        section=Section.INTRADAY,
        symbol="BULLOK",
        instrument_key="NSE_EQ|BULLOK",
        direction=Direction.BULLISH,
        timeframe="1m",
        score=5,
        entry_price=100.6,
        stop_loss=98.0,
        target_1=105.8,
        suggested_qty=100,
        metadata={"trigger_level_entry": 100.0, "current_price": 100.6, "rvol": 2.0},
    )
    # Bearish mirror: trigger_level_entry=100.0, stop=102.0, entry_price=99.4.
    # Current price 99.0 is 0.50R past breakout (>0.3R -> excluded).
    bear_too_far = Signal(
        id="r-bear-far",
        timestamp=datetime(2026, 12, 21, 9, 35, tzinfo=IST),
        trading_day=_DAY,
        section=Section.INTRADAY,
        symbol="BEARFAR",
        instrument_key="NSE_EQ|BEARFAR",
        direction=Direction.BEARISH,
        timeframe="1m",
        score=-5,
        entry_price=99.4,
        stop_loss=102.0,
        target_1=94.2,
        suggested_qty=100,
        metadata={"trigger_level_entry": 100.0, "current_price": 99.4, "rvol": 2.0},
    )
    # Legacy signal without trigger_level_entry falls back to entry_price=100.6 (101.0 is 0.154R <= 0.3R -> allowed).
    legacy = _sig("r-legacy", "LEGACY", 100.6, 98.0, 105.8, 100)

    ranked = rank_top_opportunities(
        [bull_too_far, bull_ok, bear_too_far, legacy],
        settings=settings,
        price_provider={
            "NSE_EQ|BULLFAR": 101.0,
            "NSE_EQ|BULLOK": 100.6,
            "NSE_EQ|BEARFAR": 99.0,
            "NSE_EQ|LEGACY": 101.0,
        }.get,
        limit=10,
    )
    assert [r["symbol"] for r in ranked] == ["BULLOK", "LEGACY"]
    by_sym = {r["symbol"]: r for r in ranked}
    assert by_sym["BULLOK"]["distance_from_entry_r"] == pytest.approx(0.3)

    alert_text = format_intraday_alert(bull_ok)
    assert "past breakout level)" in alert_text
    assert "from entry" not in alert_text
