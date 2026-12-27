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
    status: SignalStatus = SignalStatus.GENERATED,
    current_price: float | None = None,
) -> Signal:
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
        metadata={
            "rvol": rvol,
            "current_price": entry if current_price is None else current_price,
        },
    )


def test_rank_filters_invalid_sorts_by_net_profit_ties_score_rvol_and_caps_at_3() -> None:
    settings = _settings()
    # Wider stop (2%) gets full Rs 1000 risk -> ~Rs 1917 net profit at 1:2 target
    wide = _sig("s-wide", "WIDE", 1000.0, 980.0, 1040.0, 50, score=4, rvol=1.6)
    # Tighter stop (0.5%) capped at Rs 1,00,000 position (100 shares) -> Rs 500 risk -> ~Rs 917 net profit
    tight = _sig("s-tight", "TIGHT", 1000.0, 995.0, 1010.0, 100, score=5, rvol=3.5)
    # Tie on net profit with wide: higher |score| wins (bearish -5 beats bullish +4)
    wide_tie_score = _sig(
        "s-tie-score", "TIESCORE", 1000.0, 1020.0, 960.0, 50, direction=Direction.BEARISH, score=-5, rvol=1.5
    )
    # Tie on net profit AND |score| with wide: higher RVOL wins
    wide_tie_rvol = _sig("s-tie-rvol", "TIEREVOL", 1000.0, 980.0, 1040.0, 50, score=4, rvol=2.9)
    # Invalid signals (must be excluded):
    past_stop = _sig("s-sl", "PASTSL", 1000.0, 980.0, 1040.0, 50)
    past_tgt = _sig("s-tgt", "PASTTGT", 1000.0, 980.0, 1040.0, 50)
    chased = _sig("s-ch", "CHASED", 1000.0, 980.0, 1040.0, 50)  # 0.3R = 1006; 1007 is > 0.3R
    ignored = _sig("s-ig", "IGNORED", 1000.0, 980.0, 1040.0, 50, status=SignalStatus.IGNORED)

    prices = {
        "NSE_EQ|WIDE": 1002.0,
        "NSE_EQ|TIGHT": 1000.5,
        "NSE_EQ|TIESCORE": 998.0,
        "NSE_EQ|TIEREVOL": 1001.0,
        "NSE_EQ|PASTSL": 980.0,
        "NSE_EQ|PASTTGT": 1040.0,
        "NSE_EQ|CHASED": 1007.0,
        "NSE_EQ|IGNORED": 1001.0,
    }
    ranked = rank_top_opportunities(
        [tight, wide, wide_tie_rvol, wide_tie_score, past_stop, past_tgt, chased, ignored],
        settings=settings,
        price_provider=prices.get,
        limit=3,
    )
    assert len(ranked) == 3
    # TIESCORE (bearish STT on 1000 vs bullish on 1040 slightly higher net profit + score 5) is #1;
    # TIEREVOL beats WIDE on RVOL tie-break; TIGHT drops to #4 (excluded by limit=3).
    assert [r["symbol"] for r in ranked] == ["TIESCORE", "TIEREVOL", "WIDE"]
    assert ranked[0]["stop_pct"] == pytest.approx(2.0)
    assert ranked[0]["target_distance_pct"] == pytest.approx(4.0)
    assert ranked[0]["net_profit_at_target"] > ranked[1]["net_profit_at_target"]

    # Confirm rendered message avoids "best" / "most likely" and shows stop % & target dist %
    msg = format_top_opportunities({"trading_day": _DAY.isoformat(), "items": ranked})
    assert "best" not in msg.lower()
    assert "most likely" not in msg.lower()
    assert "2.00%" in msg and "4.00%" in msg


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

        # 3. Digest with only_if_new=True emits once, then suppresses until a new signal arrives.
        r1 = await build_top_opportunities_report(
            trading_day=_DAY,
            now_dt=datetime(2026, 12, 21, 9, 45, tzinfo=IST),
            settings=settings,
            repository=repo,
            price_provider=lambda _k: 105.2,
            only_if_new=True,
        )
        assert r1["has_new_signals"] is True
        assert [i["symbol"] for i in r1["items"]] == ["ALPHA"]

        r2 = await build_top_opportunities_report(
            trading_day=_DAY,
            now_dt=datetime(2026, 12, 21, 10, 0, tzinfo=IST),
            settings=settings,
            repository=repo,
            price_provider=lambda _k: 105.2,
            only_if_new=True,
        )
        assert r2["has_new_signals"] is False and r2["items"] == []

        # /top (only_if_new=False) STILL returns ALPHA even though already seen by digest!
        r_cmd = await build_top_opportunities_report(
            trading_day=_DAY,
            now_dt=datetime(2026, 12, 21, 10, 5, tzinfo=IST),
            settings=settings,
            repository=repo,
            price_provider=lambda _k: 105.2,
            only_if_new=False,
        )
        assert [i["symbol"] for i in r_cmd["items"]] == ["ALPHA"]
    finally:
        await db.close()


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
