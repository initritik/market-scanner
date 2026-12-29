"""Tests for tools/candidate_report.py parity with live grading and per-gate net R comparison."""

from __future__ import annotations

from datetime import date, datetime
from typing import Any

import pytest

from common.clock import IST
from common.models import Candle, Direction, Section, Signal
from config import load_settings
from jobs.grading import grade_intraday_signal_bars
from tools.candidate_report import evaluate_candidates_report, format_candidate_report


def test_candidate_report_matches_live_grading_and_compares_gates() -> None:
    settings = load_settings(
        {
            "UPSTOX_ACCESS_TOKEN": "tok",
            "UPSTOX_TOKEN_EXPIRES_AT": "2027-01-15T03:30:00+05:30",
            "TELEGRAM_BOT_TOKEN": "123456:ABCDEFGHijklmnopqrstuvwxyz12345",
            "TELEGRAM_CHAT_ID": "999999",
            "INTRADAY_SLIPPAGE_BPS_PER_SIDE": "5.0",
        }
    )
    day = date(2026, 12, 21)
    win_cand: dict[str, Any] = {
        "id": "cand-win",
        "timestamp": datetime(2026, 12, 21, 9, 35, tzinfo=IST),
        "signal_candle_time": datetime(2026, 12, 21, 9, 34, tzinfo=IST),
        "trading_day": day,
        "symbol": "WINCO",
        "instrument_key": "NSE_EQ|WINCO",
        "direction": Direction.BULLISH,
        "score": 5,
        "entry_price": 100.0,
        "trigger_level": 99.95,
        "stop_loss": 98.0,
        "target_1": 104.0,
        "suggested_qty": 100,
        "sector": "Nifty IT",
        "gates": {
            "SCORE_THRESHOLD": {"passed": True, "value": 5, "reason": "ok"},
            "ORB_BREAKOUT": {"passed": True, "value": 1, "reason": "ok"},
            "FRESH_BREAKOUT": {"passed": True, "value": 1.0, "reason": "ok"},
            "MIN_STOP_PCT": {"passed": True, "value": 2.0, "reason": "ok"},
            "CHASE_LIMIT": {"passed": True, "value": 0.05, "reason": "ok"},
            "MOCK_GATE": {"passed": True, "value": 1.0, "reason": "ok"},
        },
        "alerted": True,
        "skip_reason": None,
    }
    loss_cand: dict[str, Any] = {
        "id": "cand-loss",
        "timestamp": datetime(2026, 12, 21, 9, 35, tzinfo=IST),
        "signal_candle_time": datetime(2026, 12, 21, 9, 34, tzinfo=IST),
        "trading_day": day,
        "symbol": "LOSSCO",
        "instrument_key": "NSE_EQ|LOSSCO",
        "direction": Direction.BULLISH,
        "score": 4,
        "entry_price": 100.0,
        "trigger_level": 99.95,
        "stop_loss": 98.0,
        "target_1": 104.0,
        "suggested_qty": 100,
        "sector": "Nifty Bank",
        "gates": {
            "SCORE_THRESHOLD": {"passed": True, "value": 4, "reason": "ok"},
            "ORB_BREAKOUT": {"passed": True, "value": 1, "reason": "ok"},
            "FRESH_BREAKOUT": {"passed": True, "value": 1.0, "reason": "ok"},
            "MIN_STOP_PCT": {"passed": True, "value": 2.0, "reason": "ok"},
            "CHASE_LIMIT": {"passed": True, "value": 0.05, "reason": "ok"},
            "MOCK_GATE": {"passed": False, "value": 0.1, "reason": "fail"},
        },
        "alerted": False,
        "skip_reason": "mock_fail",
    }
    bars = {
        "NSE_EQ|WINCO": [
            Candle("NSE_EQ|WINCO", datetime(2026, 12, 21, 9, 35, tzinfo=IST), "1m", 100.0, 100.5, 99.5, 100.2, 1000),
            Candle("NSE_EQ|WINCO", datetime(2026, 12, 21, 9, 36, tzinfo=IST), "1m", 100.5, 104.5, 100.0, 104.2, 1000),
        ],
        "NSE_EQ|LOSSCO": [
            Candle("NSE_EQ|LOSSCO", datetime(2026, 12, 21, 9, 35, tzinfo=IST), "1m", 100.0, 100.5, 99.5, 100.2, 1000),
            Candle("NSE_EQ|LOSSCO", datetime(2026, 12, 21, 9, 36, tzinfo=IST), "1m", 99.8, 100.0, 97.5, 98.0, 1000),
        ],
    }

    report = evaluate_candidates_report(
        settings=settings,
        candidates=[win_cand, loss_cand],
        intraday_1m_by_key=bars,
        alert_delay_seconds=3.0,
    )
    assert report["total_candidates"] == 2
    assert report["graded_candidates"] == 2
    assert report["alerted"]["wins"] == 1
    assert report["not_alerted"]["losses"] == 1

    # Verify exact parity with live grade_intraday_signal_bars on WINCO.
    live_sig = Signal(
        id="cand-win",
        timestamp=win_cand["timestamp"],
        trading_day=day,
        section=Section.INTRADAY,
        symbol="WINCO",
        instrument_key="NSE_EQ|WINCO",
        direction=Direction.BULLISH,
        timeframe="1m",
        score=5,
        entry_price=100.0,
        stop_loss=98.0,
        target_1=104.0,
        suggested_qty=100,
        alert_sent_at=datetime(2026, 12, 21, 9, 35, 3, tzinfo=IST),
    )
    live_res = grade_intraday_signal_bars(live_sig, bars["NSE_EQ|WINCO"], settings)
    assert live_res is not None
    _, live_details = live_res
    mock_g = report["by_gate"]["MOCK_GATE"]
    assert mock_g["setups_kept"] == 1
    assert mock_g["setups_removed"] == 1
    assert mock_g["triggered"] == 1
    assert mock_g["expectancy_net_r"] == pytest.approx(live_details["net_r"])
    assert mock_g["total_net_r"] == pytest.approx(live_details["net_r"])
    assert mock_g["expectancy_ci_95"] is None  # single trade -> no CI
    assert mock_g["delta_net_r"] is not None and mock_g["delta_net_r"] > 0
    assert mock_g["removal_delta_net_r"] == pytest.approx(mock_g["delta_net_r"])
    assert mock_g["timing_delta_net_r"] == pytest.approx(0.0)
    assert mock_g["sample_too_small"] is True
    assert "do not act" in mock_g["recommendation"]
    assert report["caps_simulated"] is False

    text = format_candidate_report(report)
    assert "SAMPLE TOO SMALL" in text
    assert "Daily and sector signal caps are not simulated" in text
    assert "MOCK_GATE:" in text
    assert "kept=1 removed=1 delayed=0" in text
    assert "split: removal=" in text and "timing=" in text


def test_candidate_report_groups_one_setup_per_day_symbol_direction() -> None:
    settings = load_settings(
        {
            "UPSTOX_ACCESS_TOKEN": "tok",
            "UPSTOX_TOKEN_EXPIRES_AT": "2027-01-15T03:30:00+05:30",
            "TELEGRAM_BOT_TOKEN": "123456:ABCDEFGHijklmnopqrstuvwxyz12345",
            "TELEGRAM_CHAT_ID": "999999",
            "INTRADAY_SLIPPAGE_BPS_PER_SIDE": "0.0",
        }
    )
    day = date(2026, 12, 21)

    def _gates(score_ok: bool, orb_ok: bool = True, fresh_ok: bool = True, stop_ok: bool = True, chase_ok: bool = True) -> dict[str, Any]:
        return {
            "SCORE_THRESHOLD": {"passed": score_ok, "value": 4 if score_ok else 3, "reason": "ok" if score_ok else "low"},
            "ORB_BREAKOUT": {"passed": orb_ok, "value": 1, "reason": "ok"},
            "FRESH_BREAKOUT": {"passed": fresh_ok, "value": 1.0, "reason": "ok"},
            "MIN_STOP_PCT": {"passed": stop_ok, "value": 1.0, "reason": "ok"},
            "CHASE_LIMIT": {"passed": chase_ok, "value": 0.1, "reason": "ok"},
        }

    # Group 1 (ALPHA BULLISH): row 1 fails SCORE_THRESHOLD, row 2 (09:36) passes all 5 -> pick row 2; row 3 (09:37) ignored.
    alpha_1 = {
        "id": "a-1", "timestamp": datetime(2026, 12, 21, 9, 35, tzinfo=IST),
        "signal_candle_time": datetime(2026, 12, 21, 9, 34, tzinfo=IST),
        "trading_day": day, "symbol": "ALPHA", "instrument_key": "NSE_EQ|ALPHA",
        "direction": Direction.BULLISH, "score": 3, "entry_price": 100.0, "trigger_level": 99.95,
        "stop_loss": 98.0, "target_1": 104.0, "suggested_qty": 100, "sector": "Nifty IT",
        "gates": _gates(score_ok=False), "alerted": False, "skip_reason": "below_threshold",
    }
    alpha_2 = {
        **alpha_1, "id": "a-2", "timestamp": datetime(2026, 12, 21, 9, 36, tzinfo=IST),
        "signal_candle_time": datetime(2026, 12, 21, 9, 35, tzinfo=IST),
        "score": 5, "gates": _gates(score_ok=True), "alerted": True, "skip_reason": None,
    }
    alpha_3 = {
        **alpha_2, "id": "a-3", "timestamp": datetime(2026, 12, 21, 9, 37, tzinfo=IST),
        "signal_candle_time": datetime(2026, 12, 21, 9, 36, tzinfo=IST),
        "alerted": False, "skip_reason": "duplicate_alert",
    }
    # Group 2 (BETA BULLISH): neither row passes all 5 -> pick the FIRST row (b-1).
    beta_1 = {
        "id": "b-1", "timestamp": datetime(2026, 12, 21, 9, 35, tzinfo=IST),
        "signal_candle_time": datetime(2026, 12, 21, 9, 34, tzinfo=IST),
        "trading_day": day, "symbol": "BETA", "instrument_key": "NSE_EQ|BETA",
        "direction": Direction.BULLISH, "score": 3, "entry_price": 100.0, "trigger_level": 99.95,
        "stop_loss": 98.0, "target_1": 104.0, "suggested_qty": 100, "sector": "Nifty Bank",
        "gates": _gates(score_ok=False), "alerted": False, "skip_reason": "below_threshold",
    }
    beta_2 = {
        **beta_1, "id": "b-2", "timestamp": datetime(2026, 12, 21, 9, 36, tzinfo=IST),
        "signal_candle_time": datetime(2026, 12, 21, 9, 35, tzinfo=IST),
        "gates": _gates(score_ok=True, chase_ok=False), "skip_reason": "chase_exceeded",
    }

    bars = {
        "NSE_EQ|ALPHA": [
            # 09:35 hits SL -> if row 1 (a-1) were wrongly picked, ALPHA would lose.
            Candle("NSE_EQ|ALPHA", datetime(2026, 12, 21, 9, 35, tzinfo=IST), "1m", 100.0, 100.2, 97.5, 98.0, 1000),
            # 09:36+ triggers and hits target -> a-2 wins.
            Candle("NSE_EQ|ALPHA", datetime(2026, 12, 21, 9, 36, tzinfo=IST), "1m", 100.0, 100.5, 99.5, 100.2, 1000),
            Candle("NSE_EQ|ALPHA", datetime(2026, 12, 21, 9, 37, tzinfo=IST), "1m", 100.5, 104.5, 100.0, 104.2, 1000),
        ],
        "NSE_EQ|BETA": [
            # 09:36 (first full bar after b-1 at 09:35:03) triggers and hits SL (b-1 loses).
            Candle("NSE_EQ|BETA", datetime(2026, 12, 21, 9, 36, tzinfo=IST), "1m", 100.0, 100.2, 97.5, 98.0, 1000),
            # 09:37+ hits target (so if b-2 at 09:36 were wrongly picked, BETA would win).
            Candle("NSE_EQ|BETA", datetime(2026, 12, 21, 9, 37, tzinfo=IST), "1m", 100.0, 104.5, 99.5, 104.2, 1000),
        ],
    }

    report = evaluate_candidates_report(
        settings=settings,
        candidates=[alpha_3, alpha_1, alpha_2, beta_2, beta_1],
        intraday_1m_by_key=bars,
        alert_delay_seconds=3.0,
    )
    assert report["raw_row_count"] == 5
    assert report["setup_count"] == 2
    assert report["graded_candidates"] == 2
    assert report["overall"]["signals"] == 2
    assert report["overall"]["wins"] == 1
    assert report["overall"]["losses"] == 1
    assert report["alerted"]["wins"] == 1
    assert report["not_alerted"]["losses"] == 1

    text = format_candidate_report(report)
    assert "raw_rows=5" in text
    assert "setups=2" in text


def test_candidate_report_simulates_confirm_5m_enforce_mode() -> None:
    settings = load_settings(
        {
            "UPSTOX_ACCESS_TOKEN": "tok",
            "UPSTOX_TOKEN_EXPIRES_AT": "2027-01-15T03:30:00+05:30",
            "TELEGRAM_BOT_TOKEN": "123456:ABCDEFGHijklmnopqrstuvwxyz12345",
            "TELEGRAM_CHAT_ID": "999999",
            "INTRADAY_SLIPPAGE_BPS_PER_SIDE": "0.0",
            "INTRADAY_CONFIRM_5M_MAX_BREAKOUT_AGE_MINUTES": "9",
        }
    )
    day = date(2026, 12, 21)

    def _gates(
        *,
        confirm_5m: bool | None,
        fresh: bool = True,
        age: float = 1.0,
        chase: bool = True,
    ) -> dict[str, Any]:
        return {
            "SCORE_THRESHOLD": {"passed": True, "value": 5, "reason": "ok"},
            "ORB_BREAKOUT": {"passed": True, "value": 1, "reason": "ok"},
            "FRESH_BREAKOUT": {"passed": fresh, "value": age, "reason": "ok" if fresh else "stale"},
            "MIN_STOP_PCT": {"passed": True, "value": 1.0, "reason": "ok"},
            "CHASE_LIMIT": {"passed": chase, "value": 0.1, "reason": "ok" if chase else "chase"},
            "CONFIRM_5M": {"passed": confirm_5m, "value": 105.5 if confirm_5m else None, "reason": "ok"},
        }

    def _row(
        cid: str,
        sym: str,
        minute: int,
        *,
        age: float,
        confirm_5m: bool | None,
        fresh: bool = True,
        chase: bool = True,
        alerted: bool = False,
    ) -> dict[str, Any]:
        return {
            "id": cid,
            "timestamp": datetime(2026, 12, 21, 9, minute, tzinfo=IST),
            "signal_candle_time": datetime(2026, 12, 21, 9, minute - 1, tzinfo=IST),
            "trading_day": day,
            "symbol": sym,
            "instrument_key": f"NSE_EQ|{sym}",
            "direction": Direction.BULLISH,
            "score": 5,
            "entry_price": 100.0,
            "trigger_level": 99.95,
            "stop_loss": 98.0,
            "target_1": 104.0,
            "suggested_qty": 100,
            "sector": "Nifty IT",
            "features": {"breakout_age_minutes": age},
            "gates": _gates(confirm_5m=confirm_5m, fresh=fresh, age=age, chase=chase),
            "alerted": alerted,
            "skip_reason": None if alerted else "test",
        }

    # ALPHA: normal entry (09:31) hits SL; 09:35 CONFIRM_5M fails; 09:36 CONFIRM_5M passes (FRESH=False, age=6<=9) and hits target!
    alpha_1 = _row("a1", "ALPHA", 31, age=1.0, confirm_5m=None, alerted=True)
    alpha_2 = _row("a2", "ALPHA", 35, age=5.0, confirm_5m=False)
    alpha_3 = _row("a3", "ALPHA", 36, age=6.0, confirm_5m=True, fresh=False)

    # BETA: normal entry (09:31) wins; only confirming row (09:41) has age 11 > 9 -> rejected in simulation.
    beta_1 = _row("b1", "BETA", 31, age=1.0, confirm_5m=None, alerted=True)
    beta_2 = _row("b2", "BETA", 41, age=11.0, confirm_5m=True, fresh=False)

    # GAMMA: 09:35 CONFIRM_5M passes but CHASE fails (skipped); 09:36 CONFIRM_5M passes with all other core gates (wins).
    gamma_1 = _row("g1", "GAMMA", 35, age=5.0, confirm_5m=True, chase=False)
    gamma_2 = _row("g2", "GAMMA", 36, age=6.0, confirm_5m=True, fresh=False, chase=True)

    bars = {
        "NSE_EQ|ALPHA": [
            # 09:32 (first full bar after a1 at 09:31:03) hits SL -> normal entry loses.
            Candle("NSE_EQ|ALPHA", datetime(2026, 12, 21, 9, 32, tzinfo=IST), "1m", 100.0, 100.2, 97.5, 98.0, 1000),
            # 09:37+ (first full bar after a3 at 09:36:03) hits target -> simulated entry wins.
            Candle("NSE_EQ|ALPHA", datetime(2026, 12, 21, 9, 37, tzinfo=IST), "1m", 100.0, 100.5, 99.5, 100.2, 1000),
            Candle("NSE_EQ|ALPHA", datetime(2026, 12, 21, 9, 38, tzinfo=IST), "1m", 100.5, 104.5, 100.0, 104.2, 1000),
        ],
        "NSE_EQ|BETA": [
            # 09:32 (first full bar after b1 at 09:31:03) wins.
            Candle("NSE_EQ|BETA", datetime(2026, 12, 21, 9, 32, tzinfo=IST), "1m", 100.0, 104.5, 99.5, 104.2, 1000),
            Candle("NSE_EQ|BETA", datetime(2026, 12, 21, 9, 42, tzinfo=IST), "1m", 100.0, 100.2, 97.5, 98.0, 1000),
        ],
        "NSE_EQ|GAMMA": [
            # 09:36 (after g1 at 09:35:03) hits SL if g1 were wrongly picked.
            Candle("NSE_EQ|GAMMA", datetime(2026, 12, 21, 9, 36, tzinfo=IST), "1m", 100.0, 100.2, 97.5, 98.0, 1000),
            # 09:37+ (after g2 at 09:36:03) hits target -> g2 wins.
            Candle("NSE_EQ|GAMMA", datetime(2026, 12, 21, 9, 37, tzinfo=IST), "1m", 100.0, 100.5, 99.5, 100.2, 1000),
            Candle("NSE_EQ|GAMMA", datetime(2026, 12, 21, 9, 38, tzinfo=IST), "1m", 100.5, 104.5, 100.0, 104.2, 1000),
        ],
    }

    report = evaluate_candidates_report(
        settings=settings,
        candidates=[alpha_1, alpha_2, alpha_3, beta_1, beta_2, gamma_1, gamma_2],
        intraday_1m_by_key=bars,
        alert_delay_seconds=3.0,
    )
    c5 = report["confirm_5m_enforce"]
    # Only ALPHA and BETA are normally alertable (GAMMA never passed all 5 core gates).
    assert c5["total_setups"] == 2
    assert c5["matched_setups"] == 1
    assert c5["rejected_setups"] == 1
    assert c5["graded_setups"] == 1
    # Normal (alertable only): ALPHA loses (09:31), BETA wins (09:31).
    assert c5["normal"]["wins"] == 1 and c5["normal"]["losses"] == 1
    # Simulated CONFIRM_5M enforce (alertable only): ALPHA wins (09:36), BETA rejected (age 11 > 9).
    assert c5["simulated"]["wins"] == 1 and c5["simulated"]["losses"] == 0
    # Matched normal (ALPHA at 09:31): lost.
    assert c5["matched_normal"]["wins"] == 0 and c5["matched_normal"]["losses"] == 1
    assert c5["delta_net_r"] is not None and c5["delta_net_r"] > 0
    assert c5["timing_delta_net_r"] is not None and c5["timing_delta_net_r"] > 0
    # GAMMA is accepted ONLY by the simulation and reported separately.
    sim_only = c5["simulation_only"]
    assert sim_only["setups"] == 1
    assert sim_only["graded_setups"] == 1
    assert sim_only["stats"]["wins"] == 1 and sim_only["stats"]["losses"] == 0
    assert sim_only["keys"] == [{"trading_day": "2026-12-21", "symbol": "GAMMA", "direction": "BULLISH"}]

    text = format_candidate_report(report)
    assert "CONFIRM_5M Enforce Simulation" in text
    assert "alertable setups only" in text
    assert "alertable_matched=1/2" in text
    assert "rejected=1" in text
    assert "Simulation-only (not normally alertable): setups=1" in text


@pytest.mark.asyncio
async def test_candidate_report_excludes_non_alertable_and_simulates_delayed_gate_pass(tmp_path: Path) -> None:
    from pathlib import Path as _Path

    from storage.db import Database
    from storage.repositories import ScannerRepository
    from tools.candidate_report import load_candidates_readonly

    settings = load_settings(
        {
            "UPSTOX_ACCESS_TOKEN": "tok",
            "UPSTOX_TOKEN_EXPIRES_AT": "2027-01-15T03:30:00+05:30",
            "TELEGRAM_BOT_TOKEN": "123456:ABCDEFGHijklmnopqrstuvwxyz12345",
            "TELEGRAM_CHAT_ID": "999999",
            "INTRADAY_SLIPPAGE_BPS_PER_SIDE": "0.0",
        }
    )
    day = date(2026, 12, 21)

    def _row(cid: str, sym: str, minute: int, *, core_ok: bool, mock_ok: bool) -> dict[str, Any]:
        return {
            "id": cid,
            "timestamp": datetime(2026, 12, 21, 9, minute, tzinfo=IST),
            "signal_candle_time": datetime(2026, 12, 21, 9, minute - 1, tzinfo=IST),
            "trading_day": day,
            "symbol": sym,
            "instrument_key": f"NSE_EQ|{sym}",
            "direction": Direction.BULLISH,
            "score": 5 if core_ok else 3,
            "entry_price": 100.0,
            "trigger_level": 99.95,
            "stop_loss": 98.0,
            "target_1": 104.0,
            "suggested_qty": 100,
            "sector": "Nifty IT",
            "gates": {
                "SCORE_THRESHOLD": {"passed": core_ok, "value": 5 if core_ok else 3, "reason": "ok"},
                "ORB_BREAKOUT": {"passed": True, "value": 1, "reason": "ok"},
                "FRESH_BREAKOUT": {"passed": True, "value": 1.0, "reason": "ok"},
                "MIN_STOP_PCT": {"passed": True, "value": 2.0, "reason": "ok"},
                "CHASE_LIMIT": {"passed": True, "value": 0.05, "reason": "ok"},
                "MOCK_GATE": {"passed": mock_ok, "value": 1.0 if mock_ok else 0.0, "reason": "ok" if mock_ok else "fail"},
            },
            "alerted": False,
            "skip_reason": None if core_ok else "below_threshold",
        }

    # Non-alertable setup (never passes SCORE_THRESHOLD) must be excluded from baseline and by_gate.
    non_alert = _row("na-1", "NOALERT", 35, core_ok=False, mock_ok=True)
    # Alertable setup: fails MOCK_GATE at minute 35 (normal entry loses at 09:36), passes at minute 37 (wins at 09:38).
    late_1 = _row("lt-1", "LATEPASS", 35, core_ok=True, mock_ok=False)
    late_2 = _row("lt-2", "LATEPASS", 36, core_ok=True, mock_ok=False)
    late_3 = _row("lt-3", "LATEPASS", 37, core_ok=True, mock_ok=True)

    bars = {
        "NSE_EQ|NOALERT": [
            Candle("NSE_EQ|NOALERT", datetime(2026, 12, 21, 9, 36, tzinfo=IST), "1m", 100.0, 104.5, 99.5, 104.2, 1000),
        ],
        "NSE_EQ|LATEPASS": [
            # 09:36 (after lt-1 at 09:35:03): hits SL -> normal baseline loses.
            Candle("NSE_EQ|LATEPASS", datetime(2026, 12, 21, 9, 36, tzinfo=IST), "1m", 100.0, 100.2, 97.5, 98.0, 1000),
            # 09:38 (after lt-3 at 09:37:03): hits target -> enforce simulation wins.
            Candle("NSE_EQ|LATEPASS", datetime(2026, 12, 21, 9, 38, tzinfo=IST), "1m", 100.0, 104.5, 99.5, 104.2, 1000),
        ],
    }

    report = evaluate_candidates_report(
        settings=settings,
        candidates=[non_alert, late_1, late_2, late_3],
        intraday_1m_by_key=bars,
        alert_delay_seconds=3.0,
    )
    assert report["alertable_setups"] == 1
    assert report["alertable_baseline"]["losses"] == 1
    assert report["alertable_baseline"]["wins"] == 0

    mg = report["by_gate"]["MOCK_GATE"]
    assert mg["setups_kept"] == 1
    assert mg["setups_removed"] == 0
    assert mg["delayed_setups"] == 1
    assert mg["simulated"]["wins"] == 1
    assert mg["simulated"]["losses"] == 0
    assert mg["matched_normal"]["losses"] == 1
    assert mg["removal_delta_net_r"] == pytest.approx(0.0)
    assert mg["timing_delta_net_r"] is not None and mg["timing_delta_net_r"] > 2.5
    assert mg["delta_net_r"] == pytest.approx(mg["timing_delta_net_r"])

    # Verify read-only loader reads candidates without altering the SQLite database file.
    db_file: _Path = tmp_path / "ro_candidates.db"
    db = Database(db_file)
    await db.initialize()
    try:
        repo = ScannerRepository(db)
        assert await repo.record_intraday_candidate({**late_3, "features": {}, "signal_id": None}) is True
    finally:
        await db.close()
    stat_before = (db_file.stat().st_size, db_file.stat().st_mtime_ns)
    loaded = load_candidates_readonly(db_file, start_day=day, end_day=day)
    stat_after = (db_file.stat().st_size, db_file.stat().st_mtime_ns)
    assert len(loaded) == 1 and loaded[0]["symbol"] == "LATEPASS"
    assert stat_after == stat_before
