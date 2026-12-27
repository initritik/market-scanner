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
        "gates": {"MOCK_GATE": {"passed": True, "value": 1.0, "reason": "ok"}},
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
        "gates": {"MOCK_GATE": {"passed": False, "value": 0.1, "reason": "fail"}},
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
    assert report["by_gate"]["MOCK_GATE"]["passed"]["expectancy_net_r"] == pytest.approx(live_details["net_r"])
    assert report["by_gate"]["MOCK_GATE"]["failed"]["expectancy_net_r"] < 0
    assert report["by_gate"]["MOCK_GATE"]["delta_net_r"] > 2.5

    text = format_candidate_report(report)
    assert "SAMPLE TOO SMALL" in text
    assert "MOCK_GATE:" in text
    assert "PASS[" in text and "FAIL[" in text
