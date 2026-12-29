"""Tests for centralized Telegram HTML alert formatting."""

from __future__ import annotations

import copy
from datetime import date, datetime

from alerts.formatter import (
    TELEGRAM_MAX_MESSAGE_LENGTH,
    _clamp_for_single_message,
    format_daily_summary,
    format_fno_alert,
    format_intraday_alert,
    format_positions,
    format_squareoff_reminder,
    format_status,
    format_swing_alert,
    format_top_opportunities,
    split_telegram_message,
)
from common.clock import IST
from common.models import ActiveTrade, Direction, Section, Signal


def test_format_intraday_alert_escaping_and_null_handling() -> None:
    sig = Signal(
        id="sig-intra-1",
        timestamp=datetime(2026, 12, 21, 9, 45, tzinfo=IST),
        trading_day=date(2026, 12, 21),
        section=Section.INTRADAY,
        symbol="M&M",
        instrument_key="NSE_EQ|M&M",
        direction=Direction.BULLISH,
        timeframe="15m",
        score=5,
        entry_price=3000.5,
        stop_loss=2980.0,
        target_1=3041.5,
        target_2=None,
        suggested_qty=48,
        metadata={
            "atp": 2990.25,
            "rvol": 1.85,
            "futures_oi": None,
            "futures_oi_change": None,
            "sector_concentration": {"sector": "Nifty Auto", "warning": True, "message": "2 open in Auto <limit>"},
        },
    )
    before = copy.deepcopy(sig.metadata)
    text = format_intraday_alert(sig)

    assert sig.metadata == before  # formatting never mutates data
    assert "🟢 <b>BULLISH SETUP: M&amp;M</b> (Score: +5/5)" in text
    assert "Alert Time: 09:45 IST | Breakout Time: N/A\n" in text
    assert "<b>Nifty Sector: Nifty Auto (N/A)</b>" in text
    assert "Current Price: N/A (N/A past breakout level)" in text
    assert "<b>Entry Trigger: ₹3,000.50</b>" in text
    assert "Valid until 09:55, cancel if stop price trades first" in text
    assert "VWAP / ATP: ₹2,990.25" in text
    assert "<b>Stop-Loss: ₹2,980.00</b>" in text
    assert "<b>Minimum Target (no-loss after charges, projected):" in text
    assert "[SELL at or above]</b>" in text
    assert "<b>Target (1:2): ₹3,041.50</b>" in text
    assert "<b>Net profit at Target (projected):" in text
    assert "(charges ₹" in text
    assert "Net loss at Stop-Loss (projected):" in text
    assert "(including charges)" in text
    assert "<b>RVOL: 1.85x</b>" in text
    # Null values MUST show N/A, never 0
    assert "Futures OI: N/A" in text
    assert "OI Change: N/A" in text
    assert "Position Value: ₹1,44,024.00" in text
    assert "&lt;limit&gt;" in text
    assert "Charges exclude slippage." in text
    assert "No order has been placed." in text
    assert len(text) <= TELEGRAM_MAX_MESSAGE_LENGTH


def test_format_intraday_alert_bearish_bold_rows_and_escaping() -> None:
    sig = Signal(
        id="sig-intra-bear",
        timestamp=datetime(2026, 12, 21, 9, 45, tzinfo=IST),
        trading_day=date(2026, 12, 21),
        section=Section.INTRADAY,
        symbol="ONGC",
        instrument_key="NSE_EQ|ONGC",
        direction=Direction.BEARISH,
        timeframe="1m",
        score=-5,
        entry_price=1000.0,
        stop_loss=1010.0,
        target_1=980.0,
        target_2=None,
        suggested_qty=100,
        metadata={
            "atp": 1005.0,
            "rvol": 2.3,
            "nifty_sector_name": "Nifty Oil & Gas",
            "sector_alignment": "RED",
            "tick_size": 0.05,
        },
    )
    text = format_intraday_alert(sig)
    assert "<b>Nifty Sector: Nifty Oil &amp; Gas (RED)</b>" in text
    assert "<b>Entry Trigger: ₹1,000.00</b>" in text
    assert "<b>Stop-Loss: ₹1,010.00</b>" in text
    assert "<b>Minimum Target (no-loss after charges, projected): ₹999.15  [BUY BACK at or below]</b>" in text
    assert "<b>Target (1:2): ₹980.00</b>" in text
    assert "<b>Net profit at Target (projected):" in text
    assert "<b>RVOL: 2.30x</b>" in text
    assert "Charges exclude slippage." in text


def test_clamp_for_single_message_preserves_valid_html() -> None:
    # Single oversized bold line with entities must stay <= max_length with balanced tags and intact entities.
    long_bold = "<b>" + ("A &amp; B " * 600) + "</b>"
    clamped = _clamp_for_single_message(long_bold, max_length=200)
    assert len(clamped) <= 200
    assert clamped.startswith("<b>")
    assert "</b>" in clamped
    assert clamped.count("<b>") == clamped.count("</b>")
    assert clamped.count("<i>") == clamped.count("</i>")
    # Verify no trailing partial tag or entity fragment before closing tag.
    prefix_before_close = clamped.split("</b>")[0]
    assert not prefix_before_close.endswith(("<", "</", "&", "&a", "&am", "&amp"))

    # Multi-line message cuts on line boundary and closes any still-open tags.
    multiline = "\n".join(["<b>Line 1</b>", "<b>Line 2</b>", "<b>Line 3</b>"])
    clamped_ml = _clamp_for_single_message(multiline, max_length=100)
    assert len(clamped_ml) <= 100
    assert clamped_ml.count("<b>") == clamped_ml.count("</b>")
    assert clamped_ml.count("<i>") == clamped_ml.count("</i>")


def test_format_top_opportunities_language_and_caveats() -> None:
    empty_text = format_top_opportunities({"trading_day": "2026-12-21", "items": []})
    assert "TOP OPPORTUNITIES (projected)" in empty_text
    assert "No still-valid intraday opportunities right now." in empty_text

    text = format_top_opportunities(
        {
            "trading_day": "2026-12-21",
            "items": [
                {
                    "symbol": "A&B",
                    "direction": "BULLISH",
                    "score": 5,
                    "score_bucket": "+5",
                    "rvol": 2.4,
                    "current_price": 1001.0,
                    "price_source": "live",
                    "entry_price": 1000.0,
                    "stop_loss": 980.0,
                    "stop_pct": 2.0,
                    "target_1": 1040.0,
                    "target_distance_pct": 4.0,
                    "net_profit_at_target": 1916.5,
                    "target_charges": 83.5,
                    "net_loss_at_stop": 1082.0,
                    "net_rr": 1.77,
                    "historical_score_stats": {
                        "sample_size": 105,
                        "target_hit_rate_pct": 41.9,
                        "avg_net_r": 0.25,
                    },
                }
            ],
        }
    )
    assert "TOP OPPORTUNITIES (projected)" in text
    assert "A&amp;B" in text
    assert "2.00%" in text and "4.00%" in text
    assert "1:1.77" in text
    assert "n=105 triggered" in text
    assert "Target-hit rate 41.9%" in text
    assert "Avg net R +0.25R" in text
    assert "best" not in text.lower()
    assert "most likely" not in text.lower()
    assert "exclude slippage" in text.lower()
    assert len(text) <= TELEGRAM_MAX_MESSAGE_LENGTH


def test_format_intraday_alert_futures_oi_and_position_value() -> None:
    base_kwargs = dict(
        id="sig-intra-oi",
        timestamp=datetime(2026, 12, 21, 9, 45, tzinfo=IST),
        trading_day=date(2026, 12, 21),
        section=Section.INTRADAY,
        symbol="ACUTAAS",
        instrument_key="NSE_EQ|ACUTAAS",
        direction=Direction.BULLISH,
        timeframe="15m",
        score=5,
        entry_price=4492.0,
        stop_loss=4475.6,
        target_1=4524.8,
        target_2=None,
        suggested_qty=22,
    )
    # OI missing while OI change is known -> omit "Futures OI: N/A" line.
    sig_only_change = Signal(
        **base_kwargs,
        metadata={"atp": 4480.0, "rvol": 2.0, "futures_oi": None, "futures_oi_change": 5000},
    )
    text_only_change = format_intraday_alert(sig_only_change)
    assert "Futures OI:" not in text_only_change
    assert "OI Change: 5,000" in text_only_change
    assert "Position Value: ₹98,824.00" in text_only_change

    # Both OI and OI change present -> show both plus timing/chase fields.
    sig_both = Signal(
        **base_kwargs,
        metadata={
            "alert_time": "2026-12-21T09:35:00+05:30",
            "breakout_time": "2026-12-21T09:34:00+05:30",
            "current_price": 4494.5,
            "distance_from_entry_r": 0.1524,
            "atp": 4480.0,
            "rvol": 2.0,
            "futures_oi": 105000,
            "futures_oi_change": 5000,
        },
    )
    text_both = format_intraday_alert(sig_both)
    assert "Alert Time: 09:35 IST | Breakout Time: 09:34 IST" in text_both
    assert "Current Price: ₹4,494.50 (+0.15R past breakout level)" in text_both
    assert "Futures OI: 1,05,000" in text_both
    assert "OI Change: 5,000" in text_both
    assert "Position Value: ₹98,824.00" in text_both

    # OI present while OI change missing -> show OI value and N/A for change.
    sig_only_oi = Signal(
        **base_kwargs,
        metadata={"atp": 4480.0, "rvol": 2.0, "futures_oi": 105000, "futures_oi_change": None},
    )
    text_only_oi = format_intraday_alert(sig_only_oi)
    assert "Futures OI: 1,05,000" in text_only_oi
    assert "OI Change: N/A" in text_only_oi


def test_format_swing_alert_fields() -> None:
    sig = Signal(
        id="sig-sw-1",
        timestamp=datetime(2026, 12, 21, 15, 45, tzinfo=IST),
        trading_day=date(2026, 12, 21),
        section=Section.SWING,
        symbol="HDFCBANK",
        instrument_key="NSE_EQ|HDFCBANK",
        direction=Direction.BULLISH,
        timeframe="1d",
        score=5,
        entry_price=1750.0,
        stop_loss=1700.0,
        target_1=1850.0,
        target_2=1900.0,
        suggested_qty=50,
        metadata={
            "setup_type": "20D_BREAKOUT",
            "entry_range": {"low": 1745.0, "high": 1755.0},
            "atr14": 33.33,
            "rsi14": 64.2,
            "daily_volume": 1_234_567,
            "daily_rvol": 2.1,
            "rs_vs_nifty20_pct": 4.5,
            "rs_vs_sector20_pct": 1.75,
            "suggested_cnc_qty": 50,
            "sector_concentration": {"sector": "Nifty Bank", "warning": False},
        },
    )
    text = format_swing_alert(sig)
    assert "📈 <b>SWING WATCHLIST: HDFCBANK</b> (Score: +5/5)" in text
    assert "Scan Date: 2026-12-21" in text
    assert "Entry Zone: ₹1,745.00 - ₹1,755.00" in text
    assert "Daily Volume: 12,34,567 (RVOL 2.10x)" in text
    assert "Relative Strength: Nifty +4.50% | Sector +1.75%" in text
    assert "Kite CNC Quantity: 50" in text
    assert "Estimated Capital: ₹87,500.00" in text
    assert "Kite Action: CNC Limit + GTT OCO" in text
    assert "No order has been placed." in text


def test_format_fno_alert_buy_first_and_message_splitting() -> None:
    sig = Signal(
        id="sig-fno-1",
        timestamp=datetime(2026, 12, 21, 10, 30, tzinfo=IST),
        trading_day=date(2026, 12, 21),
        section=Section.FNO,
        symbol="NIFTY",
        instrument_key="NSE_INDEX|Nifty 50",
        direction=Direction.BULLISH,
        timeframe="5m",
        score=1,
        entry_price=24000.0,
        stop_loss=None,
        target_1=None,
        target_2=None,
        suggested_qty=50,
        metadata={
            "regime": "HIGH_IV",
            "regime_reasons": {"india_vix": 17.5},
            "strategy_name": "BULL_PUT_CREDIT_SPREAD",
            "expiry": "2026-12-31",
            "pcr": 1.12,
            "iv": 16.4,
            "iv_rank": None,
            "max_call_oi_strike": 24300.0,
            "max_call_oi": 500_000,
            "max_put_oi_strike": 23700.0,
            "max_put_oi": 600_000,
            "max_loss_per_lot": 8000.0,
            "suggested_lots": 1,
            # Intentionally pass SELL first to confirm formatter orders BUY first
            "legs": [
                {
                    "execution_order": 2,
                    "side": "SELL",
                    "trading_symbol": "NIFTY26DEC23800PE",
                    "expiry": "2026-12-31",
                    "strike_price": 23800.0,
                    "option_type": "PE",
                    "lot_size": 50,
                    "quantity": 50,
                    "bid_price": 54.5,
                    "ask_price": 55.0,
                    "delta": -0.27,
                },
                {
                    "execution_order": 1,
                    "side": "BUY",
                    "trading_symbol": "NIFTY26DEC23500PE",
                    "expiry": "2026-12-31",
                    "strike_price": 23500.0,
                    "option_type": "PE",
                    "lot_size": 50,
                    "quantity": 50,
                    "bid_price": 14.9,
                    "ask_price": 15.1,
                    "delta": -0.08,
                },
            ],
        },
    )
    text = format_fno_alert(sig)
    assert "Spot Timestamp (IST): N/A" in text
    assert "IV Rank: N/A" in text
    assert text.index("<b>BUY</b>") < text.index("<b>SELL</b>")
    assert "Manual execution on Kite." in text
    assert "Verify margin requirements on Kite." in text
    assert "No order has been placed." in text

    # 0DTE expiry Iron Condor metadata renders clarified IV label, total max risk, breakevens, and risk rule
    ic_sig = Signal(
        id="sig-fno-ic",
        timestamp=datetime(2026, 12, 29, 10, 0, tzinfo=IST),
        trading_day=date(2026, 12, 29),
        section=Section.FNO,
        symbol="BANKNIFTY",
        instrument_key="NSE_INDEX|Nifty Bank",
        direction=Direction.BULLISH,
        timeframe="5m",
        score=1,
        entry_price=63247.85,
        metadata={
            "regime": "RANGE_BOUND_EXPIRY_DECAY",
            "strategy_name": "IRON_CONDOR",
            "expiry": "2026-12-29",
            "regime_reasons": {"is_expiry_day": True, "india_vix": 13.09},
            "iv": 26.38,
            "max_loss_per_lot": 6637.50,
            "total_max_loss": 6637.50,
            "suggested_lots": 1,
            "max_profit_per_lot": 2362.50,
            "credit_to_width_pct": 26.25,
            "breakeven_low": 62721.25,
            "breakeven_high": 63678.75,
            "management_rule": "Exit if spot breaches a short strike.",
            "legs": [],
        },
    )
    ic_text = format_fno_alert(ic_sig)
    assert "IV (0DTE ATM): 26.38% (inflated near expiry vs VIX)" in ic_text
    assert "Total Max Risk: ₹6,637.50" in ic_text
    assert "credit/width 26.2%" in ic_text or "credit/width 26.3%" in ic_text
    assert "Breakevens: 62721.25 – 63678.75" in ic_text
    assert "Risk Rule: Exit if spot breaches a short strike." in ic_text

    # Intraday alert with >= 2m breakout-to-alert lag clarifies score-crossed vs first breakout time
    lagged = Signal(
        id="sig-intra-lag",
        timestamp=datetime(2026, 12, 29, 10, 11, tzinfo=IST),
        trading_day=date(2026, 12, 29),
        section=Section.INTRADAY,
        symbol="BOSCHLTD",
        instrument_key="NSE_EQ|BOSCH",
        direction=Direction.BULLISH,
        timeframe="1m",
        score=4,
        entry_price=2865.0,
        stop_loss=2820.0,
        target_1=2955.0,
        suggested_qty=17,
        metadata={
            "alert_time": "2026-12-29T10:11:00+05:30",
            "breakout_time": "2026-12-29T10:07:00+05:30",
        },
    )
    lagged_text = format_intraday_alert(lagged)
    assert "Alert Time (score crossed): 10:11 IST | First Breakout: 10:07 IST (+4m lag)" in lagged_text

    # Safe splitting for oversized message
    long_text = "\n".join(f"Line {i}: " + ("X" * 80) for i in range(100))
    chunks = split_telegram_message(long_text, max_length=1000)
    assert len(chunks) > 1
    assert all(len(c) <= 1000 for c in chunks)
    assert "\n".join(chunks) == long_text


def test_squareoff_summary_status_and_positions() -> None:
    assert "No open intraday positions" in format_squareoff_reminder([])
    assert "No open positions." in format_positions([])

    trade = ActiveTrade(
        id="t1",
        signal_id=None,
        section=Section.INTRADAY,
        symbol="INFY",
        instrument_key="NSE_EQ|INFY",
        direction=Direction.BULLISH,
        product="MIS",
        entry_price=1500.0,
        quantity=10,
        stop_loss=1480.0,
        target_1=1540.0,
        live_pnl=250.0,
    )
    sq = format_squareoff_reminder([trade])
    assert "INFY" in sq and "₹250.00" in sq

    pos = format_positions([trade])
    assert "Total Open P&amp;L:</b> ₹250.00" in pos

    summary = format_daily_summary(
        {
            "trading_day": "2026-12-21",
            "intraday_count": 2,
            "swing_count": 1,
            "fno_count": 0,
            "realized_pnl": -500.0,
            "unrealized_pnl": 250.0,
            "total_pnl": -250.0,
            "daily_loss_locked": False,
            "banned_symbols": ["IDEA", "M&MFIN"],
            "daily_stats": {
                "overall": {
                    "signals": 2,
                    "triggered": 1,
                    "not_triggered": 1,
                    "win_rate_pct": 100.0,
                    "avg_r": 1.85,
                    "total_net_r": 1.85,
                    "total_net_pnl_inr": 370.0,
                },
                "by_score": {
                    "+5": {"signals": 2, "triggered": 1, "win_rate_pct": 100.0, "avg_r": 1.85, "total_net_r": 1.85}
                },
                "by_time_bucket": {
                    "09:30": {"signals": 2, "triggered": 1, "win_rate_pct": 100.0, "avg_r": 1.85, "total_net_r": 1.85}
                },
            },
            "rolling_30d_stats": {
                "overall": {
                    "signals": 10,
                    "triggered": 7,
                    "not_triggered": 3,
                    "win_rate_pct": 50.0,
                    "avg_r": 0.42,
                    "total_net_r": 2.94,
                    "total_net_pnl_inr": 588.0,
                },
                "by_score": {},
                "by_time_bucket": {},
            },
        }
    )
    assert "M&amp;MFIN" in summary
    assert "-₹500.00" in summary
    assert "Today Intraday Stats (net of costs)" in summary
    assert "Last 30 Days Intraday Stats (net of costs)" in summary
    assert "By Score:" in summary
    assert "By 15m Time:" in summary
    assert "+1.85R" in summary

    status = format_status(
        {
            "connected": True,
            "feed_age_seconds": 1.2,
            "intraday_safe": True,
            "subscribed_count": 210,
            "open_trades_count": 1,
            "mute_all": False,
            "daily_loss_locked": False,
            "token_expiry_warning": False,
            "ban_list_status": "OK",
            "ban_list_count": 2,
        }
    )
    assert "Feed Age: 1.2s" in status
    assert "Subscribed Instruments: 210" in status
    assert "F&amp;O Ban List: OK (2)" in status


def test_format_intraday_alert_shows_passed_failed_and_na_gates() -> None:
    sig = Signal(
        id="sig-intra-gates",
        timestamp=datetime(2026, 12, 21, 9, 35, tzinfo=IST),
        trading_day=date(2026, 12, 21),
        section=Section.INTRADAY,
        symbol="TCS",
        instrument_key="NSE_EQ|TCS",
        direction=Direction.BULLISH,
        timeframe="1m",
        score=5,
        entry_price=4000.0,
        stop_loss=3970.0,
        target_1=4060.0,
        suggested_qty=25,
        metadata={
            "atp": 3990.0,
            "rvol": 2.1,
            "gates": {
                "MARKET_TREND": {"passed": True, "value": 0.4, "reason": "ok", "mode": "shadow"},
                "DAILY_TREND": {"passed": True, "value": {}, "reason": "ok", "mode": "shadow"},
                "GAP": {"passed": False, "value": 1.1, "reason": "gap_too_large", "mode": "shadow"},
                "SPREAD": {"passed": None, "value": None, "reason": "missing_bid_ask", "mode": "shadow"},
            },
        },
    )
    text = format_intraday_alert(sig)
    assert "Checks: 2 passed, 1 failed, 1 N/A (informational)" in text
    assert "Gates Passed" not in text
    assert "Gates Failed" not in text
    assert "Gates N/A" not in text
    assert "MARKET_TREND" not in text

    import dataclasses

    sig_all_failed = dataclasses.replace(
        sig,
        id="sig-intra-gates-fail",
        metadata={
            "atp": 3990.0,
            "rvol": 2.1,
            "gates": {
                "GAP": {"passed": False, "value": 1.1, "reason": "gap", "mode": "shadow"},
            },
        },
    )
    text_fail = format_intraday_alert(sig_all_failed)
    assert "Checks: 0 passed, 1 failed, 0 N/A (informational)" in text_fail
    assert "Gates Passed" not in text_fail
    assert "Gates Failed" not in text_fail

    sig_enforced = dataclasses.replace(
        sig,
        id="sig-intra-gates-enforced",
        metadata={
            "atp": 3990.0,
            "rvol": 2.1,
            "gates": {
                "MARKET_TREND": {"passed": True, "value": 0.4, "reason": "ok", "mode": "enforce"},
                "DAILY_TREND": {"passed": False, "value": {}, "reason": "fail", "mode": "enforce"},
                "GAP": {"passed": True, "value": 0.2, "reason": "ok", "mode": "shadow"},
                "SPREAD": {"passed": None, "value": None, "reason": "missing", "mode": "shadow"},
            },
        },
    )
    text_enforced = format_intraday_alert(sig_enforced)
    assert "Checks: 2 passed, 1 failed, 1 N/A (1/2 enforced passed)" in text_enforced
