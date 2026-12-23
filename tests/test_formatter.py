"""Tests for centralized Telegram HTML alert formatting."""

from __future__ import annotations

import copy
from datetime import date, datetime

from alerts.formatter import (
    TELEGRAM_MAX_MESSAGE_LENGTH,
    format_daily_summary,
    format_fno_alert,
    format_intraday_alert,
    format_positions,
    format_squareoff_reminder,
    format_status,
    format_swing_alert,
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
    assert "Alert Time: 09:45 IST | Breakout Time: N/A | Sector: Nifty Auto" in text
    assert "Current Price: N/A (N/A from entry)" in text
    assert "Entry Trigger: <b>₹3,000.50</b>" in text
    assert "VWAP / ATP: ₹2,990.25" in text
    assert "Stop-Loss: ₹2,980.00" in text
    assert "Target (1:2): ₹3,041.50" in text
    assert "RVOL: 1.85x" in text
    # Null values MUST show N/A, never 0
    assert "Futures OI: N/A" in text
    assert "OI Change: N/A" in text
    assert "Position Value: ₹1,44,024.00" in text
    assert "&lt;limit&gt;" in text
    assert "No order has been placed." in text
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
    assert "Current Price: ₹4,494.50 (+0.15R from entry)" in text_both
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
