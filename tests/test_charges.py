"""Unit tests for pure Decimal Zerodha charges model and minimum break-even target solver."""

from __future__ import annotations

from decimal import Decimal

import pytest

from common.errors import DataValidationError
from common.models import Direction
from config import load_settings
from risk.charges import (
    ChargesRates,
    OptionLegRoundTrip,
    calculate_equity_intraday_charges,
    calculate_min_target,
    calculate_option_basket_charges,
    calculate_option_round_trip_charges,
    charges_rates_from_settings,
    infer_exchange_from_instrument_key,
    round_inr,
)


def test_min_target_acceptance_long_and_short() -> None:
    # Long: qty 100, entry 1000.00, tick 0.05, default min net 0
    long_res = calculate_min_target(Direction.BULLISH, "1000.00", 100, "0.05")
    assert long_res.min_target == Decimal("1000.85")
    assert round_inr(long_res.breakdown.total_charges) == Decimal("82.71")
    assert round_inr(long_res.breakdown.net_pnl) == Decimal("2.29")

    # One tick worse (1000.80) gives negative net P&L
    long_worse = calculate_equity_intraday_charges(Direction.BULLISH, "1000.00", "1000.80", 100)
    assert long_worse.net_pnl < Decimal("0")

    # Short: qty 100, entry 1000.00, tick 0.05, default min net 0
    short_res = calculate_min_target(Direction.BEARISH, "1000.00", 100, "0.05")
    assert short_res.min_target == Decimal("999.15")
    assert round_inr(short_res.breakdown.total_charges) == Decimal("82.68")
    assert round_inr(short_res.breakdown.net_pnl) == Decimal("2.32")

    # One tick worse (999.20) gives negative net P&L
    short_worse = calculate_equity_intraday_charges(Direction.BEARISH, "1000.00", "999.20", 100)
    assert short_worse.net_pnl < Decimal("0")


def test_bearish_stt_is_on_entry_value_and_brokerage_depends_on_qty() -> None:
    # Bearish: entry=1000 (sell), exit=900 (buy) -> STT = 0.025% of 1000*100 = 25.00, stamp = 0.003% of 900*100 = 2.70
    bear = calculate_equity_intraday_charges(Direction.BEARISH, "1000", "900", 100)
    assert bear.sell_value == Decimal("100000")
    assert bear.buy_value == Decimal("90000")
    assert bear.stt == Decimal("25.00000")
    assert bear.stamp_duty == Decimal("2.70000")
    assert bear.gross_pnl == Decimal("10000")

    # Bullish: entry=1000 (buy), exit=1100 (sell) -> STT on exit value 1100*100, stamp on entry value 1000*100
    bull = calculate_equity_intraday_charges(Direction.BULLISH, "1000", "1100", 100)
    assert bull.buy_value == Decimal("100000")
    assert bull.sell_value == Decimal("110000")
    assert bull.stt == Decimal("27.50000")
    assert bull.stamp_duty == Decimal("3.00000")

    # Small quantity uses 0.03% brokerage (Rs 0.30/share), higher per-share than Rs 20 cap at qty 100 (Rs 0.20/share).
    small_bd = calculate_equity_intraday_charges(Direction.BULLISH, "1000", "1001", 1)
    assert small_bd.buy_brokerage == Decimal("0.3000")
    assert small_bd.sell_brokerage == Decimal("0.3003")
    small_mt = calculate_min_target(Direction.BULLISH, "1000", 1, "0.05")
    large_mt = calculate_min_target(Direction.BULLISH, "1000", 100, "0.05")
    assert small_mt.min_target > large_mt.min_target
    assert small_mt.min_target == Decimal("1001.10")
    assert calculate_equity_intraday_charges(Direction.BULLISH, "1000", "1001.05", 1).net_pnl < Decimal("0")


def test_min_target_rounding_for_non_tick_entry_and_custom_min_profit() -> None:
    # Entry 1000.03 with tick 0.05 rounds UP to 1000.05 for bullish, DOWN to 1000.00 for bearish.
    mt_bull = calculate_min_target(Direction.BULLISH, "1000.03", 100, "0.05", min_net_profit="50")
    assert mt_bull.min_target % Decimal("0.05") == Decimal("0")
    assert mt_bull.breakdown.net_pnl >= Decimal("50")
    assert calculate_equity_intraday_charges(
        Direction.BULLISH, "1000.03", mt_bull.min_target - Decimal("0.05"), 100
    ).net_pnl < Decimal("50")

    mt_bear = calculate_min_target(Direction.BEARISH, "1000.03", 100, "0.05", min_net_profit="50")
    assert mt_bear.min_target % Decimal("0.05") == Decimal("0")
    assert mt_bear.breakdown.net_pnl >= Decimal("50")
    assert calculate_equity_intraday_charges(
        Direction.BEARISH, "1000.03", mt_bear.min_target + Decimal("0.05"), 100
    ).net_pnl < Decimal("50")

    # Zero-charge config yields exact rounded entry tick when min_net_profit=0
    zero_rates = ChargesRates(
        equity_brokerage_pct=0,
        equity_brokerage_cap_inr=0,
        equity_stt_pct=0,
        equity_transaction_pct=0,
        sebi_per_crore_inr=0,
        ipft_per_crore_inr=0,
        stamp_duty_pct=0,
        gst_pct=0,
    )
    assert calculate_min_target(Direction.BULLISH, "1000.03", 10, "0.05", rates=zero_rates).min_target == Decimal("1000.05")
    assert calculate_min_target(Direction.BEARISH, "1000.03", 10, "0.05", rates=zero_rates).min_target == Decimal("1000.00")


def test_options_nse_bse_ipft_exercise_and_basket() -> None:
    # Standard long option round trip on NSE: buy @ 100, sell @ 120, qty 50
    nse = calculate_option_round_trip_charges("BUY", "100", "120", 50, exchange="NSE")
    assert nse.brokerage == Decimal("40")
    assert nse.buy_value == Decimal("5000")
    assert nse.sell_value == Decimal("6000")
    assert nse.turnover == Decimal("11000")
    assert nse.stt == Decimal("6000") * Decimal("0.0015")
    assert nse.transaction_charges == Decimal("11000") * Decimal("0.0003553")
    assert nse.sebi_charges == Decimal("11000") * Decimal("10") / Decimal("10000000")
    assert nse.ipft_charges == Decimal("11000") * Decimal("0.01") / Decimal("10000000")
    assert nse.stamp_duty == Decimal("5000") * Decimal("0.00003")
    assert nse.gst == Decimal("0.18") * (nse.brokerage + nse.transaction_charges + nse.sebi_charges + nse.ipft_charges)
    assert nse.gross_pnl == Decimal("1000")
    assert nse.net_pnl == nse.gross_pnl - nse.total_charges

    # BSE: lower txn rate (0.0325%) and NO IPFT (0)
    bse = calculate_option_round_trip_charges("BUY", "100", "120", 50, exchange="BSE")
    assert bse.ipft_charges == Decimal("0")
    assert bse.transaction_charges == Decimal("11000") * Decimal("0.000325")
    assert bse.total_charges < nse.total_charges

    # Short option round trip: STT on entry sell premium!
    short_opt = calculate_option_round_trip_charges("SELL", "100", "40", 50, exchange="NSE")
    assert short_opt.sell_value == Decimal("5000")
    assert short_opt.buy_value == Decimal("2000")
    assert short_opt.stt == Decimal("5000") * Decimal("0.0015")
    assert short_opt.stamp_duty == Decimal("2000") * Decimal("0.00003")
    assert short_opt.gross_pnl == Decimal("3000")

    # Exercised long option: 1 brokerage order, STT on intrinsic value
    ex = calculate_option_round_trip_charges(
        "BUY", "100", "0", 50, exchange="NSE", exercised=True, intrinsic_value_per_unit="150"
    )
    assert ex.brokerage == Decimal("20")
    assert ex.stt == Decimal("7500") * Decimal("0.0015")
    assert ex.gross_pnl == Decimal("2500")

    # Basket sums legs accurately
    basket = calculate_option_basket_charges(
        [
            OptionLegRoundTrip("BUY", "15", "10", 50, exchange="NSE"),
            OptionLegRoundTrip("SELL", "55", "40", 50, exchange="NSE"),
        ]
    )
    assert basket.brokerage == Decimal("80")
    assert basket.gross_pnl == Decimal("500")

    # Exchange inference helper
    assert infer_exchange_from_instrument_key("NSE_FO|12345") == "NSE"
    assert infer_exchange_from_instrument_key("BSE_FO|12345") == "BSE"
    assert infer_exchange_from_instrument_key(None) == "NSE"


def test_charges_validation_and_settings_conversion() -> None:
    settings = load_settings(
        {
            "UPSTOX_ACCESS_TOKEN": "tok",
            "UPSTOX_TOKEN_EXPIRES_AT": "2027-01-15T03:30:00+05:30",
            "TELEGRAM_BOT_TOKEN": "123456:ABCDEFGHijklmnopqrstuvwxyz12345",
            "TELEGRAM_CHAT_ID": "999999",
            "CHARGES_EQUITY_STT_PCT": "0.05",
        }
    )
    rates = charges_rates_from_settings(settings)
    assert rates.equity_stt_pct == Decimal("0.05")

    with pytest.raises(DataValidationError):
        calculate_option_round_trip_charges("SELL", "100", "0", 50, exercised=True, intrinsic_value_per_unit="10")
    with pytest.raises(DataValidationError):
        calculate_option_round_trip_charges("BUY", "100", "120", 50, exchange="MCX")
    with pytest.raises(DataValidationError):
        calculate_equity_intraday_charges(Direction.BULLISH, "100", "105", 0)
    with pytest.raises(DataValidationError):
        calculate_min_target(Direction.BEARISH, "10", 10, "0.05", min_net_profit="500")
