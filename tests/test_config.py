"""Tests for centralized configuration, clock, errors, and logging."""

from __future__ import annotations

import dataclasses
import logging
from datetime import date, datetime, time, timezone
from decimal import Decimal
from logging.handlers import WatchedFileHandler
from pathlib import Path

import pytest

from common.clock import (
    IST,
    current_trading_date,
    is_weekday,
    now_ist,
    parse_exchange_timestamp,
    to_ist,
)
from common.errors import (
    ConfigurationError,
    DataValidationError,
    InsufficientMarketDataError,
    UpstoxAPIError,
    UpstoxAuthenticationError,
    UpstoxRateLimitError,
)
from common.logging_config import configure_logging
from config import PROJECT_ROOT, Settings, load_settings


def _valid_env(**overrides: str) -> dict[str, str]:
    env = {
        "UPSTOX_ACCESS_TOKEN": "super-secret-upstox-token",
        "UPSTOX_TOKEN_EXPIRES_AT": "2027-01-15T03:30:00+05:30",
        "TELEGRAM_BOT_TOKEN": "123456789:ABCDEFGHijklmnopqrstuvwxyz12345",
        "TELEGRAM_CHAT_ID": "987654321",
        "DATABASE_PATH": "storage/scanner.db",
        "INTRADAY_RISK_INR": "1000",
        "SWING_RISK_INR": "2500",
        "FNO_MAX_LOT_RISK_INR": "2000",
        "DAILY_MAX_LOSS_INR": "3000",
        "FNO_POLL_INTERVAL_SECONDS": "300",
        "UPSTOX_MIN_REQUEST_INTERVAL_SECONDS": "1.1",
        "LOG_LEVEL": "INFO",
    }
    env.update(overrides)
    return env


def test_valid_configuration_and_defaults() -> None:
    settings = load_settings(_valid_env())

    assert isinstance(settings, Settings)
    assert settings.timezone == "Asia/Kolkata"
    assert settings.upstox_token_expires_at.tzinfo == IST
    assert settings.upstox_token_expires_at == datetime(2027, 1, 15, 3, 30, tzinfo=IST)

    # Storage and log paths resolved from project root
    assert settings.database_path == (PROJECT_ROOT / "storage/scanner.db").resolve()
    assert settings.backup_dir == (PROJECT_ROOT / "storage/backups").resolve()
    assert settings.backup_retention_count == 7
    assert settings.min_free_disk_mb == 500.0
    assert settings.log_path == (PROJECT_ROOT / "logs/scanner.log").resolve()

    # Risk
    assert settings.intraday_risk_inr == 1000.0
    assert settings.swing_risk_inr == 2500.0
    assert settings.fno_max_lot_risk_inr == 2000.0
    assert settings.daily_max_loss_inr == 3000.0
    assert settings.max_positions_per_sector == 2
    assert settings.intraday_max_position_value_inr == 100000.0
    assert settings.swing_max_position_value_inr == 100000.0

    # Intraday defaults
    assert settings.intraday_score_threshold == 4
    assert settings.rvol_threshold == 1.5
    assert settings.vwap_buffer_pct == 0.0015
    assert settings.intraday_min_stop_pct == 0.5
    assert settings.intraday_max_chase_r == 0.3
    assert settings.intraday_max_breakout_age_minutes == 5
    assert settings.intraday_max_signals_per_day == 5
    assert settings.intraday_max_signals_before_midday == 0
    assert settings.intraday_max_signals_per_sector_direction == 2
    assert settings.intraday_grading_retry_days == 5
    assert settings.sector_fallback_to_benchmark is True
    assert settings.intraday_rvol_lookback_sessions == 10
    assert settings.intraday_stop_lookback_minutes == 15
    assert settings.intraday_start == time(9, 31)
    assert settings.intraday_end == time(14, 45)
    assert settings.intraday_squareoff_time == time(15, 15)
    assert settings.intraday_slippage_bps_per_side == 5.0
    assert settings.intraday_charges_bps_round_trip == 10.0
    assert settings.intraday_min_net_profit_inr == Decimal("0")
    assert settings.charges_equity_brokerage_pct == Decimal("0.03")
    assert settings.charges_equity_brokerage_cap_inr == Decimal("20")
    assert settings.charges_equity_stt_pct == Decimal("0.025")
    assert settings.charges_equity_transaction_pct == Decimal("0.00307")
    assert settings.charges_sebi_per_crore_inr == Decimal("10")
    assert settings.charges_ipft_per_crore_inr == Decimal("0.01")
    assert settings.charges_stamp_duty_pct == Decimal("0.003")
    assert settings.charges_gst_pct == Decimal("18")
    assert settings.charges_option_brokerage_inr == Decimal("20")
    assert settings.charges_option_stt_pct == Decimal("0.15")
    assert settings.charges_option_nse_transaction_pct == Decimal("0.03553")
    assert settings.charges_option_bse_transaction_pct == Decimal("0.0325")
    assert settings.midday_start == time(11, 30)
    assert settings.midday_end == time(13, 30)

    # Swing defaults
    assert settings.swing_score_threshold == 4
    assert settings.swing_atr_multiplier == 1.5
    assert settings.swing_max_atr_multiplier == 2.0
    assert settings.swing_entry_zone_atr_multiplier == 0.15
    assert settings.max_swing_gap_pct == 2.0
    assert settings.swing_max_holding_sessions == 15

    # F&O defaults
    assert settings.fno_poll_interval_seconds == 300
    assert settings.fno_breakout_cooldown_seconds == 180
    assert settings.fno_vix_cache_seconds == 60.0
    assert settings.fno_priority_queue_size == 500
    assert settings.fno_contract_warmup_time == time(9, 14)
    assert settings.fno_bid_ask_spread_limit_pct == 0.015
    assert settings.fno_min_option_volume == 500
    assert settings.fno_pcr_bullish == 1.25
    assert settings.fno_pcr_bearish == 0.75
    assert settings.fno_high_iv_vix_threshold == 15.0
    assert settings.fno_iv_rank_threshold == 70.0

    # Expiry-day defaults (isolated; disabled by default, loss limits NOT invented)
    assert settings.expiry_alerts_enabled is False
    assert settings.expiry_shadow_mode is False
    assert settings.expiry_max_loss_per_trade_inr is None
    assert settings.expiry_max_loss_per_day_inr is None
    assert settings.expiry_scan_start == time(9, 30)
    assert settings.expiry_scan_end == time(14, 45)
    assert settings.expiry_force_exit_time == time(15, 10)
    assert settings.expiry_outcome_cutoff_time == time(15, 15)
    assert settings.expiry_scan_interval_seconds == 900
    assert settings.expiry_status_interval_seconds == 120
    assert settings.expiry_chain_refresh_seconds == 60
    assert settings.expiry_max_data_age_seconds == 30
    assert settings.expiry_spread_limit_pct == 0.015
    assert settings.expiry_min_option_volume == 500
    assert settings.expiry_min_option_oi == 10_000
    assert settings.expiry_min_top_book_lots == 3
    assert settings.expiry_min_net_rr == 1.5
    assert settings.expiry_valid_until_minutes == 10
    assert settings.expiry_leg_stop_pct == 0.30

    # Runtime defaults
    assert settings.stream_start_time == time(9, 10)
    assert settings.market_open == time(9, 15)
    assert settings.market_close == time(15, 30)
    assert settings.candle_close_grace_seconds == 2.0
    assert settings.intraday_max_alert_age_seconds == 60.0
    assert settings.telegram_send_retries == 3
    assert settings.telegram_retry_base_seconds == 0.5
    assert settings.stream_queue_size == 10_000
    assert settings.eval_queue_size == 10_000
    assert settings.alert_queue_size == 2_000
    assert settings.feed_stale_seconds == 5
    assert settings.api_min_interval_seconds == 1.1
    assert settings.api_timeout_seconds == 10
    assert settings.max_api_retries == 3
    assert settings.log_level == "INFO"


def test_settings_is_immutable() -> None:
    settings = load_settings(_valid_env())
    with pytest.raises(dataclasses.FrozenInstanceError):
        settings.intraday_risk_inr = 500.0  # type: ignore[misc]


def test_secrets_hidden_from_repr() -> None:
    env = _valid_env()
    settings = load_settings(env)
    rendered = repr(settings)
    assert env["UPSTOX_ACCESS_TOKEN"] not in rendered
    assert env["TELEGRAM_BOT_TOKEN"] not in rendered
    assert env["TELEGRAM_CHAT_ID"] not in rendered


@pytest.mark.parametrize(
    "missing_key",
    [
        "UPSTOX_ACCESS_TOKEN",
        "UPSTOX_TOKEN_EXPIRES_AT",
        "TELEGRAM_BOT_TOKEN",
        "TELEGRAM_CHAT_ID",
    ],
)
def test_missing_or_blank_required_tokens(missing_key: str) -> None:
    env = _valid_env()
    del env[missing_key]
    with pytest.raises(ConfigurationError, match=missing_key):
        load_settings(env)

    blank_env = _valid_env(**{missing_key: "   "})
    with pytest.raises(ConfigurationError, match=missing_key):
        load_settings(blank_env)


@pytest.mark.parametrize(
    "bad_date",
    ["not-a-date", "2026-13-45", "15/01/2027", "2027-02-30T09:15:00+05:30"],
)
def test_invalid_token_expiration_dates(bad_date: str) -> None:
    env = _valid_env(UPSTOX_TOKEN_EXPIRES_AT=bad_date)
    with pytest.raises(ConfigurationError, match="UPSTOX_TOKEN_EXPIRES_AT"):
        load_settings(env)


def test_token_expiration_utc_converted_to_ist() -> None:
    settings = load_settings(_valid_env(UPSTOX_TOKEN_EXPIRES_AT="2027-01-15T00:00:00Z"))
    assert settings.upstox_token_expires_at.tzinfo == IST
    assert settings.upstox_token_expires_at == datetime(2027, 1, 15, 5, 30, tzinfo=IST)


@pytest.mark.parametrize("bad_tz", ["UTC", "Asia/Calcutta", "America/New_York", ""])
def test_incorrect_timezone_rejected(bad_tz: str) -> None:
    with pytest.raises(ConfigurationError, match="Asia/Kolkata"):
        load_settings(_valid_env(TIMEZONE=bad_tz))


@pytest.mark.parametrize(
    ("env_key", "bad_value"),
    [
        ("INTRADAY_RISK_INR", "-100"),
        ("INTRADAY_RISK_INR", "0"),
        ("SWING_RISK_INR", "-1"),
        ("SWING_RISK_INR", "0"),
        ("FNO_MAX_LOT_RISK_INR", "-500"),
        ("FNO_MAX_LOT_RISK_INR", "0"),
        ("DAILY_MAX_LOSS_INR", "-3000"),
        ("DAILY_MAX_LOSS_INR", "0"),
        ("MAX_POSITIONS_PER_SECTOR", "0"),
        ("MAX_POSITIONS_PER_SECTOR", "-2"),
        ("INTRADAY_MAX_POSITION_VALUE_INR", "-1000"),
        ("INTRADAY_MAX_POSITION_VALUE_INR", "0"),
        ("SWING_MAX_POSITION_VALUE_INR", "-1000"),
        ("SWING_MAX_POSITION_VALUE_INR", "0"),
        ("INTRADAY_MIN_STOP_PCT", "-0.1"),
        ("INTRADAY_MIN_STOP_PCT", "100"),
        ("INTRADAY_MIN_STOP_PCT", "105"),
        ("INTRADAY_MAX_CHASE_R", "-0.1"),
        ("INTRADAY_MAX_SIGNALS_PER_DAY", "0"),
        ("INTRADAY_MAX_SIGNALS_PER_DAY", "-1"),
        ("INTRADAY_MAX_SIGNALS_BEFORE_MIDDAY", "-1"),
        ("INTRADAY_MAX_SIGNALS_BEFORE_MIDDAY", "6"),
        ("INTRADAY_MAX_SIGNALS_PER_SECTOR_DIRECTION", "0"),
        ("INTRADAY_MAX_SIGNALS_PER_SECTOR_DIRECTION", "-2"),
        ("INTRADAY_RVOL_LOOKBACK_SESSIONS", "0"),
        ("INTRADAY_STOP_LOOKBACK_MINUTES", "0"),
        ("INTRADAY_START", "15:00"),
        ("STREAM_START_TIME", "09:15"),
        ("CANDLE_CLOSE_GRACE_SECONDS", "-1"),
        ("INTRADAY_MAX_ALERT_AGE_SECONDS", "0"),
        ("TELEGRAM_SEND_RETRIES", "-1"),
        ("TELEGRAM_RETRY_BASE_SECONDS", "0"),
        ("STREAM_QUEUE_SIZE", "0"),
        ("EVAL_QUEUE_SIZE", "0"),
        ("ALERT_QUEUE_SIZE", "0"),
        ("INTRADAY_MIN_NET_PROFIT_INR", "-1"),
        ("CHARGES_EQUITY_BROKERAGE_PCT", "-0.01"),
        ("CHARGES_EQUITY_STT_PCT", "abc"),
        ("CHARGES_GST_PCT", "NaN"),
        ("CHARGES_OPTION_NSE_TRANSACTION_PCT", "-0.01"),
        ("FNO_BREAKOUT_COOLDOWN_SECONDS", "-1"),
        ("FNO_VIX_CACHE_SECONDS", "0"),
        ("FNO_PRIORITY_QUEUE_SIZE", "0"),
        ("FNO_CONTRACT_WARMUP_TIME", "09:20"),
        ("EXPIRY_MAX_LOSS_PER_TRADE_INR", "0"),
        ("EXPIRY_MAX_LOSS_PER_DAY_INR", "-500"),
        ("EXPIRY_SCAN_INTERVAL_SECONDS", "0"),
        ("EXPIRY_STATUS_INTERVAL_SECONDS", "0"),
        ("EXPIRY_CHAIN_REFRESH_SECONDS", "0"),
        ("EXPIRY_MAX_DATA_AGE_SECONDS", "0"),
        ("EXPIRY_SPREAD_LIMIT_PCT", "0"),
        ("EXPIRY_MIN_NET_RR", "0"),
        ("EXPIRY_MIN_TOP_BOOK_LOTS", "0"),
        ("EXPIRY_LEG_STOP_PCT", "1.0"),
        ("EXPIRY_SCAN_START", "14:50"),
        ("EXPIRY_SCAN_END", "15:15"),
    ],
)
def test_non_positive_risk_values_rejected(env_key: str, bad_value: str) -> None:
    with pytest.raises(ConfigurationError):
        load_settings(_valid_env(**{env_key: bad_value}))


def test_expiry_alerts_require_explicit_loss_limits_and_ordering() -> None:
    with pytest.raises(ConfigurationError, match="EXPIRY_MAX_LOSS_PER_TRADE_INR"):
        load_settings(_valid_env(EXPIRY_ALERTS_ENABLED="true"))

    with pytest.raises(ConfigurationError, match="EXPIRY_MAX_LOSS_PER_DAY_INR"):
        load_settings(_valid_env(EXPIRY_ALERTS_ENABLED="true", EXPIRY_MAX_LOSS_PER_TRADE_INR="2000"))

    with pytest.raises(ConfigurationError, match="expiry_max_loss_per_day_inr"):
        load_settings(
            _valid_env(
                EXPIRY_ALERTS_ENABLED="true",
                EXPIRY_MAX_LOSS_PER_TRADE_INR="3000",
                EXPIRY_MAX_LOSS_PER_DAY_INR="2000",
            )
        )

    valid = load_settings(
        _valid_env(
            EXPIRY_ALERTS_ENABLED="true",
            EXPIRY_SHADOW_MODE="false",
            EXPIRY_MAX_LOSS_PER_TRADE_INR="2000",
            EXPIRY_MAX_LOSS_PER_DAY_INR="4000",
        )
    )
    assert valid.expiry_alerts_enabled is True
    assert valid.expiry_shadow_mode is False
    assert valid.expiry_max_loss_per_trade_inr == 2000.0
    assert valid.expiry_max_loss_per_day_inr == 4000.0


def test_intraday_min_stop_pct_zero_allowed() -> None:
    settings = load_settings(_valid_env(INTRADAY_MIN_STOP_PCT="0", INTRADAY_MAX_CHASE_R="0"))
    assert settings.intraday_min_stop_pct == 0.0
    assert settings.intraday_max_chase_r == 0.0


@pytest.mark.parametrize("bad_interval", ["0", "-60", "abc"])
def test_invalid_poll_interval_rejected(bad_interval: str) -> None:
    with pytest.raises(ConfigurationError):
        load_settings(_valid_env(FNO_POLL_INTERVAL_SECONDS=bad_interval))


def test_clock_helpers_return_timezone_aware_ist() -> None:
    current = now_ist()
    assert current.tzinfo == IST
    assert current_trading_date() == current.date()

    utc_dt = datetime(2026, 12, 21, 3, 45, tzinfo=timezone.utc)
    converted = to_ist(utc_dt)
    assert converted.tzinfo == IST
    assert converted.hour == 9 and converted.minute == 15

    with pytest.raises(DataValidationError):
        to_ist(datetime(2026, 12, 21, 9, 15))

    from_seconds = parse_exchange_timestamp(1700000000)
    from_millis = parse_exchange_timestamp(1700000000_000)
    from_iso = parse_exchange_timestamp("2026-12-21T03:45:00Z")
    assert from_seconds.tzinfo == IST
    assert from_seconds == from_millis
    assert from_iso == datetime(2026, 12, 21, 9, 15, tzinfo=IST)

    # 2026-12-21 is Monday; 2026-12-20 is Sunday
    assert is_weekday(date(2026, 12, 21)) is True
    assert is_weekday(date(2026, 12, 20)) is False


def test_error_hierarchy() -> None:
    assert issubclass(UpstoxAuthenticationError, UpstoxAPIError)
    assert issubclass(UpstoxRateLimitError, UpstoxAPIError)
    assert issubclass(InsufficientMarketDataError, Exception)
    assert issubclass(DataValidationError, Exception)


def test_configure_logging_uses_watched_file_handler_and_redacts_secrets(tmp_path: Path) -> None:
    log_file = tmp_path / "scanner.log"
    root_logger = logging.getLogger()
    original_handlers = list(root_logger.handlers)
    original_level = root_logger.level

    try:
        configure_logging(log_file, "INFO")
        watched_handlers = [h for h in root_logger.handlers if isinstance(h, WatchedFileHandler)]
        assert len(watched_handlers) == 1
        assert not any(
            isinstance(h, logging.StreamHandler) and not isinstance(h, logging.FileHandler)
            for h in root_logger.handlers
        )

        test_logger = logging.getLogger("test_redaction")
        test_logger.info("Authorization: Bearer secret-jwt-token-value")
        test_logger.info("POST https://api.telegram.org/bot123456:ABCDEFGHIJKLMNOPQRSTUVWXYZ0123/sendMessage")
        for handler in watched_handlers:
            handler.flush()

        content = log_file.read_text(encoding="utf-8")
        assert "secret-jwt-token-value" not in content
        assert "ABCDEFGHIJKLMNOPQRSTUVWXYZ0123" not in content
        assert "[REDACTED]" in content
    finally:
        for handler in list(root_logger.handlers):
            if handler not in original_handlers:
                root_logger.removeHandler(handler)
                handler.close()
        for handler in original_handlers:
            if handler not in root_logger.handlers:
                root_logger.addHandler(handler)
        root_logger.setLevel(original_level)
