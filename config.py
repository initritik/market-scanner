"""Centralized immutable application configuration."""

from __future__ import annotations

import math
import os
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import datetime, time
from decimal import Decimal, InvalidOperation
from functools import lru_cache
from pathlib import Path

from dotenv import load_dotenv

from common.clock import IST, IST_TIMEZONE_NAME, to_ist
from common.errors import ConfigurationError
from common.logging_config import VALID_LOG_LEVELS

PROJECT_ROOT = Path(__file__).resolve().parent
DEFAULT_DATABASE_PATH = Path("storage/scanner.db")
DEFAULT_LOG_PATH = Path("logs/scanner.log")


def _resolve_project_path(raw_path: str | Path) -> Path:
    """Resolve relative paths consistently from the repository root."""
    candidate = Path(raw_path).expanduser()
    if not candidate.is_absolute():
        candidate = PROJECT_ROOT / candidate
    return candidate.resolve()


def _require_non_empty(environ: Mapping[str, str], key: str) -> str:
    value = environ.get(key)
    if value is None or not value.strip():
        raise ConfigurationError(f"Missing required environment variable: {key}.")
    return value.strip()


def _parse_token_expiration(raw_value: str) -> datetime:
    iso_candidate = f"{raw_value[:-1]}+00:00" if raw_value.endswith(("Z", "z")) else raw_value
    try:
        parsed = datetime.fromisoformat(iso_candidate)
    except ValueError as exc:
        raise ConfigurationError(
            "Invalid UPSTOX_TOKEN_EXPIRES_AT value; expected ISO-8601 date or datetime."
        ) from exc

    if parsed.tzinfo is None or parsed.utcoffset() is None:
        return parsed.replace(tzinfo=IST)
    return to_ist(parsed)


def _parse_float(environ: Mapping[str, str], key: str, default: float) -> float:
    raw = environ.get(key)
    if raw is None or not raw.strip():
        return default
    try:
        value = float(raw.strip())
    except ValueError as exc:
        raise ConfigurationError(f"Invalid float value for {key}.") from exc
    if not math.isfinite(value):
        raise ConfigurationError(f"{key} must be a finite number.")
    return value


def _parse_optional_float(environ: Mapping[str, str], key: str) -> float | None:
    raw = environ.get(key)
    if raw is None or not raw.strip():
        return None
    try:
        value = float(raw.strip())
    except ValueError as exc:
        raise ConfigurationError(f"Invalid float value for {key}.") from exc
    if not math.isfinite(value):
        raise ConfigurationError(f"{key} must be a finite number.")
    return value


def _parse_int(environ: Mapping[str, str], key: str, default: int) -> int:
    raw = environ.get(key)
    if raw is None or not raw.strip():
        return default
    try:
        return int(raw.strip())
    except ValueError as exc:
        raise ConfigurationError(f"Invalid integer value for {key}.") from exc


def _parse_time(environ: Mapping[str, str], key: str, default: time) -> time:
    raw = environ.get(key)
    if raw is None or not raw.strip():
        return default
    try:
        return time.fromisoformat(raw.strip())
    except ValueError as exc:
        raise ConfigurationError(f"Invalid time value for {key}; expected HH:MM.") from exc


def _parse_decimal(environ: Mapping[str, str], key: str, default: Decimal) -> Decimal:
    raw = environ.get(key)
    if raw is None or not raw.strip():
        return default
    try:
        value = Decimal(raw.strip())
    except InvalidOperation as exc:
        raise ConfigurationError(f"Invalid decimal value for {key}.") from exc
    if not value.is_finite():
        raise ConfigurationError(f"{key} must be a finite number.")
    return value


def _parse_bool(environ: Mapping[str, str], key: str, default: bool) -> bool:
    raw = environ.get(key)
    if raw is None or not raw.strip():
        return default
    lowered = raw.strip().lower()
    if lowered in ("1", "true", "yes", "on"):
        return True
    if lowered in ("0", "false", "no", "off"):
        return False
    raise ConfigurationError(f"Invalid boolean value for {key}; expected true/false.")


def _parse_optional_bool(environ: Mapping[str, str], key: str) -> bool | None:
    raw = environ.get(key)
    if raw is None or not raw.strip():
        return None
    return _parse_bool(environ, key, False)


_VALID_GATE_MODES = frozenset({"off", "shadow", "enforce"})


def _parse_gate_mode(environ: Mapping[str, str], key: str, default: str = "shadow") -> str:
    raw = environ.get(key)
    if raw is None or not raw.strip():
        return default
    lowered = raw.strip().lower()
    if lowered not in _VALID_GATE_MODES:
        raise ConfigurationError(
            f"Invalid gate mode '{raw.strip()}' for {key}; expected one of: off, shadow, enforce."
        )
    return lowered


@dataclass(frozen=True, slots=True)
class Settings:
    """Immutable application settings validated at construction time."""

    # Authentication (hidden from repr to prevent secret leakage)
    upstox_access_token: str = field(repr=False)
    upstox_token_expires_at: datetime
    telegram_bot_token: str = field(repr=False)
    telegram_chat_id: str = field(repr=False)

    # Storage
    database_path: Path = field(default_factory=lambda: _resolve_project_path(DEFAULT_DATABASE_PATH))
    backup_dir: Path | None = None
    backup_retention_count: int = 7
    min_free_disk_mb: float = 500.0

    # Risk
    intraday_risk_inr: float = 1000.0
    swing_risk_inr: float = 2500.0
    fno_max_lot_risk_inr: float = 2000.0
    daily_max_loss_inr: float = 3000.0
    max_positions_per_sector: int = 2
    intraday_max_position_value_inr: float = 100000.0
    swing_max_position_value_inr: float = 100000.0

    # Intraday
    intraday_score_threshold: int = 4
    rvol_threshold: float = 1.5
    vwap_buffer_pct: float = 0.0015
    intraday_min_stop_pct: float = 0.5
    intraday_max_chase_r: float = 0.3
    intraday_entry_valid_minutes: int = 10
    intraday_max_breakout_age_minutes: int = 5
    intraday_max_signals_per_day: int = 5
    intraday_max_signals_before_midday: int = 0
    intraday_max_signals_per_sector_direction: int = 2
    intraday_grading_retry_days: int = 5
    sector_fallback_to_benchmark: bool = True
    intraday_rvol_lookback_sessions: int = 10
    intraday_stop_lookback_minutes: int = 15
    intraday_interval_minutes: int = 1
    intraday_allow_pre_or_signals: bool = False
    intraday_midday_pause_enabled: bool = True
    intraday_start: time = time(9, 31)
    intraday_end: time = time(14, 45)
    intraday_squareoff_time: time = time(15, 15)
    intraday_slippage_bps_per_side: float = 5.0
    intraday_charges_bps_round_trip: float = 10.0  # deprecated; superseded by charges_* fields below
    intraday_min_net_profit_inr: Decimal = Decimal("0")
    midday_start: time = time(11, 30)
    midday_end: time = time(13, 30)

    # Intraday quality gates (off|shadow|enforce, default shadow) and thresholds
    intraday_gate_market_trend: str = "shadow"
    intraday_gate_relative_strength: str = "shadow"
    intraday_gate_daily_trend: str = "shadow"
    intraday_gate_gap: str = "shadow"
    intraday_gate_stop_atr: str = "shadow"
    intraday_gate_atr_room: str = "shadow"
    intraday_gate_candle_quality: str = "shadow"
    intraday_gate_breakout_volume: str = "shadow"
    intraday_gate_confirm_5m: str = "shadow"
    intraday_gate_vwap_slope: str = "shadow"
    intraday_gate_spread: str = "shadow"
    intraday_gate_event_block: str = "shadow"
    intraday_market_trend_min_pct: float = 0.20
    intraday_rs_min_pct: float = 0.50
    intraday_gap_max_atr: float = 0.75
    intraday_stop_min_atr: float = 0.15
    intraday_stop_max_atr: float = 0.60
    intraday_atr_room_max_atr: float = 1.20
    intraday_candle_quality_close_pct: float = 0.30
    intraday_breakout_vol_multiplier: float = 1.5
    intraday_breakout_vol_lookback: int = 20
    intraday_breakout_vol_min_bars: int = 15
    intraday_confirm_5m_max_breakout_age_minutes: int = 9
    intraday_vwap_slope_minutes: int = 5
    intraday_spread_max_pct: float = 0.05
    intraday_spread_max_age_seconds: float = 5.0
    event_blocklist_path: Path = field(default_factory=lambda: _resolve_project_path("settings/event_blocklist.json"))

    # Zerodha charges schedule (percentages as percent points, e.g. 0.025 == 0.025%)
    charges_equity_brokerage_pct: Decimal = Decimal("0.03")
    charges_equity_brokerage_cap_inr: Decimal = Decimal("20")
    charges_equity_stt_pct: Decimal = Decimal("0.025")
    charges_equity_transaction_pct: Decimal = Decimal("0.00307")
    charges_sebi_per_crore_inr: Decimal = Decimal("10")
    charges_ipft_per_crore_inr: Decimal = Decimal("0.01")
    charges_stamp_duty_pct: Decimal = Decimal("0.003")
    charges_gst_pct: Decimal = Decimal("18")
    charges_option_brokerage_inr: Decimal = Decimal("20")
    charges_option_stt_pct: Decimal = Decimal("0.15")
    charges_option_nse_transaction_pct: Decimal = Decimal("0.03553")
    charges_option_bse_transaction_pct: Decimal = Decimal("0.0325")

    # Swing
    swing_score_threshold: int = 4
    swing_atr_multiplier: float = 1.5
    swing_max_atr_multiplier: float = 2.0
    swing_entry_zone_atr_multiplier: float = 0.15
    max_swing_gap_pct: float = 2.0
    swing_max_holding_sessions: int = 15

    # F&O
    fno_poll_interval_seconds: int = 300
    fno_breakout_cooldown_seconds: int = 180
    fno_vix_cache_seconds: float = 60.0
    fno_priority_queue_size: int = 500
    fno_contract_warmup_time: time = time(9, 14)
    fno_bid_ask_spread_limit_pct: float = 0.015
    fno_min_option_volume: int = 500
    fno_pcr_bullish: float = 1.25
    fno_pcr_bearish: float = 0.75
    fno_high_iv_vix_threshold: float = 15.0
    fno_iv_rank_threshold: float = 70.0

    # Expiry-day module (isolated; disabled by default)
    # EXPIRY_MAX_LOSS_* intentionally have NO invented default — required when EXPIRY_ALERTS_ENABLED=true.
    expiry_alerts_enabled: bool = False
    expiry_shadow_mode: bool = False
    expiry_max_loss_per_trade_inr: float | None = None
    expiry_max_loss_per_day_inr: float | None = None
    expiry_scan_start: time = time(9, 30)
    expiry_scan_end: time = time(14, 45)
    expiry_force_exit_time: time = time(15, 10)
    expiry_outcome_cutoff_time: time = time(15, 15)
    expiry_scan_interval_seconds: int = 900
    expiry_status_interval_seconds: int = 120
    expiry_chain_refresh_seconds: int = 60
    expiry_max_data_age_seconds: int = 30
    expiry_spread_limit_pct: float = 0.015
    expiry_min_option_volume: int = 500
    expiry_min_option_oi: int = 10_000
    expiry_min_top_book_lots: int = 3
    expiry_min_net_rr: float = 1.5
    expiry_valid_until_minutes: int = 10
    expiry_leg_stop_pct: float = 0.30

    # Isolated 09:10 IST pre-open scanner (disabled by default)
    preopen_alerts_enabled: bool = False
    preopen_require_calibration: bool = True
    preopen_max_alerts: int = 8
    preopen_min_confidence: float = 0.80
    preopen_min_median_turnover_inr: float = 50_000_000.0
    preopen_min_price_inr: float = 50.0
    preopen_database_path: Path = field(default_factory=lambda: _resolve_project_path("storage/preopen.db"))
    preopen_calibration_path: Path = field(
        default_factory=lambda: _resolve_project_path("settings/preopen_calibration.json")
    )

    # Per-section on/off switches (read at startup; restart applies changes)
    intraday_alert_active: bool = True
    fno_alert_active: bool = True
    option_chain_alert_active: bool = True
    swing_alert_active: bool = True
    expiry_alert_active: bool | None = None
    preopen_alert_active: bool | None = None

    # Runtime
    timezone: str = IST_TIMEZONE_NAME
    stream_start_time: time = time(9, 10)
    market_open: time = time(9, 15)
    market_close: time = time(15, 30)
    candle_close_grace_seconds: float = 2.0
    intraday_max_alert_age_seconds: float = 60.0
    telegram_send_retries: int = 3
    telegram_retry_base_seconds: float = 0.5
    stream_queue_size: int = 10_000
    eval_queue_size: int = 10_000
    alert_queue_size: int = 2_000
    crash_alert_cooldown_seconds: int = 900
    feed_stale_seconds: int = 5
    api_min_interval_seconds: float = 1.1
    api_timeout_seconds: int = 10
    max_api_retries: int = 3
    log_level: str = "INFO"
    log_path: Path = field(default_factory=lambda: _resolve_project_path(DEFAULT_LOG_PATH))

    def __post_init__(self) -> None:
        # Required authentication fields (never include raw values in error messages)
        for field_name in ("upstox_access_token", "telegram_bot_token", "telegram_chat_id"):
            value = getattr(self, field_name)
            if not isinstance(value, str) or not value.strip():
                raise ConfigurationError(f"Missing required setting: {field_name}.")

        if not isinstance(self.upstox_token_expires_at, datetime):
            raise ConfigurationError("upstox_token_expires_at must be a datetime instance.")
        if self.upstox_token_expires_at.tzinfo is None or self.upstox_token_expires_at.utcoffset() is None:
            raise ConfigurationError("upstox_token_expires_at must be timezone-aware.")
        object.__setattr__(self, "upstox_token_expires_at", to_ist(self.upstox_token_expires_at))

        # Enforce Asia/Kolkata strictly
        if self.timezone != IST_TIMEZONE_NAME:
            raise ConfigurationError(
                f"Unsupported timezone '{self.timezone}'. Only '{IST_TIMEZONE_NAME}' is allowed."
            )

        # Normalize paths consistently relative to project root
        resolved_db_path = _resolve_project_path(self.database_path)
        object.__setattr__(self, "database_path", resolved_db_path)
        resolved_backup_dir = (
            _resolve_project_path(self.backup_dir)
            if self.backup_dir is not None
            else (resolved_db_path.parent / "backups")
        )
        object.__setattr__(self, "backup_dir", resolved_backup_dir)
        object.__setattr__(self, "log_path", _resolve_project_path(self.log_path))
        if self.backup_retention_count < 1:
            raise ConfigurationError("backup_retention_count must be greater than zero.")
        if not math.isfinite(self.min_free_disk_mb) or self.min_free_disk_mb <= 0.0:
            raise ConfigurationError("min_free_disk_mb must be a positive finite number.")
        if self.crash_alert_cooldown_seconds < 0:
            raise ConfigurationError("crash_alert_cooldown_seconds cannot be negative.")

        # Risk checks (must be strictly positive and finite)
        for field_name in (
            "intraday_risk_inr",
            "swing_risk_inr",
            "fno_max_lot_risk_inr",
            "daily_max_loss_inr",
            "intraday_max_position_value_inr",
            "swing_max_position_value_inr",
        ):
            value = getattr(self, field_name)
            if not math.isfinite(value) or value <= 0:
                raise ConfigurationError(f"{field_name} must be a positive finite number.")

        if self.max_positions_per_sector <= 0:
            raise ConfigurationError("max_positions_per_sector must be greater than zero.")

        # Poll interval and runtime timing checks
        if self.fno_poll_interval_seconds <= 0:
            raise ConfigurationError("fno_poll_interval_seconds must be greater than zero.")
        if self.fno_breakout_cooldown_seconds < 0:
            raise ConfigurationError("fno_breakout_cooldown_seconds cannot be negative.")
        if not math.isfinite(self.fno_vix_cache_seconds) or self.fno_vix_cache_seconds <= 0:
            raise ConfigurationError("fno_vix_cache_seconds must be a positive finite number.")
        if self.fno_priority_queue_size < 1:
            raise ConfigurationError("fno_priority_queue_size must be greater than zero.")
        if self.fno_contract_warmup_time >= time(9, 20):
            raise ConfigurationError("fno_contract_warmup_time must be earlier than 09:20 IST.")
        if not math.isfinite(self.api_min_interval_seconds) or self.api_min_interval_seconds <= 0:
            raise ConfigurationError("api_min_interval_seconds must be a positive finite number.")
        if self.api_timeout_seconds <= 0:
            raise ConfigurationError("api_timeout_seconds must be greater than zero.")
        if self.feed_stale_seconds <= 0:
            raise ConfigurationError("feed_stale_seconds must be greater than zero.")
        if self.max_api_retries < 0:
            raise ConfigurationError("max_api_retries cannot be negative.")

        if self.intraday_start >= self.intraday_end:
            raise ConfigurationError("intraday_start must be earlier than intraday_end.")
        if self.intraday_end >= self.intraday_squareoff_time:
            raise ConfigurationError("intraday_end must be earlier than intraday_squareoff_time.")
        if self.intraday_squareoff_time > self.market_close:
            raise ConfigurationError("intraday_squareoff_time must not be later than market_close.")
        if (
            not math.isfinite(self.intraday_slippage_bps_per_side)
            or self.intraday_slippage_bps_per_side < 0.0
        ):
            raise ConfigurationError("intraday_slippage_bps_per_side must be a non-negative finite number.")
        if (
            not math.isfinite(self.intraday_charges_bps_round_trip)
            or self.intraday_charges_bps_round_trip < 0.0
        ):
            raise ConfigurationError("intraday_charges_bps_round_trip must be a non-negative finite number.")
        for dec_field in (
            "intraday_min_net_profit_inr",
            "charges_equity_brokerage_pct",
            "charges_equity_brokerage_cap_inr",
            "charges_equity_stt_pct",
            "charges_equity_transaction_pct",
            "charges_sebi_per_crore_inr",
            "charges_ipft_per_crore_inr",
            "charges_stamp_duty_pct",
            "charges_gst_pct",
            "charges_option_brokerage_inr",
            "charges_option_stt_pct",
            "charges_option_nse_transaction_pct",
            "charges_option_bse_transaction_pct",
        ):
            raw_dec = getattr(self, dec_field)
            if isinstance(raw_dec, bool) or not isinstance(raw_dec, (Decimal, int, float, str)):
                raise ConfigurationError(f"{dec_field} must be a non-negative finite Decimal.")
            try:
                dec_val = raw_dec if isinstance(raw_dec, Decimal) else Decimal(str(raw_dec))
            except InvalidOperation as exc:
                raise ConfigurationError(f"Invalid decimal value for {dec_field}.") from exc
            if not dec_val.is_finite() or dec_val < Decimal("0"):
                raise ConfigurationError(f"{dec_field} must be a non-negative finite Decimal.")
            object.__setattr__(self, dec_field, dec_val)
        if self.midday_start >= self.midday_end:
            raise ConfigurationError("midday_start must be earlier than midday_end.")
        if self.stream_start_time >= self.market_open:
            raise ConfigurationError("stream_start_time must be earlier than market_open.")
        if self.market_open >= self.market_close:
            raise ConfigurationError("market_open must be earlier than market_close.")
        if not math.isfinite(self.candle_close_grace_seconds) or self.candle_close_grace_seconds < 0.0:
            raise ConfigurationError("candle_close_grace_seconds must be a non-negative finite number.")
        if not math.isfinite(self.intraday_max_alert_age_seconds) or self.intraday_max_alert_age_seconds <= 0.0:
            raise ConfigurationError("intraday_max_alert_age_seconds must be a positive finite number.")
        if self.telegram_send_retries < 0:
            raise ConfigurationError("telegram_send_retries cannot be negative.")
        if not math.isfinite(self.telegram_retry_base_seconds) or self.telegram_retry_base_seconds <= 0.0:
            raise ConfigurationError("telegram_retry_base_seconds must be a positive finite number.")
        for q_field in ("stream_queue_size", "eval_queue_size", "alert_queue_size"):
            if getattr(self, q_field) < 1:
                raise ConfigurationError(f"{q_field} must be greater than zero.")

        # Scanner threshold sanity checks
        if self.intraday_score_threshold <= 0:
            raise ConfigurationError("intraday_score_threshold must be greater than zero.")
        if not math.isfinite(self.rvol_threshold) or self.rvol_threshold <= 0:
            raise ConfigurationError("rvol_threshold must be a positive finite number.")
        if not math.isfinite(self.vwap_buffer_pct) or self.vwap_buffer_pct < 0:
            raise ConfigurationError("vwap_buffer_pct must be a non-negative finite number.")
        if not math.isfinite(self.intraday_min_stop_pct) or not (0.0 <= self.intraday_min_stop_pct < 100.0):
            raise ConfigurationError("intraday_min_stop_pct must be within [0, 100).")
        if not math.isfinite(self.intraday_max_chase_r) or self.intraday_max_chase_r < 0.0:
            raise ConfigurationError("intraday_max_chase_r must be a non-negative finite number.")
        if self.intraday_entry_valid_minutes <= 0:
            raise ConfigurationError("intraday_entry_valid_minutes must be greater than zero.")
        if self.intraday_max_breakout_age_minutes < 0:
            raise ConfigurationError("intraday_max_breakout_age_minutes cannot be negative.")
        if self.intraday_max_signals_per_day < 1:
            raise ConfigurationError("intraday_max_signals_per_day must be greater than zero.")
        if self.intraday_max_signals_before_midday < 0:
            raise ConfigurationError("intraday_max_signals_before_midday cannot be negative.")
        if self.intraday_max_signals_before_midday > self.intraday_max_signals_per_day:
            raise ConfigurationError(
                "intraday_max_signals_before_midday cannot exceed intraday_max_signals_per_day."
            )
        if self.intraday_max_signals_per_sector_direction < 1:
            raise ConfigurationError("intraday_max_signals_per_sector_direction must be greater than zero.")
        if self.intraday_grading_retry_days < 1:
            raise ConfigurationError("intraday_grading_retry_days must be greater than zero.")
        if self.intraday_rvol_lookback_sessions < 1:
            raise ConfigurationError("intraday_rvol_lookback_sessions must be greater than zero.")
        if self.intraday_stop_lookback_minutes < 1:
            raise ConfigurationError("intraday_stop_lookback_minutes must be greater than zero.")
        if (
            isinstance(self.intraday_interval_minutes, bool)
            or not isinstance(self.intraday_interval_minutes, int)
            or not (1 <= self.intraday_interval_minutes <= 60)
        ):
            raise ConfigurationError("intraday_interval_minutes must be an integer within [1, 60].")

        # Intraday quality gate modes and thresholds validation
        for gate_field in (
            "intraday_gate_market_trend",
            "intraday_gate_relative_strength",
            "intraday_gate_daily_trend",
            "intraday_gate_gap",
            "intraday_gate_stop_atr",
            "intraday_gate_atr_room",
            "intraday_gate_candle_quality",
            "intraday_gate_breakout_volume",
            "intraday_gate_confirm_5m",
            "intraday_gate_vwap_slope",
            "intraday_gate_spread",
            "intraday_gate_event_block",
        ):
            raw_mode = getattr(self, gate_field)
            norm_mode = raw_mode.strip().lower() if isinstance(raw_mode, str) else ""
            if norm_mode not in _VALID_GATE_MODES:
                raise ConfigurationError(
                    f"Invalid {gate_field} '{raw_mode}'; expected one of: off, shadow, enforce."
                )
            object.__setattr__(self, gate_field, norm_mode)
        for non_neg_field in ("intraday_market_trend_min_pct", "intraday_rs_min_pct", "intraday_stop_min_atr"):
            val = getattr(self, non_neg_field)
            if not math.isfinite(val) or val < 0.0:
                raise ConfigurationError(f"{non_neg_field} must be a non-negative finite number.")
        for pos_field in (
            "intraday_gap_max_atr",
            "intraday_stop_max_atr",
            "intraday_atr_room_max_atr",
            "intraday_breakout_vol_multiplier",
            "intraday_spread_max_pct",
            "intraday_spread_max_age_seconds",
        ):
            val = getattr(self, pos_field)
            if not math.isfinite(val) or val <= 0.0:
                raise ConfigurationError(f"{pos_field} must be a positive finite number.")
        if self.intraday_stop_max_atr < self.intraday_stop_min_atr:
            raise ConfigurationError("intraday_stop_max_atr must be >= intraday_stop_min_atr.")
        if (
            not math.isfinite(self.intraday_candle_quality_close_pct)
            or not (0.0 < self.intraday_candle_quality_close_pct <= 1.0)
        ):
            raise ConfigurationError("intraday_candle_quality_close_pct must be within (0, 1].")
        for pos_int_gate in (
            "intraday_breakout_vol_lookback",
            "intraday_breakout_vol_min_bars",
            "intraday_confirm_5m_max_breakout_age_minutes",
            "intraday_vwap_slope_minutes",
        ):
            if getattr(self, pos_int_gate) < 1:
                raise ConfigurationError(f"{pos_int_gate} must be greater than zero.")
        if self.intraday_breakout_vol_min_bars > self.intraday_breakout_vol_lookback:
            raise ConfigurationError(
                "intraday_breakout_vol_min_bars must be <= intraday_breakout_vol_lookback."
            )
        object.__setattr__(self, "event_blocklist_path", _resolve_project_path(self.event_blocklist_path))

        if self.swing_score_threshold <= 0:
            raise ConfigurationError("swing_score_threshold must be greater than zero.")
        if not math.isfinite(self.swing_atr_multiplier) or self.swing_atr_multiplier <= 0:
            raise ConfigurationError("swing_atr_multiplier must be a positive finite number.")
        if (
            not math.isfinite(self.swing_max_atr_multiplier)
            or self.swing_max_atr_multiplier < self.swing_atr_multiplier
        ):
            raise ConfigurationError("swing_max_atr_multiplier must be >= swing_atr_multiplier.")
        if (
            not math.isfinite(self.swing_entry_zone_atr_multiplier)
            or self.swing_entry_zone_atr_multiplier <= 0
        ):
            raise ConfigurationError("swing_entry_zone_atr_multiplier must be a positive finite number.")
        if not math.isfinite(self.max_swing_gap_pct) or self.max_swing_gap_pct <= 0:
            raise ConfigurationError("max_swing_gap_pct must be a positive finite number.")
        if self.swing_max_holding_sessions <= 0:
            raise ConfigurationError("swing_max_holding_sessions must be greater than zero.")

        if not math.isfinite(self.fno_bid_ask_spread_limit_pct) or self.fno_bid_ask_spread_limit_pct <= 0:
            raise ConfigurationError("fno_bid_ask_spread_limit_pct must be a positive finite number.")
        if self.fno_min_option_volume < 0:
            raise ConfigurationError("fno_min_option_volume cannot be negative.")
        if (
            not math.isfinite(self.fno_pcr_bullish)
            or not math.isfinite(self.fno_pcr_bearish)
            or self.fno_pcr_bullish <= self.fno_pcr_bearish
        ):
            raise ConfigurationError("fno_pcr_bullish must be greater than fno_pcr_bearish.")
        if not math.isfinite(self.fno_high_iv_vix_threshold) or self.fno_high_iv_vix_threshold <= 0:
            raise ConfigurationError("fno_high_iv_vix_threshold must be a positive finite number.")
        if not math.isfinite(self.fno_iv_rank_threshold) or not (0 < self.fno_iv_rank_threshold <= 100):
            raise ConfigurationError("fno_iv_rank_threshold must be within (0, 100].")

        # Expiry-day module validation
        for opt_loss_field in ("expiry_max_loss_per_trade_inr", "expiry_max_loss_per_day_inr"):
            val = getattr(self, opt_loss_field)
            if val is not None and (isinstance(val, bool) or not math.isfinite(val) or val <= 0):
                raise ConfigurationError(f"{opt_loss_field} must be a positive finite number when provided.")
        if self.expiry_sends_suggestions:
            if self.expiry_max_loss_per_trade_inr is None:
                raise ConfigurationError(
                    "EXPIRY_MAX_LOSS_PER_TRADE_INR must be set when expiry trade suggestions are active."
                )
            if self.expiry_max_loss_per_day_inr is None:
                raise ConfigurationError(
                    "EXPIRY_MAX_LOSS_PER_DAY_INR must be set when expiry trade suggestions are active."
                )
        if (
            self.expiry_max_loss_per_trade_inr is not None
            and self.expiry_max_loss_per_day_inr is not None
            and self.expiry_max_loss_per_day_inr < self.expiry_max_loss_per_trade_inr
        ):
            raise ConfigurationError(
                "expiry_max_loss_per_day_inr must be >= expiry_max_loss_per_trade_inr."
            )
        if self.expiry_scan_start >= self.expiry_scan_end:
            raise ConfigurationError("expiry_scan_start must be earlier than expiry_scan_end.")
        if self.expiry_scan_end >= self.expiry_force_exit_time:
            raise ConfigurationError("expiry_scan_end must be earlier than expiry_force_exit_time.")
        if self.expiry_force_exit_time > self.expiry_outcome_cutoff_time:
            raise ConfigurationError("expiry_force_exit_time must not be later than expiry_outcome_cutoff_time.")
        for pos_int_field in (
            "expiry_scan_interval_seconds",
            "expiry_status_interval_seconds",
            "expiry_chain_refresh_seconds",
            "expiry_max_data_age_seconds",
            "expiry_min_top_book_lots",
            "expiry_valid_until_minutes",
        ):
            if getattr(self, pos_int_field) <= 0:
                raise ConfigurationError(f"{pos_int_field} must be greater than zero.")
        if self.expiry_min_option_volume < 0 or self.expiry_min_option_oi < 0:
            raise ConfigurationError("expiry_min_option_volume and expiry_min_option_oi cannot be negative.")
        if not math.isfinite(self.expiry_spread_limit_pct) or self.expiry_spread_limit_pct <= 0:
            raise ConfigurationError("expiry_spread_limit_pct must be a positive finite number.")
        if not math.isfinite(self.expiry_min_net_rr) or self.expiry_min_net_rr <= 0:
            raise ConfigurationError("expiry_min_net_rr must be a positive finite number.")
        if not math.isfinite(self.expiry_leg_stop_pct) or not (0.0 < self.expiry_leg_stop_pct < 1.0):
            raise ConfigurationError("expiry_leg_stop_pct must be within (0, 1).")

        # Pre-open scanner validation
        if self.preopen_max_alerts < 1 or self.preopen_max_alerts > 25:
            raise ConfigurationError("preopen_max_alerts must be within [1, 25].")
        if not math.isfinite(self.preopen_min_confidence) or not (0.5 <= self.preopen_min_confidence <= 0.99):
            raise ConfigurationError("preopen_min_confidence must be within [0.5, 0.99].")
        if not math.isfinite(self.preopen_min_median_turnover_inr) or self.preopen_min_median_turnover_inr < 0.0:
            raise ConfigurationError("preopen_min_median_turnover_inr must be a non-negative finite number.")
        if not math.isfinite(self.preopen_min_price_inr) or self.preopen_min_price_inr <= 0.0:
            raise ConfigurationError("preopen_min_price_inr must be a positive finite number.")
        object.__setattr__(self, "preopen_database_path", _resolve_project_path(self.preopen_database_path))
        object.__setattr__(self, "preopen_calibration_path", _resolve_project_path(self.preopen_calibration_path))

        # Log level normalization & validation
        normalized_level = self.log_level.strip().upper() if isinstance(self.log_level, str) else ""
        if normalized_level not in VALID_LOG_LEVELS:
            raise ConfigurationError(
                f"Invalid log_level '{normalized_level}'. Expected one of: {', '.join(sorted(VALID_LOG_LEVELS))}."
            )
        object.__setattr__(self, "log_level", normalized_level)

    # ------------------------------------------------------------------
    # Centralized section activation and shared-work dependency flags
    # ------------------------------------------------------------------

    @property
    def expiry_active(self) -> bool:
        """Whether the expiry-day module is active (new key wins; else legacy OR rule)."""
        if self.expiry_alert_active is not None:
            return self.expiry_alert_active
        return self.expiry_alerts_enabled or self.expiry_shadow_mode

    @property
    def expiry_effective_shadow(self) -> bool:
        """Whether an active expiry module runs in shadow mode (no trade suggestions sent)."""
        if not self.expiry_active:
            return False
        return self.expiry_shadow_mode or not self.expiry_alerts_enabled

    @property
    def expiry_sends_suggestions(self) -> bool:
        """Whether the expiry module will actually send live trade suggestions."""
        return self.expiry_active and not self.expiry_effective_shadow

    @property
    def preopen_active(self) -> bool:
        """Whether the 09:10 IST pre-open scanner is active (new key wins; else legacy key)."""
        if self.preopen_alert_active is not None:
            return self.preopen_alert_active
        return self.preopen_alerts_enabled

    @property
    def needs_premarket(self) -> bool:
        """Whether premarket ingestion (calendar, BOD, universe, and enabled data steps) runs."""
        return (
            self.intraday_alert_active
            or self.fno_alert_active
            or self.option_chain_alert_active
            or self.swing_alert_active
            or self.expiry_active
            or self.preopen_active
        )

    @property
    def needs_daily_baselines(self) -> bool:
        """Whether premarket step 5 daily candles and daily baselines are needed."""
        return (
            self.intraday_alert_active
            or self.fno_alert_active
            or self.option_chain_alert_active
            or self.expiry_active
        )

    @property
    def needs_tod_rvol_baselines(self) -> bool:
        """Whether premarket step 5 1m time-of-day RVOL baselines are needed."""
        return self.intraday_alert_active

    @property
    def needs_futures_oi(self) -> bool:
        """Whether premarket step 6 historical futures OI is needed."""
        return (
            self.intraday_alert_active
            or self.fno_alert_active
            or self.option_chain_alert_active
        )

    @property
    def needs_all_option_contracts(self) -> bool:
        """Whether step 7 fetches option contracts for all underlyings."""
        return self.fno_alert_active or self.option_chain_alert_active

    @property
    def needs_option_contracts(self) -> bool:
        """Whether step 7 option contract discovery runs (all or index-only for expiry)."""
        return self.needs_all_option_contracts or self.expiry_active

    @property
    def needs_bse_sensex(self) -> bool:
        """Whether premarket ingests BSE SENSEX BOD instruments."""
        return self.expiry_active

    @property
    def needs_fno_context(self) -> bool:
        """Whether F&O context loading (_refresh_fno_context) is needed."""
        return self.fno_alert_active or self.option_chain_alert_active

    @property
    def needs_fno_warmup(self) -> bool:
        """Whether the 09:14 FNO_CONTRACT_WARMUP job is needed."""
        return self.fno_alert_active or self.option_chain_alert_active

    @property
    def needs_india_vix(self) -> bool:
        """Whether India VIX quotes are needed by any active section."""
        return (
            self.fno_alert_active
            or self.option_chain_alert_active
            or self.expiry_active
        )

    @property
    def needs_ban_list(self) -> bool:
        """Whether F&O ban list fetch and retry jobs are needed."""
        return (
            self.intraday_alert_active
            or self.fno_alert_active
            or self.option_chain_alert_active
            or self.swing_alert_active
            or self.preopen_active
        )

    @property
    def needs_full_nse_stream(self) -> bool:
        """Whether the WebSocket stream needs the full NSE universe subscription."""
        return (
            self.intraday_alert_active
            or self.fno_alert_active
            or self.option_chain_alert_active
        )

    @property
    def needs_stream(self) -> bool:
        """Whether any section itself needs the WebSocket stream (ignoring open positions)."""
        return (
            self.intraday_alert_active
            or self.fno_alert_active
            or self.option_chain_alert_active
            or self.swing_alert_active
            or self.expiry_active
        )

    @property
    def needs_startup_backfill(self) -> bool:
        """Whether startup mid-day 1m backfill is needed."""
        return (
            self.intraday_alert_active
            or self.fno_alert_active
            or self.option_chain_alert_active
            or self.expiry_active
        )

    @property
    def needs_eval_pipeline(self) -> bool:
        """Whether completed 1m candles need eval-queue dispatch (ignoring open trades)."""
        return self.intraday_alert_active or self.fno_alert_active

    def section_states(self) -> dict[str, bool]:
        """Return effective ON/OFF state for each configurable section."""
        return {
            "intraday": self.intraday_alert_active,
            "fno": self.fno_alert_active,
            "option_chain": self.option_chain_alert_active,
            "swing": self.swing_alert_active,
            "expiry": self.expiry_active,
            "preopen": self.preopen_active,
        }


def load_settings(environ: Mapping[str, str] | None = None) -> Settings:
    """Load and validate application settings from environment variables.

    When ``environ`` is None, loads ``.env`` from the project root (without
    overriding existing process environment variables) and reads ``os.environ``.
    When ``environ`` is provided, reads strictly from that mapping.
    """
    if environ is None:
        load_dotenv(dotenv_path=PROJECT_ROOT / ".env", override=False)
        env: Mapping[str, str] = os.environ
    else:
        env = environ

    upstox_access_token = _require_non_empty(env, "UPSTOX_ACCESS_TOKEN")
    upstox_token_expires_at_raw = _require_non_empty(env, "UPSTOX_TOKEN_EXPIRES_AT")
    telegram_bot_token = _require_non_empty(env, "TELEGRAM_BOT_TOKEN")
    telegram_chat_id = _require_non_empty(env, "TELEGRAM_CHAT_ID")

    upstox_token_expires_at = _parse_token_expiration(upstox_token_expires_at_raw)

    raw_db_path = env.get("DATABASE_PATH", "").strip() or str(DEFAULT_DATABASE_PATH)
    raw_backup_dir = env.get("BACKUP_DIR", "").strip()
    raw_log_path = env.get("LOG_PATH", "").strip() or str(DEFAULT_LOG_PATH)
    raw_timezone = env.get("TIMEZONE", IST_TIMEZONE_NAME).strip()
    raw_log_level = env.get("LOG_LEVEL", "INFO").strip()

    return Settings(
        # Authentication
        upstox_access_token=upstox_access_token,
        upstox_token_expires_at=upstox_token_expires_at,
        telegram_bot_token=telegram_bot_token,
        telegram_chat_id=telegram_chat_id,
        # Storage
        database_path=_resolve_project_path(raw_db_path),
        backup_dir=_resolve_project_path(raw_backup_dir) if raw_backup_dir else None,
        backup_retention_count=_parse_int(env, "BACKUP_RETENTION_COUNT", 7),
        min_free_disk_mb=_parse_float(env, "MIN_FREE_DISK_MB", 500.0),
        # Risk
        intraday_risk_inr=_parse_float(env, "INTRADAY_RISK_INR", 1000.0),
        swing_risk_inr=_parse_float(env, "SWING_RISK_INR", 2500.0),
        fno_max_lot_risk_inr=_parse_float(env, "FNO_MAX_LOT_RISK_INR", 2000.0),
        daily_max_loss_inr=_parse_float(env, "DAILY_MAX_LOSS_INR", 3000.0),
        max_positions_per_sector=_parse_int(env, "MAX_POSITIONS_PER_SECTOR", 2),
        intraday_max_position_value_inr=_parse_float(env, "INTRADAY_MAX_POSITION_VALUE_INR", 100000.0),
        swing_max_position_value_inr=_parse_float(env, "SWING_MAX_POSITION_VALUE_INR", 100000.0),
        # Intraday
        intraday_score_threshold=_parse_int(env, "INTRADAY_SCORE_THRESHOLD", 4),
        rvol_threshold=_parse_float(env, "RVOL_THRESHOLD", 1.5),
        vwap_buffer_pct=_parse_float(env, "VWAP_BUFFER_PCT", 0.0015),
        intraday_min_stop_pct=_parse_float(env, "INTRADAY_MIN_STOP_PCT", 0.5),
        intraday_max_chase_r=_parse_float(env, "INTRADAY_MAX_CHASE_R", 0.3),
        intraday_entry_valid_minutes=_parse_int(env, "INTRADAY_ENTRY_VALID_MINUTES", 10),
        intraday_max_breakout_age_minutes=_parse_int(env, "INTRADAY_MAX_BREAKOUT_AGE_MINUTES", 5),
        intraday_max_signals_per_day=_parse_int(env, "INTRADAY_MAX_SIGNALS_PER_DAY", 5),
        intraday_max_signals_before_midday=_parse_int(env, "INTRADAY_MAX_SIGNALS_BEFORE_MIDDAY", 0),
        intraday_max_signals_per_sector_direction=_parse_int(env, "INTRADAY_MAX_SIGNALS_PER_SECTOR_DIRECTION", 2),
        intraday_grading_retry_days=_parse_int(env, "INTRADAY_GRADING_RETRY_DAYS", 5),
        sector_fallback_to_benchmark=_parse_bool(env, "SECTOR_FALLBACK_TO_BENCHMARK", True),
        intraday_rvol_lookback_sessions=_parse_int(env, "INTRADAY_RVOL_LOOKBACK_SESSIONS", 10),
        intraday_stop_lookback_minutes=_parse_int(env, "INTRADAY_STOP_LOOKBACK_MINUTES", 15),
        intraday_interval_minutes=_parse_int(env, "INTRADAY_INTERVAL_MINUTES", 1),
        intraday_allow_pre_or_signals=_parse_bool(env, "INTRADAY_ALLOW_PRE_OR_SIGNALS", False),
        intraday_midday_pause_enabled=_parse_bool(env, "INTRADAY_MIDDAY_PAUSE_ENABLED", True),
        intraday_start=_parse_time(env, "INTRADAY_START", time(9, 31)),
        intraday_end=_parse_time(env, "INTRADAY_END", time(14, 45)),
        intraday_squareoff_time=_parse_time(env, "INTRADAY_SQUAREOFF_TIME", time(15, 15)),
        intraday_slippage_bps_per_side=_parse_float(env, "INTRADAY_SLIPPAGE_BPS_PER_SIDE", 5.0),
        intraday_charges_bps_round_trip=_parse_float(env, "INTRADAY_CHARGES_BPS_ROUND_TRIP", 10.0),
        intraday_min_net_profit_inr=_parse_decimal(env, "INTRADAY_MIN_NET_PROFIT_INR", Decimal("0")),
        midday_start=_parse_time(env, "MIDDAY_START", time(11, 30)),
        midday_end=_parse_time(env, "MIDDAY_END", time(13, 30)),
        # Intraday quality gates
        intraday_gate_market_trend=_parse_gate_mode(env, "INTRADAY_GATE_MARKET_TREND", "shadow"),
        intraday_gate_relative_strength=_parse_gate_mode(env, "INTRADAY_GATE_RELATIVE_STRENGTH", "shadow"),
        intraday_gate_daily_trend=_parse_gate_mode(env, "INTRADAY_GATE_DAILY_TREND", "shadow"),
        intraday_gate_gap=_parse_gate_mode(env, "INTRADAY_GATE_GAP", "shadow"),
        intraday_gate_stop_atr=_parse_gate_mode(env, "INTRADAY_GATE_STOP_ATR", "shadow"),
        intraday_gate_atr_room=_parse_gate_mode(env, "INTRADAY_GATE_ATR_ROOM", "shadow"),
        intraday_gate_candle_quality=_parse_gate_mode(env, "INTRADAY_GATE_CANDLE_QUALITY", "shadow"),
        intraday_gate_breakout_volume=_parse_gate_mode(env, "INTRADAY_GATE_BREAKOUT_VOLUME", "shadow"),
        intraday_gate_confirm_5m=_parse_gate_mode(env, "INTRADAY_GATE_CONFIRM_5M", "shadow"),
        intraday_gate_vwap_slope=_parse_gate_mode(env, "INTRADAY_GATE_VWAP_SLOPE", "shadow"),
        intraday_gate_spread=_parse_gate_mode(env, "INTRADAY_GATE_SPREAD", "shadow"),
        intraday_gate_event_block=_parse_gate_mode(env, "INTRADAY_GATE_EVENT_BLOCK", "shadow"),
        intraday_market_trend_min_pct=_parse_float(env, "INTRADAY_MARKET_TREND_MIN_PCT", 0.20),
        intraday_rs_min_pct=_parse_float(env, "INTRADAY_RS_MIN_PCT", 0.50),
        intraday_gap_max_atr=_parse_float(env, "INTRADAY_GAP_MAX_ATR", 0.75),
        intraday_stop_min_atr=_parse_float(env, "INTRADAY_STOP_MIN_ATR", 0.15),
        intraday_stop_max_atr=_parse_float(env, "INTRADAY_STOP_MAX_ATR", 0.60),
        intraday_atr_room_max_atr=_parse_float(env, "INTRADAY_ATR_ROOM_MAX_ATR", 1.20),
        intraday_candle_quality_close_pct=_parse_float(env, "INTRADAY_CANDLE_QUALITY_CLOSE_PCT", 0.30),
        intraday_breakout_vol_multiplier=_parse_float(env, "INTRADAY_BREAKOUT_VOL_MULTIPLIER", 1.5),
        intraday_breakout_vol_lookback=_parse_int(env, "INTRADAY_BREAKOUT_VOL_LOOKBACK", 20),
        intraday_breakout_vol_min_bars=_parse_int(env, "INTRADAY_BREAKOUT_VOL_MIN_BARS", 15),
        intraday_confirm_5m_max_breakout_age_minutes=_parse_int(env, "INTRADAY_CONFIRM_5M_MAX_BREAKOUT_AGE_MINUTES", 9),
        intraday_vwap_slope_minutes=_parse_int(env, "INTRADAY_VWAP_SLOPE_MINUTES", 5),
        intraday_spread_max_pct=_parse_float(env, "INTRADAY_SPREAD_MAX_PCT", 0.05),
        intraday_spread_max_age_seconds=_parse_float(env, "INTRADAY_SPREAD_MAX_AGE_SECONDS", 5.0),
        event_blocklist_path=_resolve_project_path(
            env.get("EVENT_BLOCKLIST_PATH", "").strip() or "settings/event_blocklist.json"
        ),
        # Zerodha charges schedule
        charges_equity_brokerage_pct=_parse_decimal(env, "CHARGES_EQUITY_BROKERAGE_PCT", Decimal("0.03")),
        charges_equity_brokerage_cap_inr=_parse_decimal(env, "CHARGES_EQUITY_BROKERAGE_CAP_INR", Decimal("20")),
        charges_equity_stt_pct=_parse_decimal(env, "CHARGES_EQUITY_STT_PCT", Decimal("0.025")),
        charges_equity_transaction_pct=_parse_decimal(env, "CHARGES_EQUITY_TRANSACTION_PCT", Decimal("0.00307")),
        charges_sebi_per_crore_inr=_parse_decimal(env, "CHARGES_SEBI_PER_CRORE_INR", Decimal("10")),
        charges_ipft_per_crore_inr=_parse_decimal(env, "CHARGES_IPFT_PER_CRORE_INR", Decimal("0.01")),
        charges_stamp_duty_pct=_parse_decimal(env, "CHARGES_STAMP_DUTY_PCT", Decimal("0.003")),
        charges_gst_pct=_parse_decimal(env, "CHARGES_GST_PCT", Decimal("18")),
        charges_option_brokerage_inr=_parse_decimal(env, "CHARGES_OPTION_BROKERAGE_INR", Decimal("20")),
        charges_option_stt_pct=_parse_decimal(env, "CHARGES_OPTION_STT_PCT", Decimal("0.15")),
        charges_option_nse_transaction_pct=_parse_decimal(env, "CHARGES_OPTION_NSE_TRANSACTION_PCT", Decimal("0.03553")),
        charges_option_bse_transaction_pct=_parse_decimal(env, "CHARGES_OPTION_BSE_TRANSACTION_PCT", Decimal("0.0325")),
        # Swing
        swing_score_threshold=_parse_int(env, "SWING_SCORE_THRESHOLD", 4),
        swing_atr_multiplier=_parse_float(env, "SWING_ATR_MULTIPLIER", 1.5),
        swing_max_atr_multiplier=_parse_float(env, "SWING_MAX_ATR_MULTIPLIER", 2.0),
        swing_entry_zone_atr_multiplier=_parse_float(env, "SWING_ENTRY_ZONE_ATR_MULTIPLIER", 0.15),
        max_swing_gap_pct=_parse_float(env, "MAX_SWING_GAP_PCT", 2.0),
        swing_max_holding_sessions=_parse_int(env, "SWING_MAX_HOLDING_SESSIONS", 15),
        # F&O
        fno_poll_interval_seconds=_parse_int(env, "FNO_POLL_INTERVAL_SECONDS", 300),
        fno_breakout_cooldown_seconds=_parse_int(env, "FNO_BREAKOUT_COOLDOWN_SECONDS", 180),
        fno_vix_cache_seconds=_parse_float(env, "FNO_VIX_CACHE_SECONDS", 60.0),
        fno_priority_queue_size=_parse_int(env, "FNO_PRIORITY_QUEUE_SIZE", 500),
        fno_contract_warmup_time=_parse_time(env, "FNO_CONTRACT_WARMUP_TIME", time(9, 14)),
        fno_bid_ask_spread_limit_pct=_parse_float(env, "FNO_BID_ASK_SPREAD_LIMIT_PCT", 0.015),
        fno_min_option_volume=_parse_int(env, "FNO_MIN_OPTION_VOLUME", 500),
        fno_pcr_bullish=_parse_float(env, "FNO_PCR_BULLISH", 1.25),
        fno_pcr_bearish=_parse_float(env, "FNO_PCR_BEARISH", 0.75),
        fno_high_iv_vix_threshold=_parse_float(env, "FNO_HIGH_IV_VIX_THRESHOLD", 15.0),
        fno_iv_rank_threshold=_parse_float(env, "FNO_IV_RANK_THRESHOLD", 70.0),
        # Expiry-day module
        expiry_alerts_enabled=_parse_bool(env, "EXPIRY_ALERTS_ENABLED", False),
        expiry_shadow_mode=_parse_bool(env, "EXPIRY_SHADOW_MODE", False),
        expiry_max_loss_per_trade_inr=_parse_optional_float(env, "EXPIRY_MAX_LOSS_PER_TRADE_INR"),
        expiry_max_loss_per_day_inr=_parse_optional_float(env, "EXPIRY_MAX_LOSS_PER_DAY_INR"),
        expiry_scan_start=_parse_time(env, "EXPIRY_SCAN_START", time(9, 30)),
        expiry_scan_end=_parse_time(env, "EXPIRY_SCAN_END", time(14, 45)),
        expiry_force_exit_time=_parse_time(env, "EXPIRY_FORCE_EXIT_TIME", time(15, 10)),
        expiry_outcome_cutoff_time=_parse_time(env, "EXPIRY_OUTCOME_CUTOFF_TIME", time(15, 15)),
        expiry_scan_interval_seconds=_parse_int(env, "EXPIRY_SCAN_INTERVAL_SECONDS", 900),
        expiry_status_interval_seconds=_parse_int(env, "EXPIRY_STATUS_INTERVAL_SECONDS", 120),
        expiry_chain_refresh_seconds=_parse_int(env, "EXPIRY_CHAIN_REFRESH_SECONDS", 60),
        expiry_max_data_age_seconds=_parse_int(env, "EXPIRY_MAX_DATA_AGE_SECONDS", 30),
        expiry_spread_limit_pct=_parse_float(env, "EXPIRY_SPREAD_LIMIT_PCT", 0.015),
        expiry_min_option_volume=_parse_int(env, "EXPIRY_MIN_OPTION_VOLUME", 500),
        expiry_min_option_oi=_parse_int(env, "EXPIRY_MIN_OPTION_OI", 10_000),
        expiry_min_top_book_lots=_parse_int(env, "EXPIRY_MIN_TOP_BOOK_LOTS", 3),
        expiry_min_net_rr=_parse_float(env, "EXPIRY_MIN_NET_RR", 1.5),
        expiry_valid_until_minutes=_parse_int(env, "EXPIRY_VALID_UNTIL_MINUTES", 10),
        expiry_leg_stop_pct=_parse_float(env, "EXPIRY_LEG_STOP_PCT", 0.30),
        # Pre-open scanner (isolated 09:10 IST feature)
        preopen_alerts_enabled=_parse_bool(env, "PREOPEN_ALERTS_ENABLED", False),
        preopen_require_calibration=_parse_bool(env, "PREOPEN_REQUIRE_CALIBRATION", True),
        preopen_max_alerts=_parse_int(env, "PREOPEN_MAX_ALERTS", 8),
        preopen_min_confidence=_parse_float(env, "PREOPEN_MIN_CONFIDENCE", 0.80),
        preopen_min_median_turnover_inr=_parse_float(env, "PREOPEN_MIN_MEDIAN_TURNOVER_INR", 50_000_000.0),
        preopen_min_price_inr=_parse_float(env, "PREOPEN_MIN_PRICE_INR", 50.0),
        preopen_database_path=_resolve_project_path(env.get("PREOPEN_DATABASE_PATH") or "storage/preopen.db"),
        preopen_calibration_path=_resolve_project_path(
            env.get("PREOPEN_CALIBRATION_PATH") or "settings/preopen_calibration.json"
        ),
        # Per-section on/off switches
        intraday_alert_active=_parse_bool(env, "INTRADAY_ALERT_ACTIVE", True),
        fno_alert_active=_parse_bool(env, "FNO_ALERT_ACTIVE", True),
        option_chain_alert_active=_parse_bool(env, "OPTION_CHAIN_ALERT_ACTIVE", True),
        swing_alert_active=_parse_bool(env, "SWING_ALERT_ACTIVE", True),
        expiry_alert_active=_parse_optional_bool(env, "EXPIRY_ALERT_ACTIVE"),
        preopen_alert_active=_parse_optional_bool(env, "PREOPEN_ALERT_ACTIVE"),
        # Runtime
        timezone=raw_timezone,
        stream_start_time=_parse_time(env, "STREAM_START_TIME", time(9, 10)),
        market_open=_parse_time(env, "MARKET_OPEN", time(9, 15)),
        market_close=_parse_time(env, "MARKET_CLOSE", time(15, 30)),
        candle_close_grace_seconds=_parse_float(env, "CANDLE_CLOSE_GRACE_SECONDS", 2.0),
        intraday_max_alert_age_seconds=_parse_float(env, "INTRADAY_MAX_ALERT_AGE_SECONDS", 60.0),
        telegram_send_retries=_parse_int(env, "TELEGRAM_SEND_RETRIES", 3),
        telegram_retry_base_seconds=_parse_float(env, "TELEGRAM_RETRY_BASE_SECONDS", 0.5),
        stream_queue_size=_parse_int(env, "STREAM_QUEUE_SIZE", 10_000),
        eval_queue_size=_parse_int(env, "EVAL_QUEUE_SIZE", 10_000),
        alert_queue_size=_parse_int(env, "ALERT_QUEUE_SIZE", 2_000),
        crash_alert_cooldown_seconds=_parse_int(env, "CRASH_ALERT_COOLDOWN_SECONDS", 900),
        feed_stale_seconds=_parse_int(env, "FEED_STALE_SECONDS", 5),
        api_min_interval_seconds=_parse_float(env, "UPSTOX_MIN_REQUEST_INTERVAL_SECONDS", 1.1),
        api_timeout_seconds=_parse_int(env, "API_TIMEOUT_SECONDS", 10),
        max_api_retries=_parse_int(env, "MAX_API_RETRIES", 3),
        log_level=raw_log_level,
        log_path=_resolve_project_path(raw_log_path),
    )


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """Return the cached singleton Settings instance."""
    return load_settings()
