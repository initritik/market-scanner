"""Timezone-aware IST clock and exchange timestamp helpers."""

from __future__ import annotations

from datetime import date, datetime, timezone
from zoneinfo import ZoneInfo

from common.errors import DataValidationError

IST_TIMEZONE_NAME = "Asia/Kolkata"
IST = ZoneInfo(IST_TIMEZONE_NAME)

_NS_THRESHOLD = 1_000_000_000_000_000_000
_US_THRESHOLD = 1_000_000_000_000_000
_MS_THRESHOLD = 1_000_000_000_000


def now_ist() -> datetime:
    """Return the current timezone-aware datetime in Asia/Kolkata."""
    return datetime.now(tz=IST)


def to_ist(value: datetime) -> datetime:
    """Convert a timezone-aware datetime to Asia/Kolkata.

    Raises DataValidationError if the datetime is naive.
    """
    if not isinstance(value, datetime):
        raise DataValidationError(f"Expected datetime, got {type(value).__name__}.")
    if value.tzinfo is None or value.utcoffset() is None:
        raise DataValidationError("Naive datetime values are not allowed; timezone info is required.")
    return value.astimezone(IST)


def parse_exchange_timestamp(value: str | int) -> datetime:
    """Parse an exchange timestamp string or Unix epoch integer into an IST datetime.

    Supports:
    - Unix epoch integers in seconds, milliseconds, microseconds, or nanoseconds.
    - Numeric strings representing any of the above integer epoch formats.
    - ISO-8601 date/datetime strings (naive values are interpreted in Asia/Kolkata).
    """
    if isinstance(value, bool):
        raise DataValidationError("Boolean is not a valid exchange timestamp.")

    if isinstance(value, int):
        abs_value = abs(value)
        if abs_value >= _NS_THRESHOLD:
            seconds = value / 1_000_000_000
        elif abs_value >= _US_THRESHOLD:
            seconds = value / 1_000_000
        elif abs_value >= _MS_THRESHOLD:
            seconds = value / 1_000
        else:
            seconds = float(value)
        try:
            dt_utc = datetime.fromtimestamp(seconds, tz=timezone.utc)
        except (OSError, OverflowError, ValueError) as exc:
            raise DataValidationError("Exchange timestamp integer is out of range.") from exc
        return dt_utc.astimezone(IST)

    if isinstance(value, str):
        raw = value.strip()
        if not raw:
            raise DataValidationError("Exchange timestamp string must not be empty.")

        numeric_candidate = raw[1:] if raw.startswith("-") else raw
        if numeric_candidate.isdigit():
            return parse_exchange_timestamp(int(raw))

        iso_candidate = f"{raw[:-1]}+00:00" if raw.endswith(("Z", "z")) else raw
        try:
            parsed = datetime.fromisoformat(iso_candidate)
        except ValueError as exc:
            raise DataValidationError("Invalid ISO-8601 exchange timestamp format.") from exc

        if parsed.tzinfo is None or parsed.utcoffset() is None:
            return parsed.replace(tzinfo=IST)
        return to_ist(parsed)

    raise DataValidationError(f"Unsupported exchange timestamp type: {type(value).__name__}.")


def current_trading_date() -> date:
    """Return today's date in Asia/Kolkata."""
    return now_ist().date()


def is_weekday(value: date) -> bool:
    """Return True if the given date falls on Monday through Friday."""
    if not isinstance(value, date):
        raise DataValidationError(f"Expected date, got {type(value).__name__}.")
    return value.weekday() < 5
