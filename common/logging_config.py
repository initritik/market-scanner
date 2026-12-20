"""Console-independent rotating file logging configuration with secret redaction."""

from __future__ import annotations

import logging
import re
from logging.handlers import WatchedFileHandler
from pathlib import Path

from common.errors import ConfigurationError

VALID_LOG_LEVELS = frozenset({"CRITICAL", "ERROR", "WARNING", "INFO", "DEBUG", "NOTSET"})
_HANDLER_TAG = "_market_scanner_file_handler"

_REDACT_PATTERNS: tuple[tuple[re.Pattern[str], str], ...] = (
    # Authorization headers (e.g., "Authorization: Bearer <token>")
    (
        re.compile(r"(?i)(authorization\s*[:=]\s*)(?:bearer|basic|token)?\s*[^\s,;\"']+"),
        r"\1[REDACTED]",
    ),
    # Standalone Bearer tokens
    (
        re.compile(r"(?i)(bearer\s+)[^\s,;\"']+"),
        r"\1[REDACTED]",
    ),
    # Telegram Bot API tokens embedded in URLs or plain text
    (
        re.compile(r"(bot)\d+:[A-Za-z0-9_-]{20,}"),
        r"\1[REDACTED]",
    ),
    # Key-value secrets in logs/query strings
    (
        re.compile(
            r"(?i)((?:upstox_access_token|telegram_bot_token|access_token|api_secret|client_secret|token)"
            r"\s*[:=]\s*[\"']?)[^\s&,;\"']+"
        ),
        r"\1[REDACTED]",
    ),
)


def redact_secrets(text: str) -> str:
    """Mask bearer tokens, authorization headers, and known secret assignments."""
    redacted = text
    for pattern, replacement in _REDACT_PATTERNS:
        redacted = pattern.sub(replacement, redacted)
    return redacted


class SecretRedactionFilter(logging.Filter):
    """Logging filter that scrubs secrets and full authorization headers from records."""

    def filter(self, record: logging.LogRecord) -> bool:
        try:
            rendered = record.getMessage()
        except Exception:
            rendered = str(record.msg)
        redacted = redact_secrets(rendered)
        if redacted != rendered:
            record.msg = redacted
            record.args = ()
        return True


def configure_logging(log_path: Path, level: str) -> None:
    """Configure a console-independent WatchedFileHandler logger.

    Creates parent directories if needed, replaces any previously installed
    market-scanner file handler (and removes console stream handlers on root),
    and attaches a secret-redaction filter.
    """
    normalized_level = level.strip().upper() if isinstance(level, str) else ""
    if normalized_level not in VALID_LOG_LEVELS:
        raise ConfigurationError(
            f"Invalid log level '{normalized_level}'. Expected one of: {', '.join(sorted(VALID_LOG_LEVELS))}."
        )

    resolved_path = Path(log_path).expanduser().resolve()
    resolved_path.parent.mkdir(parents=True, exist_ok=True)

    root_logger = logging.getLogger()
    root_logger.setLevel(getattr(logging, normalized_level))

    for handler in list(root_logger.handlers):
        is_managed = getattr(handler, _HANDLER_TAG, False)
        is_console_stream = isinstance(handler, logging.StreamHandler) and not isinstance(
            handler, logging.FileHandler
        )
        if is_managed or is_console_stream:
            root_logger.removeHandler(handler)
            handler.close()

    file_handler = WatchedFileHandler(resolved_path, encoding="utf-8")
    file_handler.setLevel(getattr(logging, normalized_level))
    file_handler.setFormatter(
        logging.Formatter(
            fmt="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
            datefmt="%Y-%m-%dT%H:%M:%S%z",
        )
    )
    file_handler.addFilter(SecretRedactionFilter())
    setattr(file_handler, _HANDLER_TAG, True)

    root_logger.addHandler(file_handler)
