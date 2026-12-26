"""Short-form fill parser for expiry-day legs (e.g. '1=112.5x2, 2=40x2')."""

from __future__ import annotations

import math
import re
from collections.abc import Collection

from common.errors import DataValidationError

_ENTRY_RE = re.compile(r"^\s*(\d+)\s*=\s*([0-9]+(?:\.[0-9]+)?)\s*[xX×]\s*(\d+)\s*$")


def parse_expiry_fills(
    text: str,
    *,
    allowed_leg_numbers: Collection[int],
    required_leg_numbers: Collection[int] | None = None,
) -> dict[int, tuple[float, int]]:
    """Parse ``"1=112.5x2, 2=40x2"`` into ``{leg_number: (fill_price, lots)}``."""
    if not isinstance(text, str) or not text.strip():
        raise DataValidationError("Expected format like '1=112.5x2, 2=40x2'.")

    allowed = {int(n) for n in allowed_leg_numbers}
    if not allowed:
        raise DataValidationError("No planned legs available for this recommendation.")

    parts = [p.strip() for p in re.split(r"[,;\n]+", text.strip()) if p.strip()]
    if not parts:
        raise DataValidationError("Expected format like '1=112.5x2, 2=40x2'.")

    fills: dict[int, tuple[float, int]] = {}
    for part in parts:
        match = _ENTRY_RE.match(part)
        if not match:
            raise DataValidationError(
                f"Invalid fill entry '{part}'. Use '<leg>=<price>x<lots>', e.g. '1=112.5x2, 2=40x2'."
            )
        leg_no = int(match.group(1))
        price = float(match.group(2))
        lots = int(match.group(3))

        if leg_no not in allowed:
            raise DataValidationError(f"Leg {leg_no} is not among the valid legs: {sorted(allowed)}.")
        if leg_no in fills:
            raise DataValidationError(f"Duplicate fill entered for leg {leg_no}.")
        if not math.isfinite(price) or price <= 0:
            raise DataValidationError(f"Fill price for leg {leg_no} must be positive.")
        if lots <= 0:
            raise DataValidationError(f"Lots for leg {leg_no} must be a positive integer.")
        fills[leg_no] = (price, lots)

    if required_leg_numbers is not None:
        required = {int(n) for n in required_leg_numbers}
        missing = sorted(required - set(fills.keys()))
        if missing:
            raise DataValidationError(f"Missing fill(s) for selected leg(s): {missing}.")

    return fills
