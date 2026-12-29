"""Empirical Wilson 95% confidence calibration for the pre-open scanner."""

from __future__ import annotations

import json
import math
from pathlib import Path
from typing import Any

from scanners.preopen.models import PreopenCalibrationEntry

_Z_95 = 1.959963984540054


def wilson_confidence_interval(wins: int, total: int, *, z: float = _Z_95) -> tuple[float, float]:
    """Return the exact Wilson score confidence interval ``(low, high)`` in ``[0, 1]``."""
    if total <= 0 or wins < 0 or wins > total:
        return 0.0, 0.0
    p = wins / total
    z2 = z * z
    denom = 1.0 + z2 / total
    center = (p + z2 / (2.0 * total)) / denom
    margin = (z / denom) * math.sqrt((p * (1.0 - p) + z2 / (4.0 * total)) / total)
    return max(0.0, center - margin), min(1.0, center + margin)


def wilson_lower_bound(wins: int, total: int, *, z: float = _Z_95) -> float:
    """Return the lower bound of the Wilson 95% confidence interval."""
    return wilson_confidence_interval(wins, total, z=z)[0]


def load_calibration(path: Path | None) -> dict[str, Any] | None:
    """Load an out-of-sample calibration JSON written by tools/preopen_backtest.py."""
    if path is None:
        return None
    resolved = Path(path)
    if not resolved.is_file():
        return None
    try:
        payload = json.loads(resolved.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError, TypeError, ValueError):
        return None
    if not isinstance(payload, dict) or not isinstance(payload.get("buckets"), dict):
        return None
    return payload


def lookup_calibration(
    calibration: dict[str, Any] | None,
    *,
    universe_bucket: str,
    rule_tier: str,
    min_confidence: float = 0.80,
    min_sample: int = 100,
) -> PreopenCalibrationEntry | None:
    """Look up out-of-sample directional accuracy for ``(universe_bucket, rule_tier)``."""
    if calibration is None:
        return None
    buckets = calibration.get("buckets")
    if not isinstance(buckets, dict):
        return None
    bucket_map = buckets.get(universe_bucket)
    if not isinstance(bucket_map, dict):
        return None
    entry = bucket_map.get(rule_tier)
    if not isinstance(entry, dict):
        return None
    wins = entry.get("wins")
    total = entry.get("total")
    if (
        isinstance(wins, bool)
        or isinstance(total, bool)
        or not isinstance(wins, int)
        or not isinstance(total, int)
        or total <= 0
        or wins < 0
        or wins > total
    ):
        return None
    ci_low, ci_high = wilson_confidence_interval(wins, total)
    meets = total >= min_sample and ci_low >= min_confidence
    return PreopenCalibrationEntry(
        universe_bucket=universe_bucket,
        rule_tier=rule_tier,
        wins=wins,
        total=total,
        hit_rate=round(wins / total, 4),
        ci_low=round(ci_low, 4),
        ci_high=round(ci_high, 4),
        meets_threshold=meets,
    )
