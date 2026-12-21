"""Linux memory-inspection utility reading /proc without psutil."""

from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path
from typing import Any

DEFAULT_MEMORY_BUDGET_MB = 350.0
DEFAULT_MEMORY_HIGH_MB = 320.0


def _parse_kb_value(line: str) -> int | None:
    parts = line.split()
    if len(parts) < 2:
        return None
    try:
        return int(parts[1])
    except ValueError:
        return None


def parse_proc_status(text: str) -> dict[str, Any]:
    """Parse relevant fields from Linux ``/proc/<pid>/status`` text."""
    result: dict[str, Any] = {
        "pid": None,
        "name": None,
        "rss_mb": None,
        "vms_mb": None,
    }
    for line in text.splitlines():
        if line.startswith("Pid:"):
            parts = line.split()
            if len(parts) >= 2 and parts[1].isdigit():
                result["pid"] = int(parts[1])
        elif line.startswith("Name:"):
            result["name"] = line.split(":", 1)[1].strip()
        elif line.startswith("VmRSS:"):
            kb = _parse_kb_value(line)
            if kb is not None:
                result["rss_mb"] = kb / 1024.0
        elif line.startswith("VmSize:"):
            kb = _parse_kb_value(line)
            if kb is not None:
                result["vms_mb"] = kb / 1024.0
    return result


def parse_proc_meminfo(text: str) -> dict[str, float | None]:
    """Parse system available memory and swap usage from Linux ``/proc/meminfo`` text."""
    values_kb: dict[str, int] = {}
    for line in text.splitlines():
        for key in ("MemAvailable:", "SwapTotal:", "SwapFree:"):
            if line.startswith(key):
                kb = _parse_kb_value(line)
                if kb is not None:
                    values_kb[key[:-1]] = kb

    mem_avail_mb = values_kb["MemAvailable"] / 1024.0 if "MemAvailable" in values_kb else None
    swap_total_mb = values_kb["SwapTotal"] / 1024.0 if "SwapTotal" in values_kb else None
    swap_free_mb = values_kb["SwapFree"] / 1024.0 if "SwapFree" in values_kb else None
    swap_used_mb = (
        (swap_total_mb - swap_free_mb)
        if swap_total_mb is not None and swap_free_mb is not None
        else None
    )
    return {
        "system_available_mb": mem_avail_mb,
        "swap_total_mb": swap_total_mb,
        "swap_used_mb": swap_used_mb,
    }


def inspect_memory(
    pid: int | None = None,
    *,
    budget_mb: float = DEFAULT_MEMORY_BUDGET_MB,
    proc_root: Path = Path("/proc"),
) -> dict[str, Any]:
    """Inspect process and system memory stats from ``/proc`` (no psutil required)."""
    status_path = proc_root / "self" / "status" if pid is None else proc_root / str(pid) / "status"
    meminfo_path = proc_root / "meminfo"

    report: dict[str, Any] = {
        "pid": pid if pid is not None else os.getpid(),
        "name": None,
        "rss_mb": None,
        "vms_mb": None,
        "system_available_mb": None,
        "swap_total_mb": None,
        "swap_used_mb": None,
        "budget_mb": float(budget_mb),
        "within_budget": None,
        "proc_available": status_path.is_file(),
    }

    if status_path.is_file():
        parsed_status = parse_proc_status(status_path.read_text(encoding="utf-8", errors="replace"))
        if parsed_status["pid"] is not None:
            report["pid"] = parsed_status["pid"]
        report["name"] = parsed_status["name"]
        report["rss_mb"] = parsed_status["rss_mb"]
        report["vms_mb"] = parsed_status["vms_mb"]
        if parsed_status["rss_mb"] is not None:
            report["within_budget"] = parsed_status["rss_mb"] <= budget_mb

    if meminfo_path.is_file():
        report.update(parse_proc_meminfo(meminfo_path.read_text(encoding="utf-8", errors="replace")))

    return report


def _fmt_mb(value: float | None) -> str:
    return f"{value:.2f} MB" if value is not None else "N/A"


def format_memory_report(report: dict[str, Any]) -> str:
    """Format memory report dict as concise human-readable text."""
    lines = [
        f"PID: {report['pid']}",
        f"RSS: {_fmt_mb(report['rss_mb'])}",
        f"Virtual Memory: {_fmt_mb(report['vms_mb'])}",
        f"System Available Memory: {_fmt_mb(report['system_available_mb'])}",
        f"Swap Used / Total: {_fmt_mb(report['swap_used_mb'])} / {_fmt_mb(report['swap_total_mb'])}",
        f"Configured Memory Budget: {_fmt_mb(report['budget_mb'])}",
    ]
    if report["within_budget"] is True:
        lines.append("Status: OK (within budget)")
    elif report["within_budget"] is False:
        lines.append("Status: WARNING (exceeds configured budget)")
    elif not report["proc_available"]:
        lines.append("Status: /proc unavailable on this platform (run on Linux/EC2 for live RSS)")
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Inspect market-scanner memory usage via /proc.")
    parser.add_argument("pid", nargs="?", type=int, default=None, help="Optional target PID to inspect.")
    parser.add_argument(
        "--budget-mb",
        type=float,
        default=DEFAULT_MEMORY_BUDGET_MB,
        help="Configured process RSS memory budget in MB (default: 350).",
    )
    args = parser.parse_args(argv)

    report = inspect_memory(args.pid, budget_mb=args.budget_mb)
    print(format_memory_report(report))

    if report["within_budget"] is False:
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
