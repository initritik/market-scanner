"""WAL-safe SQLite backup helper using sqlite3.Connection.backup() with retention and disk check."""

from __future__ import annotations

import asyncio
import logging
import shutil
import sqlite3
from datetime import date
from pathlib import Path
from typing import Any

from storage.db import Database

logger = logging.getLogger(__name__)


def _perform_sqlite_backup(source_path: Path, backup_dir: Path, backup_name: str, keep: int) -> dict[str, Any]:
    backup_dir.mkdir(parents=True, exist_ok=True)
    target_path = backup_dir / backup_name
    tmp_path = backup_dir / f"{backup_name}.tmp"
    if tmp_path.exists():
        tmp_path.unlink()

    src_conn = sqlite3.connect(str(source_path), timeout=30.0)
    dst_conn = sqlite3.connect(str(tmp_path), timeout=30.0)
    try:
        src_conn.backup(dst_conn)
        check_row = dst_conn.execute("PRAGMA integrity_check;").fetchone()
        integrity = str(check_row[0]) if check_row is not None else "unknown"
        if integrity.lower() != "ok":
            raise RuntimeError(f"SQLite backup integrity_check failed: {integrity}")
    except Exception:
        dst_conn.close()
        src_conn.close()
        if tmp_path.exists():
            tmp_path.unlink()
        raise
    else:
        dst_conn.close()
        src_conn.close()

    tmp_path.replace(target_path)

    backups = sorted(
        (p for p in backup_dir.glob("scanner_*.db") if p.is_file()),
        key=lambda p: p.name,
        reverse=True,
    )
    pruned: list[str] = []
    for old_path in backups[keep:]:
        try:
            old_path.unlink()
            pruned.append(old_path.name)
        except OSError as exc:
            logger.warning("Failed to prune old backup %s: %s", old_path.name, exc)

    usage = shutil.disk_usage(backup_dir)
    free_mb = round(usage.free / (1024 * 1024), 1)
    size_kb = round(target_path.stat().st_size / 1024, 1)

    return {
        "backup_path": str(target_path),
        "backup_name": target_path.name,
        "size_kb": size_kb,
        "integrity": integrity,
        "retained_count": min(len(backups), keep),
        "pruned": pruned,
        "free_disk_mb": free_mb,
    }


async def backup_database(
    database: Database,
    *,
    backup_dir: Path,
    trading_day: date,
    keep: int = 7,
    min_free_disk_mb: float = 500.0,
) -> dict[str, Any]:
    """Checkpoint SQLite WAL, write a hot backup via SQLite backup API, prune, and check disk space."""
    if keep < 1:
        raise ValueError("keep must be >= 1.")
    try:
        await database.checkpoint()
    except RuntimeError:
        pass

    backup_name = f"scanner_{trading_day.isoformat()}.db"
    result = await asyncio.to_thread(
        _perform_sqlite_backup,
        database.path,
        backup_dir,
        backup_name,
        keep,
    )
    low_disk = float(result["free_disk_mb"]) < float(min_free_disk_mb)
    result["low_disk_warning"] = low_disk
    result["min_free_disk_mb"] = float(min_free_disk_mb)
    if low_disk:
        logger.warning(
            "Low disk space after backup: %.1f MB free (threshold %.1f MB).",
            result["free_disk_mb"],
            min_free_disk_mb,
        )
    return result
