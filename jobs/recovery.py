"""Startup and mid-day crash recovery orchestration for market-scanner."""

from __future__ import annotations

import logging
from collections.abc import Awaitable, Callable
from datetime import date, datetime, time
from typing import Any

from alerts.telegram_bot import ScannerTelegramBot
from common.clock import is_weekday, now_ist, to_ist
from common.logging_config import redact_secrets
from config import Settings
from jobs.scheduler import ScannerScheduler
from storage.repositories import ScannerRepository

logger = logging.getLogger(__name__)

_PREMARKET_TIME = time(8, 45)
_FNO_START_TIME = time(9, 20)
_FNO_STOP_TIME = time(15, 0)
_SWING_GAP_TIME = time(9, 25)
_SQUAREOFF_TIME = time(15, 5)
_SWING_EOD_TIME = time(15, 45)
_GRADING_TIME = time(15, 50)
_BACKUP_TIME = time(15, 55)
_CHECKPOINT_TIME = time(16, 25)

_TERMINAL_CLOSED_STATUSES = frozenset({"SKIPPED_HOLIDAY", "SKIPPED_WEEKEND"})


def format_recovery_message(report: dict[str, Any]) -> str:
    """Format a single concise Telegram startup recovery summary."""
    day_str = str(report["trading_day"])
    time_str = str(report["started_at_time"])
    if report.get("market_closed_reason"):
        reason = str(report["market_closed_reason"])
        return f"Startup recovery ({day_str} {time_str} IST): {reason} — no jobs run."

    lines = [f"Startup recovery ({day_str} {time_str} IST):"]
    if report.get("crash_restart_detected"):
        lines.append("WARNING: Unclean prior exit / crash restart detected.")

    interrupted = report.get("interrupted_jobs") or []
    if interrupted:
        lines.append(f"Interrupted reset: {', '.join(interrupted)}")

    recovered = report.get("recovered") or []
    lines.append(f"Recovered: {', '.join(recovered) if recovered else 'none due'}")

    already_done = report.get("already_completed") or []
    if already_done:
        lines.append(f"Already completed: {', '.join(already_done)}")

    disabled = report.get("disabled") or []
    if disabled:
        lines.append(f"Disabled: {', '.join(disabled)}")

    backfill = report.get("backfill")
    if isinstance(backfill, dict):
        lines.append(
            "Backfill: "
            f"or_rebuilt={backfill.get('or_rebuilt', 0)}/{backfill.get('total', 0)}, "
            f"bars={backfill.get('bars_seeded', 0)}, "
            f"failed={backfill.get('failed', 0)}"
            + (" (auth_expired)" if backfill.get("auth_expired") else "")
        )

    restored = report.get("restored") or {}
    if restored:
        lines.append(
            "Restored: "
            f"sent_alerts={restored.get('sent_alerts', 0)}, "
            f"muted_symbols={restored.get('muted_symbols', 0)}, "
            f"mute_all={restored.get('mute_all', False)}, "
            f"loss_locked={restored.get('loss_locked', False)}, "
            f"open_trade_keys={restored.get('open_trade_keys', 0)}, "
            f"ban_status={restored.get('ban_status', 'UNKNOWN')}"
        )

    not_recovered = report.get("not_recovered") or []
    lines.append(f"Not recovered: {', '.join(not_recovered) if not_recovered else 'none'}")
    return "\n".join(lines)


async def run_startup_recovery(
    *,
    settings: Settings,
    repository: ScannerRepository,
    scheduler: ScannerScheduler,
    telegram_bot: ScannerTelegramBot,
    restore_state_fn: Callable[[date], Awaitable[dict[str, Any]]],
    backfill_fn: Callable[[date, datetime], Awaitable[dict[str, Any]]],
    clock: Callable[[], datetime] = now_ist,
    holiday_checker: Callable[[date], Awaitable[bool]] | None = None,
    ban_retry_fn: Callable[[date], Awaitable[dict[str, Any]]] | None = None,
    was_crash: bool = False,
    suppress_crash_alert: bool = False,
    on_crash_alert_sent: Callable[[datetime], None] | None = None,
) -> dict[str, Any]:
    """Run overdue trading-day jobs in dependency order and send one Telegram summary.

    Weekends and NSE holidays execute no jobs. Completed one-shot jobs are never
    re-run, while FAILED, TOKEN_EXPIRED (for premarket), and jobs left RUNNING by
    a prior crash are retried. Process-scoped live services (WebSocket stream and
    F&O polling) always restart when startup occurs inside their active windows.
    """
    now_dt = to_ist(clock())
    trading_day = now_dt.date()
    current_time = now_dt.timetz().replace(tzinfo=None)
    day_iso = trading_day.isoformat()

    report: dict[str, Any] = {
        "trading_day": day_iso,
        "started_at_time": current_time.strftime("%H:%M"),
        "market_closed_reason": None,
        "crash_restart_detected": bool(was_crash),
        "crash_alert_suppressed": False,
        "interrupted_jobs": [],
        "recovered": [],
        "already_completed": [],
        "disabled": [],
        "not_recovered": [],
        "restored": {},
        "backfill": None,
        "message": "",
    }

    async def _send_summary() -> dict[str, Any]:
        message = format_recovery_message(report)
        report["message"] = message
        logger.info(message.replace("\n", " | "))
        if report["crash_restart_detected"] and suppress_crash_alert:
            report["crash_alert_suppressed"] = True
            logger.warning("Suppressing repeated crash-restart Telegram alert inside cooldown window.")
            return report
        try:
            await telegram_bot.send_notification(message)
            if report["crash_restart_detected"] and on_crash_alert_sent is not None:
                on_crash_alert_sent(now_dt)
        except Exception as exc:
            logger.error("Failed to send recovery Telegram message: %s", redact_secrets(str(exc)))
        return report

    # 1. Weekend check — run nothing.
    if not is_weekday(trading_day):
        report["market_closed_reason"] = "Weekend"
        return await _send_summary()

    # 2. Known NSE holiday check (from cached calendar or prior premarket run) — run nothing.
    check_holiday = holiday_checker or scheduler.is_holiday
    pm_sched_key = f"PREMARKET_INGESTION:{day_iso}"
    pm_inner_key = f"premarket:{day_iso}"
    pm_sched_status = await repository.get_job_status(pm_sched_key)
    pm_inner_status = await repository.get_job_status(pm_inner_key)

    if await check_holiday(trading_day) or (
        pm_sched_status in _TERMINAL_CLOSED_STATUSES or pm_inner_status in _TERMINAL_CLOSED_STATUSES
    ):
        report["market_closed_reason"] = "NSE holiday"
        return await _send_summary()

    # 3. Reset any jobs left RUNNING by a prior crash so they can re-run cleanly.
    interrupted = await repository.mark_running_jobs_interrupted(trading_day)
    report["interrupted_jobs"] = interrupted
    if interrupted:
        report["crash_restart_detected"] = True
        logger.warning("Marked %d interrupted RUNNING job(s) as FAILED for retry: %s", len(interrupted), interrupted)
        # Refresh premarket statuses after crash cleanup.
        pm_sched_status = await repository.get_job_status(pm_sched_key)
        pm_inner_status = await repository.get_job_status(pm_inner_key)

    # 4. Dependency 1: Premarket (due at 08:45 IST).
    premarket_usable = True
    token_expired = False
    if not settings.needs_premarket:
        report["disabled"].append("PREMARKET_INGESTION")
    elif current_time >= _PREMARKET_TIME:
        if pm_sched_status == "COMPLETED" or pm_inner_status == "COMPLETED":
            report["already_completed"].append("PREMARKET_INGESTION")
            # Retry only the F&O ban list once on restart if premarket succeeded earlier without it.
            if settings.needs_ban_list and ban_retry_fn is not None:
                ban_state = await repository.get_fno_ban_status(trading_day)
                if not ban_state["fetched_ok"]:
                    retry_res = await ban_retry_fn(trading_day)
                    if retry_res.get("fetched_ok"):
                        report["recovered"].append("FNO_BAN_LIST")
                    else:
                        report["not_recovered"].append("FNO_BAN_LIST (FAILED)")
        else:
            pm_outcome = await scheduler._run_premarket()
            new_pm_status = await repository.get_job_status(pm_sched_key)
            if new_pm_status in _TERMINAL_CLOSED_STATUSES or (
                isinstance(pm_outcome, dict)
                and not pm_outcome.get("market_open")
                and not pm_outcome.get("token_expired")
                and new_pm_status != "FAILED"
            ):
                report["market_closed_reason"] = (
                    "Weekend" if new_pm_status == "SKIPPED_WEEKEND" else "NSE holiday"
                )
                return await _send_summary()
            if new_pm_status == "TOKEN_EXPIRED" or (
                isinstance(pm_outcome, dict) and pm_outcome.get("token_expired")
            ):
                token_expired = True
                premarket_usable = False
                report["not_recovered"].append("PREMARKET_INGESTION (token_expired)")
            elif new_pm_status == "COMPLETED":
                report["recovered"].append("PREMARKET_INGESTION")
            else:
                premarket_usable = False
                report["not_recovered"].append(f"PREMARKET_INGESTION ({new_pm_status or 'FAILED'})")

    # 5. Restore persisted runtime state (sent alerts, mutes, loss lock, open trades, ban status).
    restored = await restore_state_fn(trading_day)
    report["restored"] = restored

    has_instruments = bool(await repository.get_active_instruments())
    can_use_market_data = has_instruments and not token_expired
    if (
        settings.needs_premarket
        and current_time >= _PREMARKET_TIME
        and not premarket_usable
        and has_instruments
        and not token_expired
    ):
        logger.warning(
            "Premarket did not complete, but active instruments exist in DB; continuing recovery in degraded mode."
        )

    # 6. Dependency 2: WebSocket stream (09:10 - 15:30 IST; live service restarts on crash).
    stream_check = getattr(scheduler, "_is_stream_needed", None)
    stream_needed = bool(await stream_check()) if callable(stream_check) else settings.needs_stream
    if not stream_needed:
        report["disabled"].append("START_WEBSOCKET_STREAM")
    elif settings.stream_start_time <= current_time < settings.market_close:
        if (has_instruments or not settings.needs_stream) and not token_expired:
            await scheduler._run_start_stream(allow_restart=True)
            stream_status = await repository.get_job_status(f"START_WEBSOCKET_STREAM:{day_iso}")
            if stream_status == "COMPLETED":
                report["recovered"].append("START_WEBSOCKET_STREAM")
            else:
                report["not_recovered"].append(f"START_WEBSOCKET_STREAM ({stream_status or 'FAILED'})")
        else:
            reason = "token_expired" if token_expired else "no_instruments"
            report["not_recovered"].append(f"START_WEBSOCKET_STREAM ({reason})")
    elif current_time >= settings.market_close:
        report["not_recovered"].append("START_WEBSOCKET_STREAM (market_closed)")

    # 7. Mid-day intraday backfill (09:15 - 15:30 IST): rebuild OR and recent 1m bars with zero historical alerts.
    if not settings.needs_startup_backfill:
        report["disabled"].append("INTRADAY_BACKFILL")
    elif settings.market_open <= current_time < settings.market_close:
        if can_use_market_data:
            backfill_stats = await backfill_fn(trading_day, now_dt)
            report["backfill"] = backfill_stats
            if backfill_stats.get("auth_expired"):
                token_expired = True
                can_use_market_data = False
                report["not_recovered"].append("INTRADAY_BACKFILL (token_expired)")
            elif backfill_stats.get("failed", 0) > 0:
                report["recovered"].append(
                    f"INTRADAY_BACKFILL (partial: failed={backfill_stats['failed']})"
                )
            else:
                report["recovered"].append("INTRADAY_BACKFILL")
        else:
            reason = "token_expired" if token_expired else "no_instruments"
            report["not_recovered"].append(f"INTRADAY_BACKFILL ({reason})")

    # 8. Dependency 3: F&O polling (09:20 - 15:00 IST; live loop restarts on crash).
    if not settings.option_chain_alert_active:
        report["disabled"].append("START_FNO_POLLING")
    elif _FNO_START_TIME <= current_time < _FNO_STOP_TIME:
        if can_use_market_data:
            await scheduler._run_start_fno_polling(allow_restart=True)
            fno_status = await repository.get_job_status(f"START_FNO_POLLING:{day_iso}")
            if fno_status == "COMPLETED":
                report["recovered"].append("START_FNO_POLLING")
            else:
                report["not_recovered"].append(f"START_FNO_POLLING ({fno_status or 'FAILED'})")
        else:
            reason = "token_expired" if token_expired else "no_instruments"
            report["not_recovered"].append(f"START_FNO_POLLING ({reason})")
    elif current_time >= _FNO_STOP_TIME:
        report["not_recovered"].append("START_FNO_POLLING (window_ended)")

    # 9. Dependency 4: Swing gap invalidation (09:25 - 15:30 IST).
    if not settings.swing_alert_active:
        report["disabled"].append("SWING_GAP_INVALIDATION")
    elif _SWING_GAP_TIME <= current_time < settings.market_close:
        gap_status = await repository.get_job_status(f"SWING_GAP_INVALIDATION:{day_iso}")
        if gap_status == "COMPLETED":
            report["already_completed"].append("SWING_GAP_INVALIDATION")
        else:
            await scheduler._run_swing_gap_invalidation()
            new_gap_status = await repository.get_job_status(f"SWING_GAP_INVALIDATION:{day_iso}")
            if new_gap_status == "COMPLETED":
                report["recovered"].append("SWING_GAP_INVALIDATION")
            else:
                report["not_recovered"].append(f"SWING_GAP_INVALIDATION ({new_gap_status or 'FAILED'})")
    elif current_time >= settings.market_close:
        if await repository.get_job_status(f"SWING_GAP_INVALIDATION:{day_iso}") != "COMPLETED":
            report["not_recovered"].append("SWING_GAP_INVALIDATION (market_closed)")

    # 10. MIS square-off reminder (15:05 - 15:30 IST).
    if _SQUAREOFF_TIME <= current_time < settings.market_close:
        sq_status = await repository.get_job_status(f"MIS_SQUAREOFF_REMINDER:{day_iso}")
        if sq_status == "COMPLETED":
            report["already_completed"].append("MIS_SQUAREOFF_REMINDER")
        else:
            await scheduler._run_squareoff_reminder()
            new_sq_status = await repository.get_job_status(f"MIS_SQUAREOFF_REMINDER:{day_iso}")
            if new_sq_status == "COMPLETED":
                report["recovered"].append("MIS_SQUAREOFF_REMINDER")
            else:
                report["not_recovered"].append(f"MIS_SQUAREOFF_REMINDER ({new_sq_status or 'FAILED'})")

    # 11. Dependency 5 (post-close): Swing EOD scan (15:45 IST+).
    if not settings.swing_alert_active:
        report["disabled"].append("SWING_EOD_SCAN")
    elif current_time >= _SWING_EOD_TIME:
        eod_status = await repository.get_job_status(f"SWING_EOD_SCAN:{day_iso}")
        if eod_status == "COMPLETED":
            report["already_completed"].append("SWING_EOD_SCAN")
        elif can_use_market_data:
            await scheduler._run_swing_eod_scan()
            new_eod_status = await repository.get_job_status(f"SWING_EOD_SCAN:{day_iso}")
            if new_eod_status == "COMPLETED":
                report["recovered"].append("SWING_EOD_SCAN")
            else:
                report["not_recovered"].append(f"SWING_EOD_SCAN ({new_eod_status or 'FAILED'})")
        else:
            reason = "token_expired" if token_expired else "no_instruments"
            report["not_recovered"].append(f"SWING_EOD_SCAN ({reason})")

    # 12. Dependency 6 (post-close): Grading & daily summary (15:50 IST+).
    if current_time >= _GRADING_TIME:
        grade_status = await repository.get_job_status(f"DAILY_SIGNAL_GRADING_AND_REPORT:{day_iso}")
        if grade_status == "COMPLETED":
            report["already_completed"].append("DAILY_SIGNAL_GRADING_AND_REPORT")
        elif not token_expired:
            await scheduler._run_daily_grading_and_report()
            new_grade_status = await repository.get_job_status(f"DAILY_SIGNAL_GRADING_AND_REPORT:{day_iso}")
            if new_grade_status == "COMPLETED":
                report["recovered"].append("DAILY_SIGNAL_GRADING_AND_REPORT")
            else:
                report["not_recovered"].append(
                    f"DAILY_SIGNAL_GRADING_AND_REPORT ({new_grade_status or 'FAILED'})"
                )
        else:
            report["not_recovered"].append("DAILY_SIGNAL_GRADING_AND_REPORT (token_expired)")

    # 12b. Daily SQLite backup (15:55 IST+).
    if current_time >= _BACKUP_TIME:
        bk_status = await repository.get_job_status(f"DAILY_DATABASE_BACKUP:{day_iso}")
        if bk_status == "COMPLETED":
            report["already_completed"].append("DAILY_DATABASE_BACKUP")
        else:
            await scheduler._run_daily_backup()
            new_bk_status = await repository.get_job_status(f"DAILY_DATABASE_BACKUP:{day_iso}")
            if new_bk_status == "COMPLETED":
                report["recovered"].append("DAILY_DATABASE_BACKUP")
            else:
                report["not_recovered"].append(f"DAILY_DATABASE_BACKUP ({new_bk_status or 'FAILED'})")

    # 13. Final DB checkpoint (16:25 IST+).
    if current_time >= _CHECKPOINT_TIME:
        cp_status = await repository.get_job_status(f"FINAL_DATABASE_CHECKPOINT:{day_iso}")
        if cp_status == "COMPLETED":
            report["already_completed"].append("FINAL_DATABASE_CHECKPOINT")
        else:
            await scheduler._run_final_checkpoint()
            new_cp_status = await repository.get_job_status(f"FINAL_DATABASE_CHECKPOINT:{day_iso}")
            if new_cp_status == "COMPLETED":
                report["recovered"].append("FINAL_DATABASE_CHECKPOINT")
            else:
                report["not_recovered"].append(f"FINAL_DATABASE_CHECKPOINT ({new_cp_status or 'FAILED'})")

    return await _send_summary()
