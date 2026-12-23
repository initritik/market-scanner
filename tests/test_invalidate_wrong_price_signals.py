"""Tests for tools/invalidate_wrong_price_signals.py."""

from __future__ import annotations

from datetime import date, datetime, timedelta
from pathlib import Path

import pytest

from common.clock import IST
from common.models import (
    ActiveTrade,
    Candle,
    Direction,
    GradedOutcome,
    Instrument,
    Section,
    Signal,
    SignalStatus,
)
from config import load_settings
from jobs.grading import SignalGrader
from storage.db import Database
from storage.repositories import ScannerRepository
from tools.invalidate_wrong_price_signals import main as tool_main
from tools.invalidate_wrong_price_signals import scan_and_invalidate


def _settings():
    return load_settings(
        {
            "UPSTOX_ACCESS_TOKEN": "tok",
            "UPSTOX_TOKEN_EXPIRES_AT": "2027-01-15T03:30:00+05:30",
            "TELEGRAM_BOT_TOKEN": "123456:ABCDEFGHijklmnopqrstuvwxyz12345",
            "TELEGRAM_CHAT_ID": "999999",
        }
    )


@pytest.mark.asyncio
async def test_invalidate_tool_dry_run_apply_open_trades_and_grading_skip(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    db_path = tmp_path / "scanner.db"
    db = Database(db_path)
    await db.initialize()
    repo = ScannerRepository(db)
    day = date(2026, 12, 21)
    ts = datetime(2026, 12, 21, 9, 45, tzinfo=IST)

    try:
        # ACUTAAS already overwritten to 0.10 by premarket; tool must still detect 4510/4460/4610 from metadata!
        # BAD5 still has stale paise tick_size=5.0 in instruments.
        # GOODCO has normal rupee tick_size=0.05 and valid prices.
        await repo.upsert_instruments(
            [
                Instrument("NSE_EQ|ACUTAAS", "NSE_EQ", "EQ", "NSE", "ACUTAAS", "ACUTAAS", tick_size=0.10),
                Instrument("NSE_EQ|BAD5", "NSE_EQ", "EQ", "NSE", "BAD5", "BAD5", tick_size=5.0),
                Instrument("NSE_EQ|BADSWING", "NSE_EQ", "EQ", "NSE", "BADSWING", "BADSWING", tick_size=0.05),
                Instrument("NSE_EQ|GOODCO", "NSE_EQ", "EQ", "NSE", "GOODCO", "GOODCO", tick_size=0.05),
                Instrument("NSE_INDEX|Nifty 50", "NSE_INDEX", "INDEX", "NSE", "NIFTY", "Nifty 50"),
            ]
        )

        bad_acutaas = Signal(
            id="sig-bad-acutaas",
            timestamp=ts,
            trading_day=day,
            section=Section.INTRADAY,
            symbol="ACUTAAS",
            instrument_key="NSE_EQ|ACUTAAS",
            direction=Direction.BULLISH,
            timeframe="15m",
            score=5,
            entry_price=4510.0,
            stop_loss=4460.0,
            target_1=4610.0,
            suggested_qty=20,
            metadata={"orh": 4490.0, "orl": 4450.0, "pdh": 4491.9, "pdl": 4440.0, "atp": 4475.7},
            status=SignalStatus.GENERATED,
        )
        bad_5_stale_inst = Signal(
            id="sig-bad-5",
            timestamp=ts,
            trading_day=day,
            section=Section.INTRADAY,
            symbol="BAD5",
            instrument_key="NSE_EQ|BAD5",
            direction=Direction.BEARISH,
            timeframe="15m",
            score=-5,
            entry_price=190.0,
            stop_loss=210.0,
            target_1=150.0,
            suggested_qty=50,
            metadata={"orh": 205.0, "orl": 196.0, "pdh": 208.0, "pdl": 195.2, "atp": 200.0},
            status=SignalStatus.TAKEN,
        )
        bad_swing = Signal(
            id="sig-bad-swing",
            timestamp=ts,
            trading_day=day,
            section=Section.SWING,
            symbol="BADSWING",
            instrument_key="NSE_EQ|BADSWING",
            direction=Direction.BULLISH,
            timeframe="1d",
            score=5,
            entry_price=1050.0,
            stop_loss=1000.0,
            target_1=1150.0,
            target_2=1200.0,
            suggested_qty=50,
            metadata={
                "atr14": 31.2,
                "atr_multiplier": 1.5,  # 1.5 * 31.2 = 46.8; excess = 50.0 - 46.8 = 3.2 (in [0, 5))
                "entry_range": {"low": 1045.0, "high": 1055.0},
            },
            status=SignalStatus.GENERATED,
            graded_outcome=GradedOutcome.STOP_LOSS_HIT,
        )
        good_intra = Signal(
            id="sig-good",
            timestamp=ts,
            trading_day=day,
            section=Section.INTRADAY,
            symbol="GOODCO",
            instrument_key="NSE_EQ|GOODCO",
            direction=Direction.BULLISH,
            timeframe="15m",
            score=5,
            entry_price=4500.0,  # coincidentally divisible by 10, but gap from PDH 4499.95 is only 0.05!
            stop_loss=4450.0,
            target_1=4600.0,
            suggested_qty=20,
            metadata={"orh": 4490.0, "orl": 4440.0, "pdh": 4499.95, "pdl": 4430.0, "atp": 4450.05},
            status=SignalStatus.GENERATED,
        )
        fno_sig = Signal(
            id="sig-fno",
            timestamp=ts,
            trading_day=day,
            section=Section.FNO,
            symbol="NIFTY",
            instrument_key="NSE_INDEX|Nifty 50",
            direction=Direction.BULLISH,
            timeframe="5m",
            score=1,
            entry_price=24000.0,
            stop_loss=23900.0,
            target_1=24200.0,
            suggested_qty=50,
            metadata={"expiry": "2026-12-31"},
            status=SignalStatus.GENERATED,
        )
        for sig in (bad_acutaas, bad_5_stale_inst, bad_swing, good_intra, fno_sig):
            await repo.insert_signal_if_new(sig)

        # Open trade using the wrong stop from sig-bad-acutaas.
        wrong_stop_trade = ActiveTrade(
            id="trd-wrong-stop",
            signal_id="sig-bad-acutaas",
            section=Section.INTRADAY,
            symbol="ACUTAAS",
            instrument_key="NSE_EQ|ACUTAAS",
            direction=Direction.BULLISH,
            product="MIS",
            entry_price=4495.0,
            quantity=20,
            stop_loss=4460.0,  # matches wrong signal stop
            target_1=4610.0,
        )
        # Open trade linked to sig-bad-5 where user adjusted the stop manually.
        adjusted_stop_trade = ActiveTrade(
            id="trd-adjusted-stop",
            signal_id="sig-bad-5",
            section=Section.INTRADAY,
            symbol="BAD5",
            instrument_key="NSE_EQ|BAD5",
            direction=Direction.BEARISH,
            product="MIS",
            entry_price=195.0,
            quantity=50,
            stop_loss=197.0,  # differs from wrong signal stop 210.0
            target_1=150.0,
        )
        await repo.create_active_trade(wrong_stop_trade)
        await repo.create_active_trade(adjusted_stop_trade)

        # 1. Default dry run via CLI: reports findings, changes NOTHING.
        assert tool_main(["--db", str(db_path)]) == 0
        dry_out = capsys.readouterr().out
        assert "DRY RUN" in dry_out
        assert "sig-bad-acutaas" in dry_out
        assert "sig-bad-5" in dry_out
        assert "sig-bad-swing" in dry_out
        assert "sig-good" not in dry_out
        assert "sig-fno" not in dry_out
        assert "trd-wrong-stop" in dry_out and "USES WRONG STOP (4460.0)" in dry_out
        assert "trd-adjusted-stop" in dry_out and "differs from signal stop=210.0" in dry_out

        # Confirm dry run wrote nothing.
        assert (await repo.get_signal_by_id("sig-bad-acutaas")).status == SignalStatus.TAKEN  # type: ignore[union-attr]
        assert (await repo.get_signal_by_id("sig-bad-swing")).status == SignalStatus.GENERATED  # type: ignore[union-attr]

        # 2. --apply marks flagged signals INVALIDATED and leaves trades + instruments untouched.
        assert tool_main(["--db", str(db_path), "--apply"]) == 0
        apply_out = capsys.readouterr().out
        assert "Mode: APPLY" in apply_out
        assert "Marked INVALIDATED: 3" in apply_out

        reloaded_acutaas = await repo.get_signal_by_id("sig-bad-acutaas")
        reloaded_bad5 = await repo.get_signal_by_id("sig-bad-5")
        reloaded_swing = await repo.get_signal_by_id("sig-bad-swing")
        reloaded_good = await repo.get_signal_by_id("sig-good")
        reloaded_fno = await repo.get_signal_by_id("sig-fno")
        assert reloaded_acutaas is not None and reloaded_acutaas.status == SignalStatus.INVALIDATED
        assert reloaded_acutaas.metadata["invalidation"]["previous_status"] == "TAKEN"
        assert reloaded_bad5 is not None and reloaded_bad5.status == SignalStatus.INVALIDATED
        assert reloaded_swing is not None and reloaded_swing.status == SignalStatus.INVALIDATED
        assert reloaded_swing.graded_outcome == GradedOutcome.STOP_LOSS_HIT  # preserved
        assert reloaded_good is not None and reloaded_good.status == SignalStatus.GENERATED
        assert reloaded_fno is not None and reloaded_fno.status == SignalStatus.GENERATED

        # Trades untouched.
        t1 = await repo.get_trade_by_id("trd-wrong-stop")
        t2 = await repo.get_trade_by_id("trd-adjusted-stop")
        assert t1 is not None and t1.stop_loss == 4460.0 and t1.entry_price == 4495.0
        assert t2 is not None and t2.stop_loss == 197.0 and t2.entry_price == 195.0

        # Instruments untouched.
        assert (await repo.get_instrument("NSE_EQ|BAD5")).tick_size == 5.0  # type: ignore[union-attr]

        # Re-running --apply is idempotent (0 newly invalidated).
        res_again = scan_and_invalidate(db_path, apply=True)
        assert res_again["invalidated_count"] == 0
        assert res_again["already_invalidated_count"] == 3

        # 3. SignalGrader skips invalidated signals while still grading good signals.
        async def fetch_1m(sig: Signal, d: date) -> list[Candle]:
            return [
                Candle(
                    sig.instrument_key,
                    sig.timestamp + timedelta(minutes=5),
                    "1m",
                    sig.entry_price or 100.0,
                    (sig.target_1 or 100.0) + 10.0,
                    sig.entry_price or 100.0,
                    (sig.target_1 or 100.0) + 5.0,
                    1000,
                )
            ]

        grader = SignalGrader(_settings(), repo, intraday_1m_fetcher=fetch_1m)
        await repo.record_signal_alert_sent("sig-good", ts)
        grade_res = await grader.grade_intraday_signals(day)
        assert grade_res["skipped"] == 2  # sig-bad-acutaas and sig-bad-5
        assert grade_res["graded"] == 1   # sig-good only
        assert (await repo.get_signal_by_id("sig-bad-acutaas")).graded_outcome is None  # type: ignore[union-attr]
        assert (await repo.get_signal_by_id("sig-bad-5")).graded_outcome is None  # type: ignore[union-attr]
        assert (await repo.get_signal_by_id("sig-good")).graded_outcome == GradedOutcome.TARGET_HIT  # type: ignore[union-attr]
    finally:
        await db.close()


def test_invalidate_tool_missing_db_returns_error(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    rc = tool_main(["--db", str(tmp_path / "does_not_exist.db")])
    assert rc == 1
    assert "not found" in capsys.readouterr().err.lower()
