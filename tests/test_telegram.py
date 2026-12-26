"""Mocked tests for ScannerTelegramBot callbacks, conversations, commands, and lifecycle."""

from __future__ import annotations

from datetime import date, datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock

import pytest
from telegram.error import TelegramError
from telegram.ext import ConversationHandler

from alerts.telegram_bot import (
    _AWAITING_FILL,
    ScannerTelegramBot,
    parse_equity_fill,
    parse_fno_fills,
)
from common.clock import IST
from common.errors import DataValidationError
from common.models import Direction, Instrument, Section, Signal, SignalStatus, TradeStatus
from config import Settings, load_settings
from risk.portfolio import PortfolioRiskManager
from storage.db import Database
from storage.repositories import ScannerRepository

_BOT_SECRET = "123456:ABCDEFGHijklmnopqrstuvwxyz12345"
_CHAT_ID = "999999"


def _settings(**overrides: str) -> Settings:
    env = {
        "UPSTOX_ACCESS_TOKEN": "upstox-secret-tok",
        "UPSTOX_TOKEN_EXPIRES_AT": "2027-01-15T03:30:00+05:30",
        "TELEGRAM_BOT_TOKEN": _BOT_SECRET,
        "TELEGRAM_CHAT_ID": _CHAT_ID,
        "DAILY_MAX_LOSS_INR": "3000",
        "MAX_POSITIONS_PER_SECTOR": "2",
    }
    env.update(overrides)
    return load_settings(env)


class _FakeApp:
    def __init__(self) -> None:
        self.handlers: list[Any] = []
        self.bot = SimpleNamespace(send_message=AsyncMock())
        self.updater = SimpleNamespace(
            running=False,
            start_polling=AsyncMock(side_effect=self._mark_running),
            stop=AsyncMock(side_effect=self._mark_stopped),
        )
        self.initialize = AsyncMock()
        self.start = AsyncMock()
        self.stop = AsyncMock()
        self.shutdown = AsyncMock()

    async def _mark_running(self, **kwargs: Any) -> None:
        self.updater.running = True

    async def _mark_stopped(self) -> None:
        self.updater.running = False

    def add_handler(self, handler: Any) -> None:
        self.handlers.append(handler)


class _FakeStream:
    def __init__(self) -> None:
        self.subscribed: list[str] = []

    def is_connected(self) -> bool:
        return True

    def get_feed_age_seconds(self) -> float:
        return 0.8

    def is_intraday_safe(self) -> bool:
        return True

    def get_subscribed_keys(self) -> list[str]:
        return list(self.subscribed)

    async def subscribe_active_trade_instruments(self, keys: list[str]) -> None:
        self.subscribed.extend(keys)


def _fake_update(*, chat_id: str = _CHAT_ID, text: str = "", callback_data: str | None = None) -> Any:
    msg = SimpleNamespace(text=text, reply_text=AsyncMock())
    query = (
        SimpleNamespace(data=callback_data, answer=AsyncMock())
        if callback_data is not None
        else None
    )
    return SimpleNamespace(
        effective_chat=SimpleNamespace(id=chat_id),
        effective_message=msg,
        callback_query=query,
    )


def _fake_context(args: list[str] | None = None) -> Any:
    return SimpleNamespace(args=args or [], user_data={})


def _equity_signal(sig_id: str = "sig-eq-1", symbol: str = "HDFCBANK", sector: str = "Banking") -> Signal:
    return Signal(
        id=sig_id,
        timestamp=datetime(2026, 12, 21, 9, 45, tzinfo=IST),
        trading_day=date(2026, 12, 21),
        section=Section.INTRADAY,
        symbol=symbol,
        instrument_key=f"NSE_EQ|{symbol}",
        direction=Direction.BULLISH,
        timeframe="15m",
        score=5,
        entry_price=1700.0,
        stop_loss=1680.0,
        target_1=1740.0,
        target_2=None,
        suggested_qty=50,
        metadata={
            "atp": 1690.0,
            "rvol": 2.0,
            "sector_concentration": {"sector": sector, "warning": False},
        },
    )


def _fno_signal(sig_id: str = "sig-fno-1") -> Signal:
    return Signal(
        id=sig_id,
        timestamp=datetime(2026, 12, 21, 10, 30, tzinfo=IST),
        trading_day=date(2026, 12, 21),
        section=Section.FNO,
        symbol="NIFTY",
        instrument_key="NSE_INDEX|Nifty 50",
        direction=Direction.BULLISH,
        timeframe="5m",
        score=1,
        entry_price=24000.0,
        stop_loss=None,
        target_1=None,
        target_2=None,
        suggested_qty=50,
        metadata={
            "regime": "HIGH_IV",
            "strategy_name": "BULL_PUT_CREDIT_SPREAD",
            "expiry": "2026-12-31",
            "legs": [
                {
                    "execution_order": 1,
                    "instrument_key": "NSE_FO|P23500",
                    "trading_symbol": "NIFTY23500PE",
                    "expiry": "2026-12-31",
                    "strike_price": 23500.0,
                    "option_type": "PE",
                    "side": "BUY",
                    "lot_size": 50,
                    "quantity": 50,
                },
                {
                    "execution_order": 2,
                    "instrument_key": "NSE_FO|P23800",
                    "trading_symbol": "NIFTY23800PE",
                    "expiry": "2026-12-31",
                    "strike_price": 23800.0,
                    "option_type": "PE",
                    "side": "SELL",
                    "lot_size": 50,
                    "quantity": 50,
                },
            ],
        },
    )


@pytest.mark.asyncio
async def test_lifecycle_outbound_and_network_error_handling(tmp_path: Path) -> None:
    db = Database(tmp_path / "tg_life.db")
    await db.initialize()
    repo = ScannerRepository(db)
    app = _FakeApp()
    settings = _settings()
    async def _instant_sleep(_seconds: float) -> None:
        return None

    bot = ScannerTelegramBot(
        settings,
        repo,
        PortfolioRiskManager(repo, settings),
        application=app,  # type: ignore[arg-type]
        clock=lambda: datetime(2026, 12, 21, 9, 45, 5, tzinfo=IST),
        sleep=_instant_sleep,
    )
    assert _BOT_SECRET not in repr(bot)
    try:
        await bot.start()
        app.initialize.assert_awaited_once()
        app.start.assert_awaited_once()
        app.updater.start_polling.assert_awaited_once()

        await bot.send_signal(_equity_signal())
        markup = app.bot.send_message.call_args.kwargs["reply_markup"]
        buttons = markup.inline_keyboard[0]
        assert buttons[0].callback_data == "TAKE:sig-eq-1"
        assert buttons[1].callback_data == "MUTE:sig-eq-1"

        await bot.send_notification("Hello")
        await bot.send_daily_summary({"trading_day": "2026-12-21"})
        await bot.send_squareoff_reminder([])

        # Deduplicated trade action advisory
        action = {"trade_id": "t1", "action": "EXIT_NOW", "reason": "stop_loss_hit", "symbol": "INFY"}
        sent_before = app.bot.send_message.await_count
        await bot.notify_trade_action(action)
        await bot.notify_trade_action(action)  # suppressed duplicate
        assert app.bot.send_message.await_count == sent_before + 1

        # Network failure is caught gracefully without crashing
        app.bot.send_message.side_effect = TelegramError("network down")
        await bot.send_notification("Should not raise")

        await bot.stop()
        app.updater.stop.assert_awaited_once()
        app.stop.assert_awaited_once()
        app.shutdown.assert_awaited_once()
    finally:
        await db.close()


@pytest.mark.asyncio
async def test_take_equity_and_fno_conversations_and_mute(tmp_path: Path) -> None:
    db = Database(tmp_path / "tg_conv.db")
    await db.initialize()
    repo = ScannerRepository(db)
    app = _FakeApp()
    stream = _FakeStream()
    settings = _settings()
    trading_day = date(2026, 12, 21)
    bot = ScannerTelegramBot(
        settings,
        repo,
        PortfolioRiskManager(repo, settings, trading_day_provider=lambda: trading_day),
        stream_manager=stream,  # type: ignore[arg-type]
        application=app,  # type: ignore[arg-type]
        trading_day_provider=lambda: trading_day,
        clock=lambda: datetime(2026, 12, 21, 10, 0, tzinfo=IST),
    )
    try:
        eq_sig = _equity_signal()
        fno_sig = _fno_signal()
        mute_sig = _equity_signal("sig-mute-1", "SBIN")
        await repo.insert_signal_if_new(eq_sig)
        await repo.insert_signal_if_new(fno_sig)
        await repo.insert_signal_if_new(mute_sig)

        # Unauthorized callback rejected
        unauth = _fake_update(chat_id="111", callback_data="MUTE:sig-mute-1")
        await bot._handle_mute_callback(unauth, _fake_context())
        assert await repo.is_symbol_muted(trading_day, "INTRADAY", "SBIN") is False

        # Authorized mute marks IGNORED & inserts muted_symbols; duplicate handled cleanly
        mute_upd = _fake_update(callback_data="MUTE:sig-mute-1")
        await bot._handle_mute_callback(mute_upd, _fake_context())
        assert (await repo.get_signal_by_id("sig-mute-1")).status == SignalStatus.IGNORED
        assert await repo.is_symbol_muted(trading_day, "INTRADAY", "SBIN") is True
        await bot._handle_mute_callback(mute_upd, _fake_context())  # duplicate click

        # Invalid callback data
        bad_upd = _fake_update(callback_data="BOGUS")
        await bot._handle_invalid_callback(bad_upd, _fake_context())
        bad_upd.callback_query.answer.assert_awaited_once()

        # Equity TAKE conversation: invalid retry -> valid fill -> duplicate rejected
        ctx = _fake_context()
        state = await bot._handle_take_callback(_fake_update(callback_data="TAKE:sig-eq-1"), ctx)
        assert state == _AWAITING_FILL

        bad_fill = _fake_update(text="not-valid")
        assert await bot._handle_fill_submission(bad_fill, ctx) == _AWAITING_FILL

        good_fill = _fake_update(text="1702.50 40")
        assert await bot._handle_fill_submission(good_fill, ctx) == ConversationHandler.END
        assert (await repo.get_signal_by_id("sig-eq-1")).status == SignalStatus.TAKEN
        trades = await repo.get_active_trades(section="INTRADAY")
        assert len(trades) == 1 and trades[0].entry_price == 1702.5 and trades[0].quantity == 40
        fill_reply = good_fill.effective_message.reply_text.call_args.kwargs["text"]
        assert "Minimum Target (no-loss after charges, projected):" in fill_reply
        assert "SELL at or above" in fill_reply
        assert "exclude slippage" in fill_reply.lower()

        # Duplicate TAKE click rejected cleanly
        assert (
            await bot._handle_take_callback(_fake_update(callback_data="TAKE:sig-eq-1"), _fake_context())
            == ConversationHandler.END
        )

        # F&O TAKE conversation subscribes leg keys through StreamManager
        fno_ctx = _fake_context()
        assert await bot._handle_take_callback(_fake_update(callback_data="TAKE:sig-fno-1"), fno_ctx) == _AWAITING_FILL
        fno_fill = _fake_update(text="NSE_FO|P23500=15.0:50;NSE_FO|P23800=55.0:50")
        assert await bot._handle_fill_submission(fno_fill, fno_ctx) == ConversationHandler.END
        assert set(stream.subscribed) == {"NSE_FO|P23500", "NSE_FO|P23800"}
        fno_trades = await repo.get_active_trades(section="FNO")
        assert len(fno_trades) == 1 and len(fno_trades[0].legs) == 2

        # Direct parser validation checks
        assert parse_equity_fill("1234.50 50") == (1234.5, 50)
        with pytest.raises(DataValidationError):
            parse_fno_fills("NSE_FO|P23500=15.0:50", fno_sig.metadata["legs"])
    finally:
        await db.close()


@pytest.mark.asyncio
async def test_commands_and_close_trade_drawdown_lock(tmp_path: Path) -> None:
    db = Database(tmp_path / "tg_cmds.db")
    await db.initialize()
    repo = ScannerRepository(db)
    app = _FakeApp()
    stream = _FakeStream()
    settings = _settings(DAILY_MAX_LOSS_INR="3000")
    trading_day = date(2026, 12, 21)
    bot = ScannerTelegramBot(
        settings,
        repo,
        PortfolioRiskManager(repo, settings, trading_day_provider=lambda: trading_day),
        stream_manager=stream,  # type: ignore[arg-type]
        status_provider=lambda: {"upstox_auth_status": "OK", "premarket_status": "DONE"},
        application=app,  # type: ignore[arg-type]
        trading_day_provider=lambda: trading_day,
        clock=lambda: datetime(2026, 12, 21, 10, 0, tzinfo=IST),
    )
    try:
        sig = _equity_signal("sig-cmd-1", "INFY", "IT")
        await repo.insert_signal_if_new(sig)
        ctx = _fake_context()
        await bot._handle_take_callback(_fake_update(callback_data="TAKE:sig-cmd-1"), ctx)
        await bot._handle_fill_submission(_fake_update(text="1000 10"), ctx)
        trade = (await repo.get_active_trades())[0]

        for handler in (bot._cmd_start, bot._cmd_status, bot._cmd_positions, bot._cmd_pnl, bot._cmd_watchlist, bot._cmd_top):
            upd = _fake_update()
            await handler(upd, _fake_context())
            upd.effective_message.reply_text.assert_awaited_once()

        # /mute_all persists in daily_controls
        mute_upd = _fake_update()
        await bot._cmd_mute_all(mute_upd, _fake_context())
        assert (await repo.get_daily_control(trading_day))["mute_all"] is True

        # Unauthorized /unmute_all does not change state
        unauth_unmute = _fake_update(chat_id="111")
        await bot._cmd_unmute_all(unauth_unmute, _fake_context())
        assert (await repo.get_daily_control(trading_day))["mute_all"] is True

        # Authorized /unmute_all clears mute_all while preserving daily_loss_locked
        unmute_upd = _fake_update()
        await bot._cmd_unmute_all(unmute_upd, _fake_context())
        assert (await repo.get_daily_control(trading_day))["mute_all"] is False

        # /close_trade with loss exceeding DAILY_MAX_LOSS_INR locks daily risk (stores NET realized P&L)
        close_upd = _fake_update()
        await bot._cmd_close_trade(close_upd, _fake_context([trade.id, "650"]))
        closed = await repo.get_trade_by_id(trade.id)
        assert closed is not None and closed.status == TradeStatus.CLOSED
        assert closed.realized_pnl == pytest.approx(-3508.38)
        assert (await repo.get_daily_control(trading_day))["daily_loss_locked"] is True
        close_text = close_upd.effective_message.reply_text.call_args.kwargs["text"]
        for expected_label in (
            "Gross P&amp;L:",
            "Brokerage:",
            "STT:",
            "Transaction:",
            "SEBI:",
            "IPFT:",
            "Stamp Duty:",
            "GST (18%):",
            "Total Charges:",
            "Net Realized P&amp;L: -₹3,508.38",
        ):
            assert expected_label in close_text
    finally:
        await db.close()


@pytest.mark.asyncio
async def test_fill_recomputes_min_target_from_user_fill_and_fno_close_stores_net(tmp_path: Path) -> None:
    db = Database(tmp_path / "tg_charges.db")
    await db.initialize()
    repo = ScannerRepository(db)
    app = _FakeApp()
    settings = _settings()
    trading_day = date(2026, 12, 21)
    bot = ScannerTelegramBot(
        settings,
        repo,
        PortfolioRiskManager(repo, settings, trading_day_provider=lambda: trading_day),
        price_provider=lambda key: 1000.0 if key == "NSE_EQ|RELIANCE" else None,
        application=app,  # type: ignore[arg-type]
        trading_day_provider=lambda: trading_day,
        clock=lambda: datetime(2026, 12, 21, 10, 0, tzinfo=IST),
    )
    try:
        # Store equity instrument with custom tick_size=0.05
        await repo.upsert_instruments(
            [
                Instrument(
                    instrument_key="NSE_EQ|RELIANCE",
                    segment="NSE_EQ",
                    instrument_type="EQ",
                    exchange="NSE",
                    trading_symbol="RELIANCE",
                    name="RELIANCE",
                    lot_size=1,
                    tick_size=0.05,
                )
            ]
        )
        # Signal suggests 10 shares @ 1700, but user fills 100 shares @ 1000.00 -> min target MUST be 1000.85!
        eq_sig = _equity_signal("sig-user-fill", "RELIANCE", "Energy")
        await repo.insert_signal_if_new(eq_sig)
        ctx = _fake_context()
        await bot._handle_take_callback(_fake_update(callback_data="TAKE:sig-user-fill"), ctx)
        fill_upd = _fake_update(text="1000.00 100")
        await bot._handle_fill_submission(fill_upd, ctx)
        reply = fill_upd.effective_message.reply_text.call_args.kwargs["text"]
        assert "₹1,000.85" in reply
        assert "SELL at or above" in reply
        assert "charges ₹82.71" in reply
        assert "net ₹+2.29" in reply

        # F&O close_trade computes itemised basket charges (NSE + BSE legs) and stores NET realized_pnl.
        fno_sig = _fno_signal("sig-fno-close")
        await repo.insert_signal_if_new(fno_sig)
        fno_ctx = _fake_context()
        await bot._handle_take_callback(_fake_update(callback_data="TAKE:sig-fno-close"), fno_ctx)
        await bot._handle_fill_submission(
            _fake_update(text="NSE_FO|P23500=15.0:50;NSE_FO|P23800=55.0:50"),
            fno_ctx,
        )
        fno_trade = (await repo.get_active_trades(section="FNO"))[0]
        close_upd = _fake_update()
        # Buy leg 15->10 (-250), Sell leg 55->40 (+750) => gross = +500
        await bot._cmd_close_trade(
            close_upd,
            _fake_context([fno_trade.id, "NSE_FO|P23500=10.0;NSE_FO|P23800=40.0"]),
        )
        closed_fno = await repo.get_trade_by_id(fno_trade.id)
        assert closed_fno is not None and closed_fno.status == TradeStatus.CLOSED
        # Net MUST be strictly less than gross (+500) after 4 option orders (₹80 brokerage + statutory + GST)
        assert closed_fno.realized_pnl < 405.0
        assert closed_fno.realized_pnl > 395.0
        fno_reply = close_upd.effective_message.reply_text.call_args.kwargs["text"]
        assert "Gross P&amp;L: ₹500.00" in fno_reply
        assert "Brokerage: ₹80.00" in fno_reply
        assert "Net Realized P&amp;L:" in fno_reply
    finally:
        await db.close()


@pytest.mark.asyncio
async def test_intraday_alert_retries_backoff_dedup_and_60s_staleness_drop(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    db = Database(tmp_path / "tg_retry.db")
    await db.initialize()
    repo = ScannerRepository(db)
    app = _FakeApp()
    settings = _settings(
        TELEGRAM_SEND_RETRIES="3",
        TELEGRAM_RETRY_BASE_SECONDS="0.5",
        INTRADAY_MAX_ALERT_AGE_SECONDS="60",
    )
    now_ref = [datetime(2026, 12, 21, 9, 45, 5, tzinfo=IST)]
    sleeps: list[float] = []

    async def _record_sleep(delay: float) -> None:
        sleeps.append(delay)

    bot = ScannerTelegramBot(
        settings,
        repo,
        PortfolioRiskManager(repo, settings),
        application=app,  # type: ignore[arg-type]
        clock=lambda: now_ref[0],
        sleep=_record_sleep,
    )
    try:
        # Fail twice, succeed on third attempt with exponential backoff [0.5, 1.0].
        app.bot.send_message.side_effect = [
            TelegramError("temp-1"),
            OSError("temp-2"),
            None,
        ]
        sig = _equity_signal("sig-retry-1", "HDFCBANK")
        assert await bot.send_signal(sig) is True
        assert sleeps == [0.5, 1.0]
        assert app.bot.send_message.await_count == 3

        # Duplicate call with same signal id is suppressed without calling Telegram again.
        assert await bot.send_signal(sig) is False
        assert app.bot.send_message.await_count == 3

        # Intraday alert older than 60s is dropped before sending and logged.
        now_ref[0] = datetime(2026, 12, 21, 9, 46, 1, tzinfo=IST)
        stale_sig = _equity_signal("sig-stale-1", "INFY")
        with caplog.at_level("WARNING", logger="alerts.telegram_bot"):
            assert await bot.send_signal(stale_sig) is False
        assert app.bot.send_message.await_count == 3
        assert any("Dropping stale intraday alert" in rec.message and "INFY" in rec.message for rec in caplog.records)

        # Retry aborts immediately if alert becomes stale during backoff.
        now_ref[0] = datetime(2026, 12, 21, 9, 45, 59, tzinfo=IST)
        sleeps.clear()
        expiring_sig = _equity_signal("sig-expire-1", "TCS")

        async def _advance_past_expiry(delay: float) -> None:
            sleeps.append(delay)
            now_ref[0] = datetime(2026, 12, 21, 9, 46, 2, tzinfo=IST)

        bot._sleep = _advance_past_expiry
        app.bot.send_message.side_effect = [TelegramError("transient")]
        with caplog.at_level("WARNING", logger="alerts.telegram_bot"):
            assert await bot.send_signal(expiring_sig) is False
        assert sleeps == [0.5]
        assert app.bot.send_message.await_count == 4
    finally:
        await db.close()
