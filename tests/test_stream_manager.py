"""Mocked tests for StreamManager and FeedResponse protobuf/dict normalization."""

from __future__ import annotations

import asyncio
import threading
from datetime import datetime, timedelta
from typing import Any

import pytest
from upstox_client.feeder.proto import MarketDataFeedV3_pb2 as pb

from common.clock import IST
from config import Settings, load_settings
from data.aggregator import CandleAggregator
from upstox.stream_manager import StreamManager, normalize_feed_message

_SECRET_TOKEN = "secret-ws-analytics-token-999"


def _settings() -> Settings:
    return load_settings(
        {
            "UPSTOX_ACCESS_TOKEN": _SECRET_TOKEN,
            "UPSTOX_TOKEN_EXPIRES_AT": "2027-01-15T03:30:00+05:30",
            "TELEGRAM_BOT_TOKEN": "123456:ABCDEFGHijklmnopqrstuvwxyz12345",
            "TELEGRAM_CHAT_ID": "999999",
        }
    )


class _FakeStreamer:
    def __init__(self, api_client: Any, instrument_keys: list[str]) -> None:
        self.api_client = api_client
        self.initial_keys = list(instrument_keys)
        self.listeners: dict[str, list[Any]] = {"open": [], "message": [], "close": [], "error": []}
        self.auto_reconnect_calls: list[bool] = []
        self.subscribe_calls: list[tuple[list[str], str]] = []
        self.unsubscribe_calls: list[list[str]] = []
        self.connect_count = 0
        self.disconnect_count = 0

    def auto_reconnect(self, enable: bool, interval: int = 1, retry_count: int = 5) -> None:
        self.auto_reconnect_calls.append(enable)

    def on(self, event: str, listener: Any) -> None:
        self.listeners[event].append(listener)

    def emit(self, event: str, *args: Any) -> None:
        for listener in self.listeners[event]:
            listener(*args)

    def connect(self) -> None:
        self.connect_count += 1

    def disconnect(self) -> None:
        self.disconnect_count += 1

    def subscribe(self, keys: list[str], mode: str) -> None:
        self.subscribe_calls.append((list(keys), mode))

    def unsubscribe(self, keys: list[str]) -> None:
        self.unsubscribe_calls.append(list(keys))


def test_normalize_feed_message_handles_protobuf_and_dict() -> None:
    ts_ms = int(datetime(2026, 12, 21, 9, 20, 15, tzinfo=IST).timestamp() * 1000)

    # 1. Actual Upstox protobuf FeedResponse object
    response = pb.FeedResponse()
    response.currentTs = ts_ms

    eq_feed = response.feeds["NSE_EQ|HDFCBANK"]
    eq_feed.fullFeed.marketFF.ltpc.ltp = 1750.5
    eq_feed.fullFeed.marketFF.ltpc.ltt = ts_ms
    eq_feed.fullFeed.marketFF.ltpc.cp = 1740.0
    eq_feed.fullFeed.marketFF.atp = 1746.25
    eq_feed.fullFeed.marketFF.vtt = 123456
    eq_feed.fullFeed.marketFF.oi = 50000

    idx_feed = response.feeds["NSE_INDEX|Nifty 50"]
    idx_feed.fullFeed.indexFF.ltpc.ltp = 24100.0
    idx_feed.fullFeed.indexFF.ltpc.ltt = ts_ms
    idx_feed.fullFeed.indexFF.ltpc.cp = 24050.0

    ticks_proto = normalize_feed_message(response)
    by_key = {t.instrument_key: t for t in ticks_proto}
    assert len(by_key) == 2
    assert by_key["NSE_EQ|HDFCBANK"].ltp == pytest.approx(1750.5)
    assert by_key["NSE_EQ|HDFCBANK"].atp == pytest.approx(1746.25)
    assert by_key["NSE_EQ|HDFCBANK"].vtt == 123456
    assert by_key["NSE_EQ|HDFCBANK"].oi == 50000
    assert by_key["NSE_EQ|HDFCBANK"].previous_close == pytest.approx(1740.0)
    assert by_key["NSE_EQ|HDFCBANK"].timestamp.tzinfo == IST

    assert by_key["NSE_INDEX|Nifty 50"].ltp == pytest.approx(24100.0)
    assert by_key["NSE_INDEX|Nifty 50"].vtt is None
    assert by_key["NSE_INDEX|Nifty 50"].oi is None

    # 2. Dict format (as emitted by SDK MessageToDict) with invalid zero-ltp entry skipped
    dict_msg = {
        "currentTs": str(ts_ms),
        "feeds": {
            "NSE_EQ|GOOD": {
                "fullFeed": {
                    "marketFF": {
                        "ltpc": {"ltp": 100.0, "ltt": str(ts_ms), "cp": 99.0},
                        "atp": 99.5,
                        "vtt": "5000",
                    }
                }
            },
            "NSE_EQ|BAD": {
                "fullFeed": {"marketFF": {"ltpc": {"ltp": 0.0, "ltt": str(ts_ms)}}}
            },
        },
    }
    ticks_dict = normalize_feed_message(dict_msg)
    assert len(ticks_dict) == 1
    assert ticks_dict[0].instrument_key == "NSE_EQ|GOOD"
    assert ticks_dict[0].vtt == 5000


@pytest.mark.asyncio
async def test_stream_manager_callbacks_subscriptions_and_thread_safety() -> None:
    created: list[_FakeStreamer] = []
    agg = CandleAggregator()
    current_time = datetime(2026, 12, 21, 9, 20, 0, tzinfo=IST)

    def factory(api_client: Any, keys: list[str]) -> _FakeStreamer:
        s = _FakeStreamer(api_client, keys)
        created.append(s)
        return s

    async def fast_sleep(delay: float) -> None:
        # Yield briefly instead of busy-spinning sleep(0) so heartbeat does not starve thread callbacks.
        await asyncio.sleep(0.005)

    async def _wait_until(predicate: Any, timeout: float = 2.0) -> None:
        deadline = asyncio.get_running_loop().time() + timeout
        while not predicate():
            if asyncio.get_running_loop().time() >= deadline:
                raise AssertionError("Timed out waiting for stream condition.")
            await asyncio.sleep(0.005)

    manager = StreamManager(
        _settings(),
        agg,
        streamer_factory=factory,
        clock=lambda: current_time,
        sleep=fast_sleep,
        heartbeat_interval_seconds=0.01,
    )
    assert _SECRET_TOKEN not in repr(manager)
    assert manager.is_intraday_safe() is False

    await manager.start(["NSE_INDEX|Nifty 50", "NSE_EQ|HDFCBANK"])
    assert len(created) == 1
    streamer = created[0]
    assert streamer.auto_reconnect_calls == [False]
    assert manager.is_intraday_safe() is False

    # Emit open + wait for both connected flag AND async thread-pool subscribe completion.
    streamer.emit("open")
    await _wait_until(lambda: manager.is_connected() and bool(streamer.subscribe_calls))
    assert manager.is_connected() is True
    assert manager.is_intraday_safe() is False
    assert streamer.subscribe_calls[-1][1] == "full"

    await manager.subscribe_active_trade_instruments(["NSE_FO|OPT_1"])
    assert "NSE_FO|OPT_1" in manager.get_subscribed_keys()

    # Emit message from a separate thread to verify thread-safe asyncio marshaling
    ts_ms = int(current_time.timestamp() * 1000)
    msg = {
        "currentTs": str(ts_ms),
        "feeds": {
            "NSE_EQ|HDFCBANK": {
                "fullFeed": {
                    "marketFF": {
                        "ltpc": {"ltp": 1755.0, "ltt": str(ts_ms), "cp": 1740.0},
                        "atp": 1750.0,
                        "vtt": "2000",
                    }
                }
            }
        },
    }
    t = threading.Thread(target=lambda: streamer.emit("message", msg))
    t.start()
    t.join()
    await _wait_until(lambda: agg.get_latest_price("NSE_EQ|HDFCBANK") is not None)

    assert agg.get_latest_price("NSE_EQ|HDFCBANK") == pytest.approx(1755.0)
    assert manager.get_last_tick_timestamp() == current_time
    assert manager.is_intraday_safe() is True

    await manager.unsubscribe_instruments(["NSE_FO|OPT_1"])
    assert "NSE_FO|OPT_1" not in manager.get_subscribed_keys()
    await manager.stop()
    assert manager.is_intraday_safe() is False
    assert streamer.disconnect_count == 1


@pytest.mark.asyncio
async def test_stream_manager_reconnect_backoff_and_resubscribe() -> None:
    created: list[_FakeStreamer] = []
    recorded_delays: list[float] = []
    reconnect_event = asyncio.Event()
    current_time = datetime(2026, 12, 21, 10, 0, 0, tzinfo=IST)

    def factory(api_client: Any, keys: list[str]) -> _FakeStreamer:
        s = _FakeStreamer(api_client, keys)
        created.append(s)
        if len(created) >= 2:
            reconnect_event.set()
        return s

    async def recording_sleep(delay: float) -> None:
        if delay >= 2:
            recorded_delays.append(delay)
        await asyncio.sleep(0)

    manager = StreamManager(
        _settings(),
        CandleAggregator(),
        streamer_factory=factory,
        clock=lambda: current_time,
        sleep=recording_sleep,
        heartbeat_interval_seconds=0.05,
    )
    await manager.start(["NSE_INDEX|Nifty 50", "NSE_EQ|INFY"])
    created[0].emit("open")
    await asyncio.sleep(0.02)
    await manager.subscribe_active_trade_instruments(["NSE_FO|OPT_ACTIVE"])

    # Duplicate close events must NOT launch duplicate reconnect loops
    created[0].emit("close", 1006, "dropped")
    created[0].emit("close", 1006, "dropped again")
    await asyncio.wait_for(reconnect_event.wait(), timeout=2.0)
    await asyncio.sleep(0.02)

    assert len(created) == 2
    assert recorded_delays[0] == 2
    assert "NSE_FO|OPT_ACTIVE" in created[1].initial_keys

    # Re-open re-subscribes all required keys
    created[1].emit("open")
    await asyncio.sleep(0.02)
    assert manager.is_connected() is True
    assert "NSE_FO|OPT_ACTIVE" in created[1].subscribe_calls[-1][0]
    await manager.stop()


@pytest.mark.asyncio
async def test_heartbeat_single_warning_resume_and_off_hours() -> None:
    created: list[_FakeStreamer] = []
    warnings: list[str] = []
    now_ref = [datetime(2026, 12, 21, 10, 0, 0, tzinfo=IST)]

    async def notify(msg: str) -> None:
        warnings.append(msg)

    async def fast_sleep(delay: float) -> None:
        await asyncio.sleep(0.005)

    def factory(api_client: Any, keys: list[str]) -> _FakeStreamer:
        s = _FakeStreamer(api_client, keys)
        created.append(s)
        return s

    manager = StreamManager(
        _settings(),
        CandleAggregator(),
        notify=notify,
        streamer_factory=factory,
        clock=lambda: now_ref[0],
        sleep=fast_sleep,
        heartbeat_interval_seconds=0.005,
    )
    await manager.start(["NSE_INDEX|Nifty 50"])
    created[0].emit("open")
    await asyncio.sleep(0.02)

    # Advance 6s during market hours -> ONE critical warning, Intraday unsafe
    now_ref[0] += timedelta(seconds=6)
    await asyncio.sleep(0.04)
    assert manager.is_feed_stale() is True
    assert manager.is_intraday_safe() is False
    assert len(warnings) == 1
    assert "stale" in warnings[0].lower()

    # Further heartbeat cycles do NOT repeat the warning
    await asyncio.sleep(0.03)
    assert len(warnings) == 1

    # Fresh tick clears stale warning state
    ts_ms = int(now_ref[0].timestamp() * 1000)
    created[0].emit(
        "message",
        {
            "currentTs": str(ts_ms),
            "feeds": {"NSE_INDEX|Nifty 50": {"fullFeed": {"indexFF": {"ltpc": {"ltp": 24000.0, "ltt": str(ts_ms)}}}}},
        },
    )
    await asyncio.sleep(0.02)
    assert manager.is_feed_stale() is False
    assert manager.is_intraday_safe() is True

    # Outside market hours: stale feed does NOT warn
    now_ref[0] = datetime(2026, 12, 21, 16, 0, 0, tzinfo=IST)
    await asyncio.sleep(0.03)
    assert manager.is_feed_stale() is False
    assert len(warnings) == 1
    await manager.stop()


@pytest.mark.asyncio
async def test_nonblocking_ingestion_control_priority_and_clock_close() -> None:
    created: list[_FakeStreamer] = []
    agg = CandleAggregator()
    now_ref = [datetime(2026, 12, 21, 9, 34, 0, tzinfo=IST)]
    received_candles: list[Any] = []

    def sync_on_candles(candles: list[Any]) -> None:
        received_candles.extend(candles)

    async def fast_sleep(delay: float) -> None:
        await asyncio.sleep(0.005)

    def factory(api_client: Any, keys: list[str]) -> _FakeStreamer:
        s = _FakeStreamer(api_client, keys)
        created.append(s)
        return s

    manager = StreamManager(
        _settings(),
        agg,
        on_candles=sync_on_candles,
        streamer_factory=factory,
        clock=lambda: now_ref[0],
        sleep=fast_sleep,
        heartbeat_interval_seconds=10.0,
        close_grace_seconds=2.0,
        close_check_interval_seconds=0.01,
        max_queue_size=2,
    )
    await manager.start(["NSE_EQ|QUIET", "NSE_EQ|A"])

    # Fill data queue (maxsize=2); control events (open/close/error) MUST NEVER be dropped!
    manager._put_nowait(("message", {}))
    manager._put_nowait(("message", {}))
    manager._put_nowait(("message", {}))  # dropped (data full)
    manager._put_nowait(("open", None))
    stats = manager.get_queue_stats()
    assert stats["dropped_stream_messages"] == 1
    assert stats["control_queue_depth"] == 1
    assert stats["max_stream_queue_depth"] == 2
    await asyncio.sleep(0.03)
    assert manager.is_connected() is True
    assert manager.consume_interval_queue_stats() == {"max_depth": 2, "dropped": 1}

    # Feed a tick for QUIET at 09:34:00, then advance clock past 09:35:02 with NO new tick.
    ts_ms = int(now_ref[0].timestamp() * 1000)
    created[0].emit(
        "message",
        {
            "currentTs": str(ts_ms),
            "feeds": {"NSE_EQ|QUIET": {"fullFeed": {"marketFF": {"ltpc": {"ltp": 100.0, "ltt": str(ts_ms)}, "vtt": "500"}}}},
        },
    )
    await asyncio.sleep(0.02)
    assert len(received_candles) == 0

    now_ref[0] = datetime(2026, 12, 21, 9, 35, 3, tzinfo=IST)
    await asyncio.sleep(0.05)
    assert len(received_candles) == 1
    assert received_candles[0].instrument_key == "NSE_EQ|QUIET"
    assert received_candles[0].timestamp == datetime(2026, 12, 21, 9, 34, tzinfo=IST)
    await manager.stop()
