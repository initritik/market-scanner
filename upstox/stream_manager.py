"""Real-time Upstox MarketDataStreamerV3 WebSocket manager."""

from __future__ import annotations

import asyncio
import dataclasses
import logging
import math
from collections.abc import Awaitable, Callable
from datetime import datetime
from typing import Any

import upstox_client
from google.protobuf.json_format import MessageToDict

from common.clock import is_weekday, now_ist, parse_exchange_timestamp
from common.errors import DataValidationError
from common.logging_config import redact_secrets
from common.models import Candle, Tick
from config import Settings
from data.aggregator import CandleAggregator

logger = logging.getLogger(__name__)

_BACKOFF_SCHEDULE_SECONDS: tuple[int, ...] = (2, 4, 8, 16, 32, 60)
_FULL_MODE = "full"


def _parse_positive_float(value: Any) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        numeric = float(value)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(numeric) or numeric <= 0:
        return None
    return numeric


def _parse_non_negative_int(value: Any) -> int | None:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value if value >= 0 else None
    if isinstance(value, float):
        if math.isfinite(value) and value >= 0 and value.is_integer():
            return int(value)
        return None
    if isinstance(value, str):
        raw = value.strip()
        if raw.isdigit():
            return int(raw)
        try:
            numeric = float(raw)
        except ValueError:
            return None
        if math.isfinite(numeric) and numeric >= 0 and numeric.is_integer():
            return int(numeric)
    return None


def _coerce_message_to_dict(message: Any) -> dict[str, Any]:
    """Convert SDK decoded dict or protobuf FeedResponse model into a plain dict."""
    if isinstance(message, dict):
        return message
    if hasattr(message, "DESCRIPTOR"):
        return MessageToDict(message, preserving_proto_field_name=False)
    if hasattr(message, "to_dict") and callable(message.to_dict):
        result = message.to_dict()
        if isinstance(result, dict):
            return result
    raise DataValidationError(f"Unsupported feed message type: {type(message).__name__}.")


def normalize_feed_message(message: Any) -> list[Tick]:
    """Normalize an Upstox V3 FeedResponse (protobuf model or dict) into Tick objects."""
    payload = _coerce_message_to_dict(message)
    feeds = payload.get("feeds")
    if not isinstance(feeds, dict):
        return []

    envelope_ts = payload.get("currentTs") or payload.get("current_ts")
    ticks: list[Tick] = []

    for instrument_key, feed_entry in feeds.items():
        if not isinstance(instrument_key, str) or not instrument_key.strip():
            continue
        if not isinstance(feed_entry, dict):
            continue

        atp: float | None = None
        vtt: int | None = None
        oi: int | None = None
        bid_price: float | None = None
        ask_price: float | None = None
        bid_qty: int | None = None
        ask_qty: int | None = None
        ltpc: dict[str, Any] | None = None

        full_feed = feed_entry.get("fullFeed") or feed_entry.get("full_feed")
        if isinstance(full_feed, dict):
            market_ff = full_feed.get("marketFF") or full_feed.get("market_ff")
            index_ff = full_feed.get("indexFF") or full_feed.get("index_ff")
            if isinstance(market_ff, dict):
                ltpc = market_ff.get("ltpc") if isinstance(market_ff.get("ltpc"), dict) else None
                atp = _parse_positive_float(market_ff.get("atp"))
                vtt = _parse_non_negative_int(market_ff.get("vtt"))
                oi = _parse_non_negative_int(market_ff.get("oi"))
                market_level = market_ff.get("marketLevel") or market_ff.get("market_level")
                if isinstance(market_level, dict):
                    quotes_list = market_level.get("bidAskQuote") or market_level.get("bid_ask_quote")
                    if isinstance(quotes_list, list) and quotes_list and isinstance(quotes_list[0], dict):
                        top_q = quotes_list[0]
                        bid_price = _parse_positive_float(top_q.get("bidP") or top_q.get("bid_price"))
                        ask_price = _parse_positive_float(top_q.get("askP") or top_q.get("ask_price"))
                        bid_qty = _parse_non_negative_int(top_q.get("bidQ") or top_q.get("bid_qty"))
                        ask_qty = _parse_non_negative_int(top_q.get("askQ") or top_q.get("ask_qty"))
            elif isinstance(index_ff, dict):
                ltpc = index_ff.get("ltpc") if isinstance(index_ff.get("ltpc"), dict) else None
        else:
            greeks_feed = feed_entry.get("firstLevelWithGreeks") or feed_entry.get("first_level_with_greeks")
            if isinstance(greeks_feed, dict):
                ltpc = greeks_feed.get("ltpc") if isinstance(greeks_feed.get("ltpc"), dict) else None
                vtt = _parse_non_negative_int(greeks_feed.get("vtt"))
                oi = _parse_non_negative_int(greeks_feed.get("oi"))
            elif isinstance(feed_entry.get("ltpc"), dict):
                ltpc = feed_entry["ltpc"]

        if ltpc is None:
            continue

        ltp = _parse_positive_float(ltpc.get("ltp"))
        if ltp is None:
            continue

        previous_close = _parse_positive_float(ltpc.get("cp"))
        raw_ts = ltpc.get("ltt") or envelope_ts
        if raw_ts is None or (isinstance(raw_ts, str) and not raw_ts.strip()):
            continue

        try:
            exchange_ts = parse_exchange_timestamp(raw_ts)
            ticks.append(
                Tick(
                    instrument_key=instrument_key.strip(),
                    timestamp=exchange_ts,
                    ltp=ltp,
                    atp=atp,
                    vtt=vtt,
                    oi=oi,
                    previous_close=previous_close,
                    bid_price=bid_price,
                    ask_price=ask_price,
                    bid_qty=bid_qty,
                    ask_qty=ask_qty,
                )
            )
        except (DataValidationError, ValueError) as exc:
            logger.warning("Skipping malformed tick for %s: %s", instrument_key, exc)

    return ticks


class StreamManager:
    """Single active Upstox MarketDataStreamerV3 manager with heartbeat and reconnect."""

    def __init__(
        self,
        settings: Settings,
        aggregator: CandleAggregator,
        *,
        notify: Callable[[str], Awaitable[None]] | None = None,
        on_candles: Callable[[list[Candle]], None] | None = None,
        streamer_factory: Callable[[Any, list[str]], Any] | None = None,
        clock: Callable[[], datetime] = now_ist,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
        heartbeat_interval_seconds: float = 1.0,
        close_grace_seconds: float | None = None,
        close_check_interval_seconds: float = 0.25,
        max_queue_size: int | None = None,
    ) -> None:
        self._settings = settings
        self._aggregator = aggregator
        self._notify = notify
        self._on_candles = on_candles
        self._streamer_factory = streamer_factory
        self._clock = clock
        self._sleep = sleep
        self._heartbeat_interval_seconds = heartbeat_interval_seconds
        self._close_grace_seconds = (
            settings.candle_close_grace_seconds if close_grace_seconds is None else max(0.0, close_grace_seconds)
        )
        self._close_check_interval_seconds = max(0.01, close_check_interval_seconds)
        self._max_queue_size = settings.stream_queue_size if max_queue_size is None else max(1, max_queue_size)

        self._loop: asyncio.AbstractEventLoop | None = None
        self._control_queue: asyncio.Queue[tuple[str, Any]] | None = None
        self._queue: asyncio.Queue[tuple[str, Any]] | None = None
        self._event_ready: asyncio.Event | None = None
        self._consumer_task: asyncio.Task[None] | None = None
        self._heartbeat_task: asyncio.Task[None] | None = None
        self._close_task: asyncio.Task[None] | None = None
        self._reconnect_task: asyncio.Task[None] | None = None

        self._max_queue_depth = 0
        self._dropped_messages = 0
        self._interval_dropped_messages = 0

        self._streamer: Any = None
        self._running = False
        self._connected = False
        self._auth_failed = False

        self._base_keys: set[str] = set()
        self._active_trade_keys: set[str] = set()
        self._required_keys: set[str] = set()

        self._started_at: datetime | None = None
        self._last_tick_ts: datetime | None = None
        self._reconnect_attempt = 0
        self._feed_stale = False
        self._stale_warning_sent = False

    def __repr__(self) -> str:
        return (
            f"StreamManager(connected={self._connected!r}, "
            f"subscribed={len(self._required_keys)}, "
            f"stale={self._feed_stale!r})"
        )

    def _is_within_market_hours(self, current: datetime) -> bool:
        if not is_weekday(current.date()):
            return False
        current_time = current.timetz().replace(tzinfo=None)
        return self._settings.market_open <= current_time <= self._settings.market_close

    def _create_streamer(self, instrument_keys: list[str]) -> Any:
        configuration = upstox_client.Configuration()
        configuration.access_token = self._settings.upstox_access_token
        api_client = upstox_client.ApiClient(configuration)
        if self._streamer_factory is not None:
            return self._streamer_factory(api_client, list(instrument_keys))
        return upstox_client.MarketDataStreamerV3(
            api_client,
            instrumentKeys=list(instrument_keys),
            mode=_FULL_MODE,
        )

    def _enqueue_from_callback(self, event_name: str, payload: Any = None) -> None:
        """Marshal SDK thread callbacks safely into the asyncio event loop."""
        loop = self._loop
        if loop is None or loop.is_closed() or not self._running:
            return
        loop.call_soon_threadsafe(self._put_nowait, (event_name, payload))

    def _put_nowait(self, item: tuple[str, Any]) -> None:
        event_name = item[0]
        if event_name != "message":
            if self._control_queue is None:
                return
            self._control_queue.put_nowait(item)
            if self._event_ready is not None:
                self._event_ready.set()
            return

        if self._queue is None:
            return
        try:
            self._queue.put_nowait(item)
            depth = self._queue.qsize()
            if depth > self._max_queue_depth:
                self._max_queue_depth = depth
            if self._event_ready is not None:
                self._event_ready.set()
        except asyncio.QueueFull:
            self._dropped_messages += 1
            self._interval_dropped_messages += 1
            if self._dropped_messages == 1 or self._dropped_messages % 100 == 0:
                logger.warning(
                    "StreamManager data queue full (size=%d); dropped message (total_dropped=%d).",
                    self._max_queue_size,
                    self._dropped_messages,
                )

    def _dispatch_candles_nonblocking(self, candles: list[Candle]) -> None:
        if not candles or self._on_candles is None:
            return
        result = self._on_candles(candles)
        # Never await downstream evaluation or Telegram inside tick ingestion.
        if asyncio.iscoroutine(result):
            logger.warning(
                "StreamManager on_candles returned a coroutine; scheduling detached task instead of blocking ingestion."
            )
            asyncio.create_task(result, name="stream-on-candles-detached")

    def get_queue_stats(self) -> dict[str, int]:
        """Return current and cumulative stream queue metrics."""
        return {
            "stream_queue_depth": self._queue.qsize() if self._queue is not None else 0,
            "control_queue_depth": self._control_queue.qsize() if self._control_queue is not None else 0,
            "max_stream_queue_depth": self._max_queue_depth,
            "dropped_stream_messages": self._dropped_messages,
        }

    def consume_interval_queue_stats(self) -> dict[str, int]:
        """Return max queue depth and dropped count since last call, then reset interval counters."""
        current_depth = self._queue.qsize() if self._queue is not None else 0
        snapshot = {
            "max_depth": self._max_queue_depth,
            "dropped": self._interval_dropped_messages,
        }
        self._max_queue_depth = current_depth
        self._interval_dropped_messages = 0
        return snapshot

    def _attach_callbacks(self, streamer: Any) -> None:
        # Disable SDK auto-reconnect so only this manager controls reconnection.
        if hasattr(streamer, "auto_reconnect"):
            streamer.auto_reconnect(False)

        streamer.on("open", lambda *args: self._enqueue_from_callback("open"))
        streamer.on("message", lambda message, *args: self._enqueue_from_callback("message", message))
        streamer.on("close", lambda *args: self._enqueue_from_callback("close", args))
        streamer.on("error", lambda error, *args: self._enqueue_from_callback("error", error))

    async def _connect_once(self) -> None:
        keys = sorted(self._required_keys)
        streamer = self._create_streamer(keys)
        self._attach_callbacks(streamer)
        self._streamer = streamer
        await asyncio.to_thread(streamer.connect)

    async def start(self, instrument_keys: list[str]) -> None:
        """Start the single WebSocket stream manager in full mode."""
        if self._running:
            return

        deduped = {k.strip() for k in instrument_keys if isinstance(k, str) and k.strip()}
        self._base_keys = set(deduped)
        self._required_keys = set(self._base_keys | self._active_trade_keys)

        self._loop = asyncio.get_running_loop()
        self._control_queue = asyncio.Queue()
        self._queue = asyncio.Queue(maxsize=self._max_queue_size)
        self._event_ready = asyncio.Event()
        self._max_queue_depth = 0
        self._dropped_messages = 0
        self._interval_dropped_messages = 0
        self._running = True
        self._auth_failed = False
        self._connected = False
        self._started_at = self._clock()
        self._last_tick_ts = None
        self._reconnect_attempt = 0
        self._feed_stale = False
        self._stale_warning_sent = False

        self._consumer_task = asyncio.create_task(self._consume_loop(), name="stream-consumer")
        self._heartbeat_task = asyncio.create_task(self._heartbeat_loop(), name="stream-heartbeat")
        self._close_task = asyncio.create_task(self._candle_close_loop(), name="stream-candle-closer")

        try:
            await self._connect_once()
        except Exception as exc:
            logger.error("Initial WebSocket connection failed: %s", redact_secrets(str(exc)))
            self._schedule_reconnect()

    async def stop(self) -> None:
        """Stop background tasks and disconnect the active WebSocket cleanly."""
        self._running = False
        self._connected = False

        for task in (self._reconnect_task, self._heartbeat_task, self._close_task, self._consumer_task):
            if task is not None and not task.done():
                task.cancel()
        for task in (self._reconnect_task, self._heartbeat_task, self._close_task, self._consumer_task):
            if task is not None:
                try:
                    await task
                except asyncio.CancelledError:
                    pass

        self._reconnect_task = None
        self._heartbeat_task = None
        self._close_task = None
        self._consumer_task = None

        if self._streamer is not None:
            streamer = self._streamer
            self._streamer = None
            try:
                await asyncio.to_thread(streamer.disconnect)
            except Exception:
                pass

    async def subscribe_active_trade_instruments(self, instrument_keys: list[str]) -> None:
        """Subscribe option/derivative keys for active user-marked F&O trades."""
        new_keys = [
            key.strip()
            for key in dict.fromkeys(instrument_keys)
            if isinstance(key, str) and key.strip()
        ]
        if not new_keys:
            return

        added = [k for k in new_keys if k not in self._required_keys]
        self._active_trade_keys.update(new_keys)
        self._required_keys.update(new_keys)

        if added and self._connected and self._streamer is not None:
            await asyncio.to_thread(self._streamer.subscribe, added, _FULL_MODE)

    async def unsubscribe_instruments(self, instrument_keys: list[str]) -> None:
        """Release active-trade keys without ever removing base stream subscriptions."""
        target = [
            key.strip()
            for key in dict.fromkeys(instrument_keys)
            if isinstance(key, str) and key.strip()
        ]
        if not target:
            return

        self._active_trade_keys.difference_update(target)
        # Never remove keys that belong to the base stream subscription set (e.g. NIFTY 50).
        removable = [
            k for k in target if k in self._required_keys and k not in self._base_keys
        ]
        self._required_keys.difference_update(removable)

        if removable and self._connected and self._streamer is not None:
            await asyncio.to_thread(self._streamer.unsubscribe, removable)

    def is_connected(self) -> bool:
        """Return True when the WebSocket session is currently open."""
        return self._connected

    def get_last_tick_timestamp(self) -> datetime | None:
        """Return the arrival/event timestamp of the most recent valid tick."""
        return self._last_tick_ts

    def get_feed_age_seconds(self) -> float | None:
        """Return seconds elapsed since the last valid tick (or start time if none yet)."""
        reference = self._last_tick_ts or self._started_at
        if reference is None:
            return None
        age = (self._clock() - reference).total_seconds()
        return max(0.0, age)

    def is_feed_stale(self) -> bool:
        """Return True when feed is stale during market hours (Intraday signals unsafe)."""
        if not self._running:
            return False
        current = self._clock()
        if not self._is_within_market_hours(current):
            return False
        age = self.get_feed_age_seconds()
        if age is None:
            return False
        return self._feed_stale or age >= self._settings.feed_stale_seconds

    def is_intraday_safe(self) -> bool:
        """Return True only when the live feed is connected and fresh enough for Intraday scanning."""
        return (
            self._running
            and self._connected
            and self._last_tick_ts is not None
            and not self.is_feed_stale()
        )

    def get_subscribed_keys(self) -> list[str]:
        """Return sorted list of currently required instrument keys."""
        return sorted(self._required_keys)

    def _schedule_reconnect(self) -> None:
        if not self._running or self._auth_failed:
            return
        if self._reconnect_task is not None and not self._reconnect_task.done():
            # Prevent concurrent duplicate reconnect loops.
            return
        self._reconnect_task = asyncio.create_task(self._reconnect_loop(), name="stream-reconnect")

    async def _reconnect_loop(self) -> None:
        while self._running and not self._auth_failed and not self._connected:
            idx = min(self._reconnect_attempt, len(_BACKOFF_SCHEDULE_SECONDS) - 1)
            delay = _BACKOFF_SCHEDULE_SECONDS[idx]
            self._reconnect_attempt += 1

            logger.warning("WebSocket disconnected; reconnecting in %ds (attempt %d).", delay, self._reconnect_attempt)
            await self._sleep(delay)
            if not self._running or self._auth_failed or self._connected:
                return

            if not self._is_within_market_hours(self._clock()):
                # Outside market hours, keep waiting quietly without hammering.
                continue

            try:
                await self._connect_once()
                # Wait briefly for open event before looping if connect() returned synchronously.
                return
            except Exception as exc:
                logger.error("WebSocket reconnect attempt failed: %s", redact_secrets(str(exc)))

    async def _consume_loop(self) -> None:
        assert self._queue is not None and self._control_queue is not None and self._event_ready is not None
        while self._running:
            if self._control_queue.empty() and self._queue.empty():
                self._event_ready.clear()
                if self._control_queue.empty() and self._queue.empty():
                    await self._event_ready.wait()
                continue

            # Always prioritize control events (open/close/error) ahead of market data messages.
            if not self._control_queue.empty():
                event_name, payload = self._control_queue.get_nowait()
            else:
                event_name, payload = self._queue.get_nowait()

            if event_name == "open":
                self._connected = True
                self._reconnect_attempt = 0
                keys = sorted(self._required_keys)
                if keys and self._streamer is not None:
                    try:
                        await asyncio.to_thread(self._streamer.subscribe, keys, _FULL_MODE)
                    except Exception as exc:
                        logger.error("Re-subscription on open failed: %s", redact_secrets(str(exc)))
                continue

            if event_name == "message":
                ticks = normalize_feed_message(payload)
                if not ticks:
                    continue
                recv_ts = self._clock()
                self._last_tick_ts = recv_ts
                self._feed_stale = False
                self._stale_warning_sent = False

                emitted_candles: list[Candle] = []
                for tick in ticks:
                    stamped = tick if tick.received_at is not None else dataclasses.replace(tick, received_at=recv_ts)
                    emitted_candles.extend(self._aggregator.process_tick(stamped))

                self._dispatch_candles_nonblocking(emitted_candles)
                continue

            if event_name == "close":
                self._connected = False
                if self._running and not self._auth_failed:
                    self._schedule_reconnect()
                continue

            if event_name == "error":
                safe_error = redact_secrets(str(payload))
                logger.error("WebSocket stream error: %s", safe_error)
                if "401" in safe_error or "unauthorized" in safe_error.lower():
                    self._auth_failed = True
                    self._connected = False
                    if self._notify is not None:
                        await self._notify(
                            "CRITICAL: Upstox WebSocket authentication failed (401). Reconnect stopped."
                        )

    async def _candle_close_loop(self) -> None:
        while self._running:
            await self._sleep(self._close_check_interval_seconds)
            if not self._running:
                return
            closed = self._aggregator.close_expired_bars(
                self._clock(), grace_seconds=self._close_grace_seconds
            )
            if closed:
                self._dispatch_candles_nonblocking(closed)

    async def _heartbeat_loop(self) -> None:
        while self._running:
            await self._sleep(self._heartbeat_interval_seconds)
            if not self._running:
                return

            current = self._clock()
            if not self._is_within_market_hours(current):
                self._feed_stale = False
                self._stale_warning_sent = False
                continue

            age = self.get_feed_age_seconds()
            if age is None or age < self._settings.feed_stale_seconds:
                continue

            self._feed_stale = True
            if not self._stale_warning_sent:
                self._stale_warning_sent = True
                if self._notify is not None:
                    await self._notify(
                        f"CRITICAL: Market data feed stale for {age:.1f}s during market hours. "
                        "Intraday signals suppressed until feed resumes."
                    )
