"""Memory-efficient real-time 1m and 15m OHLCV(+OI) candle aggregator."""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field
from datetime import date, datetime, time, timedelta
from typing import Any

from common.clock import IST, to_ist
from common.models import Candle, Tick


def _align_1m_start(ts_ist: datetime) -> datetime:
    return ts_ist.replace(second=0, microsecond=0)


def _align_interval_start(ts_ist: datetime, market_open: time, interval_minutes: int) -> datetime:
    """Align ``ts_ist`` down to the ``interval_minutes`` bucket anchored at ``market_open``."""
    if interval_minutes < 1:
        raise ValueError("interval_minutes must be >= 1.")
    anchor = datetime.combine(ts_ist.date(), market_open, tzinfo=IST)
    elapsed_minutes = int((ts_ist - anchor).total_seconds() // 60)
    slot_index = elapsed_minutes // interval_minutes
    return anchor + timedelta(minutes=slot_index * interval_minutes)


def _align_15m_start(ts_ist: datetime, market_open: time) -> datetime:
    return _align_interval_start(ts_ist, market_open, 15)


@dataclass(slots=True)
class _BarAccumulator:
    """Mutable accumulator for a single in-progress OHLCV(+OI) bar."""

    instrument_key: str
    bucket_start: datetime
    interval: str
    open: float
    high: float
    low: float
    close: float
    volume: int
    vwap: float | None = None
    oi_open: int | None = None
    oi_close: int | None = None
    vtt_close: int | None = None
    cum_vol_fallback: int = 0

    def update(
        self,
        price: float,
        volume_delta: int,
        atp: float | None,
        oi: int | None,
        *,
        vtt: int | None = None,
        cum_vol_fallback: int = 0,
    ) -> None:
        if price > self.high:
            self.high = price
        if price < self.low:
            self.low = price
        self.close = price
        self.volume += volume_delta
        if atp is not None:
            self.vwap = atp
        if oi is not None:
            if self.oi_open is None:
                self.oi_open = oi
            self.oi_close = oi
        if vtt is not None:
            self.vtt_close = vtt
        self.cum_vol_fallback = cum_vol_fallback

    def to_candle(self) -> Candle:
        oi_delta = (
            self.oi_close - self.oi_open
            if self.oi_open is not None and self.oi_close is not None
            else None
        )
        return Candle(
            instrument_key=self.instrument_key,
            timestamp=self.bucket_start,
            interval=self.interval,
            open=self.open,
            high=self.high,
            low=self.low,
            close=self.close,
            volume=self.volume,
            vwap=self.vwap,
            oi_open=self.oi_open,
            oi_close=self.oi_close,
            oi_delta=oi_delta,
        )


@dataclass(slots=True)
class _InstrumentState:
    """Bounded per-instrument streaming state (no raw tick history retained)."""

    bars_1m: deque[Candle]
    bars_15m: deque[Candle]
    full_session_1m: dict[datetime, Candle] = field(default_factory=dict)
    latest_price: float | None = None
    latest_atp: float | None = None
    latest_oi: int | None = None
    latest_bid_price: float | None = None
    latest_ask_price: float | None = None
    latest_bid_qty: int | None = None
    latest_ask_qty: int | None = None
    book_updated_at: datetime | None = None
    received_at: datetime | None = None
    previous_close: float | None = None
    last_timestamp: datetime | None = None
    last_vtt: int | None = None
    preopen_vtt: int | None = None
    vtt_reset_seen: bool = False
    day_volume_total: int = 0
    cum_vol_1m: deque[tuple[datetime, int]] = field(default_factory=deque)
    last_trade_date: date | None = None
    current_1m: _BarAccumulator | None = None
    current_15m: _BarAccumulator | None = None
    last_emitted_1m: datetime | None = None
    last_emitted_15m: datetime | None = None
    opening_range: dict[str, Any] | None = field(default=None)
    session_open: float | None = None
    completed_day_high: float | None = None
    completed_day_low: float | None = None
    session_range_day: date | None = None


class CandleAggregator:
    """Aggregates streaming ticks into NSE-aligned 1m and 15m candles in bounded RAM."""

    def __init__(
        self,
        *,
        max_1m_bars: int = 120,
        max_15m_bars: int = 40,
        market_open: time = time(9, 15),
        market_close: time = time(15, 30),
    ) -> None:
        if max_1m_bars < 1 or max_15m_bars < 1:
            raise ValueError("max_1m_bars and max_15m_bars must be >= 1.")
        self._max_1m_bars = max_1m_bars
        self._max_15m_bars = max_15m_bars
        self._market_open = market_open
        self._market_close = market_close
        self._states: dict[str, _InstrumentState] = {}
        self._full_session_1m_keys: set[str] = set()

    def enable_full_session_1m(self, instrument_key: str) -> None:
        """Retain full-session 1m candles for ``instrument_key`` (used by expiring indices)."""
        self._full_session_1m_keys.add(instrument_key)

    def _get_or_create_state(self, instrument_key: str) -> _InstrumentState:
        state = self._states.get(instrument_key)
        if state is None:
            state = _InstrumentState(
                bars_1m=deque(maxlen=self._max_1m_bars),
                bars_15m=deque(maxlen=self._max_15m_bars),
                cum_vol_1m=deque(maxlen=self._max_1m_bars),
            )
            self._states[instrument_key] = state
        return state

    def _finalize_1m(self, state: _InstrumentState, emitted: list[Candle]) -> None:
        bar = state.current_1m
        if bar is None:
            return
        state.current_1m = None
        if state.last_emitted_1m is not None and bar.bucket_start <= state.last_emitted_1m:
            return
        candle = bar.to_candle()
        state.bars_1m.append(candle)
        if candle.instrument_key in self._full_session_1m_keys:
            state.full_session_1m[candle.timestamp] = candle
        bar_day = to_ist(candle.timestamp).date()
        if state.session_range_day != bar_day:
            state.session_range_day = bar_day
            state.session_open = candle.open
            state.completed_day_high = candle.high
            state.completed_day_low = candle.low
        else:
            if state.session_open is None:
                state.session_open = candle.open
            state.completed_day_high = (
                candle.high if state.completed_day_high is None else max(state.completed_day_high, candle.high)
            )
            state.completed_day_low = (
                candle.low if state.completed_day_low is None else min(state.completed_day_low, candle.low)
            )
        cum_vol = (
            bar.vtt_close
            if (bar.vtt_close is not None and not state.vtt_reset_seen)
            else bar.cum_vol_fallback
        )
        state.cum_vol_1m.append((bar.bucket_start, cum_vol))
        state.last_emitted_1m = bar.bucket_start
        emitted.append(candle)

    def _finalize_15m(self, state: _InstrumentState, emitted: list[Candle]) -> None:
        bar = state.current_15m
        if bar is None:
            return
        state.current_15m = None
        if state.last_emitted_15m is not None and bar.bucket_start <= state.last_emitted_15m:
            return
        candle = bar.to_candle()
        state.bars_15m.append(candle)
        state.last_emitted_15m = bar.bucket_start
        emitted.append(candle)

        # Opening range comes exclusively from the 09:15-09:30 completed candle
        # (merged with any seeded 1m bars in that window after a mid-range restart).
        if bar.bucket_start.time() == self._market_open:
            or_start = bar.bucket_start
            or_end = or_start + timedelta(minutes=15)
            seeded_or_bars = [
                b
                for b in state.bars_1m
                if or_start <= to_ist(b.timestamp) < or_end
            ]
            if seeded_or_bars:
                or_open = seeded_or_bars[0].open
                or_high = max(candle.high, *(b.high for b in seeded_or_bars))
                or_low = min(candle.low, *(b.low for b in seeded_or_bars))
                or_close = candle.close
                or_volume = max(candle.volume, sum(b.volume for b in seeded_or_bars))
            else:
                or_open = candle.open
                or_high = candle.high
                or_low = candle.low
                or_close = candle.close
                or_volume = candle.volume
            state.opening_range = {
                "instrument_key": candle.instrument_key,
                "trading_day": or_start.date(),
                "start": or_start,
                "end": or_end,
                "open": or_open,
                "high": or_high,
                "low": or_low,
                "close": or_close,
                "volume": or_volume,
            }

    def process_tick(self, tick: Tick) -> list[Candle]:
        """Ingest a single tick and return any newly completed 1m/15m candles.

        Uses exchange event timestamps converted to Asia/Kolkata. Ignores
        out-of-order ticks, prevents duplicate candle emissions, handles vtt
        resets and reconnections safely, and never synthesizes missing bars.
        """
        ts_ist = to_ist(tick.timestamp)
        tick_date = ts_ist.date()
        state = self._get_or_create_state(tick.instrument_key)
        emitted: list[Candle] = []

        # Drop out-of-order ticks before touching any state.
        if state.last_timestamp is not None and ts_ist < state.last_timestamp:
            return emitted

        # Always update top-of-book fields & arrival timestamps even on duplicate-ltt ticks.
        recv_ts = to_ist(tick.received_at) if tick.received_at is not None else None
        has_book_fields = any(
            v is not None for v in (tick.bid_price, tick.ask_price, tick.bid_qty, tick.ask_qty)
        )
        book_changed = (
            (tick.bid_price is not None and tick.bid_price != state.latest_bid_price)
            or (tick.ask_price is not None and tick.ask_price != state.latest_ask_price)
            or (tick.bid_qty is not None and tick.bid_qty != state.latest_bid_qty)
            or (tick.ask_qty is not None and tick.ask_qty != state.latest_ask_qty)
        )

        # New trading session: finalize prior session bars and reset session-scoped state.
        if state.last_trade_date is not None and tick_date > state.last_trade_date:
            self._finalize_1m(state, emitted)
            self._finalize_15m(state, emitted)
            state.last_vtt = None
            state.preopen_vtt = None
            state.vtt_reset_seen = False
            state.day_volume_total = 0
            state.cum_vol_1m.clear()
            state.opening_range = None
            state.session_open = None
            state.completed_day_high = None
            state.completed_day_low = None
            state.session_range_day = None
            state.latest_oi = None
            state.latest_bid_price = None
            state.latest_ask_price = None
            state.latest_bid_qty = None
            state.latest_ask_qty = None
            state.book_updated_at = None
            state.received_at = None
            state.previous_close = None
            state.full_session_1m.clear()

        # Pre-open ticks (< market_open) must never enter bars or opening range.
        # Record pre-open vtt separately so 09:15 volume delta stays accurate without false resets.
        if ts_ist.timetz().replace(tzinfo=None) < self._market_open:
            state.last_trade_date = tick_date
            if tick.previous_close is not None:
                state.previous_close = tick.previous_close
            if tick.vtt is not None:
                state.preopen_vtt = tick.vtt
            return emitted

        # Update book & received_at BEFORE the duplicate-ltt early return (never alters candles/volume).
        if tick.bid_price is not None:
            state.latest_bid_price = tick.bid_price
        if tick.ask_price is not None:
            state.latest_ask_price = tick.ask_price
        if tick.bid_qty is not None:
            state.latest_bid_qty = tick.bid_qty
        if tick.ask_qty is not None:
            state.latest_ask_qty = tick.ask_qty
        if recv_ts is not None:
            state.received_at = recv_ts
        if has_book_fields and (book_changed or state.book_updated_at is None or recv_ts is not None):
            state.book_updated_at = recv_ts or ts_ist

        # Determine volume_delta from cumulative vtt differences.
        volume_delta = 0
        is_duplicate_ts = state.last_timestamp is not None and ts_ist == state.last_timestamp

        if is_duplicate_ts:
            if tick.vtt is not None and state.last_vtt is not None and tick.vtt > state.last_vtt:
                volume_delta = tick.vtt - state.last_vtt
                state.last_vtt = tick.vtt
            elif (
                tick.ltp == state.latest_price
                and (tick.oi is None or tick.oi == state.latest_oi)
                and (tick.previous_close is None or tick.previous_close == state.previous_close)
                and (
                    state.current_1m is None
                    or (tick.oi == state.current_1m.oi_close and tick.atp == state.current_1m.vwap)
                )
            ):
                # Exact duplicate tick: skip without altering bars or double-counting volume.
                return emitted
        else:
            if tick.vtt is not None:
                if state.last_vtt is None:
                    if state.preopen_vtt is not None:
                        if tick.vtt >= state.preopen_vtt:
                            volume_delta = tick.vtt - state.preopen_vtt
                        else:
                            # Feed reset vtt at continuous open; anchor cleanly without setting vtt_reset_seen.
                            volume_delta = 0
                        state.preopen_vtt = None
                    else:
                        # Anchor tick (session start or post-reconnect): never add full day vtt.
                        volume_delta = tick.volume_delta if tick.volume_delta is not None else 0
                elif tick.vtt < state.last_vtt:
                    # Cumulative counter reset: reset baseline without negative delta.
                    volume_delta = 0
                    state.vtt_reset_seen = True
                else:
                    volume_delta = tick.vtt - state.last_vtt
                state.last_vtt = tick.vtt
            elif tick.volume_delta is not None:
                volume_delta = tick.volume_delta

        state.day_volume_total += volume_delta
        vtt_for_bar = tick.vtt if (tick.vtt is not None and not state.vtt_reset_seen) else None

        state.latest_price = tick.ltp
        if tick.atp is not None:
            state.latest_atp = tick.atp
        if tick.oi is not None:
            state.latest_oi = tick.oi
        if tick.previous_close is not None:
            state.previous_close = tick.previous_close
        state.last_timestamp = ts_ist
        state.last_trade_date = tick_date

        bucket_1m = _align_1m_start(ts_ist)
        bucket_15m = _align_15m_start(ts_ist, self._market_open)

        # Roll 1-minute bar if moved into a newer bucket (never reopen already-closed bars).
        is_1m_closed = state.last_emitted_1m is not None and bucket_1m <= state.last_emitted_1m
        if not is_1m_closed:
            if state.current_1m is not None and bucket_1m > state.current_1m.bucket_start:
                self._finalize_1m(state, emitted)
            if state.current_1m is None:
                state.current_1m = _BarAccumulator(
                    instrument_key=tick.instrument_key,
                    bucket_start=bucket_1m,
                    interval="1m",
                    open=tick.ltp,
                    high=tick.ltp,
                    low=tick.ltp,
                    close=tick.ltp,
                    volume=volume_delta,
                    vwap=tick.atp,
                    oi_open=tick.oi,
                    oi_close=tick.oi,
                    vtt_close=vtt_for_bar,
                    cum_vol_fallback=state.day_volume_total,
                )
            elif bucket_1m == state.current_1m.bucket_start:
                state.current_1m.update(
                    tick.ltp,
                    volume_delta,
                    tick.atp,
                    tick.oi,
                    vtt=vtt_for_bar,
                    cum_vol_fallback=state.day_volume_total,
                )

        # Roll 15-minute bar if moved into a newer NSE-aligned bucket (never reopen already-closed bars).
        is_15m_closed = state.last_emitted_15m is not None and bucket_15m <= state.last_emitted_15m
        if not is_15m_closed:
            if state.current_15m is not None and bucket_15m > state.current_15m.bucket_start:
                self._finalize_15m(state, emitted)
            if state.current_15m is None:
                state.current_15m = _BarAccumulator(
                    instrument_key=tick.instrument_key,
                    bucket_start=bucket_15m,
                    interval="15m",
                    open=tick.ltp,
                    high=tick.ltp,
                    low=tick.ltp,
                    close=tick.ltp,
                    volume=volume_delta,
                    vwap=tick.atp,
                    oi_open=tick.oi,
                    oi_close=tick.oi,
                )
            elif bucket_15m == state.current_15m.bucket_start:
                state.current_15m.update(tick.ltp, volume_delta, tick.atp, tick.oi)

        return emitted

    def close_expired_bars(self, now: datetime, *, grace_seconds: float = 2.0) -> list[Candle]:
        """Close any open 1m/15m bars whose boundary + ``grace_seconds`` has passed.

        Prevents quiet instruments from waiting for their next tick to emit a
        completed candle. Late ticks for already-emitted buckets will not reopen
        or duplicate those bars.
        """
        cutoff = to_ist(now) - timedelta(seconds=max(0.0, grace_seconds))
        emitted: list[Candle] = []
        for state in self._states.values():
            if state.current_1m is not None and cutoff >= state.current_1m.bucket_start + timedelta(minutes=1):
                self._finalize_1m(state, emitted)
            if state.current_15m is not None and cutoff >= state.current_15m.bucket_start + timedelta(minutes=15):
                self._finalize_15m(state, emitted)
        return emitted

    def seed_intraday_candles(
        self,
        instrument_key: str,
        candles: list[Candle],
        *,
        trading_day: date,
        now: datetime,
    ) -> dict[str, Any]:
        """Seed completed 1m bars and opening range from historical intraday candles.

        Merges non-destructively beneath any live bars already collected, never
        overwrites live ``last_timestamp`` or ``last_vtt`` (so live freshness checks
        and WebSocket ``vtt`` anchoring remain accurate), and never emits alerts.
        """
        now_ist_dt = to_ist(now)
        or_end = datetime.combine(trading_day, self._market_open, tzinfo=IST) + timedelta(minutes=15)

        by_ts: dict[datetime, Candle] = {}
        for bar in candles:
            if bar.interval != "1m":
                continue
            ts_ist = to_ist(bar.timestamp)
            if ts_ist.date() != trading_day:
                continue
            bar_time = ts_ist.timetz().replace(tzinfo=None)
            if bar_time < self._market_open or bar_time >= self._market_close:
                continue
            # Exclude in-progress minute candles so only closed bars are seeded.
            if ts_ist + timedelta(minutes=1) > now_ist_dt:
                continue
            by_ts[ts_ist] = Candle(
                instrument_key=instrument_key,
                timestamp=ts_ist,
                interval="1m",
                open=bar.open,
                high=bar.high,
                low=bar.low,
                close=bar.close,
                volume=bar.volume,
                vwap=bar.vwap,
                oi_open=bar.oi_open,
                oi_close=bar.oi_close,
                oi_delta=bar.oi_delta,
            )

        if not by_ts:
            return {"bars_seeded": 0, "opening_range_built": False}

        ordered = [by_ts[ts] for ts in sorted(by_ts)]
        state = self._get_or_create_state(instrument_key)

        if state.last_trade_date is None:
            state.last_trade_date = trading_day

        # Seed completed session open/high/low across ALL backfilled 1m bars (survives >120m restarts).
        seeded_open = ordered[0].open
        seeded_high = max(b.high for b in ordered)
        seeded_low = min(b.low for b in ordered)
        if state.session_range_day != trading_day:
            state.session_range_day = trading_day
            state.session_open = seeded_open
            state.completed_day_high = seeded_high
            state.completed_day_low = seeded_low
        else:
            state.session_open = seeded_open
            state.completed_day_high = (
                seeded_high if state.completed_day_high is None else max(state.completed_day_high, seeded_high)
            )
            state.completed_day_low = (
                seeded_low if state.completed_day_low is None else min(state.completed_day_low, seeded_low)
            )

        # Compute cumulative volume from historical per-minute bars.
        running_vol = 0
        seeded_cum_vol: dict[datetime, int] = {}
        for bar in ordered:
            running_vol += bar.volume
            seeded_cum_vol[bar.timestamp] = running_vol

        # Merge 1m bars without overwriting any bar already built from live ticks.
        merged_bars: dict[datetime, Candle] = {bar.timestamp: bar for bar in ordered}
        for live_bar in state.bars_1m:
            merged_bars[to_ist(live_bar.timestamp)] = live_bar
        state.bars_1m.clear()
        for ts in sorted(merged_bars)[-self._max_1m_bars :]:
            state.bars_1m.append(merged_bars[ts])
        if instrument_key in self._full_session_1m_keys:
            merged_full = dict(ordered_map := {b.timestamp: b for b in ordered})
            merged_full.update(state.full_session_1m)
            state.full_session_1m = merged_full

        # Merge cumulative volumes preserving live entries.
        merged_cum: dict[datetime, int] = dict(seeded_cum_vol)
        for live_ts, live_vol in state.cum_vol_1m:
            merged_cum[to_ist(live_ts)] = live_vol
        state.cum_vol_1m.clear()
        for ts in sorted(merged_cum)[-self._max_1m_bars :]:
            state.cum_vol_1m.append((ts, merged_cum[ts]))

        latest_seeded_ts = ordered[-1].timestamp
        if state.last_emitted_1m is None or latest_seeded_ts > state.last_emitted_1m:
            state.last_emitted_1m = latest_seeded_ts
        if state.last_timestamp is None:
            state.latest_price = ordered[-1].close
        if state.last_vtt is None:
            state.day_volume_total = running_vol

        # Advance last_emitted_15m past any fully completed 15m bucket in the seeded range.
        completed_15m_starts: list[datetime] = []
        for bar in ordered:
            b15 = _align_15m_start(bar.timestamp, self._market_open)
            if b15 + timedelta(minutes=15) <= now_ist_dt:
                completed_15m_starts.append(b15)
        if completed_15m_starts:
            max_15m = max(completed_15m_starts)
            if state.last_emitted_15m is None or max_15m > state.last_emitted_15m:
                state.last_emitted_15m = max_15m

        # Build opening range only once 09:30 has passed and [09:15, 09:30) bars exist.
        or_built = False
        if state.opening_range is None and now_ist_dt >= or_end:
            or_start = datetime.combine(trading_day, self._market_open, tzinfo=IST)
            or_bars = [bar for bar in ordered if or_start <= bar.timestamp < or_end]
            if or_bars:
                state.opening_range = {
                    "instrument_key": instrument_key,
                    "trading_day": trading_day,
                    "start": or_start,
                    "end": or_end,
                    "open": or_bars[0].open,
                    "high": max(b.high for b in or_bars),
                    "low": min(b.low for b in or_bars),
                    "close": or_bars[-1].close,
                    "volume": sum(b.volume for b in or_bars),
                }
                or_built = True

        return {"bars_seeded": len(ordered), "opening_range_built": or_built}

    def get_latest_price(self, instrument_key: str) -> float | None:
        """Return the latest observed LTP for ``instrument_key``."""
        state = self._states.get(instrument_key)
        return state.latest_price if state is not None else None

    def get_latest_quote(self, instrument_key: str) -> dict[str, Any] | None:
        """Return the latest live quote snapshot (ltp, previous_close, oi, timestamp, trade_date)."""
        state = self._states.get(instrument_key)
        if state is None or state.latest_price is None or state.last_timestamp is None:
            return None
        return {
            "ltp": state.latest_price,
            "atp": state.latest_atp,
            "previous_close": state.previous_close,
            "oi": state.latest_oi,
            "bid_price": state.latest_bid_price,
            "ask_price": state.latest_ask_price,
            "bid_qty": state.latest_bid_qty,
            "ask_qty": state.latest_ask_qty,
            "book_updated_at": state.book_updated_at,
            "received_at": state.received_at,
            "timestamp": state.last_timestamp,
            "trade_date": state.last_trade_date,
        }

    def get_latest_1m(self, instrument_key: str) -> Candle | None:
        """Return the most recently completed 1-minute candle, if any."""
        state = self._states.get(instrument_key)
        if state is None or not state.bars_1m:
            return None
        return state.bars_1m[-1]

    def get_latest_15m(self, instrument_key: str) -> Candle | None:
        """Return the most recently completed 15-minute candle, if any."""
        state = self._states.get(instrument_key)
        if state is None or not state.bars_15m:
            return None
        return state.bars_15m[-1]

    def get_recent_1m(self, instrument_key: str, limit: int = 15) -> list[Candle]:
        """Return up to ``limit`` most recent completed 1m candles (oldest to newest)."""
        if limit <= 0:
            return []
        state = self._states.get(instrument_key)
        if state is None or not state.bars_1m:
            return []
        bars = list(state.bars_1m)
        return bars[-limit:]

    def get_1m_bars_in_window(
        self,
        instrument_key: str,
        start_ts: datetime,
        end_ts: datetime,
    ) -> list[Candle]:
        """Return completed 1m candles with ``start_ts <= timestamp < end_ts`` (oldest to newest)."""
        start_ist = to_ist(start_ts)
        end_ist = to_ist(end_ts)
        if end_ist <= start_ist:
            return []
        state = self._states.get(instrument_key)
        if state is None:
            return []
        source: dict[datetime, Candle] = {}
        if state.full_session_1m:
            for ts, bar in state.full_session_1m.items():
                ts_ist = to_ist(ts)
                if start_ist <= ts_ist < end_ist:
                    source[ts_ist] = bar
        for bar in state.bars_1m:
            ts_ist = to_ist(bar.timestamp)
            if start_ist <= ts_ist < end_ist:
                source[ts_ist] = bar
        return [source[ts] for ts in sorted(source)]

    def get_session_1m(self, instrument_key: str, *, trading_day: date | None = None) -> list[Candle]:
        """Return full-session completed 1m candles for keys enabled via ``enable_full_session_1m``."""
        state = self._states.get(instrument_key)
        if state is None:
            return []
        if state.full_session_1m:
            bars = [state.full_session_1m[ts] for ts in sorted(state.full_session_1m)]
        else:
            bars = list(state.bars_1m)
        if trading_day is not None:
            bars = [b for b in bars if to_ist(b.timestamp).date() == trading_day]
        return bars

    def get_cumulative_volume(
        self,
        instrument_key: str,
        at_timestamp: datetime | None = None,
    ) -> int | None:
        """Return cumulative session volume as of completed 1m bar ``at_timestamp`` (or latest)."""
        state = self._states.get(instrument_key)
        if state is None or not state.cum_vol_1m:
            return None
        if at_timestamp is None:
            return state.cum_vol_1m[-1][1]
        target = to_ist(at_timestamp)
        for ts, vol in reversed(state.cum_vol_1m):
            if ts == target:
                return vol
        return None

    def get_recent_15m(self, instrument_key: str, limit: int = 20) -> list[Candle]:
        """Return up to ``limit`` most recent completed 15m candles (oldest to newest)."""
        if limit <= 0:
            return []
        state = self._states.get(instrument_key)
        if state is None or not state.bars_15m:
            return []
        bars = list(state.bars_15m)
        return bars[-limit:]

    def get_opening_range(self, instrument_key: str) -> dict[str, Any] | None:
        """Return opening range taken exclusively from the completed 09:15-09:30 candle."""
        state = self._states.get(instrument_key)
        if state is None or state.opening_range is None:
            return None
        return dict(state.opening_range)

    def get_session_range(
        self,
        instrument_key: str,
        *,
        trading_day: date | None = None,
    ) -> dict[str, Any] | None:
        """Return causal completed-bar session open, high, and low (survives >120m restarts)."""
        state = self._states.get(instrument_key)
        if state is None or state.session_range_day is None:
            return None
        if trading_day is not None and state.session_range_day != trading_day:
            return None
        if state.session_open is None or state.completed_day_high is None or state.completed_day_low is None:
            return None
        return {
            "trading_day": state.session_range_day,
            "open": state.session_open,
            "high": state.completed_day_high,
            "low": state.completed_day_low,
        }
