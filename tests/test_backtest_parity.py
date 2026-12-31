"""Parity tests verifying live bucket path, tools/replay.py, and tools/phase4_validation.py match."""

from __future__ import annotations

from datetime import date, datetime, time, timedelta
from pathlib import Path
from typing import Any

import pytest

from common.clock import IST
from common.models import Candle, Instrument, Section
from config import load_settings
from indicators.technicals import calculate_tod_cumulative_rvol_baseline, compute_daily_baseline
from main import build_application
from scanners.intraday import iter_intraday_buckets
from storage.db import Database
from storage.repositories import ScannerRepository
from tools.phase4_validation import run_phase4_validation
from tools.replay import replay_days

_PREV_DAY = date(2026, 12, 18)  # Friday
_DAY = date(2026, 12, 21)  # Monday


def _d1(key: str, day: date, high: float, low: float, close: float) -> Candle:
    return Candle(
        key,
        datetime(day.year, day.month, day.day, 15, 30, tzinfo=IST),
        "1d",
        open=close,
        high=max(high, close),
        low=min(low, close),
        close=close,
        volume=100_000,
    )


def _m1(
    key: str,
    ts: datetime,
    o: float,
    h: float,
    l: float,
    c: float,
    v: int,
    vwap: float = 103.5,
) -> Candle:
    return Candle(key, ts, "1m", open=o, high=h, low=l, close=c, volume=v, vwap=vwap)


def _build_fixture_data() -> tuple[list[Instrument], dict[str, list[Candle]], dict[str, list[Candle]]]:
    nifty = Instrument("NSE_INDEX|Nifty 50", "NSE_INDEX", "INDEX", "NSE", "Nifty 50", "Nifty 50")
    bank = Instrument("NSE_INDEX|Nifty Bank", "NSE_INDEX", "INDEX", "NSE", "Nifty Bank", "Nifty Bank")
    it_idx = Instrument("NSE_INDEX|Nifty IT", "NSE_INDEX", "INDEX", "NSE", "Nifty IT", "Nifty IT")
    eq_pre = Instrument(
        "NSE_EQ|PREOR", "NSE_EQ", "EQ", "NSE", "PREOR", "PREOR",
        lot_size=1, tick_size=0.05, sector="Nifty Bank", sector_index_key=bank.instrument_key,
    )
    eq_fade = Instrument(
        "NSE_EQ|FADED", "NSE_EQ", "EQ", "NSE", "FADED", "FADED",
        lot_size=1, tick_size=0.05, sector="Nifty Bank", sector_index_key=bank.instrument_key,
    )
    eq_quiet = Instrument(
        "NSE_EQ|QUIET", "NSE_EQ", "EQ", "NSE", "QUIET", "QUIET",
        lot_size=1, tick_size=0.05, sector="Nifty IT", sector_index_key=it_idx.instrument_key,
    )
    eq_mid = Instrument(
        "NSE_EQ|MIDDAY", "NSE_EQ", "EQ", "NSE", "MIDDAY", "MIDDAY",
        lot_size=1, tick_size=0.05, sector="Nifty IT", sector_index_key=it_idx.instrument_key,
    )
    eq_win = Instrument(
        "NSE_EQ|RANKWIN", "NSE_EQ", "EQ", "NSE", "RANKWIN", "RANKWIN",
        lot_size=1, tick_size=0.05, sector="Nifty IT", sector_index_key=it_idx.instrument_key,
    )
    instruments = [nifty, bank, it_idx, eq_pre, eq_fade, eq_quiet, eq_mid, eq_win]

    # 60 prior weekday sessions so ema20, ema50, atr14 are populated consistently.
    hist_days: list[date] = []
    cur_d = _DAY - timedelta(days=1)
    while len(hist_days) < 60:
        if cur_d.weekday() < 5:
            hist_days.append(cur_d)
        cur_d -= timedelta(days=1)
    hist_days.reverse()
    assert hist_days[-1] == _PREV_DAY

    daily: dict[str, list[Candle]] = {
        nifty.instrument_key: [_d1(nifty.instrument_key, d, 24050.0, 23950.0, 24000.0) for d in hist_days],
        bank.instrument_key: [_d1(bank.instrument_key, d, 52050.0, 51950.0, 52000.0) for d in hist_days],
        it_idx.instrument_key: [_d1(it_idx.instrument_key, d, 39050.0, 38950.0, 39000.0) for d in hist_days],
        **{
            eq.instrument_key: [_d1(eq.instrument_key, d, 105.0, 99.0, 102.0) for d in hist_days]
            for eq in (eq_pre, eq_fade, eq_quiet, eq_mid, eq_win)
        },
    }

    intraday: dict[str, list[Candle]] = {i.instrument_key: [] for i in instruments}

    # Previous day 1m bars for 1-session ToD RVOL baseline (100 vol/min -> cumulative stays small so breakouts get RVOL +1).
    prev_cur = datetime(_PREV_DAY.year, _PREV_DAY.month, _PREV_DAY.day, 9, 15, tzinfo=IST)
    prev_end = datetime(_PREV_DAY.year, _PREV_DAY.month, _PREV_DAY.day, 15, 30, tzinfo=IST)
    while prev_cur < prev_end:
        intraday[nifty.instrument_key].append(_m1(nifty.instrument_key, prev_cur, 24000.0, 24010.0, 23990.0, 24005.0, 0, 24000.0))
        intraday[bank.instrument_key].append(_m1(bank.instrument_key, prev_cur, 52000.0, 52010.0, 51990.0, 52005.0, 0, 52000.0))
        intraday[it_idx.instrument_key].append(_m1(it_idx.instrument_key, prev_cur, 39000.0, 39010.0, 38990.0, 39005.0, 0, 39000.0))
        for eq in (eq_pre, eq_fade, eq_quiet, eq_mid, eq_win):
            intraday[eq.instrument_key].append(_m1(eq.instrument_key, prev_cur, 101.0, 102.0, 100.0, 101.5, 100, 101.5))
        prev_cur += timedelta(minutes=1)

    # Target day 1m bars (09:15..15:14).
    t_cur = datetime(_DAY.year, _DAY.month, _DAY.day, 9, 15, tzinfo=IST)
    t_end = datetime(_DAY.year, _DAY.month, _DAY.day, 15, 15, tzinfo=IST)
    while t_cur < t_end:
        tm = t_cur.time()
        intraday[nifty.instrument_key].append(_m1(nifty.instrument_key, t_cur, 24050.0, 24150.0, 24040.0, 24120.0, 0, 24100.0))
        intraday[bank.instrument_key].append(_m1(bank.instrument_key, t_cur, 52050.0, 52200.0, 52040.0, 52180.0, 0, 52120.0))
        intraday[it_idx.instrument_key].append(_m1(it_idx.instrument_key, t_cur, 39050.0, 39200.0, 39040.0, 39180.0, 0, 39120.0))

        # PREOR: breaks out above PDH (105.0) at 09:19 -> pre-OR alert at 09:20.
        if tm < time(9, 19):
            intraday[eq_pre.instrument_key].append(_m1(eq_pre.instrument_key, t_cur, 102.0, 104.0, 101.8, 103.5, 200, 103.0))
        elif tm == time(9, 19):
            intraday[eq_pre.instrument_key].append(_m1(eq_pre.instrument_key, t_cur, 104.8, 105.4, 104.0, 105.25, 1000, 103.5))
        else:
            intraday[eq_pre.instrument_key].append(_m1(eq_pre.instrument_key, t_cur, 105.2, 105.4, 105.0, 105.3, 100, 103.6))

        # FADED: breaks out at 09:30, falls back inside at 09:34 -> MUST NOT alert at 09:35.
        if tm < time(9, 30):
            intraday[eq_fade.instrument_key].append(_m1(eq_fade.instrument_key, t_cur, 102.0, 104.2, 101.0, 103.0, 100, 103.0))
        elif tm == time(9, 30):
            intraday[eq_fade.instrument_key].append(_m1(eq_fade.instrument_key, t_cur, 104.5, 105.5, 104.2, 105.3, 3000, 103.5))
        elif tm < time(9, 34):
            intraday[eq_fade.instrument_key].append(_m1(eq_fade.instrument_key, t_cur, 105.1, 105.3, 104.8, 105.1, 100, 103.5))
        else:
            intraday[eq_fade.instrument_key].append(_m1(eq_fade.instrument_key, t_cur, 104.0, 104.3, 103.5, 103.9, 100, 103.5))

        # QUIET: breaks out at 09:30, last trade at 09:32 (no ticks at 09:33/09:34!), lower RVOL than RANKWIN.
        if tm < time(9, 30):
            intraday[eq_quiet.instrument_key].append(_m1(eq_quiet.instrument_key, t_cur, 102.0, 104.2, 101.0, 103.0, 100, 103.0))
        elif tm == time(9, 30):
            intraday[eq_quiet.instrument_key].append(_m1(eq_quiet.instrument_key, t_cur, 104.5, 105.4, 104.0, 105.2, 1500, 103.5))
        elif tm == time(9, 32):
            intraday[eq_quiet.instrument_key].append(_m1(eq_quiet.instrument_key, t_cur, 105.1, 105.4, 105.0, 105.25, 1000, 103.5))
        elif tm in (time(9, 33), time(9, 34)):
            pass  # intentionally quiet!
        elif tm > time(9, 34):
            intraday[eq_quiet.instrument_key].append(_m1(eq_quiet.instrument_key, t_cur, 105.2, 105.4, 105.0, 105.25, 100, 103.6))

        # RANKWIN: same sector & bucket as QUIET, breaks out at 09:34 with MUCH higher RVOL -> MUST beat QUIET!
        if tm < time(9, 34):
            intraday[eq_win.instrument_key].append(_m1(eq_win.instrument_key, t_cur, 102.0, 104.2, 101.0, 103.0, 100, 103.0))
        elif tm == time(9, 34):
            intraday[eq_win.instrument_key].append(_m1(eq_win.instrument_key, t_cur, 104.5, 105.4, 104.0, 105.25, 12000, 103.5))
        else:
            intraday[eq_win.instrument_key].append(_m1(eq_win.instrument_key, t_cur, 105.2, 105.4, 105.0, 105.25, 100, 103.6))

        # MIDDAY: stays quiet until 11:58, breaks out during midday pause -> MUST NOT alert at 12:00 or 13:35!
        if tm < time(11, 58):
            intraday[eq_mid.instrument_key].append(_m1(eq_mid.instrument_key, t_cur, 102.0, 104.2, 101.0, 103.0, 100, 103.0))
        else:
            intraday[eq_mid.instrument_key].append(_m1(eq_mid.instrument_key, t_cur, 104.5, 105.4, 104.0, 105.25, 5000, 103.5))

        t_cur += timedelta(minutes=1)

    return instruments, daily, intraday


def _sig_signature(sig: Any) -> tuple[Any, ...]:
    return (
        sig.symbol,
        sig.timestamp,
        sig.direction.value,
        sig.score,
        sig.entry_price,
        sig.stop_loss,
        sig.target_1,
        sig.suggested_qty,
        sig.metadata.get("trigger_level"),
        bool(sig.metadata.get("pre_or_signal", False)),
    )


@pytest.mark.asyncio
async def test_live_vs_replay_n5_exact_signal_parity(tmp_path: Path) -> None:
    empty_bl = tmp_path / "events.json"
    empty_bl.write_text(f'{{"events": {{"{_DAY.isoformat()}": []}}}}', encoding="utf-8")
    instruments, daily, intraday = _build_fixture_data()
    nifty_key = instruments[0].instrument_key

    settings = load_settings(
        {
            "UPSTOX_ACCESS_TOKEN": "tok",
            "UPSTOX_TOKEN_EXPIRES_AT": "2027-02-01T03:30:00+05:30",
            "TELEGRAM_BOT_TOKEN": "123456:ABCDEFGHijklmnopqrstuvwxyz12345",
            "TELEGRAM_CHAT_ID": "999999",
            "DATABASE_PATH": str(tmp_path / "live.db"),
            "LOG_PATH": str(tmp_path / "scanner.log"),
            "INTRADAY_INTERVAL_MINUTES": "5",
            "INTRADAY_START": "09:20",
            "INTRADAY_ALLOW_PRE_OR_SIGNALS": "true",
            "INTRADAY_MIDDAY_PAUSE_ENABLED": "true",
            "INTRADAY_RVOL_LOOKBACK_SESSIONS": "1",
            "INTRADAY_SCORE_THRESHOLD": "3",
            "INTRADAY_MAX_SIGNALS_PER_DAY": "5",
            "INTRADAY_MAX_SIGNALS_PER_SECTOR_DIRECTION": "1",
            "EVENT_BLOCKLIST_PATH": str(empty_bl),
            "FNO_ALERT_ACTIVE": "false",
            "OPTION_CHAIN_ALERT_ACTIVE": "false",
            "SWING_ALERT_ACTIVE": "false",
            "EXPIRY_ALERT_ACTIVE": "false",
            "PREOPEN_ALERT_ACTIVE": "false",
        }
    )

    # 1. Run LIVE bucket handler step-by-step with strictly causal 1m bars.
    ctx = await build_application(settings)
    try:
        await ctx.repository.upsert_instruments(instruments)
        await ctx.repository.save_fno_ban_status(_DAY, fetched_ok=True, banned_symbols=())

        nifty_prev = [b for b in daily[nifty_key] if b.timestamp.date() < _DAY]
        for idx in instruments[:3]:
            prev_bars = [b for b in daily[idx.instrument_key] if b.timestamp.date() < _DAY]
            await ctx.repository.upsert_daily_baseline(
                {
                    "instrument_key": idx.instrument_key,
                    "trade_date": _DAY,
                    "pdh": prev_bars[-1].high,
                    "pdl": prev_bars[-1].low,
                    "pdc": prev_bars[-1].close,
                }
            )
        for eq in instruments[3:]:
            prev_bars = [b for b in daily[eq.instrument_key] if b.timestamp.date() < _DAY]
            sec_bars = [b for b in daily[eq.sector_index_key] if b.timestamp.date() < _DAY]
            bl = compute_daily_baseline(prev_bars, nifty_prev, sec_bars)
            await ctx.repository.upsert_daily_baseline(
                {
                    "instrument_key": eq.instrument_key,
                    "trade_date": _DAY,
                    "pdh": bl["pdh"],
                    "pdl": bl["pdl"],
                    "pdc": bl["pdc"],
                    "sma20_volume": bl["sma20_volume"],
                    "ema20": bl["ema20"],
                    "ema50": bl["ema50"],
                    "sma200": bl["sma200"],
                    "atr14": bl["atr14"],
                    "return20_pct": bl["return20_pct"],
                    "rs_vs_nifty20_pct": bl["rs_vs_nifty20_pct"],
                    "rs_vs_sector20_pct": bl["rs_vs_sector20_pct"],
                    "is_complete": bool(bl.get("is_complete")),
                }
            )
            past_1m = [b for b in intraday[eq.instrument_key] if b.timestamp.date() < _DAY]
            rvol_bl = calculate_tod_cumulative_rvol_baseline(
                past_1m, sessions=1, market_open=settings.market_open, market_close=settings.market_close
            )
            await ctx.repository.upsert_intraday_volume_baseline(
                eq.instrument_key,
                _DAY,
                rvol_bl["baseline_by_minute"],
                sessions_used=rvol_bl["sessions_used"],
                is_complete=bool(rvol_bl["is_complete"]),
            )

        for b_start, b_end in iter_intraday_buckets(_DAY, settings.market_open, settings.market_close, 5):
            # Feed only bars in [b_start, b_end) into CandleAggregator causally.
            for inst in instruments:
                b_bars = [b for b in intraday[inst.instrument_key] if b_start <= b.timestamp < b_end]
                if not b_bars:
                    continue
                ctx.aggregator.seed_intraday_candles(inst.instrument_key, b_bars, trading_day=_DAY, now=b_end)
                state = ctx.aggregator._get_or_create_state(inst.instrument_key)
                state.latest_price = b_bars[-1].close
                state.last_timestamp = b_bars[-1].timestamp
                state.last_trade_date = _DAY

            # Build OR once 09:30 has passed (strictly matching live aggregator behavior).
            if b_end > datetime(_DAY.year, _DAY.month, _DAY.day, 9, 30, tzinfo=IST):
                for inst in instruments:
                    or_bars = [
                        b for b in intraday[inst.instrument_key]
                        if datetime(_DAY.year, _DAY.month, _DAY.day, 9, 15, tzinfo=IST)
                        <= b.timestamp
                        < datetime(_DAY.year, _DAY.month, _DAY.day, 9, 30, tzinfo=IST)
                    ]
                    if or_bars:
                        state = ctx.aggregator._get_or_create_state(inst.instrument_key)
                        state.opening_range = {
                            "instrument_key": inst.instrument_key,
                            "trading_day": _DAY,
                            "start": datetime(_DAY.year, _DAY.month, _DAY.day, 9, 15, tzinfo=IST),
                            "end": datetime(_DAY.year, _DAY.month, _DAY.day, 9, 30, tzinfo=IST),
                            "open": or_bars[0].open,
                            "high": max(b.high for b in or_bars),
                            "low": min(b.low for b in or_bars),
                            "close": or_bars[-1].close,
                            "volume": sum(b.volume for b in or_bars),
                        }

            wake_ts = b_end + timedelta(seconds=4)
            ctx.stream_manager._running = True
            ctx.stream_manager._connected = True
            ctx.stream_manager._last_tick_ts = wake_ts
            ctx.stream_manager._clock = lambda t=wake_ts: t
            ctx.scheduler._clock = lambda t=wake_ts: t
            await ctx.scheduler._intraday_bucket_handler(b_start, b_end)

        live_sigs = await ctx.repository.get_signals(_DAY, section=Section.INTRADAY.value)
    finally:
        await ctx.scheduler.shutdown()
        await ctx.stream_manager.stop()
        if ctx._stop_workers is not None:
            await ctx._stop_workers()
        await ctx.upstox_client.close()
        await ctx.database.close()

    # 2. Run REPLAY with the exact same bars and settings.
    replay_db = tmp_path / "replay_n5.db"
    replay_report = await replay_days(
        settings=settings,
        replay_db_path=replay_db,
        instruments=instruments,
        trading_days=[_DAY],
        daily_bars_by_key=daily,
        intraday_1m_by_key=intraday,
        benchmark_key=nifty_key,
    )
    rdb = Database(replay_db)
    await rdb.initialize()
    try:
        replay_sigs = await ScannerRepository(rdb).get_signals(_DAY, section=Section.INTRADAY.value)
    finally:
        await rdb.close()

    live_sigs_sorted = sorted(live_sigs, key=_sig_signature)
    replay_sigs_sorted = sorted(replay_sigs, key=_sig_signature)
    assert [_sig_signature(s) for s in live_sigs_sorted] == [_sig_signature(s) for s in replay_sigs_sorted]
    # Verify expected behaviors actually occurred: PREOR emitted at 09:20, RANKWIN beat QUIET at 09:35,
    # FADED and MIDDAY did NOT alert.
    assert [s.symbol for s in replay_sigs_sorted] == ["PREOR", "RANKWIN"]
    assert replay_sigs_sorted[0].metadata.get("pre_or_signal") is True
    assert replay_sigs_sorted[0].timestamp == datetime(_DAY.year, _DAY.month, _DAY.day, 9, 20, tzinfo=IST)
    assert replay_sigs_sorted[1].timestamp == datetime(_DAY.year, _DAY.month, _DAY.day, 9, 35, tzinfo=IST)
    assert replay_report["interval_minutes"] == 5

    # 3. Phase 4 validation matches replay_days with N=5 too!
    p4_report = await run_phase4_validation(
        settings=settings,
        instruments=instruments,
        trading_days=[_DAY],
        daily_bars_by_key=daily,
        intraday_1m_by_key=intraday,
        benchmark_key=nifty_key,
    )
    # Use high-cap replay to compare with phase4 baseline (all gates off, high caps)
    p4_settings = load_settings(
        {
            "UPSTOX_ACCESS_TOKEN": "tok",
            "UPSTOX_TOKEN_EXPIRES_AT": "2027-02-01T03:30:00+05:30",
            "TELEGRAM_BOT_TOKEN": "123456:ABCDEFGHijklmnopqrstuvwxyz12345",
            "TELEGRAM_CHAT_ID": "999999",
            "DATABASE_PATH": str(tmp_path / "live2.db"),
            "INTRADAY_INTERVAL_MINUTES": "5",
            "INTRADAY_START": "09:20",
            "INTRADAY_ALLOW_PRE_OR_SIGNALS": "true",
            "INTRADAY_MIDDAY_PAUSE_ENABLED": "true",
            "INTRADAY_RVOL_LOOKBACK_SESSIONS": "1",
            "INTRADAY_SCORE_THRESHOLD": "3",
            "INTRADAY_MAX_SIGNALS_PER_DAY": "10000",
            "INTRADAY_MAX_SIGNALS_PER_SECTOR_DIRECTION": "10000",
            "EVENT_BLOCKLIST_PATH": str(empty_bl),
            **{f"INTRADAY_GATE_{g}": "off" for g in (
                "MARKET_TREND", "RELATIVE_STRENGTH", "DAILY_TREND", "GAP", "STOP_ATR",
                "ATR_ROOM", "CANDLE_QUALITY", "BREAKOUT_VOLUME", "CONFIRM_5M",
                "VWAP_SLOPE", "SPREAD", "EVENT_BLOCK",
            )},
        }
    )
    rep_hi = await replay_days(
        settings=p4_settings,
        replay_db_path=tmp_path / "replay_hi.db",
        instruments=instruments,
        trading_days=[_DAY],
        daily_bars_by_key=daily,
        intraday_1m_by_key=intraday,
        benchmark_key=nifty_key,
    )
    assert p4_report["baseline"]["full"]["signals"] == rep_hi["overall_stats"]["overall"]["signals"]
    assert p4_report["baseline"]["full"]["triggered"] == rep_hi["overall_stats"]["overall"]["triggered"]
    assert p4_report["baseline"]["full"]["total_net_r"] == rep_hi["overall_stats"]["overall"]["total_net_r"]


@pytest.mark.asyncio
async def test_replay_n5_is_causal_and_honors_midday_pause_flag(tmp_path: Path) -> None:
    empty_bl = tmp_path / "events.json"
    empty_bl.write_text(f'{{"events": {{"{_DAY.isoformat()}": []}}}}', encoding="utf-8")
    instruments, daily, intraday = _build_fixture_data()
    nifty_key = instruments[0].instrument_key

    # Mutate all bars at/after 09:35 to extreme values; 09:20 and 09:35 signals MUST stay unchanged.
    mutated = {
        k: [
            _m1(k, b.timestamp, 999.0, 1200.0, 10.0, 500.0, 999999, 500.0)
            if b.timestamp >= datetime(_DAY.year, _DAY.month, _DAY.day, 9, 35, tzinfo=IST)
            else b
            for b in bars
        ]
        for k, bars in intraday.items()
    }
    base_env = {
        "UPSTOX_ACCESS_TOKEN": "tok",
        "UPSTOX_TOKEN_EXPIRES_AT": "2027-02-01T03:30:00+05:30",
        "TELEGRAM_BOT_TOKEN": "123456:ABCDEFGHijklmnopqrstuvwxyz12345",
        "TELEGRAM_CHAT_ID": "999999",
        "DATABASE_PATH": str(tmp_path / "live.db"),
        "INTRADAY_INTERVAL_MINUTES": "5",
        "INTRADAY_START": "09:20",
        "INTRADAY_ALLOW_PRE_OR_SIGNALS": "true",
        "INTRADAY_RVOL_LOOKBACK_SESSIONS": "1",
        "INTRADAY_SCORE_THRESHOLD": "3",
        "INTRADAY_MAX_SIGNALS_PER_DAY": "5",
        "INTRADAY_MAX_SIGNALS_PER_SECTOR_DIRECTION": "3",
        "EVENT_BLOCKLIST_PATH": str(empty_bl),
    }
    s_on = load_settings({**base_env, "INTRADAY_MIDDAY_PAUSE_ENABLED": "true"})
    s_off = load_settings({**base_env, "INTRADAY_MIDDAY_PAUSE_ENABLED": "false"})

    await replay_days(
        settings=s_on, replay_db_path=tmp_path / "a.db", instruments=instruments,
        trading_days=[_DAY], daily_bars_by_key=daily, intraday_1m_by_key=intraday, benchmark_key=nifty_key,
    )
    await replay_days(
        settings=s_on, replay_db_path=tmp_path / "b.db", instruments=instruments,
        trading_days=[_DAY], daily_bars_by_key=daily, intraday_1m_by_key=mutated, benchmark_key=nifty_key,
    )
    await replay_days(
        settings=s_off, replay_db_path=tmp_path / "c.db", instruments=instruments,
        trading_days=[_DAY], daily_bars_by_key=daily, intraday_1m_by_key=intraday, benchmark_key=nifty_key,
    )

    dba, dbb, dbc = Database(tmp_path / "a.db"), Database(tmp_path / "b.db"), Database(tmp_path / "c.db")
    await dba.initialize()
    await dbb.initialize()
    await dbc.initialize()
    try:
        sa = sorted(await ScannerRepository(dba).get_signals(_DAY, section=Section.INTRADAY.value), key=_sig_signature)
        sb = sorted(await ScannerRepository(dbb).get_signals(_DAY, section=Section.INTRADAY.value), key=_sig_signature)
        sc = sorted(await ScannerRepository(dbc).get_signals(_DAY, section=Section.INTRADAY.value), key=_sig_signature)
        assert [_sig_signature(s) for s in sa] == [_sig_signature(s) for s in sb]
        assert "MIDDAY" not in {s.symbol for s in sa}
        assert "MIDDAY" in {s.symbol for s in sc}
    finally:
        await dba.close()
        await dbb.close()
        await dbc.close()
