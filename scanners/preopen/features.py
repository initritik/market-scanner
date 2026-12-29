"""Fast, causal pure-Python baseline & pre-open feature calculations (zero look-ahead)."""

from __future__ import annotations

import math
import statistics
from collections.abc import Sequence
from datetime import date
from typing import Any

from scanners.preopen.models import PreopenBaseline, PreopenDailyBar, PreopenQuote

MIN_BASELINE_SESSIONS = 25


def _ema_last(values: Sequence[float], period: int) -> float | None:
    if len(values) < period:
        return None
    ema = sum(values[:period]) / period
    alpha = 2.0 / (period + 1.0)
    one_minus = 1.0 - alpha
    for val in values[period:]:
        ema = alpha * val + one_minus * ema
    return ema if math.isfinite(ema) else None


def _sma_last(values: Sequence[float], period: int) -> float | None:
    if len(values) < period:
        return None
    sma = sum(values[-period:]) / period
    return sma if math.isfinite(sma) else None


def _wilder_atr_last(bars: Sequence[PreopenDailyBar], period: int = 14) -> float | None:
    if len(bars) < period + 1:
        return None
    trs: list[float] = []
    for idx in range(1, len(bars)):
        cur = bars[idx]
        prev_close = bars[idx - 1].close
        tr = max(
            cur.high - cur.low,
            abs(cur.high - prev_close),
            abs(cur.low - prev_close),
        )
        trs.append(tr)
    if len(trs) < period:
        return None
    atr = sum(trs[:period]) / period
    for tr in trs[period:]:
        atr = ((atr * (period - 1)) + tr) / period
    return atr if math.isfinite(atr) and atr > 0 else None


def _pct_return(bars: Sequence[PreopenDailyBar], lookback: int) -> float | None:
    if len(bars) <= lookback:
        return None
    prev = bars[-1 - lookback].close
    cur = bars[-1].close
    if prev <= 0:
        return None
    return ((cur - prev) / prev) * 100.0


def compute_preopen_baseline(
    instrument_key: str,
    symbol: str,
    daily_bars: Sequence[PreopenDailyBar],
    nifty_bars: Sequence[PreopenDailyBar] | None = None,
    *,
    as_of_date: date,
    is_fno_eligible: bool = False,
    futures_oi_buildup: int | None = None,
    tick_size: float = 0.05,
    sector: str | None = None,
    min_sessions: int = MIN_BASELINE_SESSIONS,
) -> PreopenBaseline | None:
    """Compute baseline strictly from completed bars with ``trade_date <= as_of_date``."""
    hist = sorted(
        (b for b in daily_bars if b.trade_date <= as_of_date and b.close > 0 and b.high >= b.low),
        key=lambda b: b.trade_date,
    )
    if len(hist) < min_sessions:
        return None

    atr14 = _wilder_atr_last(hist, 14)
    if atr14 is None or atr14 <= 0:
        return None

    closes = [b.close for b in hist]
    last = hist[-1]
    prior_20 = hist[-21:-1] if len(hist) >= 21 else hist[:-1]
    if not prior_20:
        return None

    avg_vol_20 = sum(b.volume for b in prior_20) / len(prior_20)
    recent_20_turnovers = [
        (b.turnover if b.turnover > 0 else b.close * b.volume)
        for b in hist[-20:]
    ]
    median_turnover_20 = float(statistics.median(recent_20_turnovers)) if recent_20_turnovers else 0.0

    prev_rvol = (last.volume / avg_vol_20) if avg_vol_20 > 0 else None
    rng = last.high - last.low
    prev_close_pos = ((last.close - last.low) / rng) if rng > 0 else 0.5

    ret_5d = _pct_return(hist, 5)
    ret_20d = _pct_return(hist, 20)

    nifty_hist = (
        sorted((b for b in nifty_bars if b.trade_date <= as_of_date and b.close > 0), key=lambda b: b.trade_date)
        if nifty_bars
        else []
    )
    n_ret_5d = _pct_return(nifty_hist, 5) if nifty_hist else None
    n_ret_20d = _pct_return(nifty_hist, 20) if nifty_hist else None

    rs_5d = (ret_5d - n_ret_5d) if (ret_5d is not None and n_ret_5d is not None) else None
    rs_20d = (ret_20d - n_ret_20d) if (ret_20d is not None and n_ret_20d is not None) else None

    consec_up = 0
    for idx in range(len(hist) - 1, 0, -1):
        if hist[idx].close > hist[idx - 1].close:
            consec_up += 1
        else:
            break
    consec_down = 0
    for idx in range(len(hist) - 1, 0, -1):
        if hist[idx].close < hist[idx - 1].close:
            consec_down += 1
        else:
            break

    high_20d = max(b.high for b in prior_20) if prior_20 else None
    low_20d = min(b.low for b in prior_20) if prior_20 else None

    nr7 = False
    if len(hist) >= 7:
        ranges_7 = [b.high - b.low for b in hist[-7:]]
        nr7 = ranges_7[-1] <= min(ranges_7[:-1])

    return PreopenBaseline(
        instrument_key=instrument_key,
        symbol=symbol,
        as_of_date=last.trade_date,
        sessions_used=len(hist),
        pdh=last.high,
        pdl=last.low,
        pdc=last.close,
        ema20=_ema_last(closes, 20),
        ema50=_ema_last(closes, 50),
        sma200=_sma_last(closes, 200),
        atr14=atr14,
        avg_volume_20d=avg_vol_20,
        median_turnover_20d=median_turnover_20,
        prev_volume=int(last.volume),
        prev_rvol=prev_rvol,
        prev_close_pos=prev_close_pos,
        return_5d_pct=ret_5d,
        return_20d_pct=ret_20d,
        rs_5d_vs_nifty=rs_5d,
        rs_20d_vs_nifty=rs_20d,
        consec_up_days=consec_up,
        consec_down_days=consec_down,
        high_20d=high_20d,
        low_20d=low_20d,
        nr7=nr7,
        is_fno_eligible=is_fno_eligible,
        futures_oi_buildup=futures_oi_buildup,
        tick_size=tick_size if tick_size > 0 else 0.05,
        sector=sector,
    )


def compute_gap_pct(price: float | None, prev_close: float | None) -> float | None:
    if price is None or prev_close is None or price <= 0 or prev_close <= 0:
        return None
    return ((price - prev_close) / prev_close) * 100.0


def compute_candidate_features(
    baseline: PreopenBaseline,
    quote: PreopenQuote,
    *,
    nifty_quote: PreopenQuote | None = None,
    sector_quote: PreopenQuote | None = None,
) -> dict[str, Any]:
    """Compute pre-open auction & structural features for one stock."""
    iep = quote.last_price
    prev_close = quote.previous_close if quote.previous_close and quote.previous_close > 0 else baseline.pdc
    gap_pct = compute_gap_pct(iep, prev_close)
    gap_atr = ((iep - prev_close) / baseline.atr14) if (iep is not None and prev_close > 0 and baseline.atr14 > 0) else None

    imbalance_ratio: float | None = None
    if quote.total_buy_qty is not None and quote.total_sell_qty is not None:
        total_q = quote.total_buy_qty + quote.total_sell_qty
        if total_q > 0:
            imbalance_ratio = (quote.total_buy_qty - quote.total_sell_qty) / total_q

    preopen_vol_ratio: float | None = None
    if quote.volume is not None and baseline.avg_volume_20d > 0:
        preopen_vol_ratio = quote.volume / baseline.avg_volume_20d

    spread_pct: float | None = None
    if quote.bid_price is not None and quote.ask_price is not None and quote.ask_price >= quote.bid_price > 0:
        mid = (quote.bid_price + quote.ask_price) / 2.0
        spread_pct = ((quote.ask_price - quote.bid_price) / mid) * 100.0

    uc_headroom_pct: float | None = None
    lc_headroom_pct: float | None = None
    uc_headroom_atr: float | None = None
    lc_headroom_atr: float | None = None
    if iep is not None and iep > 0:
        if quote.upper_circuit is not None and quote.upper_circuit >= iep:
            uc_headroom_pct = ((quote.upper_circuit - iep) / iep) * 100.0
            uc_headroom_atr = (quote.upper_circuit - iep) / baseline.atr14
        elif quote.upper_circuit is not None and quote.upper_circuit < iep:
            uc_headroom_pct = 0.0
            uc_headroom_atr = 0.0
        if quote.lower_circuit is not None and iep >= quote.lower_circuit:
            lc_headroom_pct = ((iep - quote.lower_circuit) / iep) * 100.0
            lc_headroom_atr = (iep - quote.lower_circuit) / baseline.atr14
        elif quote.lower_circuit is not None and iep < quote.lower_circuit:
            lc_headroom_pct = 0.0
            lc_headroom_atr = 0.0

    nifty_gap_pct = (
        compute_gap_pct(nifty_quote.last_price, nifty_quote.previous_close)
        if nifty_quote is not None
        else None
    )
    sector_gap_pct = (
        compute_gap_pct(sector_quote.last_price, sector_quote.previous_close)
        if sector_quote is not None
        else None
    )

    return {
        "iep": iep,
        "previous_close": prev_close,
        "gap_pct": round(gap_pct, 4) if gap_pct is not None else None,
        "gap_atr": round(gap_atr, 4) if gap_atr is not None else None,
        "preopen_volume": quote.volume,
        "preopen_vol_ratio": round(preopen_vol_ratio, 6) if preopen_vol_ratio is not None else None,
        "total_buy_qty": quote.total_buy_qty,
        "total_sell_qty": quote.total_sell_qty,
        "imbalance_ratio": round(imbalance_ratio, 4) if imbalance_ratio is not None else None,
        "spread_pct": round(spread_pct, 4) if spread_pct is not None else None,
        "uc_headroom_pct": round(uc_headroom_pct, 4) if uc_headroom_pct is not None else None,
        "lc_headroom_pct": round(lc_headroom_pct, 4) if lc_headroom_pct is not None else None,
        "uc_headroom_atr": round(uc_headroom_atr, 4) if uc_headroom_atr is not None else None,
        "lc_headroom_atr": round(lc_headroom_atr, 4) if lc_headroom_atr is not None else None,
        "prev_rvol": round(baseline.prev_rvol, 4) if baseline.prev_rvol is not None else None,
        "prev_close_pos": round(baseline.prev_close_pos, 4) if baseline.prev_close_pos is not None else None,
        "median_turnover_20d": round(baseline.median_turnover_20d, 2),
        "atr14": round(baseline.atr14, 4),
        "ema20": round(baseline.ema20, 4) if baseline.ema20 is not None else None,
        "ema50": round(baseline.ema50, 4) if baseline.ema50 is not None else None,
        "sma200": round(baseline.sma200, 4) if baseline.sma200 is not None else None,
        "rs_5d_vs_nifty": round(baseline.rs_5d_vs_nifty, 4) if baseline.rs_5d_vs_nifty is not None else None,
        "rs_20d_vs_nifty": round(baseline.rs_20d_vs_nifty, 4) if baseline.rs_20d_vs_nifty is not None else None,
        "consec_up_days": baseline.consec_up_days,
        "consec_down_days": baseline.consec_down_days,
        "pdh": baseline.pdh,
        "pdl": baseline.pdl,
        "pdc": baseline.pdc,
        "high_20d": baseline.high_20d,
        "low_20d": baseline.low_20d,
        "nr7": baseline.nr7,
        "nifty_gap_pct": round(nifty_gap_pct, 4) if nifty_gap_pct is not None else None,
        "sector_gap_pct": round(sector_gap_pct, 4) if sector_gap_pct is not None else None,
        "futures_oi_buildup": baseline.futures_oi_buildup,
        "breaks_pdh": bool(iep is not None and iep > baseline.pdh),
        "breaks_pdl": bool(iep is not None and iep < baseline.pdl),
        "breaks_20d_high": bool(iep is not None and baseline.high_20d is not None and iep > baseline.high_20d),
        "breaks_20d_low": bool(iep is not None and baseline.low_20d is not None and iep < baseline.low_20d),
    }
