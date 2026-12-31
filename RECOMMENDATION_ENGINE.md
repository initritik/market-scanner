# Market-Scanner Recommendation Engine Guide

A comprehensive technical reference documenting exactly how `market-scanner` generates, filters, sizes, ranks, monitors, and grades **Intraday**, **Swing**, **F&O**, and **Option Chain / Expiry-Day** recommendations.

> **Execution Boundary:** `market-scanner` is strictly an **analysis, alerting, and tracking** engine. It never places, modifies, or cancels broker orders. Every entry, stop-loss, trailing adjustment, basket order, and exit is executed **manually** on Zerodha Kite.

---

## Table of Contents

1. [System Overview & Data Pipeline](#1-system-overview--data-pipeline)
2. [Intraday Signal Recommendations](#2-intraday-signal-recommendations)
3. [Swing Signal Recommendations](#3-swing-signal-recommendations)
4. [F&O Signal Recommendations](#4-fo-signal-recommendations)
5. [Option Chain Architecture & Isolated Expiry-Day Module](#5-option-chain-architecture--isolated-expiry-day-module)
6. [Portfolio Risk, Charges & Interactive Alert Flows](#6-portfolio-risk-charges--interactive-alert-flows)
7. [Side-by-Side Comparison Matrix](#7-side-by-side-comparison-matrix)
8. [Configuration Quick Reference](#8-configuration-quick-reference)
9. [Implementation Notes & Known Caveats](#9-implementation-notes--known-caveats)

---

## 1. System Overview & Data Pipeline

All services run on a single `asyncio` event loop coordinated by [`main.py`](main.py) in `Asia/Kolkata` (`IST`), backed by SQLite (`aiosqlite`, WAL mode, `SCHEMA_VERSION = 9` in [`storage/db.py`](storage/db.py)).

```mermaid
flowchart LR
    subgraph Sources["External Market Data"]
        BOD["Upstox BOD (NSE.json.gz / BSE.json.gz)"]
        NSE["NSE CSVs (Nifty 50, Nifty 500, fo_secban.csv)"]
        WS["Upstox WebSocket V3 (full mode, max 2000 keys)"]
        REST["Upstox REST V2/V3 (Priority AsyncRateLimiter)"]
    end

    subgraph Core["Ingestion and State"]
        AGG["CandleAggregator (1m/15m bars, ORH/ORL, quote book)"]
        DB["SQLite WAL (baselines, OI, IV, breakouts, signals)"]
    end

    subgraph Engines["Recommendation Engines"]
        INTRA["IntradayScanner (1m breakout + 12 quality gates)"]
        SWING["SwingScanner (15:45 EOD + 09:25 gap check)"]
        FNO["FNOScanner (3-5m sweep + priority breakout)"]
        EXP["ExpiryManager (isolated NIFTY/SENSEX 7-check + monitor)"]
    end

    subgraph Out["Risk, Ranking and Delivery"]
        RANK["Top Opportunities (ranking + 15m digest)"]
        RISK["PortfolioRiskManager (daily loss lock + advisories)"]
        TG["Telegram Bot (HTML alerts + TAKE/MUTE/XTAKE)"]
    end

    BOD --> DB
    NSE --> DB
    WS --> AGG
    REST --> DB
    REST --> FNO
    REST --> EXP
    REST --> SWING
    AGG --> INTRA
    AGG --> FNO
    AGG --> EXP
    DB --> INTRA
    DB --> SWING
    DB --> FNO
    DB --> EXP
    INTRA --> RANK
    INTRA --> TG
    RANK --> TG
    SWING --> TG
    FNO --> TG
    EXP --> TG
    RISK -.-> INTRA
    RISK -.-> FNO
    RISK --> TG
```

### 1.1 Universe & Sector Resolution

Defined in [`data/universe.py`](data/universe.py), [`settings/universe.json`](settings/universe.json), and [`settings/sector_map.json`](settings/sector_map.json):

- **Equities:** Union of Nifty 50 constituents (matched strictly by ISIN from `ind_nifty50list.csv`) and all NSE equities with an active, unexpired nearest-month stock future in `NSE.json.gz`.
- **Indices:** `Nifty 50` (benchmark), `India VIX`, core sectors (`Nifty Bank`, `Nifty IT`, `Nifty Auto`), plus additional sector indices (with alias normalization via `index_aliases`).
- **Sector Mapping:** Priority order is `fno_symbol_overrides` -> `industry_to_sector_index` (using `ind_nifty500list.csv`, falling back to Nifty 50 CSV industries) -> benchmark fallback (`"<Benchmark> (fallback)"` when `SECTOR_FALLBACK_TO_BENCHMARK=true`, else `"UNKNOWN"` with `sector_index_key=None`).
- **Futures & Tick Sizes:** Near-month and next-month unexpired futures are selected for combined OI roll continuity (`select_near_and_next_futures`). Upstox BOD `tick_size` (in paise) is converted once to rupees in [`upstox/instruments.py`](upstox/instruments.py).
- **WebSocket Subscription Priority (`max_stream_subscriptions = 2000`, `full` mode):**
  1. Open trade legs (option/future/equity keys of `OPEN` trades)
  2. Active `NSE_INDEX` instruments (benchmark first)
  3. Nifty 50 equities, each paired immediately with its nearest future
  4. Remaining equities paired with nearest futures, then orphan futures
  5. Next-month futures (for combined near+next OI continuity)
  - *Full option chains are never subscribed on the WebSocket.*

### 1.2 Decoupled Runtime Queues & REST Priority

- **Pipeline Queues ([`main.py`](main.py)):**
  - `stream_queue` (`STREAM_QUEUE_SIZE = 10000`): marshals WebSocket SDK thread callbacks into the event loop; control events (`open`/`close`/`error`) are drained ahead of ticks.
  - `eval_queue` (`EVAL_QUEUE_SIZE = 10000`): carries clock-closed `1m` candles from ingestion to evaluation so slow DB/eval work never blocks WebSocket ingestion.
  - `fno_priority_queue` (`FNO_PRIORITY_QUEUE_SIZE = 500`): fast-path queue for streamed breakout triggers in F&O.
  - `alert_queue` (`ALERT_QUEUE_SIZE = 2000`): outbound Telegram delivery worker (drops intraday alerts older than `INTRADAY_MAX_ALERT_AGE_SECONDS = 60`).
- **REST Rate Limiter ([`common/rate_limiter.py`](common/rate_limiter.py)):** Minimum `1.1s` spacing across all callers with priority heap ordering (`PRIORITY_HIGH = 0` for F&O breakout triggers and Expiry-Day module; `PRIORITY_NORMAL = 1` for background sweeps and contract warmups).

### 1.3 Candle Aggregation & Core Technical Indicators

- **Aggregator ([`data/aggregator.py`](data/aggregator.py)):**
  - Bounded per-instrument `deque` buffers (`120` `1m` bars, `40` `15m` bars). Expiring indices can opt into `full_session_1m` retention (`enable_full_session_1m`).
  - Pre-open ticks (`< 09:15 IST`) are excluded from bars and opening range, while `preopen_vtt` is captured so continuous-open volume deltas stay accurate.
  - Volume is computed via cumulative `vtt` deltas with anchor, reset, duplicate-`ltt`, and out-of-order protection. Top-of-book bid/ask/qty and `book_updated_at`/`received_at` update even on duplicate-`ltt` ticks.
  - A background closer (`close_expired_bars`, grace `CANDLE_CLOSE_GRACE_SECONDS = 2.0s`) closes quiet bars on the clock boundary.
  - Opening range (`ORH`/`ORL`/`today_open`) comes exclusively from the `09:15–09:30 IST` window.
  - Causal `session_range` (`open`, `high`, `low`) is maintained across the entire day (surviving `> 120m` mid-day restarts).
- **Indicators ([`indicators/technicals.py`](indicators/technicals.py)):**
  - `calculate_sma`: rolling mean with `min_periods=period`.
  - `calculate_ema`: SMA-seeded EMA (`alpha = 2 / (period + 1)`).
  - `calculate_rsi`: Wilder-smoothed `RSI(14)` (`50.0` flat, `100.0` zero loss, `0.0` zero gain).
  - `calculate_atr`: Wilder-smoothed `ATR(14)` from True Range.
  - `calculate_relative_strength`: 20-period percentage return spreads vs Nifty 50 and sector index.
  - `calculate_tod_cumulative_rvol_baseline`: average cumulative session volume at each `HH:MM IST` minute over the last `INTRADAY_RVOL_LOOKBACK_SESSIONS` (`10`) completed sessions, carrying forward running volume through quiet minutes.

### 1.4 Daily Trading Schedule (`Asia/Kolkata`, Mon–Fri)

Configured in [`jobs/scheduler.py`](jobs/scheduler.py) and [`jobs/recovery.py`](jobs/recovery.py). Market jobs skip weekends and NSE holidays fetched from `/v2/market/holidays`, use deterministic `job_runs` keys to avoid duplicate runs, and are recovered in dependency order on mid-day restarts.

| Time (IST) | Job / Loop | Responsibility |
| :--- | :--- | :--- |
| `08:45` | `PREMARKET_INGESTION` | Token expiry check, NSE holidays, BOD `NSE.json.gz` (+ optional `BSE.json.gz` for SENSEX), Nifty 50 / Nifty 500 CSVs, daily baselines, 1m ToD RVOL baselines, near+next futures OI, option contract discovery, NSE `fo_secban.csv` |
| `09:00` | `FNO_BAN_RETRY_0900` | Retries `fo_secban.csv` if premarket left it unverified (skips if premarket is still `RUNNING`) |
| `09:10` | `START_WEBSOCKET_STREAM` | Connects `MarketDataStreamerV3` (`full` mode), starts heartbeat & candle closer |
| `09:10` | `FNO_BAN_RETRY_0910` | Second retry of `fo_secban.csv` if still unverified |
| `09:12` | `READINESS_CHECK` | Sends one Telegram readiness summary (version, token days left, premarket, ban list, baseline count, stream status) |
| `09:14` | `FNO_CONTRACT_WARMUP` | Pre-populates F&O option contract cache (DB first, then REST) |
| `09:20` | `START_FNO_POLLING` | Starts non-overlapping F&O option-chain sweep loop (auto-stops at `15:00`) |
| `09:25` | `SWING_GAP_INVALIDATION` | Validates ungraded swing signals against opening prices |
| `09:00–14:45` (every 15m; effective `09:45–11:30`, `13:45–14:45`) | `TOP_OPPORTUNITIES_DIGEST` | Sends ranked top-3 intraday digest when new signals exist (skips `< 09:31`, `> 14:45`, and `(11:30, 13:30]`; keeps `11:30`) |
| `09:20–15:00` | F&O Event Triggers | On completed `1m` candles, queues breakout underlyings with rising futures OI to `fno_priority_queue` |
| `09:30–14:45` (every 15m) | Expiry-Day Recommendations | *Isolated `ExpiryManager`* (only if enabled/shadow AND NIFTY or SENSEX expires today; includes midday) |
| `09:31–14:45` | Intraday Evaluation | Event-driven on closed `1m` candles (`11:30–13:30` muted) |
| `15:05` | `MIS_SQUAREOFF_REMINDER` | Telegram reminder for open Intraday MIS and F&O positions |
| `15:10` | Expiry Force-Exit Rule | `ExpiryManager` verdict escalates to `EXIT NOW` to avoid exercise STT |
| `15:15` | Intraday & Expiry Cutoff | Intraday grading exit cutoff; expiry-day `1515` outcome snapshot |
| `15:30` | `STOP_MARKET_STREAM` | Stops F&O polling, disconnects WebSocket, drains queues, flushes 15m summaries |
| `15:45` | `SWING_EOD_SCAN` | Scans active equities on completed daily candles |
| `15:50` | `DAILY_SIGNAL_GRADING_AND_REPORT` | Grades Intraday/Swing/F&O signals and sends daily + 30-day Telegram summary |
| `15:55` | `DAILY_DATABASE_BACKUP` | Hot SQLite backup (`7` copies kept, warns if disk `< 500 MB`) |
| `16:25` | `FINAL_DATABASE_CHECKPOINT` | Passive SQLite WAL checkpoint |

---

## 2. Intraday Signal Recommendations

Implemented in [`scanners/intraday.py`](scanners/intraday.py), [`scanners/intraday_gates.py`](scanners/intraday_gates.py), [`risk/ranking.py`](risk/ranking.py), and wired via `_intraday_candle_handler` in [`main.py`](main.py).

### 2.1 Trigger Cadence & Pre-Checks

- **Default mode (`INTRADAY_INTERVAL_MINUTES=1`):** Evaluates **clock-closed `1m` candles** (`timeframe="1m"`, only `NSE_EQ` instruments in `_intraday_candle_handler`). `breakout_ts` is the closed `1m` candle start timestamp; `alert_ts = breakout_ts + 1 minute`.
- **Bucket mode (`INTRADAY_INTERVAL_MINUTES=N`, `2..60`):**
  - Clock-driven asyncio loop in [`jobs/scheduler.py`](jobs/scheduler.py) anchored at `MARKET_OPEN` (`[09:15, 09:15+N)`, `[09:15+N, 09:15+2N)`, ...), waking at `bucket_end + CANDLE_CLOSE_GRACE_SECONDS + 2s` and reading completed `1m` bars from `CandleAggregator` (so quiet stocks and restart-backfilled bars are included). Past buckets are not replayed on restart; each bucket runs at most once; weekends and holidays are skipped.
  - Preserves per-`1m` detail: records first breakouts from every `1m` bar in the bucket (including outside the emit window and during the midday pause); scores on the last bar in the bucket (close, ATP, cumulative volume, ToD RVOL minute key); requires the breakout to still hold at that close; runs `BREAKOUT_VOLUME` and `CANDLE_QUALITY` on the first `1m` bar in the bucket that broke out in the signal direction (or the last bar if the breakout started earlier); ends the stop lookback at the last bar; sets `alert_ts` and `Signal.timestamp` to `bucket_end`.
  - Effective max breakout age is `max(base_effective, N)` so breakouts early in a bucket are not rejected as stale.
  - Evaluates the full bucket before persistence, sorts eligible signals by `(|score|, gates passed, rvol)` descending, then inserts through `insert_intraday_signal_if_allowed` so higher-ranked setups win capped slots.
  - **Pre-OR signals (`INTRADAY_ALLOW_PRE_OR_SIGNALS`, default `false`):** Only for `N > 1` and `bucket_end <= 09:30`. Uses `PDH`/`PDL` only, does **not** persist `intraday_breakouts` (so later OR breakouts are not marked stale), uses session open for `today_open`, and skips the `missing_opening_range` guard. Gates lacking data (e.g., `CONFIRM_5M`, `MARKET_TREND`, `RELATIVE_STRENGTH`) return `None` as usual and reject in `enforce` mode (logged once at startup).
  - **Midday pause (`INTRADAY_MIDDAY_PAUSE_ENABLED`, default `true`):** Controls whether `[MIDDAY_START, MIDDAY_END)` suppresses intraday alert emission; first breakouts continue to be recorded during the pause.
  - **Example (`N=5` with pre-OR signals):**
    ```env
    INTRADAY_INTERVAL_MINUTES=5
    INTRADAY_START=09:20
    INTRADAY_ALLOW_PRE_OR_SIGNALS=true
    ```
    Buckets run at `09:20` (`09:15–09:19`), `09:25` (`09:20–09:24`), `09:30` (`09:25–09:29`), and normal OR + `PDH`/`PDL` from `09:35` onward. Intraday log summary buckets and `TOP_OPPORTUNITIES_DIGEST` follow `N` (grading report buckets stay at `15m`); open-trade advisories and the event-driven F&O handler remain per `1m`.
- **First-breakout tracking (`intraday_breakouts` table):** Every `1m` close after `09:30 IST` that breaks `close > ORH and close > PDH` (bullish) or `close < ORL and close < PDL` (bearish) persists the earliest breakout timestamp for `(trading_day, instrument_key, direction)` — **including during the midday pause** so breakouts that started during `11:30–13:30` cannot alert later as "fresh" at `13:30`. Mid-day restart backfills also rebuild these timestamps across all fetched `1m` bars.
- **Active window:** `INTRADAY_START (09:31) <= alert_time <= INTRADAY_END (14:45)`, excluding the midday pause `MIDDAY_START (11:30) <= alert_time < MIDDAY_END (13:30)` when `INTRADAY_MIDDAY_PAUSE_ENABLED=true`.
- **Hard silent skips before scoring:**
  - `candle.interval != "1m"`, missing/incomplete baseline (`pdh`, `pdl`, `orh`, `orl`, or `candle.vwap`/ATP missing, or `candle_complete is False`).
  - Stale or disconnected WebSocket feed (`not stream_manager.is_intraday_safe()`, stale threshold `FEED_STALE_SECONDS = 5s` during market hours).
  - F&O banned symbol (when ban list was fetched OK in `main.py` and `baseline["is_banned"]` is set, or passed via `banned_symbols`).
  - Daily drawdown lockout (`PortfolioRiskManager.should_suppress_signal(Section.INTRADAY)`).
  - `mute_all` enabled or symbol muted today under `INTRADAY`.
  - *(Note: open-trade advisory checks for `EXIT_NOW` / `TRAIL_SL_TO_COST` still run on every completed `1m` bar for that instrument before the `NSE_EQ` filter.)*

### 2.2 5-Factor Scoring Model (`-5` to `+5`, default threshold `±4`)

| # | Factor | Bullish (`+1`) | Bearish (`-1`) | Neutral (`0`) |
| :-: | :--- | :--- | :--- | :--- |
| 1 | **Index & Sector Alignment** | Benchmark (`Nifty 50`) `> 0%` vs `pdc` **AND** Sector `> 0%` vs `pdc` | Both `< 0%` vs `pdc` | Mixed, flat (`0%`), missing, or stale quote (`< candle_start`) |
| 2 | **Opening Range + PDH/PDL Breakout** | `close > ORH` **AND** `close > PDH` | `close < ORL` **AND** `close < PDL` | Inside or breaking only one level |
| 3 | **VWAP / ATP Deviation** | `(close - atp) / atp >= +0.0015` (`+0.15%`) | `(close - atp) / atp <= -0.0015` (`-0.15%`) | Within `±0.15%` |
| 4 | **Futures OI Buildup** | `fut_oi_change > 0` **AND** `fut_price_change > 0` | `fut_oi_change > 0` **AND** `fut_price_change < 0` | OI falling/flat, missing, or prior OI older than `7` days |
| 5 | **Time-of-Day Cumulative RVOL** | `rvol >= 1.5x` **AND** `directional_bias > 0` | `rvol >= 1.5x` **AND** `directional_bias < 0` | `rvol < 1.5x`, missing baseline, or `directional_bias == 0` |

**Implementation specifics:**
- **Index/Sector previous close:** Uses pre-market stored `pdc` (fallback: live feed `cp`). Quotes must be from today with `quote.timestamp >= candle.timestamp`.
- **Futures OI source (`_build_live_futures_state`):** Combines **near + next month OI** (`oi_source = "near_plus_next"`) when both contracts have fresh live quotes and prior-day OI snapshots from the exact same prior trading day; otherwise falls back to near-month only (`"near_only"`).
- **RVOL (`rvol`):** `cumulative_volume / tod_rvol_baseline_volume`, where `tod_rvol_baseline_volume` is the `10`-session average cumulative volume at that exact `HH:MM IST` minute. `directional_bias = score_index_sector + score_orb + score_vwap + score_futures_oi` so RVOL can **never** manufacture a directional point without directional consensus.
- **Candidate selection:** `total_score >= +4` -> `BULLISH`; `total_score <= -4` -> `BEARISH`. Even if `|total_score| < 4`, if `score_orb` is `+1`/`-1`, the candidate is still recorded in `intraday_candidates` with `skip_reason="below_threshold"` for post-hoc research.

### 2.3 Entry, Stop-Loss, Target & Position Sizing

All rounding uses exact `Decimal` arithmetic against the instrument's `tick_size` (fallback `0.05` if missing). Stop-loss references the rolling last `INTRADAY_STOP_LOOKBACK_MINUTES` (`15`) completed `1m` bars including the current candle.

**Bullish (`Direction.BULLISH`):**
- `trigger_level = max(ORH, PDH)`
- `trigger_level_entry = ceil_to_tick(trigger_level + tick_size)`
- `stop_ref_low = min(bar.low for bar in last_15m_1m_bars)`
- `stop_loss = floor_to_tick(min(ATP, stop_ref_low) - tick_size)`
- `entry_price = max(trigger_level_entry, ceil_to_tick(live_price))`
- Validity check: `0 < stop_loss < trigger_level_entry` and `stop_loss < entry_price`

**Bearish (`Direction.BEARISH`):**
- `trigger_level = min(ORL, PDL)`
- `trigger_level_entry = floor_to_tick(trigger_level - tick_size)`
- `stop_ref_high = max(bar.high for bar in last_15m_1m_bars)`
- `stop_loss = ceil_to_tick(max(ATP, stop_ref_high) + tick_size)`
- `entry_price = min(trigger_level_entry, floor_to_tick(live_price))`
- Validity check: `0 < entry_price < stop_loss` and `0 < trigger_level_entry < stop_loss`

**Targets & Sizing:**
- `target_1 = entry_price ± 2.0 * |entry_price - stop_loss|` (`1:2` R:R). `target_2 = None`.
- `suggested_qty = min(floor(INTRADAY_RISK_INR / |entry_price - stop_loss|), floor(INTRADAY_MAX_POSITION_VALUE_INR / entry_price))`
  (defaults: `₹1,000` risk budget, `₹1,00,000` max notional). Returns `0` (skips) if even 1 share cannot be funded.

### 2.4 Core Mandatory Gates

Every candidate passing score threshold must pass these 5 core checks in order:

| Gate | Rule / Default | Skip Reason |
| :--- | :--- | :--- |
| `SCORE_THRESHOLD` | `\|total_score\| >= INTRADAY_SCORE_THRESHOLD` (`4`) | `below_threshold` |
| `ORB_BREAKOUT` | `score_orb` matches candidate direction (`+1` bullish, `-1` bearish) | `no_orb_breakout` |
| `FRESH_BREAKOUT` | `(alert_ts - first_breakout_ts) <= effective_max_breakout_age_minutes` (default `5m`; raised to `max(5, 9) = 9m` when `CONFIRM_5M` gate is `enforce`) | `stale_breakout` |
| `MIN_STOP_PCT` | `\|entry_price - stop_loss\| / entry_price * 100 >= INTRADAY_MIN_STOP_PCT` (`0.5%`) | `stop_invalid` / `stop_too_tight` |
| `CHASE_LIMIT` | Distance from **`trigger_level_entry`** measured in trigger risk `\|trigger_level_entry - stop_loss\|` must be `<= INTRADAY_MAX_CHASE_R` (`0.3R`) | `chase_exceeded` |
| Quantity Check | `suggested_qty > 0` | `qty_zero` |

### 2.5 The 12 Configurable Quality Gates (`scanners/intraday_gates.py`)

Each gate operates in one of three modes: `off` (skipped), `shadow` (**default** — evaluated and logged to `intraday_candidates` + alert text without blocking), or `enforce` (**both `False` and `None` / missing-data reject the signal** with `skip_reason = "gate_<name>"`).

| Gate | Condition (Bullish; Bearish is mirrored) | Default Thresholds | Missing-Data (`None`) Triggers |
| :--- | :--- | :--- | :--- |
| `MARKET_TREND` | Nifty `LTP > open`, Nifty vs `pdc >= +0.20%`, Sector `LTP > open` | `INTRADAY_MARKET_TREND_MIN_PCT = 0.20` | Missing index/sector LTP, open, or `pdc` |
| `RELATIVE_STRENGTH` | `(stock % from open) - (Nifty % from open) >= +0.50%` | `INTRADAY_RS_MIN_PCT = 0.50` | Missing open or price |
| `DAILY_TREND` | `pdc > EMA20 > EMA50` | — | Missing `pdc`, `EMA20`, or `EMA50` |
| `GAP` | `\|today_open - pdc\| / ATR14 <= 0.75` (both sides) | `INTRADAY_GAP_MAX_ATR = 0.75` | Missing open, `pdc`, or `ATR14` |
| `STOP_ATR` | `0.15 <= \|entry - stop\| / ATR14 <= 0.60` (both sides) | `MIN = 0.15`, `MAX = 0.60` | Missing entry, stop, or `ATR14` |
| `ATR_ROOM` | `(target_1 - day_low) / ATR14 <= 1.20` (short: `day_high - target_1`) | `INTRADAY_ATR_ROOM_MAX_ATR = 1.20` | Missing target, day high/low, or `ATR14` |
| `CANDLE_QUALITY` | `(close - low) / (high - low) >= 1 - 0.30` (top 30% of bar) | `INTRADAY_CANDLE_QUALITY_CLOSE_PCT = 0.30` | Missing candle (`zero_range` returns `False`) |
| `BREAKOUT_VOLUME` | `candle.volume >= 1.5 * avg(prior 20 1m bars)` (min `15` bars) | `MULTIPLIER = 1.5`, `LOOKBACK = 20`, `MIN_BARS = 15` | Fewer than 15 prior bars or zero avg vol |
| `CONFIRM_5M` | Latest completed `5m` bar (aligned to `09:15`) closed `> ORH and > PDH` | `CONFIRM_5M_MAX_BREAKOUT_AGE_MINUTES = 9` | No completed 5m bar or missing OR/PD levels |
| `VWAP_SLOPE` | `ATP(t) > ATP(t - 5m)` | `INTRADAY_VWAP_SLOPE_MINUTES = 5` | Missing ATP 5 minutes earlier |
| `SPREAD` | `(ask - bid) / mid * 100 <= 0.05%` and quote age `<= 5.0s` | `MAX_PCT = 0.05`, `MAX_AGE = 5.0` | Missing/crossed/stale bid-ask |
| `EVENT_BLOCK` | Symbol not listed for today in `settings/event_blocklist.json` | `EVENT_BLOCKLIST_PATH` | File missing or malformed |

### 2.6 Atomic Caps, Deduplication, Charges & Candidate Logging

- **Atomic SQLite Insert (`insert_intraday_signal_if_allowed`):**
  - Unique `alert_key`: `YYYY-MM-DD:INTRADAY:SYMBOL` (at most **1 alert per symbol per day**; reject reason `duplicate_alert`).
  - `INTRADAY_MAX_SIGNALS_PER_DAY` (default `5`; reject reason `daily_signal_cap`).
  - `INTRADAY_MAX_SIGNALS_PER_SECTOR_DIRECTION` (default `2`; excludes `"UNKNOWN"` and `"(fallback)"` sectors; reject reason `sector_direction_cap`).
- **Sector Concentration Warning:** Non-blocking warning if `active_positions_in_sector >= MAX_POSITIONS_PER_SECTOR` (`2`).
- **Projected Economics (Zerodha MIS schedule, excludes slippage):**
  - `min_target`: tick-aligned break-even exit price meeting `INTRADAY_MIN_NET_PROFIT_INR` (`0`) after all charges.
  - `projected_net_profit_at_target`, `projected_charges_at_target`, `projected_net_loss_at_stop`, `projected_net_rr`.
- **Entry Validity & Alert Freshness:**
  - `valid_until = alert_ts + INTRADAY_ENTRY_VALID_MINUTES` (`10m`).
  - Outbound `alert_worker` and `send_signal` drop any intraday alert whose age exceeds `INTRADAY_MAX_ALERT_AGE_SECONDS` (`60s`).
- **Candidate Audit Log:** Every candidate reaching scoring (alerted or skipped) is persisted in `intraday_candidates` with all indicator features, calculated levels, and gate outcomes (analyzable via `tools/candidate_report.py`).

### 2.7 Top Opportunities Ranking (`/top` & 15m Digest)

Implemented in [`risk/ranking.py`](risk/ranking.py):
- Considers today's `INTRADAY` signals excluding statuses `IGNORED`, `GAP_INVALIDATED`, `INVALIDATED`, `CLOSED`, `EXPIRED`.
- Requires live price (fallback: alert `current_price`) strictly inside `(stop_loss, target_1)` (for bullish; mirrored for bearish) and chase `<= INTRADAY_MAX_CHASE_R` (`0.3R`) measured from `trigger_level_entry`.
- Returns top **3** candidates sorted descending by:
  1. `abs(score)`
  2. `gates_passed` (count of quality gates returning `True`)
  3. `rvol` (missing sorted as `-1.0`)
  4. Direction-aligned `RELATIVE_STRENGTH` (`+RS` for bullish, `-RS` for bearish; missing sorted as `-inf`)
- Displays historical target-hit rate and average net R per score bucket **only once `>= 100` delivered triggered intraday signals** exist in history.
- The scheduled `TOP_OPPORTUNITIES_DIGEST` tracks surfaced IDs in `top_opportunities_seen` and only posts when at least one new intraday signal arrived.

### 2.8 Intraday Post-Market Grading (`jobs/grading.py`)

- Retries ungraded delivered signals (`alert_sent_at IS NOT NULL`) across the last `INTRADAY_GRADING_RETRY_DAYS` (`5`) trading days. Undelivered signals are excluded from stats and counted as `not_sent`.
- **Start bar:** Includes the alert's own `1m` bar if `alert_sent_at.second <= 10`; otherwise begins at the next minute. Ends before `INTRADAY_SQUAREOFF_TIME` (`15:15 IST`).
- **Entry Validity:** Uses `metadata.valid_until` (never extended by delayed delivery; fallback `effective_start + 10m`).
- **Rules (`_evaluate_triggered_bars`):**
  - If stop trades before entry triggers (or bar opens at/past stop): `NOT_TRIGGERED` (`invalidated_before_entry`).
  - If entry never triggers before `valid_until`: `NOT_TRIGGERED` (`entry_expired`).
  - Entry fills at worse of `entry_price` or `bar.open`. If fill is already at/beyond target: `NOT_TRIGGERED` (`gapped_past_target`).
  - Same-bar SL + Target conflict: conservative **`STOP_LOSS_HIT`**.
  - Still open at `15:15 IST`: `EXPIRED` (exit at last `1m` close).
- **Net R & P&L:** Calculated using itemized Zerodha MIS charges (`risk/charges.py`) plus `INTRADAY_SLIPPAGE_BPS_PER_SIDE` (`5.0 bps` per side). Daily `15:50 IST` summary includes both same-day and rolling 30-day splits by score, 15m bucket, month, direction, and sector (with 95% bootstrap CI, profit factor, max drawdown in R, and `sample_too_small` flag when triggered `< 100`).

---

## 3. Swing Signal Recommendations

Implemented in [`scanners/swing.py`](scanners/swing.py) and triggered at `15:45 IST` (`SWING_EOD_SCAN`) and `09:25 IST` (`SWING_GAP_INVALIDATION`).

### 3.1 Eligibility & Data Requirements

- Scans active `NSE_EQ` instruments (excludes `NSE_INDEX`).
- Fetches ~`387` calendar days of daily history (`DEFAULT_DAILY_HISTORY_SESSIONS * 1.55`) and appends today's V3 intraday `days/1` candle if the EOD rollover hasn't published today's bar yet.
- **Strict completeness:**
  - Nifty 50 must have today's bar (otherwise the entire scan skips cleanly).
  - Stock must have `>= 200` daily bars (`MIN_SWING_DAILY_CANDLES = 200`) and today's bar.
  - Mapped sector index must exist, have `>= 21` bars, and have today's bar (otherwise the stock is skipped).
- Respects `mute_all` and `SWING` symbol mutes. *(Note: `PortfolioRiskManager.should_suppress_signal` suppresses only `INTRADAY` and `FNO` on daily loss lock, not `SWING`.)*

### 3.2 5-Factor Scoring Model (`-5` to `+5`, default threshold `±4`)

All lookbacks use completed daily bars up to and including today's session; `prev20_high`, `prev20_low`, and `avg_vol_20d` cover the **20 prior sessions** (`iloc[-21:-1]`, excluding today).

| # | Factor | Bullish (`+1`) | Bearish (`-1`) | Neutral (`0`) |
| :-: | :--- | :--- | :--- | :--- |
| 1 | **Primary Trend** | `close > EMA20 > EMA50 > SMA200` | `close < EMA20 < EMA50 < SMA200` | Mixed alignment |
| 2 | **Multi-Week Structure** *(max ±1)* | `close > prev20_high` (`20D_BREAKOUT`) **OR** `EMA20 > prev_EMA20 and low <= EMA20 and close > EMA20` (`EMA20_BOUNCE`) | `close < prev20_low` (`20D_BREAKDOWN`) **OR** `EMA20 < prev_EMA20 and high >= EMA20 and close < EMA20` (`EMA20_REJECTION`) | `NONE` |
| 3 | **Institutional Volume** | `volume / avg_vol_20d > 1.5` (strict `>`) aligned with bullish structure (or bullish trend if structure is `0`) | `volume / avg_vol_20d > 1.5` aligned with bearish structure (or bearish trend if structure is `0`) | `<= 1.5x` or neutral |
| 4 | **Momentum (`RSI14`, Wilder)** | `55.0 <= RSI14 <= 72.0` | `28.0 <= RSI14 <= 45.0` | Outside inclusive bands |
| 5 | **20-Day Relative Strength** | `stock_ret20 > nifty_ret20` **AND** `stock_ret20 > sector_ret20` | `stock_ret20 < nifty_ret20` **AND** `stock_ret20 < sector_ret20` | Beats only one or neither |

### 3.3 Asymmetric Short Eligibility

- **Bullish (`score >= +4`):** Eligible for all active equities as **`CNC`** delivery swing setups.
- **Bearish (`score <= -4`):** Emitted **only** for F&O-eligible stocks (an active, unexpired `FUT` contract exists in `NSE_FO`), **not** in today's NSE F&O ban list, and **only when today's ban list was verified (`fetched_ok == True`)**. Product is **`NRML`** stock futures (alert instructs manual lot sizing on Kite).

### 3.4 Entry Range, Stop-Loss, Targets & Advisory GTT OCO

`atr_multiplier` is bounded to `[1.5, SWING_MAX_ATR_MULTIPLIER (2.0)]` (default `1.5`). Tick rounding uses exact `Decimal` BOD `tick_size` (fallback `0.05`).

| Field | Bullish (`CNC`) | Bearish (`NRML` Futures) |
| :--- | :--- | :--- |
| `entry_price` (trigger) | `ceil_to_tick(today.high + tick)` | `floor_to_tick(today.low - tick)` |
| `stop_loss` | `floor_to_tick(entry_price - m * ATR14)` | `ceil_to_tick(entry_price + m * ATR14)` |
| `entry_range` | `[floor_to_tick(max(tick, entry - 0.15 * ATR14)), ceil_to_tick(entry + 0.15 * ATR14)]` | Same formula around `entry_price` |
| `target_1` (`1:2` R:R) | `entry + 2.0 * (entry - stop)` | `entry - 2.0 * (stop - entry)` |
| `target_2` (`1:3` R:R) | `entry + 3.0 * (entry - stop)` | `entry - 3.0 * (stop - entry)` |
| `suggested_qty` | `min(floor(2500 / risk), floor(100000 / entry))` | Computed for reference (`suggested_cnc_qty=None`; size in lots manually) |

- Includes advisory `gtt_oco` metadata (`trigger_price`, `stop_loss_trigger`, `target_trigger = target_1`, `target_2_reference = target_2`, `manual_execution_required=True`).
- Holding horizon: `2` to `SWING_MAX_HOLDING_SESSIONS` (`15`) sessions.
- Deduplication `alert_key`: `YYYY-MM-DD:SWING:SYMBOL:1d`.

### 3.5 Morning Gap Validation (`09:25 IST`)

`validate_morning_gap` runs at `09:25 IST` for all ungraded `SWING` signals using `opening_range["open"]` (fallback: latest live LTP). With `gap_pct = (open - entry_price) / entry_price * 100`:

- **Bullish:** `open < stop_loss` (`opened_below_stop_loss`) OR `gap_pct > MAX_SWING_GAP_PCT (2.0%)` (`gap_up_exceeded`) -> marked **`GAP_INVALIDATED`**.
- **Bearish:** `open > stop_loss` (`opened_above_stop_loss`) OR `gap_pct < -2.0%` (`gap_down_exceeded`) -> marked **`GAP_INVALIDATED`**.

### 3.6 Swing Grading (`15:50 IST`)

- Skips `GAP_INVALIDATED` and `INVALIDATED` signals.
- Evaluates up to `15` subsequent daily bars (`trading_day + 1` onward) requiring `entry_price` touch before checking `stop_loss` / `target_1`.
- Fills at worse of `entry_price` or `bar.open`; gapped past target -> `NOT_TRIGGERED` (`gapped_past_target`); same-bar SL + T1 -> conservative `STOP_LOSS_HIT`.
- Remains pending until resolved or `15` sessions elapse (`EXPIRED` if triggered, else `NOT_TRIGGERED`).

---

## 4. F&O Signal Recommendations

Implemented in [`scanners/fno.py`](scanners/fno.py) and wired in [`main.py`](main.py) and [`jobs/scheduler.py`](jobs/scheduler.py).

### 4.1 Dual Discovery Architecture (`09:20–15:00 IST`, no midday pause)

1. **Contract Warmup (`09:14 IST`, `FNO_CONTRACT_WARMUP`):** Seeds the day's option contract cache from active unexpired `CE`/`PE` rows in SQLite (zero REST calls), then calls `GET /v2/option/contract` at `PRIORITY_NORMAL` only for missing underlyings.
2. **Periodic Sweep (`START_FNO_POLLING`, default `300s`, valid range `180–300s`):** Cadence measured from cycle **start** (non-overlapping via `_fno_poll_lock`). Refreshes F&O context (active `NSE_INDEX` + `NSE_EQ`, nearest futures, daily baselines, prior futures OI), primes India VIX (`60s` cache), and sweeps option chains at `PRIORITY_NORMAL`.
3. **Event-Driven Priority Breakout Trigger (`_fno_candle_handler` -> `fno_priority_queue`):** On every completed `1m` candle during `09:20–15:00 IST`, checks (zero REST calls) whether:
   - The underlying has option contracts (not cached as empty).
   - Live spot is fresh (age `<= fno_poll_interval_seconds`) and breaks `spot > max(ORH, PDH)` (`BULLISH`) or `spot < min(ORL, PDL)` (`BEARISH`).
   - Live nearest-month futures OI is fresh and strictly greater than previous-day OI (`fut_oi > prev_oi`).
   - Per-underlying cooldown (`FNO_BREAKOUT_COOLDOWN_SECONDS = 180s`) and in-flight guard pass.
   - If triggered, `_fno_priority_worker` immediately evaluates the underlying via `GET /v2/option/chain` at **`PRIORITY_HIGH`**, preempting the background sweep inside `AsyncRateLimiter`.

### 4.2 Safety, Ban Isolation & Freshness Guards

- **Stock-only ban isolation:** If `fno_enabled == False` (today's `fo_secban.csv` was unverified) or the stock is in `banned_symbols`, stock F&O is blocked. **`NSE_INDEX` options are never blocked by stock bans or unverified ban lists.**
- **Suppression:** Blocked when `daily_loss_locked`, `mute_all`, or `FNO` symbol mute is active.
- **Stale-spot pre-filter:** Spot quote age must be `<= fno_poll_interval_seconds` (checked *before* making the option chain REST call).
- **Previous futures OI age:** Must be from within `_MAX_FUTURES_OI_AGE_DAYS = 7` calendar days.

### 4.3 Option-Chain Derived Metrics

For the nearest unexpired contract expiry of each underlying:

- **PCR:** `total_put_oi / total_call_oi` across all strikes (`NaN` / `None` when call OI `<= 0`).
- **OI Walls:** `max_call_oi_strike` (resistance), `max_put_oi_strike` (support), plus aggregate `call_oi_change` and `put_oi_change`.
- **ATM IV & IV Rank:** Average IV of option legs at the strike closest to `spot`, persisted daily to `option_iv_history` keyed by `(underlying_key, expiry_date, snapshot_date)`. `IV Rank = clamp((current_iv - min) / (max - min) * 100, 0, 100)` over up to `252` observations; returns `None` until `>= 20` valid samples exist.
- **India VIX:** Fetched via `GET /v3/market-quote/ltp` using the configured `India VIX` instrument key (`60s` TTL cache).
- **OI Writing Evidence:** `True` if explicitly supplied OR any strike within `±5%` of `spot` shows `oi - prev_oi > 0`.
- **Rollover %:** `next_month_oi / (front_month_oi + next_month_oi) * 100`.

### 4.4 Four-Regime Classifier & Strategy Mapping (First Match Wins)

| Priority | Regime | Trigger Conditions | Strategy | Target Option Delta Specs |
| :-: | :--- | :--- | :--- | :--- |
| 1 | `STRONG_DIRECTIONAL_BREAKOUT` | `india_vix` present, **not** high IV (`VIX <= 15` and `iv_rank` absent or `<= 70`), `fut_oi_change > 0`, `level_breakout == True`, PCR agrees (`BULLISH`: `PCR > 1.25`; `BEARISH`: `PCR < 0.75`) | `LONG_CALL` / `LONG_PUT` *(or `BULL_CALL_SPREAD` / `BEAR_PUT_SPREAD` when `use_debit_spread=True`)* | Primary BUY `0.60Δ` (`[0.55, 0.65]`); optional hedge SELL `0.25Δ` (`[0.15, 0.35]`) |
| 2 | `HIGH_IV` | (`india_vix > 15` **OR** `iv_rank > 70`) **AND** `oi_writing_evidence == True` | Direction = explicit or `PCR >= 1.0` -> `BULL_PUT_CREDIT_SPREAD`; else `BEAR_CALL_CREDIT_SPREAD` | Short SELL `0.275Δ` (`[0.20, 0.35]`) + Wing BUY `0.10Δ` (`[0.03, 0.18]`) |
| 3 | `RANGE_BOUND_EXPIRY_DECAY` | `expiry_date == trading_day` (actual contract expiry), `max_put_strike <= spot <= max_call_strike`, `0.95 <= PCR <= 1.05` | `IRON_CONDOR` | PE BUY `0.08Δ` (`[0.02, 0.15]`), PE SELL `0.20Δ` (`[0.12, 0.30]`), CE SELL `0.20Δ` (`[0.12, 0.30]`), CE BUY `0.08Δ` (`[0.02, 0.15]`) |
| 4 | `INSTITUTIONAL_HEDGING` | `multi_session_buildup == True`, `front_month_oi > 0`, `next_month_oi > 0`, `>= 3` prior monthly rollovers, `rollover_pct > mean(last 3)` | `fut_price_change >= 0` -> `PROTECTIVE_PUT_FUTURES`; else `PROTECTIVE_CALL_FUTURES` | FUT leg + protective option BUY `0.20Δ` (`[0.10, 0.35]`) |

*(See [Section 9](#9-implementation-notes--known-caveats) regarding Regime 4 and `use_debit_spread` in live `main.py` wiring.)*

### 4.5 Liquidity Filter, Leg Construction, Defined-Risk Verification & Sizing

1. **Hard Option Liquidity Filter (`validate_option_liquidity`):**
   - `ltp > 0`, `bid_price > 0`, `ask_price > 0`, `ask_price >= bid_price`
   - `(ask_price - bid_price) / ltp <= FNO_BID_ASK_SPREAD_LIMIT_PCT` (`0.015`, i.e., `1.5%`)
   - `volume >= FNO_MIN_OPTION_VOLUME` (`500`)
   - `option_greeks.delta` required and within `[-1.0, 1.0]`
2. **All-or-Nothing Single-Expiry Baskets:** Never falls back to partial/unhedged legs; all option legs must share one expiry. `BUY` legs are priced at `ask_price`; `SELL` legs are priced at `bid_price`.
3. **Strike Geometry Checks:**
   - `IRON_CONDOR`: `PUT_WING < PUT_SHORT < CALL_SHORT < CALL_WING`
   - `BULL_CALL_SPREAD`: `PRIMARY < HEDGE_SHORT`
   - `BEAR_PUT_SPREAD`: `PRIMARY > HEDGE_SHORT`
   - `BULL_PUT_CREDIT_SPREAD`: `WING_HEDGE < SHORT_CREDIT`
   - `BEAR_CALL_CREDIT_SPREAD`: `SHORT_CREDIT < WING_HEDGE`
4. **BUY-First Leg Sequencing:** All `BUY` hedge legs receive lower `execution_order` numbers than `SELL` legs so margin-reducing hedges are placed first on Kite.
5. **Defined-Risk Payoff Verification ([`risk/sizing.py`](risk/sizing.py)):**
   - Evaluates exact piecewise-linear expiration payoff across `{0.0, spot} ∪ all leg strikes`.
   - Rejects (`None`) any strategy with negative upside slope (unbounded loss), naked short calls/puts, or unhedged standalone futures.
6. **Lot Sizing:** `lots = floor(FNO_MAX_LOT_RISK_INR / max_loss_per_lot)` (default `₹2,000`). Skips if `lots <= 0`.
7. **Deduplication `alert_key`:** `YYYY-MM-DD:FNO:SYMBOL:EXPIRY:STRATEGY_NAME`.

### 4.6 F&O Grading

`SignalGrader.grade_fno_signals` grades **underlying directional thesis only** (`thesis_scope = "underlying_directional_only"`, `basket_profit_inferred = False`). Since `FNOScanner` emits `stop_loss=None, target_1=None` without `underlying_invalidation`/`underlying_target`, default F&O signals resolve to `EXPIRED` once `trading_date >= expiry_date` without fabricating option basket P&L.

---

## 5. Option Chain Architecture & Isolated Expiry-Day Module

Option chain data powers **two distinct subsystems**:

### 5.1 Shared Upstox V2 Option Chain Client (`upstox/options.py`)

- `get_option_contracts(client, underlying_key, expiry_date=None)` -> calls `GET /v2/option/contract` and validates `instrument_key`, `trading_symbol`, `expiry`, `strike_price`, `instrument_type` (`CE`/`PE`), and `lot_size`.
- `get_option_chain(client, underlying_key, expiry_date)` -> calls `GET /v2/option/chain` and flattens each strike row's `call_options` and `put_options` into normalized option leg dicts containing:
  - `market_data`: `ltp`, `volume`, `oi`, `prev_oi`, `bid_price`, `ask_price`, plus optional `bid_qty`, `ask_qty`, `close_price`.
  - `option_greeks`: `iv`, `delta`, `theta`, `gamma`, `vega`.
  - Optional top-level fields: `underlying_spot_price`, `pcr`.
- **Used by:**
  - `FNOScanner` (Section 4) for all eligible NSE stock and index option chains.
  - `ExpiryManager` (Section 5.2 below) for `NIFTY` (`NSE_FO`) and `SENSEX` (`BSE_FO`) on their actual expiry days.

### 5.2 Isolated Expiry-Day Options Module (`scanners/expiry/`)

A self-contained module designed specifically for **0-DTE index expiry trading** (`NIFTY` and `SENSEX`), completely isolated from Intraday, Swing, F&O, and `PortfolioRiskManager`:

- **Dedicated SQLite tables:** `expiry_recommendations`, `expiry_oi_snapshots`, `expiry_sessions`, `expiry_positions`, `expiry_position_legs` (never shares `signals_log`, `alert_key`, or `daily_loss_locked`).
- **Zero overhead on non-expiry days:** Disabled unless `EXPIRY_ALERTS_ENABLED=true` or `EXPIRY_SHADOW_MODE=true`. `EXPIRY_MAX_LOSS_PER_TRADE_INR` and `EXPIRY_MAX_LOSS_PER_DAY_INR` have **no built-in default** — both are required when `EXPIRY_ALERTS_ENABLED=true`. Detects expiring indices strictly from active DB contracts (`detect_expiring_indices_today`). On non-expiry days with no open expiry positions, it makes **zero API calls, zero subscriptions, and zero Telegram messages**.
- **BSE SENSEX isolation:** When enabled/shadow, premarket downloads `BSE.json.gz` and parses **only** `BSE_INDEX|SENSEX` and its unexpired `CE`/`PE` options.
- **Schedule (expiry days only):**
  - `09:30–14:45 IST`, every `15m` (`900s`, **including `11:30–13:30` midday**): runs the 7-check evaluation using a fresh option chain (`PRIORITY_HIGH`). Stops once any position is marked taken or `/expiry_stop` is invoked.
  - `09:15–15:30 IST`, every `120s` (plus immediate alerts on priority verdict changes): monitors open expiry positions, refreshing the option chain every `60s`. Sends a **single** reminder after `15:30 IST` if still open.
  - **Outcome logging:** Records spot move and executable-price net P&L (after Zerodha charges) at `+15m`, `+30m`, `+60m`, and `15:15 IST`.
- **Shadow mode (`EXPIRY_SHADOW_MODE=true`):** Runs all scans, logs recommendations and outcomes with `shadow_mode=True`, and sends **no** Telegram trade recommendations or monitoring updates.

#### 5.2.1 The 7 Deterministic Checks (`scanners/expiry/checks.py`)

**All 7 checks must pass** for `decision = "TRADE"`. If any single check fails, `decision = "NO_TRADE"` with zero legs emitted and the exact failed check reasons shown.

| # | Check | Pass Criteria | Key Notes |
| :-: | :--- | :--- | :--- |
| 1 | **Data** | `spot_age <= 30s`, `chain_age <= 30s`, `lot_size > 0`, ATM `CE` & `PE` present with `bid_price`, `ask_price`, `oi`, `delta` | Uses live WS spot quote (fallback: chain `underlying_spot_price`) |
| 2 | **Liquidity** | Both ATM `CE` & `PE`: `ask >= bid`, `(ask - bid) / mid <= 1.5%`, `volume >= 500`, `OI >= 10,000`, and (when present) `bid_qty`/`ask_qty >= 3 * lot_size` | Note denominator is **`mid`** (unlike `FNOScanner`, which uses `ltp`) |
| 3 | **Trend** | 5 directional votes: (1) spot vs day VWAP (or ATP / typical-price avg proxy), (2) spot vs `ORH`/`ORL`, (3) spot vs `PDH`/`PDL`, (4) `5m` HH/HL vs LH/LL structure, (5) `15m` structure. Needs **`>= 3` votes** and strict majority | Labels VWAP source explicitly (`day_vwap` / `atp_proxy` / `typical_price_avg_proxy`) |
| 4 | **OI** | Computes PCR (+ `15m`/`30m` deltas), call/put walls, near-ATM (`±2` strikes) OI changes, and max pain (**context only**). `oi_bias = BULLISH` if `ntm_put_oi_change > ntm_call_oi_change` and `PCR >= 0.95` (mirror `BEARISH` with `PCR <= 1.05`). Passes iff `oi_bias == trend_bias` | Max pain is never used as a directional trigger |
| 5 | **Volatility** | ATM straddle implied move (`CE mid + PE mid`) `> 0` and `India VIX` present | Explicitly tags India VIX as **`(Nifty-based proxy)`** for `SENSEX` |
| 6 | **Cost** | Computes breakeven spot after **all** Zerodha option charges (NSE `0.03553%` / BSE `0.0325%` txn, `0.15%` STT, `₹20/leg`, GST `18%`, IPFT on NSE only) + `0.5 * spread_cost`. Passes iff `move_needed < atm_straddle` | Ensures implied remaining move covers total friction |
| 7 | **Risk** | `net_rr >= 1.5` (`EXPIRY_MIN_NET_RR`), `max_loss_inr <= EXPIRY_MAX_LOSS_PER_TRADE_INR`, and `max_loss_inr - min(0, daily_realized_pnl) <= EXPIRY_MAX_LOSS_PER_DAY_INR` | Both caps required; never guessed |

#### 5.2.2 Defined-Risk Leg Builder & Basket Economics

- Filters `CE` (bullish) or `PE` (bearish) legs meeting the same expiry liquidity/volume/OI/book-depth rules. **Never builds naked short positions.**
- **Primary leg (`BUY`):** `|delta|` closest to `0.50`.
- **Optional short hedge (`SELL`):** Further OTM strike with `|delta|` closest to `0.25`. If present, produces `BULL_CALL_SPREAD` / `BEAR_PUT_SPREAD` (numbered with `BUY` hedge as Leg 1); otherwise `LONG_CALL` / `LONG_PUT`.
- **Lot sizing:** `min(floor(trade_cap / risk_per_lot), floor(remaining_day_budget / risk_per_lot))` where `risk_per_lot = max_loss_1lot + 1lot_round_trip_charges`.
- **Stop, Target & Minimum Target:**
  - **Single-leg (`LONG_CALL` / `LONG_PUT`):** Per-leg stop `ref - max(0.05, ref * 0.30)`, target `ref + stop_dist * (min_net_rr + 0.3)` (`1.8 * stop_dist` by default), tick-aligned break-even `min_target_price` after all option charges.
  - **Debit vertical spread:** **Basket-level only** (never per-leg!). Uses same-direction delta/gamma spot-move projections (`compute_spread_basket_economics`):
    - Target: projects both legs at `+75%` (or `-75%`) of ATM straddle implied move (fallback `1%` of spot), strictly capped at spread width `|sell_strike - buy_strike|`.
    - Stop: walks spot adversely in 40 steps until net spread value falls to `(1 - 0.30) * debit`.
    - Minimum target: smallest tick-aligned net spread value with net P&L `>= 0` after all charges on both legs.
- **Entry spot range:** `[spot * 0.999, spot * 1.001]` (`±0.1%`).
- **Valid until:** `created_at + EXPIRY_VALID_UNTIL_MINUTES` (`10m`).
- **Re-pricing on Mark Taken:** When the user fills actual prices/lots (format `1=112.5x2, 2=40x2`), `ExpiryManager.mark_taken` validates hedge coverage (rejects naked shorts or short lots > long lots), blocks a second open position on the same index, **recomputes basket economics strictly from actual fills**, stops further 15m recommendations for the day, and subscribes the leg keys + index key on the WebSocket.

#### 5.2.3 Live Monitoring Quote Selection & 7-Rule Verdict Engine (`scanners/expiry/verdict.py`)

For each open leg, the monitor prefers executable closing quotes (`bid` to `SELL` long legs, `ask` to `BUY BACK` short legs) and compares WebSocket timestamps (`book_updated_at`/`received_at`/`timestamp`) against the latest option-chain poll (`chain_fetched_at`), **always choosing whichever is newer** (fallback `ws_ltp`).

Verdicts evaluate strictly top-to-bottom (**first match wins**):

| Rule | Condition | Verdict | Immediate? |
| :-: | :--- | :--- | :-: |
| 1 | Any open leg missing price or quote age `> 30s` (`EXPIRY_MAX_DATA_AGE_SECONDS`), or `basket_net_pnl` unavailable | `DATA STALE: check Kite now` *(never returns WAIT)* | Yes |
| 2 | Trade max loss breached, daily max loss breached, basket stop hit (spreads), or leg stop hit (singles) | `EXIT NOW` *(short legs `BUY BACK` before long `SELL`)* | Yes |
| 3 | Current time `>= 15:10 IST` (`EXPIRY_FORCE_EXIT_TIME`) | `EXIT NOW` *(avoid option exercise STT)* | Yes |
| 4 | Basket net profit `>= target`, basket net value `>= target`, or leg target hit (singles) | `BOOK PROFIT` *(short legs before hedges)* | Yes |
| 5 | `basket_net_pnl >= 0` **AND** live `Trend` or `OI` bias flipped opposite to trade direction | `EXIT at minimum target or better` | No |
| 6 | Setup still valid (`Data`, `Liquidity`, `Trend`, `OI` aligned) **AND** spot inside `entry_range` **AND** holding `< planned_lots` **AND** no losing leg being added (never averages down) **AND** risk caps allow | `ADD` | No |
| 7 | Otherwise | `WAIT/HOLD` | No |

- **Trailing Stop:** Whenever data is fresh and `basket_net_pnl >= 50%` of target net profit, the stop is trailed up to `min_target` (basket-level for spreads, leg-level for singles).
- **Naked-short exit guard:** If the user logs `/expiry_exit` for a `BUY` hedge leg while corresponding short lots remain open, an **urgent warning** is sent immediately instructing to `BUY BACK` the short leg.

---

## 6. Portfolio Risk, Charges & Interactive Alert Flows

### 6.1 Portfolio Risk Manager (`risk/portfolio.py`)

Strictly advisory (never modifies broker orders):
- **Sector concentration:** `check_sector_concentration` emits a non-blocking warning when open positions in a sector `>= MAX_POSITIONS_PER_SECTOR` (`2`).
- **Live P&L & Trade Advisories (`evaluate_trade_actions`):**
  - Equity trades: `EXIT_NOW` when LTP hits `stop_loss`; `TRAIL_SL_TO_COST` when unrealized move reaches `+1R` (`|entry - stop|`).
  - F&O leg baskets: `EXIT_NOW` when `basket_pnl <= -FNO_MAX_LOT_RISK_INR`; `TRAIL_SL_TO_COST` when `basket_pnl >= +FNO_MAX_LOT_RISK_INR`.
- **Daily Drawdown Lockout (`DAILY_MAX_LOSS_INR = 3000`):** Locks `daily_controls.daily_loss_locked = 1` when `realized_pnl_today + open_unrealized_pnl <= -3000`. Suppresses new **`INTRADAY`** and **`FNO`** signals for the rest of the day (`SWING` and the isolated Expiry-Day module are separate).

### 6.2 Zerodha Charges Schedule (`risk/charges.py`)

Pure `Decimal` calculations using configurable `.env` rates (percent points):

| Charge Component | Equity Intraday (MIS) | Options (`NSE` / `BSE`) |
| :--- | :--- | :--- |
| Brokerage | `min(₹20, 0.03%)` per side | `₹20` flat per executed leg side |
| STT | `0.025%` on sell value | `0.15%` on sell value (or intrinsic on long exercise) |
| Exchange Transaction | `0.00307%` on turnover | NSE `0.03553%` / BSE `0.0325%` on turnover |
| SEBI Charges | `₹10 / crore` on turnover | `₹10 / crore` on turnover |
| IPFT | `₹0.01 / crore` on turnover | `₹0.01 / crore` (NSE only) |
| Stamp Duty | `0.003%` on buy value | `0.003%` on buy value |
| GST | `18%` on `brokerage + txn + SEBI + IPFT` | `18%` on `brokerage + txn + SEBI + IPFT` |

### 6.3 Telegram Commands & Callbacks (`alerts/telegram_bot.py`)

Restricted strictly to the configured `TELEGRAM_CHAT_ID`:

- **Core commands:** `/start`, `/status`, `/positions`, `/pnl`, `/watchlist`, `/top`, `/mute_all`, `/unmute_all`, `/close_trade <id> <price | key=exit;...>`
- **Expiry commands:** `/expiry_status`, `/expiry_stop`, `/expiry_add [NIFTY|SENSEX] <leg> <price> <lots>`, `/expiry_exit [NIFTY|SENSEX] <leg> <price>`
- **Signal inline buttons:**
  - `TAKE:<signal_id>` -> prompts for actual fills (`1234.50 50` for equity; `instrument_key=price:qty;...` for F&O), creates `active_trades`, subscribes F&O legs on WS, and recomputes break-even `min_target` for equity fills.
  - `MUTE:<signal_id>` -> marks signal `IGNORED` and mutes that symbol for today in that section.
  - `XLEG:<rec_id>:<leg_no>` / `XTAKE:<rec_id>` -> toggles expiry legs and logs fills (`1=112.5x2, 2=40x2`) with hedge validation.

---

## 7. Side-by-Side Comparison Matrix

| Dimension | Intraday | Swing | F&O Scanner | Expiry-Day Option Chain |
| :--- | :--- | :--- | :--- | :--- |
| **Module** | `scanners/intraday.py` + `intraday_gates.py` | `scanners/swing.py` | `scanners/fno.py` | `scanners/expiry/` |
| **Universe** | Active `NSE_EQ` (Nifty 50 + F&O stocks) | Active `NSE_EQ` (with `>= 200d` & sector) | Optionable `NSE_INDEX` + `NSE_EQ` | Expiring `NIFTY` (`NSE`) & `SENSEX` (`BSE`) |
| **Active Window (IST)** | `09:31–14:45` (midday `11:30–13:30` muted) | `15:45` EOD + `09:25` gap check | `09:20–15:00` (no midday pause) | `09:30–14:45` scan; `09:15–15:30` monitor (no midday pause) |
| **Timeframe / Trigger** | Closed `1m` candles | Daily (`1d`) candles | `300s` sweep + `1m` breakout priority queue | `15m` scan; `2m` / immediate monitor |
| **Core Logic** | 5-factor score (`±4/5`) + 5 mandatory gates + 12 quality gates | 5-factor score (`±4/5`); shorts F&O-only | 4 regimes (Breakout, High IV, Expiry Decay, Hedging) | 7 strict checks (ALL 7 must pass) |
| **Targets / Stops** | Rolling 15m SL; `T1 = 2R`, `T2 = None` | `1.5–2.0 * ATR14` SL; `T1 = 2R`, `T2 = 3R` | Defined-risk payoff verified at expiry | Single: 30% SL / `1.8×` tgt; Spread: delta/gamma basket |
| **Risk Cap (default)** | `₹1,000` / trade, `₹1,00,000` notional | `₹2,500` / trade, `₹1,00,000` notional | `₹2,000` max loss / lot | Explicit required env vars (no default) |
| **Ban Handling** | Blocks banned stocks (if verified) | Blocks bearish shorts if banned or unverified | Stock-only ban; never blocks indices | Index options only (unaffected by stock bans) |
| **Daily Loss Lock** | Shared (`DAILY_MAX_LOSS_INR = 3000`) | Not suppressed by lock | Shared (`DAILY_MAX_LOSS_INR = 3000`) | Isolated (`EXPIRY_MAX_LOSS_PER_DAY_INR`) |
| **Grading** | Post-alert `1m` bars to `15:15`, net of slippage + Zerodha MIS charges | Up to `15` daily bars post-scan | Underlying thesis only (expires on expiry day) | Outcomes logged at `15m`, `30m`, `60m`, `15:15` |
| **Product (Manual Kite)** | `MIS` | `CNC` (long) / `NRML` Fut (short) | `NRML` (`BUY`-first basket) | `NRML` (`BUY`-first; exit short first) |

---

## 8. Configuration Quick Reference

Defaults sourced from [`config.py`](config.py) and [`.env.example`](.env.example).

### 8.1 Per-Section On/Off Switches

All six flags are read at startup on frozen `Settings` (restart applies changes); shared-work gating is centralized as properties on `Settings` (`needs_premarket`, `needs_daily_baselines`, `needs_tod_rvol_baselines`, `needs_futures_oi`, `needs_all_option_contracts`, `needs_option_contracts`, `needs_bse_sensex`, `needs_fno_context`, `needs_fno_warmup`, `needs_india_vix`, `needs_ban_list`, `needs_full_nse_stream`, `needs_stream`, `needs_startup_backfill`, `needs_eval_pipeline`).

| Variable | Default | Effect when disabled (`false`) |
| :--- | :--- | :--- |
| `INTRADAY_ALERT_ACTIVE` | `true` | Skips intraday `1m` evaluation, `TOP_OPPORTUNITIES_DIGEST`, `1m` ToD RVOL baselines, and `intraday_breakouts` backfill. Open-trade advisories (`risk_manager.evaluate_trade_actions`) run in a separate handler in `[INTRADAY_START, INTRADAY_END]`. |
| `FNO_ALERT_ACTIVE` | `true` | Skips `_fno_candle_handler`, `fno_priority_queue`, and `_fno_priority_worker`. |
| `OPTION_CHAIN_ALERT_ACTIVE` | `true` | Skips `START_FNO_POLLING`, `_fno_polling_loop`, and `FNOScanner.poll_all`. |
| `SWING_ALERT_ACTIVE` | `true` | Skips `09:25` `SWING_GAP_INVALIDATION` and `15:45` `SWING_EOD_SCAN`. |
| `EXPIRY_ALERT_ACTIVE` | *(unset -> legacy)* | Overrides `EXPIRY_ALERTS_ENABLED` and `EXPIRY_SHADOW_MODE` (`false` = fully off; `true` with `EXPIRY_ALERTS_ENABLED=false` or `EXPIRY_SHADOW_MODE=true` = shadow mode). Skips BSE SENSEX BOD ingestion and expiry-only option contracts (without deactivating existing unexpired `BSE_FO` options). `EXPIRY_MAX_LOSS_*` is required only when live suggestions are sent. Open expiry positions remain monitored only (warning logged, no new scans). |
| `PREOPEN_ALERT_ACTIVE` | *(unset -> legacy)* | Overrides `PREOPEN_ALERTS_ENABLED` to enable/disable the `09:10 IST` `PreopenService` loop. |

| Variable | Default | Subsystem |
| :--- | :--- | :--- |
| `INTRADAY_SCORE_THRESHOLD` | `4` | Intraday (`-5` to `+5`) |
| `RVOL_THRESHOLD` | `1.5` | Intraday ToD RVOL & Swing daily RVOL |
| `VWAP_BUFFER_PCT` | `0.0015` | Intraday VWAP/ATP deviation (`0.15%`) |
| `INTRADAY_MIN_STOP_PCT` / `INTRADAY_MAX_CHASE_R` | `0.5` / `0.3` | Intraday stop width & chase cap |
| `INTRADAY_MAX_BREAKOUT_AGE_MINUTES` / `INTRADAY_ENTRY_VALID_MINUTES` | `5` / `10` | Intraday freshness & entry window |
| `INTRADAY_MAX_SIGNALS_PER_DAY` / `INTRADAY_MAX_SIGNALS_PER_SECTOR_DIRECTION` | `5` / `2` | Atomic intraday signal caps |
| `INTRADAY_RISK_INR` / `INTRADAY_MAX_POSITION_VALUE_INR` | `1000` / `100000` | Intraday sizing |
| `INTRADAY_GATE_*` (12 gates) | `shadow` | Intraday quality gate modes (`off`/`shadow`/`enforce`) |
| `INTRADAY_SLIPPAGE_BPS_PER_SIDE` / `INTRADAY_MIN_NET_PROFIT_INR` | `5.0` / `0` | Grading slippage & `min_target` profit floor |
| `SWING_SCORE_THRESHOLD` / `SWING_ATR_MULTIPLIER` / `SWING_MAX_ATR_MULTIPLIER` | `4` / `1.5` / `2.0` | Swing scoring & stop width |
| `SWING_ENTRY_ZONE_ATR_MULTIPLIER` / `MAX_SWING_GAP_PCT` / `SWING_MAX_HOLDING_SESSIONS` | `0.15` / `2.0` / `15` | Swing entry zone, gap rule & horizon |
| `SWING_RISK_INR` / `SWING_MAX_POSITION_VALUE_INR` | `2500` / `100000` | Swing sizing |
| `FNO_POLL_INTERVAL_SECONDS` / `FNO_BREAKOUT_COOLDOWN_SECONDS` | `300` / `180` | F&O sweep cadence & priority trigger cooldown |
| `FNO_BID_ASK_SPREAD_LIMIT_PCT` / `FNO_MIN_OPTION_VOLUME` | `0.015` / `500` | F&O hard liquidity filter |
| `FNO_PCR_BULLISH` / `FNO_PCR_BEARISH` | `1.25` / `0.75` | F&O directional breakout PCR thresholds |
| `FNO_HIGH_IV_VIX_THRESHOLD` / `FNO_IV_RANK_THRESHOLD` | `15.0` / `70.0` | F&O high-IV regime thresholds |
| `FNO_MAX_LOT_RISK_INR` | `2000` | F&O lot sizing & basket advisory threshold |
| `DAILY_MAX_LOSS_INR` / `MAX_POSITIONS_PER_SECTOR` | `3000` / `2` | Portfolio drawdown lock & concentration warning |
| `EXPIRY_ALERTS_ENABLED` / `EXPIRY_SHADOW_MODE` | `false` / `false` (`true` in `.env.example`) | Isolated expiry-day module toggles |
| `EXPIRY_MAX_LOSS_PER_TRADE_INR` / `EXPIRY_MAX_LOSS_PER_DAY_INR` | `None` *(required if enabled)* | Isolated expiry-day loss limits |
| `EXPIRY_SCAN_INTERVAL_SECONDS` / `EXPIRY_STATUS_INTERVAL_SECONDS` / `EXPIRY_CHAIN_REFRESH_SECONDS` | `900` / `120` / `60` | Expiry-day cadence |
| `EXPIRY_MAX_DATA_AGE_SECONDS` / `EXPIRY_SPREAD_LIMIT_PCT` | `30` / `0.015` | Expiry-day freshness & spread (`mid` denom) |
| `EXPIRY_MIN_OPTION_VOLUME` / `EXPIRY_MIN_OPTION_OI` / `EXPIRY_MIN_TOP_BOOK_LOTS` | `500` / `10000` / `3` | Expiry-day liquidity thresholds |
| `EXPIRY_MIN_NET_RR` / `EXPIRY_LEG_STOP_PCT` / `EXPIRY_VALID_UNTIL_MINUTES` | `1.5` / `0.30` / `10` | Expiry-day payoff, stop & validity |
| `EXPIRY_FORCE_EXIT_TIME` / `EXPIRY_OUTCOME_CUTOFF_TIME` | `15:10` / `15:15` | Expiry-day forced exit & outcome cutoff |

---

## 9. Implementation Notes & Known Caveats

The following details were observed directly in the current codebase and are useful when interpreting live behavior or extending the scanners:

1. **F&O Regime 4 & Debit Spreads in Live Wiring:** `FNOScanner` implements `INSTITUTIONAL_HEDGING` (Regime 4) and `BULL_CALL_SPREAD` / `BEAR_PUT_SPREAD` (`use_debit_spread=True` in Regime 1), but [`main.py`](main.py)'s `_fno_market_context` and `_fno_futures_state` currently supply only `spot`, `spot_timestamp`, `level_breakout`, `breakout_direction`, and near-month futures `ltp`/`previous_close`/`oi`/`previous_oi`. They do not populate `multi_session_buildup`, `front_month_oi`, `next_month_oi`, `preceding_rollovers`, or `use_debit_spread`. As a result, live scans only activate Regimes 1 (long call/put), 2 (credit spreads), and 3 (expiry-day iron condor).
2. **F&O `TAKE` Fill Parsing:** `parse_fno_fills` in [`alerts/telegram_bot.py`](alerts/telegram_bot.py) validates legs as `CE`/`PE` only (`OptionLeg`), so a futures leg from Regime 4 would not be accepted by the Telegram fill parser if Regime 4 were enabled live.
3. **F&O IV History Keying:** `option_iv_history` stores and queries IV per `(underlying_key, expiry_date)` (including the current day's snapshot written just before `get_iv_history`). Because `IV Rank` requires `>= 20` observations, short-lived weekly expiries rarely accumulate 20 snapshots for the same expiry date, so Regime 2 triggers primarily via `India VIX > 15` on those contracts.
4. **F&O vs. Expiry Spread Denominators:** `FNOScanner.validate_option_liquidity` divides `(ask - bid)` by **`ltp`**, whereas `ExpiryManager` divides `(ask - bid)` by **`mid = (bid + ask) / 2`**.
5. **Intraday Unverified Ban List:** When `fo_secban.csv` fails to verify (`fetched_ok == False`), `main.py` disables stock **F&O** signals (`fno_enabled=False`) and bearish **Swing** futures (`fno_eligible_symbols=frozenset()`), while `baseline["is_banned"]` is only set for Intraday when `fetched_ok == True`.
6. **Top Opportunities Docstring vs. Logic:** `format_top_opportunities` in [`alerts/formatter.py`](alerts/formatter.py) contains an older docstring stating "ranked by projected net profit", whereas the actual ranking in [`risk/ranking.py`](risk/ranking.py) (and the alert footer) sorts by `(|score|, gates_passed, rvol, direction-aligned relative_strength)`.
7. **Legacy `README.md` Differences:** `README.md` still refers to Intraday as a "15m 5-factor breakout scanner" in its directory tree and mentions `INTRADAY_CHARGES_BPS_ROUND_TRIP`; the live implementation evaluates **`1m` candles** (rolling 15m of `1m` bars for stop reference) and uses the itemized Zerodha charges schedule in [`risk/charges.py`](risk/charges.py).
8. **Expiry Position Monitoring Live Re-Evaluation:** Inside `ExpiryManager._build_position_status`, live re-evaluation passes `india_vix=None` because it only reads `Data`, `Liquidity`, `Trend`, and `OI` to determine `trend_or_oi_reversed` and `setup_still_valid`.
9. **CNC Swing Charges Notice:** When closing a `CNC` Swing trade via `/close_trade` (or computing `min_target` on `TAKE`), the bot uses the configured intraday MIS charges schedule and displays an explicit note to verify delivery charges on Kite.
10. **Expiry `mark_taken` Spread Confirmation Line:** In [`alerts/telegram_bot.py`](alerts/telegram_bot.py), `_handle_expiry_fill_submission` renders `MinTgt ₹0.00` when `leg.min_target_price` is `None` (which is true for multi-leg spreads where stops/targets are basket-level); subsequent `format_expiry_status` and `/expiry_add` outputs correctly display `basket-level`.
