# market-scanner

Automated Indian stock-market scanner built on Python `>=3.11`, Upstox market data (REST V2/V3 + WebSocket V3), SQLite (`aiosqlite`, WAL mode, `SCHEMA_VERSION = 9`), APScheduler 3.x, and Telegram (`python-telegram-bot` v20+).

> **Status:** Complete application with **335 automated tests** across **45 test modules** in `tests/`. Ready for Linux/EC2 deployment after configuring live credentials and verifying `systemd` on the host.
>
> For exact formulas, scoring tables, gate conditions, verdict priority rules, and edge-case implementation notes, see [`RECOMMENDATION_ENGINE.md`](RECOMMENDATION_ENGINE.md).

## Project Purpose

`market-scanner` continuously monitors a dynamically resolved NSE equity and F&O universe (plus optional expiring `NIFTY` / `SENSEX` index option chains) to surface **Intraday**, **Swing**, **F&O**, and **Expiry-Day** setups, evaluates deterministic quality gates and defined-risk payoff checks, sizes positions against configurable rupee budgets, estimates itemized Zerodha charges, stores all state and history in SQLite, grades past signals automatically, and sends structured HTML alerts to Telegram.

### Manual Zerodha Execution Boundary

`market-scanner` is strictly an **analysis, tracking, and alerting system**:

- It does **not** connect to Zerodha Kite for order placement, modification, cancellation, or GTT creation.
- Every trade entry, stop-loss, trailing adjustment, basket order, and exit is executed **manually** on Kite after reviewing the Telegram alert.
- Risk advisories (`TRAIL_SL_TO_COST` at `+1R`, `EXIT_NOW` on SL/max-loss breach, sector concentration warnings, daily drawdown lockout, and Expiry-Day verdicts) are notifications only.

### Runtime Design Constraints

- Python `>=3.11` on a single `asyncio` event loop in `Asia/Kolkata` (`IST`)
- SQLite (`aiosqlite`, WAL mode, serialized writes, 19 tables, `SCHEMA_VERSION = 9`) is the only persistent database
- Standard-library `dataclasses` and `StrEnum` domain models (no Pydantic or SQLAlchemy)
- Deterministic local indicator implementations in [`indicators/technicals.py`](indicators/technicals.py) (`pandas-ta-classic` included for cross-checking)
- No Flask, FastAPI, Django, or web frontend
- No Docker, Redis, Celery, or PostgreSQL
- No browser automation or broker order-execution SDKs (`playwright`, `selenium`, `pyotp`, `kiteconnect`)

## Architecture & Data Pipeline

```mermaid
flowchart LR
    subgraph Sources["External Market Data"]
        BOD["Upstox BOD (NSE.json.gz / optional BSE.json.gz)"]
        NSE["NSE CSVs (Nifty 50, Nifty 500, fo_secban.csv)"]
        WS["Upstox WebSocket V3 (full mode, max 2000 keys)"]
        REST["Upstox REST V2/V3 (Priority AsyncRateLimiter)"]
    end

    subgraph Core["Ingestion & State"]
        AGG["CandleAggregator (1m/15m bars, ORH/ORL, quote book)"]
        DB["SQLite WAL (19 tables, baselines, OI, IV, candidates)"]
    end

    subgraph Engines["Scanner Modules"]
        INTRA["IntradayScanner (1m + 12 quality gates)"]
        SWING["SwingScanner (15:45 EOD + 09:25 gap check)"]
        FNO["FNOScanner (300s sweep + 1m breakout priority)"]
        EXP["ExpiryManager (isolated NIFTY/SENSEX 7-check)"]
    end

    subgraph Out["Risk, Ranking & Delivery"]
        RANK["Top Opportunities (/top + 15m digest)"]
        RISK["PortfolioRiskManager (loss lock + advisories)"]
        TG["Telegram Bot (HTML alerts + inline actions)"]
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

### Runtime Queues, Priority Rate Limiting & Subscriptions

- **Decoupled queues ([`main.py`](main.py)):**
  - `stream_queue` (`STREAM_QUEUE_SIZE = 10000`): marshals WebSocket SDK thread callbacks into the event loop; control events (`open`/`close`/`error`) drain ahead of ticks.
  - `eval_queue` (`EVAL_QUEUE_SIZE = 10000`): carries clock-closed `1m` candles from ingestion to evaluation so DB/eval work never blocks ingestion.
  - `fno_priority_queue` (`FNO_PRIORITY_QUEUE_SIZE = 500`): fast-path queue for streamed `1m` breakout triggers with rising futures OI.
  - `alert_queue` (`ALERT_QUEUE_SIZE = 2000`): outbound Telegram delivery worker (drops intraday entry alerts older than `INTRADAY_MAX_ALERT_AGE_SECONDS = 60`).
- **REST priority rate limiter ([`common/rate_limiter.py`](common/rate_limiter.py)):** enforces `UPSTOX_MIN_REQUEST_INTERVAL_SECONDS` (`1.1s` default) across all callers with a priority heap (`PRIORITY_HIGH = 0` for F&O breakout triggers and Expiry-Day module; `PRIORITY_NORMAL = 1` for background sweeps and contract warmups).
- **WebSocket subscription priority (`full` mode, cap `2000` keys):** (1) open trade legs, (2) active `NSE_INDEX` keys (benchmark first), (3) Nifty 50 equities paired with nearest futures, (4) remaining F&O equities paired with nearest futures and orphan futures, (5) next-month futures for combined OI continuity. Full option chains are never subscribed on the WebSocket.

## Scanner Modules

### 1. Intraday Scanner ([`scanners/intraday.py`](scanners/intraday.py), [`scanners/intraday_gates.py`](scanners/intraday_gates.py))

- **Cadence & window:** Evaluates clock-closed `1m` candles for active `NSE_EQ` instruments inside `09:31–14:45 IST` (midday pause `11:30–13:30 IST` muted). Opening range (`ORH`/`ORL`/`today_open`) uses strictly `09:15–09:30 IST`.
- **First-breakout tracking (`intraday_breakouts`):** Persists the earliest `1m` close breaking `ORH + PDH` (bullish) or `ORL + PDL` (bearish) per `(trading_day, instrument_key, direction)` — including during the midday pause — so stale breakouts cannot re-appear as fresh at `13:30`.
- **5-factor score (`-5` to `+5`, triggers at `±4`):**
  1. Index & sector alignment (Nifty 50 + mapped sector index vs. `pdc`)
  2. Opening range + PDH/PDL breakout close (mandatory)
  3. VWAP/ATP proxy deviation (`>= 0.15%`)
  4. Futures OI buildup (combined near + next month OI when both have matching prior-day snapshots, else near-only; max `7` days old)
  5. Time-of-day cumulative RVOL (`>= 1.5x` vs. last `10` completed sessions; follows directional consensus only)
- **Levels & sizing:** Exact `Decimal` rounding against Upstox BOD rupee `tick_size` (fallback `0.05`). Stop-loss references the rolling `15` completed `1m` bars (`INTRADAY_STOP_LOOKBACK_MINUTES`). `target_1 = 2R`, `target_2 = None`. Sized via `INTRADAY_RISK_INR` (`₹1,000`) capped by `INTRADAY_MAX_POSITION_VALUE_INR` (`₹1,00,000`).
- **Core mandatory gates:** `SCORE_THRESHOLD`, `ORB_BREAKOUT`, `FRESH_BREAKOUT` (`<= 5m`, raised to `max(5, 9) = 9m` if `CONFIRM_5M` is enforced), `MIN_STOP_PCT` (`>= 0.5%`), `CHASE_LIMIT` (`<= 0.3R` from `trigger_level_entry`), and `suggested_qty > 0`.
- **12 configurable quality gates (`off` | `shadow` | `enforce`; all default to `shadow`):**
  `MARKET_TREND`, `RELATIVE_STRENGTH`, `DAILY_TREND`, `GAP`, `STOP_ATR`, `ATR_ROOM`, `CANDLE_QUALITY`, `BREAKOUT_VOLUME`, `CONFIRM_5M`, `VWAP_SLOPE`, `SPREAD`, and `EVENT_BLOCK` (reads [`settings/event_blocklist.json`](settings/event_blocklist.json)). In `shadow` mode, results are logged and displayed without blocking; in `enforce` mode, both `False` and missing-data (`None`) reject the signal.
- **Atomic caps & economics:** Atomic SQLite insert enforces `1` alert per symbol per day, `INTRADAY_MAX_SIGNALS_PER_DAY` (`5`), and `INTRADAY_MAX_SIGNALS_PER_SECTOR_DIRECTION` (`2`, excluding `UNKNOWN` and `(fallback)` sectors). Computes itemized Zerodha MIS charges, break-even `min_target` (honoring `INTRADAY_MIN_NET_PROFIT_INR`), `valid_until` (`10m`), and logs every scored candidate (alerted or skipped) to `intraday_candidates`.
- **Suppression:** Skipped on stale WebSocket feed (`> 5s` during market hours), F&O ban (when ban list verified), daily drawdown lockout, `mute_all`, or `INTRADAY` symbol mute. Alerts older than `60s` are dropped before sending.
- **Grading (`15:50 IST`):** Retries ungraded delivered signals across the last `INTRADAY_GRADING_RETRY_DAYS` (`5`) trading days over post-alert `1m` bars up to `15:15 IST`, applying conservative stop-first same-bar conflict resolution, `INTRADAY_SLIPPAGE_BPS_PER_SIDE` (`5.0 bps`), and itemized Zerodha MIS charges.

### 2. Swing Scanner ([`scanners/swing.py`](scanners/swing.py))

- **Cadence & completeness:** Runs at `15:45 IST` on completed daily candles (merges today's V3 `days/1` candle if needed). Requires `>= 200` daily sessions plus today's bar for both Nifty 50 and the mapped sector index.
- **5-factor score (`-5` to `+5`, triggers at `±4`):** primary trend (`EMA20`/`EMA50`/`SMA200`), 20-day breakout/breakdown or `EMA20` bounce/rejection, institutional volume (`> 1.5x` 20-day avg), Wilder `RSI14` (`55–72` / `28–45`), and 20-day relative strength vs. both Nifty 50 and sector.
- **Asymmetric eligibility:** Bullish (`+4/+5`) shortlists `CNC` equity delivery setups. Bearish (`-4/-5`) emits only for F&O-eligible stocks with verified, non-banned status (`NRML` stock futures; manual lot sizing on Kite).
- **Levels & lifecycle:** ATR stop-loss (`1.5–2.0 * ATR14`), `entry_range` (`±0.15 * ATR14`), `target_1 = 2R`, `target_2 = 3R`, sizing via `SWING_RISK_INR` (`₹2,500`) capped by `SWING_MAX_POSITION_VALUE_INR` (`₹1,00,000`), and advisory Kite GTT OCO metadata. Morning gap check at `09:25 IST` marks adverse gaps `> 2%` or opens beyond stop-loss as `GAP_INVALIDATED`. Graded over up to `15` subsequent daily sessions.

### 3. F&O Scanner ([`scanners/fno.py`](scanners/fno.py))

- **Dual discovery (`09:20–15:00 IST`, no midday pause):**
  - `09:14 IST` `FNO_CONTRACT_WARMUP` seeds the option contract cache from SQLite first, then REST (`PRIORITY_NORMAL`) only for missing underlyings.
  - Periodic non-overlapping sweep every `FNO_POLL_INTERVAL_SECONDS` (`300s`, measured from cycle start) with a `60s` cached India VIX quote.
  - Event-driven `1m` breakout trigger queues underlyings breaking `OR + PD` with rising futures OI (`FNO_BREAKOUT_COOLDOWN_SECONDS = 180s`) to `fno_priority_queue` for immediate `PRIORITY_HIGH` option-chain evaluation.
- **Four regimes (first match wins):** `STRONG_DIRECTIONAL_BREAKOUT`, `HIGH_IV` (India VIX `> 15` or IV Rank `> 70` with `>= 20` daily snapshots), `RANGE_BOUND_EXPIRY_DECAY` (actual contract expiry day `IRON_CONDOR`), and `INSTITUTIONAL_HEDGING` (requires `>= 3` preceding monthly rollovers). *See [Known Caveats](#known-caveats) for which regimes receive live context in `main.py`.*
- **Filters & payoff verification:** Hard option liquidity filter (`LTP/bid/ask > 0`, `ask >= bid`, `spread/LTP <= 1.5%`, `volume >= 500`, Greeks required), all-or-nothing single-expiry baskets, strike geometry checks, exact piecewise-linear defined-risk payoff verification (rejects naked shorts / unbounded losses), `FNO_MAX_LOT_RISK_INR` (`₹2,000`) lot sizing, and `BUY`-first leg sequencing.
- **Ban isolation & grading:** Stock-only NSE ban isolation (unverified ban list disables stock F&O only — never blocks `NSE_INDEX` options). Grading tracks underlying directional thesis only (never fabricates option basket P&L).

### 4. Isolated Expiry-Day Option Chain Module ([`scanners/expiry/`](scanners/expiry/))

- **Isolation & zero overhead:** Completely separated from Intraday, Swing, F&O, and `PortfolioRiskManager` (dedicated SQLite tables: `expiry_recommendations`, `expiry_oi_snapshots`, `expiry_sessions`, `expiry_positions`, `expiry_position_legs`). Disabled by default (`EXPIRY_ALERTS_ENABLED=false`, `EXPIRY_SHADOW_MODE=false`). When enabled/shadow, premarket also downloads `BSE.json.gz` strictly for `BSE_INDEX|SENSEX` and its unexpired `CE`/`PE` options. On non-expiry days with no open expiry positions, it makes zero API calls, zero subscriptions, and zero Telegram messages.
- **7 mandatory checks (ALL 7 must pass for `TRADE`):**
  1. `Data` (spot & chain age `<= 30s`, ATM CE/PE bid/ask/OI/delta, `lot_size > 0`)
  2. `Liquidity` (ATM CE/PE `spread/mid <= 1.5%`, `volume >= 500`, `OI >= 10,000`, top-of-book `>= 3 * lot_size` when present)
  3. `Trend` (`>= 3/5` directional votes across VWAP/ATP/typical-price proxy, OR, PDH/PDL, `5m` & `15m` structure)
  4. `OI` (near-ATM `±2` strikes OI change + PCR alignment; max pain shown as context only)
  5. `Volatility` (ATM straddle implied move `> 0`, India VIX present — labeled `(Nifty-based proxy)` for `SENSEX`)
  6. `Cost` (breakeven move after itemized NSE/BSE Zerodha charges + `0.5 * spread_cost` `< atm_straddle`)
  7. `Risk` (`net_rr >= 1.5`, within required `EXPIRY_MAX_LOSS_PER_TRADE_INR` and `EXPIRY_MAX_LOSS_PER_DAY_INR`)
- **Leg builder & economics:** Defined-risk `BUY` primary (`~0.50Δ`) plus optional `SELL` OTM hedge (`~0.25Δ`) producing `LONG_CALL`/`LONG_PUT` or `BULL_CALL_SPREAD`/`BEAR_PUT_SPREAD` (never naked shorts). Spread stops, targets, and break-even `min_target` are computed at the **basket level** via delta/gamma projection.
- **Live monitoring & verdict engine:** Scans every `15m` (`09:30–14:45 IST`, incl. midday) until a position is taken or `/expiry_stop` is run. Monitors open positions every `120s` (option chain refreshed every `60s`; selects whichever quote timestamp is newer between WebSocket and chain poll) using a 7-rule verdict engine: `DATA STALE` -> `EXIT NOW` (loss/stop breach or `>= 15:10 IST` force exit) -> `BOOK PROFIT` -> `EXIT at minimum target or better` -> `ADD` (never averages down) -> `WAIT/HOLD`. Trails stops at 50% of target net profit, warns immediately on naked-short exit risk, and logs outcome snapshots at `+15m`, `+30m`, `+60m`, and `15:15 IST`.
- **Shadow mode (`EXPIRY_SHADOW_MODE=true`):** Runs evaluations and logs recommendations/outcomes without sending Telegram trade suggestions or monitoring updates.

## Portfolio Risk, Ranking & Zerodha Charges

- **Portfolio Risk Manager ([`risk/portfolio.py`](risk/portfolio.py)):** Non-blocking sector concentration warning (`MAX_POSITIONS_PER_SECTOR = 2`), live trade advisories (`EXIT_NOW` on stop / `-FNO_MAX_LOT_RISK_INR`, `TRAIL_SL_TO_COST` at `+1R` / `+FNO_MAX_LOT_RISK_INR`), and `DAILY_MAX_LOSS_INR` (`₹3,000`) lockout suppressing new `INTRADAY` and `FNO` alerts for the rest of the day (`SWING` and Expiry-Day are separate).
- **Top Opportunities Ranking ([`risk/ranking.py`](risk/ranking.py)):** `/top` and the scheduled 15m `TOP_OPPORTUNITIES_DIGEST` (tracking surfaced IDs in `top_opportunities_seen`) surface up to `3` live intraday signals strictly inside `(stop_loss, target_1)` and within `0.3R` chase, sorted descending by `(|score|, gates_passed, rvol, direction-aligned relative_strength)`. Historical hit-rate and average net R per score bucket appear once `>= 100` delivered triggered intraday signals exist.
- **Zerodha Charges ([`risk/charges.py`](risk/charges.py)):** Pure `Decimal` schedule configurable via `CHARGES_*` env vars:

| Component | Equity Intraday (`MIS`) | Options (`NSE` / `BSE`) |
| :--- | :--- | :--- |
| Brokerage | `min(₹20, 0.03%)` per side | `₹20` flat per executed leg side |
| STT | `0.025%` on sell value | `0.15%` on sell value (or intrinsic on exercise) |
| Exchange Txn | `0.00307%` on turnover | NSE `0.03553%` / BSE `0.0325%` on turnover |
| SEBI / IPFT | `₹10/cr` / `₹0.01/cr` on turnover | `₹10/cr` / `₹0.01/cr` (IPFT on NSE only) |
| Stamp Duty | `0.003%` on buy value | `0.003%` on buy value |
| GST | `18%` on brokerage + txn + SEBI + IPFT | `18%` on brokerage + txn + SEBI + IPFT |

## Daily Schedule (`Asia/Kolkata`, Mon–Fri)

| Time (IST) | Job / Event | Responsibility |
| :--- | :--- | :--- |
| `08:30` | EventBridge EC2 Start | Starts EC2 instance (optional CloudFormation schedule) |
| `08:45` | `PREMARKET_INGESTION` | Checks token expiry, NSE holidays, BOD `NSE.json.gz` (+ optional `BSE.json.gz`), Nifty 50 / Nifty 500 CSVs, daily & `1m` ToD RVOL baselines, near+next futures OI, option contracts, and NSE `fo_secban.csv` |
| `09:00` | `FNO_BAN_RETRY_0900` | Retries today's F&O ban list if premarket left it unverified (sends one recovery notice on success) |
| `09:10` | `START_WEBSOCKET_STREAM` | Starts `MarketDataStreamerV3` (`full` mode), heartbeat monitor, and clock-close candle closer (pre-open ticks excluded from bars/OR) |
| `09:10` | `FNO_BAN_RETRY_0910` | Second retry of today's F&O ban list if still unverified |
| `09:12` | `READINESS_CHECK` | Sends one Telegram readiness summary (version, token days left, premarket status, ban list, baseline count, stream status, issues) |
| `09:14` | `FNO_CONTRACT_WARMUP` | Pre-populates F&O option contract cache (SQLite first, then REST for missing underlyings) |
| `09:20` | `START_FNO_POLLING` | Launches non-overlapping F&O option-chain sweep loop (auto-stops at `15:00`) |
| `09:25` | `SWING_GAP_INVALIDATION` | Checks pending swing triggers against opening prices |
| `09:30–14:45` | Expiry-Day Scans *(opt-in)* | Runs every `15m` (incl. midday) only when enabled/shadow and `NIFTY` or `SENSEX` expires today |
| `09:31–14:45` | Intraday Evaluation | Event-driven on clock-closed `1m` candles via decoupled queues (`11:30–13:30` muted) |
| `09:00–14:45` | `TOP_OPPORTUNITIES_DIGEST` | Runs every `15m` (effective `09:45–11:30` and `13:45–14:45`); sends ranked top-3 digest when new intraday signals exist |
| `09:20–15:00` | F&O Event Triggers | Queues breakout underlyings with rising futures OI to `fno_priority_queue` |
| `15:05` | `MIS_SQUAREOFF_REMINDER` | Sends Telegram reminder for open Intraday MIS and F&O positions |
| `15:10` | Expiry Force-Exit Rule | `ExpiryManager` verdict escalates to `EXIT NOW` to avoid exercise STT |
| `15:15` | Intraday & Expiry Cutoff | Intraday grading exit cutoff (`15:15` net of slippage/charges); Expiry-Day outcome snapshot |
| `15:30` | `STOP_MARKET_STREAM` | Stops F&O polling, disconnects WebSocket stream, drains queues |
| `15:45` | `SWING_EOD_SCAN` | Evaluates daily candles for 2–15 session swing watchlist |
| `15:50` | `DAILY_SIGNAL_GRADING_AND_REPORT` | Grades Intraday/Swing/F&O outcomes and sends daily + 30-day score/15m/direction/sector summary |
| `15:55` | `DAILY_DATABASE_BACKUP` | Creates a verified hot SQLite backup (`sqlite3.Connection.backup`), keeps `7` copies, warns if disk free `< 500 MB` |
| `16:25` | `FINAL_DATABASE_CHECKPOINT` | Passive SQLite WAL checkpoint before shutdown |
| `16:30` | EventBridge EC2 Stop | Triggers OS `SIGTERM` for graceful shutdown |

All market jobs skip weekends and NSE trading holidays fetched from `GET /v2/market/holidays`, use deterministic `job_runs` keys to prevent duplicate completed runs, recover overdue jobs in dependency order on mid-day startup/restart ([`jobs/recovery.py`](jobs/recovery.py)), and send deduplicated Telegram failure/crash-restart alerts.

## Upstox Data-Provider Architecture

- **Dynamic Instrument Resolution ([`upstox/instruments.py`](upstox/instruments.py), [`data/universe.py`](data/universe.py)):** No instrument tokens are hardcoded. Resolves runtime keys from `https://assets.upstox.com/market-quote/instruments/exchange/NSE.json.gz` (and optionally `BSE.json.gz` strictly for `SENSEX` when Expiry-Day alerts/shadow mode are enabled), converting BOD `tick_size` from paise to rupees once on parse.
- **Configuration JSONs (`settings/`):**
  - [`settings/universe.json`](settings/universe.json) — Nifty 50 CSV (`ind_nifty50list.csv`), Nifty 500 sector CSV (`ind_nifty500list.csv`), NSE F&O ban CSV/reports URLs, benchmark/sector index names & aliases, and `max_stream_subscriptions: 2000`.
  - [`settings/sector_map.json`](settings/sector_map.json) — `industry_to_sector_index` and explicit `fno_symbol_overrides` (`default_sector_index: null`; falls back to `Nifty 50 (fallback)` when `SECTOR_FALLBACK_TO_BENCHMARK=true`, else `"UNKNOWN"`).
  - [`settings/event_blocklist.json`](settings/event_blocklist.json) — manual per-date (`YYYY-MM-DD` IST) event blocklist for the `EVENT_BLOCK` quality gate (`{"events": {"YYYY-MM-DD": ["SYMBOL", ...]}}`). An explicit empty list (`"2026-12-29": []`) means the date was checked with no events to block (passes). A missing date key returns `None` (`N/A` in shadow mode) and logs one warning per trading day when `EVENT_BLOCK` is not `off`. **Warning:** in `enforce` mode, a missing date rejects every signal for that day.
- **REST Client ([`upstox/rest_client.py`](upstox/rest_client.py)):** `httpx.AsyncClient` with read-only Analytics Token (no OAuth login/refresh), shared priority `AsyncRateLimiter`, bounded retries on `429`/`5xx`/transport errors honoring `Retry-After`, immediate `UpstoxAuthenticationError` on `401`, and secret-safe logging.
- **Data Clients:** [`upstox/candles.py`](upstox/candles.py) (V3 historical daily, historical intraday `1m`, and current-day `1m`/`days/1` candles), [`upstox/options.py`](upstox/options.py) (V2 option contracts & flattened option chain with bid/ask/qty/OI/Greeks), [`upstox/quotes.py`](upstox/quotes.py) (V3 `/v3/market-quote/ltp`, up to 500 keys/request).
- **WebSocket V3 ([`upstox/stream_manager.py`](upstox/stream_manager.py)):** Single `upstox_client.MarketDataStreamerV3` connection in `full` mode with SDK auto-reconnect disabled, thread-safe `asyncio.Queue` marshaling, exponential backoff (`2, 4, 8, 16, 32, 60s`), and a 1s heartbeat emitting one critical stale alert after `5s` during market hours.
- **Candle Aggregation ([`data/aggregator.py`](data/aggregator.py)):** Bounded `deque` buffers (`120` `1m` bars, `40` `15m` bars per instrument; opt-in `full_session_1m` for expiring indices), causal full-day `session_range`, pre-open tick exclusion with `preopen_vtt` anchor, `vtt`-delta volume with reset/duplicate/out-of-order handling, top-of-book bid/ask/qty tracking, and clock-close boundary flushing (`CANDLE_CLOSE_GRACE_SECONDS = 2.0`).

## Repository Structure

```text
market-scanner/
├── alerts/
│   ├── __init__.py
│   ├── formatter.py              # HTML-escaped Telegram formatters & 4096-char splitter
│   └── telegram_bot.py           # Async python-telegram-bot v20+ commands & callbacks
├── common/
│   ├── __init__.py
│   ├── clock.py                  # IST timezone-aware clock & exchange timestamp parser
│   ├── errors.py                 # Custom exception hierarchy
│   ├── logging_config.py         # WatchedFileHandler + secret redaction filter
│   ├── models.py                 # StrEnum & frozen dataclass domain models
│   └── rate_limiter.py           # Priority-aware AsyncRateLimiter
├── data/
│   ├── __init__.py
│   ├── aggregator.py             # Memory-bounded 1m/15m OHLCV(+OI) CandleAggregator
│   └── universe.py               # Nifty 50 / 500 CSV refresh & target universe builder
├── deploy/
│   ├── ec2-scheduler.yaml        # CloudFormation EventBridge Scheduler (no Lambda)
│   ├── scanner.logrotate         # Daily 14-day WatchedFileHandler-compatible rotation
│   ├── scanner.service           # Hardened systemd unit (SIGTERM, memory limits)
│   └── setup_ec2.sh              # Idempotent Ubuntu 24.04 EC2 installer
├── indicators/
│   ├── __init__.py
│   └── technicals.py             # Deterministic SMA, EMA, Wilder RSI/ATR, RS, ToD RVOL
├── jobs/
│   ├── __init__.py
│   ├── grading.py                # Post-market SignalGrader, stats & 15:50 daily summary
│   ├── premarket.py              # 08:45 pre-market ingestion & NSE F&O ban list
│   ├── recovery.py               # Mid-day startup & crash recovery orchestration
│   └── scheduler.py              # APScheduler 3.x AsyncIOScheduler orchestration
├── risk/
│   ├── __init__.py
│   ├── charges.py                # Itemized Decimal Zerodha MIS & Options charges
│   ├── portfolio.py              # Concentration warnings, live P&L, daily loss lock
│   ├── ranking.py                # Top Opportunities scoring, filtering & ranking
│   └── sizing.py                 # Equity/option sizing, targets, defined-risk payoff
├── scanners/
│   ├── __init__.py
│   ├── expiry/                   # Isolated NIFTY/SENSEX expiry-day options module
│   │   ├── __init__.py
│   │   ├── checks.py             # 7 deterministic checks & spread/single leg builder
│   │   ├── formatter.py          # Expiry-day HTML Telegram formatters
│   │   ├── models.py             # Expiry domain dataclasses & enums
│   │   ├── parser.py             # Expiry leg fill text parser
│   │   ├── repository.py         # Dedicated expiry_* SQLite tables repository
│   │   ├── service.py            # ExpiryManager (15m scan, 120s monitor, outcomes)
│   │   └── verdict.py            # 7-rule live verdict & trailing-stop engine
│   ├── fno.py                    # 4-regime F&O scanner with BUY-first leg sequencing
│   ├── intraday.py               # 1m 5-factor breakout scanner & candidate logger
│   ├── intraday_gates.py         # 12 configurable quality gates (off/shadow/enforce)
│   └── swing.py                  # EOD swing scanner + 09:25 morning gap validator
├── settings/
│   ├── event_blocklist.json      # Manual per-date NSE symbol event blocklist
│   ├── sector_map.json           # Industry & non-Nifty-50 F&O symbol overrides
│   └── universe.json             # Dynamic universe, index names, URLs, stream limits
├── storage/
│   ├── __init__.py
│   ├── backup.py                 # Hot WAL-safe SQLite backup, pruning & disk check
│   ├── db.py                     # Async SQLite WAL wrapper (SCHEMA_VERSION = 9)
│   └── repositories.py           # Parameterized ScannerRepository CRUD/transactions
├── tests/                        # 45 test modules, 335 tests (unit/e2e/safety/replay)
├── tools/
│   ├── __init__.py
│   ├── candidate_report.py       # Grade logged intraday_candidates & compare gates
│   ├── check_memory.py           # Linux /proc RSS/swap inspector (no psutil)
│   ├── invalidate_wrong_price_signals.py  # Dry-run/apply paise-tick signal cleanup
│   ├── phase4_validation.py      # Walk-forward validation harness for quality gates
│   ├── replay.py                 # Zero-lookahead 1m historical replay tool
│   └── run_premarket.py          # Forced premarket re-run & tick_size inspector
├── upstox/
│   ├── __init__.py
│   ├── candles.py                # V3 historical daily, intraday & current-day candles
│   ├── instruments.py            # NSE.json.gz / BSE.json.gz downloader & parser
│   ├── options.py                # V2 option contract & option chain client
│   ├── quotes.py                 # V3 market quote LTP client
│   ├── rest_client.py            # Resilient httpx.AsyncClient wrapper
│   └── stream_manager.py         # MarketDataStreamerV3 manager & protobuf normalizer
├── .env.example
├── .gitignore
├── config.py                     # Immutable Settings dataclass & dotenv loader
├── main.py                       # Single asyncio entry point & graceful shutdown
├── README.md
├── RECOMMENDATION_ENGINE.md      # Deep technical reference for all 4 engines
├── requirements.txt
└── requirements-dev.txt
```

## Local Setup

### Windows PowerShell

```powershell
# 1. Verify Python >=3.11 and create virtual environment
python --version
python -m venv .venv
.venv\Scripts\Activate.ps1

# 2. Install runtime and development dependencies
python -m pip install -r requirements.txt
python -m pip install -r requirements-dev.txt
python -m pip check

# 3. Copy template and fill in credentials locally (never commit .env)
Copy-Item .env.example .env

# 4. Run syntax check and full test suite
python -m compileall -q -x "\\.venv" .
python -m pytest -q

# 5. Start the scanner
python main.py
```

On Linux/macOS, activate with `source .venv/bin/activate` and copy with `cp .env.example .env`.

## Upstox & Telegram Configuration

### Upstox Analytics Token

1. Generate a **read-only Analytics Token** from the Upstox developer portal (no order-placement scope required).
2. Set `UPSTOX_ACCESS_TOKEN` and ISO-8601 `UPSTOX_TOKEN_EXPIRES_AT` (e.g., `2027-01-15T03:30:00+05:30`) in `.env`.
3. Pre-market alerts when expiry is within 7 calendar days; once expired, market-data scanners disable automatically until renewed manually.

### Telegram Bot

Create a bot with `@BotFather`, set `TELEGRAM_BOT_TOKEN`, and set your numeric `TELEGRAM_CHAT_ID`. All commands and inline callbacks are restricted strictly to that chat ID.

**Commands:**
- Core: `/start`, `/status`, `/positions`, `/pnl`, `/watchlist`, `/top`, `/mute_all`, `/unmute_all`, `/close_trade <id> <price | key=exit;...>`
- Expiry-Day: `/expiry_status`, `/expiry_stop`, `/expiry_add [NIFTY|SENSEX] <leg> <price> <lots>`, `/expiry_exit [NIFTY|SENSEX] <leg> <price>`
- Conversation fallback: `/cancel`

**Inline Buttons:**
- `[Mark Taken on Kite]` (`TAKE:<signal_id>`) — prompts for actual fills (`1234.50 50` for equity; `instrument_key=price:qty;...` for F&O), creates `active_trades`, marks signal `TAKEN`, recomputes equity break-even `min_target` from actual fill, and subscribes F&O leg keys on the stream.
- `[Ignore / Mute Today]` (`MUTE:<signal_id>`) — marks signal `IGNORED` and mutes that symbol/section for the current trading day.
- Expiry legs (`XLEG:<rec_id>:<leg_no>`, `XTAKE:<rec_id>`) — toggles selected legs and records fills (`1=112.5x2, 2=40x2`) with hedge validation (rejects naked shorts or short lots > long lots) and basket-level re-pricing.

## Environment Variables Reference

See [`.env.example`](.env.example) for the complete starter template. All defaults below come from [`config.py`](config.py). On EC2, set `LOG_PATH=/var/log/market-scanner/scanner.log` (locally defaults to `logs/scanner.log`). `DATABASE_PATH` defaults to `storage/scanner.db` relative to the project root.

### Required, Storage & Backup

| Variable | Default | Purpose |
| :--- | :--- | :--- |
| `UPSTOX_ACCESS_TOKEN` | *(required)* | Read-only Upstox Analytics Token |
| `UPSTOX_TOKEN_EXPIRES_AT` | *(required)* | ISO-8601 expiry timestamp (converted to IST) |
| `TELEGRAM_BOT_TOKEN` | *(required)* | Telegram bot token from `@BotFather` |
| `TELEGRAM_CHAT_ID` | *(required)* | Authorized numeric Telegram chat ID |
| `DATABASE_PATH` | `storage/scanner.db` | SQLite database path |
| `BACKUP_DIR` | `<db_dir>/backups` | Directory for daily hot SQLite backups |
| `BACKUP_RETENTION_COUNT` | `7` | Number of daily backup copies to retain |
| `MIN_FREE_DISK_MB` | `500` | Low-disk warning threshold on backup |
| `LOG_LEVEL` / `LOG_PATH` | `INFO` / `logs/scanner.log` | Log verbosity and file destination |

### Per-Section On/Off Switches

Read at startup (restart to apply). Disabled sections skip their jobs, REST calls, background tasks, and queue work; shared work runs only when at least one active section (or open trade / open expiry position) needs it.

| Variable | Default | Controls |
| :--- | :--- | :--- |
| `INTRADAY_ALERT_ACTIVE` | `true` | Intraday `1m` scanner and `TOP_OPPORTUNITIES_DIGEST` (open-trade stop/trail advisories still run in the same window) |
| `FNO_ALERT_ACTIVE` | `true` | Event-driven F&O breakout path (`_fno_candle_handler`, priority queue, and worker) |
| `OPTION_CHAIN_ALERT_ACTIVE` | `true` | Periodic option-chain sweep (`_fno_polling_loop` / `FNOScanner.poll_all`) |
| `SWING_ALERT_ACTIVE` | `true` | `09:25` gap invalidation and `15:45` EOD swing scan |
| `EXPIRY_ALERT_ACTIVE` | *(unset -> legacy)* | Expiry-day option chain module. If set, wins (`false` = fully off even if legacy keys are `true`). If unset, falls back to `EXPIRY_ALERTS_ENABLED or EXPIRY_SHADOW_MODE`. When `true` and `EXPIRY_ALERTS_ENABLED=false` (or `EXPIRY_SHADOW_MODE=true`), runs in shadow mode; `EXPIRY_MAX_LOSS_*` is required only when live suggestions are sent. Existing open expiry positions stay monitored (with a warning, no new scans). |
| `PREOPEN_ALERT_ACTIVE` | *(unset -> legacy)* | `09:10 IST` pre-open scanner. If set, wins over `PREOPEN_ALERTS_ENABLED`; otherwise falls back to the legacy key. |

> Trades, history, square-off reminder (`15:05`), grading/daily summary (`15:50`), backup (`15:55`), checkpoint (`16:25`), `/positions`, `/close_trade`, readiness (`09:12`), and `/status` stay active regardless of section switches.

### Intraday Core & Grading

| Variable | Default | Purpose |
| :--- | :--- | :--- |
| `INTRADAY_SCORE_THRESHOLD` | `4` | Minimum `\|score\|` out of `5` |
| `RVOL_THRESHOLD` | `1.5` | Time-of-day cumulative RVOL threshold |
| `VWAP_BUFFER_PCT` | `0.0015` | Minimum VWAP/ATP deviation (`0.15%`) |
| `INTRADAY_RISK_INR` | `1000` | Risk budget per intraday trade (INR) |
| `INTRADAY_MAX_POSITION_VALUE_INR` | `100000` | Max intraday notional value (INR) |
| `INTRADAY_MIN_STOP_PCT` | `0.5` | Minimum stop distance (`%`) |
| `INTRADAY_MAX_CHASE_R` | `0.3` | Max chase past `trigger_level_entry` (R) |
| `INTRADAY_ENTRY_VALID_MINUTES` | `10` | Entry trigger validity window (minutes) |
| `INTRADAY_MAX_BREAKOUT_AGE_MINUTES` | `5` | Max age since day's first breakout close |
| `INTRADAY_MAX_SIGNALS_PER_DAY` | `5` | Atomic daily intraday signal cap |
| `INTRADAY_MAX_SIGNALS_BEFORE_MIDDAY` | `0` | Optional cap on alerts before `MIDDAY_START` (`0` = disabled; must be `<=` daily cap) |
| `INTRADAY_MAX_SIGNALS_PER_SECTOR_DIRECTION` | `2` | Atomic sector+direction cap (excludes `UNKNOWN`/`(fallback)`) |
| `INTRADAY_GRADING_RETRY_DAYS` | `5` | Retries ungraded delivered intraday signals over N trading days |
| `SECTOR_FALLBACK_TO_BENCHMARK` | `true` | Uses `Nifty 50 (fallback)` when no dedicated sector index exists |
| `INTRADAY_RVOL_LOOKBACK_SESSIONS` | `10` | Prior sessions averaged for ToD cumulative RVOL |
| `INTRADAY_STOP_LOOKBACK_MINUTES` | `15` | Completed `1m` bars used for stop-loss reference |
| `INTRADAY_INTERVAL_MINUTES` | `1` | Intraday bucket interval in minutes (`1..60`, anchored at `MARKET_OPEN`). `1` keeps per-`1m`-candle scanning; `>1` runs a clock-driven bucket sweep ranked by `(\|score\|, gates passed, rvol)` before caps |
| `INTRADAY_ALLOW_PRE_OR_SIGNALS` | `false` | When `true` and `INTRADAY_INTERVAL_MINUTES > 1`, buckets ending at or before `09:30` test `PDH`/`PDL` only without persisting `intraday_breakouts` (missing-data gates return `None` and reject in `enforce` mode) |
| `INTRADAY_MIDDAY_PAUSE_ENABLED` | `true` | Apply `MIDDAY_START`–`MIDDAY_END` mute to intraday alerts (breakouts are still recorded during the pause) |
| `INTRADAY_START` / `INTRADAY_END` | `09:31` / `14:45` | Active intraday alert window (IST) |
| `MIDDAY_START` / `MIDDAY_END` | `11:30` / `13:30` | Midday pause window (IST) |
| `INTRADAY_SQUAREOFF_TIME` | `15:15` | Grading exit cutoff for untriggered/open signals |
| `INTRADAY_SLIPPAGE_BPS_PER_SIDE` | `5.0` | Adverse slippage per side (bps) for net R / INR |
| `INTRADAY_MIN_NET_PROFIT_INR` | `0` | Target profit floor for break-even `min_target` (`0` = break-even) |

> **Example — 5-minute intraday buckets starting at 09:20 IST (with pre-OR PDH/PDL signals):**
> ```env
> INTRADAY_INTERVAL_MINUTES=5
> INTRADAY_START=09:20
> INTRADAY_ALLOW_PRE_OR_SIGNALS=true
> ```
> Buckets are anchored at `MARKET_OPEN` (`[09:15, 09:20)`, `[09:20, 09:25)`, `[09:25, 09:30)`, ...). When `INTRADAY_INTERVAL_MINUTES > 1`, the intraday log summary bucket and `TOP_OPPORTUNITIES_DIGEST` follow `N` (grading report buckets stay at `15m`), while open-trade advisories and the event-driven F&O handler stay per `1m`.

> **Deprecated:** `INTRADAY_CHARGES_BPS_ROUND_TRIP` is retained only for backwards compatibility in `config.py` and is unused by grading; it has been replaced by the itemized `CHARGES_*` variables below.

### Intraday 12 Quality Gates & Thresholds

Each `INTRADAY_GATE_*` accepts `off`, `shadow` (default), or `enforce`:

`INTRADAY_GATE_MARKET_TREND`, `INTRADAY_GATE_RELATIVE_STRENGTH`, `INTRADAY_GATE_DAILY_TREND`, `INTRADAY_GATE_GAP`, `INTRADAY_GATE_STOP_ATR`, `INTRADAY_GATE_ATR_ROOM`, `INTRADAY_GATE_CANDLE_QUALITY`, `INTRADAY_GATE_BREAKOUT_VOLUME`, `INTRADAY_GATE_CONFIRM_5M`, `INTRADAY_GATE_VWAP_SLOPE`, `INTRADAY_GATE_SPREAD`, `INTRADAY_GATE_EVENT_BLOCK`.

| Variable | Default | Purpose |
| :--- | :--- | :--- |
| `INTRADAY_MARKET_TREND_MIN_PCT` | `0.20` | Minimum Nifty % move vs. `pdc` |
| `INTRADAY_RS_MIN_PCT` | `0.50` | Minimum stock minus Nifty % from open |
| `INTRADAY_GAP_MAX_ATR` | `0.75` | Max `\|open - pdc\| / ATR14` |
| `INTRADAY_STOP_MIN_ATR` / `INTRADAY_STOP_MAX_ATR` | `0.15` / `0.60` | Allowed stop width in `ATR14` |
| `INTRADAY_ATR_ROOM_MAX_ATR` | `1.20` | Max `(target - day_low) / ATR14` (mirrored short) |
| `INTRADAY_CANDLE_QUALITY_CLOSE_PCT` | `0.30` | Close must lie in top/bottom 30% of breakout bar |
| `INTRADAY_BREAKOUT_VOL_MULTIPLIER` | `1.5` | Breakout bar volume vs. prior `1m` average |
| `INTRADAY_BREAKOUT_VOL_LOOKBACK` / `MIN_BARS` | `20` / `15` | Lookback window & minimum bars for volume check |
| `INTRADAY_CONFIRM_5M_MAX_BREAKOUT_AGE_MINUTES` | `9` | Max breakout age when `CONFIRM_5M` is enforced |
| `INTRADAY_VWAP_SLOPE_MINUTES` | `5` | Lookback for ATP slope check |
| `INTRADAY_SPREAD_MAX_PCT` / `MAX_AGE_SECONDS` | `0.05` / `5.0` | Max bid-ask spread (`%` of mid) & quote age |
| `EVENT_BLOCKLIST_PATH` | `settings/event_blocklist.json` | Manual per-date event blocklist JSON |

### Zerodha Charges Schedule (Percent Points)

| Variable | Default | Purpose |
| :--- | :--- | :--- |
| `CHARGES_EQUITY_BROKERAGE_PCT` / `CAP_INR` | `0.03` / `20` | Equity MIS brokerage rate and per-side cap |
| `CHARGES_EQUITY_STT_PCT` | `0.025` | Equity MIS STT on sell side |
| `CHARGES_EQUITY_TRANSACTION_PCT` | `0.00307` | NSE equity transaction charge |
| `CHARGES_SEBI_PER_CRORE_INR` / `CHARGES_IPFT_PER_CRORE_INR` | `10` / `0.01` | SEBI turnover fee & NSE IPFT |
| `CHARGES_STAMP_DUTY_PCT` / `CHARGES_GST_PCT` | `0.003` / `18` | Buy-side stamp duty & GST rate |
| `CHARGES_OPTION_BROKERAGE_INR` | `20` | Flat brokerage per option leg side |
| `CHARGES_OPTION_STT_PCT` | `0.15` | Options STT on sell / exercise |
| `CHARGES_OPTION_NSE_TRANSACTION_PCT` / `BSE_TRANSACTION_PCT` | `0.03553` / `0.0325` | NSE & BSE option transaction charges |

### Swing, F&O, Expiry-Day & Runtime

| Variable | Default | Purpose |
| :--- | :--- | :--- |
| `SWING_SCORE_THRESHOLD` / `SWING_RISK_INR` | `4` / `2500` | Swing score cutoff & risk budget (INR) |
| `SWING_MAX_POSITION_VALUE_INR` | `100000` | Max swing notional value (INR) |
| `SWING_ATR_MULTIPLIER` / `MAX_ATR_MULTIPLIER` | `1.5` / `2.0` | ATR14 stop-loss multiplier bounds |
| `SWING_ENTRY_ZONE_ATR_MULTIPLIER` / `MAX_SWING_GAP_PCT` | `0.15` / `2.0` | Entry zone width & morning gap invalidation % |
| `SWING_MAX_HOLDING_SESSIONS` | `15` | Swing grading horizon (sessions) |
| `FNO_MAX_LOT_RISK_INR` / `DAILY_MAX_LOSS_INR` | `2000` / `3000` | F&O lot risk budget & shared daily drawdown lock |
| `MAX_POSITIONS_PER_SECTOR` | `2` | Non-blocking sector concentration warning |
| `FNO_POLL_INTERVAL_SECONDS` / `BREAKOUT_COOLDOWN_SECONDS` | `300` / `180` | F&O sweep cadence & priority trigger cooldown |
| `FNO_VIX_CACHE_SECONDS` / `FNO_PRIORITY_QUEUE_SIZE` | `60` / `500` | India VIX TTL cache & breakout priority queue |
| `FNO_CONTRACT_WARMUP_TIME` | `09:14` | Daily F&O option contract warmup time (must be `< 09:20`) |
| `FNO_BID_ASK_SPREAD_LIMIT_PCT` / `MIN_OPTION_VOLUME` | `0.015` / `500` | F&O option liquidity filter (`spread/LTP`) |
| `FNO_PCR_BULLISH` / `BEARISH` | `1.25` / `0.75` | F&O directional breakout PCR thresholds |
| `FNO_HIGH_IV_VIX_THRESHOLD` / `IV_RANK_THRESHOLD` | `15.0` / `70.0` | F&O high-IV regime thresholds |
| `EXPIRY_ALERTS_ENABLED` / `EXPIRY_SHADOW_MODE` | `false` / `false` | Isolated Expiry-Day module live & shadow toggles |
| `EXPIRY_MAX_LOSS_PER_TRADE_INR` / `PER_DAY_INR` | `None` *(req. if enabled)* | Required when `EXPIRY_ALERTS_ENABLED=true` (`.env.example` provides `1000` / `1000` placeholder values) |
| `PREOPEN_ALERTS_ENABLED` | `false` | Isolated `09:10 IST` pre-open Top-8 scanner across all active regular `NSE_EQ` stocks (`storage/preopen.db`) |
| `PREOPEN_REQUIRE_CALIBRATION` | `true` | Requires Wilson 95% lower bound `>= PREOPEN_MIN_CONFIDENCE` (`N>=100` out-of-sample) before emitting picks; set `false` for manual uncalibrated review |
| `PREOPEN_MAX_ALERTS` / `MIN_CONFIDENCE` | `8` / `0.80` | Max setups in the `09:10 IST` digest and minimum directional accuracy lower bound |
| `PREOPEN_MIN_MEDIAN_TURNOVER_INR` / `MIN_PRICE_INR` | `50000000` / `50` | Liquidity (`₹5 Cr/day` 20D median turnover) and price floor for cash equities |
| `EXPIRY_SCAN_START` / `END` | `09:30` / `14:45` | Expiry-Day 15m evaluation window (IST) |
| `EXPIRY_FORCE_EXIT_TIME` / `OUTCOME_CUTOFF_TIME` | `15:10` / `15:15` | Forced `EXIT NOW` & outcome snapshot times |
| `EXPIRY_SCAN_INTERVAL_SECONDS` / `STATUS_INTERVAL_SECONDS` / `CHAIN_REFRESH_SECONDS` | `900` / `120` / `60` | Expiry-Day scan, monitor & chain refresh cadences |
| `EXPIRY_MAX_DATA_AGE_SECONDS` / `EXPIRY_SPREAD_LIMIT_PCT` | `30` / `0.015` | Expiry-Day quote freshness & `spread/mid` limit |
| `EXPIRY_MIN_OPTION_VOLUME` / `OI` / `TOP_BOOK_LOTS` | `500` / `10000` / `3` | Expiry-Day liquidity gates |
| `EXPIRY_MIN_NET_RR` / `EXPIRY_LEG_STOP_PCT` / `VALID_UNTIL_MINUTES` | `1.5` / `0.30` / `10` | Expiry-Day payoff floor, leg stop % & validity |
| `STREAM_START_TIME` / `FEED_STALE_SECONDS` | `09:10` / `5` | WebSocket connect time & stale threshold |
| `UPSTOX_MIN_REQUEST_INTERVAL_SECONDS` / `API_TIMEOUT_SECONDS` / `MAX_API_RETRIES` | `1.1` / `10` / `3` | REST rate spacing, timeout & retry count |
| `CANDLE_CLOSE_GRACE_SECONDS` / `INTRADAY_MAX_ALERT_AGE_SECONDS` | `2.0` / `60` | Clock-close grace & max outbound alert age |
| `TELEGRAM_SEND_RETRIES` / `RETRY_BASE_SECONDS` | `3` / `0.5` | Telegram outbound retries & backoff base |
| `STREAM_QUEUE_SIZE` / `EVAL_QUEUE_SIZE` / `ALERT_QUEUE_SIZE` | `10000` / `10000` / `2000` | Bounded runtime queue capacities |
| `CRASH_ALERT_COOLDOWN_SECONDS` | `900` | Deduplicates crash-restart alerts during loops |

## Utility & Validation Tools

All scripts live in [`tools/`](tools/) and can be run with `.venv\Scripts\python.exe` (Windows) or `.venv/bin/python` (Linux):

```powershell
# Force a premarket re-run (requires --force during live market hours) and inspect key tick sizes
.venv\Scripts\python.exe tools\run_premarket.py [--force] [--date YYYY-MM-DD]

# Zero-lookahead replay of past trading days from Upstox 1m history into a separate DB (sends nothing)
.venv\Scripts\python.exe tools\replay.py --from 2026-12-15 --to 2026-12-22 [--symbols RELIANCE,TCS] [--db storage\replay.db] [--source-db storage\scanner.db] [--alert-delay-seconds 3.0]

# Grade logged intraday_candidates using the live grading logic and compare passed vs. failed per gate
.venv\Scripts\python.exe tools\candidate_report.py [--db storage\scanner.db] [--from YYYY-MM-DD] [--to YYYY-MM-DD] [--alert-delay-seconds 3.0]

# Walk-forward validation harness for all 12 intraday quality gates using a resumable candle cache DB
.venv\Scripts\python.exe tools\phase4_validation.py --source-db storage\scanner.db --from 2026-10-01 --to 2026-12-22 [--cache-db storage\phase4_candles.db] [--symbols ...] [--interval 0.25] [--out-json ...] [--out-md ...]

# Dry-run detector for legacy paise-scaled tick_size signals (--apply marks INVALIDATED; never touches active_trades)
.venv\Scripts\python.exe tools\invalidate_wrong_price_signals.py [--db storage\scanner.db] [--apply]

# Inspect Linux /proc RSS, VMS, available memory & swap (no psutil)
python tools/check_memory.py [PID] [--budget-mb 350]
```

## Daily Checklist & Manual Kite Trading

### Daily Checklist

- **08:45–09:12 IST (Pre-open):** Check the `09:12` Telegram `READINESS CHECK` for deployed `Version`, token days left (`> 7`), `Premarket Status: COMPLETED`, `F&O Ban List: OK`, non-zero `Daily Baselines`, and `Stream Connected: True`. Fix any listed issue before `09:30`.
- **09:31–14:45 IST (Market Hours):** Confirm `TAKE` / `MUTE` / `XTAKE` actions promptly; verify all prices, quantities, lots, and margins manually on Kite before placing orders. Use `/top` for currently actionable intraday setups.
- **15:05–15:15 IST (Square-off):** Close open Intraday MIS positions manually on Kite after the `15:05` reminder. For expiring index positions, act on the `15:10` `EXIT NOW` verdict to avoid exercise STT.
- **15:50–16:00 IST (Post-close):** Review the `15:50` daily + 30-day Telegram summary (triggered, win rate, avg R, net R by score/15m/direction/sector), confirm `15:55` backup succeeded with no low-disk warning, and inspect any failure or crash-restart alerts.
- **Weekly:** Verify backups exist in `BACKUP_DIR` (`PRAGMA integrity_check`), check free disk space, update [`settings/event_blocklist.json`](settings/event_blocklist.json) as needed, and renew the Upstox token manually whenever `<= 7` days remain.

### Manual Kite Instructions

- **Intraday (`MIS`):** Enter using the alerted trigger, stop-loss, `1:2` target, and `Kite MIS Quantity`. Note break-even `min_target` after estimated MIS charges. Close manually before market close.
- **Swing (`CNC` / `NRML` Fut):** Bullish setups use `CNC Limit + GTT OCO` within the alerted entry range after confirming `09:25 IST` gap validation. Bearish setups apply only to eligible, non-banned stock futures (`NRML`).
- **F&O & Expiry Baskets (`NRML`):** **Enter** `BUY` hedge legs **first**, confirm fills, then submit `SELL` legs. **Exit** `SELL` short legs **first**, confirm fills, then close `BUY` hedge legs. Verify live margins and order prices on Kite before submitting.

## Production Deployment (AWS EC2 — Ubuntu 24.04 LTS)

Target: `ap-south-1` (Mumbai), `t4g.micro` (ARM64) or `t3.micro` (x86_64), **20 GB EBS `gp3`** (never store SQLite on ephemeral instance-store storage).

### 1. EC2 Setup

```bash
ssh -i /path/to/your-key.pem ubuntu@<EC2_PUBLIC_IP_OR_DNS>

# Create /opt/market-scanner/.env with real credentials and
# LOG_PATH=/var/log/market-scanner/scanner.log, then run:
sudo bash deploy/setup_ec2.sh
sudo systemd-analyze verify /etc/systemd/system/scanner.service
```

[`deploy/setup_ec2.sh`](deploy/setup_ec2.sh) validates Ubuntu 24.04 LTS, installs required OS packages, sets `Asia/Kolkata`, creates system user `marketbot`, syncs code to `/opt/market-scanner` while preserving `.env`, `.venv/`, `storage/scanner.db*`, `storage/replay.db*`, `storage/backups/`, `storage/.runtime_state.json`, and `storage/cache/`, records the deployed git short hash in `VERSION`, configures a persistent 2 GB `/swapfile` in `/etc/fstab`, enforces `0640` permissions on `.env` (`marketbot:marketbot`), installs [`deploy/scanner.service`](deploy/scanner.service) (`MemoryHigh=320M`, `MemoryMax=350M`, `TimeoutStopSec=90`, `ProtectSystem=strict`) and [`deploy/scanner.logrotate`](deploy/scanner.logrotate) (daily, 14-day compressed rotation), and enables/restarts `scanner.service`.

### 2. CloudFormation EC2 Start/Stop Scheduler

[`deploy/ec2-scheduler.yaml`](deploy/ec2-scheduler.yaml) provisions two EventBridge Scheduler rules (`08:30 IST` start, `16:30 IST` stop, Mon–Fri, `FlexibleTimeWindow.Mode: OFF`) with no Lambda and a least-privilege IAM role scoped strictly to `ec2:StartInstances` and `ec2:StopInstances` on the supplied `InstanceId`:

```bash
aws cloudformation deploy \
  --region ap-south-1 \
  --stack-name market-scanner-ec2-scheduler \
  --template-file deploy/ec2-scheduler.yaml \
  --capabilities CAPABILITY_IAM \
  --parameter-overrides \
    InstanceId=i-0123456789abcdef0 \
    ScheduleEnabled=ENABLED
```

### 3. Operations, Memory Monitoring & Backups

```bash
# Service control & logs
sudo systemctl status scanner.service
sudo systemctl restart scanner.service
sudo journalctl -u scanner.service -n 100 --no-pager
sudo journalctl -u scanner.service -f
sudo tail -n 100 /var/log/market-scanner/scanner.log
sudo logrotate -d /etc/logrotate.d/market-scanner

# Memory inspection via /proc (no psutil)
python tools/check_memory.py
python tools/check_memory.py "$(systemctl show -p MainPID --value scanner.service)"

# Hot WAL-safe SQLite backup & integrity check
sqlite3 /opt/market-scanner/storage/scanner.db ".backup '/opt/market-scanner/storage/backup-scanner.db'"
sqlite3 /opt/market-scanner/storage/backup-scanner.db "PRAGMA integrity_check;"
```

To restore: stop `scanner.service`, replace `/opt/market-scanner/storage/scanner.db` with the verified backup (remove old `-wal`/`-shm` files from the replaced DB only), restore `marketbot:marketbot` ownership, and restart `scanner.service`.

## Known Caveats

Key implementation notes documented in full in [`RECOMMENDATION_ENGINE.md`](RECOMMENDATION_ENGINE.md#9-implementation-notes--known-caveats):

- **Live F&O regime wiring:** `FNOScanner` implements all 4 regimes and debit spreads, but `main.py` currently supplies live context for Regimes 1 (long call/put), 2 (credit spreads), and 3 (expiry-day iron condor) only; `parse_fno_fills` also accepts `CE`/`PE` legs only.
- **Spread denominators differ:** `FNOScanner` checks `(ask - bid) / ltp <= 1.5%`, while `ExpiryManager` checks `(ask - bid) / mid <= 1.5%`.
- **Weekly expiry IV history:** `option_iv_history` is keyed per `(underlying_key, expiry_date)`, so short-lived weekly expiries rarely hit the `20`-snapshot `IV Rank` minimum and rely on `India VIX > 15`.
- **Unverified ban list:** When `fo_secban.csv` fails verification, stock F&O and bearish Swing futures are disabled automatically, while Intraday only sets `is_banned` when the ban list succeeded.
- **CNC Swing charges:** `/close_trade` and `TAKE` break-even estimates use the intraday MIS charge schedule with a notice to verify actual delivery charges on Kite.
