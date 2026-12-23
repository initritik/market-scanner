# market-scanner

Automated Indian stock-market scanner built on Python `>=3.11`, Upstox market data (REST + WebSocket V3), SQLite (`aiosqlite` WAL), APScheduler 3.x, and Telegram (`python-telegram-bot` v20+).

> **Status:** Complete application implemented with 142 passing automated tests (`pytest -q`). Ready for Linux/EC2 deployment after configuring live credentials and verifying `systemd` on the host.

## Project Purpose

`market-scanner` continuously monitors a dynamically resolved NSE equity and F&O universe to identify Intraday, Swing, and F&O setups, applies deterministic position-sizing and portfolio risk checks, stores all state and history in SQLite, grades past signals automatically, and sends structured HTML alerts to Telegram.

### Runtime Design Constraints

- Python `>=3.11`
- SQLite (`aiosqlite`, WAL mode, serialized writes) is the only persistent database
- Standard-library `dataclasses` and `StrEnum` domain models (no Pydantic or SQLAlchemy)
- Deterministic local indicator implementations in `indicators/technicals.py` (`pandas-ta-classic` included for cross-checking)
- No Flask, FastAPI, Django, or web frontend
- No Docker, Redis, Celery, or PostgreSQL
- No browser automation or broker order-execution SDKs (`playwright`, `selenium`, `pyotp`, `kiteconnect`)

## Scanner Modules

1. **Intraday Scanner (`scanners/intraday.py`)**
   - Fixed `09:15–09:30 IST` opening range; evaluates closed `1m` candles within `09:31–14:45 IST` (midday pause `11:30–13:30 IST` muted; one alert per symbol per day).
   - 5-factor score (`-5` to `+5`, triggers at `>= +4` / `<= -4`): index & sector alignment (Nifty 500 CSV + overrides), mandatory `09:15–09:30` ORH/ORL + PDH/PDL breakout close, VWAP/ATP proxy deviation (`>= 0.15%`), time-of-day cumulative RVOL (`>= 1.5x` vs. last `10` sessions), and futures OI buildup.
   - `Decimal` tick-rounded entry/stop-loss (rolling 15m of `1m` bars), minimum stop distance (`INTRADAY_MIN_STOP_PCT`), chase guard (`INTRADAY_MAX_CHASE_R`), `target_1 = 2R`, `target_2 = None`, sized via `INTRADAY_RISK_INR` capped by `INTRADAY_MAX_POSITION_VALUE_INR`.
   - Suppressed on stale WebSocket feed, F&O ban, daily drawdown lockout, `mute_all`, or symbol mute.

2. **Swing Scanner (`scanners/swing.py`)**
   - Runs at `15:45 IST` on completed daily candles (requires `>= 200` daily sessions plus Nifty 50 and sector data).
   - 5-factor score (`+4/+5` bullish CNC shortlist; `-4/-5` bearish shortlist for F&O-eligible, non-banned stock futures only): primary trend (`EMA20`/`EMA50`/`SMA200`), 20-day structure/EMA20 bounce or rejection, institutional volume (`> 1.5x` 20-day avg), Wilder `RSI14` (`55–72` / `28–45`), and 20-day relative strength vs. both Nifty 50 and sector.
   - Configurable ATR stop-loss (`1.5–2.0 * ATR14`), `entry_range` (`±0.15 * ATR14`), `target_1 = 2R`, `target_2 = 3R`, sizing via `SWING_RISK_INR` capped by `SWING_MAX_POSITION_VALUE_INR`, advisory Kite GTT OCO levels.
   - Morning gap validation at `09:25 IST` marks adverse gaps (`> 2%`) or opens beyond stop-loss as `GAP_INVALIDATED`.

3. **F&O Scanner (`scanners/fno.py`)**
   - Polls eligible stock/index option chains every `3–5` minutes (default `300s`) during `09:20–15:00 IST`.
   - Four regimes: `STRONG_DIRECTIONAL_BREAKOUT`, `HIGH_IV` (India VIX `> 15` or IV Rank `> 70` with `>= 20` daily snapshots), `RANGE_BOUND_EXPIRY_DECAY` (actual contract expiry day `IRON_CONDOR`), and `INSTITUTIONAL_HEDGING` (requires `>= 3` preceding monthly rollovers).
   - Hard liquidity filter (`LTP/bid/ask > 0`, `ask >= bid`, `spread/LTP <= 0.015`, `volume >= 500`, Greeks required), stock-only NSE ban isolation (never blocks unrelated index options), defined-risk payoff verification, `FNO_MAX_LOT_RISK_INR` sizing, and `BUY`-first basket leg sequencing.

## Daily Schedule (`Asia/Kolkata`, Mon–Fri)

| Time (IST) | Job / Event | Responsibility |
| :--- | :--- | :--- |
| `08:30` | EventBridge EC2 Start | Starts EC2 instance (optional CloudFormation schedule) |
| `08:45` | `PREMARKET_INGESTION` | Checks token expiry, NSE holidays, BOD `NSE.json.gz`, Nifty 50 / Nifty 500 CSVs, daily & 1m time-of-day RVOL baselines, futures OI, option contracts, and direct NSE `fo_secban.csv` |
| `09:00` | `FNO_BAN_RETRY_0900` | Retries only today's F&O ban list if premarket left it unverified (sends one recovery notice on success) |
| `09:10` | `START_WEBSOCKET_STREAM` | Starts `MarketDataStreamerV3` (`full` mode) and heartbeat monitor (pre-open ticks excluded from bars/OR) |
| `09:10` | `FNO_BAN_RETRY_0910` | Second retry of today's F&O ban list if still unverified |
| `09:12` | `READINESS_CHECK` | Sends one Telegram readiness message (version, token days left, premarket status, ban list, baseline count, stream status, issues) |
| `09:20` | `START_FNO_POLLING` | Launches non-overlapping F&O polling loop (auto-stops at `15:00`) |
| `09:25` | `SWING_GAP_INVALIDATION` | Checks pending swing triggers against opening prices |
| `09:31–14:45` | `INTRADAY_SCANNER` | Event-driven on clock-closed `1m` candles via decoupled ingestion/eval/alert queues (`11:30–13:30` muted) |
| `15:05` | `MIS_SQUAREOFF_REMINDER` | Sends Telegram reminder for open Intraday MIS and F&O positions |
| `15:15` | Grading Cutoff | Intraday grading exits untriggered (`NOT_TRIGGERED`) or open (`EXPIRED`) signals at `15:15` net of slippage/charges |
| `15:30` | `STOP_MARKET_STREAM` | Stops F&O polling, disconnects WebSocket stream, and drains queues |
| `15:45` | `SWING_EOD_SCAN` | Evaluates daily candles for 2–15 session swing watchlist |
| `15:50` | `DAILY_SIGNAL_GRADING_AND_REPORT` | Grades Intraday/Swing/F&O outcomes and sends daily + 30-day score/15m split summary |
| `15:55` | `DAILY_DATABASE_BACKUP` | Creates a verified hot SQLite backup (`sqlite3.Connection.backup`), keeps `7` copies, warns if disk free space is low |
| `16:25` | `FINAL_DATABASE_CHECKPOINT` | Checkpoints SQLite WAL before shutdown |
| `16:30` | EventBridge EC2 Stop | Triggers OS `SIGTERM` for graceful shutdown |

All market jobs skip weekends and NSE trading holidays fetched from `GET /v2/market/holidays`, use deterministic `job_runs` keys to prevent duplicate completed runs, recover overdue jobs in dependency order on mid-day startup/restart (`jobs/recovery.py`), and send deduplicated Telegram failure/crash-restart alerts.

## Manual Zerodha Execution Boundary

`market-scanner` is strictly an **analysis, tracking, and alerting system**:

- It does **not** connect to Zerodha Kite for order placement, modification, cancellation, or GTT creation.
- Every trade entry, stop-loss, trailing adjustment, basket order, and exit is executed **manually** on Kite after reviewing the Telegram alert.
- Risk advisories (`TRAIL_SL_TO_COST` at `+1R`, `EXIT_NOW` on SL/max-loss breach, sector concentration warnings, and daily drawdown lockout) are notifications only.

## Upstox Data-Provider Architecture

- **Dynamic Instrument Resolution:** No instrument tokens are hardcoded. `settings/universe.json` configures the official Nifty 50 CSV (`https://nsearchives.nseindia.com/content/indices/ind_nifty50list.csv`), NSE F&O reports page (`https://www.nseindia.com/all-reports-derivatives`), sector index names, and stream limit (`max_stream_subscriptions: 2000` for `full` mode). All keys resolve at runtime from `https://assets.upstox.com/market-quote/instruments/exchange/NSE.json.gz`.
- **Sector Mapping:** `settings/sector_map.json` defines `industry_to_sector_index` and explicit `fno_symbol_overrides` (`default_sector_index: null`). Unmapped industries remain `"UNKNOWN"` with `sector_index_key: None`.
- **REST Client (`upstox/rest_client.py`):** Uses `httpx.AsyncClient` with the read-only Analytics Token (no OAuth login or token refresh), shared `AsyncRateLimiter` (`1.1s` default spacing), bounded retries on `429`/`5xx`/transport errors honoring `Retry-After`, immediate `UpstoxAuthenticationError` on `401`, and secret-safe logging.
- **WebSocket V3 (`upstox/stream_manager.py`):** Single `upstox_client.MarketDataStreamerV3` connection in `full` mode with SDK auto-reconnect disabled, thread-safe `asyncio.Queue` marshaling, exponential backoff (`2, 4, 8, 16, 32, 60s`), and a 1s heartbeat that sends one critical stale warning after `5s` during market hours.
- **Candle Aggregation (`data/aggregator.py`):** Bounded `deque` buffers (`120` 1m bars, `40` 15m bars per instrument), exchange-timestamp alignment (`09:15–09:30` opening range), `vtt`-delta volume with reset/duplicate/out-of-order handling, and no raw tick retention.

## Repository Structure

```text
market-scanner/
├── alerts/
│   ├── __init__.py
│   ├── formatter.py         # HTML-escaped Telegram formatters & 4096-char splitter
│   └── telegram_bot.py      # Async python-telegram-bot v20+ commands & callbacks
├── common/
│   ├── __init__.py
│   ├── clock.py             # IST timezone-aware clock & exchange timestamp parser
│   ├── errors.py            # Custom exception hierarchy
│   ├── logging_config.py    # WatchedFileHandler + secret redaction filter
│   ├── models.py            # StrEnum & frozen dataclass domain models
│   └── rate_limiter.py      # Concurrency-safe AsyncRateLimiter
├── data/
│   ├── __init__.py
│   ├── aggregator.py        # Memory-bounded 1m/15m OHLCV(+OI) CandleAggregator
│   └── universe.py          # Nifty 50 CSV refresh & target universe builder
├── deploy/
│   ├── ec2-scheduler.yaml   # CloudFormation EventBridge Scheduler (no Lambda)
│   ├── scanner.logrotate    # Daily 14-day WatchedFileHandler-compatible rotation
│   ├── scanner.service      # Hardened systemd unit (SIGTERM, memory limits)
│   └── setup_ec2.sh         # Idempotent Ubuntu 24.04 EC2 installer
├── indicators/
│   ├── __init__.py
│   └── technicals.py        # Deterministic SMA, EMA, Wilder RSI/ATR, RS, RVOL
├── jobs/
│   ├── __init__.py
│   ├── grading.py           # Post-market SignalGrader & 15:50 daily summary
│   ├── premarket.py         # 08:45 pre-market ingestion & NSE F&O ban list
│   └── scheduler.py         # APScheduler 3.x AsyncIOScheduler orchestration
├── risk/
│   ├── __init__.py
│   ├── portfolio.py         # Concentration warnings, live P&L, daily loss lock
│   └── sizing.py            # Equity/option sizing, targets, defined-risk payoff
├── scanners/
│   ├── __init__.py
│   ├── fno.py               # 4-regime F&O scanner with BUY-first leg sequencing
│   ├── intraday.py          # 15m 5-factor breakout scanner
│   └── swing.py             # EOD swing scanner + 09:25 morning gap validator
├── settings/
│   ├── sector_map.json      # Industry & non-Nifty-50 F&O symbol overrides
│   └── universe.json        # Dynamic universe, index names, URLs, stream limits
├── storage/
│   ├── __init__.py
│   ├── db.py                # Async SQLite WAL wrapper & user_version migrations
│   └── repositories.py      # Parameterized ScannerRepository CRUD/transactions
├── tests/                   # 142 unit, integration, safety, and memory tests
├── tools/
│   ├── __init__.py
│   └── check_memory.py      # Linux /proc memory inspector (no psutil)
├── upstox/
│   ├── __init__.py
│   ├── candles.py           # V3 historical daily & intraday candle client
│   ├── instruments.py       # NSE.json.gz downloader, parser, nearest futures
│   ├── options.py           # V2 option contract & option chain client
│   ├── rest_client.py       # Resilient httpx.AsyncClient wrapper
│   └── stream_manager.py    # MarketDataStreamerV3 manager & protobuf normalizer
├── .env.example
├── .gitignore
├── config.py                # Immutable Settings dataclass & dotenv loader
├── main.py                  # Single asyncio entry point & graceful shutdown
├── README.md
├── requirements.txt
└── requirements-dev.txt
```

## Local Setup (Windows PowerShell)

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

# 4. Run checks and full test suite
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

1. Create a bot with `@BotFather` and set `TELEGRAM_BOT_TOKEN`.
2. Set your numeric `TELEGRAM_CHAT_ID` (all commands and button callbacks are restricted strictly to this chat ID).
3. **Commands:** `/start`, `/status`, `/positions`, `/pnl`, `/watchlist`, `/mute_all`, `/close_trade`.
4. **Signal Inline Buttons:**
   - `[✅ Mark Taken on Kite]` (`TAKE:{signal_id}`) — prompts for actual fills (`1234.50 50` for equity; `instrument_key=price:qty;...` for F&O), creates `active_trades`, marks signal `TAKEN`, and subscribes F&O leg keys on the stream.
   - `[❌ Ignore / Mute Today]` (`MUTE:{signal_id}`) — marks signal `IGNORED` and suppresses that symbol/section for the current trading day.

### Key `.env` Variables

See [`.env.example`](.env.example) for the complete template. In production on EC2, also set `LOG_PATH=/var/log/market-scanner/scanner.log` (locally it defaults to `logs/scanner.log`). `DATABASE_PATH` defaults to `storage/scanner.db` relative to the project root.

| Variable | Default | Purpose |
| :--- | :--- | :--- |
| `INTRADAY_MAX_POSITION_VALUE_INR` | `100000` | Caps intraday position notional value |
| `INTRADAY_MIN_STOP_PCT` | `0.5` | Skips intraday signals with stops tighter than this % |
| `INTRADAY_MAX_CHASE_R` | `0.3` | Skips intraday signals already more than this R past entry |
| `INTRADAY_MAX_BREAKOUT_AGE_MINUTES` | `5` | Skips alerts when the day's first breakout close (OR + PDH/PDL) is older than this |
| `INTRADAY_GRADING_RETRY_DAYS` | `5` | Retries ungraded delivered intraday signals across this many recent trading days |
| `SECTOR_FALLBACK_TO_BENCHMARK` | `true` | Uses `Nifty 50 (fallback)` when no dedicated sector index exists for a stock |
| `INTRADAY_RVOL_LOOKBACK_SESSIONS` | `10` | Prior sessions averaged for time-of-day cumulative RVOL |
| `INTRADAY_STOP_LOOKBACK_MINUTES` | `15` | Completed `1m` bars used for intraday stop-loss reference |
| `INTRADAY_START` / `INTRADAY_END` | `09:31` / `14:45` | Active intraday alert window (IST) |
| `MIDDAY_START` / `MIDDAY_END` | `11:30` / `13:30` | Midday pause window (IST) |
| `INTRADAY_SQUAREOFF_TIME` | `15:15` | Grading exit cutoff for untriggered/open intraday signals |
| `INTRADAY_SLIPPAGE_BPS_PER_SIDE` | `5.0` | Adverse slippage estimate per side (bps) for net R / INR |
| `INTRADAY_CHARGES_BPS_ROUND_TRIP` | `10.0` | Estimated round-trip brokerage & statutory charges (bps) |
| `STREAM_START_TIME` | `09:10` | WebSocket connect time (pre-open ticks excluded from bars/OR) |
| `CANDLE_CLOSE_GRACE_SECONDS` | `2.0` | Clock-close grace after each minute/15m boundary |
| `INTRADAY_MAX_ALERT_AGE_SECONDS` | `60` | Drops intraday entry alerts older than this before sending |
| `TELEGRAM_SEND_RETRIES` / `TELEGRAM_RETRY_BASE_SECONDS` | `3` / `0.5` | Outbound Telegram retry attempts & exponential backoff base |
| `STREAM_QUEUE_SIZE` / `EVAL_QUEUE_SIZE` / `ALERT_QUEUE_SIZE` | `10000` / `10000` / `2000` | Bounded queue sizes separating ingestion, eval, and Telegram |
| `CRASH_ALERT_COOLDOWN_SECONDS` | `900` | Suppresses repeated crash-restart alerts during crash loops |
| `BACKUP_DIR` | `<db_dir>/backups` | Directory for daily hot SQLite backups |
| `BACKUP_RETENTION_COUNT` | `7` | Number of daily SQLite backup copies to keep |
| `MIN_FREE_DISK_MB` | `500` | Free disk threshold below which backup warns on Telegram |

### Utility Tools

- `tools/run_premarket.py` — Forces a premarket re-run for today even when `COMPLETED` (requires `--force` during market hours) and prints `tick_size` for `RELIANCE`, `ACUTAAS`, and `MANKIND`.
- `tools/replay.py` — Zero-lookahead replay of past trading days from Upstox `1m` history through the live `IntradayScanner` and `SignalGrader` into a separate DB (sends nothing, prints limitations).
- `tools/invalidate_wrong_price_signals.py` — Dry-run by default; `--apply` marks legacy wrong-tick-size signals `INVALIDATED` without altering `active_trades`.
- `tools/check_memory.py` — Inspects Linux `/proc` RSS/swap usage.

### Daily Checklist

- **08:45–09:12 IST (Pre-open):** Check the `09:12` Telegram `READINESS CHECK` for deployed `Version`, token days left (`> 7`), `Premarket Status: COMPLETED`, `F&O Ban List: OK`, non-zero `Daily Baselines`, and `Stream Connected: True`. Fix any listed issue before `09:30`.
- **09:31–14:45 IST (Market Hours):** Confirm any `TAKE` / `MUTE` actions promptly; verify all levels, quantities, and margins manually on Kite before placing orders.
- **15:05–15:15 IST (Square-off):** Close open Intraday MIS positions manually on Kite after the `15:05` reminder.
- **15:50–16:00 IST (Post-close):** Review the `15:50` daily + 30-day Telegram summary (triggered, win rate, avg R, total net R by score/time), confirm `15:55` backup had no low-disk warning, and check any job-failure or crash-restart alerts in logs.
- **Weekly:** Verify backups exist in `BACKUP_DIR` (`PRAGMA integrity_check`), check free disk space, and renew the Upstox token manually whenever `<= 7` days remain.

## Manual Kite Trading Instructions

- **Intraday (MIS):** Enter using the alerted trigger, stop-loss, `1:2` target, and `Kite MIS Quantity`. Close open MIS positions manually before market close (`15:05 IST` reminder).
- **Swing (CNC / GTT OCO):** Use `CNC Limit + GTT OCO` manually for bullish setups within the alerted entry range. Bearish setups apply to eligible F&O stock futures (`NRML`). Confirm `09:25 IST` gap validation before entering.
- **F&O Basket (NRML):** Always execute **BUY** hedge legs **first**, confirm fills, then place **SELL** legs. Verify margin requirements on Kite before submitting.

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

`deploy/setup_ec2.sh` validates Ubuntu 24.04, installs required OS packages, sets `Asia/Kolkata`, creates system user `marketbot`, syncs code to `/opt/market-scanner` while preserving `.env`, `.venv/`, `storage/scanner.db*`, and `storage/cache/`, configures a persistent 2 GB `/swapfile` in `/etc/fstab`, installs `deploy/scanner.service` and `deploy/scanner.logrotate`, and enables `scanner.service`.

### 2. CloudFormation EC2 Start/Stop Scheduler

`deploy/ec2-scheduler.yaml` creates two EventBridge Scheduler rules (`08:30 IST` start, `16:30 IST` stop, Mon–Fri, `FlexibleTimeWindow.Mode: OFF`) with no Lambda and a least-privilege IAM role scoped strictly to `ec2:StartInstances` and `ec2:StopInstances` on the supplied `InstanceId`:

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
