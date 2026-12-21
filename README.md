# market-scanner

Automated Indian stock-market scanner built on Python >=3.11, Upstox market data, SQLite persistence, APScheduler jobs, and Telegram alerts.

> **Status:** Foundational repository scaffold only. Scanner logic and trading signals are not yet implemented.

## Project Purpose

`market-scanner` continuously monitors a dynamically resolved NSE equity and F&O universe to identify technical and derivatives setups, apply deterministic position-sizing and daily risk checks, store state and history in SQLite, and dispatch structured notifications to Telegram.

### Runtime Design Constraints

- Python `>=3.11`
- SQLite (`aiosqlite`) is the only persistent database
- No Flask, FastAPI, Django, or web frontend
- No Docker
- No Redis, Celery, or PostgreSQL
- `pandas-ta-classic` is included as the maintained Pandas TA implementation; indicator calculations must also provide deterministic local implementations

## Scanner Modules

The `scanners/` package is organized around three scanner modules:

1. **Intraday Scanner** — Monitors liquid Nifty 50 equities and sector indices during market hours using `INTRADAY_RISK_INR` sizing limits.
2. **Swing Scanner** — Evaluates multi-day positional setups across the configured equity universe using `SWING_RISK_INR` sizing limits.
3. **F&O Scanner** — Polls eligible NSE stock futures (at `FNO_POLL_INTERVAL_SECONDS`) and tracks derivatives context against `FNO_MAX_LOT_RISK_INR` limits.

All three modules operate within the `DAILY_MAX_LOSS_INR` risk boundary configured in `.env`.

## Manual Zerodha Execution Boundary

`market-scanner` is strictly an **analysis and alerting system**:

- It does **not** connect to Zerodha Kite for order placement, position modification, or execution automation.
- It does **not** place, cancel, or manage live trades on any broker.
- Every trade decision, order entry, stop-loss placement, and exit is executed **manually** on Zerodha by the user after reviewing the Telegram alert.

## Upstox Data-Provider Architecture

Upstox serves as the sole market data provider (`upstox/`):

- **Dynamic Instrument Resolution:** No instrument tokens are hardcoded in configuration. Symbols and index names in `settings/universe.json` are resolved at runtime against the Upstox instrument master (`NSE_EQ`, `NSE_FO`, `NSE_INDEX`).
- **Universe Sources:**
  - Nifty 50 constituents are fetched dynamically from the official NSE CSV (`https://nsearchives.nseindia.com/content/indices/ind_nifty50list.csv`).
  - All eligible NSE stock futures are resolved dynamically from the Upstox instrument master (`NSE_FO`).
  - NSE F&O reports page reference: `https://www.nseindia.com/all-reports-derivatives`.
- **Rate-Limited REST Client:** Historical candles, quotes, and polling requests respect `UPSTOX_MIN_REQUEST_INTERVAL_SECONDS` (default `1.1s`).
- **WebSocket Streaming (v3):** Real-time subscriptions stay within configured limits in `settings/universe.json` (`max_stream_subscriptions`: `2000` for `full` mode; up to `5000` in `ltpc` mode, `3000` in `option_greeks` mode, and `50` in `full_d30` on Plus plans).
- **Sector Mapping:** `settings/sector_map.json` maps known NSE industries and explicit non-Nifty-50 F&O symbol overrides to Upstox `NSE_INDEX` sector names. Unknown industries remain unmapped (`null`).
- **Persistence & Alerting:** Market snapshots, scan state, and alert logs are stored locally in SQLite (`DATABASE_PATH`, defaulting to `storage/scanner.db`). Notifications are sent via `python-telegram-bot`.

## Repository Structure

```text
market-scanner/
├── alerts/                 # Telegram alert formatting and delivery
├── common/                 # Shared configuration, constants, and logging
├── data/                   # Universe loading, sector mapping, normalization
├── indicators/             # Deterministic local indicators & pandas-ta-classic
├── jobs/                   # APScheduler job definitions and orchestration
├── risk/                   # Position sizing and daily max-loss guardrails
├── scanners/               # Intraday, swing, and F&O scanner modules
├── settings/
│   ├── sector_map.json     # Industry & F&O symbol override sector mapping
│   └── universe.json       # Dynamic universe, indices, URLs, and stream limits
├── storage/                # SQLite database access and persistence helpers
├── tools/                  # CLI and operational maintenance utilities
├── upstox/                 # Upstox SDK wrapper, master loader, and feed client
├── .env.example            # Environment variable template (no real secrets)
├── .gitignore
├── README.md
├── requirements.txt        # Runtime dependencies
└── requirements-dev.txt    # Development and test dependencies
```

## Local Installation

1. Verify Python `>=3.11`:

   ```bash
   python --version
   ```

2. (Recommended) Create and activate a virtual environment:

   ```bash
   python -m venv .venv
   # Windows (PowerShell)
   .venv\Scripts\Activate.ps1
   # Linux / macOS
   source .venv/bin/activate
   ```

3. Install runtime and development dependencies:

   ```bash
   python -m pip install -r requirements.txt
   python -m pip install -r requirements-dev.txt
   python -m pip check
   ```

4. Copy `.env.example` to `.env` and fill in your credentials locally:

   ```bash
   cp .env.example .env
   ```

   Never commit `.env` or real tokens to version control.

## Production Deployment (AWS EC2 — Ubuntu 24.04 LTS)

Target environment: `ap-south-1` (Mumbai), `t4g.micro` (ARM64) or `t3.micro` (x86_64), **20 GB EBS `gp3`** volume (do **not** store `storage/scanner.db` on ephemeral instance-store storage). No Docker, Redis, PostgreSQL, or Celery.

### 1. Initial EC2 Setup

```bash
# SSH into your EC2 instance
ssh -i /path/to/your-key.pem ubuntu@<EC2_PUBLIC_IP_OR_DNS>

# Clone or upload the repository, create /opt/market-scanner/.env with real credentials
# and LOG_PATH=/var/log/market-scanner/scanner.log, then run the idempotent installer:
sudo bash deploy/setup_ec2.sh
```

The script validates Ubuntu 24.04, installs system packages, sets `Asia/Kolkata`, creates the `marketbot` system user, syncs code to `/opt/market-scanner` without overwriting existing `.env` or SQLite DB/WAL/SHM files, creates `/opt/market-scanner/.venv`, configures a persistent 2 GB `/swapfile` in `/etc/fstab`, installs `deploy/scanner.service` and `deploy/scanner.logrotate` (daily, 14-day retention, delayed compression, `create` rotation compatible with `WatchedFileHandler`), and enables `scanner.service`.

### 2. CloudFormation EC2 Start/Stop Scheduler

`deploy/ec2-scheduler.yaml` deploys two EventBridge Scheduler rules (no AWS Lambda, no static IAM credentials):

- **Start:** `cron(30 8 ? * MON-FRI *)` (`Asia/Kolkata`, 08:30 IST) — calls `ec2:StartInstances`
- **Stop:** `cron(30 16 ? * MON-FRI *)` (`Asia/Kolkata`, 16:30 IST) — calls `ec2:StopInstances`

Deploy in `ap-south-1`:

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

#### Least-Privilege IAM Permissions

The template creates an IAM role trusted strictly by `scheduler.amazonaws.com` allowing only:

- `ec2:StartInstances` on `arn:aws:ec2:${AWS::Region}:${AWS::AccountId}:instance/${InstanceId}`
- `ec2:StopInstances` on `arn:aws:ec2:${AWS::Region}:${AWS::AccountId}:instance/${InstanceId}`

### 3. Graceful Shutdown & SQLite Safety

When EventBridge stops the instance at 16:30 IST (after the 16:25 IST final WAL checkpoint), `systemd` sends `SIGTERM` to `main.py` (`TimeoutStopSec=90`). The application stops APScheduler, disconnects the WebSocket stream, notifies Telegram, stops Telegram polling, closes the Upstox REST client, checkpoints SQLite WAL, closes the SQLite connection, and flushes log handlers before exiting.

### 4. Operations, Status & Logs

```bash
# Check service status
sudo systemctl status scanner.service

# Inspect journald logs
sudo journalctl -u scanner.service -n 100 --no-pager
sudo journalctl -u scanner.service -f

# Inspect application file log
sudo tail -n 100 /var/log/market-scanner/scanner.log

# Dry-run logrotate configuration
sudo logrotate -d /etc/logrotate.d/market-scanner

# Manual restart (e.g., after updating code or renewing UPSTOX_ACCESS_TOKEN in .env)
sudo systemctl restart scanner.service
```
