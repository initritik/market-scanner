#!/usr/bin/env bash
set -euo pipefail

APP_USER="marketbot"
APP_GROUP="marketbot"
APP_DIR="/opt/market-scanner"
LOG_DIR="/var/log/market-scanner"
SERVICE_DEST="/etc/systemd/system/scanner.service"
LOGROTATE_DEST="/etc/logrotate.d/market-scanner"
SWAP_FILE="/swapfile"
MIN_SWAP_BYTES=$((1800 * 1024 * 1024))

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"

if [[ "${EUID}" -ne 0 ]]; then
    echo "ERROR: Please run this script as root (e.g., sudo bash deploy/setup_ec2.sh)." >&2
    exit 1
fi

# 1. Validate Ubuntu 24.04 LTS
if [[ ! -r /etc/os-release ]]; then
    echo "ERROR: /etc/os-release not found; cannot verify Ubuntu 24.04 LTS." >&2
    exit 1
fi
# shellcheck source=/dev/null
source /etc/os-release
if [[ "${ID:-}" != "ubuntu" || "${VERSION_ID:-}" != "24.04" ]]; then
    echo "ERROR: Unsupported OS (${ID:-unknown} ${VERSION_ID:-unknown}). Ubuntu 24.04 LTS is required." >&2
    exit 1
fi

# 2. Install system packages (no Docker, Redis, PostgreSQL, or Celery)
export DEBIAN_FRONTEND=noninteractive
apt-get update -y
apt-get install -y \
    python3 \
    python3-venv \
    python3-dev \
    git \
    curl \
    rsync \
    logrotate \
    build-essential

# 3. Configure system timezone to Asia/Kolkata
timedatectl set-timezone Asia/Kolkata

# 4. Create dedicated system user (idempotent)
if ! getent group "${APP_GROUP}" >/dev/null 2>&1; then
    groupadd --system "${APP_GROUP}"
fi
if ! id -u "${APP_USER}" >/dev/null 2>&1; then
    useradd --system --gid "${APP_GROUP}" --no-create-home --shell /usr/sbin/nologin "${APP_USER}"
fi

# 5. Prepare application, persistent storage, and log directories
install -d -m 0750 -o "${APP_USER}" -g "${APP_GROUP}" "${APP_DIR}"
install -d -m 0750 -o "${APP_USER}" -g "${APP_GROUP}" "${APP_DIR}/storage"
install -d -m 0750 -o "${APP_USER}" -g "${APP_GROUP}" "${APP_DIR}/storage/cache"
install -d -m 0750 -o "${APP_USER}" -g "${APP_GROUP}" "${APP_DIR}/logs"
install -d -m 0750 -o "${APP_USER}" -g "${APP_GROUP}" "${LOG_DIR}"

# 6-7. Sync repository files while preserving production .env, venv, and SQLite DB/WAL/SHM
if [[ "${REPO_ROOT}" != "${APP_DIR}" ]]; then
    rsync -a --delete \
        --exclude '.git/' \
        --exclude '.venv/' \
        --exclude '.env' \
        --exclude '__pycache__/' \
        --exclude '.pytest_cache/' \
        --exclude 'logs/' \
        --exclude 'storage/scanner.db' \
        --exclude 'storage/scanner.db-wal' \
        --exclude 'storage/scanner.db-shm' \
        --exclude 'storage/backups/' \
        --exclude 'storage/.runtime_state.json' \
        --exclude 'storage/replay.db' \
        --exclude 'storage/replay.db-wal' \
        --exclude 'storage/replay.db-shm' \
        --exclude 'storage/cache/' \
        "${REPO_ROOT}/" "${APP_DIR}/"
fi

# Record deployed git commit in VERSION for readiness check and /status
DEPLOY_VERSION="$(git -C "${REPO_ROOT}" rev-parse --short HEAD 2>/dev/null || echo unknown)"
printf '%s\n' "${DEPLOY_VERSION}" > "${APP_DIR}/VERSION"

chown -R "${APP_USER}:${APP_GROUP}" "${APP_DIR}"
chown -R "${APP_USER}:${APP_GROUP}" "${LOG_DIR}"

# 8-9. Ensure 2 GB swap exists and persists in /etc/fstab before pip install (idempotent)
current_swap_bytes="$(awk '/SwapTotal/ {print $2 * 1024}' /proc/meminfo)"
if [[ "${current_swap_bytes}" -lt "${MIN_SWAP_BYTES}" ]]; then
    if [[ ! -f "${SWAP_FILE}" ]]; then
        if ! fallocate -l 2G "${SWAP_FILE}" 2>/dev/null; then
            dd if=/dev/zero of="${SWAP_FILE}" bs=1M count=2048 status=none
        fi
        chmod 0600 "${SWAP_FILE}"
        mkswap "${SWAP_FILE}"
    fi
    if ! swapon --show=NAME --noheadings | grep -Fxq "${SWAP_FILE}"; then
        swapon "${SWAP_FILE}"
    fi
fi

if [[ -f "${SWAP_FILE}" ]] && ! grep -Eq '^/swapfile[[:space:]]+' /etc/fstab; then
    echo '/swapfile none swap sw 0 0' >> /etc/fstab
fi

# 10-11. Create Python virtual environment and install runtime dependencies
if [[ ! -x "${APP_DIR}/.venv/bin/python" ]]; then
    sudo -u "${APP_USER}" python3 -m venv "${APP_DIR}/.venv"
fi
sudo -u "${APP_USER}" "${APP_DIR}/.venv/bin/python" -m pip install --upgrade pip
sudo -u "${APP_USER}" "${APP_DIR}/.venv/bin/python" -m pip install -r "${APP_DIR}/requirements.txt"

# 12-13. Validate .env exists (never generate dummy API tokens or overwrite existing .env)
if [[ ! -f "${APP_DIR}/.env" ]]; then
    echo "ERROR: ${APP_DIR}/.env does not exist." >&2
    echo "Copy ${APP_DIR}/.env.example to ${APP_DIR}/.env, populate real credentials," >&2
    echo "set LOG_PATH=${LOG_DIR}/scanner.log, chmod 600 it (owner ${APP_USER}:${APP_GROUP}), and re-run." >&2
    exit 1
fi
chown "${APP_USER}:${APP_GROUP}" "${APP_DIR}/.env"
chmod 0640 "${APP_DIR}/.env"

# 15-16. Install systemd unit and logrotate configuration
install -m 0644 -o root -g root "${APP_DIR}/deploy/scanner.service" "${SERVICE_DEST}"
install -m 0644 -o root -g root "${APP_DIR}/deploy/scanner.logrotate" "${LOGROTATE_DEST}"

# 17-18. Reload systemd, enable, and restart scanner.service after .env checks
systemctl daemon-reload
systemctl enable scanner.service
systemctl restart scanner.service

# 19. Print safe inspection commands
cat <<'EOF'

Setup complete. market-scanner is installed, enabled on boot, and restarted.

Safe inspection and control commands:
  sudo systemctl start scanner.service
  sudo systemctl status scanner.service
  sudo systemctl restart scanner.service
  sudo journalctl -u scanner.service -n 100 --no-pager
  sudo journalctl -u scanner.service -f
  sudo tail -n 100 /var/log/market-scanner/scanner.log
  sudo logrotate -d /etc/logrotate.d/market-scanner

EOF
