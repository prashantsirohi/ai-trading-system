#!/usr/bin/env bash
# Render, install, or uninstall the macOS launchd job for the Mon-Fri evening run
# with login/boot/wake catch-up and external-drive/network readiness waiting.
#
# Usage:
#   scripts/install_launchd_evening_run.sh [--print] [--hour 18] [--minute 15] [--interval 1800] [--wait-seconds 60]
#   scripts/install_launchd_evening_run.sh --install [--hour 18] [--minute 15] [--interval 1800] [--wait-seconds 60]
#   scripts/install_launchd_evening_run.sh --uninstall

set -euo pipefail

REPO="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
TEMPLATE="$REPO/scripts/com.aitradingsystem.evening_run.plist.template"
LABEL="com.aitradingsystem.evening_run"
PLIST_DEST="$HOME/Library/LaunchAgents/${LABEL}.plist"
PY="$REPO/.venv/bin/python"

ACTION="print"
HOUR=18
MINUTE=15
INTERVAL=1800
WAIT_SECONDS=60

while [[ $# -gt 0 ]]; do
  case "$1" in
    --print)
      ACTION="print"
      shift
      ;;
    --install)
      ACTION="install"
      shift
      ;;
    --uninstall)
      ACTION="uninstall"
      shift
      ;;
    --hour)
      HOUR="${2:?missing value for --hour}"
      shift 2
      ;;
    --minute)
      MINUTE="${2:?missing value for --minute}"
      shift 2
      ;;
    --interval)
      INTERVAL="${2:?missing value for --interval}"
      shift 2
      ;;
    --wait-seconds)
      WAIT_SECONDS="${2:?missing value for --wait-seconds}"
      shift 2
      ;;
    -h|--help)
      sed -n '2,9p' "$0"
      exit 0
      ;;
    *)
      echo "Unknown option: $1" >&2
      exit 2
      ;;
  esac
done

if [[ ! "$HOUR" =~ ^[0-9]+$ ]] || (( HOUR < 0 || HOUR > 23 )); then
  echo "Invalid --hour: $HOUR (expected 0..23)" >&2
  exit 2
fi
if [[ ! "$MINUTE" =~ ^[0-9]+$ ]] || (( MINUTE < 0 || MINUTE > 59 )); then
  echo "Invalid --minute: $MINUTE (expected 0..59)" >&2
  exit 2
fi
if [[ ! "$INTERVAL" =~ ^[0-9]+$ ]] || (( INTERVAL < 60 )); then
  echo "Invalid --interval: $INTERVAL (expected integer >= 60 seconds)" >&2
  exit 2
fi
if [[ ! "$WAIT_SECONDS" =~ ^[0-9]+$ ]] || (( WAIT_SECONDS < 0 )); then
  echo "Invalid --wait-seconds: $WAIT_SECONDS (expected integer >= 0)" >&2
  exit 2
fi

if [[ "$ACTION" == "uninstall" ]]; then
  launchctl bootout "gui/$(id -u)" "$PLIST_DEST" >/dev/null 2>&1 || launchctl unload "$PLIST_DEST" >/dev/null 2>&1 || true
  rm -f "$PLIST_DEST"
  echo "Uninstalled $PLIST_DEST"
  exit 0
fi

if [[ ! -x "$PY" ]]; then
  echo "Python interpreter not found at $PY" >&2
  exit 2
fi

LOGS_DIR="$(PYTHONPATH="$REPO/src" "$PY" - "$REPO" <<'PY'
import sys
from ai_trading_system.platform.db.paths import get_domain_paths

paths = get_domain_paths(project_root=sys.argv[1], data_domain="operational")
print(paths.logs_dir)
PY
)"

RENDERED="$(PYTHONPATH="$REPO/src" "$PY" - "$TEMPLATE" "$REPO" "$LOGS_DIR" "$HOUR" "$MINUTE" "$INTERVAL" "$WAIT_SECONDS" <<'PY'
import sys
from pathlib import Path

template, repo, logs_dir, hour, minute, interval, wait_seconds = sys.argv[1:]
text = Path(template).read_text(encoding="utf-8")
text = (
    text.replace("__REPO_ROOT__", repo)
    .replace("__LOGS_DIR__", logs_dir)
    .replace("__HOUR__", str(int(hour)))
    .replace("__MINUTE__", str(int(minute)))
    .replace("__INTERVAL__", str(int(interval)))
    .replace("__WAIT_SECONDS__", str(int(wait_seconds)))
)
print(text, end="")
PY
)"

if [[ "$ACTION" == "print" ]]; then
  printf '%s' "$RENDERED"
  exit 0
fi

mkdir -p "$HOME/Library/LaunchAgents" "$LOGS_DIR"
printf '%s' "$RENDERED" > "$PLIST_DEST"
plutil -lint "$PLIST_DEST"
launchctl bootout "gui/$(id -u)" "$PLIST_DEST" >/dev/null 2>&1 || launchctl unload "$PLIST_DEST" >/dev/null 2>&1 || true
launchctl bootstrap "gui/$(id -u)" "$PLIST_DEST" >/dev/null 2>&1 || launchctl load "$PLIST_DEST"
echo "Installed and loaded $PLIST_DEST (Mon-Fri ${HOUR}:$(printf '%02d' "$MINUTE") + boot/wake catch-up every ${INTERVAL}s)"
