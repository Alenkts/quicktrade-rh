#!/usr/bin/env bash
# Shared DB path resolution for scripts/triage/*.sh. Source, don't execute.
set -euo pipefail

DEFAULT_TV_DB="${HOME}/Library/Application Support/com.quickytrade.desktop/service-data/tradingview.sqlite"
DEFAULT_CORE_DB="${HOME}/.quickytrade/core-submissions-live.sqlite3"

TV_DB="${QT_TV_DB:-$DEFAULT_TV_DB}"
CORE_DB="${QT_CORE_DB:-$DEFAULT_CORE_DB}"

if [[ ! -f "${TV_DB}" ]]; then
  echo "Node webhook store not found at: ${TV_DB}" >&2
  echo "Set QT_TV_DB if the desktop app uses a different profile." >&2
  exit 2
fi

if [[ ! -f "${CORE_DB}" ]]; then
  echo "Python core ledger not found at: ${CORE_DB}" >&2
  echo "Set QT_CORE_DB (e.g. to core-submissions.sqlite3 for paper mode)." >&2
  exit 2
fi

sqlite_tv() { sqlite3 -header -column "${TV_DB}" "$@"; }
sqlite_core() { sqlite3 -header -column "${CORE_DB}" "$@"; }
