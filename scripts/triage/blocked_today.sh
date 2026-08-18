#!/usr/bin/env bash
# Usage: scripts/triage/blocked_today.sh
# Every BLOCKED/FAILED signal_intent created today, plus its full
# signal_events trail (the actual reason it stopped, e.g.
# LOCAL_EXPOSURE_UNRESOLVED, SAME_DAY_ENTRY_CUTOFF).
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")"
source ./_common.sh

IDS=$(sqlite3 "${TV_DB}" "SELECT id FROM signal_intents
                          WHERE status IN ('BLOCKED','FAILED')
                            AND date(created_at)=date('now');")

if [[ -z "${IDS}" ]]; then
  echo "No BLOCKED/FAILED alerts today."
  exit 0
fi

for id in ${IDS}; do
  echo "=== intent ${id} ==="
  sqlite_tv "SELECT alert_id, status, created_at FROM signal_intents WHERE id=${id};"
  sqlite_tv "SELECT event_type, details_json, occurred_at
             FROM signal_events WHERE intent_id=${id} ORDER BY id;"
  echo
done
