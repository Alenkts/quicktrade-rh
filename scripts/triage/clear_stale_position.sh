#!/usr/bin/env bash
# Usage: scripts/triage/clear_stale_position.sh <correlation_id> --yes-broker-confirmed-flat
#
# Clears the LOCAL_EXPOSURE_UNRESOLVED / has_blocking_open() block for one
# position_state row by marking it CLOSED, WITHOUT fabricating a broker
# execution. Use this ONLY when you have personally verified in TWS/IBKR
# that the real position is flat -- this script has no way to check that
# itself, and the app's own reconciliation (rebuild_position_state) derives
# lifecycle_status purely from broker_executions, so it will never do this
# on its own for a position that closed without a matching SLD execution
# (e.g. a 0DTE option that expired worthless).
#
# Deliberately does NOT touch closed_at, entry_avg_price, realized_pnl, or
# total_commission -- those require a real closing execution to state
# honestly, and this script has none. It only clears the local reservation
# flag; your broker's own P&L record for the trade is unaffected.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")"
source ./_common.sh

CORRELATION_ID="${1:-}"
CONFIRM_FLAG="${2:-}"

if [[ -z "${CORRELATION_ID}" || "${CONFIRM_FLAG}" != "--yes-broker-confirmed-flat" ]]; then
  echo "Usage: $0 <correlation_id> --yes-broker-confirmed-flat" >&2
  echo >&2
  echo "Refusing to run without that exact flag. Before using it, confirm" >&2
  echo "directly in TWS/IBKR (not from this app) that the position for this" >&2
  echo "correlation_id is actually flat. This edits a live/paper broker" >&2
  echo "ledger file while the core service may be running." >&2
  exit 2
fi

echo "--- current row ---"
BEFORE=$(sqlite_core "SELECT * FROM position_state WHERE correlation_id='${CORRELATION_ID}';")
echo "${BEFORE}"

if ! echo "${BEFORE}" | grep -q "${CORRELATION_ID}"; then
  echo "No position_state row found for that correlation_id. Nothing to do." >&2
  exit 1
fi

sqlite3 "${CORE_DB}" "PRAGMA busy_timeout=5000;
  UPDATE position_state
  SET lifecycle_status='CLOSED',
      open_quantity='0',
      closed_quantity=opened_quantity,
      updated_at=strftime('%Y-%m-%dT%H:%M:%fZ','now')
  WHERE correlation_id='${CORRELATION_ID}';"

echo
echo "--- updated row ---"
sqlite_core "SELECT correlation_id, lifecycle_status, open_quantity, closed_quantity, updated_at
             FROM position_state WHERE correlation_id='${CORRELATION_ID}';"
