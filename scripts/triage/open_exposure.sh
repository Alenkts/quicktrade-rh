#!/usr/bin/env bash
# Usage: scripts/triage/open_exposure.sh [SYMBOL]
# position_state rows that still reserve a symbol/right -- i.e. what
# registry.blocking_open_entries()/has_blocking_open() looks at when it
# raises LOCAL_EXPOSURE_UNRESOLVED for a new entry. Optionally filter by
# symbol (e.g. QQQ).
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")"
source ./_common.sh

SYMBOL="${1:-}"
WHERE="lifecycle_status != 'CLOSED'"
if [[ -n "${SYMBOL}" ]]; then
  WHERE="${WHERE} AND symbol = '${SYMBOL}'"
fi

sqlite_core "SELECT correlation_id, symbol, lifecycle_status, open_quantity,
                    opened_quantity, closed_quantity, updated_at
             FROM position_state
             WHERE ${WHERE}
             ORDER BY updated_at DESC;"
