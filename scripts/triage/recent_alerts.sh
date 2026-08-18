#!/usr/bin/env bash
# Usage: scripts/triage/recent_alerts.sh [N]
# Last N signal_intents (default 20), newest first.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")"
source ./_common.sh

LIMIT="${1:-20}"

sqlite_tv "SELECT id, alert_id, status, created_at, updated_at
           FROM signal_intents
           ORDER BY id DESC
           LIMIT ${LIMIT};"
