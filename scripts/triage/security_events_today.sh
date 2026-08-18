#!/usr/bin/env bash
# Usage: scripts/triage/security_events_today.sh
# Webhook-level rejections from today (auth failure, bad content-type,
# schema/validation errors) -- these happen BEFORE an alert becomes a
# signal_intent, so blocked_today.sh won't show them.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")"
source ./_common.sh

sqlite_tv "SELECT id, event_type, code, details_json, occurred_at
           FROM security_events
           WHERE date(occurred_at)=date('now')
           ORDER BY id;"
