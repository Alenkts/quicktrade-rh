# Triage scripts

Read-only diagnostics (and one guarded write) for figuring out why a
TradingView alert was rejected or blocked, without hand-writing SQL each
time. All scripts default to the **live** desktop-app databases, since
that's where an actual running instance keeps state:

- Node webhook store: `~/Library/Application Support/com.quickytrade.desktop/service-data/tradingview.sqlite`
- Python core ledger: `~/.quickytrade/core-submissions-live.sqlite3` (or `core-submissions.sqlite3` for paper)

Override with `QT_TV_DB` / `QT_CORE_DB` env vars if you're pointed at a
different profile.

**Do not confuse these with the repo's `data/tradingview.sqlite`** — that
path is only populated when `server.mjs` is run directly from a shell
without `QT_DATA_DIR` set (e.g. bare `node server.mjs`), which is not how
the desktop app runs. Querying it will show all-zero tables even while the
real app is actively processing alerts.

## Scripts

- `recent_alerts.sh [N]` — last N signal_intents with status, ordered newest first.
- `blocked_today.sh` — every BLOCKED/FAILED intent from today plus its signal_events trail (the actual rejection/block reason).
- `security_events_today.sh` — today's webhook-level rejections (auth, schema, content-type) before an alert even became an intent.
- `open_exposure.sh [SYMBOL]` — position_state rows still reserving a symbol/right (what `LOCAL_EXPOSURE_UNRESOLVED` is looking at), optionally filtered by symbol.
- `clear_stale_position.sh <correlation_id>` — the guarded fix for "broker confirms flat, app still thinks it's open." Refuses to run without an explicit `--yes-broker-confirmed-flat` flag and prints the row before/after. Never touches `closed_at`/PnL/commission — only clears the local blocking flag.

## Non-negotiables (see /AGENTS.md)

`clear_stale_position.sh` exists for exactly one situation: you have
personally verified the real position is flat in TWS/IBKR, and the app's
own reconciliation has no way to see that (e.g. a 0DTE option that expired
worthless generates no closing execution, so `rebuild_position_state` can
never derive `CLOSED` on its own). It is not a general-purpose "unblock my
alert" button — running it against a position that's still actually open
will let the app submit a second live entry on top of it.
