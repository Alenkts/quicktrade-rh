# TradingView alert setup

> **Scope & Execution Check:** Webhook alerts sent to QuickyTrade are authenticated,
> validated, deduplicated, and durably stored in SQLite. When running with
> `QT_TRADING_MODE=core_execution` and ownership set to `APP_MANAGED` (`APP_MANAGEMENT_EXECUTION_AVAILABLE = true` in `src/server.mjs`),
> valid TradingView alerts automatically flow to the core engine for paper execution.
> In `capture_only` mode, alerts are recorded to the SQLite timeline for inspection without submitting orders.

## 1. Start the local service

Generate a high-entropy secret and keep it outside source control:

```bash
export QT_WEBHOOK_SECRET='replace-with-at-least-32-random-characters'
export QT_TRADING_MODE='capture_only'
npm start
```

The service binds two loopback listeners. The dashboard/private API uses
`127.0.0.1:4173`; the restricted TradingView listener uses
`127.0.0.1:4180`. Point an operator-managed HTTPS reverse proxy or ngrok tunnel
only at port `4180`. That listener rejects `/api` and dashboard routes. Never
publish port `4173`, the broker connection, or the private core.

To expose the ingress for TradingView's cloud alert servers to actually reach
(TradingView cannot call `127.0.0.1` on your machine), tunnel just that port:

```bash
  ngrok http 4180
```

Use the `https://` forwarding URL ngrok prints, with the path appended:
`https://<your-ngrok-subdomain>.ngrok-free.app/webhooks/tradingview`. That
full URL is what goes in the TradingView alert's "Webhook URL" field. Prefer
ngrok's authenticated/rate-limited options (or an equivalent operator-managed
edge) over a bare free tunnel if this will stay up unattended.

### Allowlists

Two more env vars gate what an accepted alert can contain — set these before
testing, or a correctly authenticated alert can still be rejected:

- `QT_ALLOWED_TICKERS` (or `QT_ALLOWED_SYMBOLS`) — comma-separated tickers the
  webhook will accept in the `ticker` field. Defaults to `QQQ` only. A
  rejected ticker returns `SYMBOL_NOT_ALLOWED`. Example:
  `export QT_ALLOWED_TICKERS='QQQ,SPY,IWM,TSLA'`. Note this is the *webhook's*
  allowlist on the Node side — the Python core has its own, separate
  `QT_ALLOWED_SYMBOLS` (in `src/core/.env`) that gates what it will actually
  submit to the broker for manual trades. Keep both in sync if you want the
  same ticker usable end-to-end.
- `QT_ALLOWED_STRATEGIES` — comma-separated `strategy_id` values. **Left
  unset (the default), every strategy_id is allowed** — this is "empty means
  unrestricted," not "empty means reject all." Only set it if you want to
  restrict which alert templates are accepted, e.g.
  `export QT_ALLOWED_STRATEGIES='qqq-alerts'`. A rejected strategy returns
  `STRATEGY_NOT_ALLOWED`.

## 2. Alert JSON

TradingView cannot attach arbitrary HMAC headers in its standard webhook UI, so
the native alert template carries `auth_token` in the JSON body. QuickyTrade
compares it in constant time and removes it before hashing, persistence, logs,
and the app timeline.

> [!TIP]
> **TradingView Placeholders & Formatting:**
> - In TradingView's alert message UI, use **`{{time}}`** (the standard built-in timestamp placeholder) for `sent_at` and inside `alert_id`. Do not use `{{timenow}}` in the UI message box, as TradingView's UI editor marks `timenow` as an unrecognized variable.
> - Ensure string values like `auth_token` are kept on a **single line without unescaped line breaks**. If pasting into TradingView's Message field triggers `You're probably typing JSON... Expected ',' or '}'`, use compact single-line JSON.

### Open Long Call Alert (`OPEN_LONG_CALL`)

```json
{
  "auth_token": "YOUR_SECRET",
  "schema_version": "1",
  "alert_id": "qqq-call-{{ticker}}-C-{{time}}",
  "sent_at": "{{time}}",
  "strategy_id": "qqq-alerts",
  "strategy_version": "2026.07.18",
  "action": "OPEN_LONG_CALL",
  "ticker": "QQQ",
  "target_dte": 0,
  "strike_policy": {
    "type": "TARGET_RANGE"
  },
  "risk_hint": {
    "max_contracts": 1
  }
}
```

### Open Long Put Alert (`OPEN_LONG_PUT`)

```json
{
  "auth_token": "YOUR_SECRET",
  "schema_version": "1",
  "alert_id": "qqq-put-{{ticker}}-P-{{time}}",
  "sent_at": "{{time}}",
  "strategy_id": "qqq-alerts",
  "strategy_version": "2026.07.18",
  "action": "OPEN_LONG_PUT",
  "ticker": "QQQ",
  "target_dte": 0,
  "strike_policy": {
    "type": "TARGET_RANGE"
  },
  "risk_hint": {
    "max_contracts": 1
  }
}
```

### Schema Rules for Open Alerts

- **`alert_id` requirement:** Must be a stable signal identifier (e.g., `<strategy>-<TICKER>-<C|P>-<timestamp>`). **Bare timestamps** (e.g., `{{time}}` alone or raw numbers) are **rejected** with `INVALID_ALERT_ID` to prevent duplicate key collisions between strategy signals.
- **`strike_policy` rules:** Defaults to `{"type": "TARGET_RANGE"}` if omitted. **Do not use `ATM_OFFSET`** in TradingView alert webhooks; `ATM_OFFSET` from untrusted ingress is rejected (`STRIKE_POLICY_NOT_ALLOWED`) so contract strike selection remains strictly an app-configured risk policy decision.
- **`target_dte`:** Integer DTE (0 to 3650). Defaults to `0` (0DTE) if omitted.
- **`risk_hint`:** Optional contract cap object (`{"max_contracts": 1}`).
- **`exit_policy_id`:** Optional policy correlation ID string (e.g., `"standard-bracket-v1"`).

### Close Alert Example (`CLOSE_LONG_CALL` / `CLOSE_LONG_PUT`)

```json
{
  "auth_token": "YOUR_SECRET",
  "schema_version": "1",
  "alert_id": "qqq-call-close-{{ticker}}-{{time}}",
  "sent_at": "{{time}}",
  "strategy_id": "qqq-alerts",
  "strategy_version": "2026.07.18",
  "action": "CLOSE_LONG_CALL",
  "ticker": "QQQ",
  "entry_alert_id": "qqq-call-QQQ-C-ENTRY-ID"
}
```

### Schema Rules for Close Alerts

- **Close Reference:** Close alerts must contain **exactly one** of `entry_alert_id` or `trade_ref` referencing the open signal being closed.
- **Strict field scoping:** Close alerts **must not** contain open selection fields (`target_dte`, `strike_policy`, `risk_hint`, `exit_policy_id`).

The alert ID must be stable across TradingView retries. Do not use a template
that creates a new ID on every retry of the same signal.

`sent_at` must be ISO-8601 with a zone/offset (what `{{time}}` produces).
The service rejects it outside a moving window around "now":

- `QT_WEBHOOK_MAX_AGE_MS` (default 5 minutes) — older than this returns
  `ALERT_TOO_OLD`. TradingView's own alert delivery can lag during high load;
  widen this if you see spurious rejections.
- `QT_WEBHOOK_MAX_FUTURE_SKEW_MS` (default 30 seconds) — timestamped further
  in the future than this (clock drift) returns `ALERT_FROM_FUTURE`.
- `QT_WEBHOOK_MAX_BODY_BYTES` (default 32KB) caps the request body size.

## 3. Authentication alternatives

Capable relays may omit `auth_token` and send one of:

- `Authorization: Bearer <secret>`
- `X-TradingView-Signature: sha256=<HMAC-SHA256 of the raw body>`

Never place the secret in a URL or query parameter.

## 4. Send a test alert

Before wiring up TradingView itself, confirm the local pipeline works with a
direct request (`QT_WEBHOOK_SECRET` must already be exported in the shell
running `npm start`):

```bash
curl -i http://127.0.0.1:4180/webhooks/tradingview \
  -H 'Content-Type: application/json' \
  -d '{
    "auth_token": "'"$QT_WEBHOOK_SECRET"'",
    "schema_version": "1",
    "alert_id": "test-qqq-call-'"$(date +%s)"'",
    "sent_at": "'"$(date -u +%Y-%m-%dT%H:%M:%SZ)"'",
    "strategy_id": "qqq-alerts",
    "strategy_version": "2026.07.18",
    "action": "OPEN_LONG_CALL",
    "ticker": "QQQ",
    "target_dte": 0,
    "strike_policy": {"type": "TARGET_RANGE"}
  }'
```

A `202` with `"accepted": true` means it worked. Open the dashboard at
`http://127.0.0.1:4173` — the new alert should appear in the TradingView
Alert Activity table with a correlation ID matching the response. That
confirms authentication, validation, and durable capture; in `core_execution`
mode, the trade intent will proceed into the app pipeline.

## 5. Response meaning

An accepted alert returns `202`:

```json
{
  "accepted": true,
  "correlation_id": "...",
  "status": "READY",
  "duplicate": false
}
```

This means “durably captured.” Follow the correlation in the QuickyTrade app.
It does not mean the signal passed risk, an order was submitted, or a fill
occurred.

Stable rejection codes include `UNAUTHORIZED`, `ALERT_TOO_OLD`,
`ALERT_FROM_FUTURE`, `INVALID_ACTION`, `UNKNOWN_FIELDS`,
`SYMBOL_NOT_ALLOWED`, `STRATEGY_NOT_ALLOWED`, and `ALERT_ID_CONFLICT`.

## 6. Rotation and incident response

Stop new alerts before rotating the secret. Restart with the new secret, update
the TradingView alert template, then send a unique capture-only test. If a
secret may have leaked, disable the public route/tunnel immediately and review
the local alert timeline; do not delete the SQLite evidence.
