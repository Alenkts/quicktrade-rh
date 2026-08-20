# QuickyTrade

QuickyTrade is a Robinhood-supported, paper-first trading control center
that runs as a local web app (see "macOS desktop" below for the status of
the Tauri shell). It durably captures authenticated TradingView alerts,
stores manual trade proposals, supports a named Paper/Live connection
preference, snapshots source-specific trade-management ownership, and
tracks correlation state in the app.

Robinhood is the only broker transport (`src/core/quickytrade_core/rh_transport.py`).
Because Robinhood supports neither OCO groups nor option stop orders, the app
supervises stop/take-profit pairing itself rather than delegating it to the
broker — see the protection ledger in `src/core/quickytrade_core/protection.py`.

Schwab and built-in/Python signal-generation strategies are outside this
product scope.

## Safety status

The default mode is `capture_only`. It records and displays TradingView alerts
but cannot place an order, and those records remain permanently ineligible for
later execution. Controlled paper entry submission is available only through
the separately started execution core and an exact configured Robinhood
account. When the execution core is ready, app-managed entries may submit
through the configured Paper or explicitly confirmed Live account. Their
execution, fill, protection, and reconciliation state is projected back into
the app; the operator dashboard also supports broker-evidence-gated
reduce-only partial-close and full-flatten workflows. This does not establish
live readiness: complete paper validation remains required before enabling
live trading.

Live execution is possible, but only through explicit operator configuration
of the core — never automatically. It requires a real (non-simulated) Robinhood
account, `QT_LIVE_TRADING_CONFIRMED` set to an exact confirmation phrase, and a
separate live account allowlist; the core refuses to trade at all unless the
connected session's own reported environment matches the configured account
type. Every other safety invariant (quote freshness, capital-based quantity
clamped to a deployment-restart-only contract ceiling, spread limits,
duplicate-exposure blocking, `SUBMISSION_UNKNOWN` handling) applies identically
to live and paper. See `docs/TRADINGVIEW_IMPLEMENTATION.md`'s "Live trading"
section for the exact live setup.

Manual entry uses `POST /api/trade-intents/manual`, which durably creates a
non-executable Paper proposal. A successful webhook response means only that
the alert was durably received; it never means a broker order was submitted
or filled.

## Requirements

- Node.js 22.5 or newer (Node 24 recommended for the built-in SQLite API)
- For live execution: a real Robinhood account and its credentials
- An operator-managed HTTPS reverse proxy or tunnel for a TradingView-facing URL

## macOS desktop

The Tauri v2 desktop shell described in
[docs/TAURI_MACOS_DESKTOP.md](docs/TAURI_MACOS_DESKTOP.md) is currently
unavailable — `src-tauri/` and the `desktop:dev`/`desktop:package:mac`
scripts were removed from this working tree. QuickyTrade currently runs as
a browser-accessed local web app only: start it with `npm start` and open
it at `http://127.0.0.1:4173` (see below).

A selected connection profile is never by itself treated as environment or
live authorization — the core independently verifies its own configured
account against the connected session before treating a profile as ready
(see "Live trading" below).

## Start in capture-only mode

```bash
export QT_WEBHOOK_SECRET='replace-with-a-long-random-secret'
export QT_TRADING_MODE='capture_only'
npm start
```

Open `http://127.0.0.1:4173`.

The local webhook endpoint is:

```text
POST http://127.0.0.1:4180/webhooks/tradingview
```

Port `4173` is the private dashboard/API listener. Port `4180` is a separate
public-edge listener that exposes only webhook ingress and minimal health.
Point ngrok or another authenticated, rate-limited TLS edge at port `4180`;
never expose port `4173`.

## Start the execution core (Robinhood, single terminal)

**Robinhood has no broker-provided paper-trading account** — there is no
Robinhood sandbox to point at. `QT_RH_SIMULATED=true` (the default) is this
app's own local fill simulation: no order, quote, or credential ever reaches
Robinhood in that mode. The only way to touch the real Robinhood API — even to
just verify a session — is live mode, gated the same way every other live
action in this app is gated.

Everything runs from one terminal:

```bash
export QT_WEBHOOK_SECRET='replace-with-a-long-random-secret'
export QT_CORE_TOKEN='replace-with-a-different-long-random-secret'
export QT_ALLOWED_TICKERS='QQQ'
export QT_TRADING_MODE='core_execution'
npm start
```

Then open `http://127.0.0.1:4173`, open **Settings**, and press **START** in
the "EXECUTION CORE PROCESS" panel — the dashboard spawns
`python3 -m quickytrade_core` for you, using the same terminal's environment
and the seeded "Robinhood - App-Simulated" connection profile by default. To
skip that click entirely, export `QT_AUTO_START_CORE=true` before `npm start`
and the core comes up automatically once both listeners are bound.

**Capturing a Robinhood session happens in the app, not a config file.** The
same Settings dialog has a "ROBINHOOD SESSION" panel — paste your intercepted
OAuth token JSON or Bearer access token, then press **SAVE & CONNECT TOKEN**.
The core writes standard `~/.tokens/robinhood.pickle` (matching the
`ai-trade-bot` session format) and immediately verifies the session via an
account read. A 1-click browser DevTools console extractor snippet is provided
directly in the UI for effortless capture from `robinhood.com`. Only Robinhood's
own resulting session token is persisted, so you do not need to re-enter tokens
on every restart. Direct credential login and `ROBINHOOD_USERNAME`/
`ROBINHOOD_PASSWORD`/`ROBINHOOD_MFA` remain available as a legacy fallback.
Connecting a session is only required for a *live* Robinhood connection —
App-Simulated mode never needs it.

New app-managed alerts remain execution-ineligible until fills, commissions,
partial-fill/cancel handling, and reconciliation are fully projected into the
app. See "Live trading" in `docs/TRADINGVIEW_IMPLEMENTATION.md` for the exact
live setup.

## Verify

```bash
npm test
npm run check
```

See:

- [Implementation and scope](docs/TRADINGVIEW_IMPLEMENTATION.md)
- [Tauri v2 macOS desktop](docs/TAURI_MACOS_DESKTOP.md)
- [TradingView alert setup](docs/TRADINGVIEW_ALERT_SETUP.md)
- [Requirement traceability](docs/REQUIREMENT_TRACEABILITY.md)
- [0DTE strike-selection requirements](docs/0DTE_STRIKE_SELECTION_REQUIREMENTS.md) (proposed, not implemented)
