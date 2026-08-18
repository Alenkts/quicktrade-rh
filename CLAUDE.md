# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

@AGENTS.md

## What this is

QuickyTrade is a **Robinhood-supported, paper-first** desktop trading control center — not a signal/strategy generator. It ingests TradingView webhook alerts and manual proposals, durably records them, and submits broker orders under strict safety invariants. Live trading is supported only with explicit multi-step operator confirmation (live account allowlisting, confirmation phrase, and session verification), defaulting strictly to simulated paper execution. Automated trade protection and position lifecycle transitions are implemented.

## Stack & structure

- Node.js backend (`server.mjs`, ES modules, `"type": "module"`, stdlib only — no runtime npm deps) exposes two listeners: port `4173` (private dashboard/API — never expose) and `4180`/`QT_WEBHOOK_INGRESS_PORT` (public webhook-only edge for TradingView/ngrok).
- `app.js` + `index.html` — vanilla JS operator dashboard, no framework.
- `src-tauri/` — Tauri v2 macOS shell (Rust), spawns `server.mjs` as a child process, loads only loopback origins in an isolated `WKWebView`, navigation restricted to loopback. (No Electron).
- `src/tradingview/` — webhook ingress pipeline (auth, validation, processing, SQLite-backed store).
- `src/operator/store.js` — SQLite store for connection profiles and management-policy defaults.
- `core/` — separate Python package `quickytrade_core` (Python ≥3.11), a loopback-only service providing Robinhood transport and execution engine. `server.mjs` calls it over an authenticated loopback HTTP boundary (`QT_CORE_TOKEN`).
- `docs/` — safety/requirements specs. `IBKR_TRADINGVIEW_IMPLEMENTATION.md` carries the requirement IDs that AGENTS.md's Verification section maps tests to.

## Commands

```bash
npm start                # node server.mjs
npm run desktop:dev      # tauri dev (macOS desktop shell)
npm test                 # node --test (JS) && test:core (Python unittest)
npm run test:core        # PYTHONPATH=core python3 -m unittest discover -s core/tests -v
npm run check            # node --check on every entry file + python3 -m compileall + npm test
npm run desktop:package:mac  # tauri build
npm run lint                 # eslint . && npm run lint:core
npm run lint:core            # python3 -m ruff check core/quickytrade_core core/tests
```

ESLint (flat config in `eslint.config.js`) covers the JS side; ruff (`[tool.ruff]` in `core/pyproject.toml`, line-length 120) covers the Python core — install with `pip3 install --user ruff` if missing. No formatter is configured. JS tests use Node's built-in `node:test` + `node:assert/strict` (no Jest/Vitest/Mocha).

## Env vars

No `.env.example` exists; required vars are documented in `README.md` and `core/README.md`. Node side: `QT_WEBHOOK_SECRET`, `QT_TRADING_MODE` (`capture_only`|`paper_tws`), `QT_CORE_TOKEN`, `QT_CORE_URL`, `QT_ALLOWED_TICKERS`/`QT_ALLOWED_SYMBOLS`, `QT_ALLOWED_STRATEGIES`, `QT_DATA_DIR`, `QT_WEBHOOK_INGRESS_PORT`. Python core: `QT_IBKR_PAPER_ACCOUNT`(+`_ALLOWLIST`, must be `DU...` paper accounts — a live `U...` account is hard-rejected), `QT_ALLOWED_SYMBOLS`, `QT_TRADING_CLASS_ALLOWLIST`, `QT_CORE_TOKEN`, optional `QT_IBKR_HOST/PORT/CLIENT_ID`.

## Knowledge graph (`graphify-out/`)

**No `graphify-out/` exists in this working tree** — every instruction below is inoperative here until you build one with `/graphify --update`. (A graph exists in the sibling `QuickyTrade-rh/`, but it describes that tree, not this one.) Once built, use it selectively:

- **Use `graphify query "<question>"` for cross-cutting navigation questions** — "what connects to the protection-leg reconciliation logic", "how does the EXPIRED signal status flow from queue to engine to UI", "what touches `signal_intents`". This is cheaper than an Explore-agent sweep across `core/`, `src/`, and `app.js`/`index.html` for these "where/how do things connect" questions.
- **Do not use it as a substitute for reading current source before editing.** The graph is a point-in-time summary and can be stale between updates — always read the live file before changing it.
- **Never `Read` or `cat` `graph.json` directly** — it's raw JSON, hundreds of thousands of tokens. Only go through `graphify query`/`path`/`explain`, which traverse it locally and return a bounded, relevant subgraph.
- **Re-run `/graphify --update` after commits that touch code/docs** before relying on it for a navigation question — otherwise it silently answers from stale state. Skip it for single-file bug fixes or when the answer is faster to just grep/read directly; the update itself costs tokens and isn't free.

## Gotchas

- Ports `4173` (private) and `4180` (public webhook ingress) must never be the same — the server throws if they collide. Never expose `4173` externally.
- HTTP `200` on the core's response contract can mean a **definitive `BLOCKED`** result — it's used to distinguish "definitive no" (200) from "ambiguous/unknown" (non-2xx/timeout). Don't assume 200 = order succeeded.
- `src-tauri/target/` (build output: `.dmg`/`.zip`/`.app` under `target/release/bundle/`) does not exist until you run a Tauri build. It is gitignored — don't `git add -f` build output into commits.
- Robinhood supports neither OCO groups nor option stop orders. `oca_group`/`oca_type` are IBKR-only and are ignored by `rh_transport.py`; stop/take-profit pairing on Robinhood is supervised by the app via `protection.py`, not guaranteed by the broker.
- `.codex/agents/*.toml` defines specialist routing (architect/trade-analyst/end-user/solution-designer/programmer/evaluator) for OpenAI Codex CLI — the delegation guidance in `AGENTS.md` (imported above) applies regardless of which CLI is driving.
