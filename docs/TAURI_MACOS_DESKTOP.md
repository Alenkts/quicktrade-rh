# Tauri v2 macOS desktop shell

> **Status: currently unavailable.** The `src-tauri/` project (Rust shell,
> icons, packaging config) was removed from the working tree during the
> `src/` restructuring and `desktop:dev`/`desktop:package:mac` are no longer
> in `package.json`. This document is kept as a reference for what the
> shell did and how to rebuild it, not as a description of a working
> feature. QuickyTrade currently runs as a browser-accessed local web app
> only (`npm start`, then open `http://127.0.0.1:4173`).

QuickyTrade's macOS desktop application ran via a lightweight Tauri v2 shell around the local Node service (~5–10 MB binary, ~40–60 MB RAM). It was the sole desktop shell — the earlier Electron shell had been retired.

## Security boundary

The shell loads only loopback origins (`http://127.0.0.1:4173`). The renderer runs in macOS `WKWebView` with isolated context and strict CSP rules. It cannot access arbitrary IPC, node APIs, or the local filesystem directly. External navigation, webviews, and permission requests are blocked.

The Tauri shell never opens an IBKR socket connection itself. The local Node service (`src/server.mjs`) and Python official core (`src/core/quickytrade_core`) remain the sole authorities for intent persistence, contract verification, and order placement.

## Prerequisites

- Node.js 22.5 or newer
- Rust toolchain (`rustc` and `cargo` 1.77+). Install via [rustup](https://rustup.rs):
  ```bash
  curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh
  source "$HOME/.cargo/env"
  ```
  *(Note: If rustup was just installed, open terminal sessions need `source "$HOME/.cargo/env"` or a shell restart to add `cargo` to their active PATH).*

## Development and Build

Start the Tauri development shell:

```bash
npm run desktop:tauri:dev
```

By default it spawns the local service on `127.0.0.1:4173` and stores service data below the root `data/` directory.

To build packaged native macOS app artifacts (.app / .dmg):

```bash
npm run desktop:tauri:build
```

The output artifacts will be created under `src-tauri/target/release/bundle/`.

## TradingView Tunnels

If TradingView uses ngrok or another TLS tunnel, point it at the dedicated loopback ingress port `4180`. That listener exposes only `/webhooks/tradingview` and minimal health. Never expose the Tauri UI on `4173`, the connection-profile API, `/api/` routes, or the private IBKR core.
