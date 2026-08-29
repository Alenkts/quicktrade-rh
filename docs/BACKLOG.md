# UI/UX & Operator Ergonomics Backlog

Prioritized operator interface improvements, safety ergonomical findings, and ergonomics backlog items for QuickyTrade.

---

## 1. [P1] Dynamic Staleness Threshold Highlighting for Broker Positions & Reconciliation

- **Status:** Open / Prioritized (P1)
- **Component:** `src/ui/app.js` (`reconciledAgeLabel`, `buildActiveTradeRow`, `renderActiveTrades`), `src/ui/styles.css`
- **Reported:** 2026-08-28

### Operational Context & Risk
The positions table displays a reconciliation timestamp column (`AS OF`) using `reconciledAgeLabel(trade)`. Currently, a row only applies the `.stale-cell` class when `!trade.lastReconciledAt` (i.e. never reconciled). If the connection to Robinhood drops or background polling stalls while a position is open, the age string simply increments (e.g. `as of 3m ago`, `as of 15m ago`) without visual warning coloring. An operator managing fast-moving 0DTE options could misread stale position sizes, missing stop executions, or obsolete unrealized P&L under market pressure.

### Reproduction & Fixture Note
Seed a mock active trade payload with `lastReconciledAt` set to 120 seconds in the past (`Date.now() - 120000`). Observe that the cell text reads `as of 2m ago` with identical default text styling as a fresh 1-second read.

### Recommended Specification
- Define explicit staleness thresholds:
  - Fresh: `< 15s` (normal display)
  - Warning: `15s – 45s` (amber badge / `.stale-warning`)
  - Stale / Critical: `> 45s` (red badge / `.stale-critical`, with pulse or border highlight)
- Surface a global banner in the Overview tab if active positions exceed the critical staleness threshold.

---

## 2. [P1] Table-Row Alert Badges for Underfunded Ladders and Rejected Synthetic Stops

- **Status:** Open / Prioritized (P1)
- **Component:** `src/ui/app.js` (`summarizeProtection`, `buildActiveTradeRow`), `src/ui/styles.css`
- **Reported:** 2026-08-28

### Operational Context & Risk
When an option position size is too small to fund all take-profit tiers (e.g. a 1-contract order under a 4-tier policy), the `LADDER UNDERFUNDED` warning banner only renders inside `#allocationGrid` below the table for the *currently selected* trade. Similarly, if Robinhood rejects a synthetic stop-loss fire (`FIRE_REJECTED`), the detailed explanation only appears in the allocation panel. In multi-position or unselected states, the table row only shows a standard pill (e.g. `1/4 PROTECTED` or `PENDING`) without an explicit amber/red warning badge on the position row itself.

### Reproduction & Fixture Note
Seed two concurrent active trades: Trade A (4/4 funded) and Trade B (1-contract underfunded ladder with `ladder.underfunded = true` and `FIRE_REJECTED` status on STOP_LOSS leg). On first render, Trade A is selected by default; Trade B in the table does not visually signal its critical stop vulnerability unless clicked.

### Recommended Specification
- Add a warning badge directly to the `PROTECTION` column in the table row:
  - For underfunded ladders: display an amber tag `⚠️ LADDER UNDERFUNDED (1/4)` instead of plain `1/4 PROTECTED`.
  - For `FIRE_REJECTED` or `FIRE_UNKNOWN`: display a red tag `🚨 NO STOP ARMED` on the table row.
- Ensure the table row itself has a distinct border or background tint when protection is in a degraded or unhedged state.

---

## 3. [P2] Operator Protection Warning on Core Process Termination (Synthetic Stop-Loss Lifecycle)

- **Status:** Open / Prioritized (P2)
- **Component:** `src/ui/app.js` (`coreProcessAction`, `toggleCoreProcess`), `src/ui/index.html`
- **Reported:** 2026-08-28

### Operational Context & Risk
Robinhood does not support native broker-side option stop-loss orders. QuickyTrade implements synthetic stop monitoring inside the Python core process (`quickytrade_core`), triggering a marketable sell only upon bid breach. The execution bar provides a direct `STOP` button for the core process. If an operator clicks `STOP` intending to "freeze trading", it terminates the Python process, immediately halting synthetic stop-loss monitoring and leaving any open Robinhood position completely unprotected at the broker without warning.

### Reproduction & Fixture Note
Open an active app-managed position. Click `STOP` in the execution bar toolbar. The core process is terminated immediately with zero confirmation prompt alerting that stop-loss triggers are no longer active.

### Recommended Specification
- Intercept the `STOP` / `RESTART` action when `state.activeTrades.length > 0`:
  - Present a modal warning: *"Warning: 1 active position has synthetic stop-loss monitoring enabled. Stopping the core process will leave these positions WITHOUT stop protection at Robinhood."*
  - Require explicit operator confirmation or offer a "Flatten All Before Stopping" option.
- Introduce a distinct "HALT INGRESS" mode that stops ingesting new TradingView webhook signals while keeping active position monitoring and stop enforcement alive.

---

## 4. [P2] Emergency Global "Flatten All" Interlock Control

- **Status:** Open / Prioritized (P2)
- **Component:** `src/ui/index.html`, `src/ui/app.js`, `src/operator/store.js`
- **Reported:** 2026-08-28

### Operational Context & Risk
Currently, manual risk reduction requires navigating to each active position individually and executing a per-position `FLATTEN` dialog (requiring typing `FLATTEN` for each contract). During high-volatility market events, broker outages, or cascading losses across multiple positions, sequential manual flattening creates critical operational latency.

### Reproduction & Fixture Note
Simulate 3 open positions. Measure operator time required to sequentially open, type `FLATTEN`, and submit each modal dialog under load.

### Recommended Specification
- Add a top-level `FLATTEN ALL ACTIVE POSITIONS` emergency action in the Active Positions panel header.
- Provide a dedicated emergency confirmation modal showing total contracts across all accounts, requiring typing `FLATTEN ALL`.
- Emit atomic or deterministic parallel reduce-only close intents with server-side correlation tracking.

---

## 5. [P3] Manual Trade Desk Live Sizing & Dynamic Contract Preview

- **Status:** Open / Ergonomics (P3)
- **Component:** `src/ui/app.js` (`#manualTradeForm`), `src/ui/index.html`
- **Reported:** 2026-08-28

### Operational Context & Risk
In the Manual Trade Desk, the Quantity field displays a static string *"Computed after preview"*. The operator does not see the calculated number of contracts or required capital until they click `REVIEW TRADE`. If the option mid-price fluctuates or capital-per-trade results in zero contracts (`INSUFFICIENT_CAPITAL_FOR_ONE_CONTRACT`), the operator encounters an unexpected validation block at the review step.

### Recommended Specification
- When valid Strike/Expiry/Right parameters are selected, perform an asynchronous background quote preview to dynamically display:
  - Fresh Option Mid-Price
  - Target Sizing: e.g. `2 Contracts ($420 total allocation @ $2.10 mid)`
  - Active profile capital ceiling and clamp status.

---

## Resolved / Verified UI Fixes

### [Resolved] Overview Dashboard: Stat-Card & Table Actions Layout Clipping
- **Reported:** 2026-08-20
- **Resolution:**
  - Responsive Grid Wrapping: `.stat-grid` was migrated to CSS grid with `@media(max-width: 900px)` and `@media(max-width: 640px)` wrapping rules, preventing horizontal viewport overflow.
  - Sticky Actions Column: Active Positions table pins the `ACTIONS` column (`position: sticky; right: 0; background: var(--ocean-panel)` with shadow divider), ensuring partial close and flatten controls are reachable at all viewports without scrolling.
  - Action Controls Sizing: `.qty-input` was constrained to a fixed `56px` width in `.row-actions` flex container, eliminating button push-out and clipping.
  - High-Contrast Allocation Detail: Text styling in `.allocation-heading` and `.allocation-item` was updated with explicit `--on-dark` and `--on-dark-dim` color tokens, resolving the low-contrast / invisible text bug on dark panel backgrounds.
