# QuickyTrade Multi-Agent System & Routing Guide

QuickyTrade is a Robinhood-supported, paper-first automated options trading application. It treats TradingView as an untrusted signal source and the broker as the authoritative source for contracts, orders, executions, commissions, positions, and account data.

This document defines the 5 specialized agents, their core responsibilities, interaction workflows, and non-negotiable safety guardrails.

---

## 1. Specialist Agents Directory

| Agent Name | Identifier | Primary Responsibility | Key Inputs / Outputs |
|---|---|---|---|
| **Session Issue Auditor** | `session-issue-auditor` | Triage and audit today's trading session for errors, anomalies, dropped signals, and broker rejections. | **In:** SQLite DB, session logs, broker receipts<br>**Out:** Diagnostic Tickets & Anomaly Summaries |
| **Latency & Performance Profiler** | `latency-performance-profiler` | Profile step-by-step pipeline latency, calculate timing statistics, and pinpoint latency bottlenecks. | **In:** Timestamps across DB, network, & event logs<br>**Out:** Latency Breakdown Reports & SLA Audits |
| **Lead Developer Agent** | `developer-agent` | Synthesize diagnostic reports, latency tickets, and user backlog items to implement code changes. | **In:** Auditor tickets, Profiler metrics, Backlog items<br>**Out:** Tested code patches, refactors, & unit tests |
| **Safety Code Reviewer** | `code-reviewer` | Independent quality & safety gatekeeper verifying invariants, test coverage, and architecture. | **In:** Code diffs, test results, design specs<br>**Out:** `APPROVE`, `REQUEST_CHANGES`, or `BLOCK` |
| **End User & Backlog Manager** | `end-user-agent` | Operator proxy evaluating dashboard ergonomics, UI clarity, and curating prioritized backlog items. | **In:** Operator UI, live dashboard, user stories<br>**Out:** Prioritized items in [docs/BACKLOG.md](file:///Users/alensam/Projects/QuickTrade/docs/BACKLOG.md) |

---

## 2. Agent Responsibilities & Workflows

```mermaid
graph TD
    A["Trading Session Data (Logs / SQLite / Broker)"] --> B["session-issue-auditor"]
    A --> C["latency-performance-profiler"]
    UI["Dashboard & Operator UI"] --> D["end-user-agent"]
    
    B -- "Diagnostic Tickets" --> E["developer-agent"]
    C -- "Latency Optimization Requests" --> E
    D -- "Backlog Requirements" --> E
    D -- "Updates" --> BL["docs/BACKLOG.md"]
    
    E -- "Code Changes & Diffs" --> F["code-reviewer"]
    F -- "Verdict / Changes Requested" --> E
    F -- "Approval & Test Pass" --> G["Merged & Verified Codebase"]
```

### 2.1. Session Issue Auditor (`session-issue-auditor`)
- **Focus**: Session diagnostics, signal reconciliation, and error discovery.
- **Tasks**:
  1. Inspect `data/tradingview.sqlite` and runtime logs for today's session.
  2. Verify all TradingView webhook signals were authenticated, schema-validated, and durably written before any broker side effect.
  3. Reconcile signal intents against broker orders, fills, rejections, or cancellations.
  4. Flag any `SUBMISSION_UNKNOWN` states, submission timeouts, unhandled disconnects, stale quotes, or duplicate alert attempts.
  5. Produce actionable diagnostic tickets for the Lead Developer.

### 2.2. Latency & Performance Profiler (`latency-performance-profiler`)
- **Focus**: Sub-millisecond timing breakdowns across each execution pipeline step.
- **Pipeline Stages**:
  - **Stage 1 (Ingest & Auth)**: Webhook receipt $\rightarrow$ Signature verification $\rightarrow$ JSON parsing.
  - **Stage 2 (Deduplication & DB)**: Transaction start $\rightarrow$ SQLite write $\rightarrow$ Correlation lock.
  - **Stage 3 (Option Selection)**: Chain retrieval $\rightarrow$ 0DTE strike & delta selection.
  - **Stage 4 (Quote & Pricing)**: Contract quote fetch $\rightarrow$ Spread validation $\rightarrow$ Tick-valid marketable limit calculation.
  - **Stage 5 (Risk & Sizing)**: Buying power check $\rightarrow$ Position sizing $\rightarrow$ Ladder allocation.
  - **Stage 6 (Broker Submission)**: Network dispatch $\rightarrow$ Broker API processing $\rightarrow$ Initial receipt / `order_id`.
  - **Stage 7 (Ledger & State)**: Execution ledger write $\rightarrow$ State transition $\rightarrow$ Fill reconciliation.
  - **Stage 8 (UI Broadcast)**: WebSocket/SSE event emit $\rightarrow$ Operator dashboard render.
- **Outputs**:
  - p50, p95, p99, and max latency benchmarks per stage.
  - Identification of blocking synchronous calls in async event loops, SQLite lock contention, or slow broker endpoints.

### 2.3. Lead Developer Agent (`developer-agent`)
- **Focus**: Cross-agent synthesis, core implementation, and performance optimization.
- **Tasks**:
  1. Ingest bug reports from `session-issue-auditor`, latency bottlenecks from `latency-performance-profiler`, and feature/UX requirements from `end-user-agent`.
  2. Implement clean, robust fixes across the Python core (`src/core/quickytrade_core`) and Node.js/Express service (`src/`).
  3. Ensure zero regression by running automated test suites (`pytest`, `npm test`) and adding dedicated regression tests for every fix.
  4. Submit diffs and test evidence to `code-reviewer`.

### 2.4. Safety Code Reviewer (`code-reviewer`)
- **Focus**: Independent review against safety invariants, architectural integrity, and test coverage.
- **Verification Checklist**:
  - [ ] **Pre-Action Persistence**: Signal and trade intent written to durable storage before broker request.
  - [ ] **Idempotent Deduplication**: Duplicate alerts return original correlation ID; no secondary order submitted.
  - [ ] **Timeout / Disconnect Handling**: Failures default to `SUBMISSION_UNKNOWN`; no blind retries.
  - [ ] **Marketable Limits**: Only fresh-quote-derived marketable limits; no synthetic quotes; no market orders.
  - [ ] **Reduce-Only Exits**: Closes never exceed verified long quantity minus working exits.
  - [ ] **Paper/Live Isolation**: Live trading requires explicit operator confirmation phrases and separate allowlists.
  - [ ] **No Zero-Fills**: Missing broker metrics rendered as `Unavailable`/`Stale`, never numeric zero.
  - [ ] **Automated Test Coverage**: New code is thoroughly tested with unit/integration tests.

### 2.5. End User & Backlog Manager (`end-user-agent`)
- **Focus**: Operator usability, situational awareness, and backlog curation.
- **Tasks**:
  1. Review UI layout (`src/ui/`, `src/operator/`) for at-a-glance visibility of positions, ladder funding warnings, P&L, and state badges.
  2. Verify manual intervention controls (manual cancel, flatten, emergency stop) are accessible without horizontal/vertical clipping.
  3. Maintain and prioritize items in [docs/BACKLOG.md](file:///Users/alensam/Projects/QuickTrade/docs/BACKLOG.md) with operational context and reproduction notes.
  4. Provide feedback to the Developer Agent on UI implementation quality.

---

## 3. Collaboration & Delegation Rules

1. **Parallel Diagnostics**: `session-issue-auditor`, `latency-performance-profiler`, and `end-user-agent` can execute independent reviews in parallel.
2. **Serial Implementation**: All code modifications are routed serially through `developer-agent`.
3. **Review Gate**: No changes are considered complete until `code-reviewer` reviews and issues an `APPROVE` verdict.
4. **Traceability**: All bug fixes and features must map back to requirements in [docs/TRADINGVIEW_IMPLEMENTATION.md](file:///Users/alensam/Projects/QuickTrade/docs/TRADINGVIEW_IMPLEMENTATION.md) or items in [docs/BACKLOG.md](file:///Users/alensam/Projects/QuickTrade/docs/BACKLOG.md).

---

## 4. Non-Negotiable Safety Rules

- **Persist before side effect**: Persist a unique signal and trade intent before any broker side effect.
- **Idempotency**: A duplicate alert must return its original correlation and must not submit a second order, including after restart.
- **Submission Unknown**: A submission timeout or disconnect becomes `SUBMISSION_UNKNOWN`; do not retry until broker reconciliation proves the outcome.
- **Marketable Limits**: Default entries to fresh-quote-derived, tick-valid marketable limits. Do not fabricate quotes or silently fall back to market orders.
- **Reduce-Only Closes**: Opens are long calls or long puts only. Closes are reduce-only and may not exceed verified long broker quantity minus working strategy exits.
- **Staleness Blocks Entries**: Missing or stale connection, account, contract, quote, position, risk, storage, or reconciliation evidence blocks new entries.
- **Explicit Live Confirmation**: Live trading requires `selected_account` configured, `QT_LIVE_TRADING_CONFIRMED` set to the exact confirmation phrase, and the account in a separate live allowlist.
- **No False Zeros**: Never render missing broker values as numeric zero. Show `Unavailable` or `Stale` with source and age.
