# Performance and Synthetic Protection

This document describes the current execution critical path, the app-held stop and take-profit model required by Robinhood options, and the boundaries that must remain fail-closed.

## Protection model

Robinhood option orders do not provide a broker-native OCO group or stop order. QuickyTrade therefore uses two different protection mechanisms:

- Take-profit legs are submitted as resting Robinhood GTC limit sells.
- Stop-loss legs are durable app-held triggers evaluated by the execution core.
- A stop trigger first records durable fire intent, re-verifies the broker long quantity, caps the exit to that quantity, and then submits a DAY marketable limit sell.
- Ambiguous submissions become `FIRE_UNKNOWN` and are never blindly replayed.
- Broker reconciliation projects fills and cancels into local position and protection state.
- Closing or flattening is reduce-only and based on fresh broker evidence.

The execution core is therefore part of the live risk boundary. If it is stopped, disconnected, asleep, or unable to quote Robinhood, synthetic stops cannot fire. The UI warns before stop or restart while active positions are known.

## Runtime cadence

Synthetic stop supervision runs on a dedicated thread controlled by `QT_SYNTHETIC_STOP_INTERVAL_SECONDS` and defaults to one second. It is intentionally independent from the heavier reconciliation cycle, which defaults to 45 seconds through `QT_RECONCILE_INTERVAL_SECONDS`.

The old coupling made worst-case stop detection approximately one reconciliation interval plus the duration of all broker reads in that sweep. The dedicated cadence removes that coupling to the reconciliation interval itself. It does not remove lock contention: the stop supervisor and the reconciliation thread's `ensure_protection`/`ensure_transitions`/`reconcile_protection_legs` passes still share the same execution lock (see "Performance rules" below), so a stop check can still be delayed behind a broker call the reconciliation thread happens to be making at that moment -- bounded by one such call's duration, not by the full reconciliation interval. Actual trigger-to-acknowledgement time still includes Robinhood quote, position verification, durable evidence, and order submission latency.

Within one stop sweep, all armed legs for the same option contract share one fresh quote and one set of market rules. This avoids duplicate Robinhood reads without sharing stale data across sweeps.

## Entry critical path

An open request currently performs:

1. readiness, mode, account, risk, and idempotency checks;
2. underlying qualification and stock bid/ask retrieval;
3. option-chain retrieval and strike selection;
4. option quote retrieval for the selected contract or target-range candidates;
5. sizing from the selected quote;
6. final pre-submit quote revalidation;
7. durable submission evidence;
8. broker order submission and acknowledgement.

Target-range selection now reuses the winning candidate quote for sizing. A separate final pre-submit quote is retained because it is a safety revalidation at the side-effect boundary, not duplicate work.

## Where time is spent

The dominant waits are remote Robinhood operations: stock quote, option chain, option quotes, broker position reads, order placement, and order acknowledgement. SQLite and local JSON processing are not meaningful contributors at current scale.

The core logs one structured execution timing line per submitted open with:

- `prepare_ms`: validation, qualification, chain, candidate quotes, selection, and sizing;
- `revalidate_and_evidence_ms`: final quote validation and durable intent write;
- `broker_ack_ms`: Robinhood submission through acknowledgement;
- `total_ms`: end-to-end core execution time.

Target-range scans also log metric, candidate count, quoted count, and the selected contract. Use these values before changing concurrency or removing a safety read.

## Durable state boundaries

The following stores overlap by correlation identifier but are not accidental duplicates:

- Node signal/order ledger: ingress audit, webhook dedupe, and queue ownership.
- Python submission registry: exactly-once boundary around broker side effects.
- Execution ledger and position state: broker-derived fill and position projection.
- Protection ledger: synthetic exit legs, fire intent, ratchet state, and ambiguous outcomes.

Do not collapse these into one table merely to reduce row count. They protect different failure boundaries. Simplify repeated network reads and projections before removing durable evidence.

## Next improvement

The next high-value change is a contract quote coordinator owned by the Python core. It should poll each active option contract once per cadence and fan that timestamped quote to synthetic-stop evaluation, protection display, and any other read-only consumer. Required constraints:

- never reuse a quote beyond an explicit maximum age;
- keep final entry revalidation independent;
- expose quote age and source in diagnostics;
- treat missing or stale quotes as protection degraded, never as a non-breach;
- keep broker position verification immediately before every reduce-only exit.

Do not introduce this coordinator until production timing logs show repeated quote retrieval is the dominant active-position cost. A one-second per-contract stop poll is the current safe, simple baseline.

## Performance rules

- Optimize remote round trips first.
- Cache only within a clearly bounded safety window.
- Preserve final quote and broker-position checks at order boundaries.
- Never parallelize broker side effects that share account risk reservations.
- Keep the global execution lock until reservations and exactly-once submission have a narrower proven concurrency model.
- Never replay an ambiguous broker submission.
- Validate with simulated mode and focused failure tests before considering live operation.
