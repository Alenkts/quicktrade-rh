# TradingView and Robinhood Implementation

QuickyTrade is a paper-first, Robinhood-only trading control center. TradingView supplies untrusted alerts through an authenticated webhook; the Node service validates and durably queues intents; the Python core performs broker qualification, risk checks, execution, reconciliation, and app-held protection.

## Runtime surfaces

- Public edge: `POST /webhooks/tradingview` and minimal health on the dedicated edge listener. Expose only this listener through a controlled TLS tunnel or reverse proxy.
- Private Node API: dashboard state, profiles, queue ownership, manual intents, process control, and core proxy routes on loopback.
- Private Python core API: broker-backed execution, account, position, protection, reconciliation, and close operations protected by the core token.

## Alert path

```text
TradingView
  -> authenticated public webhook
  -> schema, timestamp, symbol, and dedupe validation
  -> durable Node signal/order ledger
  -> HTTP 202 RECEIVED
  -> immediate asynchronous queue drain
  -> Python execution intent
  -> broker safety gates and durable submission evidence
  -> Robinhood order or simulated fill
  -> reconciliation and operator timeline
```

Webhook acknowledgement does not mean an order was submitted. It means the alert passed ingress validation and was durably accepted for asynchronous processing. Correlation identifiers join the Node ingress record to Python execution, position, and protection records.

## Execution modes

- `capture_only`: default; accepts and records alerts without broker execution.
- core execution with `QT_RH_SIMULATED=true`: local simulated quotes and fills; never contacts Robinhood.
- core execution with `QT_RH_SIMULATED=false`: real Robinhood transport, still blocked unless all live gates pass.

Live execution requires explicit mode and enablement, an allowlisted account, a verified Robinhood session, supported symbol and contract data, acceptable quote quality, risk limits, healthy reconciliation, and no unresolved submission ambiguity. Readiness fails closed.

## Robinhood session

Start the core, open Settings, and use **LAUNCH ROBINHOOD LOGIN WINDOW**. Complete authentication in the dedicated window. The resulting session is verified with an account read and stored at `~/.tokens/robinhood.pickle`. The UI does not accept pasted Bearer tokens or Robinhood passwords.

## Entry selection and sizing

For an option open, the core validates the request and account, qualifies the underlying, reads the stock market, loads the option chain, selects or scans strikes, retrieves option quotes, sizes the position, then performs a final pre-submit quote revalidation. Durable evidence is written before the broker side effect.

Target-range scans quote candidate contracts concurrently. The selected candidate quote is reused for sizing, while the independent final quote remains mandatory at submission time. See `PERFORMANCE_AND_PROTECTION.md` for the timing model.

## Protection and position management

Robinhood does not provide native option OCO groups or option stop orders:

- take-profit legs are resting GTC limit sells at Robinhood;
- stop legs are durable synthetic triggers evaluated by the running Python core;
- synthetic stops run independently from reconciliation at the cadence configured by `QT_SYNTHETIC_STOP_INTERVAL_SECONDS`;
- one quote is shared by same-contract stop legs only within a single sweep;
- a stop or manual close re-verifies broker position quantity and cannot intentionally create a short position;
- ambiguous broker outcomes remain unresolved and are never blindly replayed;
- TP transitions and ratchets are derived from broker-confirmed fills.

Stopping or restarting the core interrupts synthetic protection. The UI warns when active positions are known. Operators must verify Robinhood directly if the core or quote feed is degraded.

## Storage model

The app deliberately maintains several correlated durable boundaries:

- Node SQLite signal/order records for webhook audit, queue ownership, and ingress dedupe;
- Python submission registry for exactly-once broker-call intent;
- execution and position ledgers for broker-derived fills and remaining quantity;
- protection ledger for TP/stop legs, fire intent, ratchet state, and ambiguous outcomes.

These are not interchangeable caches. They allow a restart to distinguish “not attempted” from “attempted with unknown result.” Local projections never outrank fresh Robinhood order, execution, or position evidence.

## Timing and recovery

The core emits phase timing for preparation, final revalidation and evidence, broker acknowledgement, and total open execution. Remote Robinhood calls dominate expected latency; local SQLite work is normally negligible.

Use `RECOVERY_RUNBOOK.md` for stopped-core, stale quote, mismatched position, `SUBMISSION_UNKNOWN`, and `FIRE_UNKNOWN` procedures. New entries must remain blocked until the ambiguous broker state is resolved.

## Verification

Run from the repository root:

```bash
npm test
npm run check
```

Python core validation can also be run directly:

```bash
python3 -m pytest -q src/core/tests
python3 -m ruff check src/core/quickytrade_core src/core/tests
```

A host that prohibits binding a loopback port cannot run the Node HTTP integration suite; that environment restriction is not evidence of an application hang. Run the HTTP suite on a normal local shell or CI runner with loopback binding enabled.
