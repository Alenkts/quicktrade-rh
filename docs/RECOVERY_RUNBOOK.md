# Recovery Runbook

Use this runbook when the core, Robinhood session, reconciliation, or synthetic protection is degraded. Preserve broker evidence and fail closed.

## Core stopped with an open position

1. Check the Robinhood account directly for the current option quantity and working sell orders.
2. Do not assume app-held stops remain active; they do not run while the core is offline.
3. Restart the core from the same configured environment.
4. Confirm Robinhood session and account readiness.
5. Run or wait for reconciliation and inspect Active Risks before allowing another open.
6. If immediate risk reduction is required, act at the broker and then reconcile. Do not submit a duplicate app close while the broker outcome is uncertain.

## `SUBMISSION_UNKNOWN` or `FIRE_UNKNOWN`

1. Stop new entries. The fail-closed block is intentional.
2. Inspect Robinhood orders, executions, and positions for the correlation and contract.
3. Record whether the broker accepted, rejected, partially filled, or never received the order.
4. Reconcile using broker evidence. Never retry the same side effect merely because the client timed out.
5. Keep the state unresolved if broker evidence is incomplete.

## Protection degraded

Protection is degraded when quotes are stale or unavailable, reconciliation fails, the core process is unavailable, or the authenticated Robinhood session is invalid.

1. Verify the core process is running.
2. Verify quote access and account selection.
3. Check the core log for synthetic-stop and reconciliation failures.
4. Compare the broker position with the app's verified remaining quantity.
5. Restore fresh quote supervision before opening another position.
6. Manage exposure directly at Robinhood if protection cannot be restored promptly.

## Mismatched position or working exits

1. Treat Robinhood as the source of truth for quantity and working orders.
2. Do not increase quantity or submit an unrestricted sell.
3. Reconcile fills, cancellations, and remaining quantity.
4. Confirm each local TP or stop leg maps to the correct contract and quantity.
5. Use reduce-only partial close or flatten only after a fresh broker quantity read.

## Pre-live checklist

- `QT_RH_SIMULATED=false` is intentional.
- Live account is explicitly allowlisted.
- Capture-only and live-enable gates are intentionally changed.
- Robinhood session and selected account are verified.
- Synthetic-stop thread is running at the configured cadence.
- Reconciliation is healthy and no unresolved submissions exist.
- System sleep is disabled while positions are open.
- The operator understands that Robinhood supplies no option OCO or native stop safety net.
