# 0DTE strike-selection requirements

## Control model

TradingView is an alerting mechanism only. It may signal that a setup has occurred, but it does not provide or control the strike-selection policy used for execution. Any strike-selection fields supplied by external alerts must be ignored for execution purposes. [cite:4][cite:5]

The app is the sole control mechanism for strike-selection strategy. Operators configure and enable strategy profiles in the app, and those profiles define the execution policy applied to incoming alerts. [cite:5]

For high-speed execution, an incoming TradingView alert is treated as the operator's pre-authorized execution trigger only when it matches an enabled app-owned strategy profile. In that case, the system must resolve the option contract through the shared core strike-selection engine and submit the trade automatically without requiring any additional user confirmation step. [cite:4][cite:5]

## Problem statement

The prior app implemented a dynamic, market-data-driven 0DTE strike search that built a candidate window from at-the-money, filtered to same-day expiry, and selected the candidate whose delta or premium was closest to the midpoint of a configured target range, preferring in-range candidates and falling back to the nearest overall candidate when none qualified. [cite:4]

The current core instead implements a deterministic exact-DTE plus fixed listed-strike offset model, and the current product surfaces are asymmetric: TradingView can provide an `ATM_OFFSET` strike policy while the manual UI can bypass selection entirely with `EXACT_LISTED`. This means strike ownership is currently split across surfaces and not standardized under one authoritative control plane. [cite:4]

## Product requirement

Strike-selection policy must be owned, configured, and persisted by the app. TradingView alerts must not be allowed to supply strike-selection parameters that influence execution, including fixed strike offsets or exact strikes. [cite:4]

The canonical automated strike-selection mode is `TARGET_RANGE`. It must be implemented once in core and used identically wherever strike resolution occurs. No JavaScript, browser, TradingView, or other surface-specific copy of the strike-selection algorithm may become authoritative. [cite:4][cite:5]

The app must support app-owned strategy profiles that define the execution policy used for incoming TradingView alerts. At minimum, a strategy profile must define the target metric, target range, expiry rule, candidate-window configuration, quote-freshness tolerance, and execution guard thresholds. [cite:5]

A TradingView alert may initiate immediate execution only if it matches an enabled strategy profile and all execution guards pass. If no enabled profile matches, or if any execution guard fails, the system must not submit the trade and must record and surface the failure reason in the app. [cite:5]

## Responsibilities

### TradingView

TradingView is responsible only for alert emission and setup context. An alert may include symbol, directional intent, setup identity, and event timing, but it must not supply strike-selection policy that determines execution. [cite:4]

### App

The app is responsible for defining, enabling, disabling, and auditing strike-selection strategy. The app is also responsible for mapping incoming alerts to an enabled strategy profile before execution is attempted. [cite:5]

### Core

Core is responsible for authoritative strike resolution, contract qualification, quote validation, quantity calculation, order preparation, and execution gating. The core service remains the only owner of supported IBKR-facing execution logic. [cite:4][cite:5]

## Strategy profile requirements

The system must support reusable strategy profiles for automated alert-driven execution. Each strategy profile should be independently addressable and auditable so operators can pre-authorize a strategy in advance and rely on alert-time execution without further approval. [cite:5]

Each strategy profile must define at least the following fields:

| Field | Requirement |
|---|---|
| `strategy_id` | Stable identifier for audit and alert matching. [cite:5] |
| `name` | Operator-visible strategy name. [cite:5] |
| `enabled` | Determines whether alerts may execute under this profile. [cite:5] |
| `symbol_scope` | Defines which symbols the profile applies to. [cite:5] |
| `right` | Defines call or put behavior. [cite:5] |
| `expiry_mode` | Defines expiry resolution behavior such as 0DTE. [cite:4][cite:5] |
| `resolution_mode` | Must support `TARGET_RANGE` as the canonical automated mode. [cite:4][cite:5] |
| `target_metric` | Defines whether selection targets delta or premium. [cite:4][cite:5] |
| `target_range` | Defines the acceptable low and high bounds for the chosen metric. [cite:4][cite:5] |
| `strike_increment` | Defines the strike step used when generating candidates. [cite:4] |
| `window_size` | Defines how many candidate strikes are examined. [cite:4][cite:5] |
| `quote_max_age_seconds` | Defines quote freshness tolerance. [cite:4] |
| `max_option_spread_dollars` | Defines the maximum allowable spread in dollars. [cite:5] |
| `max_option_spread_percent` | Defines the maximum allowable spread as a percent. [cite:5] |
| `max_contract_premium_dollars` | Defines the maximum allowable premium per contract. [cite:5] |
| `capital_per_trade` | Defines capital allocation used by quantity sizing. [cite:5] |
| `max_contracts` | Defines the contract ceiling for computed quantity. [cite:5] |
| `fallback_rule` | Defines the permitted fallback behavior when no candidate is in range. [cite:4][cite:5] |

## Execution flow requirements

The standardized alert-driven execution flow must be:

1. An operator configures and enables a strategy profile in the app. [cite:5]
2. TradingView emits an alert containing setup context only. [cite:4]
3. The system persists the alert and determines whether it matches an enabled strategy profile. [cite:4][cite:5]
4. If a profile match exists, core resolves the contract using the shared strike-selection implementation. [cite:4]
5. Core evaluates execution guards, including quote freshness, spread limits, premium limits, and sizing constraints. [cite:5]
6. If all required checks pass, the system submits the trade automatically with no additional user approval step. [cite:5]
7. The system records the matched profile, resolved contract, supporting quote evidence, applied guards, and broker submission outcome for audit and operator visibility. [cite:5]

## Shared strike-selection requirements

Add a `TARGET_RANGE` strike-policy type implemented once in `src/core/quickytrade_core/selection.py`. This implementation must be called by any app-owned flow that resolves a strike, including alert-driven execution and any app-originated preview or simulation path. [cite:4][cite:5]

Proposed core entry point:

```python
def choose_strike_by_target_range(
    chain: OptionChain,
    *,
    right: str,
    metric: str,          # "DELTA" | "PREMIUM"
    lo: Decimal,
    hi: Decimal,
    spot: Decimal,
    strike_step: Decimal,
    candidate_count: int,
    quotes_by_strike: dict[Decimal, Quote],
    now: datetime,
    max_age_seconds: float,
) -> Decimal:
    ...
```

The shared selector must satisfy the following requirements:

- **SEL-001**: Candidate strikes must be generated from the at-the-money reference strike using the configured profitable-direction walk for the requested right and the configured strike increment. [cite:4]
- **SEL-002**: Candidate strikes must be filtered to listed contracts valid for the strategy's expiry mode before scoring occurs. [cite:4]
- **SEL-003**: The selector must evaluate either delta or premium based on the configured target metric. [cite:4][cite:5]
- **SEL-004**: The selector must prefer candidates whose metric value falls inside the configured target range. [cite:4]
- **SEL-005**: When multiple candidates are inside the configured range, the selector must choose the candidate whose metric is closest to the midpoint of the target range. [cite:4]
- **SEL-006**: When no candidate falls inside the configured range, the selector may fall back only according to the configured fallback rule. [cite:4][cite:5]
- **SEL-007**: Quotes used for scoring must satisfy freshness requirements before they are eligible for selection. [cite:4]
- **SEL-008**: The selector must produce sufficient evidence for audit, including selected strike, examined candidates, metric values, and rejection reasons for excluded candidates. [cite:5]

## Execution guard requirements

Automatic submission is permitted only when all required execution guards pass. These guards replace per-alert manual approval in the high-speed path and are therefore mandatory, not optional. [cite:5]

At minimum, the following guards must exist:

- **GATE-001**: Strategy profile must be enabled. [cite:5]
- **GATE-002**: Alert must match a known strategy scope. [cite:5]
- **GATE-003**: Strike resolution must succeed. [cite:4]
- **GATE-004**: Quote freshness must be within `quote_max_age_seconds`. [cite:4]
- **GATE-005**: Option spread in dollars must not exceed `max_option_spread_dollars`. [cite:5]
- **GATE-006**: Option spread percentage must not exceed `max_option_spread_percent`. [cite:5]
- **GATE-007**: Contract premium must not exceed `max_contract_premium_dollars` when that guard is enabled. [cite:5]
- **GATE-008**: Computed quantity must satisfy `capital_per_trade` and `max_contracts` limits. [cite:5]
- **GATE-009**: Account and order-preparation validation must succeed before broker submission. [cite:5]

If any gate fails, the system must not submit the trade. The system must record the failing gate and show the blocked outcome in the app. [cite:5]

## Manual app behavior

The manual app surface may continue to support preview-oriented workflows, simulations, and advanced overrides, but manual exact-strike entry must not be the default model for automated strike selection. The current product already exposes `TARGET_RANGE` in the UI and describes quantity as computed by core after preview, which aligns manual app behavior with the app-owned strategy model. [cite:5]

If exact strike entry remains available, it must be clearly identified as an advanced override path and must not redefine the canonical automated policy used for TradingView-driven execution. [cite:4][cite:5]

## Audit requirements

For every alert-driven execution attempt, the system must record sufficient evidence to reconstruct why a trade was or was not submitted. At minimum, the audit record must include the inbound alert context, matched strategy profile, resolved contract, candidate evaluation evidence, quote timestamps, guard outcomes, computed quantity, and broker submission result. [cite:5]

## Migration requirements

The system must remove TradingView execution authority over strike policy. Any current TradingView behavior that supplies `ATM_OFFSET` or other strike-selection parameters for execution must be deprecated and replaced by app-owned strategy matching. [cite:4]

Any current processor behavior that auto-submits immediately after alert ingestion may remain only if it operates exclusively through an enabled app-owned strategy profile and the full execution-guard set passes. Auto-submission must no longer imply that TradingView chose the strike; it must mean only that the alert matched a pre-authorized app strategy and passed all required controls. [cite:4][cite:5]
