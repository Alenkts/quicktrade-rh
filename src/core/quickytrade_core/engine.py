"""TradingView/manual intent execution against a broker transport.

Paper by default; live requires an explicitly confirmed account (see
CoreConfig). Every invariant below applies identically to both.
"""

from __future__ import annotations

import hashlib
import json
import logging
import re
from collections.abc import Callable
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from decimal import ROUND_FLOOR, Decimal, InvalidOperation
from threading import RLock
from time import perf_counter
from typing import Any
from zoneinfo import ZoneInfo

from .config import CoreConfig
from .domain import (
    BrokerAcknowledgement,
    BrokerAmbiguousError,
    BrokerDefinitiveError,
    BrokerTransport,
    LimitOrderRequest,
    QualifiedContract,
    Quote,
    StopLimitOrderRequest,
)
from .execution_ledger import ExecutionLedger
from .protection import (
    COMMITTED_STATUSES,
    SYNTHETIC_STOP_ORDER_ID_PREFIX,
    ManagementContractError,
    ProtectionLedger,
    TransitionLedger,
    largest_remainder_allocation,
    parse_management_contract,
    protection_oca_group,
    protection_order_ref,
    stop_loss_protection_id,
    take_profit_protection_id,
    transition_id,
)
from .registry import SubmissionRegistry
from .selection import (
    SelectionError,
    applicable_increment,
    candidate_strikes,
    choose_chain_and_expiry,
    choose_listed_strike,
    choose_strike_by_target_range,
    listed_offset_label,
    marketable_limit,
    round_to_tick,
    validate_quote,
)

logger = logging.getLogger(__name__)

# Lifecycle states that still represent broker exposure, for the concurrent
# position ceiling. CLOSING counts: a partially-exited position is still on.
_OPEN_LIFECYCLE_STATUSES = frozenset({"SUBMITTED", "PARTIALLY_FILLED", "FILLED", "CLOSING"})

# Two distinct, separately-invokable close actions (Phase 5) -- never one
# implicit "close" with hidden behavior. REDUCE_ONLY_PARTIAL is a bounded
# partial-or-full close that never touches existing protection orders.
# FULL_FLATTEN is a deliberately more consequential action: it cancels every
# working protection leg on the entry first, then sells the entire verified
# remaining quantity. The right (call/put) stays encoded in the action name,
# exactly like the pre-Phase-5 CLOSE_LONG_CALL/CLOSE_LONG_PUT vocabulary, so
# _prepare_close can still cross-validate the close signal's claimed right
# against the referenced entry's actual contract.
ACTIONS = {
    "OPEN_LONG_CALL",
    "OPEN_LONG_PUT",
    "CLOSE_LONG_CALL_REDUCE_ONLY_PARTIAL",
    "CLOSE_LONG_CALL_FULL_FLATTEN",
    "CLOSE_LONG_PUT_REDUCE_ONLY_PARTIAL",
    "CLOSE_LONG_PUT_FULL_FLATTEN",
}
IDENTIFIER = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$")


def _to_order_id(val: Any) -> int | str:
    if val is None:
        return ""
    val_str = str(val).strip()
    return int(val_str) if val_str.isdigit() else val_str


# Last-resort sanity ceiling for the operator-configured capital_per_trade_dollars

# open-signal field -- this only exists to reject an obviously fat-fingered value
# (an extra zero or three). It is NOT the real safety mechanism: the real caps are
# the deployment-level max_contracts_per_order ceiling (CoreConfig, restart-gated)
# and the existing per-contract max_contract_premium_dollars check. $1,000,000 is
# comfortably above any plausible single-trade allocation in this paper-first,
# long-premium-only app, while still catching a stray extra digit.
MAX_CAPITAL_PER_TRADE_DOLLARS = Decimal("1000000")


class ExecutionBlocked(Exception):
    def __init__(self, code: str, message: str):
        super().__init__(message)
        self.code = code


@dataclass(frozen=True)
class ExecutionResult:
    status: str
    body: dict[str, Any]
    ambiguous: bool = False


@dataclass(frozen=True)
class _WorkingEntryRemainder:
    order_id: int
    remaining: Decimal


class ExecutionEngine:
    def __init__(
        self,
        *,
        config: CoreConfig,
        transport: BrokerTransport,
        registry: SubmissionRegistry,
        clock: Callable[[], datetime] = lambda: datetime.now(UTC),
        ledger: ExecutionLedger | None = None,
        protection_ledger: ProtectionLedger | None = None,
        transition_ledger: TransitionLedger | None = None,
    ):
        config.validate()
        self.config = config
        self.transport = transport
        self.registry = registry
        self.clock = clock
        # Optional: unused by preview()/execute()/health(); only
        # ensure_protection() (Phase 3) needs broker-truth fill evidence and a
        # place to durably record protection-leg intent/evidence. Production
        # (__main__.py) always wires both; a caller that never invokes
        # ensure_protection() (e.g. most of this suite's existing tests) may
        # omit them, in which case _verify_readiness()'s protection-unknown
        # check below is simply a no-op -- there is nothing to be unresolved
        # about a component that was never constructed.
        self.ledger = ledger
        self.protection_ledger = protection_ledger
        # Optional, same story: only ensure_transitions() (Phase 4) needs it.
        # Production always wires it; a caller that never invokes
        # ensure_transitions() may omit it.
        self.transition_ledger = transition_ledger
        self._execution_lock = RLock()
        # Operator-editable at runtime -- see set_strike_selection(). Starts
        # from the env-configured baseline so a core that never receives an
        # operator edit behaves exactly as before. Guarded by its own lock,
        # separate from _execution_lock, so reading/changing the selected
        # algorithm is never blocked behind (or blocks) an order in flight.
        # lo/hi/candidateCount are deliberately NOT included here: those tune
        # the PREMIUM/DELTA numeric band itself, a narrower and more directly
        # price-sensitive surface than choosing which of the three algorithms
        # runs, and stay env-configured/restart-required as before.
        # RLock, not Lock: set_strike_selection() holds this lock and then
        # calls _strike_selection_summary(), which also acquires it -- a
        # plain Lock would deadlock on that reentrant call.
        self._strike_selection_lock = RLock()
        self._live_strike_metric = config.strike_target_metric
        self._live_strike_listed_offset_rank = config.strike_listed_offset_rank
        # Operator-editable at runtime, same as metric/listed_offset_rank
        # above -- a deliberate departure from lo/hi/candidateCount (which
        # stay env-configured/restart-required as a narrower, more directly
        # price-sensitive surface). Guarded by the same lock: an operator
        # edit here and a concurrent _verify_option_spread() read must never
        # interleave into a torn (dollars-from-old, percent-from-new) state.
        self._live_max_option_spread_dollars = config.max_option_spread_dollars
        self._live_max_option_spread_percent = config.max_option_spread_percent
        self._live_max_contract_premium_dollars = config.max_contract_premium_dollars

    def set_strike_selection(
        self,
        *,
        metric: str | None = None,
        listed_offset_rank: int | None = None,
        max_option_spread_dollars: Decimal | None = None,
        max_option_spread_percent: Decimal | None = None,
        max_contract_premium_dollars: Decimal | None = None,
    ) -> dict[str, Any]:
        """Operator-facing live switch between PREMIUM / DELTA / LISTED_OFFSET
        (and, for LISTED_OFFSET, its ITM/ATM/OTM rank), plus the option-spread
        and per-contract-premium risk limits -- takes effect on the next
        TARGET_RANGE strike resolution / spread check / premium check, no core
        restart required. Exactly one metric is ever active: this mutates the
        same two attributes _choose_target_range_strike() reads, so there is
        no window where two algorithms could apply. Any argument may be
        omitted to change just the others; omitting all five is a no-op that
        still returns the current settings. Raises ValueError
        (INVALID_STRIKE_SELECTION-equivalent, caught by the HTTP layer) on an
        invalid metric, an out-of-range rank, or a non-positive dollar/percent
        limit -- identical bounds to CoreConfig.validate(), so a live edit can
        never reach a state startup validation would have refused.
        """
        with self._strike_selection_lock:
            new_metric = self._live_strike_metric if metric is None else metric
            new_rank = self._live_strike_listed_offset_rank if listed_offset_rank is None else listed_offset_rank
            new_spread_dollars = (
                self._live_max_option_spread_dollars
                if max_option_spread_dollars is None else max_option_spread_dollars
            )
            new_spread_percent = (
                self._live_max_option_spread_percent
                if max_option_spread_percent is None else max_option_spread_percent
            )
            new_premium_dollars = (
                self._live_max_contract_premium_dollars
                if max_contract_premium_dollars is None else max_contract_premium_dollars
            )
            if new_metric not in {"DELTA", "PREMIUM", "LISTED_OFFSET"}:
                raise ValueError("metric must be DELTA, PREMIUM, or LISTED_OFFSET")
            if isinstance(new_rank, bool) or not isinstance(new_rank, int) or not -3 <= new_rank <= 3:
                raise ValueError("listed_offset_rank must be an integer from -3 (ITM3) through 3 (OTM3)")
            if not new_spread_dollars.is_finite() or new_spread_dollars <= 0:
                raise ValueError("max_option_spread_dollars must be a positive, finite dollar amount")
            if not new_spread_percent.is_finite() or new_spread_percent <= 0:
                raise ValueError("max_option_spread_percent must be a positive, finite fraction")
            if not new_premium_dollars.is_finite() or new_premium_dollars <= 0:
                raise ValueError("max_contract_premium_dollars must be a positive, finite dollar amount")
            self._live_strike_metric = new_metric
            self._live_strike_listed_offset_rank = new_rank
            self._live_max_option_spread_dollars = new_spread_dollars
            self._live_max_option_spread_percent = new_spread_percent
            self._live_max_contract_premium_dollars = new_premium_dollars
            return self._strike_selection_summary()

    def _strike_selection_summary(self) -> dict[str, Any]:
        with self._strike_selection_lock:
            metric = self._live_strike_metric
            rank = self._live_strike_listed_offset_rank
            spread_dollars = self._live_max_option_spread_dollars
            spread_percent = self._live_max_option_spread_percent
            premium_dollars = self._live_max_contract_premium_dollars
        return {
            "metric": metric,
            "lo": str(self.config.strike_target_lo),
            "hi": str(self.config.strike_target_hi),
            "candidateCount": self.config.strike_candidate_count,
            "listedOffsetRank": rank,
            "listedOffsetLabel": listed_offset_label(rank),
            "maxOptionSpreadDollars": str(spread_dollars),
            "maxOptionSpreadPercent": str(spread_percent),
            "maxContractPremiumDollars": str(premium_dollars),
        }

    def health(self) -> dict[str, Any]:
        """Private readiness summary with no account identifiers or balances."""
        environment = "PAPER" if self.config.rh_simulated else "LIVE"
        transport_blocking_reason = self.transport.readiness().blocking_reason or ""
        summary = {
            "environment": environment,
            "accountMask": _mask_account(self.config.selected_account),
            # metric/listedOffsetRank are the operator's live-editable choice
            # (set_strike_selection()); lo/hi/candidateCount remain the
            # env-configured, restart-required values.
            "strikeSelection": self._strike_selection_summary(),
            # Lets the dashboard distinguish "not ready because Robinhood
            # needs the operator to submit credentials" from every other
            # blocking reason, without leaking anything more than that one
            # boolean -- readiness()/blocking_reason may carry more detail,
            # but only this narrow, safe signal is surfaced here. False for
            # a session that is already authenticated.
            "robinhoodAuthRequired": "ROBINHOOD_AUTHENTICATION_UNPROVEN" in transport_blocking_reason,
        }
        try:
            self._verify_readiness()
        except ExecutionBlocked as error:
            return {"ready": False, **summary, "code": error.code}
        except Exception:
            logger.exception("Unexpected error while verifying readiness for health()")
            return {"ready": False, **summary, "code": "BROKER_READINESS_UNAVAILABLE"}
        return {"ready": True, **summary}

    def operator_positions(self, correlation_id: str | None = None) -> list[dict[str, Any]]:
        """Return selected-account ledger rows only after a fresh broker
        position read proves every locally-open app position still exists at
        the exact whole-contract quantity.

        Robinhood reports positions at account/contract grain, not correlation
        grain. Multiple locally-open correlations for the same conId are
        therefore ownership-ambiguous and fail closed instead of copying the
        aggregate broker quantity onto each row. Historical closed rows remain
        available for the closed-today view, but can never become active.
        """
        if self.ledger is None:
            raise ExecutionBlocked("EXECUTION_LEDGER_UNAVAILABLE", "Execution ledger is unavailable")

        account = self.config.selected_account
        account_rows = [row for row in self.ledger.positions() if row.get("account") == account]
        broker_by_contract: dict[int, Decimal] = {}
        for position in self.transport.positions(account):
            if position.account != account:
                continue
            broker_by_contract[position.contract.con_id] = (
                broker_by_contract.get(position.contract.con_id, Decimal("0")) + position.quantity
            )

        open_by_contract: dict[int, list[dict[str, Any]]] = {}
        for row in account_rows:
            try:
                open_quantity = Decimal(str(row.get("open_quantity")))
                con_id = int(row.get("con_id"))
            except (InvalidOperation, TypeError, ValueError):
                raise ExecutionBlocked(
                    "POSITION_RECONCILIATION_INVALID",
                    "A local position row cannot be matched safely to broker position evidence",
                )
            if row.get("lifecycle_status") != "CLOSED" and open_quantity > 0:
                open_by_contract.setdefault(con_id, []).append(row)

        for con_id, broker_quantity in broker_by_contract.items():
            if broker_quantity < 0 or broker_quantity != broker_quantity.to_integral_value():
                raise ExecutionBlocked(
                    "UNSUPPORTED_BROKER_POSITION",
                    "A selected-account broker position is short or fractional and cannot be managed here",
                )
            if broker_quantity > 0 and con_id not in open_by_contract:
                raise ExecutionBlocked(
                    "UNATTRIBUTED_BROKER_POSITION",
                    "A selected-account broker position has no unique app-owned correlation",
                )

        confirmed_open_ids: set[str] = set()
        for con_id, rows in open_by_contract.items():
            if len(rows) != 1:
                raise ExecutionBlocked(
                    "POSITION_OWNERSHIP_AMBIGUOUS",
                    "Multiple app correlations share one broker contract position",
                )
            local_quantity = Decimal(str(rows[0]["open_quantity"]))
            broker_quantity = broker_by_contract.get(con_id, Decimal("0"))
            if (
                broker_quantity <= 0
                or broker_quantity != broker_quantity.to_integral_value()
                or broker_quantity != local_quantity
            ):
                raise ExecutionBlocked(
                    "POSITION_QUANTITY_DISCREPANCY",
                    "Local app position quantity does not match the selected-account broker position",
                )
            confirmed_open_ids.add(str(rows[0]["correlation_id"]))

        result: list[dict[str, Any]] = []
        broker_checked_at = self._now().isoformat()
        for row in account_rows:
            item = dict(row)
            item["operator_position_status"] = (
                "ACTIVE_CONFIRMED"
                if str(row["correlation_id"]) in confirmed_open_ids
                else "CLOSED_LOCAL_HISTORY"
            )
            item["broker_position_checked_at"] = (
                broker_checked_at if item["operator_position_status"] == "ACTIVE_CONFIRMED" else None
            )
            item["unrealized_pnl"] = None
            item["mark_price"] = None
            item["right"] = None
            item["strike"] = None
            item["expiry"] = None
            item["local_symbol"] = None
            entry = self.registry.lookup_entry(row["correlation_id"])
            if entry and entry.get("contract"):
                c_data = entry["contract"]
                if isinstance(c_data, dict):
                    item["right"] = c_data.get("right")
                    item["strike"] = c_data.get("strike")
                    item["expiry"] = c_data.get("expiry")
                    item["local_symbol"] = c_data.get("local_symbol")
                if item["operator_position_status"] == "ACTIVE_CONFIRMED":
                    try:
                        contract = _contract_from_json(c_data)
                        q = self.transport.quote(contract)
                        if q.bid is not None and q.ask is not None:
                            mid = (q.bid + q.ask) / Decimal("2")
                            entry_avg = Decimal(str(row["entry_avg_price"]))
                            open_qty = Decimal(str(row["open_quantity"]))
                            mult = Decimal(str(contract.multiplier or 100))
                            item["unrealized_pnl"] = str((mid - entry_avg) * open_qty * mult)
                            item["mark_price"] = str(mid)
                    except Exception:
                        pass
            result.append(item)
        if correlation_id:
            return [row for row in result if row["correlation_id"] == correlation_id]
        return result

    def execute(self, request: dict[str, Any]) -> ExecutionResult:
        # The official socket client and all account/contract reservations have
        # one owner. Serialize even if a caller bypasses the normal Node queue.
        with self._execution_lock:
            return self._execute_serialized(request)

    def preview(self, request: dict[str, Any]) -> ExecutionResult:
        """Resolve a fresh paper entry proposal without claiming or submitting it.

        A preview is advisory only.  Submission reruns every readiness, quote,
        contract, exposure, and risk check against current broker evidence.
        """
        with self._execution_lock:
            normalized = _parse_request(request)
            metadata = parse_management_contract(normalized)
            correlation_id = normalized["correlationId"]
            contract: QualifiedContract | None = None
            try:
                _validate_signal_freshness(
                    normalized["signal"]["sent_at"],
                    now=self._now(),
                    max_age_seconds=self.config.max_signal_age.total_seconds(),
                    max_future_skew_seconds=self.config.max_signal_future_skew.total_seconds(),
                )
                self._verify_readiness()
                if not normalized["signal"]["action"].startswith("OPEN_"):
                    # A side-effect-free preview of FULL_FLATTEN's multi-step
                    # cancel-then-sell sequence is out of scope for this
                    # phase (see /private/v1/close-trade instead, which
                    # performs the real, evidenced close/flatten). This is a
                    # deliberate phase-5 scope decision, not a leftover stub:
                    # the underlying evidence gate this used to describe
                    # (STRATEGY_EXECUTION_LEDGER_REQUIRED) no longer exists.
                    raise ExecutionBlocked(
                        "CLOSE_PREVIEW_NOT_SUPPORTED",
                        "Close/flatten preview is not supported; submit via /private/v1/close-trade",
                    )
                contract, order = self._prepare_open(normalized)
                body = {
                    "status": "PREVIEW_READY",
                    "correlationId": correlation_id,
                    "account": order.account,
                    "conId": contract.con_id,
                    "localSymbol": contract.local_symbol,
                    "action": order.action,
                    "quantity": order.quantity,
                    "orderType": "LMT",
                    "limitPrice": str(order.limit_price),
                    "tif": order.tif,
                    "previewOnly": True,
                    "requiresRevalidationOnSubmit": True,
                    **_management_response(metadata),
                }
                return ExecutionResult("PREVIEW_READY", body)
            except (ExecutionBlocked, SelectionError) as error:
                return self._blocked(correlation_id, error.code, str(error))
            except Exception:
                logger.exception("Unexpected error while previewing intent %s", correlation_id)
                return self._blocked(
                    correlation_id,
                    "PREVIEW_UNAVAILABLE",
                    "A local preview check failed closed",
                )

    def _execute_serialized(self, request: dict[str, Any]) -> ExecutionResult:
        request_started = perf_counter()
        normalized = _parse_request(request)
        metadata = parse_management_contract(normalized)
        registry_key = normalized["idempotencyKey"]
        correlation_id = normalized["correlationId"]
        payload_hash = hashlib.sha256(
            json.dumps(normalized, sort_keys=True, separators=(",", ":")).encode("utf-8")
        ).hexdigest()
        claim = self.registry.claim(
            registry_key,
            normalized["intentId"],
            payload_hash,
            source=metadata["source"],
            ownership=metadata["ownership"],
            management_mode=metadata["managementMode"],
            management_policy=metadata["managementPolicy"],
        )
        if not claim.claimed:
            if claim.status == "CONFLICT":
                return self._blocked(
                    correlation_id, "CORRELATION_CONFLICT", "Correlation was already used for different intent data"
                )
            if claim.status in {"SUBMITTING", "SUBMISSION_UNKNOWN"}:
                return ExecutionResult(
                    "SUBMISSION_UNKNOWN",
                    {
                        "status": "SUBMISSION_UNKNOWN",
                        "code": "SUBMISSION_OUTCOME_UNRESOLVED",
                        "correlationId": correlation_id,
                    },
                    ambiguous=True,
                )
            if claim.result is None:
                return ExecutionResult(
                    "SUBMISSION_UNKNOWN",
                    {"status": "SUBMISSION_UNKNOWN", "code": "DURABLE_RESULT_MISSING", "correlationId": correlation_id},
                    ambiguous=True,
                )
            return ExecutionResult(claim.status, claim.result, ambiguous=False)

        broker_call_started = False
        action = normalized["signal"]["action"]
        entry_correlation_id: str | None = None
        contract: QualifiedContract | None = None
        close_context: dict[str, Any] = {}
        try:
            _validate_signal_freshness(
                normalized["signal"]["sent_at"],
                now=self._now(),
                max_age_seconds=self.config.max_signal_age.total_seconds(),
                max_future_skew_seconds=self.config.max_signal_future_skew.total_seconds(),
            )
            self._verify_readiness()
            if action.startswith("OPEN_"):
                self._verify_daily_risk_budget()
                contract, order = self._prepare_open(normalized)
            else:
                entry_correlation_id = _entry_reference(normalized["signal"])
                contract, order, close_context = self._prepare_close(normalized, entry_correlation_id)
            prepared_at = perf_counter()
            # Contract discovery and broker evidence reads can take time. Repeat
            # the age gate at the last safe boundary before the durable broker
            # call record and socket side effect.
            _validate_signal_freshness(
                normalized["signal"]["sent_at"],
                now=self._now(),
                max_age_seconds=self.config.max_signal_age.total_seconds(),
                max_future_skew_seconds=self.config.max_signal_future_skew.total_seconds(),
            )
            if action.startswith("OPEN_"):
                self._revalidate_entry_quote(contract, order)
            self.registry.record_broker_call_evidence(
                registry_key,
                account=order.account,
                action=action,
                contract=_contract_to_json(contract),
                side=order.action,
                quantity=order.quantity,
                limit_price=str(order.limit_price),
                order_ref=order.order_ref,
                entry_correlation_id=entry_correlation_id,
            )
            broker_call_started = True
            broker_started_at = perf_counter()
            acknowledgement = self.transport.place_limit_order(order)
            broker_finished_at = perf_counter()
            result = self._submitted(correlation_id, order, acknowledgement, metadata, extra=close_context)
            self.registry.finish(
                registry_key,
                status="SUBMITTED",
                result=result.body,
                account=self.config.selected_account,
                action=action,
                contract=_contract_to_json(contract),
                entry_correlation_id=entry_correlation_id,
            )
            logger.info(
                "Execution latency correlation=%s prepare_ms=%.1f revalidate_and_evidence_ms=%.1f "
                "broker_ack_ms=%.1f total_ms=%.1f",
                correlation_id,
                (prepared_at - request_started) * 1000,
                (broker_started_at - prepared_at) * 1000,
                (broker_finished_at - broker_started_at) * 1000,
                (perf_counter() - request_started) * 1000,
            )
            return result
        except (ExecutionBlocked, SelectionError) as error:
            return self._finish_blocked(
                registry_key, correlation_id, error.code, str(error), action, contract, entry_correlation_id
            )
        except BrokerDefinitiveError as error:
            body = self._blocked(correlation_id, error.code, str(error)).body
            if error.broker_code is not None:
                body["brokerErrorCode"] = error.broker_code
            self.registry.finish(
                registry_key,
                status="BLOCKED",
                result=body,
                account=self.config.selected_account,
                action=action,
                contract=_contract_to_json(contract) if contract else None,
                entry_correlation_id=entry_correlation_id,
            )
            return ExecutionResult("BLOCKED", body)
        except BrokerAmbiguousError as error:
            return self._finish_unknown(
                registry_key, correlation_id, error.code, action, contract, entry_correlation_id
            )
        except Exception:
            if broker_call_started:
                return self._finish_unknown(
                    registry_key,
                    correlation_id,
                    "BROKER_TRANSPORT_OUTCOME_UNKNOWN",
                    action,
                    contract,
                    entry_correlation_id,
                )
            # Every other handler in this class logs its exception; this one
            # did not, which made the most safety-critical fail-closed path
            # the only one that discarded its own diagnosis. The operator saw
            # PRE_SUBMIT_INTERNAL_FAILURE with nothing in the core log to say
            # why, for a block that is by definition an internal defect
            # rather than a trading rule.
            logger.exception(
                "Unexpected error before broker submission for intent %s; failing closed", correlation_id
            )
            return self._finish_blocked(
                registry_key,
                correlation_id,
                "PRE_SUBMIT_INTERNAL_FAILURE",
                "A local pre-submission check failed closed",
                action,
                contract,
                entry_correlation_id,
            )

    def _verify_daily_risk_budget(self) -> None:
        """Refuse a new open once today's risk budget is spent.

        Called on the OPEN path only, and deliberately never from
        ``_verify_readiness`` -- closes, flattens, and protection placement
        must stay possible precisely *because* a limit was hit. Blocking an
        exit on a loss limit would trap the operator in the position the limit
        exists to cap, which is the opposite of a risk control.

        Every check is skipped when its limit is unset, so this is inert until
        an operator opts in.
        """
        config = self.config
        if (
            config.max_concurrent_positions is None
            and config.daily_loss_limit_dollars is None
            and config.max_daily_losing_trades is None
        ):
            return

        if self.ledger is None:
            # Limits are configured but there is no position ledger to measure
            # them against. Fail closed: an unmeasurable limit must not read as
            # an unspent one.
            raise ExecutionBlocked(
                "DAILY_RISK_STATE_UNAVAILABLE",
                "Daily risk limits are configured but no execution ledger is available to evaluate them",
            )

        stats = self.ledger.daily_risk_stats(
            config.selected_account,
            self._now(),
            config.exchange_timezone,
            _OPEN_LIFECYCLE_STATUSES,
        )

        if config.max_concurrent_positions is not None:
            open_positions = stats["open_positions"]
            if open_positions >= config.max_concurrent_positions:
                raise ExecutionBlocked(
                    "MAX_CONCURRENT_POSITIONS_REACHED",
                    f"{open_positions} open positions already at the "
                    f"{config.max_concurrent_positions} concurrent limit; no new opens",
                )

        # A P&L-derived limit is only trustworthy if today's P&L is complete.
        # A closed position the broker never priced, or whose fill timestamp
        # was too ambiguous to date, means the realized total understates the
        # day by an unknown amount -- so fail closed rather than let an
        # unknowable remainder read as headroom.
        loss_gated = config.daily_loss_limit_dollars is not None or config.max_daily_losing_trades is not None
        if loss_gated and (stats["undated_closed"] or stats["missing_pnl"]):
            raise ExecutionBlocked(
                "DAILY_PNL_INCOMPLETE",
                f"{stats['undated_closed']} closed position(s) without a usable close time and "
                f"{stats['missing_pnl']} without broker P&L; today's realized total cannot be "
                "certified against the configured daily limit",
            )

        if config.max_daily_losing_trades is not None:
            losing = stats["losing_trades_today"]
            if losing >= config.max_daily_losing_trades:
                raise ExecutionBlocked(
                    "DAILY_LOSING_TRADE_LIMIT_REACHED",
                    f"{losing} losing trades today at the {config.max_daily_losing_trades} limit; "
                    "no new opens for the rest of the day",
                )

        if config.daily_loss_limit_dollars is not None:
            realized = stats["realized_pnl_today"]
            if realized <= -abs(config.daily_loss_limit_dollars):
                raise ExecutionBlocked(
                    "DAILY_LOSS_LIMIT_REACHED",
                    f"today's realized P&L {realized} has reached the "
                    f"{config.daily_loss_limit_dollars} daily loss limit; no new opens for the rest of the day",
                )

    def _verify_readiness(self) -> None:
        if self.registry.has_unresolved_unknown():
            raise ExecutionBlocked(
                "UNRESOLVED_SUBMISSION",
                "A prior broker submission outcome is unknown; reconcile it before any new order",
            )
        # An unprotected-or-unknown-protected position is exactly the
        # compounding-risk scenario AGENTS.md's fail-closed rule exists to
        # prevent: a filled position whose stop/take-profit placement outcome
        # is ambiguous must block every new open exactly like an unresolved
        # entry SUBMISSION_UNKNOWN, not just reserve its own symbol/right.
        if self.protection_ledger is not None and self.protection_ledger.has_unresolved_unknown():
            raise ExecutionBlocked(
                "UNRESOLVED_PROTECTION_SUBMISSION",
                "A prior protection-order submission outcome is unknown; reconcile it before any new order",
            )
        # A management transition (e.g. MOVE_STOP_TO_BREAKEVEN) that landed in
        # FAILED_UNKNOWN -- whether from a directly-ambiguous leg modify or a
        # crash sweep of a row stuck APPLYING (transitions.py's own
        # SUBMITTING-equivalent sweep on construction) -- is exactly the same
        # class of unprotected-or-unknown-protected risk as an unresolved
        # entry or protection-order submission: global, like protection
        # ambiguity, since a silently-stuck stop-to-breakeven is invisible
        # otherwise and never automatically retried (transitions.py module
        # docstring).
        if self.transition_ledger is not None and self.transition_ledger.has_unresolved_unknown():
            raise ExecutionBlocked(
                "UNRESOLVED_TRANSITION_FAILURE",
                "A prior management-transition outcome is unknown; reconcile it before any new order",
            )
        readiness = self.transport.readiness()
        expected_environment = "PAPER" if self.config.rh_simulated else "LIVE"
        if readiness.environment != expected_environment:
            raise ExecutionBlocked(
                "ENVIRONMENT_MISMATCH",
                f"Configured account requires a {expected_environment} broker session; "
                f"the connected session reports {readiness.environment}",
            )
        if not readiness.connected or not readiness.handshake_complete or not readiness.server_time_received:
            raise ExecutionBlocked("BROKER_NOT_READY", "Broker connection handshake and server time are required")
        if not readiness.reconciled:
            raise ExecutionBlocked("RECONCILIATION_REQUIRED", "Broker position and order reconciliation is incomplete")
        if readiness.read_only is True:
            raise ExecutionBlocked("BROKER_READ_ONLY", "Broker session is configured read-only")
        if readiness.blocking_reason:
            raise ExecutionBlocked("BROKER_READINESS_BLOCKED", readiness.blocking_reason)
        account = self.config.selected_account
        # Robinhood has no paper-account allowlist concept -- CoreConfig.validate()
        # already proved selected_account is a valid Robinhood identifier for
        # the simulated/paper path. Live accounts get the extra, load-bearing
        # allowlist check (also independently enforced by validate() itself,
        # but re-checked here against the *live, running* config).
        if expected_environment == "LIVE" and account not in self.config.live_account_allowlist:
            raise ExecutionBlocked(
                "ACCOUNT_NOT_ALLOWLISTED", "Selected live account is not allowlisted"
            )
        if account not in readiness.managed_accounts:
            raise ExecutionBlocked(
                "ACCOUNT_MISMATCH", "Connected broker accounts do not include the exact selected account"
            )

    def _revalidate_entry_quote(self, contract: QualifiedContract, order: LimitOrderRequest) -> None:
        """Re-price the entry against a second, independent quote before submitting.

        The quote used for strike selection, sizing, and every protection level
        is read once, near the start of a chain that also does contract
        qualification, chain discovery, market-rule lookup, and broker-evidence
        reads. Nothing re-checked it before placeOrder, so a quote that was
        already wrong -- or that moved during that chain -- silently determined
        the contract, the size, and every take-profit and stop price. One
        observed entry carried a 0.23 limit implying an observed ask of at
        least 0.18 and filled at 0.11.

        A material move blocks. It does not adjust the order: re-deriving size
        and protection from a new quote mid-flight would be a different trade
        than the one that was reviewed, and the next signal can price it
        properly.
        """
        fresh = self.transport.quote(contract)
        bid, ask = validate_quote(
            fresh, now=self._now(), max_age_seconds=self.config.max_quote_age.total_seconds()
        )
        fresh_mid = (bid + ask) / Decimal("2")
        if fresh_mid < self.config.min_entry_premium:
            raise ExecutionBlocked(
                "PREMIUM_BELOW_MINIMUM",
                f"Re-validated option mid-price {fresh_mid} is below the configured minimum entry premium "
                f"{self.config.min_entry_premium}",
            )
        reference = order.limit_price
        if reference <= 0:
            raise ExecutionBlocked("OPTION_MID_PRICE_INVALID", "Order limit price is invalid for re-validation")
        drift = abs(fresh_mid - reference) / reference
        if drift > self.config.max_entry_quote_drift_percent:
            raise ExecutionBlocked(
                "ENTRY_QUOTE_MOVED",
                f"The option quote moved {drift:.1%} between selection and submission "
                f"(limit {reference}, re-validated mid {fresh_mid}); no order was sent",
            )

    def _prepare_open(self, request: dict[str, Any]) -> tuple[QualifiedContract, LimitOrderRequest]:
        signal = request["signal"]
        symbol = signal["ticker"]
        if symbol not in self.config.allowed_symbols:
            raise ExecutionBlocked("SYMBOL_NOT_ALLOWLISTED", "Underlying is not in the local symbol allowlist")
        right = "C" if signal["action"] == "OPEN_LONG_CALL" else "P"
        underlying = self.transport.qualify_underlying(symbol)
        _verify_underlying(underlying, symbol)

        underlying_quote = self.transport.quote(underlying)
        now = self._now()
        bid, ask = validate_quote(
            underlying_quote, now=now, max_age_seconds=self.config.max_quote_age.total_seconds()
        )
        spot = (bid + ask) / Decimal("2")
        strike_policy = signal["strike_policy"]
        if strike_policy["type"] == "EXACT_LISTED":
            requested_expiry = strike_policy["expiry"]
            expiry_date = datetime.strptime(requested_expiry, "%Y%m%d").date()
            local_date = now.astimezone(ZoneInfo(self.config.exchange_timezone)).date()
            target_dte = (expiry_date - local_date).days
        else:
            requested_expiry = None
            target_dte = signal["target_dte"]
        chain, expiry = choose_chain_and_expiry(
            tuple(self.transport.option_chains(underlying)),
            target_dte=target_dte,
            now=now,
            timezone_name=self.config.exchange_timezone,
            trading_class_allowlist=self.config.trading_class_allowlist,
            same_day_cutoff=self.config.same_day_entry_cutoff,
        )
        selected_contract: QualifiedContract | None = None
        selected_quote: Quote | None = None
        if requested_expiry is not None:
            if expiry != requested_expiry:
                raise ExecutionBlocked(
                    "EXACT_EXPIRY_MISMATCH", "The qualified chain did not match the requested expiry"
                )
            strike = Decimal(str(strike_policy["strike"]))
            if strike not in chain.strikes:
                raise ExecutionBlocked(
                    "EXACT_STRIKE_NOT_LISTED", "The requested strike is not listed in the qualified chain"
                )
        elif strike_policy["type"] == "ATM_OFFSET":
            strike = choose_listed_strike(
                chain,
                spot=spot,
                right=right,
                offset=strike_policy["offset"],
            )
        elif strike_policy["type"] == "TARGET_RANGE":
            strike, selected_contract, selected_quote = self._choose_target_range_strike(
                underlying=underlying, chain=chain, expiry=expiry, spot=spot, right=right,
                strike_policy=strike_policy,
            )
        else:
            raise ExecutionBlocked("STRIKE_POLICY_TYPE_UNSUPPORTED", "Unsupported strike_policy type")
        # Always re-qualify the contract right before use, regardless of
        # whether TARGET_RANGE already qualified a candidate at this strike
        # during its scan. `selected_quote` (reused for sizing below) is a
        # separate optimization for price evidence only -- contract identity
        # (tradability, market rules, multiplier) can change between the scan
        # and order placement and must be re-verified fresh every time, the
        # same as every other strike_policy type.
        contract = self.transport.qualify_option(
            underlying=underlying,
            expiry=expiry,
            strike=strike,
            right=right,
            exchange=chain.exchange,
            trading_class=chain.trading_class,
            multiplier=chain.multiplier,
        )
        _verify_option(contract, symbol, expiry, strike, right, chain.trading_class, chain.multiplier)
        self._block_duplicate_exposure(symbol, right)
        multiplier = _positive_decimal(contract.multiplier, "CONTRACT_MULTIPLIER_INVALID")

        # Every per-request TARGET_RANGE override (a profile-owned guard) is
        # resolved once here, keyed by its wire name, rather than a separate
        # override_<field> local per field -- one place to add the next one.
        overrides: dict[str, Decimal] = {}
        if strike_policy.get("type") == "TARGET_RANGE":
            for field in _TARGET_RANGE_OVERRIDE_FIELDS:
                if strike_policy.get(field):
                    overrides[field] = Decimal(str(strike_policy[field]))

        # TARGET_RANGE already obtained and freshness-validated the selected
        # candidate quote against the engine's global max_quote_age. Reuse it
        # for sizing instead of paying Robinhood for the same record again.
        # The independent final pre-submit revalidation remains unchanged,
        # except it now applies the profile's own quote_max_age_seconds
        # override (when present) instead of unconditionally trusting the
        # global window the candidate scan used -- a profile asking for a
        # tighter budget than the global default must have that budget
        # enforced at the one gate that actually authorizes the order.
        option_quote = selected_quote or self.transport.quote(contract)
        option_bid, option_ask = validate_quote(
            option_quote,
            now=self._now(),
            max_age_seconds=(
                float(overrides["quote_max_age_seconds"])
                if "quote_max_age_seconds" in overrides
                else self.config.max_quote_age.total_seconds()
            ),
        )
        # Sizing uses the option's own fresh mid-price, the same evidence just
        # validated above -- never a client-supplied or fabricated price. The
        # per-contract cost is mid_price * multiplier (a standard equity/ETF
        # option contract represents `multiplier` shares, typically 100), so
        # the multiplier must be folded into the sizing formula, not just the
        # separate premium-cap check below.
        mid_price = (option_bid + option_ask) / Decimal("2")
        # Entries only. A premium this low cannot express the configured
        # take-profit/stop percentages to within a tick, and commission becomes
        # a dominant share of gross P&L. See Config.min_entry_premium.
        if mid_price < self.config.min_entry_premium:
            raise ExecutionBlocked(
                "PREMIUM_BELOW_MINIMUM",
                f"Option mid-price {mid_price} is below the configured minimum entry premium "
                f"{self.config.min_entry_premium}",
            )
        self._verify_option_spread(
            option_bid,
            option_ask,
            max_option_spread_dollars=overrides.get("max_option_spread_dollars"),
            max_option_spread_percent=overrides.get("max_option_spread_percent"),
        )
        rules = self._verified_market_rule(contract)
        limit_price = marketable_limit(
            action="BUY",
            bid=option_bid,
            ask=option_ask,
            rules=rules,
            max_slippage_dollars=self.config.max_slippage_dollars,
            max_slippage_percent=self.config.max_slippage_percent,
        )
        if "max_contract_premium_dollars" in overrides:
            max_premium_dollars = overrides["max_contract_premium_dollars"]
        else:
            with self._strike_selection_lock:
                max_premium_dollars = self._live_max_contract_premium_dollars
        if limit_price * multiplier > max_premium_dollars:
            raise ExecutionBlocked(
                "PREMIUM_LIMIT_EXCEEDED", "The one-contract marketable limit exceeds the premium cap"
            )
        # Size from the price the order will actually be sent at, not from the
        # mid. A marketable limit sits at or above the ask, so sizing on the mid
        # lets the worst-case debit exceed the operator's stated capital budget
        # by roughly half the spread per contract.
        quantity = self._resolve_quantity(signal, limit_price, multiplier)

        return contract, self._order(request, contract, "BUY", limit_price, quantity)

    def _resolve_quantity(self, signal: dict[str, Any], entry_price: Decimal, multiplier: Decimal) -> int:
        """Resolve the final OPEN order quantity.

        `entry_price` is the per-share price the order will actually be sent
        at (the marketable limit), never the mid -- sizing on the mid
        understates the worst-case debit by up to half the spread per contract.

        When capital_per_trade_dollars is present, it fully replaces the
        client-supplied quantity: contracts = floor(capital / (entry_price *
        multiplier)) -- one contract costs entry_price-per-share times the
        contract's share multiplier (typically 100 for equity/ETF options),
        not entry_price alone -- clamped to the deployment's
        max_contracts_per_order ceiling. Never rounds up -- an amount that
        can't cover even one contract blocks rather than silently exceeding
        the operator's stated risk budget.

        When capital_per_trade_dollars is absent, this falls back to the
        pre-existing behavior: signal.get("quantity", 1), which _parse_request
        has already constrained to exactly 1 for backward compatibility.
        """
        capital_raw = signal.get("capital_per_trade_dollars")
        if capital_raw is None:
            return min(signal.get("quantity", 1), self.config.max_contracts_per_order)
        if not entry_price.is_finite() or entry_price <= 0:
            raise ExecutionBlocked("OPTION_MID_PRICE_INVALID", "Option entry price is invalid for capital-based sizing")
        capital = Decimal(capital_raw)
        contract_cost = entry_price * multiplier
        computed_quantity = int((capital / contract_cost).to_integral_value(rounding=ROUND_FLOOR))
        quantity = min(computed_quantity, self.config.max_contracts_per_order)
        if quantity < 1:
            raise ExecutionBlocked(
                "INSUFFICIENT_CAPITAL_FOR_ONE_CONTRACT",
                "capital_per_trade_dollars cannot cover even one contract at the current option mid-price",
            )
        return quantity

    def _prepare_close(
        self, request: dict[str, Any], entry_correlation_id: str
    ) -> tuple[QualifiedContract, LimitOrderRequest, dict[str, Any]]:
        """Shared preparation for both close actions -- ``REDUCE_ONLY_PARTIAL``
        (a bounded partial-or-full close that never touches existing
        protection orders) and ``FULL_FLATTEN`` (cancels every working
        protection leg first, then sells the entire verified remaining
        quantity). Two distinct, separately-invokable operator actions, not
        one implicit "close" with hidden behavior -- see the module-level
        ``ACTIONS`` comment.

        Un-gated (Phase 5) behind real broker-authoritative fill evidence
        (``_verify_close_eligible``) rather than the old unconditional
        ``STRATEGY_EXECUTION_LEDGER_REQUIRED`` block. Both the verified long
        quantity and the working-exit reservation are re-verified fresh here
        (never from a cache), immediately before the SELL is priced -- the
        same discipline as the fresh-quote requirement.
        """
        signal = request["signal"]
        action = signal["action"]
        is_full_flatten = action.endswith("_FULL_FLATTEN")
        entry = self.registry.lookup_entry(entry_correlation_id)
        if not entry or entry["status"] != "SUBMITTED" or not entry["contract"]:
            raise ExecutionBlocked("ENTRY_REFERENCE_NOT_FOUND", "Close requires an exact submitted entry reference")
        expected_right = "C" if action.startswith("CLOSE_LONG_CALL") else "P"
        expected_open = "OPEN_LONG_CALL" if expected_right == "C" else "OPEN_LONG_PUT"
        if entry["action"] != expected_open or entry["account"] != self.config.selected_account:
            raise ExecutionBlocked(
                "ENTRY_REFERENCE_MISMATCH", "Close action/account does not match the referenced entry"
            )
        contract = _contract_from_json(entry["contract"])
        if contract.symbol != signal["ticker"] or contract.right != expected_right:
            raise ExecutionBlocked("ENTRY_REFERENCE_MISMATCH", "Close ticker/right does not match the referenced entry")

        # Un-gating: a close is only reachable once broker-authoritative fill
        # evidence proves the referenced entry actually has open quantity.
        self._verify_close_eligible(entry_correlation_id)
        # Contract-scoped (never global) ambiguity gate -- see
        # ProtectionLedger.has_unresolved_cancel_unknown / registry.
        # has_blocking_close for the deliberate asymmetry from the global
        # blocks above.
        self._verify_close_contract_not_ambiguous(contract)

        # Safe preflight happens before cancelling either the unfilled entry
        # remainder or any protection. The broker position must be uniquely
        # attributable to this exact local entry; aggregate conId quantity
        # that includes manual/external contracts is never sellable here.
        broker_quantity = self._fresh_verified_long_quantity(
            contract, entry_correlation_id=entry_correlation_id
        )
        entry_remainder = self._fresh_working_entry_remainder(
            entry_correlation_id, contract=contract
        )
        if entry_remainder is not None and not is_full_flatten:
            raise ExecutionBlocked(
                "ENTRY_REMAINDER_WORKING",
                "A reduce-only partial close is blocked while the referenced entry remainder is still working",
            )
        working_exit_quantity = self._fresh_working_exit_quantity(
            contract,
            entry_correlation_id=entry_correlation_id,
            include_protection=not is_full_flatten,
        )
        available = (broker_quantity - working_exit_quantity).to_integral_value(rounding=ROUND_FLOOR)

        if is_full_flatten:
            if available < 1:
                raise ExecutionBlocked(
                    "FLATTEN_NO_REMAINING_QUANTITY",
                    "No remaining quantity is available to flatten after working exits",
                )
            final_quantity = int(available)
        else:
            requested_quantity = signal["quantity"]
            if Decimal(requested_quantity) > available:
                raise ExecutionBlocked(
                    "REDUCE_ONLY_BOUND_EXCEEDED", "Close would exceed verified long quantity minus working exits"
                )
            final_quantity = requested_quantity

        # Quote freshness, spread policy and market-rule validity are all safe
        # to validate before any cancellation side effect.
        order, spread_warning = self._close_sell_order(
            request, contract, final_quantity, hard_block_spread=not is_full_flatten
        )
        if is_full_flatten:
            _validate_signal_freshness(
                signal["sent_at"],
                now=self._now(),
                max_age_seconds=self.config.max_signal_age.total_seconds(),
                max_future_skew_seconds=self.config.max_signal_future_skew.total_seconds(),
            )
            # A partial entry can still fill while protection is being
            # cancelled. Stop that race first, with durable intent evidence
            # committed before cancel_order(), and never surprise-cancel it
            # for REDUCE_ONLY_PARTIAL.
            if entry_remainder is not None:
                self._cancel_working_entry_remainder(
                    entry_correlation_id, entry_remainder
                )
                # The cancel acknowledgement can race a last fill. Re-prove
                # exact ownership before removing any protection, so a
                # not-yet-ingested fill leaves the existing exits intact.
                self._fresh_verified_long_quantity(
                    contract, entry_correlation_id=entry_correlation_id
                )
                _validate_signal_freshness(
                    signal["sent_at"],
                    now=self._now(),
                    max_age_seconds=self.config.max_signal_age.total_seconds(),
                    max_future_skew_seconds=self.config.max_signal_future_skew.total_seconds(),
                )
            self._cancel_all_protection_legs(entry_correlation_id, contract)

            # Broker truth can change across cancellation acknowledgements.
            # Re-read ownership, non-protection sell reservations, and the
            # quote/market rule before the SELL; any mismatch now leaves the
            # flatten blocked rather than risking manual quantity or reusing
            # a price that went stale during the cancellation sequence.
            broker_quantity = self._fresh_verified_long_quantity(
                contract, entry_correlation_id=entry_correlation_id
            )
            working_exit_quantity = self._fresh_working_exit_quantity(
                contract,
                entry_correlation_id=entry_correlation_id,
                include_protection=False,
            )
            refreshed_available = (
                broker_quantity - working_exit_quantity
            ).to_integral_value(rounding=ROUND_FLOOR)
            if refreshed_available < 1:
                raise ExecutionBlocked(
                    "FLATTEN_NO_REMAINING_QUANTITY",
                    "No remaining quantity is available to flatten after working exits",
                )
            final_quantity = int(refreshed_available)
            order, spread_warning = self._close_sell_order(
                request, contract, final_quantity, hard_block_spread=False
            )

        close_context: dict[str, Any] = {"closeAction": action}
        if spread_warning is not None:
            close_context["spreadWarning"] = spread_warning
        return contract, order, close_context

    def _verify_close_eligible(self, entry_correlation_id: str) -> None:
        """The un-gated readiness check replacing the old unconditional
        STRATEGY_EXECUTION_LEDGER_REQUIRED block: a close/flatten is only
        reachable once broker-authoritative fill evidence (position_state,
        Phase 2's ExecutionLedger, rebuilt purely from broker_executions)
        proves the referenced entry has a FILLED-or-later close-eligible
        lifecycle status and a positive open_quantity. Missing or
        not-yet-available evidence blocks -- the same fail-closed posture as
        every other missing-evidence gate in this codebase, not a special
        case for closes."""
        if self.ledger is None:
            raise ExecutionBlocked(
                "EXECUTION_LEDGER_UNAVAILABLE",
                "No broker-authoritative execution ledger is wired; closes cannot be verified",
            )
        position = self.ledger.position_state(entry_correlation_id)
        if position is None or position["lifecycle_status"] not in (
            "PARTIALLY_FILLED",
            "FILLED",
            "CLOSING",
        ):
            raise ExecutionBlocked(
                "POSITION_FILL_EVIDENCE_UNAVAILABLE",
                "Broker-confirmed fill evidence for the referenced entry is not yet available",
            )
        open_quantity: Decimal | None = None
        if position["open_quantity"] is not None:
            try:
                open_quantity = Decimal(position["open_quantity"])
            except InvalidOperation:
                open_quantity = None
        if open_quantity is None or open_quantity <= 0:
            raise ExecutionBlocked(
                "POSITION_FILL_EVIDENCE_UNAVAILABLE",
                "Broker-confirmed open quantity for the referenced entry is unavailable or exhausted",
            )

    def _verify_close_contract_not_ambiguous(self, contract: QualifiedContract) -> None:
        """Contract-scoped (never global) ambiguity gate for closes: an
        unresolved protection-cancel or close-sell outcome for this exact
        contract blocks further close/flatten action (and further
        protection-ambiguity resolution attempts) on that contract only --
        it must never globally block an unrelated open or a close on a
        different contract the way an unresolved entry/protection-placement
        SUBMISSION_UNKNOWN already does in _verify_readiness(). That
        existing global behavior is unchanged; this is a deliberately
        separate, narrower check."""
        account = self.config.selected_account
        if self.registry.has_blocking_close(account, contract.con_id):
            raise ExecutionBlocked(
                "UNRESOLVED_CLOSE_SUBMISSION",
                "A prior close/flatten submission outcome for this contract is unresolved; "
                "reconcile it before any further close/flatten on this contract",
            )
        if self.protection_ledger is not None and self.protection_ledger.has_unresolved_cancel_unknown(
            account=account, con_id=contract.con_id
        ):
            raise ExecutionBlocked(
                "UNRESOLVED_PROTECTION_CANCEL",
                "A prior protection-leg cancel outcome for this contract is unknown; "
                "reconcile it before any further close/flatten on this contract",
            )

    def _cancel_all_protection_legs(self, entry_correlation_id: str, contract: QualifiedContract) -> None:
        """FULL_FLATTEN step 1-2: cancel every currently-working protection
        leg on this entry before any flattening SELL is even priced. Durable
        cancel-intent evidence is recorded (ProtectionLedger.
        record_cancel_intent) before each cancel_order broker call --
        idempotent: a leg already resolved (status no longer 'SUBMITTED',
        e.g. already 'CANCELLED' from a prior flatten attempt) is skipped
        entirely, never re-cancelled."""
        if self.protection_ledger is None:
            raise ExecutionBlocked(
                "PROTECTION_LEDGER_UNAVAILABLE",
                "No protection-order ledger is wired; a full flatten cannot safely verify or cancel protection legs",
            )
        for leg in self.protection_ledger.legs_for_correlation(entry_correlation_id):
            if leg["status"] != "SUBMITTED":
                continue  # already cancelled/blocked/filled/skipped -- nothing to do.
            self._cancel_protection_leg(leg, contract=contract)

    def _cancel_protection_leg(self, leg: dict[str, Any], *, contract: QualifiedContract) -> None:
        protection_id = leg["protection_id"]
        broker_order_id = leg["broker_order_id"]
        if not broker_order_id:
            raise ExecutionBlocked(
                "PROTECTION_CANCEL_ORDER_ID_MISSING",
                f"Protection leg {protection_id} has no known broker order id to cancel",
            )
        # Durable cancel-intent evidence before any broker call -- the same
        # evidence-before-broker-call discipline as every other side effect
        # in this codebase.
        self.protection_ledger.record_cancel_intent(protection_id)
        try:
            acknowledgement = self.transport.cancel_order(_to_order_id(broker_order_id))
        except BrokerAmbiguousError:
            self.protection_ledger.finish_cancel_unknown(protection_id)
            # Fail closed: stop processing further legs and never attempt
            # the flattening SELL while any cancel outcome is unknown -- see
            # the module docstring / _verify_close_contract_not_ambiguous.
            raise ExecutionBlocked(
                "PROTECTION_CANCEL_UNKNOWN",
                f"Cancelling protection leg {protection_id} is ambiguous; the flatten is halted",
            )
        except Exception:
            logger.exception("Unexpected error while cancelling protection leg %s", protection_id)
            self.protection_ledger.finish_cancel_unknown(protection_id)
            raise ExecutionBlocked(
                "PROTECTION_CANCEL_UNKNOWN",
                f"Cancelling protection leg {protection_id} is ambiguous; the flatten is halted",
            )
        else:
            self.protection_ledger.finish_cancel_confirmed(protection_id, broker_raw_status=acknowledgement.raw_status)

    def _fresh_verified_long_quantity(
        self, contract: QualifiedContract, *, entry_correlation_id: str
    ) -> Decimal:
        """Verify unique app ownership against a fresh broker position read.

        Broker positions are aggregated by account+conId. A close may use that
        aggregate only when exactly one locally-open correlation owns the
        contract and its execution-ledger open_quantity equals the broker's
        whole long quantity exactly. Any drift can represent manual/external
        contracts and therefore blocks instead of increasing the SELL.
        """
        if self.ledger is None:
            raise ExecutionBlocked(
                "EXECUTION_LEDGER_UNAVAILABLE",
                "No broker-authoritative execution ledger is wired; closes cannot be verified",
            )
        account = self.config.selected_account
        local_rows: list[tuple[str, Decimal]] = []
        for row in self.ledger.positions():
            if row.get("account") != account or row.get("con_id") != contract.con_id:
                continue
            try:
                local_quantity = Decimal(str(row.get("open_quantity")))
            except (InvalidOperation, TypeError, ValueError):
                raise ExecutionBlocked(
                    "POSITION_RECONCILIATION_INVALID",
                    "A local position row cannot be matched safely to broker position evidence",
                ) from None
            if not local_quantity.is_finite():
                raise ExecutionBlocked(
                    "POSITION_RECONCILIATION_INVALID",
                    "A local position row cannot be matched safely to broker position evidence",
                )
            if local_quantity > 0 and row.get("lifecycle_status") != "CLOSED":
                local_rows.append((str(row.get("correlation_id")), local_quantity))
        if (
            len(local_rows) != 1
            or local_rows[0][0] != entry_correlation_id
            or local_rows[0][1] != local_rows[0][1].to_integral_value()
        ):
            raise ExecutionBlocked(
                "POSITION_OWNERSHIP_AMBIGUOUS",
                "The broker contract is not uniquely owned by the referenced app entry",
            )
        local_quantity = local_rows[0][1]

        broker_quantity = Decimal("0")
        for position in self.transport.positions(account):
            if position.account == account and position.contract.con_id == contract.con_id:
                broker_quantity += position.quantity
        if broker_quantity < 1 or broker_quantity != broker_quantity.to_integral_value():
            raise ExecutionBlocked(
                "VERIFIED_LONG_POSITION_UNAVAILABLE", "A whole broker-confirmed long contract quantity is required"
            )
        if broker_quantity != local_quantity:
            raise ExecutionBlocked(
                "POSITION_QUANTITY_DISCREPANCY",
                "Local app open quantity does not exactly match the selected-account broker position",
            )
        return broker_quantity

    def _fresh_working_entry_remainder(
        self, entry_correlation_id: str, *, contract: QualifiedContract
    ) -> _WorkingEntryRemainder | None:
        """Return exact broker evidence for a partially-filled entry remainder.

        Missing, duplicated, identity-mismatched, fractional, or quantity-
        mismatched evidence blocks. A previously broker-confirmed durable
        cancellation is the only safe reason for a partial position to have
        no longer-working entry order.
        """
        if self.ledger is None:
            raise ExecutionBlocked(
                "EXECUTION_LEDGER_UNAVAILABLE",
                "No broker-authoritative execution ledger is wired; closes cannot be verified",
            )
        position = self.ledger.position_state(entry_correlation_id)
        if position is None or position.get("lifecycle_status") != "PARTIALLY_FILLED":
            return None
        evidence = self.registry.submission_evidence(entry_correlation_id)
        if not evidence or not evidence.get("order_ref"):
            raise ExecutionBlocked(
                "ENTRY_REMAINDER_EVIDENCE_UNAVAILABLE",
                "The partially-filled entry has no durable broker order identity",
            )
        try:
            submitted = Decimal(str(evidence.get("quantity")))
            opened = Decimal(str(position.get("opened_quantity")))
        except (InvalidOperation, TypeError, ValueError):
            raise ExecutionBlocked(
                "ENTRY_REMAINDER_EVIDENCE_UNAVAILABLE",
                "The partially-filled entry quantity evidence is invalid",
            ) from None
        expected_remaining = submitted - opened
        if (
            not submitted.is_finite()
            or not opened.is_finite()
            or not expected_remaining.is_finite()
            or expected_remaining <= 0
            or expected_remaining != expected_remaining.to_integral_value()
        ):
            raise ExecutionBlocked(
                "ENTRY_REMAINDER_EVIDENCE_UNAVAILABLE",
                "The partially-filled entry remainder cannot be verified",
            )

        matches = [
            order
            for order in self.transport.working_orders(self.config.selected_account)
            if order.order_ref == evidence["order_ref"]
        ]
        cancel_status = self._entry_cancel_status(entry_correlation_id)
        if not matches:
            if cancel_status == "CANCEL_CONFIRMED":
                return None
            raise ExecutionBlocked(
                "ENTRY_REMAINDER_EVIDENCE_UNAVAILABLE",
                "The partially-filled entry remainder is not broker-confirmed working or cancelled",
            )
        if len(matches) != 1 or cancel_status is not None:
            raise ExecutionBlocked(
                "ENTRY_REMAINDER_EVIDENCE_AMBIGUOUS",
                "The partially-filled entry remainder has ambiguous broker identity",
            )
        order = matches[0]
        if (
            order.account != self.config.selected_account
            or order.contract.con_id != contract.con_id
            or order.action.upper() != "BUY"
            or order.remaining is None
            or not order.remaining.is_finite()
            or order.remaining <= 0
            or order.remaining != order.remaining.to_integral_value()
            or order.remaining != expected_remaining
        ):
            raise ExecutionBlocked(
                "ENTRY_REMAINDER_EVIDENCE_AMBIGUOUS",
                "The partially-filled entry remainder does not match durable submission evidence",
            )
        return _WorkingEntryRemainder(
            order_id=order.order_id, remaining=order.remaining
        )

    def _entry_cancel_status(self, entry_correlation_id: str) -> str | None:
        # SubmissionRegistry owns this table and exposes the shared
        # connection/lock, but its public submission_evidence projection
        # intentionally predates entry cancellation. Keep this one read
        # narrow until that projection is extended.
        with self.registry.lock:
            row = self.registry.connection.execute(
                """SELECT entry_cancel_status FROM broker_submissions
                   WHERE correlation_id=?""",
                (entry_correlation_id,),
            ).fetchone()
        return row["entry_cancel_status"] if row else None

    def _cancel_working_entry_remainder(
        self, entry_correlation_id: str, remainder: _WorkingEntryRemainder
    ) -> None:
        self.registry.record_entry_cancel_intent(entry_correlation_id)
        try:
            self.transport.cancel_order(remainder.order_id)
        except BrokerAmbiguousError:
            self.registry.finish_entry_cancel_unknown(entry_correlation_id)
            raise ExecutionBlocked(
                "ENTRY_REMAINDER_CANCEL_UNKNOWN",
                "Cancelling the working entry remainder is ambiguous; the flatten is halted",
            )
        except Exception:
            logger.exception(
                "Unexpected error while cancelling entry remainder %s",
                entry_correlation_id,
            )
            self.registry.finish_entry_cancel_unknown(entry_correlation_id)
            raise ExecutionBlocked(
                "ENTRY_REMAINDER_CANCEL_UNKNOWN",
                "Cancelling the working entry remainder is ambiguous; the flatten is halted",
            )
        self.registry.finish_entry_cancel_confirmed(entry_correlation_id)

    def _fresh_working_exit_quantity(
        self,
        contract: QualifiedContract,
        *,
        entry_correlation_id: str,
        include_protection: bool = True,
    ) -> Decimal:
        """Freshly re-verified (never cached) reservation for the
        reduce-only bound: the sum of remaining quantity across every
        working SELL order for this exact contract/account, counted exactly
        once per real reserved slice.

        This app's own protection legs (broker_protection_orders) are
        counted from that ledger directly, once per OCA group -- a
        take-profit leg and its paired stop-loss leg are two *separate*
        broker orders covering the *same* underlying shares (either can
        fill and OCA-cancels the other), so summing both rows' quantities
        would double-count that slice. Any other working sell order for
        this contract/account (a foreign/manual sell, or -- defensively --
        a protection leg not yet reflected in the ledger) is added from a
        fresh transport.working_orders() read, with protection legs' own
        known broker_order_ids excluded so they are never counted twice.
        """
        account = self.config.selected_account
        protection_reserved = Decimal("0")
        known_protection_order_ids: set[int | str] = set()
        if self.protection_ledger is not None:
            seen_oca_groups: set[str] = set()
            for leg in self.protection_ledger.legs_for_correlation(entry_correlation_id):
                if leg["broker_order_id"]:
                    known_protection_order_ids.add(_to_order_id(leg["broker_order_id"]))
                if not include_protection or leg["status"] != "SUBMITTED":
                    continue
                oca_group = leg["oca_group"]
                if oca_group in seen_oca_groups:
                    continue
                seen_oca_groups.add(oca_group)
                protection_reserved += Decimal(leg["quantity"])

        other_reserved = Decimal("0")
        for order in self.transport.working_orders(account):
            if order.account != account or order.contract.con_id != contract.con_id:
                continue
            if order.action.upper() != "SELL":
                continue
            if order.order_id in known_protection_order_ids:
                continue
            if order.remaining is None:
                raise ExecutionBlocked("WORKING_EXIT_QUANTITY_UNKNOWN", "Working sell quantity is unavailable")
            if order.remaining > 0:
                other_reserved += order.remaining
        return protection_reserved + other_reserved

    def _close_sell_order(
        self, request: dict[str, Any], contract: QualifiedContract, quantity: int, *, hard_block_spread: bool
    ) -> tuple[LimitOrderRequest, dict[str, Any] | None]:
        """The exact same fresh-quote tick-valid marketable_limit(SELL, ...)
        construction for both close modes. ``hard_block_spread`` is the one
        deliberate difference: REDUCE_ONLY_PARTIAL keeps the spread check as
        a hard block (unchanged, consistent with every other order in this
        codebase); FULL_FLATTEN warns but allows -- see
        _verify_option_spread."""
        quote = self.transport.quote(contract)
        bid, ask = validate_quote(quote, now=self._now(), max_age_seconds=self.config.max_quote_age.total_seconds())
        spread_warning = self._verify_option_spread(bid, ask, hard_block=hard_block_spread)
        rules = self._verified_market_rule(contract)
        limit_price = marketable_limit(
            action="SELL",
            bid=bid,
            ask=ask,
            rules=rules,
            max_slippage_dollars=self.config.max_slippage_dollars,
            max_slippage_percent=self.config.max_slippage_percent,
        )
        return self._order(request, contract, "SELL", limit_price, quantity), spread_warning

    def _block_duplicate_exposure(self, symbol: str, right: str) -> None:
        account = self.config.selected_account
        if self.registry.has_blocking_open(account, symbol, right):
            if self._cancel_stale_blocking_entry(account, symbol, right):
                # The stale prior entry is now broker-confirmed cancelled and
                # no longer reserves this symbol/right -- this submission
                # proceeds as a genuinely new entry, not a retry of the old
                # one. Nothing about the contract/quote/pricing below depends
                # on the now-cancelled order.
                return
            raise ExecutionBlocked(
                "LOCAL_EXPOSURE_UNRESOLVED",
                "A prior submitted or unknown local entry still reserves this account/underlying/direction",
            )
        for position in self.transport.positions(account):
            contract = position.contract
            if (
                position.account == account
                and contract.symbol == symbol
                and contract.right == right
                and position.quantity != 0
            ):
                raise ExecutionBlocked("DUPLICATE_EXPOSURE", "A matching broker option position already exists")
        for order in self.transport.working_orders(account):
            contract = order.contract
            if order.account != account or contract.symbol != symbol or contract.right != right:
                continue
            if order.action.upper() == "BUY" and (order.remaining is None or order.remaining > 0):
                raise ExecutionBlocked("WORKING_ENTRY_EXISTS", "A matching working broker entry already exists")

    def _cancel_stale_blocking_entry(self, account: str, symbol: str, right: str) -> bool:
        """Auto-cancel a prior entry order blocking a new one via
        has_blocking_open(), but only when it is genuinely stale -- resting
        unfilled longer than the signal-age TTL this app would itself reject
        a fresh signal for (the same threshold stale_working_entries() uses
        to merely *surface* the condition). On-demand only: this is never
        invoked by the periodic sweep, only here, at the exact moment a new
        entry attempt is actually blocked by it -- see AGENTS.md and
        stale_working_entries()'s own docstring on why unattended background
        cancellation of a resting entry is deliberately out of scope.

        Returns True only once the cancellation is broker-confirmed (the
        caller may then let this exact submission proceed). Returns False
        -- leaving the existing LOCAL_EXPOSURE_UNRESOLVED block entirely
        untouched -- for a still-fresh blocking entry, or one no longer
        found resting at the broker (already filled or independently
        cancelled; nothing safe to do here, and the block itself will
        reflect current broker truth on the next reconciliation pass).

        An ambiguous cancel outcome (the fill-vs-cancel race
        cancel_order() itself is documented to fail closed on) is not
        silently swallowed back into the ordinary duplicate-exposure block:
        it raises its own distinct, globally-blocking code, since -- unlike
        a close/flatten protection-leg cancel -- it can mean an unknown new
        position now exists.
        """
        blocking = self.registry.blocking_open_entries(account, symbol, right)
        if not blocking:
            return False
        ttl_seconds = self.config.max_signal_age.total_seconds()
        now = self._now()
        for entry in blocking:
            created_at = entry.get("created_at")
            if not created_at:
                continue
            try:
                age = (now - datetime.fromisoformat(created_at)).total_seconds()
            except (TypeError, ValueError):
                continue
            if age <= ttl_seconds:
                continue  # still fresh -- a legitimate reservation, not a candidate.
            order_ref = entry.get("order_ref")
            if not order_ref:
                continue
            broker_order_id = None
            for order in self.transport.working_orders(account):
                if order.order_ref == order_ref:
                    broker_order_id = order.order_id
                    break
            if broker_order_id is None:
                continue  # not actually resting at the broker anymore -- nothing to cancel.
            correlation_id = entry["correlation_id"]
            self.registry.record_entry_cancel_intent(correlation_id)
            try:
                self.transport.cancel_order(broker_order_id)
            except BrokerAmbiguousError:
                self.registry.finish_entry_cancel_unknown(correlation_id)
                raise ExecutionBlocked(
                    "STALE_ENTRY_CANCEL_UNKNOWN",
                    f"Cancelling stale blocking entry {correlation_id} is ambiguous; "
                    "every new order is blocked until reconciled",
                )
            except Exception:
                logger.exception("Unexpected error while cancelling stale blocking entry %s", correlation_id)
                self.registry.finish_entry_cancel_unknown(correlation_id)
                raise ExecutionBlocked(
                    "STALE_ENTRY_CANCEL_UNKNOWN",
                    f"Cancelling stale blocking entry {correlation_id} is ambiguous; "
                    "every new order is blocked until reconciled",
                )
            self.registry.finish_entry_cancel_confirmed(correlation_id)
            return True
        return False

    def _choose_target_range_strike(
        self,
        *,
        underlying: QualifiedContract,
        chain: Any,
        expiry: str,
        spot: Decimal,
        right: str,
        strike_policy: dict[str, Any],
    ) -> tuple[Decimal, QualifiedContract | None, Quote | None]:
        # A per-request override can never be LISTED_OFFSET (rule 3 of the
        # strike_policy wire contract rejects it), so the LISTED_OFFSET
        # short-circuit branch below stays global-only regardless of override.
        override_metric = strike_policy.get("target_metric")
        metric_source = "OVERRIDE" if override_metric is not None else "GLOBAL"
        if override_metric is not None:
            metric = override_metric
            listed_offset_rank = None
        else:
            # Exactly one of PREMIUM, DELTA, or LISTED_OFFSET is ever active. This
            # is the operator's live, restart-free choice (set_strike_selection())
            # rather than the env-configured startup default, snapshotted once
            # here so a concurrent operator edit mid-resolution cannot mix one
            # order's strike geometry between two different algorithms.
            with self._strike_selection_lock:
                metric = self._live_strike_metric
                listed_offset_rank = self._live_strike_listed_offset_rank

        # LISTED_OFFSET is pure listed-strike geometry (same algorithm the
        # TradingView-rejected ATM_OFFSET policy always used): it takes one
        # fixed strike by rank relative to ATM and needs no candidate scan, no
        # option quotes, and no greeks -- a qualitatively cheaper and more
        # deterministic path than PREMIUM/DELTA's multi-candidate broker round
        # trip. This does not weaken price evidence for the order itself: the
        # resolved contract still gets its own fresh quote validated in
        # _prepare_open immediately after this returns, exactly like every
        # other strike_policy type.
        if metric == "LISTED_OFFSET":
            return choose_listed_strike(chain, spot=spot, right=right, offset=listed_offset_rank), None, None

        candidate_count = strike_policy.get("candidate_count")
        if candidate_count is None:
            candidate_count = self.config.strike_candidate_count
        candidates = candidate_strikes(
            chain, spot=spot, right=right, count=candidate_count,
        )
        # Candidates are qualified, then quoted, as batches of concurrently
        # outstanding broker requests (not one strike at a time) -- this is the
        # dominant cost of TARGET_RANGE strike selection, and firing them serially
        # means paying a full round trip per candidate for both steps. Greeks are
        # only requested from the broker when the configured metric actually needs delta;
        # PREMIUM sizing only needs bid/ask, and asking for computed greeks anyway
        # measurably slows every one of these requests for data nobody reads.
        need_greeks = metric == "DELTA"
        qualified = self.transport.qualify_options_concurrent(
            underlying=underlying,
            expiry=expiry,
            strikes=candidates,
            right=right,
            exchange=chain.exchange,
            trading_class=chain.trading_class,
            multiplier=chain.multiplier,
        )
        quotable = [
            (strike, contract) for strike, contract in zip(candidates, qualified) if contract is not None
        ]
        quotes = self.transport.quotes_concurrent(
            [contract for _, contract in quotable], include_greeks=need_greeks
        )
        metric_by_strike: dict[Decimal, Decimal] = {}
        contract_by_strike: dict[Decimal, QualifiedContract] = {}
        quote_by_strike: dict[Decimal, Quote] = {}
        for (strike, candidate_contract), candidate_quote in zip(quotable, quotes):
            if candidate_quote is None:
                continue
            try:
                candidate_now = self._now()
                bid, ask = validate_quote(
                    candidate_quote, now=candidate_now, max_age_seconds=self.config.max_quote_age.total_seconds()
                )
            except (SelectionError, BrokerDefinitiveError):
                continue
            if need_greeks:
                if candidate_quote.delta is None or not candidate_quote.delta.is_finite():
                    continue
                metric_by_strike[strike] = abs(candidate_quote.delta)
            else:
                metric_by_strike[strike] = (bid + ask) / Decimal("2")
            contract_by_strike[strike] = candidate_contract
            quote_by_strike[strike] = candidate_quote
        target_range = strike_policy.get("target_range")
        if target_range is not None:
            lo = Decimal(str(target_range["lo"]))
            hi = Decimal(str(target_range["hi"]))
        else:
            lo = self.config.strike_target_lo
            hi = self.config.strike_target_hi
        fallback_rule = strike_policy.get("fallback_rule")
        if fallback_rule is None:
            fallback_rule = "NEAREST_TO_RANGE"
        selected_strike = choose_strike_by_target_range(
            chain,
            spot=spot,
            right=right,
            lo=lo,
            hi=hi,
            candidate_count=candidate_count,
            metric_by_strike=metric_by_strike,
            fallback_rule=fallback_rule,
        )
        logger.info(
            "Target-range scan metric=%s source=%s candidates=%d quotable=%d selected=%s",
            metric,
            metric_source,
            len(candidates),
            len(metric_by_strike),
            selected_strike,
        )
        return selected_strike, contract_by_strike[selected_strike], quote_by_strike[selected_strike]

    def _verified_market_rule(self, contract: QualifiedContract):
        if contract.min_tick is None or contract.min_tick <= 0:
            raise ExecutionBlocked("MIN_TICK_UNAVAILABLE", "Qualified option minimum tick is unavailable")
        rules = tuple(self.transport.market_rule(contract))
        for rule in rules:
            if rule.increment > 0 and rule.increment % contract.min_tick != 0:
                raise ExecutionBlocked(
                    "MARKET_RULE_MIN_TICK_CONFLICT", "Market rule conflicts with qualified minimum tick"
                )
        return rules

    def _verify_option_spread(
        self,
        bid: Decimal,
        ask: Decimal,
        *,
        hard_block: bool = True,
        max_option_spread_dollars: Decimal | None = None,
        max_option_spread_percent: Decimal | None = None,
    ) -> dict[str, Any] | None:
        """Every order in this codebase hard-blocks on a wide bid/ask spread
        by default (``hard_block=True``, the unchanged behavior for opens,
        REDUCE_ONLY_PARTIAL, and protection legs). The one deliberate
        exception, per explicit product decision: FULL_FLATTEN calls this
        with ``hard_block=False`` -- the operator has already cancelled
        protection and is treating this as an emergency exit, so a wide
        spread warns (returned here, never silently swallowed -- the caller
        threads it into the result payload) rather than trapping the
        operator in a now-unprotected position."""
        spread = ask - bid
        midpoint = (ask + bid) / Decimal("2")
        # Always read both live values, even when both overrides are already
        # supplied and neither will be used below -- an uncontended RLock
        # read is cheap, and it removes any reliance on Python's ternary
        # never evaluating its untaken branch: a future refactor of the two
        # lines below can no longer turn into a live UnboundLocalError on the
        # per-request TARGET_RANGE override path.
        with self._strike_selection_lock:
            live_spread_dollars = self._live_max_option_spread_dollars
            live_spread_percent = self._live_max_option_spread_percent
        max_spread_dollars = max_option_spread_dollars if max_option_spread_dollars is not None else live_spread_dollars
        max_spread_percent = max_option_spread_percent if max_option_spread_percent is not None else live_spread_percent
        exceeds_dollars = spread > max_spread_dollars
        exceeds_percent = spread / midpoint > max_spread_percent
        if not (exceeds_dollars or exceeds_percent):
            return None
        if hard_block:
            raise ExecutionBlocked(
                "OPTION_SPREAD_LIMIT_EXCEEDED", "Broker option spread exceeds the configured risk limit"
            )
        return {
            "code": "OPTION_SPREAD_LIMIT_EXCEEDED_WARNING_ONLY",
            "message": (
                "Broker option spread exceeds the configured risk limit; proceeding as an "
                "emergency full-flatten exit rather than trapping an unprotected position"
            ),
            "bid": str(bid),
            "ask": str(ask),
            "spreadDollars": str(spread),
        }

    # ---- protection (Phase 3): stop-loss / take-profit placement ---------
    #
    # Level-triggered, not edge-triggered: called every periodic sweep (see
    # __main__.py) for every positive-open PARTIALLY_FILLED/FILLED +
    # APP_MANAGED correlation_id, and it is
    # always safe/idempotent to call again once a correlation_id is already
    # fully protected -- it simply finds nothing left to do. This is what
    # makes a fill landing in the gap between two sweeps, or across a
    # restart, self-healing rather than a missed callback.

    def ensure_protection(self, correlation_id: str) -> None:
        """Place missing stop-loss/take-profit coverage for one positive-open
        PARTIALLY_FILLED/FILLED, APP_MANAGED correlation_id. Every broker side
        effect acquires the same lock guarding entry/close submission so
        protection placement and concurrent manual operator action never
        race."""
        with self._execution_lock:
            self._ensure_protection_locked(correlation_id)

    def _ensure_protection_locked(self, correlation_id: str) -> None:
        if self.ledger is None or self.protection_ledger is None:
            return
        evidence = self.registry.submission_evidence(correlation_id)
        if evidence is None or evidence["management_mode"] != "APP_MANAGED":
            return  # ENTRY_ONLY rows never get protection.
        policy = evidence["management_policy"]
        contract_json = evidence["contract"]
        if not policy or not contract_json:
            return
        position = self.ledger.position_state(correlation_id)
        if position is None or position["lifecycle_status"] not in (
            "PARTIALLY_FILLED",
            "FILLED",
            "CLOSING",
        ):
            # Broker-confirmed fill evidence (position_state, purely computed
            # from broker_executions) is the one and only gate -- not yet
            # FILLED simply means this correlation_id isn't a candidate this
            # sweep, never an error.
            return
        entry_price_raw = position["entry_avg_price"]
        open_raw = position["open_quantity"]
        if entry_price_raw is None or open_raw is None:
            return
        try:
            entry_price = Decimal(entry_price_raw)
            open_quantity = Decimal(open_raw)
        except InvalidOperation:
            return
        if (
            not entry_price.is_finite()
            or entry_price <= 0
            or not open_quantity.is_finite()
            or open_quantity <= 0
            or open_quantity != open_quantity.to_integral_value()
        ):
            return
        filled_quantity = int(open_quantity)
        contract = _contract_from_json(contract_json)
        levels = policy["takeProfitLevels"]
        stop_loss_percent = Decimal(policy["stopLossPercent"])
        if position["lifecycle_status"] == "CLOSING":
            coverage_by_level = {
                level["levelId"]: self._paired_protection_coverage(
                    correlation_id, level["levelId"]
                )
                for level in levels
            }
            covered = sum(coverage_by_level.values())
            uncovered = filled_quantity - covered
            if uncovered <= 0:
                return
            additions = largest_remainder_allocation(uncovered, levels)
            allocations = {
                level["levelId"]: coverage_by_level[level["levelId"]]
                + additions[level["levelId"]]
                for level in levels
            }
        else:
            allocations = largest_remainder_allocation(filled_quantity, levels)

        for level in levels:
            level_id = level["levelId"]
            target_quantity = allocations[level_id]
            oca_group = protection_oca_group(correlation_id, level_id)
            # Establish downside protection before placing its take-profit
            # counterpart. A definitive/ambiguous stop failure must never
            # leave a profit-taking SELL working by itself.
            self._ensure_stop_loss_leg(
                correlation_id=correlation_id,
                level_id=level_id,
                oca_group=oca_group,
                target_quantity=target_quantity,
                contract=contract,
                entry_price=entry_price,
                stop_loss_percent=stop_loss_percent,
            )
            stop_family = self.protection_ledger.legs(
                correlation_id, role="STOP_LOSS", level_id=level_id
            )
            submitted_stop_quantity = sum(
                int(Decimal(row["quantity"]))
                for row in stop_family
                if row["status"] == "SUBMITTED"
            )
            if submitted_stop_quantity < target_quantity:
                continue
            self._ensure_take_profit_leg(
                correlation_id=correlation_id,
                level=level,
                oca_group=oca_group,
                target_quantity=target_quantity,
                contract=contract,
                entry_price=entry_price,
            )

    def _ensure_take_profit_leg(
        self,
        *,
        correlation_id: str,
        level: dict[str, str],
        oca_group: str,
        target_quantity: int,
        contract: QualifiedContract,
        entry_price: Decimal,
    ) -> None:
        level_id = level["levelId"]
        trigger_percent = Decimal(level["triggerPercent"])

        def build_price(rules: tuple) -> tuple[None, Decimal]:
            raw_limit = entry_price * (Decimal("1") + trigger_percent / Decimal("100"))
            increment = applicable_increment(raw_limit, rules)
            # ROUND_CEILING per the design review: a sell limit rounded down
            # would leave money on the table versus the intended target.
            return None, round_to_tick(raw_limit, increment, upward=True)

        self._ensure_leg_family(
            correlation_id=correlation_id,
            role="TAKE_PROFIT",
            level_id=level_id,
            oca_group=oca_group,
            target_quantity=target_quantity,
            contract=contract,
            protection_id_for=lambda index: take_profit_protection_id(correlation_id, level_id, index=index),
            order_ref=protection_order_ref(correlation_id, level_id, "TAKE_PROFIT"),
            build_price=build_price,
        )

    def _ensure_stop_loss_leg(
        self,
        *,
        correlation_id: str,
        level_id: str,
        oca_group: str,
        target_quantity: int,
        contract: QualifiedContract,
        entry_price: Decimal,
        stop_loss_percent: Decimal,
    ) -> None:
        def build_price(rules: tuple) -> tuple[Decimal, Decimal]:
            raw_trigger = entry_price * (Decimal("1") - stop_loss_percent / Decimal("100"))
            trigger_increment = applicable_increment(raw_trigger, rules)
            # Round down/away from triggering early.
            trigger_price = round_to_tick(raw_trigger, trigger_increment, upward=False)
            # No live bid exists yet (the trigger hasn't happened) -- reuse
            # the same slippage-cap constants marketable_limit() uses for a
            # SELL, applied against the tick-valid trigger price itself.
            limit_price = self._stop_limit_from_trigger(trigger_price, rules)
            return trigger_price, limit_price

        self._ensure_leg_family(
            correlation_id=correlation_id,
            role="STOP_LOSS",
            # level_id is intentionally NOT stored in the STOP_LOSS row's own
            # level_id column (schema contract: nullable, TAKE_PROFIT only) --
            # it is only used here to compute a per-slice-unique
            # protection_id/order_ref and to look up this slice's family via
            # its shared oca_group with the paired TAKE_PROFIT leg.
            level_id=level_id,
            oca_group=oca_group,
            target_quantity=target_quantity,
            contract=contract,
            protection_id_for=lambda index: stop_loss_protection_id(correlation_id, level_id, index=index),
            order_ref=protection_order_ref(correlation_id, level_id, "STOP_LOSS"),
            build_price=build_price,
        )

    def _stop_limit_from_trigger(self, trigger_price: Decimal, rules: tuple) -> Decimal:
        """Shared slippage-cushion limit-price derivation for a stop-loss
        leg's trigger price. Reused for both initial placement
        (_ensure_stop_loss_leg, Phase 3) and a management transition's
        in-place modify (_ensure_one_transition, Phase 4:
        MOVE_STOP_TO_BREAKEVEN / TRAIL_FRESH_BID) -- exactly the same
        max_slippage_dollars/max_slippage_percent cushion either way."""
        slippage = min(self.config.max_slippage_dollars, trigger_price * self.config.max_slippage_percent)
        raw_limit = trigger_price - slippage
        if raw_limit <= 0:
            raise ExecutionBlocked(
                "PROTECTION_STOP_LIMIT_FLOOR_INVALID",
                "Stop slippage cushion produces a non-positive limit price",
            )
        limit_increment = applicable_increment(raw_limit, rules)
        limit_price = round_to_tick(raw_limit, limit_increment, upward=False)
        if limit_price > trigger_price:
            raise ExecutionBlocked(
                "PROTECTION_STOP_LIMIT_ABOVE_TRIGGER",
                "Stop limit price must not exceed the stop trigger price",
            )
        return limit_price

    def _ensure_leg_family(
        self,
        *,
        correlation_id: str,
        role: str,
        level_id: str,
        oca_group: str,
        target_quantity: int,
        contract: QualifiedContract,
        protection_id_for: Callable[[int], str],
        order_ref: str,
        build_price: Callable[[tuple], tuple[Decimal | None, Decimal]],
    ) -> None:
        existing = self.protection_ledger.legs(
            correlation_id,
            role=role,
            level_id=level_id,
        )
        # Fail closed: an ambiguous or (defensively) still-in-flight sibling
        # for this exact slice blocks any further action here until a future
        # reconciliation pass resolves it -- never place a second order while
        # a prior one's outcome is unknown.
        if any(row["status"] in ("SUBMISSION_UNKNOWN", "SUBMITTING") for row in existing):
            return
        resumable = [row for row in existing if row["status"] == "PENDING_FILL_CONFIRMATION"]
        if resumable:
            # A prior pass crashed after claim_leg() but before the broker
            # call. Resume the exact same durable row/quantity rather than
            # computing a fresh top-up -- there should only ever be one,
            # since claim -> evidence -> broker call all happen synchronously
            # within one _execution_lock-held pass.
            for row in resumable:
                self._submit_protection_leg(
                    protection_id=row["protection_id"],
                    correlation_id=correlation_id,
                    role=role,
                    contract=contract,
                    quantity=int(Decimal(row["quantity"])),
                    oca_group=row["oca_group"],
                    order_ref=order_ref,
                    build_price=build_price,
                )
            return
        if target_quantity <= 0:
            if not existing:
                self.protection_ledger.mark_skipped_zero_allocation(
                    protection_id_for(1),
                    correlation_id=correlation_id,
                    role=role,
                    level_id=level_id if role == "TAKE_PROFIT" else None,
                    oca_group=oca_group,
                )
            return
        # Only a still-working order covers current open quantity. FILLED is
        # historical execution evidence, not live protection; excluding it
        # lets a late entry fill rebuild coverage after an earlier slice exit.
        committed = self._submitted_protection_coverage(
            correlation_id=correlation_id, role=role, level_id=level_id
        )
        delta = target_quantity - committed
        if delta <= 0:
            return  # Already fully covered this sweep; never shrinks.
        next_index = len(existing) + 1
        protection_id = protection_id_for(next_index)
        effective_oca_group, submit_quantity = self._protection_pairing_slot(
            correlation_id=correlation_id,
            role=role,
            level_id=level_id,
            own_rows=existing,
            requested_quantity=delta,
        )
        claim = self.protection_ledger.claim_leg(
            protection_id,
            correlation_id=correlation_id,
            role=role,
            level_id=level_id if role == "TAKE_PROFIT" else None,
            oca_group=effective_oca_group,
            quantity=submit_quantity,
        )
        if not claim.claimed:
            return  # Idempotent no-op: some other pass already claimed it.
        self._submit_protection_leg(
            protection_id=protection_id,
            correlation_id=correlation_id,
            role=role,
            contract=contract,
            quantity=submit_quantity,
            oca_group=effective_oca_group,
            order_ref=order_ref,
            build_price=build_price,
        )

    def _protection_pairing_slot(
        self,
        *,
        correlation_id: str,
        role: str,
        level_id: str,
        own_rows: list[dict[str, Any]],
        requested_quantity: int,
    ) -> tuple[str, int]:
        """Choose an OCA group that preserves exact TP/stop slice pairing.

        The two roles are submitted in separate broker calls and can fail
        independently. A recovery row therefore cannot derive its OCA group
        from its own row index: a prior BLOCKED row on only one side would
        shift the indexes and create an orphan order. First fill any
        submitted counterpart quantity not yet paired on this side; only
        then allocate a new deterministic group.
        """
        counterpart_role = "STOP_LOSS" if role == "TAKE_PROFIT" else "TAKE_PROFIT"
        counterpart_rows = self.protection_ledger.legs(
            correlation_id, role=counterpart_role, level_id=level_id
        )
        take_profit_by_group, stop_loss_by_group = (
            self._normalized_submitted_protection_by_group(
                correlation_id, level_id
            )
        )
        if role == "TAKE_PROFIT":
            own_by_group = take_profit_by_group
            counterpart_by_group = stop_loss_by_group
        else:
            own_by_group = stop_loss_by_group
            counterpart_by_group = take_profit_by_group
        for row in counterpart_rows:
            group = row["oca_group"]
            deficit = counterpart_by_group.get(group, 0) - own_by_group.get(group, 0)
            if deficit > 0:
                return group, min(requested_quantity, deficit)

        used_groups = {
            row["oca_group"] for row in (*own_rows, *counterpart_rows) if row.get("oca_group")
        }
        pair_index = 1
        while True:
            group = protection_oca_group(
                correlation_id, level_id, index=pair_index
            )
            if group not in used_groups:
                return group, requested_quantity
            pair_index += 1

    def _raw_submitted_protection_by_group(
        self, correlation_id: str, *, role: str, level_id: str
    ) -> dict[str, int]:
        totals: dict[str, int] = {}
        for row in self.protection_ledger.legs(
            correlation_id, role=role, level_id=level_id
        ):
            if row["status"] != "SUBMITTED":
                continue
            quantity = Decimal(str(row["quantity"]))
            executed = Decimal("0")
            order_ref = row.get("order_ref")
            broker_order_id = row.get("broker_order_id")
            perm_id = row.get("perm_id")
            if order_ref and (perm_id is not None or broker_order_id):
                try:
                    executions = self.ledger.executions_for_order_identity(
                        order_ref=order_ref,
                        perm_id=_to_order_id(perm_id) if perm_id is not None else None,
                        order_id=_to_order_id(broker_order_id) if broker_order_id else None,
                    )
                    for execution in executions:
                        if execution.get("side") == "SLD":
                            executed += Decimal(str(execution["shares"]))
                except (InvalidOperation, TypeError, ValueError):
                    # Keep the full submitted reservation when execution
                    # evidence is malformed; over-reserving blocks new exits,
                    # whereas understating it could create a short.
                    executed = Decimal("0")
            remaining = max(quantity - executed, Decimal("0"))
            if remaining != remaining.to_integral_value():
                continue
            group = row["oca_group"]
            totals[group] = totals.get(group, 0) + int(remaining)
        return totals

    def _normalized_submitted_protection_by_group(
        self, correlation_id: str, level_id: str
    ) -> tuple[dict[str, int], dict[str, int]]:
        """Return current TP/stop reservations after OCA type-2 reduction.

        Only the executing leg has broker executions; its paired order is
        proportionally reduced without its own fill. Capping both sides of a
        paired group to the smaller remaining quantity reconstructs that
        broker behavior without treating the original ledger quantity as
        still working.
        """
        take_profit = self._raw_submitted_protection_by_group(
            correlation_id, role="TAKE_PROFIT", level_id=level_id
        )
        stop_loss = self._raw_submitted_protection_by_group(
            correlation_id, role="STOP_LOSS", level_id=level_id
        )
        for group in take_profit.keys() & stop_loss.keys():
            paired = min(take_profit[group], stop_loss[group])
            take_profit[group] = paired
            stop_loss[group] = paired
        return take_profit, stop_loss

    def _submitted_protection_coverage(
        self, *, correlation_id: str, role: str, level_id: str
    ) -> int:
        take_profit, stop_loss = self._normalized_submitted_protection_by_group(
            correlation_id, level_id
        )
        return sum(take_profit.values() if role == "TAKE_PROFIT" else stop_loss.values())

    def _paired_protection_coverage(
        self, correlation_id: str, level_id: str
    ) -> int:
        take_profit, stop_loss = self._normalized_submitted_protection_by_group(
            correlation_id, level_id
        )
        return sum(
            min(take_profit[group], stop_loss[group])
            for group in take_profit.keys() & stop_loss.keys()
        )

    def _submit_protection_leg(
        self,
        *,
        protection_id: str,
        correlation_id: str,
        role: str,
        contract: QualifiedContract,
        quantity: int,
        oca_group: str,
        order_ref: str,
        build_price: Callable[[tuple], tuple[Decimal | None, Decimal]],
    ) -> None:
        # Price/market-rule computation happens before any durable evidence
        # commit, so a failure here leaves the row in PENDING_FILL_CONFIRMATION
        # (never SUBMITTING) -- it must be resolved via mark_blocked_pending(),
        # not finish(), which only ever transitions a SUBMITTING row.
        try:
            rules = self._verified_market_rule(contract)
            trigger_price, limit_price = build_price(rules)
        except (ExecutionBlocked, SelectionError) as error:
            self.protection_ledger.mark_blocked_pending(
                protection_id, result={"status": "BLOCKED", "code": error.code, "message": str(error)}
            )
            return
        except BrokerDefinitiveError as error:
            body = {"status": "BLOCKED", "code": error.code, "message": str(error)}
            if error.broker_code is not None:
                body["brokerErrorCode"] = error.broker_code
            self.protection_ledger.mark_blocked_pending(protection_id, result=body)
            return
        except Exception:
            logger.exception("Unexpected error while pricing protection leg %s", protection_id)
            self.protection_ledger.mark_blocked_pending(
                protection_id, result={"status": "BLOCKED", "code": "PROTECTION_PRE_SUBMIT_INTERNAL_FAILURE"}
            )
            return

        broker_call_started = False
        try:
            self.protection_ledger.record_broker_call_evidence(
                protection_id,
                trigger_price=str(trigger_price) if trigger_price is not None else None,
                limit_price=str(limit_price),
                order_ref=order_ref,
            )
            broker_call_started = True
            if role == "TAKE_PROFIT":
                request = LimitOrderRequest(
                    account=self.config.selected_account,
                    contract=contract,
                    action="SELL",
                    quantity=quantity,
                    limit_price=limit_price,
                    tif="GTC",
                    outside_rth=False,
                    order_ref=order_ref,
                    oca_group=oca_group,
                    # Proportionally reduce the paired stop when a take-profit
                    # partially executes. OCA type 1 would cancel the stop on
                    # the first partial share and leave the residual naked.
                    oca_type=2,
                )
                acknowledgement = self.transport.place_limit_order(request)
            else:
                request = StopLimitOrderRequest(
                    account=self.config.selected_account,
                    contract=contract,
                    action="SELL",
                    quantity=quantity,
                    trigger_price=trigger_price,
                    limit_price=limit_price,
                    tif="GTC",
                    outside_rth=False,
                    order_ref=order_ref,
                    oca_group=oca_group,
                    oca_type=2,
                )
                acknowledgement = self.transport.place_stop_limit_order(request)
            self.protection_ledger.finish(
                protection_id,
                status="SUBMITTED",
                result={
                    "status": "SUBMITTED",
                    "correlationId": correlation_id,
                    "brokerOrderId": str(acknowledgement.order_id),
                    "permId": acknowledgement.perm_id,
                    "ocaGroup": acknowledgement.oca_group,
                    "rawBrokerStatus": acknowledgement.raw_status,
                },
                broker_order_id=str(acknowledgement.order_id),
                perm_id=acknowledgement.perm_id,
            )
        except BrokerDefinitiveError as error:
            body = {"status": "BLOCKED", "code": error.code, "message": str(error)}
            if error.broker_code is not None:
                body["brokerErrorCode"] = error.broker_code
            self.protection_ledger.finish(protection_id, status="BLOCKED", result=body)
        except BrokerAmbiguousError as error:
            self.protection_ledger.finish(
                protection_id,
                status="SUBMISSION_UNKNOWN",
                result={
                    "status": "SUBMISSION_UNKNOWN",
                    "code": "PROTECTION_SUBMISSION_UNKNOWN",
                    "underlyingCode": error.code,
                },
            )
        except Exception:
            logger.exception("Unexpected error while placing protection leg %s", protection_id)
            if broker_call_started:
                self.protection_ledger.finish(
                    protection_id,
                    status="SUBMISSION_UNKNOWN",
                    result={"status": "SUBMISSION_UNKNOWN", "code": "PROTECTION_SUBMISSION_UNKNOWN"},
                )
            else:
                self.protection_ledger.finish(
                    protection_id,
                    status="BLOCKED",
                    result={"status": "BLOCKED", "code": "PROTECTION_PRE_SUBMIT_INTERNAL_FAILURE"},
                )

    # ---- management transitions (Phase 4): MOVE_STOP_TO_BREAKEVEN /
    # TRAIL_FRESH_BID reactions to a confirmed take-profit fill ------------
    #
    # Level-triggered, exactly like ensure_protection(): called every
    # periodic sweep (see __main__.py, after ensure_protection()) for every
    # FILLED + APP_MANAGED correlation_id, and always safe/idempotent to call
    # again -- a transition already APPLIED/FAILED_UNKNOWN is a pure no-op, so
    # a fill landing in the gap between two sweeps, or across a restart, is
    # still noticed on the next pass. Never called from a broker callback
    # thread; always under the same _execution_lock guarding entry/close
    # submission and ensure_protection().

    def reconcile_protection_legs(self) -> dict[str, int]:
        """Resolve working protection legs against broker execution evidence.

        H7. Nothing ever moved a protection leg off SUBMITTED: the reviewed
        session held 18 SUBMITTED legs against 9 CLOSED positions, so the
        ledger could not answer "is this position actually still protected?"
        and the operator-facing protection status was permanently overstated.

        Strictly evidence-driven, in both directions:

          * FILLED requires broker_executions rows for that leg's own
            order_ref.
          * CANCELLED requires a confirmed FILLED sibling in the same OCA
            group -- one-cancels-all is a broker guarantee, so the sibling's
            fill *is* the cancellation evidence.

        A leg that has merely vanished from the open-order list is left
        untouched: absence is equally consistent with a fill and a cancel, and
        guessing would let the app claim protection was removed (or that a
        take-profit filled) with no broker truth behind it.
        """
        if self.ledger is None or self.protection_ledger is None:
            return {"filled": 0, "cancelled": 0}
        # Runs on the reconciliation thread, which is now independent from
        # the dedicated synthetic-stop-supervision thread (see __main__.py).
        # Before that split the two always ran sequentially on one thread, so
        # this method's read/mutate pass over protection_ledger never
        # overlapped with run_synthetic_stop_supervisor()'s. Taking the same
        # _execution_lock here restores that mutual exclusion rather than
        # letting the two threads race the same ledger state concurrently.
        with self._execution_lock:
            return self._reconcile_protection_legs_locked()

    def _reconcile_protection_legs_locked(self) -> dict[str, int]:
        filled_count = 0
        cancelled_count = 0
        filled_by_oca: dict[str, str] = {}
        for leg in self.protection_ledger.working_legs():
            order_ref = leg.get("order_ref")
            broker_order_id = leg.get("broker_order_id")
            perm_id = leg.get("perm_id")
            if not order_ref or (perm_id is None and not broker_order_id):
                continue
            try:
                order_id = _to_order_id(broker_order_id) if broker_order_id else None
                normalized_perm_id = _to_order_id(perm_id) if perm_id is not None else None
                target_quantity = Decimal(str(leg["quantity"]))
            except (InvalidOperation, TypeError, ValueError):
                continue
            executions = self.ledger.executions_for_order_identity(
                order_ref=order_ref,
                perm_id=normalized_perm_id,
                order_id=order_id,
            )
            if not executions:
                continue
            cumulative_shares = Decimal("0")
            valid_execution_evidence = True
            for row in executions:
                try:
                    shares = Decimal(str(row["shares"]))
                except (InvalidOperation, TypeError, ValueError):
                    valid_execution_evidence = False
                    break
                if (
                    row.get("side") != "SLD"
                    or not shares.is_finite()
                    or shares <= 0
                ):
                    valid_execution_evidence = False
                    break
                cumulative_shares += shares
            if (
                not valid_execution_evidence
                or not target_quantity.is_finite()
                or target_quantity <= 0
                or cumulative_shares < target_quantity
            ):
                continue
            if self.protection_ledger.mark_filled(
                leg["protection_id"],
                execution_evidence={
                    "resolvedBy": "BROKER_EXECUTION_EVIDENCE",
                    "execIds": sorted(str(row["exec_id"]) for row in executions),
                    "cumulativeShares": str(cumulative_shares),
                },
            ):
                filled_count += 1
            if leg.get("oca_group"):
                filled_by_oca[leg["oca_group"]] = leg["protection_id"]

        for leg in self.protection_ledger.working_legs():
            oca_group = leg.get("oca_group")
            sibling = filled_by_oca.get(oca_group) if oca_group else None
            if not sibling or sibling == leg["protection_id"]:
                continue
            if self._broker_guarantees_oca():
                # unchanged. One-cancels-all is a broker guarantee, so
                # the sibling's confirmed fill *is* the cancellation evidence.
                if self.protection_ledger.mark_cancelled_by_oca(
                    leg["protection_id"], filled_sibling_id=sibling
                ):
                    cancelled_count += 1
                continue
            # Robinhood: nobody cancelled anything. The paired leg is still
            # live (or, for a synthetic stop, still armed in this ledger) and
            # must be actively resolved. An ambiguous outcome lands in
            # CANCEL_UNKNOWN, which has_unresolved_cancel_unknown() already
            # uses to block further close/flatten on that contract.
            if self._cancel_protection_leg_on_sibling_fill(leg, filled_sibling_id=sibling):
                cancelled_count += 1
        return {"filled": filled_count, "cancelled": cancelled_count}

    def _broker_guarantees_oca(self) -> bool:
        """Robinhood has no OCO/OCA of any kind. Every OCA-derived
        inference in this engine is gated on this."""
        return False

    def _cancel_protection_leg_on_sibling_fill(
        self, leg: dict[str, Any], *, filled_sibling_id: str
    ) -> bool:
        """Actively cancel a protection leg whose OCA sibling just filled, at
        a broker with no one-cancels-all.

        Reuses the existing record_cancel_intent / finish_cancel_confirmed /
        finish_cancel_unknown machinery verbatim (durable intent before the
        broker call; ambiguity recorded, never guessed). Unlike
        _cancel_protection_leg, this never raises out: it runs inside the
        periodic reconciliation sweep, where one unresolvable leg must not
        abort the whole pass.
        """
        protection_id = leg["protection_id"]
        broker_order_id = leg.get("broker_order_id")
        synthetic = self._is_synthetic_stop(leg)
        if synthetic and leg.get("synthetic_status") in ("FIRING", "FIRE_UNKNOWN"):
            # A synthetic stop whose real SELL is in flight or ambiguous is
            # already unresolved and already blocking; attempting a cancel
            # here would guess at an order id that may not exist.
            logger.warning(
                "Protection leg %s has an in-flight/ambiguous synthetic-stop fire; leaving it unresolved "
                "rather than assuming the sibling fill cancelled it", protection_id,
            )
            return False
        cancel_target = leg.get("synthetic_order_id") or broker_order_id
        if not cancel_target:
            logger.warning(
                "Protection leg %s has no broker order id to cancel after sibling %s filled",
                protection_id, filled_sibling_id,
            )
            return False
        try:
            self.protection_ledger.record_cancel_intent(protection_id)
        except RuntimeError:
            return False  # already resolved or a cancel already attempted.
        try:
            acknowledgement = self.transport.cancel_order(_to_order_id(cancel_target))
        except BrokerAmbiguousError:
            self.protection_ledger.finish_cancel_unknown(protection_id)
            logger.warning(
                "Cancelling protection leg %s after sibling %s filled is ambiguous; further close/flatten "
                "on this contract is blocked until reconciled", protection_id, filled_sibling_id,
            )
            return False
        except Exception:
            logger.exception("Unexpected error while cancelling protection leg %s on sibling fill", protection_id)
            self.protection_ledger.finish_cancel_unknown(protection_id)
            return False
        self.protection_ledger.finish_cancel_confirmed(
            protection_id, broker_raw_status=acknowledgement.raw_status
        )
        if synthetic:
            # Belt and braces: the leg is now CANCELLED so synthetic_armed_legs()
            # already excludes it, but retiring the trigger explicitly makes the
            # disarm auditable rather than implied.
            self.protection_ledger.retire_synthetic_stop(
                protection_id, reason=f"OCA_SIBLING_FILLED:{filled_sibling_id}"
            )
        return True

    # ---- synthetic stop supervisor (Phase 6: Robinhood) ------------------

    def run_synthetic_stop_supervisor(self) -> dict[str, int]:
        """Evaluate every armed synthetic stop against a fresh option bid and
        fire the ones whose trigger is breached.

        Robinhood has no option stop order, so this is the entire stop-loss
        mechanism. Called by the dedicated low-latency supervision loop.

        Discipline, identical to every other broker side effect here:

          * The resting trigger is ``broker_protection_orders.trigger_price``,
            durably committed before the leg was ever acknowledged.
          * A fire records durable intent (``record_synthetic_fire_intent``)
            *before* the broker call; a crash in between sweeps to
            ``FIRE_UNKNOWN`` on restart and is never replayed.
          * A stop that cannot obtain a fresh quote never fires and is never
            dropped -- it stays armed with a recorded blocking reason.
          * The SELL is reduce-only: capped at the broker's own verified long
            quantity for the contract.
        """
        result = {"evaluated": 0, "fired": 0, "blocked": 0}
        if self.protection_ledger is None or self._broker_guarantees_oca():
            return result
        with self._execution_lock:
            market_cache: dict[int, tuple[Decimal, tuple[Any, ...], datetime]] = {}
            # Reduce-only capping (below) reads the broker's reported long
            # quantity fresh per leg, but a SELL submitted for one leg is not
            # guaranteed to be reflected in that broker read before a sibling
            # leg on the *same* contract is evaluated later in this same
            # sweep. Tracking how much this sweep has already committed to
            # sell per contract prevents two legs from each independently
            # selling up to the full pre-fill quantity.
            reserved_quantity: dict[int, int] = {}
            for leg in self.protection_ledger.synthetic_armed_legs():
                result["evaluated"] += 1
                outcome = self._evaluate_synthetic_stop(
                    leg, market_cache=market_cache, reserved_quantity=reserved_quantity
                )
                if outcome == "FIRED":
                    result["fired"] += 1
                elif outcome == "BLOCKED":
                    result["blocked"] += 1
        return result

    def _evaluate_synthetic_stop(
        self,
        leg: dict[str, Any],
        *,
        market_cache: dict[int, tuple[Decimal, tuple[Any, ...], datetime]] | None = None,
        reserved_quantity: dict[int, int] | None = None,
    ) -> str:
        protection_id = leg["protection_id"]
        trigger_raw = leg.get("trigger_price")
        try:
            trigger_price = Decimal(str(trigger_raw))
            quantity = int(Decimal(str(leg["quantity"])))
        except (InvalidOperation, TypeError, ValueError):
            self.protection_ledger.note_synthetic_stop_blocked(
                protection_id, reason="SYNTHETIC_STOP_TRIGGER_UNREADABLE"
            )
            return "BLOCKED"
        if not trigger_price.is_finite() or trigger_price <= 0 or quantity <= 0:
            self.protection_ledger.note_synthetic_stop_blocked(
                protection_id, reason="SYNTHETIC_STOP_TRIGGER_INVALID"
            )
            return "BLOCKED"

        evidence = self.registry.submission_evidence(leg["correlation_id"])
        contract_json = evidence["contract"] if evidence else None
        if not contract_json:
            self.protection_ledger.note_synthetic_stop_blocked(
                protection_id, reason="SYNTHETIC_STOP_CONTRACT_UNAVAILABLE"
            )
            return "BLOCKED"
        contract = _contract_from_json(contract_json)

        # Fresh quote or nothing. A stale/absent quote must never fire a stop
        # and must never silently drop it.
        try:
            snapshot = market_cache.get(contract.con_id) if market_cache is not None else None
            if snapshot is not None:
                _cached_bid, _cached_rules, fetched_at = snapshot
                # A snapshot cached earlier in this sweep is only usable for a
                # later leg while it is still within the freshness window at
                # the moment of *this* leg's use -- reusing it unconditionally
                # for the rest of the sweep could silently fire (or fail to
                # fire) on a bid older than max_quote_age.
                if (self._now() - fetched_at).total_seconds() > self.config.max_quote_age.total_seconds():
                    snapshot = None
            if snapshot is None:
                snapshot = (self._fresh_option_bid(contract), tuple(self._verified_market_rule(contract)), self._now())
                if market_cache is not None:
                    market_cache[contract.con_id] = snapshot
            bid, rules, _fetched_at = snapshot
        except (SelectionError, ExecutionBlocked, BrokerDefinitiveError, BrokerAmbiguousError) as error:
            self.protection_ledger.note_synthetic_stop_blocked(
                protection_id, reason=f"SYNTHETIC_STOP_QUOTE_UNAVAILABLE:{getattr(error, 'code', 'UNKNOWN')}"
            )
            return "BLOCKED"
        except Exception:
            logger.exception("Unexpected error while quoting synthetic stop %s", protection_id)
            self.protection_ledger.note_synthetic_stop_blocked(
                protection_id, reason="SYNTHETIC_STOP_QUOTE_INTERNAL_FAILURE"
            )
            return "BLOCKED"

        if bid > trigger_price:
            return "ARMED"  # not breached -- nothing to do this sweep.

        # Reduce-only: never sell more than the broker itself reports long.
        try:
            long_quantity = self._broker_long_quantity(contract)
        except Exception:
            logger.exception("Unexpected error while reading positions for synthetic stop %s", protection_id)
            self.protection_ledger.note_synthetic_stop_blocked(
                protection_id, reason="SYNTHETIC_STOP_POSITION_UNAVAILABLE"
            )
            return "BLOCKED"
        if long_quantity <= 0:
            # Positive broker evidence that there is nothing left to sell.
            # Retiring this app's own local trigger is not a claim that any
            # broker order was cancelled -- none ever existed.
            self.protection_ledger.retire_synthetic_stop(
                protection_id, reason="SYNTHETIC_STOP_NO_LONG_QUANTITY"
            )
            return "BLOCKED"
        # A prior leg on this same contract, evaluated earlier in this same
        # sweep, may have already committed to selling out of this exact
        # long_quantity -- its SELL is not guaranteed to be reflected in the
        # broker's reported position yet. Subtract what this sweep has
        # already reserved so two legs on one contract can never each
        # independently sell up to the full pre-fill quantity.
        already_reserved = reserved_quantity.get(contract.con_id, 0) if reserved_quantity is not None else 0
        available_quantity = int(long_quantity) - already_reserved
        if available_quantity <= 0:
            self.protection_ledger.note_synthetic_stop_blocked(
                protection_id, reason="SYNTHETIC_STOP_QUANTITY_RESERVED_THIS_SWEEP"
            )
            return "BLOCKED"
        sell_quantity = min(quantity, available_quantity)
        if reserved_quantity is not None:
            # Reserved regardless of whether the broker call below ultimately
            # succeeds, fails, or returns SUBMISSION_UNKNOWN -- an ambiguous
            # outcome must not free this quantity back up for a sibling leg
            # to also claim within the same sweep. The next sweep re-reads
            # broker evidence fresh and starts a new reservation from zero.
            reserved_quantity[contract.con_id] = already_reserved + sell_quantity

        try:
            limit_price = marketable_limit(
                action="SELL",
                bid=bid,
                ask=bid,
                rules=rules,
                max_slippage_dollars=self.config.max_slippage_dollars,
                max_slippage_percent=self.config.max_slippage_percent,
            )
        except SelectionError as error:
            self.protection_ledger.note_synthetic_stop_blocked(
                protection_id, reason=f"SYNTHETIC_STOP_LIMIT_UNAVAILABLE:{error.code}"
            )
            return "BLOCKED"

        # Durable intent before the broker call.
        try:
            self.protection_ledger.record_synthetic_fire_intent(protection_id)
        except RuntimeError:
            return "ARMED"  # concurrently resolved by another path -- never fire twice.
        request = LimitOrderRequest(
            account=self.config.selected_account,
            contract=contract,
            action="SELL",
            quantity=sell_quantity,
            limit_price=limit_price,
            tif="DAY",
            outside_rth=False,
            order_ref=leg["order_ref"],
        )
        try:
            acknowledgement = self.transport.place_limit_order(request)
        except BrokerDefinitiveError as error:
            self.protection_ledger.finish_synthetic_fire_blocked(
                protection_id, reason=f"SYNTHETIC_STOP_REJECTED:{error.code}"
            )
            logger.error("Synthetic stop %s was definitively rejected by the broker: %s", protection_id, error)
            return "BLOCKED"
        except BrokerAmbiguousError as error:
            self.protection_ledger.finish_synthetic_fire_unknown(
                protection_id, reason=f"SYNTHETIC_STOP_SUBMISSION_UNKNOWN:{error.code}"
            )
            return "BLOCKED"
        except Exception:
            logger.exception("Unexpected error while firing synthetic stop %s", protection_id)
            self.protection_ledger.finish_synthetic_fire_unknown(
                protection_id, reason="SYNTHETIC_STOP_SUBMISSION_UNKNOWN"
            )
            return "BLOCKED"
        self.protection_ledger.finish_synthetic_fire_confirmed(
            protection_id,
            broker_order_id=str(acknowledgement.order_id),
            raw_status=acknowledgement.raw_status,
        )
        logger.warning(
            "Synthetic stop %s fired: fresh bid %s breached trigger %s; SELL %d @ %s submitted as %s",
            protection_id, bid, trigger_price, sell_quantity, limit_price, acknowledgement.order_id,
        )
        return "FIRED"

    def _broker_long_quantity(self, contract: QualifiedContract) -> Decimal:
        account = self.config.selected_account
        return sum(
            (
                position.quantity
                for position in self.transport.positions(account)
                if position.account == account
                and position.contract.con_id == contract.con_id
                and position.quantity > 0
            ),
            Decimal("0"),
        )

    def stale_working_entries(self) -> list[dict[str, Any]]:
        """Working entry orders that have rested longer than the signal would allow.

        H7. One reviewed entry rested unfilled for 19m39s before filling --
        executing a signal the app itself would have rejected as expired four
        times over. Entries go out `tif="DAY"` with no cancel-if-unfilled
        logic anywhere.

        This surfaces the condition rather than cancelling automatically.
        Cancelling a resting entry is a new autonomous broker side effect on
        an order that may fill in the same instant, and AGENTS.md reserves
        that class of decision for the operator. The dashboard renders these
        as an active risk so the operator can act at the broker directly.
        """
        if self.ledger is None:
            return []
        ttl_seconds = self.config.max_signal_age.total_seconds()
        stale: list[dict[str, Any]] = []
        try:
            working = self.transport.working_orders(self.config.selected_account)
        except (BrokerDefinitiveError, BrokerAmbiguousError):
            return []
        for order in working:
            evidence = self.registry.submission_evidence_for_order_ref(getattr(order, "order_ref", ""))
            if evidence is None or (evidence.get("action") or "").startswith("CLOSE"):
                continue
            submitted_at = evidence.get("created_at")
            if not submitted_at:
                continue
            try:
                age = (self._now() - datetime.fromisoformat(submitted_at)).total_seconds()
            except (TypeError, ValueError):
                continue
            if age > ttl_seconds:
                stale.append({
                    "correlation_id": evidence.get("correlation_id"),
                    "order_ref": getattr(order, "order_ref", ""),
                    "age_seconds": int(age),
                    "ttl_seconds": int(ttl_seconds),
                })
        return stale

    def ensure_transitions(self, correlation_id: str) -> None:
        with self._execution_lock:
            self._ensure_transitions_locked(correlation_id)

    def _ensure_transitions_locked(self, correlation_id: str) -> None:
        if self.ledger is None or self.protection_ledger is None or self.transition_ledger is None:
            return
        evidence = self.registry.submission_evidence(correlation_id)
        if evidence is None or evidence["management_mode"] != "APP_MANAGED":
            return  # ENTRY_ONLY rows never get transitions.
        policy = evidence["management_policy"]
        contract_json = evidence["contract"]
        if not policy or not contract_json:
            return
        transitions = policy.get("transitions") or []
        if not transitions:
            return
        position = self.ledger.position_state(correlation_id)
        if position is None or position["lifecycle_status"] not in ("FILLED", "CLOSING"):
            return
        entry_price_raw = position["entry_avg_price"]
        if entry_price_raw is None:
            return
        try:
            entry_price = Decimal(entry_price_raw)
        except InvalidOperation:
            return
        if not entry_price.is_finite() or entry_price <= 0:
            return
        contract = _contract_from_json(contract_json)
        for spec in transitions:
            self._ensure_one_transition(
                correlation_id=correlation_id, spec=spec, entry_price=entry_price, contract=contract
            )

    def _ensure_one_transition(
        self,
        *,
        correlation_id: str,
        spec: dict[str, str],
        entry_price: Decimal,
        contract: QualifiedContract,
    ) -> None:
        after = spec["after"]
        action = spec["action"]
        tid = transition_id(correlation_id, after)
        existing = self.transition_ledger.get(tid)
        if existing is not None and existing["status"] in ("APPLYING", "APPLIED", "FAILED_UNKNOWN"):
            return  # already in flight or terminal -- never re-entered/retried automatically.

        tp_family = self.protection_ledger.legs(correlation_id, role="TAKE_PROFIT", level_id=after)
        if not tp_family:
            return  # ensure_protection() has not produced this level's family yet this sweep.

        if all(row["status"] == "SKIPPED_ZERO_ALLOCATION" for row in tp_family):
            # This level never received a real broker take-profit order (its
            # allocated quantity was zero) -- there is no fill to ever
            # confirm, so this transition can never legitimately fire.
            # Resolved to APPLIED immediately (a genuinely terminal, correct
            # state) rather than left PENDING and re-evaluated forever.
            claim = self.transition_ledger.ensure_pending(
                tid, correlation_id=correlation_id, after=after, action=action
            )
            if claim.row["status"] == "PENDING":
                self.transition_ledger.mark_inert(
                    tid,
                    details={
                        "reason": "TAKE_PROFIT_LEVEL_SKIPPED_ZERO_ALLOCATION",
                        "note": (
                            f"Take-profit level {after} never received a real broker order (its allocated "
                            "quantity rounded to zero) -- there is no fill to confirm, so this transition "
                            "can never fire. No stop was moved and no broker call was made."
                        ),
                    },
                )
            return

        if not self._take_profit_level_confirmed_filled(tp_family):
            return  # Not yet triggered this sweep -- not an error, just not a candidate yet.
        triggering_oca_groups = {
            row["oca_group"] for row in tp_family if row.get("oca_group")
        }

        claim = self.transition_ledger.ensure_pending(tid, correlation_id=correlation_id, after=after, action=action)
        row = claim.row
        if row["status"] != "PENDING":
            return  # A concurrent/previous pass already advanced this row past PENDING.

        try:
            rules = self._verified_market_rule(contract)
            if action == "MOVE_STOP_TO_BREAKEVEN":
                # Breakeven = the entry's own average fill price, tick-rounded
                # up so it can never trigger below true cost.
                new_trigger = round_to_tick(entry_price, applicable_increment(entry_price, rules), upward=True)
            else:
                fresh_bid = self._fresh_option_bid(contract)
                distance_percent = Decimal(spec["distancePercent"])
                raw_trigger = fresh_bid * (Decimal("1") - distance_percent / Decimal("100"))
                new_trigger = round_to_tick(raw_trigger, applicable_increment(raw_trigger, rules), upward=True)
            new_limit = self._stop_limit_from_trigger(new_trigger, rules)
        except (ExecutionBlocked, SelectionError) as error:
            # Pre-broker-call block (e.g. a stale/missing fresh quote for
            # TRAIL_FRESH_BID, or a market-rule failure): the row stays
            # PENDING for the next sweep and every existing stop leg is left
            # exactly as-is, untouched and still working -- the position must
            # never be left naked while waiting for evidence.
            self.transition_ledger.mark_pending_retry(tid, details={"reason": error.code, "message": str(error)})
            return

        eligible_legs = self._eligible_stop_legs_for_transition(
            correlation_id, triggering_oca_groups
        )

        if not self.transition_ledger.mark_applying(tid):
            return  # Lost a race with another pass (defensive; single-threaded in production).

        applied: list[str] = []
        skipped: list[dict[str, str]] = []
        for leg in eligible_legs:
            current_trigger = Decimal(leg["trigger_price"])
            if new_trigger <= current_trigger:
                # Ratchet-only: a recomputed trigger that would not improve on
                # the currently-resting trigger is a deliberate no-op -- never
                # calls the broker, and never loosens protection.
                skipped.append({"protectionId": leg["protection_id"], "reason": "RATCHET_NO_OP"})
                continue
            outcome = self._modify_stop_leg(leg, contract, new_trigger, new_limit)
            if outcome == "AMBIGUOUS":
                # Fail closed and stop processing further legs in this same
                # transition the moment one modify becomes ambiguous -- any
                # leg modified before this point keeps its (strictly better)
                # new trigger; nothing further is attempted this pass.
                self.transition_ledger.mark_failed_unknown(
                    tid,
                    details={
                        "reason": "PROTECTION_MODIFY_UNKNOWN",
                        "protectionId": leg["protection_id"],
                        "appliedLegs": applied,
                        "skippedLegs": skipped,
                    },
                )
                return
            if outcome == "MODIFIED":
                applied.append(leg["protection_id"])
            else:
                skipped.append({"protectionId": leg["protection_id"], "reason": outcome})

        self.transition_ledger.mark_applied(
            tid,
            details={
                "appliedLegs": applied,
                "skippedLegs": skipped,
                "newTrigger": str(new_trigger),
                "newLimit": str(new_limit),
            },
        )

    def _take_profit_level_confirmed_filled(self, tp_family: list[dict[str, Any]]) -> bool:
        """A take-profit leg counts as filled only when its broker_protection_
        orders row is backed by matching broker_executions evidence for its
        exact order_ref (Phase 2's order_ref-keyed matching,
        ExecutionLedger.executions_for_order_ref) -- never from a raw order-
        status string alone (e.g. an order simply disappearing from
        working_orders(), which is equally true of a cancellation)."""
        for row in tp_family:
            if row["status"] not in COMMITTED_STATUSES:  # only a genuinely placed/filled leg can have fills.
                continue
            order_ref = row["order_ref"]
            if not order_ref:
                continue
            if self.ledger.executions_for_order_ref(order_ref):
                return True
        return False

    def _eligible_stop_legs_for_transition(
        self, correlation_id: str, triggering_oca_groups: set[str]
    ) -> list[dict[str, Any]]:
        """Every other stop-loss leg of this correlation_id that is still
        working: not the just-triggered level's own paired stop (already
        OCA-cancelled broker-side by its sibling take-profit fill -- same
        oca_group), not already flagged from a prior ambiguous modify
        (never automatically retried), and confirmed still resting at the broker
        via a fresh working_orders() read (the broker's own live truth is
        authoritative for "is this order still working" -- a filled or
        OCA-cancelled order is equally absent from this list, and this
        function only needs the boolean, not which)."""
        working_order_ids = {
            order.order_id for order in self.transport.working_orders(self.config.selected_account)
        }
        eligible = []
        for row in self.protection_ledger.legs_for_correlation(correlation_id):
            if (
                row["role"] != "STOP_LOSS"
                or row["oca_group"] in triggering_oca_groups
            ):
                continue
            if row["status"] != "SUBMITTED":
                continue  # never truly placed (BLOCKED/SKIPPED_ZERO_ALLOCATION/etc) -- nothing to modify.
            if row["modify_status"] == "MODIFY_UNKNOWN":
                continue  # already ambiguous from a prior modify -- never retried automatically.
            broker_order_id = row["broker_order_id"]
            if not broker_order_id:
                continue
            if self._is_synthetic_stop(row):
                # A synthetic (app-triggered) stop never appears in
                # working_orders() -- there is no broker order. Its liveness
                # is this ledger row itself, and it is still armed here (the
                # status/cancel_status checks above already excluded a
                # resolved leg), so it remains eligible for a
                # breakeven/trail trigger move. Without this, every
                # management transition would be silently inert on
                # Robinhood.
                if row["synthetic_status"] not in (None, "ARMED"):
                    continue  # already firing/fired/retired -- not a resting trigger.
                eligible.append(row)
                continue
            if _to_order_id(broker_order_id) not in working_order_ids:
                continue  # filled or OCA-cancelled -- nothing to modify.
            eligible.append(row)
        return eligible

    @staticmethod
    def _is_synthetic_stop(leg: dict[str, Any]) -> bool:
        broker_order_id = leg.get("broker_order_id") or ""
        return str(broker_order_id).startswith(SYNTHETIC_STOP_ORDER_ID_PREFIX)

    def _fresh_option_bid(self, contract: QualifiedContract) -> Decimal:
        """Identical freshness gate to every other quote read in this engine
        (validate_quote/config.max_quote_age) -- reused verbatim, never a
        separately invented staleness threshold."""
        quote = self.transport.quote(contract)
        bid, _ask = validate_quote(quote, now=self._now(), max_age_seconds=self.config.max_quote_age.total_seconds())
        return bid

    def _modify_stop_leg(
        self, leg: dict[str, Any], contract: QualifiedContract, new_trigger: Decimal, new_limit: Decimal
    ) -> str:
        protection_id = leg["protection_id"]
        broker_order_id = leg["broker_order_id"]
        if not broker_order_id:
            return "BROKER_ORDER_ID_MISSING"
        order_id = _to_order_id(broker_order_id)
        request = StopLimitOrderRequest(
            account=self.config.selected_account,
            contract=contract,
            action="SELL",
            quantity=int(Decimal(leg["quantity"])),
            trigger_price=new_trigger,
            limit_price=new_limit,
            tif="GTC",
            outside_rth=False,
            order_ref=leg["order_ref"],
            oca_group=leg["oca_group"],
            oca_type=1,
        )
        # Durable evidence of the *intended* new trigger/limit, committed
        # before any socket call -- identical discipline to every other
        # broker side effect in this codebase.
        self.protection_ledger.record_modify_evidence(
            protection_id, pending_trigger_price=str(new_trigger), pending_limit_price=str(new_limit)
        )
        try:
            self.transport.modify_stop_limit_order(order_id, request)
        except BrokerAmbiguousError:
            self.protection_ledger.finish_modify_unknown(protection_id)
            return "AMBIGUOUS"
        except BrokerDefinitiveError:
            # A definitive (non-ambiguous) rejection of the modify itself --
            # resolved, not unresolved: the leg's last-confirmed trigger/limit
            # (still accurate broker truth) is left exactly as-is.
            self.protection_ledger.abandon_modify_attempt(protection_id)
            return "MODIFY_REJECTED"
        except Exception:
            logger.exception("Unexpected error while modifying protection leg %s", protection_id)
            self.protection_ledger.finish_modify_unknown(protection_id)
            return "AMBIGUOUS"
        self.protection_ledger.finish_modify_success(protection_id)
        return "MODIFIED"

    def _order(
        self,
        request: dict[str, Any],
        contract: QualifiedContract,
        action: str,
        limit_price: Decimal,
        quantity: int = 1,
    ) -> LimitOrderRequest:
        return LimitOrderRequest(
            account=self.config.selected_account,
            contract=contract,
            action=action,
            quantity=quantity,
            limit_price=limit_price,
            tif="DAY",
            outside_rth=False,
            order_ref=_order_ref(request["correlationId"]),
        )

    def _submitted(
        self,
        correlation_id: str,
        order: LimitOrderRequest,
        acknowledgement: BrokerAcknowledgement,
        metadata: dict[str, Any],
        *,
        extra: dict[str, Any] | None = None,
    ) -> ExecutionResult:
        if acknowledgement.raw_status not in {"PendingSubmit", "PreSubmitted", "Submitted"}:
            raise BrokerAmbiguousError(
                "BROKER_ACKNOWLEDGEMENT_INDETERMINATE", "Broker did not provide a submitted acknowledgement"
            )
        body = {
            "status": "SUBMITTED",
            "correlationId": correlation_id,
            "brokerOrderId": str(acknowledgement.order_id),
            "clientId": acknowledgement.client_id,
            "permId": acknowledgement.perm_id,
            "parentId": acknowledgement.parent_id,
            "ocaGroup": acknowledgement.oca_group,
            "rawBrokerStatus": acknowledgement.raw_status,
            "orderRef": order.order_ref,
            "account": order.account,
            "conId": order.contract.con_id,
            "action": order.action,
            "quantity": order.quantity,
            "orderType": "LMT",
            "limitPrice": str(order.limit_price),
            "tif": order.tif,
            "warnings": [{"code": code, "message": message} for code, message in acknowledgement.warnings],
            **_management_response(metadata),
        }
        if extra:
            body.update(extra)
        return ExecutionResult("SUBMITTED", body)

    def _blocked(self, correlation_id: str, code: str, message: str) -> ExecutionResult:
        return ExecutionResult(
            "BLOCKED", {"status": "BLOCKED", "code": code, "message": message, "correlationId": correlation_id}
        )

    def _finish_blocked(
        self,
        registry_key: str,
        correlation_id: str,
        code: str,
        message: str,
        action: str,
        contract: QualifiedContract | None,
        entry_correlation_id: str | None,
    ) -> ExecutionResult:
        result = self._blocked(correlation_id, code, message)
        self.registry.finish(
            registry_key,
            status="BLOCKED",
            result=result.body,
            account=self.config.selected_account,
            action=action,
            contract=_contract_to_json(contract) if contract else None,
            entry_correlation_id=entry_correlation_id,
        )
        return result

    def _finish_unknown(
        self,
        registry_key: str,
        correlation_id: str,
        code: str,
        action: str,
        contract: QualifiedContract | None,
        entry_correlation_id: str | None,
    ) -> ExecutionResult:
        body = {"status": "SUBMISSION_UNKNOWN", "code": code, "correlationId": correlation_id}
        self.registry.finish(
            registry_key,
            status="SUBMISSION_UNKNOWN",
            result=body,
            account=self.config.selected_account,
            action=action,
            contract=_contract_to_json(contract) if contract else None,
            entry_correlation_id=entry_correlation_id,
        )
        return ExecutionResult("SUBMISSION_UNKNOWN", body, ambiguous=True)

    def _now(self) -> datetime:
        now = self.clock()
        if now.tzinfo is None:
            raise ExecutionBlocked("CLOCK_INVALID", "Core clock must be timezone-aware")
        return now


def _parse_request(request: dict[str, Any]) -> dict[str, Any]:
    if not isinstance(request, dict):
        raise ExecutionBlocked("INVALID_REQUEST", "Request must be a JSON object")
    required = {"broker", "idempotencyKey", "intentId", "correlationId", "source", "alertId", "signal"}
    optional = {"ownership", "managementMode", "managementPolicy"}
    if not required.issubset(request) or set(request) - (required | optional):
        raise ExecutionBlocked("INVALID_REQUEST_FIELDS", "Broker request fields do not match the service contract")
    if request["broker"] != "ROBINHOOD":
        raise ExecutionBlocked("INVALID_REQUEST_SOURCE", "Only persisted Robinhood intents are accepted")
    try:
        metadata = parse_management_contract(request)
    except ManagementContractError as error:
        raise ExecutionBlocked(error.code, str(error)) from None
    if isinstance(request["intentId"], bool) or not isinstance(request["intentId"], int) or request["intentId"] <= 0:
        raise ExecutionBlocked("PERSISTENCE_RECEIPT_REQUIRED", "A positive persisted Node intentId is required")
    if not isinstance(request["alertId"], str) or not IDENTIFIER.fullmatch(request["alertId"]):
        raise ExecutionBlocked("INVALID_ALERT_ID", "alertId is invalid")
    if (not isinstance(request["correlationId"], str)
            or not re.fullmatch(
                r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[1-8][0-9a-fA-F]{3}-[89abAB][0-9a-fA-F]{3}-[0-9a-fA-F]{12}",
                request["correlationId"],
            )):
        raise ExecutionBlocked("PERSISTENCE_RECEIPT_REQUIRED", "A persisted Node UUID correlationId is required")
    key_prefix = "tradingview" if metadata["source"] == "TRADINGVIEW" else "manual"
    expected_key = f"{key_prefix}:{request['alertId']}"
    if request["idempotencyKey"] != expected_key:
        raise ExecutionBlocked(
            "PERSISTENCE_RECEIPT_MISMATCH",
            "idempotencyKey must match the persisted source event",
        )
    signal = request["signal"]
    if not isinstance(signal, dict):
        raise ExecutionBlocked("INVALID_SIGNAL", "signal must be an object")
    common = {"schema_version", "alert_id", "sent_at", "strategy_id", "strategy_version", "action", "ticker"}
    missing = common - set(signal)
    if missing:
        raise ExecutionBlocked("INVALID_SIGNAL", "Persisted signal is missing required normalized fields")
    if signal["alert_id"] != request["alertId"] or signal["action"] not in ACTIONS:
        raise ExecutionBlocked("INVALID_SIGNAL", "Persisted signal identity/action is invalid")
    if signal["schema_version"] != "1":
        raise ExecutionBlocked("INVALID_SIGNAL", "Only normalized TradingView schema version 1 is accepted")
    if not isinstance(signal["ticker"], str) or not re.fullmatch(r"[A-Z][A-Z0-9./-]{0,14}", signal["ticker"]):
        raise ExecutionBlocked("INVALID_SIGNAL", "Ticker is invalid")
    if signal["action"].startswith("OPEN_"):
        open_signal_fields = common | {
            "target_dte",
            "strike_policy",
            "risk_hint",
            "exit_policy_id",
            "quantity",
            "capital_per_trade_dollars",
        }
        if set(signal) - open_signal_fields:
            raise ExecutionBlocked("INVALID_SIGNAL_FIELDS", "Open signal contains unsupported fields")
        if "target_dte" not in signal or "strike_policy" not in signal:
            raise ExecutionBlocked(
                "OPTION_SELECTION_REQUIRED", "Open signal requires target_dte and strike_policy"
            )
        if "exit_policy_id" in signal and (
            not isinstance(signal["exit_policy_id"], str) or not signal["exit_policy_id"]
        ):
            raise ExecutionBlocked("EXIT_POLICY_INVALID", "exit_policy_id must be a non-empty identifier when supplied")
        policy = signal["strike_policy"]
        atm_policy = (
            isinstance(policy, dict)
            and set(policy) == {"type", "offset"}
            and policy["type"] == "ATM_OFFSET"
            and not isinstance(policy["offset"], bool)
            and isinstance(policy["offset"], int)
        )
        exact_policy = (
            isinstance(policy, dict)
            and set(policy) == {"type", "expiry", "strike"}
            and policy["type"] == "EXACT_LISTED"
        )
        if exact_policy:
            try:
                datetime.strptime(policy["expiry"], "%Y%m%d")
                strike = Decimal(str(policy["strike"]))
                exact_policy = strike.is_finite() and strike > 0
            except (TypeError, ValueError, InvalidOperation):
                exact_policy = False
        target_range_policy = (
            isinstance(policy, dict)
            and policy.get("type") == "TARGET_RANGE"
            and _validate_target_range_policy(policy)
        )
        if not atm_policy and not exact_policy and not target_range_policy:
            raise ExecutionBlocked(
                "STRIKE_POLICY_INVALID",
                "A listed-strike ATM_OFFSET, EXACT_LISTED, or TARGET_RANGE policy is required",
            )
        # capital_per_trade_dollars is additive/optional: when present, it drives
        # dynamic capital-based sizing in _prepare_open() and the client-supplied
        # quantity below is ignored for opens. When absent, quantity keeps its
        # pre-existing, unchanged fallback behavior (must be exactly 1 if given,
        # defaulting to 1) -- this is a deliberately conservative choice so that
        # every existing TradingView/manual signal shape that predates dynamic
        # sizing keeps behaving exactly as before.
        if "quantity" in signal and (isinstance(signal["quantity"], bool) or signal["quantity"] != 1):
            raise ExecutionBlocked("QUANTITY_LIMIT_EXCEEDED", "Only one contract may be opened")
        if "capital_per_trade_dollars" in signal:
            signal["capital_per_trade_dollars"] = _validate_capital_per_trade_dollars(
                signal["capital_per_trade_dollars"]
            )
    else:
        # FULL_FLATTEN always means "everything currently open, minus any
        # other working exit" -- a client-supplied quantity for it would be
        # meaningless/confusing, so it is rejected outright rather than
        # silently ignored. REDUCE_ONLY_PARTIAL requires an explicit
        # positive integer quantity (no silent default of 1): a bounded
        # partial or full close is exactly as consequential as an open, and
        # Phase 1 makes quantity > 1 reachable.
        is_full_flatten = signal["action"].endswith("_FULL_FLATTEN")
        allowed_fields = common | {"entry_alert_id", "trade_ref"}
        if not is_full_flatten:
            allowed_fields = allowed_fields | {"quantity"}
        if set(signal) - allowed_fields:
            raise ExecutionBlocked("INVALID_SIGNAL_FIELDS", "Close signal contains unsupported fields")
        references = [
            field for field in ("entry_alert_id", "trade_ref") if isinstance(signal.get(field), str) and signal[field]
        ]
        if len(references) != 1:
            raise ExecutionBlocked(
                "ENTRY_REFERENCE_REQUIRED", "Close signal requires exactly one entry_alert_id or trade_ref"
            )
        if not is_full_flatten:
            quantity = signal.get("quantity")
            if isinstance(quantity, bool) or not isinstance(quantity, int) or quantity < 1:
                raise ExecutionBlocked(
                    "CLOSE_QUANTITY_INVALID", "REDUCE_ONLY_PARTIAL requires an explicit positive integer quantity"
                )
    return json.loads(json.dumps(request))


def _management_response(metadata: dict[str, Any]) -> dict[str, Any]:
    app_managed = metadata["managementMode"] == "APP_MANAGED"
    return {
        "source": metadata["source"],
        "ownership": metadata["ownership"],
        "managementMode": metadata["managementMode"],
        "managementPolicy": metadata["managementPolicy"],
        "managementStatus": "PENDING_EXECUTION_LEDGER" if app_managed else "ENTRY_ONLY",
    }


def _validate_signal_freshness(
    sent_at: str,
    *,
    now: datetime,
    max_age_seconds: float,
    max_future_skew_seconds: float,
) -> None:
    try:
        parsed = datetime.fromisoformat(sent_at.replace("Z", "+00:00"))
    except (AttributeError, ValueError):
        raise ExecutionBlocked("SIGNAL_TIME_INVALID", "Signal time is not valid ISO-8601") from None
    if parsed.tzinfo is None:
        raise ExecutionBlocked("SIGNAL_TIME_INVALID", "Signal time must include a timezone")
    age = (now - parsed.astimezone(UTC)).total_seconds()
    if age > max_age_seconds:
        raise ExecutionBlocked("SIGNAL_EXPIRED", "Signal expired before broker submission")
    if age < -max_future_skew_seconds:
        raise ExecutionBlocked("SIGNAL_FROM_FUTURE", "Signal time exceeds the submission clock-skew bound")


def _mask_account(account: str) -> str:
    return f"••••{account[-4:]}" if len(account) > 4 else "••••"


def _verify_underlying(contract: QualifiedContract, symbol: str) -> None:
    if contract.con_id <= 0 or contract.symbol != symbol or contract.sec_type != "STK":
        raise ExecutionBlocked(
            "UNDERLYING_QUALIFICATION_FAILED", "Broker did not return one exact stock/ETF underlying"
        )
    if contract.currency != "USD" or not contract.exchange:
        raise ExecutionBlocked("UNDERLYING_QUALIFICATION_FAILED", "Underlying currency/exchange is invalid")


def _verify_option(
    contract: QualifiedContract,
    symbol: str,
    expiry: str,
    strike: Decimal,
    right: str,
    trading_class: str,
    multiplier: str,
) -> None:
    expected = (
        contract.con_id > 0
        and contract.symbol == symbol
        and contract.sec_type == "OPT"
        and contract.expiry == expiry
        and contract.strike == strike
        and contract.right == right
        and contract.trading_class == trading_class
        and contract.multiplier == multiplier
        and contract.currency == "USD"
        and bool(contract.local_symbol)
    )
    if not expected:
        raise ExecutionBlocked(
            "OPTION_QUALIFICATION_MISMATCH", "Qualified option does not exactly match selected chain attributes"
        )


def _positive_decimal(value: str, code: str) -> Decimal:
    try:
        result = Decimal(value)
    except (InvalidOperation, TypeError):
        raise ExecutionBlocked(code, "Contract multiplier is invalid") from None
    if not result.is_finite() or result <= 0:
        raise ExecutionBlocked(code, "Contract multiplier is invalid")
    return result


def _validate_capital_per_trade_dollars(value: Any) -> str:
    """Validate and canonicalize the optional open-signal capital_per_trade_dollars
    field. Returns a plain Decimal-parseable string for downstream re-parsing."""
    if isinstance(value, bool) or not isinstance(value, (str, int, float, Decimal)):
        raise ExecutionBlocked(
            "CAPITAL_PER_TRADE_DOLLARS_INVALID", "capital_per_trade_dollars must be a positive decimal amount"
        )
    try:
        parsed = Decimal(str(value))
    except (InvalidOperation, ValueError):
        raise ExecutionBlocked(
            "CAPITAL_PER_TRADE_DOLLARS_INVALID", "capital_per_trade_dollars must be a positive decimal amount"
        ) from None
    if not parsed.is_finite() or parsed <= 0:
        raise ExecutionBlocked(
            "CAPITAL_PER_TRADE_DOLLARS_INVALID", "capital_per_trade_dollars must be a positive decimal amount"
        )
    if parsed > MAX_CAPITAL_PER_TRADE_DOLLARS:
        raise ExecutionBlocked(
            "CAPITAL_PER_TRADE_DOLLARS_INVALID",
            f"capital_per_trade_dollars exceeds the {MAX_CAPITAL_PER_TRADE_DOLLARS} sanity ceiling",
        )
    return str(parsed)


_TARGET_RANGE_BUNDLE_FIELDS = ("target_metric", "target_range", "candidate_count", "fallback_rule")
_TARGET_RANGE_OVERRIDE_FIELDS = (
    "quote_max_age_seconds",
    "max_option_spread_dollars",
    "max_option_spread_percent",
    "max_contract_premium_dollars",
)
_TARGET_RANGE_ALLOWED_KEYS = {"type", *_TARGET_RANGE_BUNDLE_FIELDS, *_TARGET_RANGE_OVERRIDE_FIELDS}


def _validate_target_range_policy(policy: dict[str, Any]) -> bool:
    """Validate the optional per-request override fields on a TARGET_RANGE
    strike_policy. Raises ExecutionBlocked("STRIKE_POLICY_INVALID", ...) on
    any violation; returns True when the policy (with or without overrides)
    is well-formed. Called only once `policy["type"] == "TARGET_RANGE"` has
    already been established by the caller."""
    if set(policy) - _TARGET_RANGE_ALLOWED_KEYS:
        raise ExecutionBlocked("STRIKE_POLICY_INVALID", "Unsupported field on a TARGET_RANGE strike_policy")

    bundle_present = [field for field in _TARGET_RANGE_BUNDLE_FIELDS if field in policy]
    if bundle_present and len(bundle_present) != len(_TARGET_RANGE_BUNDLE_FIELDS):
        raise ExecutionBlocked(
            "STRIKE_POLICY_INVALID",
            "target_metric, target_range, candidate_count, and fallback_rule must all be supplied together "
            "on a TARGET_RANGE policy, or all omitted",
        )
    if bundle_present:
        target_metric = policy["target_metric"]
        if target_metric not in {"DELTA", "PREMIUM"}:
            raise ExecutionBlocked("STRIKE_POLICY_INVALID", "target_metric must be DELTA or PREMIUM")
        target_range = policy["target_range"]
        if not isinstance(target_range, dict) or set(target_range) != {"lo", "hi"}:
            raise ExecutionBlocked("STRIKE_POLICY_INVALID", "target_range must be an object with exactly lo and hi")
        try:
            lo = Decimal(str(target_range["lo"]))
            hi = Decimal(str(target_range["hi"]))
        except (InvalidOperation, TypeError, ValueError):
            raise ExecutionBlocked("STRIKE_POLICY_INVALID", "target_range lo/hi must be finite decimals") from None
        if not lo.is_finite() or not hi.is_finite() or lo <= 0 or hi <= 0 or lo > hi:
            raise ExecutionBlocked(
                "STRIKE_POLICY_INVALID", "target_range lo/hi must be finite, positive, and ordered"
            )
        if target_metric == "DELTA" and hi > 1:
            raise ExecutionBlocked("STRIKE_POLICY_INVALID", "target_range hi must be at most 1 when target_metric is DELTA")
        candidate_count = policy["candidate_count"]
        if isinstance(candidate_count, bool) or not isinstance(candidate_count, int) or not 1 <= candidate_count <= 50:
            raise ExecutionBlocked("STRIKE_POLICY_INVALID", "candidate_count must be an integer from 1 through 50")
        if policy["fallback_rule"] not in {"NONE", "NEAREST_TO_RANGE"}:
            raise ExecutionBlocked("STRIKE_POLICY_INVALID", "fallback_rule must be NONE or NEAREST_TO_RANGE")

    for field in _TARGET_RANGE_OVERRIDE_FIELDS:
        if field not in policy:
            continue
        try:
            value = Decimal(str(policy[field]))
        except (InvalidOperation, TypeError, ValueError):
            raise ExecutionBlocked(
                "STRIKE_POLICY_INVALID", f"{field} must be a finite, positive decimal"
            ) from None
        if not value.is_finite() or value <= 0:
            raise ExecutionBlocked("STRIKE_POLICY_INVALID", f"{field} must be a finite, positive decimal")
    return True


def _order_ref(correlation_id: str) -> str:
    return "QT" + hashlib.sha256(correlation_id.encode("utf-8")).hexdigest()[:30]


def _entry_reference(signal: dict[str, Any]) -> str:
    if "entry_alert_id" in signal:
        return f"tradingview:{signal['entry_alert_id']}"
    return signal["trade_ref"]


def _contract_to_json(contract: QualifiedContract) -> dict[str, Any]:
    value = asdict(contract)
    value["strike"] = str(contract.strike)
    value["min_tick"] = str(contract.min_tick) if contract.min_tick is not None else None
    value["valid_exchanges"] = list(contract.valid_exchanges)
    value["market_rule_ids"] = list(contract.market_rule_ids)
    return value


def _contract_from_json(value: dict[str, Any]) -> QualifiedContract:
    return QualifiedContract(
        con_id=int(value["con_id"]),
        symbol=value["symbol"],
        sec_type=value["sec_type"],
        exchange=value["exchange"],
        currency=value["currency"],
        primary_exchange=value.get("primary_exchange", ""),
        local_symbol=value.get("local_symbol", ""),
        expiry=value.get("expiry", ""),
        strike=Decimal(value.get("strike", "0")),
        right=value.get("right", ""),
        multiplier=value.get("multiplier", ""),
        trading_class=value.get("trading_class", ""),
        valid_exchanges=tuple(value.get("valid_exchanges", ())),
        market_rule_ids=tuple(value.get("market_rule_ids", ())),
        min_tick=Decimal(value["min_tick"]) if value.get("min_tick") is not None else None,
    )
