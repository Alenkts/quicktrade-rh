"""Durable protection-order (stop-loss / take-profit) ledger and allocation math.

Purely additive to ``SubmissionRegistry``'s existing WAL-mode SQLite database,
exactly like ``ExecutionLedger`` -- constructed with the registry's
already-open ``sqlite3.Connection`` and already-held ``RLock`` rather than a
second connection to the same file.

Deterministic PK idempotency: ``protection_id`` is derived from
``(correlation_id, level_id or "STOP:<paired level_id>")`` so re-deriving the
same protection intent after a crash always lands on the same row. Per-slice
OCA pairing is load-bearing here: a stop-loss leg is placed per take-profit
slice (same quantity as its paired TP slice, sharing that slice's OCA group)
rather than as a single monolithic stop covering the whole position -- a
shared OCA group across all slices would wrongly cancel TP2/TP3's protection
the instant TP1 fills. ``level_id`` stays NULL on STOP_LOSS rows (only
TAKE_PROFIT rows populate it) per the schema contract; the paired level is
still recoverable via the shared ``oca_group``, and disambiguated in
``protection_id``/``order_ref`` (see ``stop_loss_protection_id`` and
``protection_order_ref`` below) since a monolithic ``"...:STOP"`` id/ref would
collide across every slice once stops are placed per-slice.

The claim()/finish() shape mirrors ``SubmissionRegistry`` exactly: durable
evidence (trigger/limit price, order_ref) is committed *before* the broker
call (``record_broker_call_evidence``, transitioning
``PENDING_FILL_CONFIRMATION`` -> ``SUBMITTING``), and ``finish()`` only ever
transitions a ``SUBMITTING`` row to a terminal status. A stuck ``SUBMITTING``
row from a prior crash is swept to ``SUBMISSION_UNKNOWN`` on construction,
identical to Phase 2's ``SubmissionRegistry`` sweep.

Phase 4 additive columns/methods: ``modify_status``/``pending_trigger_price``/
``pending_limit_price``/``modified_at`` track an in-place order *modification*
of an already-``SUBMITTED`` leg, used by ``ExecutionEngine.ensure_transitions``
(management-policy ``MOVE_STOP_TO_BREAKEVEN``/``TRAIL_FRESH_BID`` reactions).
The same evidence-before-broker-call discipline applies:
``record_modify_evidence`` durably records the *intended* new trigger/limit
into the ``pending_*`` columns and flips ``modify_status`` to ``'MODIFYING'``
before any socket call; ``finish_modify_success`` promotes those pending
values into the row's authoritative ``trigger_price``/``limit_price`` (this
ledger, not a live ``working_orders()`` read, is the single source of truth
for a leg's "current resting trigger", since only this app's code ever writes
to these columns);
``finish_modify_unknown`` leaves the last-confirmed trigger/limit untouched
but marks the row unresolved (``has_unresolved_unknown`` below also checks
``modify_status``, so an ambiguous modify blocks new opens exactly like an
ambiguous initial placement); ``abandon_modify_attempt`` handles a definitive
(non-ambiguous) broker rejection of the modify itself by discarding the
pending evidence and leaving the still-accurate last-confirmed trigger/limit
in place. A row stuck ``'MODIFYING'`` from a prior crash is swept to
``'MODIFY_UNKNOWN'`` on construction, mirroring the ``SUBMITTING`` sweep.

Phase 5 additive column: ``cancel_status`` tracks a ``FULL_FLATTEN``
protection-leg *cancellation* of an already-``SUBMITTED`` leg --
``record_cancel_intent`` durably records intent
(``cancel_status`` -> ``'CANCELLING'``) before any socket call, exactly like
every other broker side effect in this codebase; ``finish_cancel_confirmed``
promotes the row to the schema's existing terminal ``'CANCELLED'`` status on
a broker-*confirmed* cancellation; ``finish_cancel_unknown`` leaves ``status``
at ``'SUBMITTED'`` (broker truth about whether the leg is actually still
working is unknown either way) but marks ``cancel_status='CANCEL_UNKNOWN'``.
A row stuck ``'CANCELLING'`` from a prior crash is swept to
``'CANCEL_UNKNOWN'`` on construction, mirroring the ``SUBMITTING``/
``MODIFYING`` sweeps. Unlike ``has_unresolved_unknown`` (which blocks every
new open globally), an unresolved cancel is checked by the *contract-scoped*
``has_unresolved_cancel_unknown`` below -- a deliberate asymmetry: closing
one entry's stuck protection-cancel must never trap the operator out of an
unrelated open or a risk-reducing close on a different contract (see
``ExecutionEngine._verify_close_contract_not_ambiguous``).

Phase 6 additive columns (Robinhood synthetic stops): Robinhood offers no
option stop order and no one-cancels-all guarantee via robin_stocks, so a
STOP_LOSS leg is never sent to the broker at submission time at all.
``RobinhoodTransport.place_stop_limit_order``
acknowledges it with a locally-minted ``SYNTHETIC_STOP_ORDER_ID_PREFIX`` order
id, and this row's already-existing ``trigger_price`` column becomes the
*only* resting trigger that exists anywhere -- exactly the "this ledger, not a
live ``working_orders()`` read, is the source of truth for a leg's current
resting trigger" contract stated above, now load-bearing rather than merely
convenient. ``ExecutionEngine.run_synthetic_stop_supervisor`` polls a fresh
option bid every periodic sweep and, only once the trigger is breached, sends
a marketable-limit SELL. The same evidence-before-broker-call discipline
applies: ``record_synthetic_fire_intent`` flips ``synthetic_status`` to
``'FIRING'`` before any broker call, ``finish_synthetic_fire_confirmed``
records the real broker order id, ``finish_synthetic_fire_unknown`` marks the
attempt unresolved (and, via ``has_unresolved_unknown`` below, blocks new
opens exactly like any other ambiguous submission), and a row stuck
``'FIRING'`` from a prior crash is swept to ``'FIRE_UNKNOWN'`` on
construction, mirroring every other sweep here. A supervisor pass that cannot
obtain a fresh quote must never fire and must never silently drop the leg:
``note_synthetic_stop_blocked`` records why, leaves the leg armed, and the
next sweep retries.

``broker_oca_guaranteed`` (constructor flag) is False for Robinhood, where
``mark_cancelled_by_oca`` is unsound -- nobody cancelled the sibling, so it
hard-refuses rather than recording a cancellation that never happened.
"""

from __future__ import annotations

import hashlib
import json
import re
import sqlite3
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import ROUND_FLOOR, Decimal, InvalidOperation
from threading import RLock
from typing import Any

# =============================================================================
# Management Contracts & Policies
# =============================================================================
SOURCES = frozenset({"TRADINGVIEW", "MANUAL_UI"})
OWNERSHIPS = frozenset({"APP_OWNED"})
MANAGEMENT_MODES = frozenset({"APP_MANAGED", "ENTRY_ONLY"})
_IDENTIFIER = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$")

_MANAGEMENT_POLICY_REQUIRED_KEYS = frozenset(
    {"policyId", "version", "takeProfitLevels", "stopLossPercent"}
)
_MANAGEMENT_POLICY_OPTIONAL_KEYS = frozenset({"stopCoveragePercent", "transitions"})
_TRANSITION_ACTIONS = frozenset({"MOVE_STOP_TO_BREAKEVEN", "TRAIL_FRESH_BID"})


class ManagementContractError(ValueError):
    def __init__(self, code: str, message: str):
        super().__init__(message)
        self.code = code


def parse_management_contract(request: dict[str, Any]) -> dict[str, Any]:
    """Return a canonical, persistence-safe management contract."""
    raw_source = request.get("source")
    if raw_source == "tradingview":
        source = "TRADINGVIEW"
    elif raw_source in SOURCES:
        source = raw_source
    else:
        raise ManagementContractError(
            "INVALID_REQUEST_SOURCE",
            "source must be TRADINGVIEW or MANUAL_UI",
        )

    ownership = request.get("ownership", "APP_OWNED")
    if ownership not in OWNERSHIPS:
        raise ManagementContractError(
            "INVALID_TRADE_OWNERSHIP",
            "Only APP_OWNED intents may enter the broker submission core",
        )

    mode = request.get("managementMode", "ENTRY_ONLY")
    if mode not in MANAGEMENT_MODES:
        raise ManagementContractError(
            "INVALID_MANAGEMENT_MODE",
            "managementMode must be APP_MANAGED or ENTRY_ONLY",
        )

    raw_policy = request.get("managementPolicy")
    if mode == "APP_MANAGED":
        if raw_policy is None:
            raise ManagementContractError(
                "MANAGEMENT_POLICY_REQUIRED",
                "APP_MANAGED requires an explicit versioned management policy",
            )
        policy = validate_management_policy(raw_policy)
    else:
        if raw_policy is not None:
            raise ManagementContractError(
                "MANAGEMENT_POLICY_NOT_APPLICABLE",
                "ENTRY_ONLY may not carry an app exit-management policy",
            )
        policy = None

    if source == "MANUAL_UI" and (
        "ownership" not in request or "managementMode" not in request
    ):
        raise ManagementContractError(
            "MANUAL_MANAGEMENT_SELECTION_REQUIRED",
            "Manual intents require explicit ownership and managementMode",
        )

    return {
        "source": source,
        "ownership": ownership,
        "managementMode": mode,
        "managementPolicy": policy,
    }


def validate_management_policy(value: Any) -> dict[str, Any]:
    if (
        not isinstance(value, dict)
        or not _MANAGEMENT_POLICY_REQUIRED_KEYS.issubset(value)
        or not set(value) <= (_MANAGEMENT_POLICY_REQUIRED_KEYS | _MANAGEMENT_POLICY_OPTIONAL_KEYS)
    ):
        raise ManagementContractError(
            "MANAGEMENT_POLICY_INVALID",
            "Management policy fields must be policyId, version, takeProfitLevels, and stopLossPercent, "
            "with optional stopCoveragePercent and transitions",
        )

    policy_id = value["policyId"]
    if not isinstance(policy_id, str) or not _IDENTIFIER.fullmatch(policy_id):
        raise ManagementContractError(
            "MANAGEMENT_POLICY_INVALID", "policyId must be a stable identifier"
        )
    version = value["version"]
    if isinstance(version, bool) or not isinstance(version, int) or version <= 0:
        raise ManagementContractError(
            "MANAGEMENT_POLICY_INVALID", "Management policy version must be a positive integer"
        )

    raw_levels = value["takeProfitLevels"]
    if not isinstance(raw_levels, list) or not 1 <= len(raw_levels) <= 8:
        raise ManagementContractError(
            "MANAGEMENT_POLICY_INVALID", "A management policy requires one to eight take-profit levels"
        )

    levels: list[dict[str, str]] = []
    seen_ids: set[str] = set()
    previous_trigger = Decimal("0")
    allocation_total = Decimal("0")
    for raw_level in raw_levels:
        if not isinstance(raw_level, dict) or set(raw_level) != {
            "levelId",
            "triggerPercent",
            "allocationPercent",
        }:
            raise ManagementContractError(
                "MANAGEMENT_POLICY_INVALID",
                "Each take-profit level requires levelId, triggerPercent, and allocationPercent",
            )
        level_id = raw_level["levelId"]
        if (
            not isinstance(level_id, str)
            or not _IDENTIFIER.fullmatch(level_id)
            or level_id in seen_ids
        ):
            raise ManagementContractError(
                "MANAGEMENT_POLICY_INVALID", "Take-profit level identifiers must be unique"
            )
        trigger = _percent(raw_level["triggerPercent"], "triggerPercent", maximum=Decimal("1000"))
        allocation = _percent(
            raw_level["allocationPercent"], "allocationPercent", maximum=Decimal("100")
        )
        if trigger <= previous_trigger:
            raise ManagementContractError(
                "MANAGEMENT_POLICY_INVALID", "Take-profit triggers must be strictly increasing"
            )
        previous_trigger = trigger
        allocation_total += allocation
        seen_ids.add(level_id)
        levels.append(
            {
                "levelId": level_id,
                "triggerPercent": _decimal_text(trigger),
                "allocationPercent": _decimal_text(allocation),
            }
        )

    if allocation_total != Decimal("100"):
        raise ManagementContractError(
            "MANAGEMENT_ALLOCATION_INVALID",
            "Take-profit allocation percentages must total exactly 100",
        )

    stop_loss = _percent(value["stopLossPercent"], "stopLossPercent", maximum=Decimal("100"))
    result: dict[str, Any] = {
        "policyId": policy_id,
        "version": version,
        "takeProfitLevels": levels,
        "stopLossPercent": _decimal_text(stop_loss),
    }

    if "stopCoveragePercent" in value:
        coverage = _percent(value["stopCoveragePercent"], "stopCoveragePercent", maximum=Decimal("100"))
        if coverage != Decimal("100"):
            raise ManagementContractError(
                "STOP_COVERAGE_UNSUPPORTED",
                "stopCoveragePercent other than 100 is not implemented; every stop leg covers its "
                "level's full allocated quantity",
            )
        result["stopCoveragePercent"] = _decimal_text(coverage)

    if "transitions" in value:
        result["transitions"] = _validate_transitions(value["transitions"], seen_ids)

    return result


def _validate_transitions(raw_transitions: Any, level_ids: set[str]) -> list[dict[str, str]]:
    if not isinstance(raw_transitions, list):
        raise ManagementContractError("MANAGEMENT_POLICY_INVALID", "transitions must be a list")

    transitions: list[dict[str, str]] = []
    for raw_transition in raw_transitions:
        if not isinstance(raw_transition, dict):
            raise ManagementContractError("MANAGEMENT_POLICY_INVALID", "Each transition must be an object")

        action = raw_transition.get("action")
        if action not in _TRANSITION_ACTIONS:
            raise ManagementContractError(
                "MANAGEMENT_POLICY_INVALID",
                "Transition action must be MOVE_STOP_TO_BREAKEVEN or TRAIL_FRESH_BID",
            )

        after = raw_transition.get("after")
        if not isinstance(after, str) or after not in level_ids:
            raise ManagementContractError(
                "MANAGEMENT_POLICY_INVALID",
                "Transition 'after' must reference an existing take-profit level id",
            )

        if action == "TRAIL_FRESH_BID":
            if set(raw_transition) != {"after", "action", "distancePercent"}:
                raise ManagementContractError(
                    "MANAGEMENT_POLICY_INVALID",
                    "TRAIL_FRESH_BID transitions require after, action, and distancePercent",
                )
            distance = _percent(raw_transition["distancePercent"], "distancePercent", maximum=Decimal("1000"))
            transitions.append({"after": after, "action": action, "distancePercent": _decimal_text(distance)})
        else:
            if set(raw_transition) != {"after", "action"}:
                raise ManagementContractError(
                    "MANAGEMENT_POLICY_INVALID",
                    "MOVE_STOP_TO_BREAKEVEN transitions must not include distancePercent or other fields",
                )
            transitions.append({"after": after, "action": action})

    return transitions


def _percent(value: Any, field: str, *, maximum: Decimal) -> Decimal:
    if isinstance(value, bool) or not isinstance(value, (str, int, float, Decimal)):
        raise ManagementContractError(
            "MANAGEMENT_POLICY_INVALID", f"{field} must be a positive percentage"
        )
    try:
        result = Decimal(str(value))
    except (InvalidOperation, ValueError):
        raise ManagementContractError(
            "MANAGEMENT_POLICY_INVALID", f"{field} must be a positive percentage"
        ) from None
    if not result.is_finite() or result <= 0 or result > maximum:
        raise ManagementContractError(
            "MANAGEMENT_POLICY_INVALID", f"{field} is outside the supported range"
        )
    if result.as_tuple().exponent < -4:
        raise ManagementContractError(
            "MANAGEMENT_POLICY_INVALID", f"{field} supports at most four decimal places"
        )
    return result


def _decimal_text(value: Decimal) -> str:
    text = format(value, "f")
    return text.rstrip("0").rstrip(".") if "." in text else text


# =============================================================================
# Transition Ledger
# =============================================================================
TRANSITIONS_SCHEMA = """
CREATE TABLE IF NOT EXISTS management_transitions (
  transition_id TEXT PRIMARY KEY,
  correlation_id TEXT NOT NULL,
  "after" TEXT NOT NULL,
  action TEXT NOT NULL CHECK(action IN ('MOVE_STOP_TO_BREAKEVEN','TRAIL_FRESH_BID')),
  status TEXT NOT NULL CHECK(status IN ('PENDING','APPLYING','APPLIED','FAILED_UNKNOWN','INERT')),
  applied_at TEXT,
  details_json TEXT,
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_management_transitions_correlation_id
  ON management_transitions(correlation_id);
"""


@dataclass(frozen=True)
class TransitionClaim:
    claimed: bool
    row: dict[str, Any] | None


class TransitionLedger:
    """Management-transition (MOVE_STOP_TO_BREAKEVEN / TRAIL_FRESH_BID) evidence and status."""

    def __init__(self, connection: sqlite3.Connection, lock: RLock):
        self._db = connection
        self._lock = lock
        with self._lock:
            self._db.executescript(TRANSITIONS_SCHEMA)
            self._db.execute(
                "UPDATE management_transitions SET status='FAILED_UNKNOWN', updated_at=? WHERE status='APPLYING'",
                (_now(),),
            )

    def ensure_pending(
        self, transition_id: str, *, correlation_id: str, after: str, action: str
    ) -> TransitionClaim:
        now = _now()
        with self._lock:
            cursor = self._db.execute(
                """INSERT OR IGNORE INTO management_transitions
                   (transition_id,correlation_id,"after",action,status,created_at,updated_at)
                   VALUES (?,?,?,?,'PENDING',?,?)""",
                (transition_id, correlation_id, after, action, now, now),
            )
            claimed = cursor.rowcount == 1
            row = self._row_locked(transition_id)
        return TransitionClaim(claimed=claimed, row=row)

    def mark_applying(self, transition_id: str) -> bool:
        with self._lock:
            changed = self._db.execute(
                """UPDATE management_transitions SET status='APPLYING', updated_at=?
                   WHERE transition_id=? AND status='PENDING'""",
                (_now(), transition_id),
            )
        return changed.rowcount == 1

    def mark_pending_retry(self, transition_id: str, *, details: dict[str, Any] | None = None) -> None:
        with self._lock:
            self._db.execute(
                """UPDATE management_transitions SET details_json=?, updated_at=?
                   WHERE transition_id=? AND status='PENDING'""",
                (_details(details), _now(), transition_id),
            )

    def mark_applied(self, transition_id: str, *, details: dict[str, Any] | None = None) -> None:
        now = _now()
        with self._lock:
            changed = self._db.execute(
                """UPDATE management_transitions SET status='APPLIED', applied_at=?, details_json=?, updated_at=?
                   WHERE transition_id=? AND status='APPLYING'""",
                (now, _details(details), now, transition_id),
            )
        if changed.rowcount != 1:
            raise RuntimeError("Transition is not in a state that can be marked APPLIED")

    def mark_inert(self, transition_id: str, *, details: dict[str, Any] | None = None) -> None:
        now = _now()
        with self._lock:
            changed = self._db.execute(
                """UPDATE management_transitions SET status='INERT', details_json=?, updated_at=?
                   WHERE transition_id=? AND status='PENDING'""",
                (_details(details), now, transition_id),
            )
        if changed.rowcount != 1:
            raise RuntimeError("Transition is not in a state that can be marked INERT")

    def mark_failed_unknown(self, transition_id: str, *, details: dict[str, Any] | None = None) -> None:
        with self._lock:
            changed = self._db.execute(
                """UPDATE management_transitions SET status='FAILED_UNKNOWN', details_json=?, updated_at=?
                   WHERE transition_id=? AND status='APPLYING'""",
                (_details(details), _now(), transition_id),
            )
        if changed.rowcount != 1:
            raise RuntimeError("Transition is not in APPLYING state")

    def get(self, transition_id: str) -> dict[str, Any] | None:
        with self._lock:
            return self._row_locked(transition_id)

    def has_unresolved_unknown(self) -> bool:
        with self._lock:
            row = self._db.execute(
                "SELECT 1 FROM management_transitions WHERE status='FAILED_UNKNOWN' LIMIT 1"
            ).fetchone()
        return row is not None

    def for_correlation(self, correlation_id: str) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._db.execute(
                "SELECT * FROM management_transitions WHERE correlation_id=? ORDER BY transition_id",
                (correlation_id,),
            ).fetchall()
        return [dict(row) for row in rows]

    def _row_locked(self, transition_id: str) -> dict[str, Any] | None:
        row = self._db.execute(
            "SELECT * FROM management_transitions WHERE transition_id=?", (transition_id,)
        ).fetchone()
        return dict(row) if row else None


def transition_id(correlation_id: str, after: str) -> str:
    return f"{correlation_id}:{after}"


def _details(details: dict[str, Any] | None) -> str | None:
    if details is None:
        return None
    return json.dumps(details, separators=(",", ":"), sort_keys=True, default=str)


# =============================================================================
# Protection Ledger
# =============================================================================

PROTECTION_SCHEMA = """
CREATE TABLE IF NOT EXISTS broker_protection_orders (
  protection_id TEXT PRIMARY KEY,
  correlation_id TEXT NOT NULL,
  role TEXT NOT NULL CHECK(role IN ('STOP_LOSS','TAKE_PROFIT')),
  level_id TEXT,
  oca_group TEXT NOT NULL,
  status TEXT NOT NULL CHECK(status IN (
    'PENDING_FILL_CONFIRMATION','SUBMITTING','SUBMITTED','BLOCKED',
    'SUBMISSION_UNKNOWN','CANCELLED','FILLED','SKIPPED_ZERO_ALLOCATION'
  )),
  quantity TEXT NOT NULL,
  trigger_price TEXT,
  limit_price TEXT,
  order_ref TEXT,
  broker_order_id TEXT,
  perm_id INTEGER,
  result_json TEXT,
  modify_status TEXT,
  pending_trigger_price TEXT,
  pending_limit_price TEXT,
  modified_at TEXT,
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_broker_protection_orders_correlation_id
  ON broker_protection_orders(correlation_id);
"""

ROLES = ("STOP_LOSS", "TAKE_PROFIT")
FINISH_STATUSES = ("SUBMITTED", "BLOCKED", "SUBMISSION_UNKNOWN")
# Broker order id minted locally by RobinhoodTransport.place_stop_limit_order
# for a stop that was deliberately NOT sent to the broker. Any leg whose
# broker_order_id carries this prefix is app-triggered, and its
# `trigger_price` column is the only resting trigger in existence.
SYNTHETIC_STOP_ORDER_ID_PREFIX = "SYNTH-STOP:"
# Only a leg actually confirmed placed (or filled) counts as already covering
# its slice of the target quantity. PENDING_FILL_CONFIRMATION is deliberately
# excluded -- it is handled separately (resumed, not double-counted) by the
# caller so a crash between claim() and the broker call can never be silently
# skipped by a later top-up computation.
COMMITTED_STATUSES = frozenset({"SUBMITTED", "FILLED"})


@dataclass(frozen=True)
class ProtectionClaim:
    claimed: bool
    row: dict[str, Any] | None


class ProtectionLedger:
    """Stop-loss / take-profit protection-order evidence and status."""

    def __init__(
        self,
        connection: sqlite3.Connection,
        lock: RLock,
        *,
        broker_oca_guaranteed: bool = True,
    ):
        self._db = connection
        self._lock = lock
        # A broker could in principle guarantee one-cancels-all itself;
        # Robinhood has no OCO at all. The flag defaults to True so every
        # existing construction site is byte-for-byte unchanged.
        self._broker_oca_guaranteed = broker_oca_guaranteed
        with self._lock:
            self._db.executescript(PROTECTION_SCHEMA)
            self._migrate_columns()
            # A process loss after claim()/record_broker_call_evidence() but
            # before finish() is inherently ambiguous -- identical to
            # SubmissionRegistry's own SUBMITTING sweep. Never left claimable
            # again without a future reconciliation pass.
            now = _now()
            self._db.execute(
                "UPDATE broker_protection_orders SET status='SUBMISSION_UNKNOWN', updated_at=? "
                "WHERE status='SUBMITTING'",
                (now,),
            )
            # Phase 4: a modify() call that crashed mid-flight is exactly as
            # ambiguous as an initial-placement SUBMITTING row -- swept the
            # same way, and (via has_unresolved_unknown() below) blocks new
            # opens the same way.
            self._db.execute(
                "UPDATE broker_protection_orders SET modify_status='MODIFY_UNKNOWN', updated_at=? "
                "WHERE modify_status='MODIFYING'",
                (now,),
            )
            # Phase 5: a cancel_order() call that crashed mid-flight is
            # exactly as ambiguous -- swept the same way. Deliberately does
            # NOT feed has_unresolved_unknown() (global); only the
            # contract-scoped has_unresolved_cancel_unknown() below sees it.
            self._db.execute(
                "UPDATE broker_protection_orders SET cancel_status='CANCEL_UNKNOWN', updated_at=? "
                "WHERE cancel_status='CANCELLING'",
                (now,),
            )
            # Phase 6: a synthetic-stop fire (a real marketable-limit SELL)
            # that crashed between the durable intent write and the broker
            # acknowledgement is exactly as ambiguous as any other
            # mid-flight submission -- swept identically, and never replayed
            # (an armed leg is only re-selected while synthetic_status is
            # NULL/'ARMED', which 'FIRE_UNKNOWN' is not).
            self._db.execute(
                "UPDATE broker_protection_orders SET synthetic_status='FIRE_UNKNOWN', updated_at=? "
                "WHERE synthetic_status='FIRING'",
                (now,),
            )

    def _migrate_columns(self) -> None:
        """Additive-only migration for an already-populated pre-Phase-4
        database (mirrors SubmissionRegistry._migrate_columns): the
        CREATE TABLE IF NOT EXISTS above only benefits a brand-new file."""
        columns = {
            row["name"] for row in self._db.execute("PRAGMA table_info(broker_protection_orders)").fetchall()
        }
        for name in (
            "modify_status",
            "pending_trigger_price",
            "pending_limit_price",
            "modified_at",
            "cancel_status",
            # Phase 6 (Robinhood synthetic stops) -- additive only, exactly
            # like every column above. Never a destructive migration.
            "synthetic_status",
            "synthetic_order_id",
            "synthetic_note",
        ):
            if name not in columns:
                self._db.execute(f"ALTER TABLE broker_protection_orders ADD COLUMN {name} TEXT")

    # ---- claim / evidence / finish (mirrors SubmissionRegistry) ---------

    def claim_leg(
        self,
        protection_id: str,
        *,
        correlation_id: str,
        role: str,
        level_id: str | None,
        oca_group: str,
        quantity: int,
    ) -> ProtectionClaim:
        if role not in ROLES:
            raise ValueError("Unsupported protection role")
        now = _now()
        with self._lock:
            cursor = self._db.execute(
                """INSERT OR IGNORE INTO broker_protection_orders
                   (protection_id,correlation_id,role,level_id,oca_group,status,quantity,
                    created_at,updated_at)
                   VALUES (?,?,?,?,?,'PENDING_FILL_CONFIRMATION',?,?,?)""",
                (protection_id, correlation_id, role, level_id, oca_group, str(quantity), now, now),
            )
            claimed = cursor.rowcount == 1
            row = self._row_locked(protection_id)
        return ProtectionClaim(claimed=claimed, row=row)

    def mark_skipped_zero_allocation(
        self,
        protection_id: str,
        *,
        correlation_id: str,
        role: str,
        level_id: str | None,
        oca_group: str,
    ) -> bool:
        """Idempotent direct write for a level whose computed quantity is
        zero -- brokers reject zero-quantity orders, so this never reaches
        claim_leg()/the broker call at all."""
        if role not in ROLES:
            raise ValueError("Unsupported protection role")
        now = _now()
        with self._lock:
            cursor = self._db.execute(
                """INSERT OR IGNORE INTO broker_protection_orders
                   (protection_id,correlation_id,role,level_id,oca_group,status,quantity,
                    created_at,updated_at)
                   VALUES (?,?,?,?,?,'SKIPPED_ZERO_ALLOCATION','0',?,?)""",
                (protection_id, correlation_id, role, level_id, oca_group, now, now),
            )
        return cursor.rowcount == 1

    def record_broker_call_evidence(
        self,
        protection_id: str,
        *,
        trigger_price: str | None,
        limit_price: str,
        order_ref: str,
    ) -> None:
        """Commit final broker-call evidence before any socket side effect.
        Only transitions a claimed PENDING_FILL_CONFIRMATION row."""
        with self._lock:
            changed = self._db.execute(
                """UPDATE broker_protection_orders
                   SET status='SUBMITTING', trigger_price=?, limit_price=?, order_ref=?, updated_at=?
                   WHERE protection_id=? AND status='PENDING_FILL_CONFIRMATION'""",
                (trigger_price, limit_price, order_ref, _now(), protection_id),
            )
        if changed.rowcount != 1:
            raise RuntimeError("Protection leg is not available for broker-call evidence")

    def mark_blocked_pending(self, protection_id: str, *, result: dict[str, Any]) -> None:
        """Transition a still-PENDING_FILL_CONFIRMATION row directly to
        BLOCKED -- used when market-rule/price computation fails *before*
        durable evidence is committed (no broker call was ever attempted).
        Distinct from finish(), which only ever transitions a SUBMITTING row
        (i.e. evidence was already committed before the broker call)."""
        with self._lock:
            changed = self._db.execute(
                """UPDATE broker_protection_orders
                   SET status='BLOCKED', result_json=?, updated_at=?
                   WHERE protection_id=? AND status='PENDING_FILL_CONFIRMATION'""",
                (
                    json.dumps(result, separators=(",", ":"), sort_keys=True, default=str),
                    _now(),
                    protection_id,
                ),
            )
        if changed.rowcount != 1:
            raise RuntimeError("Protection leg is not in PENDING_FILL_CONFIRMATION state")

    def finish(
        self,
        protection_id: str,
        *,
        status: str,
        result: dict[str, Any],
        broker_order_id: str | None = None,
        perm_id: int | None = None,
    ) -> None:
        if status not in FINISH_STATUSES:
            raise ValueError("Unsupported protection finish status")
        with self._lock:
            changed = self._db.execute(
                """UPDATE broker_protection_orders
                   SET status=?,result_json=?,broker_order_id=?,perm_id=?,updated_at=?
                   WHERE protection_id=? AND status='SUBMITTING'""",
                (
                    status,
                    json.dumps(result, separators=(",", ":"), sort_keys=True, default=str),
                    broker_order_id,
                    perm_id,
                    _now(),
                    protection_id,
                ),
            )
        if changed.rowcount != 1:
            raise RuntimeError("Protection leg is not in SUBMITTING state")

    # ---- in-place modification (Phase 4: management transitions) ---------
    #
    # Only ever applies to an already-SUBMITTED leg (a real, currently-placed
    # order). Mirrors claim()/record_broker_call_evidence()/finish() above:
    # durable evidence of the *intended* new trigger/limit is committed before
    # any socket call, and a stuck 'MODIFYING' row is swept to
    # 'MODIFY_UNKNOWN' on the next restart (see __init__).

    def record_modify_evidence(
        self, protection_id: str, *, pending_trigger_price: str, pending_limit_price: str
    ) -> None:
        with self._lock:
            changed = self._db.execute(
                """UPDATE broker_protection_orders
                   SET modify_status='MODIFYING', pending_trigger_price=?, pending_limit_price=?, updated_at=?
                   WHERE protection_id=? AND status='SUBMITTED' AND modify_status IS NULL""",
                (pending_trigger_price, pending_limit_price, _now(), protection_id),
            )
        if changed.rowcount != 1:
            raise RuntimeError("Protection leg is not available for modify evidence")

    def finish_modify_success(self, protection_id: str) -> None:
        """A proven broker acknowledgement of the modify: the pending
        trigger/limit become the row's new authoritative (last-confirmed)
        values -- this ledger, not a live working_orders() read, is the
        single source of truth for a leg's "current resting trigger"."""
        now = _now()
        with self._lock:
            changed = self._db.execute(
                """UPDATE broker_protection_orders
                   SET trigger_price=pending_trigger_price, limit_price=pending_limit_price,
                       pending_trigger_price=NULL, pending_limit_price=NULL, modify_status=NULL,
                       modified_at=?, updated_at=?
                   WHERE protection_id=? AND modify_status='MODIFYING'""",
                (now, now, protection_id),
            )
        if changed.rowcount != 1:
            raise RuntimeError("Protection leg is not in a MODIFYING state")

    def finish_modify_unknown(self, protection_id: str) -> None:
        """An ack timeout/indeterminate result on the modify call itself --
        exactly as ambiguous as an initial-placement SUBMISSION_UNKNOWN.
        The last-confirmed trigger/limit are left untouched (broker truth
        about whether the modify actually landed is unknown either way, so
        this ledger must not claim the new value took effect); the pending_*
        columns are left in place purely as audit evidence of what was
        attempted. Never automatically retried -- see has_unresolved_unknown."""
        with self._lock:
            changed = self._db.execute(
                """UPDATE broker_protection_orders SET modify_status='MODIFY_UNKNOWN', updated_at=?
                   WHERE protection_id=? AND modify_status='MODIFYING'""",
                (_now(), protection_id),
            )
        if changed.rowcount != 1:
            raise RuntimeError("Protection leg is not in a MODIFYING state")

    def abandon_modify_attempt(self, protection_id: str) -> None:
        """A *definitive* (non-ambiguous) broker rejection of the modify
        itself -- e.g. the order was no longer eligible to be modified. This
        is a resolved outcome, not an unresolved one: pending evidence is
        discarded and the leg's last-confirmed trigger/limit (still accurate
        broker truth -- the modify simply never took effect) is left as-is."""
        with self._lock:
            changed = self._db.execute(
                """UPDATE broker_protection_orders
                   SET pending_trigger_price=NULL, pending_limit_price=NULL, modify_status=NULL, updated_at=?
                   WHERE protection_id=? AND modify_status='MODIFYING'""",
                (_now(), protection_id),
            )
        if changed.rowcount != 1:
            raise RuntimeError("Protection leg is not in a MODIFYING state")

    # ---- cancellation (Phase 5: FULL_FLATTEN protection-leg cancel) ------
    #
    # Only ever applies to an already-SUBMITTED leg. Mirrors the modify
    # methods above exactly: durable cancel-intent evidence is committed
    # before any socket call, and a stuck 'CANCELLING' row is swept to
    # 'CANCEL_UNKNOWN' on the next restart (see __init__).

    def record_cancel_intent(self, protection_id: str) -> None:
        """Durable cancel-intent evidence, committed before any
        ``cancel_order`` broker call. Only transitions an already-SUBMITTED
        leg that has never had a cancel attempted (``cancel_status IS
        NULL``) -- a leg whose cancel already resolved (``status='CANCELLED'``,
        terminal) or went ambiguous (``cancel_status='CANCEL_UNKNOWN'``) is
        never re-entered here automatically; ``ExecutionEngine.
        _verify_close_contract_not_ambiguous`` blocks any further close/
        flatten on a contract with an unresolved protection-cancel before
        this method could ever be reached again for that leg."""
        with self._lock:
            changed = self._db.execute(
                """UPDATE broker_protection_orders
                   SET cancel_status='CANCELLING', updated_at=?
                   WHERE protection_id=? AND status='SUBMITTED' AND cancel_status IS NULL""",
                (_now(), protection_id),
            )
        if changed.rowcount != 1:
            raise RuntimeError("Protection leg is not available for cancel-intent evidence")

    def finish_cancel_confirmed(self, protection_id: str, *, broker_raw_status: str) -> None:
        """A proven broker cancellation (a broker-confirmed cancellation
        acknowledgement): the
        leg is definitively resolved and no longer working. ``status``
        transitions to the schema's existing terminal ``'CANCELLED'``
        value."""
        now = _now()
        with self._lock:
            changed = self._db.execute(
                """UPDATE broker_protection_orders
                   SET status='CANCELLED', cancel_status='CANCEL_CONFIRMED', result_json=?, updated_at=?
                   WHERE protection_id=? AND cancel_status='CANCELLING'""",
                (
                    json.dumps({"cancelRawStatus": broker_raw_status}, separators=(",", ":"), sort_keys=True),
                    now,
                    protection_id,
                ),
            )
        if changed.rowcount != 1:
            raise RuntimeError("Protection leg is not in a CANCELLING state")

    def finish_cancel_unknown(self, protection_id: str) -> None:
        """An ambiguous/timed-out cancel outcome -- exactly as unresolved as
        an initial-placement SUBMISSION_UNKNOWN or a modify's MODIFY_UNKNOWN.
        ``status`` is deliberately left at ``'SUBMITTED'`` (broker truth
        about whether the leg is actually still working is unknown either
        way -- this ledger must never claim it is safely gone); only
        ``cancel_status`` records the unresolved attempt. Never automatically
        retried -- see ``has_unresolved_cancel_unknown``, which blocks all
        further close/flatten action on this specific contract until
        reconciled."""
        with self._lock:
            changed = self._db.execute(
                """UPDATE broker_protection_orders SET cancel_status='CANCEL_UNKNOWN', updated_at=?
                   WHERE protection_id=? AND cancel_status='CANCELLING'""",
                (_now(), protection_id),
            )
        if changed.rowcount != 1:
            raise RuntimeError("Protection leg is not in a CANCELLING state")

    def mark_filled(self, protection_id: str, *, execution_evidence: dict[str, Any]) -> bool:
        """Resolve a working leg to FILLED on positive broker execution evidence.

        Only ever called with real broker_executions rows for this leg's own
        order_ref -- never inferred from a leg's disappearance from the open
        order list, which is equally consistent with a cancel.
        """
        with self._lock:
            changed = self._db.execute(
                """UPDATE broker_protection_orders
                   SET status='FILLED', result_json=?, updated_at=?
                   WHERE protection_id=? AND status='SUBMITTED'""",
                (
                    json.dumps(execution_evidence, separators=(",", ":"), sort_keys=True),
                    _now(),
                    protection_id,
                ),
            )
        return changed.rowcount == 1

    # ---- synthetic stop lifecycle (Phase 6: Robinhood) -------------------
    #
    # Mirrors the modify/cancel machinery above exactly: durable intent
    # before the broker call, ambiguity recorded rather than guessed, and a
    # mid-flight crash swept to the UNKNOWN state on the next construction.

    def synthetic_armed_legs(self) -> list[dict[str, Any]]:
        """Every synthetic stop this ledger still holds as an armed, resting
        trigger. "Armed" is derived from the durable ``broker_order_id``
        prefix rather than from ``synthetic_status`` alone, so a crash
        between ``finish()`` and any later status write can never silently
        leave a stop unsupervised. A leg with a cancel in flight or already
        attempted (``cancel_status`` non-NULL) is deliberately excluded --
        firing a stop whose cancellation is unresolved could oversell."""
        with self._lock:
            rows = self._db.execute(
                """SELECT * FROM broker_protection_orders
                   WHERE role='STOP_LOSS' AND status='SUBMITTED'
                     AND cancel_status IS NULL
                     AND broker_order_id LIKE ?
                     AND (synthetic_status IS NULL OR synthetic_status='ARMED')
                   ORDER BY protection_id""",
                (SYNTHETIC_STOP_ORDER_ID_PREFIX + "%",),
            ).fetchall()
        return [dict(row) for row in rows]

    def record_synthetic_fire_intent(self, protection_id: str) -> None:
        """Durable evidence that this app is about to send the stop's real
        marketable-limit SELL, committed before the broker call. Only ever
        transitions an armed leg, so two overlapping sweeps (or a replayed
        one) can never fire the same stop twice."""
        with self._lock:
            changed = self._db.execute(
                """UPDATE broker_protection_orders
                   SET synthetic_status='FIRING', updated_at=?
                   WHERE protection_id=? AND status='SUBMITTED' AND cancel_status IS NULL
                     AND (synthetic_status IS NULL OR synthetic_status='ARMED')""",
                (_now(), protection_id),
            )
        if changed.rowcount != 1:
            raise RuntimeError("Protection leg is not an armed synthetic stop")

    def finish_synthetic_fire_confirmed(
        self, protection_id: str, *, broker_order_id: str, raw_status: str
    ) -> None:
        """A broker-acknowledged fire. ``status`` stays ``'SUBMITTED'``: the
        SELL is working, not filled, and only real execution evidence (see
        ``mark_filled`` / ``ExecutionEngine.reconcile_protection_legs``) may
        resolve it. ``synthetic_order_id`` carries the real Robinhood order
        id so a later cancel targets the actual order, never the synthetic
        placeholder."""
        with self._lock:
            changed = self._db.execute(
                """UPDATE broker_protection_orders
                   SET synthetic_status='FIRED', synthetic_order_id=?, synthetic_note=?, updated_at=?
                   WHERE protection_id=? AND synthetic_status='FIRING'""",
                (broker_order_id, f"FIRED:{raw_status}", _now(), protection_id),
            )
        if changed.rowcount != 1:
            raise RuntimeError("Protection leg is not in a FIRING state")

    def finish_synthetic_fire_unknown(self, protection_id: str, *, reason: str) -> None:
        """An ambiguous fire outcome -- a real SELL may or may not be
        working at Robinhood. Never retried automatically; blocks new opens
        via ``has_unresolved_unknown`` until reconciled."""
        with self._lock:
            changed = self._db.execute(
                """UPDATE broker_protection_orders
                   SET synthetic_status='FIRE_UNKNOWN', synthetic_note=?, updated_at=?
                   WHERE protection_id=? AND synthetic_status='FIRING'""",
                (reason, _now(), protection_id),
            )
        if changed.rowcount != 1:
            raise RuntimeError("Protection leg is not in a FIRING state")

    def finish_synthetic_fire_blocked(self, protection_id: str, *, reason: str) -> None:
        """A *definitive* broker rejection of the fire itself. Resolved, not
        unresolved -- but deliberately NOT re-armed: an automatic retry loop
        against a broker that just definitively refused the order would
        hammer it every sweep. The leg is left visible as an unfired stop
        for the operator."""
        with self._lock:
            changed = self._db.execute(
                """UPDATE broker_protection_orders
                   SET synthetic_status='FIRE_REJECTED', synthetic_note=?, updated_at=?
                   WHERE protection_id=? AND synthetic_status='FIRING'""",
                (reason, _now(), protection_id),
            )
        if changed.rowcount != 1:
            raise RuntimeError("Protection leg is not in a FIRING state")

    def note_synthetic_stop_blocked(self, protection_id: str, *, reason: str) -> bool:
        """A supervisor pass that could not evaluate this stop (no fresh
        quote, missing contract, unusable position evidence). The leg stays
        ARMED so the next sweep retries -- never silently dropped -- and the
        reason is recorded for the operator."""
        with self._lock:
            changed = self._db.execute(
                """UPDATE broker_protection_orders
                   SET synthetic_status='ARMED', synthetic_note=?, updated_at=?
                   WHERE protection_id=? AND status='SUBMITTED'
                     AND (synthetic_status IS NULL OR synthetic_status='ARMED')""",
                (reason, _now(), protection_id),
            )
        return changed.rowcount == 1

    def retire_synthetic_stop(self, protection_id: str, *, reason: str) -> bool:
        """Retire a synthetic trigger that can no longer legitimately fire --
        its OCA sibling filled and the paired stop was actively resolved, or
        the broker reports no long quantity left to sell. This only ever
        disarms the app's own local trigger; it never claims the broker
        cancelled anything (nothing was ever sent to the broker for an armed
        synthetic stop)."""
        with self._lock:
            changed = self._db.execute(
                """UPDATE broker_protection_orders
                   SET synthetic_status='RETIRED', synthetic_note=?, updated_at=?
                   WHERE protection_id=? AND (synthetic_status IS NULL OR synthetic_status='ARMED')""",
                (reason, _now(), protection_id),
            )
        return changed.rowcount == 1

    def unresolved_synthetic_stops(self) -> list[dict[str, Any]]:
        """Every synthetic stop in an unresolved or operator-visible
        non-armed state -- the read backing reconciliation/operator
        surfacing. Never used to drive an automatic retry."""
        with self._lock:
            rows = self._db.execute(
                """SELECT protection_id, correlation_id, oca_group, trigger_price,
                          synthetic_status, synthetic_order_id, synthetic_note
                   FROM broker_protection_orders
                   WHERE synthetic_status IN ('FIRE_UNKNOWN','FIRE_REJECTED')"""
            ).fetchall()
        return [dict(row) for row in rows]

    def mark_cancelled_by_oca(self, protection_id: str, *, filled_sibling_id: str) -> bool:
        """Resolve a working leg to CANCELLED because its OCA sibling filled.

        A one-cancels-all group is a broker guarantee: once one leg of the
        group is confirmed filled, the broker has cancelled the others. That makes
        this positive evidence rather than an inference from absence.

        That reasoning is *only* valid at a broker that actually implements
        OCA. Robinhood does not, so this hard-refuses when the ledger was
        constructed with ``broker_oca_guaranteed=False`` -- on Robinhood the
        sibling's fill is evidence of nothing about the other leg, which is
        still live and must be actively cancelled (see
        ``ExecutionEngine._cancel_protection_leg_on_sibling_fill``).
        """
        if not self._broker_oca_guaranteed:
            raise RuntimeError(
                "The configured broker does not guarantee one-cancels-all; a sibling fill is not "
                "evidence that this leg was cancelled. A confirmed cancel is required."
            )
        with self._lock:
            changed = self._db.execute(
                """UPDATE broker_protection_orders
                   SET status='CANCELLED', result_json=?, updated_at=?
                   WHERE protection_id=? AND status='SUBMITTED' AND cancel_status IS NULL""",
                (
                    json.dumps(
                        {"cancelledBy": "OCA_SIBLING_FILLED", "filledSibling": filled_sibling_id},
                        separators=(",", ":"), sort_keys=True,
                    ),
                    _now(),
                    protection_id,
                ),
            )
        return changed.rowcount == 1

    def working_legs(self) -> list[dict[str, Any]]:
        """Every leg this ledger still believes is working at the broker."""
        with self._lock:
            rows = self._db.execute(
                "SELECT * FROM broker_protection_orders WHERE status='SUBMITTED' ORDER BY protection_id"
            ).fetchall()
        return [dict(row) for row in rows]

    # ---- reads ------------------------------------------------------------

    def get(self, protection_id: str) -> dict[str, Any] | None:
        with self._lock:
            return self._row_locked(protection_id)

    def legs(
        self,
        correlation_id: str,
        *,
        role: str,
        level_id: str | None = None,
        oca_group: str | None = None,
    ) -> list[dict[str, Any]]:
        """All rows (any top-up index) for one (correlation_id, role,
        level/oca) family, oldest first. TAKE_PROFIT families are queried by
        level_id (populated). STOP_LOSS rows keep level_id NULL by schema, so
        their family can be selected either by one exact oca_group or by the
        deterministic protection_id prefix for a paired level. The latter is
        required once later-fill top-ups receive distinct OCA groups."""
        if role not in ROLES:
            raise ValueError("Unsupported protection role")
        with self._lock:
            if role == "TAKE_PROFIT":
                rows = self._db.execute(
                    """SELECT * FROM broker_protection_orders
                       WHERE correlation_id=? AND role='TAKE_PROFIT' AND level_id=?
                       ORDER BY protection_id""",
                    (correlation_id, level_id),
                ).fetchall()
            elif level_id is not None:
                rows = self._db.execute(
                    """SELECT * FROM broker_protection_orders
                       WHERE correlation_id=? AND role='STOP_LOSS'
                       ORDER BY protection_id""",
                    (correlation_id,),
                ).fetchall()
                prefix = f"{correlation_id}:STOP:{level_id}"
                rows = [
                    row
                    for row in rows
                    if row["protection_id"] == prefix
                    or row["protection_id"].startswith(f"{prefix}:")
                ]
            else:
                rows = self._db.execute(
                    """SELECT * FROM broker_protection_orders
                       WHERE correlation_id=? AND role='STOP_LOSS' AND oca_group=?
                       ORDER BY protection_id""",
                    (correlation_id, oca_group),
                ).fetchall()
        return [dict(row) for row in rows]

    def legs_for_correlation(self, correlation_id: str) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._db.execute(
                "SELECT * FROM broker_protection_orders WHERE correlation_id=? ORDER BY protection_id",
                (correlation_id,),
            ).fetchall()
        return [dict(row) for row in rows]

    def has_unresolved_unknown(self) -> bool:
        # Covers an ambiguous *initial placement* (status), an ambiguous
        # *modify* of an already-placed leg (modify_status, Phase 4), and an
        # ambiguous synthetic-stop *fire* (synthetic_status, Phase 6 -- a
        # real SELL that may or may not be working at Robinhood). Every kind
        # of unresolved broker outcome must globally block new opens
        # identically (see ExecutionEngine._verify_readiness).
        with self._lock:
            row = self._db.execute(
                """SELECT 1 FROM broker_protection_orders
                   WHERE status='SUBMISSION_UNKNOWN' OR modify_status='MODIFY_UNKNOWN'
                      OR synthetic_status='FIRE_UNKNOWN' LIMIT 1"""
            ).fetchone()
        return row is not None

    def has_unresolved_cancel_unknown(self, *, account: str, con_id: int) -> bool:
        """Contract-scoped (never global) ambiguity check -- deliberately
        distinct from ``has_unresolved_unknown`` above, which blocks every
        new open globally. An unresolved protection-leg cancel only blocks
        further close/flatten action (and further cancel attempts) on this
        *specific* contract; it must never block an unrelated open, or a
        close on a different contract, the way an unresolved protection
        *placement*/*modify* ambiguity does (see AGENTS.md's explicit
        close-ambiguity scoping and ExecutionEngine.
        _verify_close_contract_not_ambiguous).

        ``broker_protection_orders`` has no ``con_id`` column of its own --
        correlated here via the owning entry's persisted contract in
        ``broker_submissions`` (same shared connection/database)."""
        with self._lock:
            rows = self._db.execute(
                """SELECT s.contract_json FROM broker_protection_orders p
                   JOIN broker_submissions s ON s.correlation_id = p.correlation_id
                   WHERE p.cancel_status='CANCEL_UNKNOWN' AND s.account=?""",
                (account,),
            ).fetchall()
        for row in rows:
            contract_json = row["contract_json"]
            if not contract_json:
                continue
            contract = json.loads(contract_json)
            if contract.get("con_id") == con_id:
                return True
        return False

    def unresolved_cancel_unknown_legs(self) -> list[dict[str, Any]]:
        """Every protection leg with ``cancel_status='CANCEL_UNKNOWN'`` --
        the globally-unscoped read backing a reconciliation-summary count
        (GET /private/v1/reconciliation), distinct from
        ``has_unresolved_cancel_unknown``'s per-account/con_id gating check
        above, which remains the sole enforcement point for blocking a
        further close/flatten."""
        with self._lock:
            rows = self._db.execute(
                """SELECT protection_id, correlation_id, role, oca_group FROM broker_protection_orders
                   WHERE cancel_status='CANCEL_UNKNOWN'"""
            ).fetchall()
        return [dict(row) for row in rows]

    def _row_locked(self, protection_id: str) -> dict[str, Any] | None:
        row = self._db.execute(
            "SELECT * FROM broker_protection_orders WHERE protection_id=?", (protection_id,)
        ).fetchone()
        return dict(row) if row else None


# ---- deterministic identifiers ------------------------------------------


def take_profit_protection_id(correlation_id: str, level_id: str, *, index: int = 1) -> str:
    base = f"{correlation_id}:TP:{level_id}"
    return base if index == 1 else f"{base}:{index}"


def stop_loss_protection_id(correlation_id: str, level_id: str, *, index: int = 1) -> str:
    # level_id here identifies which take-profit slice this stop-loss order
    # is quantity-matched and OCA-paired with (per-slice stops, not one
    # monolithic stop order -- see module docstring). The `level_id` *column*
    # on the row itself stays NULL for STOP_LOSS rows per the schema
    # contract; this is purely part of the deterministic primary-key string.
    base = f"{correlation_id}:STOP:{level_id}"
    return base if index == 1 else f"{base}:{index}"


def protection_oca_group(correlation_id: str, level_id: str, *, index: int = 1) -> str:
    key = f"{correlation_id}:{level_id}:{index}"
    digest = hashlib.sha256(key.encode("utf-8")).hexdigest()
    return "QTOCA" + digest[:27]


def protection_order_ref(correlation_id: str, level_id_or_stop: str, role: str) -> str:
    key = f"{correlation_id}:{level_id_or_stop}:{role}"
    digest = hashlib.sha256(key.encode("utf-8")).hexdigest()
    return "QT" + digest[:30]


# ---- largest-remainder allocation ----------------------------------------


def largest_remainder_allocation(quantity: int, levels: list[dict[str, Any]]) -> dict[str, int]:
    """Deterministic, exact (pure Decimal, no floats) largest-remainder
    distribution of ``quantity`` across take-profit ``levels`` by their
    ``allocationPercent``. Sigma(qty_i) == quantity always, since
    allocationPercent already sums to exactly 100 (enforced by
    management.validate_management_policy). Ties in the leftover-unit
    distribution favor the earlier (lower-trigger) level -- Python's sort is
    stable, so sorting descending by remainder preserves each level's
    original (ascending-trigger) relative order among equal remainders.
    """
    if isinstance(quantity, bool) or not isinstance(quantity, int) or quantity < 0:
        raise ValueError("quantity must be a non-negative integer")
    total = Decimal(quantity)
    raw: dict[str, int] = {}
    remainder: dict[str, Decimal] = {}
    allocated = 0
    for level in levels:
        level_id = level["levelId"]
        allocation_percent = Decimal(str(level["allocationPercent"]))
        exact = (total * allocation_percent) / Decimal("100")
        floor_qty = int(exact.to_integral_value(rounding=ROUND_FLOOR))
        raw[level_id] = floor_qty
        remainder[level_id] = exact - floor_qty
        allocated += floor_qty
    leftover = quantity - allocated
    if leftover > 0:
        # Deficit is always < len(levels): each remainder is in [0, 1), so
        # their sum (which the integer deficit must equal, since `total` and
        # `allocated` are both integers) cannot reach len(levels).
        ordered = sorted(levels, key=lambda level: remainder[level["levelId"]], reverse=True)
        for level in ordered[:leftover]:
            raw[level["levelId"]] += 1
    return raw


def _now() -> str:
    return datetime.now(UTC).isoformat()
