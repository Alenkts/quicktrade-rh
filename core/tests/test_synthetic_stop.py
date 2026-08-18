"""Durability tests for the Robinhood synthetic-stop lifecycle.

Robinhood has no option stop order, so a stop's trigger is held by this app
rather than by the broker. That makes this ledger the only thing standing
between a position and an unsupervised loss, and every state transition here
has to survive a crash the same way the rest of the codebase's broker
side effects do: durable intent before the call, ambiguity recorded rather
than guessed, and never an automatic replay.
"""

import tempfile
import unittest
from pathlib import Path

from quickytrade_core.protection import (
    SYNTHETIC_STOP_ORDER_ID_PREFIX,
    ProtectionLedger,
)
from quickytrade_core.registry import SubmissionRegistry

CORRELATION_ID = "corr-1"
LEVEL_ID = "tp1"


class SyntheticStopLifecycleTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.db_path = Path(self.temp.name) / "state.sqlite3"
        self.registry = SubmissionRegistry(self.db_path)
        self.ledger = ProtectionLedger(self.registry.connection, self.registry.lock)

    def tearDown(self):
        self.registry.close()
        self.temp.cleanup()

    def _arm(self, protection_id="corr-1:STOP:tp1", *, oca_group="QTOCA-1", quantity=2):
        """Drive a stop leg through the real claim -> evidence -> finish path
        to an armed synthetic stop, exactly as _submit_protection_leg does."""
        self.ledger.claim_leg(
            protection_id,
            correlation_id=CORRELATION_ID,
            role="STOP_LOSS",
            level_id=None,
            oca_group=oca_group,
            quantity=quantity,
        )
        self.ledger.record_broker_call_evidence(
            protection_id,
            trigger_price="1.20",
            limit_price="1.15",
            order_ref=f"QT{protection_id}",
        )
        self.ledger.finish(
            protection_id,
            status="SUBMITTED",
            result={"status": "SUBMITTED"},
            broker_order_id=f"{SYNTHETIC_STOP_ORDER_ID_PREFIX}{protection_id}",
        )
        return protection_id

    # ---- arming ---------------------------------------------------------

    def test_armed_synthetic_stop_is_supervised(self):
        protection_id = self._arm()

        armed = self.ledger.synthetic_armed_legs()

        self.assertEqual([row["protection_id"] for row in armed], [protection_id])
        self.assertEqual(armed[0]["trigger_price"], "1.20")

    def test_a_real_broker_stop_is_not_treated_as_synthetic(self):
        """IBKR legs carry a real broker order id and must never be picked up
        by the synthetic supervisor -- the broker owns their trigger."""
        self.ledger.claim_leg(
            "ibkr-leg",
            correlation_id=CORRELATION_ID,
            role="STOP_LOSS",
            level_id=None,
            oca_group="QTOCA-9",
            quantity=1,
        )
        self.ledger.record_broker_call_evidence(
            "ibkr-leg", trigger_price="1.20", limit_price="1.15", order_ref="QTibkr"
        )
        self.ledger.finish(
            "ibkr-leg", status="SUBMITTED", result={}, broker_order_id="12345"
        )

        self.assertEqual(self.ledger.synthetic_armed_legs(), [])

    def test_a_leg_with_a_cancel_in_flight_is_not_armed(self):
        """Firing a stop whose cancellation is unresolved could oversell."""
        protection_id = self._arm()
        self.ledger.record_cancel_intent(protection_id)

        self.assertEqual(self.ledger.synthetic_armed_legs(), [])

    # ---- firing ---------------------------------------------------------

    def test_fire_intent_is_once_only(self):
        """Two overlapping sweeps, or a replayed one, must never fire the
        same stop twice -- that would sell the position twice."""
        protection_id = self._arm()
        self.ledger.record_synthetic_fire_intent(protection_id)

        with self.assertRaises(RuntimeError):
            self.ledger.record_synthetic_fire_intent(protection_id)

    def test_firing_leg_is_no_longer_armed(self):
        protection_id = self._arm()
        self.ledger.record_synthetic_fire_intent(protection_id)

        self.assertEqual(self.ledger.synthetic_armed_legs(), [])

    def test_confirmed_fire_records_the_real_broker_order_id(self):
        """A later cancel has to target the actual Robinhood order, never the
        synthetic placeholder."""
        protection_id = self._arm()
        self.ledger.record_synthetic_fire_intent(protection_id)
        self.ledger.finish_synthetic_fire_confirmed(
            protection_id, broker_order_id="rh-real-77", raw_status="confirmed"
        )

        row = self.ledger.get(protection_id)
        self.assertEqual(row["synthetic_status"], "FIRED")
        self.assertEqual(row["synthetic_order_id"], "rh-real-77")
        # The SELL is working, not filled: only real execution evidence may
        # resolve it.
        self.assertEqual(row["status"], "SUBMITTED")

    def test_blocked_evaluation_leaves_the_stop_armed_for_the_next_sweep(self):
        """A stop that could not be evaluated (no fresh quote) must not be
        silently dropped -- it stays armed and the reason is recorded."""
        protection_id = self._arm()

        noted = self.ledger.note_synthetic_stop_blocked(
            protection_id, reason="SYNTHETIC_STOP_QUOTE_UNAVAILABLE"
        )

        self.assertTrue(noted)
        armed = self.ledger.synthetic_armed_legs()
        self.assertEqual([row["protection_id"] for row in armed], [protection_id])
        self.assertEqual(armed[0]["synthetic_note"], "SYNTHETIC_STOP_QUOTE_UNAVAILABLE")

    def test_definitive_rejection_is_not_re_armed(self):
        """An automatic retry against a broker that just definitively refused
        the order would hammer it every sweep."""
        protection_id = self._arm()
        self.ledger.record_synthetic_fire_intent(protection_id)
        self.ledger.finish_synthetic_fire_blocked(protection_id, reason="REJECTED")

        self.assertEqual(self.ledger.synthetic_armed_legs(), [])
        self.assertIn(
            protection_id,
            [row["protection_id"] for row in self.ledger.unresolved_synthetic_stops()],
        )

    # ---- crash recovery -------------------------------------------------

    def test_crash_mid_fire_sweeps_to_unknown_and_is_never_replayed(self):
        """A process loss between the durable intent write and the broker
        acknowledgement is inherently ambiguous: a real SELL may or may not
        be working at Robinhood. It must not be re-fired on restart."""
        protection_id = self._arm()
        self.ledger.record_synthetic_fire_intent(protection_id)

        # Simulate a restart against the same database.
        recovered = ProtectionLedger(self.registry.connection, self.registry.lock)

        row = recovered.get(protection_id)
        self.assertEqual(row["synthetic_status"], "FIRE_UNKNOWN")
        self.assertEqual(recovered.synthetic_armed_legs(), [])
        with self.assertRaises(RuntimeError):
            recovered.record_synthetic_fire_intent(protection_id)

    def test_unresolved_fire_is_surfaced_for_reconciliation(self):
        protection_id = self._arm()
        self.ledger.record_synthetic_fire_intent(protection_id)
        self.ledger.finish_synthetic_fire_unknown(protection_id, reason="ack timeout")

        unresolved = self.ledger.unresolved_synthetic_stops()
        self.assertEqual([row["protection_id"] for row in unresolved], [protection_id])
        self.assertEqual(unresolved[0]["synthetic_status"], "FIRE_UNKNOWN")

    def test_unresolved_fire_blocks_new_opens(self):
        """An ambiguous synthetic fire is exactly as unresolved as any other
        ambiguous submission and must gate new entries identically."""
        protection_id = self._arm()
        self.ledger.record_synthetic_fire_intent(protection_id)
        self.ledger.finish_synthetic_fire_unknown(protection_id, reason="ack timeout")

        self.assertTrue(self.ledger.has_unresolved_unknown())

    # ---- retirement (synthetic OCO) -------------------------------------

    def test_retiring_an_armed_stop_disarms_it(self):
        """When the paired take-profit fills, the app must actively retire
        its own trigger -- nothing was ever sent to the broker, so this
        claims no broker cancellation."""
        protection_id = self._arm()

        retired = self.ledger.retire_synthetic_stop(
            protection_id, reason="OCA_SIBLING_FILLED"
        )

        self.assertTrue(retired)
        self.assertEqual(self.ledger.synthetic_armed_legs(), [])
        self.assertEqual(self.ledger.get(protection_id)["synthetic_status"], "RETIRED")

    def test_retiring_an_already_fired_stop_is_refused(self):
        """Once a real SELL is working at the broker, disarming the local
        trigger would wrongly suggest nothing is outstanding."""
        protection_id = self._arm()
        self.ledger.record_synthetic_fire_intent(protection_id)
        self.ledger.finish_synthetic_fire_confirmed(
            protection_id, broker_order_id="rh-real-77", raw_status="confirmed"
        )

        self.assertFalse(
            self.ledger.retire_synthetic_stop(protection_id, reason="OCA_SIBLING_FILLED")
        )


if __name__ == "__main__":
    unittest.main()
