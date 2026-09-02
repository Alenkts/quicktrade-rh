"""End-to-end tests for ExecutionEngine.run_synthetic_stop_supervisor() and
the Robinhood-mode OCO cancel, driven through the real engine rather than
the ledger directly (see test_synthetic_stop.py for ledger-only coverage).

Robinhood has no option stop order and no OCO, so these two mechanisms are
the entire stop-loss and one-cancels-all story for `broker_mode="robinhood"`.
"""

from __future__ import annotations

import hashlib
import tempfile
import unittest
import uuid
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path

from quickytrade_core.config import CoreConfig
from quickytrade_core.domain import (
    BrokerAcknowledgement,
    BrokerAmbiguousError,
    OptionChain,
    Position,
    PriceIncrement,
    QualifiedContract,
    Quote,
    Readiness,
)
from quickytrade_core.engine import ExecutionEngine, _contract_to_json
from quickytrade_core.execution_ledger import ExecutionLedger, ExecutionRecord
from quickytrade_core.protection import SYNTHETIC_STOP_ORDER_ID_PREFIX, ProtectionLedger
from quickytrade_core.registry import SubmissionRegistry

NOW = datetime(2026, 7, 21, 14, 0, tzinfo=UTC)


def underlying() -> QualifiedContract:
    return QualifiedContract(
        con_id=100, symbol="QQQ", sec_type="STK", exchange="SMART",
        primary_exchange="NASDAQ", currency="USD", local_symbol="QQQ",
    )


def option() -> QualifiedContract:
    return QualifiedContract(
        con_id=201, symbol="QQQ", sec_type="OPT", exchange="SMART", currency="USD",
        local_symbol="QQQ OPT C 100", expiry="20260918", strike=Decimal("100"), right="C",
        multiplier="100", trading_class="QQQ", valid_exchanges=("SMART",),
        market_rule_ids=(26,), min_tick=Decimal("0.05"),
    )


def management_policy():
    return {
        "policyId": "paper-balanced-v1",
        "version": 1,
        "takeProfitLevels": [
            {"levelId": "TP1", "triggerPercent": "20", "allocationPercent": "100"},
        ],
        "stopLossPercent": "25",
    }


class RobinhoodFakeTransport:
    """Robinhood-shaped: place_stop_limit_order returns a synthetic
    placeholder rather than a real broker acknowledgement, mirroring
    RobinhoodTransport's live branch."""

    def __init__(self):
        self.managed_accounts = ("RH_ACC",)
        self.environment = "PAPER"
        self.reconciled = True
        self.underlying = underlying()
        self.chain = OptionChain(
            exchange="SMART", underlying_con_id=100, trading_class="QQQ", multiplier="100",
            expirations=("20260918",), strikes=(Decimal("99"), Decimal("100"), Decimal("101")),
        )
        self.underlying_quote = Quote(Decimal("100.20"), Decimal("100.30"), NOW, "LIVE")
        self.option_bid = Decimal("1.00")
        self.rules = (PriceIncrement(Decimal("0"), Decimal("0.05")),)
        self.position_rows: list[Position] = [
            Position(account="RH_ACC", contract=option(), quantity=Decimal(1), average_cost=Decimal("1.00"))
        ]
        self.placed_take_profit: list = []  # protection TAKE_PROFIT SELL LMT (tif=GTC)
        self.placed_synthetic_fire: list = []  # synthetic stop's real SELL (tif=DAY)
        self.placed_stop: list = []
        self.cancelled: list = []
        self.quote_error: Exception | None = None
        self.option_quote_calls = 0
        self.next_fire_result: object = BrokerAcknowledgement(
            order_id="rh-real-99", client_id="rh", perm_id=None, raw_status="confirmed"
        )

    def start(self): pass
    def stop(self): pass

    def readiness(self):
        return Readiness(True, True, True, self.reconciled, self.managed_accounts, self.environment, False)

    def qualify_underlying(self, symbol): return self.underlying
    def option_chains(self, underlying_contract): return (self.chain,)

    def qualify_option(self, *, underlying, expiry, strike, right, exchange, trading_class, multiplier):
        return option()

    def quote(self, contract):
        if self.quote_error is not None:
            raise self.quote_error
        if contract.sec_type == "STK":
            return self.underlying_quote
        self.option_quote_calls += 1
        return Quote(self.option_bid, self.option_bid + Decimal("0.03"), NOW, "LIVE")

    def market_rule(self, contract):
        return self.rules

    def positions(self, account):
        return tuple(self.position_rows)

    def working_orders(self, account):
        return ()

    def place_limit_order(self, request):
        if request.tif == "GTC":
            self.placed_take_profit.append(request)
            return BrokerAcknowledgement(
                order_id="tp-order-1", client_id="rh", perm_id=None, raw_status="confirmed"
            )
        # This is the synthetic stop's real SELL, submitted DAY tif.
        self.placed_synthetic_fire.append(request)
        result = self.next_fire_result
        if isinstance(result, Exception):
            raise result
        return result

    def place_stop_limit_order(self, request):
        # Mirrors RobinhoodTransport's live branch: nothing sent to the
        # broker, a locally-minted synthetic order id acknowledged instead.
        self.placed_stop.append(request)
        return BrokerAcknowledgement(
            order_id=f"{SYNTHETIC_STOP_ORDER_ID_PREFIX}{uuid.uuid4()}",
            client_id="rh", perm_id=None, raw_status="SYNTHETIC_STOP_ARMED",
        )

    def cancel_order(self, order_id):
        self.cancelled.append(order_id)
        from quickytrade_core.domain import CancelAcknowledgement
        return CancelAcknowledgement(order_id=order_id, raw_status="cancelled")


class SyntheticStopSupervisorTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.config = CoreConfig(
            selected_account="RH_ACC",
            rh_account_number="RH_ACC",
            # This app's execution core only ever runs in Robinhood mode.
            # Keeping rh_simulated True avoids the live-trading-confirmation
            # gate in CoreConfig.validate(), which is orthogonal to what
            # these tests cover.
            rh_simulated=True,
            allowed_symbols=frozenset({"QQQ"}),
            trading_class_allowlist=frozenset({"QQQ"}),
            state_db_path=Path(self.temp.name) / "state.sqlite3",
            service_token="x" * 32,
        )
        self.registry = SubmissionRegistry(self.config.state_db_path)
        self.ledger = ExecutionLedger(self.registry.connection, self.registry.lock)
        self.protection_ledger = ProtectionLedger(self.registry.connection, self.registry.lock)
        self.transport = RobinhoodFakeTransport()
        self.engine = ExecutionEngine(
            config=self.config,
            transport=self.transport,
            registry=self.registry,
            ledger=self.ledger,
            protection_ledger=self.protection_ledger,
            clock=lambda: NOW,
        )

    def tearDown(self):
        self.registry.close()
        self.temp.cleanup()

    def _seed_filled_entry(self, correlation_id="corr-1") -> QualifiedContract:
        contract = option()
        order_ref = "QT" + hashlib.sha256(correlation_id.encode("utf-8")).hexdigest()[:30]
        self.registry.claim(
            correlation_id, 1, "hash-" + correlation_id,
            source="MANUAL_UI", management_mode="APP_MANAGED", management_policy=management_policy(),
        )
        self.registry.record_broker_call_evidence(
            correlation_id, account="RH_ACC", action="OPEN_LONG_CALL",
            contract=_contract_to_json(contract), side="BUY", quantity=1,
            limit_price="1.00", order_ref=order_ref, entry_correlation_id=None,
        )
        self.registry.finish(
            correlation_id, status="SUBMITTED", result={"status": "SUBMITTED"},
            account="RH_ACC", action="OPEN_LONG_CALL", contract=_contract_to_json(contract),
        )
        self.ledger.record_execution(ExecutionRecord(
            exec_id=f"exec-{correlation_id}", order_ref=order_ref, order_id=700, perm_id=900,
            account="RH_ACC", con_id=contract.con_id, symbol=contract.symbol, side="BOT",
            shares="1", price="1.00", cum_qty="1", avg_price="1.00",
            exec_time="20260721  10:00:00", source="LIVE_CALLBACK", raw={},
        ))
        return contract

    def _arm_stop_via_engine(self, correlation_id="corr-1"):
        self._seed_filled_entry(correlation_id)
        self.engine.ensure_protection(correlation_id)
        armed = self.protection_ledger.synthetic_armed_legs()
        self.assertEqual(len(armed), 1, "engine should have armed exactly one synthetic stop")
        return armed[0]

    # ---- placement never reaches the broker ------------------------------

    def test_ensure_protection_never_sends_a_stop_to_robinhood(self):
        self._arm_stop_via_engine()
        # The engine calls transport.place_stop_limit_order (which itself
        # never forwards to Robinhood -- see RobinhoodTransport). No
        # marketable SELL should exist yet.
        self.assertEqual(self.transport.placed_synthetic_fire, [])

    # ---- breach detection --------------------------------------------

    def test_stop_does_not_fire_while_bid_stays_above_trigger(self):
        leg = self._arm_stop_via_engine()
        trigger = Decimal(leg["trigger_price"])
        self.transport.option_bid = trigger + Decimal("0.10")

        result = self.engine.run_synthetic_stop_supervisor()

        self.assertEqual(result, {"evaluated": 1, "fired": 0, "blocked": 0})
        self.assertEqual(self.transport.placed_synthetic_fire, [])
        still_armed = self.protection_ledger.synthetic_armed_legs()
        self.assertEqual([row["protection_id"] for row in still_armed], [leg["protection_id"]])

    def test_same_contract_stop_legs_share_one_quote_per_sweep(self):
        leg = self._arm_stop_via_engine()
        self.protection_ledger.synthetic_armed_legs = lambda: [leg, leg]

        result = self.engine.run_synthetic_stop_supervisor()

        self.assertEqual(2, result["evaluated"])
        self.assertEqual(1, self.transport.option_quote_calls)
        self.assertEqual([], self.transport.placed_synthetic_fire)

    def test_stop_fires_once_bid_breaches_trigger(self):
        leg = self._arm_stop_via_engine()
        trigger = Decimal(leg["trigger_price"])
        self.transport.option_bid = trigger - Decimal("0.05")

        result = self.engine.run_synthetic_stop_supervisor()

        self.assertEqual(result, {"evaluated": 1, "fired": 1, "blocked": 0})
        self.assertEqual(len(self.transport.placed_synthetic_fire), 1)
        fired_row = self.protection_ledger.get(leg["protection_id"])
        self.assertEqual(fired_row["synthetic_status"], "FIRED")
        self.assertEqual(fired_row["synthetic_order_id"], "rh-real-99")
        # The SELL is only working, not filled.
        self.assertEqual(fired_row["status"], "SUBMITTED")

    def test_repeated_sweeps_after_firing_do_not_fire_again(self):
        """Idempotency across sweeps: once FIRED, further sweeps must not
        re-select the leg at all (it is no longer 'armed')."""
        leg = self._arm_stop_via_engine()
        trigger = Decimal(leg["trigger_price"])
        self.transport.option_bid = trigger - Decimal("0.05")

        first = self.engine.run_synthetic_stop_supervisor()
        second = self.engine.run_synthetic_stop_supervisor()

        self.assertEqual(first["fired"], 1)
        self.assertEqual(second, {"evaluated": 0, "fired": 0, "blocked": 0})
        self.assertEqual(len(self.transport.placed_synthetic_fire), 1)

    def test_repeated_sweeps_while_unbreached_stay_idempotent(self):
        leg = self._arm_stop_via_engine()
        trigger = Decimal(leg["trigger_price"])
        self.transport.option_bid = trigger + Decimal("0.10")

        for _ in range(3):
            self.engine.run_synthetic_stop_supervisor()

        self.assertEqual(self.transport.placed_synthetic_fire, [])
        self.assertEqual(len(self.protection_ledger.synthetic_armed_legs()), 1)

    def test_quote_failure_blocks_without_firing_or_dropping_the_stop(self):
        leg = self._arm_stop_via_engine()
        self.transport.quote_error = BrokerAmbiguousError("QUOTE_UNAVAILABLE", "no market")

        result = self.engine.run_synthetic_stop_supervisor()

        self.assertEqual(result, {"evaluated": 1, "fired": 0, "blocked": 1})
        self.assertEqual(self.transport.placed_synthetic_fire, [])
        armed = self.protection_ledger.synthetic_armed_legs()
        self.assertEqual([row["protection_id"] for row in armed], [leg["protection_id"]])

    def test_ambiguous_fire_lands_in_fire_unknown_and_blocks_new_opens(self):
        leg = self._arm_stop_via_engine()
        trigger = Decimal(leg["trigger_price"])
        self.transport.option_bid = trigger - Decimal("0.05")
        self.transport.next_fire_result = BrokerAmbiguousError("SUBMISSION_UNKNOWN", "ack timeout")

        result = self.engine.run_synthetic_stop_supervisor()

        self.assertEqual(result, {"evaluated": 1, "fired": 0, "blocked": 1})
        row = self.protection_ledger.get(leg["protection_id"])
        self.assertEqual(row["synthetic_status"], "FIRE_UNKNOWN")
        self.assertTrue(self.protection_ledger.has_unresolved_unknown())

    # ---- restart mid-fire -------------------------------------------------

    def test_restart_between_intent_and_ack_is_never_replayed(self):
        leg = self._arm_stop_via_engine()
        self.protection_ledger.record_synthetic_fire_intent(leg["protection_id"])

        # A fresh ProtectionLedger against the same connection simulates the
        # process restarting mid-fire.
        recovered = ProtectionLedger(self.registry.connection, self.registry.lock)
        recovered_engine = ExecutionEngine(
            config=self.config, transport=self.transport, registry=self.registry,
            ledger=self.ledger, protection_ledger=recovered, clock=lambda: NOW,
        )

        result = recovered_engine.run_synthetic_stop_supervisor()

        self.assertEqual(result, {"evaluated": 0, "fired": 0, "blocked": 0})
        self.assertEqual(self.transport.placed_synthetic_fire, [])
        self.assertEqual(recovered.get(leg["protection_id"])["synthetic_status"], "FIRE_UNKNOWN")

    # ---- synthetic OCO cancel ----------------------------------------

    def test_confirmed_take_profit_fill_actively_cancels_the_paired_stop(self):
        """Robinhood: nobody cancelled anything. A confirmed TP fill must
        drive an active resolution of the paired stop, never an inference
        from the sibling's fill alone."""
        contract = self._seed_filled_entry()
        self.engine.ensure_protection("corr-1")
        stop_leg = self.protection_ledger.synthetic_armed_legs()[0]
        tp_leg = self.protection_ledger.legs("corr-1", role="TAKE_PROFIT", level_id="TP1")[0]

        # Record broker execution evidence for the TP leg's own order_ref so
        # reconcile_protection_legs has positive fill evidence.
        self.ledger.record_execution(ExecutionRecord(
            exec_id="exec-tp-fill", order_ref=tp_leg["order_ref"], order_id="tp-order-1", perm_id=None,
            account="RH_ACC", con_id=contract.con_id, symbol=contract.symbol, side="SLD",
            shares="1", price="1.30", cum_qty="1", avg_price="1.30",
            exec_time="20260721  10:05:00", source="LIVE_CALLBACK", raw={},
        ))

        self.engine.reconcile_protection_legs()

        self.assertEqual(self.transport.cancelled, [stop_leg["broker_order_id"]])
        stop_row = self.protection_ledger.get(stop_leg["protection_id"])
        self.assertEqual(stop_row["status"], "CANCELLED")
        self.assertEqual(stop_row["cancel_status"], "CANCEL_CONFIRMED")

    def test_ambiguous_cancel_lands_in_cancel_unknown_and_blocks_further_close(self):
        contract = self._seed_filled_entry()
        self.engine.ensure_protection("corr-1")
        stop_leg = self.protection_ledger.synthetic_armed_legs()[0]
        tp_leg = self.protection_ledger.legs("corr-1", role="TAKE_PROFIT", level_id="TP1")[0]

        self.ledger.record_execution(ExecutionRecord(
            exec_id="exec-tp-fill-2", order_ref=tp_leg["order_ref"], order_id="tp-order-1", perm_id=None,
            account="RH_ACC", con_id=contract.con_id, symbol=contract.symbol, side="SLD",
            shares="1", price="1.30", cum_qty="1", avg_price="1.30",
            exec_time="20260721  10:05:00", source="LIVE_CALLBACK", raw={},
        ))

        def _ambiguous_cancel(order_id):
            raise BrokerAmbiguousError("CANCEL_UNKNOWN", "ack timeout")

        self.transport.cancel_order = _ambiguous_cancel

        self.engine.reconcile_protection_legs()

        stop_row = self.protection_ledger.get(stop_leg["protection_id"])
        self.assertEqual(stop_row["cancel_status"], "CANCEL_UNKNOWN")
        # Broker truth is unknown either way -- status must NOT be claimed
        # CANCELLED.
        self.assertNotEqual(stop_row["status"], "CANCELLED")
        self.assertTrue(
            self.protection_ledger.has_unresolved_cancel_unknown(
                account="RH_ACC", con_id=contract.con_id
            )
        )


if __name__ == "__main__":
    unittest.main()
