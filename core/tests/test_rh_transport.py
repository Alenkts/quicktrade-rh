"""Unit tests for RobinhoodTransport."""

import unittest
from decimal import Decimal

from quickytrade_core.config import CoreConfig
from quickytrade_core.domain import (
    LimitOrderRequest,
    StopLimitOrderRequest,
)
from quickytrade_core.rh_transport import RobinhoodTransport


class RobinhoodTransportTests(unittest.TestCase):
    def setUp(self):
        self.config = CoreConfig(
            broker_mode="robinhood",
            selected_account="RH_SIM_TEST_ACCOUNT",
            rh_account_number="RH_SIM_TEST_ACCOUNT",
            rh_simulated=True,
            service_token="x" * 32,
        )
        self.transport = RobinhoodTransport(self.config)
        self.transport.start()

    def tearDown(self):
        self.transport.stop()

    def test_readiness_simulated(self):
        ready = self.transport.readiness()
        self.assertTrue(ready.connected)
        self.assertTrue(ready.handshake_complete)
        self.assertEqual(ready.environment, "PAPER")
        self.assertIn("RH_SIM_TEST_ACCOUNT", ready.managed_accounts)

    def test_qualify_underlying(self):
        contract = self.transport.qualify_underlying("SPY")
        self.assertEqual(contract.symbol, "SPY")
        self.assertEqual(contract.sec_type, "STK")

    def test_option_chains(self):
        underlying = self.transport.qualify_underlying("SPY")
        chains = self.transport.option_chains(underlying)
        self.assertEqual(len(chains), 1)
        self.assertEqual(chains[0].trading_class, "SPY")
        self.assertTrue(len(chains[0].expirations) > 0)
        self.assertTrue(len(chains[0].strikes) > 0)

    def test_qualify_option_and_quote(self):
        underlying = self.transport.qualify_underlying("SPY")
        opt = self.transport.qualify_option(
            underlying=underlying,
            expiry="20260818",
            strike=Decimal("560.00"),
            right="C",
            exchange="SMART",
            trading_class="SPY",
            multiplier="100",
        )
        self.assertEqual(opt.local_symbol, "SPY   260818C00560000")
        quote = self.transport.quote(opt)
        # This fixture is rh_simulated=True, so the price is app-generated,
        # not a Robinhood price. The source names that explicitly so a
        # simulated quote can never be mistaken for broker truth downstream.
        self.assertEqual(quote.source, "ROBINHOOD_SIMULATED")
        self.assertIsNotNone(quote.bid)
        self.assertIsNotNone(quote.ask)
        self.assertIsNotNone(quote.delta)

    def test_simulated_order_placement_and_position_lifecycle(self):
        underlying = self.transport.qualify_underlying("SPY")
        opt = self.transport.qualify_option(
            underlying=underlying,
            expiry="20260818",
            strike=Decimal("560.00"),
            right="C",
            exchange="SMART",
            trading_class="SPY",
            multiplier="100",
        )
        buy_req = LimitOrderRequest(
            account="RH_SIM_TEST_ACCOUNT",
            contract=opt,
            action="BUY",
            quantity=2,
            limit_price=Decimal("1.55"),
            tif="DAY",
            outside_rth=False,
            order_ref="test_entry",
        )
        ack = self.transport.place_limit_order(buy_req)
        self.assertIsNotNone(ack.order_id)
        self.assertEqual(ack.raw_status, "Filled")

        # Verify position was opened
        positions = self.transport.positions("RH_SIM_TEST_ACCOUNT")
        self.assertEqual(len(positions), 1)
        self.assertEqual(positions[0].contract.local_symbol, "SPY   260818C00560000")
        self.assertEqual(positions[0].quantity, Decimal(2))

        # Close position
        sell_req = LimitOrderRequest(
            account="RH_SIM_TEST_ACCOUNT",
            contract=opt,
            action="SELL",
            quantity=2,
            limit_price=Decimal("1.80"),
            tif="DAY",
            outside_rth=False,
            order_ref="test_close",
        )
        close_ack = self.transport.place_limit_order(sell_req)
        self.assertIsNotNone(close_ack.order_id)

        # Verify position is flat
        positions_after = self.transport.positions("RH_SIM_TEST_ACCOUNT")
        self.assertEqual(len(positions_after), 0)

    def test_simulated_stop_limit_order_and_cancel(self):
        underlying = self.transport.qualify_underlying("SPY")
        opt = self.transport.qualify_option(
            underlying=underlying,
            expiry="20260818",
            strike=Decimal("560.00"),
            right="C",
            exchange="SMART",
            trading_class="SPY",
            multiplier="100",
        )
        stop_req = StopLimitOrderRequest(
            account="RH_SIM_TEST_ACCOUNT",
            contract=opt,
            action="SELL",
            quantity=1,
            trigger_price=Decimal("1.20"),
            limit_price=Decimal("1.15"),
            tif="GTC",
            outside_rth=False,
            order_ref="test_stop",
        )
        ack = self.transport.place_stop_limit_order(stop_req)
        self.assertIsNotNone(ack.order_id)

        working = self.transport.working_orders("RH_SIM_TEST_ACCOUNT")
        self.assertEqual(len(working), 1)
        self.assertEqual(working[0].order_id, ack.order_id)

        # Cancel
        cancel_ack = self.transport.cancel_order(ack.order_id)
        self.assertEqual(cancel_ack.order_id, ack.order_id)
        self.assertEqual(cancel_ack.raw_status, "Cancelled")

        working_after = self.transport.working_orders("RH_SIM_TEST_ACCOUNT")
        self.assertEqual(len(working_after), 0)


if __name__ == "__main__":
    unittest.main()
