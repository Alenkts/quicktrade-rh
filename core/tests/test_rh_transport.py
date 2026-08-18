"""Unit tests for RobinhoodTransport."""

import unittest
from decimal import Decimal
from pathlib import Path
from unittest import mock

from quickytrade_core import rh_transport
from quickytrade_core.config import CoreConfig
from quickytrade_core.domain import (
    BrokerAmbiguousError,
    LimitOrderRequest,
    StopLimitOrderRequest,
)
from quickytrade_core.protection import SYNTHETIC_STOP_ORDER_ID_PREFIX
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


class _FakeRobinStocks:
    """Minimal stand-in for `robin_stocks.robinhood`.

    Only the calls the live branch actually makes are implemented, and every
    one records that it happened, so a test can assert a broker call was
    *never* made -- which is the whole point of the synthetic stop.
    """

    def __init__(self, *, login_result=None, latest_price=None, option_data=None):
        self._login_result = login_result
        self._latest_price = latest_price
        self._option_data = option_data
        self.placed_orders = []
        self.cancelled_orders = []

    def login(self, **kwargs):
        if isinstance(self._login_result, Exception):
            raise self._login_result
        return self._login_result

    def load_account_profile(self):
        return None

    def logout(self):
        return None

    def get_latest_price(self, symbol):
        if isinstance(self._latest_price, Exception):
            raise self._latest_price
        return self._latest_price

    def get_option_market_data(self, *args):
        if isinstance(self._option_data, Exception):
            raise self._option_data
        return self._option_data

    def order_buy_option_limit(self, **kwargs):
        self.placed_orders.append(("BUY", kwargs))
        return {"id": "rh-order-1", "state": "confirmed"}

    def order_sell_option_limit(self, **kwargs):
        self.placed_orders.append(("SELL", kwargs))
        return {"id": "rh-order-2", "state": "confirmed"}

    def cancel_option_order(self, order_id):
        self.cancelled_orders.append(order_id)
        return {"id": order_id}


class RobinhoodLiveModeTests(unittest.TestCase):
    """Covers the LIVE (`rh_simulated=False`) branch, which had no test
    coverage at all: every pre-existing test in this file runs the simulated
    branch, where no broker call is ever made."""

    def _live_config(self, **overrides):
        base = dict(
            broker_mode="robinhood",
            selected_account="RH_LIVE_TEST",
            rh_account_number="RH_LIVE_TEST",
            rh_simulated=False,
            service_token="x" * 32,
        )
        base.update(overrides)
        return CoreConfig(**base)

    def _transport(self, fake, **config_overrides):
        transport = RobinhoodTransport(self._live_config(**config_overrides))
        patcher = mock.patch.multiple(
            rh_transport, rh=fake, _ROBIN_STOCKS_AVAILABLE=True
        )
        patcher.start()
        self.addCleanup(patcher.stop)
        return transport

    def _option(self, transport):
        underlying = transport.qualify_underlying("SPY")
        return transport.qualify_option(
            underlying=underlying,
            expiry="20260818",
            strike=Decimal("560.00"),
            right="C",
            exchange="SMART",
            trading_class="SPY",
            multiplier="100",
        )

    # ---- authentication gate -------------------------------------------

    def test_live_mode_with_unproven_login_is_not_ready(self):
        """AGENTS.md: never infer live readiness from an API call. With no
        cached pickle and no credentials, login cannot be proven, so the
        transport must refuse to report itself connected."""
        fake = _FakeRobinStocks(login_result={"detail": "nope"})
        transport = self._transport(fake, rh_pickle_path=Path("/nonexistent/robinhood.pickle"))
        transport.start()

        ready = transport.readiness()
        self.assertFalse(ready.connected)
        self.assertFalse(ready.handshake_complete)
        self.assertFalse(ready.reconciled)
        self.assertIsNotNone(ready.blocking_reason)
        self.assertIn("ROBINHOOD_AUTHENTICATION_UNPROVEN", ready.blocking_reason)

    def test_live_mode_with_proven_login_is_ready(self):
        fake = _FakeRobinStocks(login_result={"access_token": "tok"})
        transport = self._transport(
            fake,
            rh_username="u",
            rh_password="p",
            rh_pickle_path=Path("/nonexistent/robinhood.pickle"),
        )
        transport.start()

        ready = transport.readiness()
        self.assertTrue(ready.connected)
        self.assertIsNone(ready.blocking_reason)
        self.assertEqual(ready.environment, "LIVE")

    # ---- never fabricate a quote ---------------------------------------

    def test_live_stock_quote_raises_rather_than_fabricating(self):
        """The old code fell through to a hardcoded SPY=560.00. A missing
        price must block, not become an invented one."""
        fake = _FakeRobinStocks(latest_price=[])
        transport = self._transport(fake)
        contract = transport.qualify_underlying("SPY")

        with self.assertRaises(BrokerAmbiguousError) as caught:
            transport.quote(contract)
        self.assertEqual(caught.exception.code, "QUOTE_UNAVAILABLE")

    def test_live_option_quote_raises_rather_than_fabricating(self):
        """The old code fell through to a hardcoded bid 1.50 / ask 1.55."""
        fake = _FakeRobinStocks(option_data=[{"bid_price": "0", "ask_price": "0"}])
        transport = self._transport(fake)
        opt = self._option(transport)

        with self.assertRaises(BrokerAmbiguousError) as caught:
            transport.quote(opt)
        self.assertEqual(caught.exception.code, "QUOTE_UNAVAILABLE")

    def test_live_option_quote_propagates_broker_error_as_ambiguous(self):
        fake = _FakeRobinStocks(option_data=RuntimeError("network down"))
        transport = self._transport(fake)
        opt = self._option(transport)

        with self.assertRaises(BrokerAmbiguousError):
            transport.quote(opt)

    # ---- the synthetic stop --------------------------------------------

    def test_live_stop_limit_places_no_broker_order(self):
        """The critical defect this replaced: place_stop_limit_order used to
        delegate to place_limit_order and drop trigger_price. Because the
        engine derives a stop's limit as (trigger - slippage) -- below the
        market -- that SELL was immediately marketable and liquidated the
        position the instant protection was placed. Nothing may be sent to
        the broker at arming time."""
        fake = _FakeRobinStocks()
        transport = self._transport(fake)
        opt = self._option(transport)

        ack = transport.place_stop_limit_order(
            StopLimitOrderRequest(
                account="RH_LIVE_TEST",
                contract=opt,
                action="SELL",
                quantity=1,
                trigger_price=Decimal("1.20"),
                limit_price=Decimal("1.15"),
                tif="GTC",
                outside_rth=False,
                order_ref="test_stop",
            )
        )

        self.assertEqual(fake.placed_orders, [], "a synthetic stop must not place a broker order")
        self.assertEqual(ack.raw_status, "SYNTHETIC_STOP_ARMED")
        self.assertTrue(str(ack.order_id).startswith(SYNTHETIC_STOP_ORDER_ID_PREFIX))

    def test_live_entry_limit_order_still_reaches_the_broker(self):
        """Guard against over-correcting: only the stop is synthetic. A real
        entry must still be submitted."""
        fake = _FakeRobinStocks()
        transport = self._transport(fake)
        opt = self._option(transport)

        ack = transport.place_limit_order(
            LimitOrderRequest(
                account="RH_LIVE_TEST",
                contract=opt,
                action="BUY",
                quantity=1,
                limit_price=Decimal("1.55"),
                tif="DAY",
                outside_rth=False,
                order_ref="test_entry",
            )
        )

        self.assertEqual(len(fake.placed_orders), 1)
        self.assertEqual(fake.placed_orders[0][0], "BUY")
        self.assertEqual(ack.order_id, "rh-order-1")

    def test_cancelling_an_armed_synthetic_stop_calls_no_broker(self):
        """Nothing was ever sent for an armed synthetic stop, so retiring it
        must not claim the broker cancelled anything."""
        fake = _FakeRobinStocks()
        transport = self._transport(fake)

        ack = transport.cancel_order(f"{SYNTHETIC_STOP_ORDER_ID_PREFIX}abc-123")

        self.assertEqual(fake.cancelled_orders, [])
        self.assertEqual(ack.raw_status, "SYNTHETIC_STOP_RETIRED")


if __name__ == "__main__":
    unittest.main()
