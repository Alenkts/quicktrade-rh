"""Unit tests for RobinhoodTransport."""

import tempfile
import unittest
from decimal import Decimal
from pathlib import Path
from unittest import mock

from quickytrade_core import rh_transport
from quickytrade_core.config import CoreConfig
from quickytrade_core.domain import (
    BrokerAmbiguousError,
    LimitOrderRequest,
    QualifiedContract,
    StopLimitOrderRequest,
)
from quickytrade_core.engine import _contract_to_json
from quickytrade_core.execution_ledger import ExecutionLedger
from quickytrade_core.protection import SYNTHETIC_STOP_ORDER_ID_PREFIX
from quickytrade_core.registry import SubmissionRegistry
from quickytrade_core.rh_transport import RobinhoodTransport


class RobinhoodTransportTests(unittest.TestCase):
    def setUp(self):
        self.config = CoreConfig(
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

    def test_option_chains_caching(self):
        underlying = self.transport.qualify_underlying("SPY")
        chains1 = self.transport.option_chains(underlying)
        self.assertIn("SPY", self.transport._chain_cache)
        cached_ts, cached_chains = self.transport._chain_cache["SPY"]
        self.assertEqual(chains1, cached_chains)

        # Subsequent call returns cached object
        chains2 = self.transport.option_chains(underlying)
        self.assertEqual(chains1, chains2)
        self.assertIs(chains1, chains2)

    def test_quotes_concurrent_parallel_retrieval(self):
        underlying = self.transport.qualify_underlying("SPY")
        opt1 = self.transport.qualify_option(
            underlying=underlying,
            expiry="20260818",
            strike=Decimal("560.00"),
            right="C",
            exchange="SMART",
            trading_class="SPY",
            multiplier="100",
        )
        opt2 = self.transport.qualify_option(
            underlying=underlying,
            expiry="20260818",
            strike=Decimal("565.00"),
            right="C",
            exchange="SMART",
            trading_class="SPY",
            multiplier="100",
        )
        invalid_opt = QualifiedContract(
            con_id=999999,
            symbol="INVALID",
            sec_type="OPT",
            exchange="SMART",
            currency="USD",
            local_symbol="INVALID_OCC_SYMBOL",
        )

        quotes = self.transport.quotes_concurrent([opt1, opt2, invalid_opt])
        self.assertEqual(len(quotes), 3)
        self.assertIsNotNone(quotes[0])
        self.assertIsNotNone(quotes[1])
        self.assertIsNone(quotes[2])
        self.assertEqual(quotes[0].source, "ROBINHOOD_SIMULATED")
        self.assertEqual(quotes[1].source, "ROBINHOOD_SIMULATED")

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

    def __init__(
        self, *, login_result=None, latest_price=None, quotes=None, option_data=None,
        chains=None, expiration_options=None, option_orders=None,
    ):
        self._login_result = login_result
        self._latest_price = latest_price
        self._quotes = quotes
        self._option_data = option_data
        self._chains = chains
        self._expiration_options = expiration_options
        self._option_orders = option_orders
        self.placed_orders = []
        self.cancelled_orders = []
        self.find_options_by_expiration_calls = []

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

    def get_quotes(self, symbol):
        if isinstance(self._quotes, Exception):
            raise self._quotes
        return self._quotes

    def get_option_market_data(self, *args):
        if isinstance(self._option_data, Exception):
            raise self._option_data
        return self._option_data

    def get_chains(self, symbol):
        if isinstance(self._chains, Exception):
            raise self._chains
        return self._chains

    def find_options_by_expiration(self, symbol, expirationDate, optionType=None):
        self.find_options_by_expiration_calls.append((symbol, expirationDate, optionType))
        if isinstance(self._expiration_options, Exception):
            raise self._expiration_options
        return self._expiration_options

    def order_buy_option_limit(self, **kwargs):
        self.placed_orders.append(("BUY", kwargs))
        return {"id": "rh-order-1", "state": "confirmed"}

    def order_sell_option_limit(self, **kwargs):
        self.placed_orders.append(("SELL", kwargs))
        return {"id": "rh-order-2", "state": "confirmed"}

    def cancel_option_order(self, order_id):
        self.cancelled_orders.append(order_id)
        return {"id": order_id}

    def get_all_option_orders(self):
        if isinstance(self._option_orders, Exception):
            raise self._option_orders
        return self._option_orders if self._option_orders is not None else []


class RobinhoodLiveModeTests(unittest.TestCase):
    """Covers the LIVE (`rh_simulated=False`) branch, which had no test
    coverage at all: every pre-existing test in this file runs the simulated
    branch, where no broker call is ever made."""

    def _live_config(self, **overrides):
        base = dict(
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

    # ---- option_chains() real-data contract ------------------------------
    #
    # option_chains() used to fabricate its strike list around a hardcoded
    # per-symbol "standard ATM" price (e.g. QQQ centered on $450) regardless
    # of where the underlying actually traded, so a real price move away
    # from that stale hardcoded center made every "near ATM" selection
    # silently scan strikes nowhere near the money. These pin the live
    # branch to real robin_stocks data end to end, and fail closed (never a
    # fabricated fallback) when that data is unavailable or malformed.

    def test_option_chains_uses_real_expirations_and_strikes_not_a_hardcoded_range(self):
        fake = _FakeRobinStocks(
            latest_price=["718.75"],
            chains={"expiration_dates": ["2026-08-24", "2026-08-20", "2026-08-21"]},
            expiration_options=[
                {"strike_price": "715.0000"},
                {"strike_price": "720.0000"},
                {"strike_price": "500.0000"},  # a far-OTM strike that must still surface -- no filtering here.
            ],
        )
        transport = self._transport(fake)
        underlying = transport.qualify_underlying("QQQ")
        chain = transport.option_chains(underlying)[0]
        # Sorted, real dates -- not "today + 1..4 calendar days" (which would
        # include a Saturday/Sunday that Robinhood never actually lists).
        self.assertEqual(("20260820", "20260821", "20260824"), chain.expirations)
        self.assertEqual((Decimal("500.0000"), Decimal("715.0000"), Decimal("720.0000")), chain.strikes)
        # The soonest real expiration is what gets queried for strikes, not
        # an arbitrary or hardcoded one.
        self.assertEqual(
            [("QQQ", "2026-08-20", "call")], fake.find_options_by_expiration_calls
        )

    def test_option_chains_blocks_ambiguous_when_the_chain_lookup_fails(self):
        fake = _FakeRobinStocks(chains=RuntimeError("robinhood chain endpoint timeout"))
        transport = self._transport(fake)
        underlying = transport.qualify_underlying("QQQ")
        with self.assertRaises(BrokerAmbiguousError):
            transport.option_chains(underlying)

    def test_option_chains_blocks_ambiguous_on_empty_expiration_dates(self):
        fake = _FakeRobinStocks(chains={"expiration_dates": []})
        transport = self._transport(fake)
        underlying = transport.qualify_underlying("QQQ")
        with self.assertRaises(BrokerAmbiguousError):
            transport.option_chains(underlying)

    def test_option_chains_blocks_ambiguous_when_strike_lookup_fails(self):
        fake = _FakeRobinStocks(
            chains={"expiration_dates": ["2026-08-20"]},
            expiration_options=RuntimeError("robinhood strike endpoint timeout"),
        )
        transport = self._transport(fake)
        underlying = transport.qualify_underlying("QQQ")
        with self.assertRaises(BrokerAmbiguousError):
            transport.option_chains(underlying)

    def test_option_chains_blocks_ambiguous_on_no_usable_strikes(self):
        fake = _FakeRobinStocks(
            chains={"expiration_dates": ["2026-08-20"]},
            expiration_options=[{"strike_price": "not-a-number"}, {}],
        )
        transport = self._transport(fake)
        underlying = transport.qualify_underlying("QQQ")
        with self.assertRaises(BrokerAmbiguousError):
            transport.option_chains(underlying)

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
        quote must block, not become an invented one."""
        fake = _FakeRobinStocks(quotes=[])
        transport = self._transport(fake)
        contract = transport.qualify_underlying("SPY")

        with self.assertRaises(BrokerAmbiguousError) as caught:
            transport.quote(contract)
        self.assertEqual(caught.exception.code, "QUOTE_UNAVAILABLE")

    def test_live_stock_quote_uses_the_real_bid_ask_not_a_synthetic_spread(self):
        """The old code took a single get_latest_price() number and
        synthesized a fake +/- $0.01 spread around it -- itself a fabricated
        quote, and one that could disagree with the real market by real
        money (spot feeds strike selection's ATM distance calculation)."""
        fake = _FakeRobinStocks(quotes=[{"bid_price": "717.52", "ask_price": "719.71"}])
        transport = self._transport(fake)
        contract = transport.qualify_underlying("QQQ")
        quote = transport.quote(contract)
        self.assertEqual(Decimal("717.52"), quote.bid)
        self.assertEqual(Decimal("719.71"), quote.ask)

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


class RobinhoodReconciliationOutcomeTests(unittest.TestCase):
    """reconcile()/_ingest_robinhood_executions resolving a SUBMISSION_UNKNOWN
    row from real broker evidence -- previously nothing in production ever
    called ExecutionLedger.mark_reconciliation_outcome, so an order the
    operator cancelled directly at Robinhood (a normal action) stuck the app
    globally blocked forever. See _resolve_submission_from_evidence."""

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.config = CoreConfig(
            selected_account="RH_LIVE_TEST",
            rh_account_number="RH_LIVE_TEST",
            rh_simulated=False,
            state_db_path=Path(self.temp.name) / "state.sqlite3",
            service_token="x" * 32,
        )
        self.registry = SubmissionRegistry(self.config.state_db_path)
        self.addCleanup(self.registry.close)
        self.ledger = ExecutionLedger(self.registry.connection, self.registry.lock)

    def _transport(self, fake):
        transport = RobinhoodTransport(self.config, ledger=self.ledger)
        patcher = mock.patch.multiple(rh_transport, rh=fake, _ROBIN_STOCKS_AVAILABLE=True)
        patcher.start()
        self.addCleanup(patcher.stop)
        return transport

    def _seed_submission_unknown(self, correlation_id: str, *, order_ref: str, broker_order_id: str) -> None:
        """A SUBMISSION_UNKNOWN row with a real order_ref->broker_order_id
        mapping, exactly what an ambiguous live placement leaves behind --
        see registry.py's SUBMITTING->SUBMISSION_UNKNOWN startup sweep and
        RobinhoodTransport._record_order_ref_mapping."""
        contract = QualifiedContract(
            con_id=999001, symbol="QQQ", sec_type="OPT", exchange="SMART", currency="USD",
            local_symbol="QQQ   260820C00719000",
            expiry="20260820", strike=Decimal("719.00"), right="C",
            multiplier="100", trading_class="QQQ",
        )
        self.registry.claim(
            correlation_id, 1, "hash-" + correlation_id, source="MANUAL_UI", management_mode="ENTRY_ONLY"
        )
        self.registry.record_broker_call_evidence(
            correlation_id, account="RH_LIVE_TEST", action="OPEN_LONG_CALL",
            contract=_contract_to_json(contract), side="BUY", quantity=1, limit_price="1.41",
            order_ref=order_ref, entry_correlation_id=None,
        )
        self.registry.finish(
            correlation_id, status="SUBMISSION_UNKNOWN", result={"status": "SUBMISSION_UNKNOWN"},
            account="RH_LIVE_TEST", action="OPEN_LONG_CALL", contract=_contract_to_json(contract),
        )
        self.ledger.record_broker_order_ref(
            broker_order_id=broker_order_id, order_ref=order_ref,
            account="RH_LIVE_TEST", con_id=999001, local_symbol="QQQ   260820C00719000",
        )

    def test_broker_confirmed_cancel_with_zero_fills_resolves_confirmed_no_fill(self):
        """The exact incident this fix addresses: an operator cancels a
        SUBMISSION_UNKNOWN order directly in Robinhood. That must unblock
        readiness, not stay stuck forever."""
        correlation_id = "manual:reconcile-cancel"
        order_ref, broker_order_id = "QTcancel1", "rh-broker-1"
        self._seed_submission_unknown(correlation_id, order_ref=order_ref, broker_order_id=broker_order_id)
        self.assertTrue(self.registry.has_unresolved_unknown())

        fake = _FakeRobinStocks(option_orders=[
            {"id": broker_order_id, "state": "cancelled", "chain_symbol": "QQQ", "legs": []},
        ])
        transport = self._transport(fake)
        report = transport.reconcile("PERIODIC")

        self.assertFalse(self.registry.has_unresolved_unknown())
        evidence = self.registry.submission_evidence(correlation_id)
        self.assertEqual("CONFIRMED_NO_FILL", evidence["reconciliation_outcome"])
        self.assertEqual(0, report["executions_ingested"])

    def test_partial_fill_then_cancel_resolves_confirmed_filled_not_no_fill(self):
        """A order the broker now reports as 'cancelled' can still carry a
        real prior fill in its own executions array. That fill evidence must
        win -- resolving CONFIRMED_NO_FILL here would contradict a position
        that actually exists."""
        correlation_id = "manual:reconcile-partial-then-cancel"
        order_ref, broker_order_id = "QTpartial1", "rh-broker-2"
        self._seed_submission_unknown(correlation_id, order_ref=order_ref, broker_order_id=broker_order_id)

        fake = _FakeRobinStocks(option_orders=[{
            "id": broker_order_id, "state": "cancelled", "chain_symbol": "QQQ",
            "direction": "buy", "updated_at": "2026-08-20T02:51:00Z",
            "legs": [{
                "side": "buy",
                "option": "https://api.robinhood.com/options/instruments/dummy/",
                "executions": [{"id": "exec-1", "price": "1.41", "quantity": "1", "timestamp": "2026-08-20T02:50:50Z"}],
            }],
        }])
        transport = self._transport(fake)
        with mock.patch.object(
            rh_transport.RobinhoodTransport, "_resolve_option_occ", return_value="QQQ   260820C00719000"
        ):
            transport.reconcile("PERIODIC")

        self.assertFalse(self.registry.has_unresolved_unknown())
        evidence = self.registry.submission_evidence(correlation_id)
        self.assertEqual("CONFIRMED_FILLED", evidence["reconciliation_outcome"])

    def test_still_working_order_with_no_fills_stays_unresolved(self):
        """An order genuinely still pending at the broker (not yet filled,
        not yet cancelled) must not be prematurely resolved either way."""
        correlation_id = "manual:reconcile-still-working"
        order_ref, broker_order_id = "QTworking1", "rh-broker-3"
        self._seed_submission_unknown(correlation_id, order_ref=order_ref, broker_order_id=broker_order_id)

        fake = _FakeRobinStocks(option_orders=[
            {"id": broker_order_id, "state": "confirmed", "chain_symbol": "QQQ", "legs": []},
        ])
        transport = self._transport(fake)
        transport.reconcile("PERIODIC")

        self.assertTrue(self.registry.has_unresolved_unknown())
        evidence = self.registry.submission_evidence(correlation_id)
        self.assertIsNone(evidence["reconciliation_outcome"])

    def test_unmapped_order_ref_is_left_alone(self):
        """An order with no known order_ref mapping (placed by the operator
        directly in Robinhood, or a lost mapping write) must not crash the
        sweep and must not be attributed to any submission."""
        fake = _FakeRobinStocks(option_orders=[
            {"id": "rh-unmapped", "state": "cancelled", "chain_symbol": "QQQ", "legs": []},
        ])
        transport = self._transport(fake)
        report = transport.reconcile("PERIODIC")  # must not raise
        self.assertEqual(0, report["executions_ingested"])

    def test_resolving_an_already_resolved_row_is_a_harmless_no_op(self):
        """Repeated sweeps (this runs ~once a minute) must not error on a
        submission a prior sweep already resolved."""
        correlation_id = "manual:reconcile-idempotent"
        order_ref, broker_order_id = "QTidempotent1", "rh-broker-4"
        self._seed_submission_unknown(correlation_id, order_ref=order_ref, broker_order_id=broker_order_id)

        fake = _FakeRobinStocks(option_orders=[
            {"id": broker_order_id, "state": "cancelled", "chain_symbol": "QQQ", "legs": []},
        ])
        transport = self._transport(fake)
        transport.reconcile("PERIODIC")
        transport.reconcile("PERIODIC")  # must not raise, must not change the recorded outcome

        evidence = self.registry.submission_evidence(correlation_id)
        self.assertEqual("CONFIRMED_NO_FILL", evidence["reconciliation_outcome"])


if __name__ == "__main__":
    unittest.main()
