from __future__ import annotations

import unittest
from datetime import UTC, datetime
from decimal import Decimal

from quickytrade_core.domain import OptionChain
from quickytrade_core.selection import (
    SelectionError,
    choose_chain_and_expiry,
    choose_strike_by_target_range,
)

NOW = datetime(2026, 7, 20, 14, 0, tzinfo=UTC)


def chain(exchange: str, trading_class: str = "QQQ", multiplier: str = "100") -> OptionChain:
    return OptionChain(
        exchange=exchange,
        underlying_con_id=100,
        trading_class=trading_class,
        multiplier=multiplier,
        expirations=("20260720",),
        strikes=(Decimal("100"),),
    )


class ChooseChainAndExpiryTests(unittest.TestCase):
    kwargs = dict(
        target_dte=0,
        now=NOW,
        timezone_name="America/New_York",
        trading_class_allowlist=frozenset({"QQQ"}),
        same_day_cutoff=datetime.strptime("12:00", "%H:%M").time(),
    )

    def test_single_smart_chain_resolves(self):
        selected, expiry = choose_chain_and_expiry((chain("SMART"),), **self.kwargs)
        self.assertEqual(selected.exchange, "SMART")
        self.assertEqual(expiry, "20260720")

    def test_same_product_listed_on_multiple_real_exchanges_is_not_ambiguous(self):
        # IBKR's reqSecDefOptParams returns one row per exchange an option class
        # is listed on (SMART plus each real venue) -- this must not be treated
        # as multiple distinct products for a multi-listed name like QQQ/SPY.
        chains = (chain("CBOE"), chain("SMART"), chain("BOX"))
        selected, expiry = choose_chain_and_expiry(chains, **self.kwargs)
        self.assertEqual(selected.exchange, "SMART")
        self.assertEqual(expiry, "20260720")

    def test_smart_wins_regardless_of_row_order(self):
        chains = (chain("SMART"), chain("CBOE"), chain("BOX"))
        selected, _ = choose_chain_and_expiry(chains, **self.kwargs)
        self.assertEqual(selected.exchange, "SMART")

    def test_genuinely_distinct_trading_classes_remain_ambiguous(self):
        allowlisted = dict(self.kwargs)
        allowlisted["trading_class_allowlist"] = frozenset({"QQQ", "QQQW"})
        chains = (chain("SMART", trading_class="QQQ"), chain("SMART", trading_class="QQQW"))
        with self.assertRaises(SelectionError) as ctx:
            choose_chain_and_expiry(chains, **allowlisted)
        self.assertEqual(ctx.exception.code, "OPTION_CHAIN_AMBIGUOUS")

    def test_no_allowlisted_expiry_match(self):
        with self.assertRaises(SelectionError) as ctx:
            choose_chain_and_expiry((chain("SMART"),), **{**self.kwargs, "target_dte": 5})
        self.assertEqual(ctx.exception.code, "TARGET_EXPIRY_UNAVAILABLE")


def target_range_chain() -> OptionChain:
    return OptionChain(
        exchange="SMART",
        underlying_con_id=100,
        trading_class="QQQ",
        multiplier="100",
        expirations=("20260720",),
        strikes=(Decimal("99"), Decimal("100"), Decimal("101"), Decimal("103")),
    )


class ChooseStrikeByTargetRangeTests(unittest.TestCase):
    kwargs = dict(
        spot=Decimal("100.25"),
        right="C",
        lo=Decimal("1.00"),
        hi=Decimal("2.50"),
        candidate_count=5,
    )
    # None of these premiums (0.425/1.015/2.25 midpoints) at strikes 100/101/103
    # fall within 1.00-2.50 for strike 100, but 101 and 103 do.
    metric_by_strike = {
        Decimal("100"): Decimal("0.425"),
        Decimal("101"): Decimal("1.015"),
        Decimal("103"): Decimal("2.25"),
    }
    # None of these fall within 1.00-2.50.
    out_of_range_metric_by_strike = {
        Decimal("100"): Decimal("3.00"),
        Decimal("101"): Decimal("3.50"),
        Decimal("103"): Decimal("4.20"),
    }

    def test_default_fallback_rule_is_nearest_to_range(self):
        # No explicit fallback_rule -- must preserve today's exact behavior:
        # falls back to the eligible candidate closest to the midpoint.
        selected = choose_strike_by_target_range(
            target_range_chain(), metric_by_strike=self.out_of_range_metric_by_strike, **self.kwargs
        )
        self.assertEqual(Decimal("100"), selected)

    def test_explicit_nearest_to_range_preserves_exact_behavior(self):
        selected = choose_strike_by_target_range(
            target_range_chain(),
            metric_by_strike=self.out_of_range_metric_by_strike,
            fallback_rule="NEAREST_TO_RANGE",
            **self.kwargs,
        )
        self.assertEqual(Decimal("100"), selected)

    def test_nearest_to_range_still_prefers_an_in_range_candidate_when_one_exists(self):
        selected = choose_strike_by_target_range(
            target_range_chain(),
            metric_by_strike=self.metric_by_strike,
            fallback_rule="NEAREST_TO_RANGE",
            **self.kwargs,
        )
        self.assertEqual(Decimal("103"), selected)

    def test_fallback_rule_none_raises_when_nothing_in_range(self):
        with self.assertRaises(SelectionError) as ctx:
            choose_strike_by_target_range(
                target_range_chain(),
                metric_by_strike=self.out_of_range_metric_by_strike,
                fallback_rule="NONE",
                **self.kwargs,
            )
        self.assertEqual(ctx.exception.code, "TARGET_RANGE_NO_CANDIDATE_IN_RANGE")

    def test_fallback_rule_none_still_selects_when_a_candidate_is_in_range(self):
        selected = choose_strike_by_target_range(
            target_range_chain(),
            metric_by_strike=self.metric_by_strike,
            fallback_rule="NONE",
            **self.kwargs,
        )
        self.assertEqual(Decimal("103"), selected)

    def test_invalid_fallback_rule_is_rejected(self):
        with self.assertRaises(SelectionError) as ctx:
            choose_strike_by_target_range(
                target_range_chain(),
                metric_by_strike=self.metric_by_strike,
                fallback_rule="SOMETHING_ELSE",
                **self.kwargs,
            )
        self.assertEqual(ctx.exception.code, "FALLBACK_RULE_INVALID")


if __name__ == "__main__":
    unittest.main()
