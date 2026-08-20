"""Unit tests for OCC option symbol utilities."""

import unittest
from decimal import Decimal

from quickytrade_core.selection import build_occ_symbol, normalize_occ_symbol, parse_occ_symbol


class OptionsTests(unittest.TestCase):
    def test_parse_occ_symbol_standard(self):
        parsed = parse_occ_symbol("SPY   260818C00560000")
        self.assertIsNotNone(parsed)
        self.assertEqual(parsed["symbol"], "SPY")
        self.assertEqual(parsed["expiration_date"], "2026-08-18")
        self.assertEqual(parsed["option_type"], "call")
        self.assertEqual(parsed["strike"], Decimal("560"))
        self.assertEqual(parsed["right"], "C")
        self.assertEqual(parsed["expiry_yymmdd"], "260818")

    def test_parse_occ_symbol_put(self):
        parsed = parse_occ_symbol("QQQ   260818P00480500")
        self.assertIsNotNone(parsed)
        self.assertEqual(parsed["symbol"], "QQQ")
        self.assertEqual(parsed["expiration_date"], "2026-08-18")
        self.assertEqual(parsed["option_type"], "put")
        self.assertEqual(parsed["strike"], Decimal("480.500"))
        self.assertEqual(parsed["right"], "P")

    def test_parse_occ_symbol_invalid(self):
        self.assertIsNone(parse_occ_symbol("INVALID"))
        self.assertIsNone(parse_occ_symbol(""))

    def test_build_occ_symbol_from_components(self):
        occ = build_occ_symbol(
            root="SPY",
            expiry_date_or_yymmdd="2026-08-18",
            strike=Decimal("560.00"),
            right_or_type="C",
        )
        self.assertEqual(occ, "SPY   260818C00560000")

    def test_build_occ_symbol_from_rh_keywords(self):
        occ = build_occ_symbol(
            symbol="IWM",
            expiration_date="2026-08-18",
            strike_price=210.50,
            option_type="put",
        )
        self.assertEqual(occ, "IWM   260818P00210500")

    def test_normalize_occ_symbol(self):
        stripped = "SPY260818C00560000"
        normalized = normalize_occ_symbol(stripped)
        self.assertEqual(normalized, "SPY   260818C00560000")


if __name__ == "__main__":
    unittest.main()
