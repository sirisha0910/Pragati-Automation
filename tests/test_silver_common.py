import unittest
from datetime import date
from decimal import Decimal

from silver_scripts.transforms.common import (
    ConversionIssue, canonical_json, normalize_field, parse_date, parse_decimal,
    parse_timestamp, sha256_json,
)


class SilverCommonTests(unittest.TestCase):
    def test_supported_unambiguous_dates(self):
        cases = [("2025-07-29", date(2025, 7, 29)), ("31/07/2025", date(2025, 7, 31)),
                 ("07-31-2025", date(2025, 7, 31)), ("30-Mar-2024", date(2024, 3, 30)),
                 ("2023-04", date(2023, 4, 1))]
        for value, expected in cases:
            with self.subTest(value=value):
                self.assertEqual(parse_date(value, month_first=(len(value) == 7)), expected)

    def test_source_documented_numeric_date_conventions_and_invalid_dates(self):
        self.assertEqual(parse_date("01/08/2025"), date(2025, 8, 1))
        self.assertEqual(parse_date("07-10-2024"), date(2024, 7, 10))
        for value in ("13/13/2025", "13-13-2025", "2025-02-29"):
            with self.subTest(value=value), self.assertRaises(ConversionIssue):
                parse_date(value)

    def test_timestamp_rejects_unapproved_timezone(self):
        with self.assertRaises(ConversionIssue) as caught:
            parse_timestamp("2025-06-01T12:00:00+05:30")
        self.assertEqual(caught.exception.code, "TIMEZONE_UNCONFIRMED")

    def test_decimal_preserves_exact_precision_and_grouping(self):
        value, explicit = parse_decimal("₹1,209,999.56", "NUMBER(22,4)", "INR")
        self.assertEqual(value, Decimal("1209999.56"))
        self.assertFalse(explicit)

    def test_decimal_rejects_bad_grouping_or_currency(self):
        for value in ("12,34.50", "1.234,56", "$10.00"):
            with self.subTest(value=value), self.assertRaises(ConversionIssue):
                parse_decimal(value, "NUMBER(22,4)", "INR")

    def test_decimal_never_silently_rounds(self):
        with self.assertRaises(ConversionIssue) as caught:
            parse_decimal("1.23456", "NUMBER(22,4)")
        self.assertEqual(caught.exception.code, "NUMERIC_PRECISION_OVERFLOW")

    def test_percent_symbol_and_bare_fraction_policy(self):
        parsed, explicit = parse_decimal("23.1%", "NUMBER(20,6)")
        self.assertEqual((parsed, explicit), (Decimal("23.1"), True))
        column = {"source": "MARGIN", "target": "MARGIN_PCT", "oracle_type": "NUMBER(20,6)",
                  "kind": "decimal", "transform": "decimal_exact"}
        value, warnings = normalize_field("0.1927", column, {})
        self.assertEqual(value, Decimal("0.1927"))
        self.assertEqual(warnings[0]["code"], "PERCENT_SCALE_UNCONFIRMED")

    def test_canonical_hash_is_stable_and_null_explicit(self):
        self.assertEqual(sha256_json({"a": None, "b": "x"}), sha256_json({"b": "x", "a": None}))
        self.assertNotEqual(canonical_json([{"a": None}]), canonical_json([]))

    def test_name_and_length_are_checked_without_truncation(self):
        name = {"source": "VENDOR_NAME", "target": "VENDOR_NAME", "oracle_type": "VARCHAR2(10 CHAR)",
                "kind": "text", "transform": "trim_preserve", "semantic_kind": "name"}
        with self.assertRaises(ConversionIssue) as caught:
            normalize_field("12345", name, {})
        self.assertEqual(caught.exception.code, "NONLEXICAL_NAME")
        with self.assertRaises(ConversionIssue) as caught:
            normalize_field("Long supplier name", name, {})
        self.assertEqual(caught.exception.code, "STRING_LENGTH_OVERFLOW")


if __name__ == "__main__":
    unittest.main()
