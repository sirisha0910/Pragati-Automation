import json
import unittest
from datetime import datetime
from decimal import Decimal
from pathlib import Path

from silver_scripts.deduplication import choose_winner, compare_current, group_by_business_key
from silver_scripts.validation import business_observations, normalize_record


def _row(occurrence, raw_hash, row_hash, clock, key="K1"):
    return {"source_occurrence_id": occurrence, "raw_hash": raw_hash, "row_hash": row_hash,
            "source_load_timestamp": clock, "values": {"SOURCE_UPDATED_AT": clock},
            "business_key_tuple": (key,), "bk_hash": "hash-" + str(key)}


def _five_field_config():
    return {"target_table": "SILVER_TEST", "business_key": ["ID"], "columns": [
        {"source": "ID", "target": "ID", "kind": "text", "oracle_type": "VARCHAR2(30 CHAR)", "transform": "trim_preserve"},
        *[{"source": f"N{i}", "target": f"N{i}", "kind": "date", "oracle_type": "DATE", "transform": "strict_date"} for i in range(4)]
    ]}


class SilverRuleTests(unittest.TestCase):
    def test_exact_duplicate_chooses_deterministic_occurrence(self):
        config = {"source_version_clock": "LOAD_TIMESTAMP"}
        rows = [_row("b", "raw", "typed", datetime(2025, 1, 1)),
                _row("a", "raw", "typed", datetime(2025, 1, 1))]
        winner, losers, held, reason = choose_winner(rows, config)
        self.assertEqual(winner["source_occurrence_id"], "a")
        self.assertEqual([r["source_occurrence_id"] for r in losers], ["b"])
        self.assertFalse(held)
        self.assertEqual(reason, "DUPLICATE_EXACT")

    def test_conflicting_versions_use_latest_source_clock(self):
        config = {"source_version_clock": "UPDATED_AT"}
        old = _row("old", "a", "a", datetime(2025, 1, 1))
        new = _row("new", "b", "b", datetime(2025, 1, 2))
        winner, losers, held, reason = choose_winner([old, new], config)
        self.assertIs(winner, new)
        self.assertEqual(losers, [old])
        self.assertFalse(held)
        self.assertEqual(reason, "DUPLICATE_SUPERSEDED")

    def test_conflicting_equal_time_versions_are_held(self):
        config = {"source_version_clock": "UPDATED_AT"}
        ts = datetime(2025, 1, 1)
        winner, losers, held, reason = choose_winner([_row("a", "a", "a", ts), _row("b", "b", "b", ts)], config)
        self.assertIsNone(winner)
        self.assertFalse(losers)
        self.assertEqual(len(held), 2)
        self.assertEqual(reason, "CONFLICTING_VERSION_TIE")

    def test_missing_source_clock_falls_back_to_load_timestamp(self):
        config = {"source_version_clock": "UPDATED_AT"}
        a, b = _row("a", "a", "a", datetime(2025, 1, 1)), _row("b", "b", "b", datetime(2025, 1, 2))
        a["values"]["SOURCE_UPDATED_AT"] = None
        winner, _, held, reason = choose_winner([a, b], config)
        self.assertIs(winner, b)
        self.assertFalse(held)
        self.assertEqual(reason, "DUPLICATE_SUPERSEDED")

    def test_distinct_newest_value_updates_and_old_value_is_superseded(self):
        old = _row("old", "old-hash", "old-row", datetime(2025, 1, 1))
        new = _row("new", "new-hash", "new-row", datetime(2025, 1, 2))
        self.assertEqual(compare_current(new, old, {})[0], "UPDATE")
        self.assertEqual(compare_current(old, new, {})[0], "SUPERSEDED")
        self.assertEqual(compare_current(new, new, {})[0], "UNCHANGED")

    def test_missing_business_keys_do_not_group_as_duplicates(self):
        rows = [_row("a", "raw1", "row1", datetime(2025, 1, 1), key=None),
                _row("b", "raw2", "row2", datetime(2025, 1, 2), key=None)]
        self.assertEqual(len(group_by_business_key(rows)), 2)

    def test_five_field_disposition_threshold(self):
        config = _five_field_config()
        cases = [(0, "READY"), (1, "WARN"), (2, "WARN"), (3, "REJECTED")]
        for invalid_count, expected in cases:
            raw = {"ID": "K1", **{f"N{i}": "2025-01-01" for i in range(4)}}
            for i in range(invalid_count):
                raw[f"N{i}"] = "not a date"
            with self.subTest(invalid_count=invalid_count):
                self.assertEqual(normalize_record(raw, config, {"observed_domains": []})["disposition"], expected)

    def test_missing_business_key_is_rejected(self):
        raw = {"ID": None, "N0": "2025-01-01", "N1": "2025-01-01", "N2": "2025-01-01", "N3": "2025-01-01"}
        result = normalize_record(raw, _five_field_config(), {"observed_domains": []})
        self.assertEqual(result["disposition"], "REJECTED")
        self.assertEqual(result["bad_field_count"], 1)

    def test_below_majority_safely_nulls_an_unparseable_optional_value_with_warning(self):
        raw = {"ID": "K1", "N0": "not a date", "N1": "2025-01-01", "N2": "2025-01-01", "N3": "2025-01-01"}
        result = normalize_record(raw, _five_field_config(), {"observed_domains": []})
        self.assertEqual(result["disposition"], "WARN")
        self.assertIsNone(result["values"]["N0"])
        self.assertTrue(any(w["code"] == "INVALID_DATE_FORMAT" for w in result["warnings"]))

    def test_mapping_has_all_tables_and_business_fields(self):
        config_path = Path(__file__).parents[1] / "silver_scripts/config/table_mappings.json"
        config = json.loads(config_path.read_text(encoding="utf-8"))
        self.assertEqual(len(config["tables"]), 22)
        self.assertEqual(sum(len(table["columns"]) for table in config["tables"]), 339)
        self.assertTrue(all(table["business_key"] for table in config["tables"]))

    def test_business_formula_is_observation_only(self):
        findings = business_observations({"target_table": "SILVER_INVENTORY_ADJUSTMENTS"},
                                         {"PHYSICAL_COUNTED_QTY": 2, "SYSTEM_QTY": 1, "VARIANCE_QTY": 9})
        self.assertTrue(findings)
        self.assertEqual(findings[0]["severity"], "OBSERVATION")

    @staticmethod
    def _actual_config(target_table):
        root = Path(__file__).parents[1] / "silver_scripts/config"
        mappings = json.loads((root / "table_mappings.json").read_text(encoding="utf-8"))
        dq = json.loads((root / "dq_rules.json").read_text(encoding="utf-8"))
        config = next(table for table in mappings["tables"] if table["target_table"] == target_table)
        return config, dq

    def test_approved_plant_alias_and_optional_expense_fields(self):
        config, dq = self._actual_config("SILVER_EXPENSES")
        raw = {column["source"]: None for column in config["columns"]}
        raw.update({"EXPENSE_ID": "EXP-TEST", "EXPENSE_DATE": "2025-01-01", "COST_CENTER_PLANT": "BLR-Unit-1"})
        result = normalize_record(raw, config, dq)
        self.assertEqual(result["values"]["COST_CENTER_PLANT"], "Bangalore Unit 1")
        self.assertIsNone(result["values"]["LINKED_REF_ID"])
        self.assertIsNone(result["values"]["APPROVED_BY"])
        self.assertNotIn("PLANT_SK", {rel["fk_column"] for rel in config["relationships"]})

    def test_purchase_tax_derived_only_from_unique_approved_rate(self):
        config, dq = self._actual_config("SILVER_PURCHASE_ORDER_DETAILS")
        raw = {column["source"]: None for column in config["columns"]}
        raw.update({"PO_DETAIL_ID": "POD-TEST", "ORDERED_QTY": "1", "UNIT_PRICE": "100",
                    "DISCOUNT_PCT": "0", "TAX_PCT": None, "LINE_TOTAL": "118"})
        result = normalize_record(raw, config, dq)
        self.assertEqual(result["values"]["TAX_PCT"], Decimal("18"))
        self.assertTrue(any(w["code"] == "TAX_PCT_DERIVED_FROM_LINE_TOTAL" for w in result["warnings"]))

    def test_utility_vendor_payment_party_id_remains_optional(self):
        config, dq = self._actual_config("SILVER_PAYMENTS")
        raw = {column["source"]: None for column in config["columns"]}
        raw.update({"PAYMENT_ID": "PAY-TEST", "PARTY_PARTY_TYPE": "Utility / Vendor", "PARTY_PARTY_ID": None})
        result = normalize_record(raw, config, dq)
        self.assertEqual(result["values"]["PARTY_TYPE"], "Utility / Vendor")
        self.assertIsNone(result["values"]["PARTY_ID"])
        self.assertEqual(result["disposition"], "READY")

    def test_customer_payment_missing_party_id_is_rejected(self):
        config, dq = self._actual_config("SILVER_PAYMENTS")
        raw = {column["source"]: None for column in config["columns"]}
        raw.update({"PAYMENT_ID": "PAY-CUSTOMER", "PARTY_PARTY_TYPE": "Customer", "PARTY_PARTY_ID": "N/A"})
        result = normalize_record(raw, config, dq)
        self.assertIsNone(result["values"]["PARTY_ID"])
        self.assertEqual(result["disposition"], "REJECTED")
        self.assertIn("PARTY_ID_REQUIRED_FOR_MASTER_LOOKUP", {issue["code"] for issue in result["issues"]})

    def test_raw_material_price_accepts_an_expired_interval_and_checks_date_order(self):
        config, dq = self._actual_config("SILVER_RAW_MATERIAL_PRICES")
        raw = {"PRICE_ID": "P-1", "MATERIAL_CODE": "M-1", "SUPPLIER_ID": "S-1",
               "UOM": "kgs", "CURRENCY": "INR", "UNIT_PRICE": "\u20b91,250.00",
               "EFFECTIVE_FROM": "01/06/2025", "EFFECTIVE_TO": "30/06/2025",
               "IS_ACTIVE": "Expired"}
        result = normalize_record(raw, config, dq)
        self.assertEqual(result["values"]["IS_ACTIVE"], 0)
        self.assertEqual(result["values"]["UNIT_PRICE"], Decimal("1250"))
        self.assertEqual(result["values"]["UOM"], "KG")
        self.assertNotEqual(result["disposition"], "REJECTED")
        raw.update(IS_ACTIVE="Yes", EFFECTIVE_TO="31/05/2025")
        result = normalize_record(raw, config, dq)
        self.assertEqual(result["values"]["IS_ACTIVE"], 1)
        self.assertIn("PRICE_END_BEFORE_START", {issue["code"] for issue in result["issues"]})

    def test_approved_invoice_date_inversion_is_rejected(self):
        config, dq = self._actual_config("SILVER_SALES_INVOICES")
        raw = {column["source"]: None for column in config["columns"]}
        raw.update({"SALES_INVOICE_ID": "INV-TEST", "INVOICE_DATE": "10/08/2025", "DUE_DATE": "09/08/2025"})
        result = normalize_record(raw, config, dq)
        self.assertEqual(result["disposition"], "REJECTED")
        self.assertIn("SALES_INVOICE_DATE_NOT_BEFORE_DUE_DATE", {issue["code"] for issue in result["issues"]})

    def test_missing_receipt_rejection_reason_and_negative_reject_quantity(self):
        config, dq = self._actual_config("SILVER_MATERIAL_RECEIPTS")
        raw = {column["source"]: None for column in config["columns"]}
        raw.update({"GRN_ID": "GRN-OK", "RECEIVED_QTY": "5", "ACCEPTED_QTY": "5", "REJECTED_QTY_IQC": "0"})
        valid = normalize_record(raw, config, dq)
        self.assertEqual(valid["values"]["IQC_REJECTION_REASON"], "NO REJECTION")
        raw["GRN_ID"], raw["REJECTED_QTY_IQC"] = "GRN-BAD", "-1"
        bad = normalize_record(raw, config, dq)
        self.assertEqual(bad["disposition"], "REJECTED")

    def test_supplier_rating_out_of_range_is_rejected(self):
        config, dq = self._actual_config("SILVER_SUPPLIER_PERFORMANCE")
        raw = {column["source"]: None for column in config["columns"]}
        raw.update({"EVAL_ID": "EVAL-TEST", "COMMERCIAL_METRICS_OVERALL_RATING_100": "-2"})
        self.assertEqual(normalize_record(raw, config, dq)["disposition"], "REJECTED")

    def test_unverifiable_overissue_is_observational(self):
        config, dq = self._actual_config("SILVER_MATERIAL_ISSUES")
        raw = {column["source"]: None for column in config["columns"]}
        raw.update({"ISSUE_ID": "ISS-TEST", "REQUESTED_QTY": "5", "ISSUED_QTY": "6"})
        result = normalize_record(raw, config, dq)
        self.assertEqual(result["disposition"], "READY")
        findings = business_observations(config, result["values"])
        self.assertIn("ISSUED_OVER_REQUESTED_PENDING", {issue["code"] for issue in findings})


if __name__ == "__main__":
    unittest.main()
