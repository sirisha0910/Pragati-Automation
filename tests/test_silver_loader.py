import unittest
from datetime import datetime
from unittest.mock import MagicMock, patch

from silver_scripts import loader
from silver_scripts.extraction import committed_manifest, extract_manifest_rows
from silver_scripts.schema import ensure_control_tables
from silver_scripts.transforms.common import canonical_json, raw_payload, sha256_json


class FakeCursor:
    def __init__(self, conn):
        self.conn = conn
        self.description = []
        self.rows = []
    def __enter__(self): return self
    def __exit__(self, *_): return False
    def execute(self, sql, params=None): self.conn.sql.append(sql)
    def executemany(self, sql, params): self.conn.sql.append(sql)
    def fetchone(self): return None
    def fetchall(self): return []
    def fetchmany(self, n): return []
    def setinputsizes(self, **kwargs): pass


class FakeConnection:
    def __init__(self):
        self.sql, self.commits, self.rollbacks = [], 0, 0
    def cursor(self): return FakeCursor(self)
    def commit(self): self.commits += 1
    def rollback(self): self.rollbacks += 1


def config_two_fields():
    return {"source_table": "BRONZE_TEST", "target_table": "SILVER_TEST",
            "business_key": ["ID"], "source_version_clock": "LOAD_TIMESTAMP",
            "relationships": [], "columns": [
                {"source": "ID", "target": "ID", "kind": "text", "oracle_type": "VARCHAR2(30 CHAR)", "transform": "identifier_upper"},
                {"source": "VALUE", "target": "VALUE", "kind": "text", "oracle_type": "VARCHAR2(30 CHAR)", "transform": "trim_preserve"},
            ]}


def raw_candidate(config, raw=None, occ="occ-1"):
    raw = raw or {"ID": "K1", "VALUE": "hello"}
    return {"raw": raw, "raw_hash": sha256_json(raw_payload(raw, config["columns"])), "source_occurrence_id": occ,
            "source_batch_id": "BATCH_1", "source_file_name": "fixture.csv",
            "source_load_timestamp": datetime(2025, 1, 1)}


class SilverLoaderTests(unittest.TestCase):
    def _process(self, config, rows, current=None):
        conn = FakeConnection()
        with patch.object(loader, "_parent_lookup", return_value={}), \
             patch.object(loader, "_fetch_current", return_value=current or {}), \
             patch.object(loader, "_merge_target") as merge, \
             patch.object(loader, "_merge_watermark") as watermark, \
             patch.object(loader, "merge_events") as errors, patch.object(loader, "write_table_audit"):
            counts, status = loader.process_table(conn, config, rows, [], 1, "BATCH", "v1", {}, "test")
        self.assertEqual(status, "SUCCESS")
        self.assertEqual(conn.commits, 0)
        watermark.assert_called_once()
        self.assertEqual(errors.call_args.args[1], "SILVER_ERROR_RECORDS")
        return counts, merge.call_args.args[2], errors.call_args.args[3]

    def test_full_load_optional_null_and_exact_duplicate(self):
        config = config_two_fields()
        raw = {"ID": "K1", "VALUE": None}
        rows = [raw_candidate(config, raw, occ) for occ in ("one", "two")]
        counts, accepted, errors = self._process(config, rows)
        self.assertEqual((counts["read"], counts["insert"], counts["duplicate"]), (2, 1, 1))
        self.assertIsNone(accepted[0]["values"]["VALUE"])
        self.assertEqual("DUPLICATE_RECORD", errors[0]["PRIMARY_ERROR_CODE"])

    def test_revised_delivery_skips_existing_rows_and_rejects_only_extra_copies(self):
        config = config_two_fields()
        prior = raw_candidate(config, {"ID": "K1", "VALUE": "same"}, "prior")
        incoming = [raw_candidate(config, {"ID": "K1", "VALUE": value}, f"repeat-{i}")
                    for i, value in enumerate((" same ", " same ", " same ", "same"))]
        incoming.append(raw_candidate(config, {"ID": "K2", "VALUE": "new"}, "new"))
        loader.prepare_hashes(prior, config, prior["raw"])
        current = {(prior["bk_hash"], canonical_json(prior["business_key_tuple"])): prior}
        counts, accepted, errors = self._process(config, iter(incoming), current)
        self.assertEqual((counts["unchanged"], counts["insert"], counts["duplicate"]), (1, 1, 3))
        self.assertEqual([row["source_occurrence_id"] for row in accepted], ["new"])
        self.assertEqual({error["SOURCE_OCCURRENCE_ID"] for error in errors}, {"repeat-1", "repeat-2", "repeat-3"})
        self.assertTrue(all(error["PRIMARY_ERROR_CODE"] == "DUPLICATE_RECORD" for error in errors))

    def test_a_different_current_hash_allows_a_newer_update(self):
        config = config_two_fields()
        current_row = raw_candidate(config, {"ID": "K1", "VALUE": "current"}, "current")
        changed = raw_candidate(config, {"ID": "K1", "VALUE": "historical value"}, "changed")
        changed["source_load_timestamp"] = datetime(2025, 1, 2)
        loader.prepare_hashes(current_row, config, current_row["raw"])
        current = {(current_row["bk_hash"], canonical_json(current_row["business_key_tuple"])): current_row}
        counts, accepted, errors = self._process(config, [changed], current)
        self.assertEqual((counts["update"], counts["unchanged"], errors), (1, 0, []))
        self.assertEqual(accepted[0]["source_occurrence_id"], "changed")

    def test_identical_rows_in_separate_deliveries_are_not_file_duplicates(self):
        config = config_two_fields()
        first = raw_candidate(config, occ="first")
        second = dict(first, source_batch_id="BATCH_2", source_occurrence_id="second")
        counts, accepted, errors = self._process(config, [first, second])
        self.assertEqual((counts["insert"], counts["duplicate"], errors), (1, 0, []))
        self.assertEqual(len(accepted), 1)

    def test_equal_version_conflict_keeps_current_row_and_reports_changed_row(self):
        config = config_two_fields()
        old = raw_candidate(config, {"ID": "K1", "VALUE": "same"}, "old")
        same, changed = (raw_candidate(config, {"ID": "K1", "VALUE": value}, value)
                         for value in ("same", "changed"))
        loader.prepare_hashes(old, config, old["raw"])
        current = {(old["bk_hash"], canonical_json(old["business_key_tuple"])): old}
        counts, accepted, errors = self._process(config, [same, changed], current)
        self.assertEqual((counts["unchanged"], counts["reject"], accepted), (1, 1, []))
        self.assertEqual(errors[0]["SOURCE_OCCURRENCE_ID"], "changed")
        self.assertEqual(errors[0]["PRIMARY_ERROR_CODE"], "CONFLICTING_VERSION_TIE")

    def test_committed_dated_table_routes_to_canonical_silver_mapping(self):
        config = config_two_fields()
        conn = MagicMock()
        cursor = conn.cursor.return_value.__enter__.return_value
        cursor.fetchall.return_value = [
            ("BRONZE_TEST_20261210", "B1", "test_20261210.csv", "hash", 1, "SUCCESS", "SUCCESS"),
            ("BRONZE_TEST_OTHER", "B2", "other.csv", "hash2", 1, "SUCCESS", "SUCCESS"),
        ]
        entries, _ = committed_manifest(conn, config)
        self.assertEqual(len(entries), 1)
        self.assertEqual(entries[0]["source_table"], "BRONZE_TEST")
        self.assertEqual(entries[0]["physical_table"], "BRONZE_TEST_20261210")
        cursor.description = [(name,) for name in ("ID", "VALUE", "BATCH_ID", "SOURCE_FILE_NAME", "LOAD_TIMESTAMP")]
        cursor.fetchmany.side_effect = [[("K1", "same", "B1", "test_20261210.csv", datetime(2025, 1, 1))], []]
        self.assertEqual(len(list(extract_manifest_rows(conn, config, entries[0]))), 1)
        self.assertIn('FROM "BRONZE_TEST_20261210"', cursor.execute.call_args.args[0])

    def test_bronze_occurrences_and_manifest_are_stable_across_fetch_chunks(self):
        config = config_two_fields()
        record = ("K1", "same", "B1", "feed.csv", datetime(2025, 1, 1))
        entry = {"source_batch_id": "B1", "source_file_name": "feed.csv", "source_row_count": 4}

        def extract(chunks, batch_size):
            conn = MagicMock()
            cursor = conn.cursor.return_value.__enter__.return_value
            cursor.description = [(name,) for name in ("ID", "VALUE", "BATCH_ID", "SOURCE_FILE_NAME", "LOAD_TIMESTAMP")]
            cursor.fetchmany.side_effect = [*chunks, []]
            manifest = dict(entry)
            rows = list(extract_manifest_rows(conn, config, manifest, batch_size))
            return rows, manifest["manifest_digest"]

        rows, digest = extract([[record, record], [record, record]], 2)
        retried, retry_digest = extract([[record]] * 4, 1)
        occurrences = sorted([row["source_occurrence_id"], row["raw_hash"]] for row in rows)
        self.assertEqual(len({row["source_occurrence_id"] for row in rows}), 4)
        self.assertEqual(rows, retried)
        self.assertEqual(digest, sha256_json(occurrences))
        self.assertEqual(digest, retry_digest)

    def test_chunk_boundaries_keep_composite_business_keys_together(self):
        config = config_two_fields()
        config["business_key"] = ["ID", "VALUE"]
        rows = [raw_candidate(config, {"ID": "K1", "VALUE": value}, f"occ-{i}")
                for i, value in enumerate(("shared", "other", "shared", "another"))]
        batches = list(loader._candidate_batches(iter(rows), config, {}, lambda row: None, batch_size=1))
        self.assertIn({"occ-0", "occ-2"}, [{row["source_occurrence_id"] for row in batch} for batch in batches])

    def test_all_rejected_still_checkpoints(self):
        config = config_two_fields()
        counts, accepted, errors = self._process(config, [raw_candidate(config, {"ID": None})])
        self.assertEqual((counts["reject"], accepted, len(errors)), (1, [], 1))
        self.assertIn("BUSINESS_KEY_MISSING", errors[0]["BUSINESS_RULE_CODE"])

    def test_one_error_for_multiple_unresolved_parents(self):
        config = config_two_fields()
        config["relationships"] = [
            {"source_column": col, "parent_table": "SILVER_PARENT",
             "parent_key": "ID", "fk_column": f"{col}_SK"} for col in ("ID", "VALUE")
        ]
        counts, accepted, errors = self._process(config, [raw_candidate(config)])
        self.assertEqual((counts["reject"], accepted, len(errors)), (1, [], 1))
        self.assertIn("ID='K1'", errors[0]["ERROR_REASON"])
        self.assertIn("VALUE='hello'", errors[0]["ERROR_REASON"])

    def test_distinct_versions_and_duplicate_extras_reconcile(self):
        config = config_two_fields()
        old = raw_candidate(config, {"ID": "K1", "VALUE": "old"}, "a")
        duplicate = dict(old, source_occurrence_id="b")
        new = raw_candidate(config, {"ID": "K1", "VALUE": "new"}, "c")
        new["source_load_timestamp"] = datetime(2025, 1, 2)
        counts, accepted, errors = self._process(config, [old, duplicate, new])
        self.assertEqual((counts["insert"], counts["superseded"], counts["duplicate"]), (1, 1, 1))
        self.assertEqual(accepted[0]["source_occurrence_id"], "c")
        self.assertEqual(errors[0]["SOURCE_OCCURRENCE_ID"], "b")

    def test_merge_preserves_surrogate_and_never_updates_business_key(self):
        config = config_two_fields()
        candidate = raw_candidate(config)
        values = {"ID": "K1", "VALUE": "hello"}
        candidate.update({"values": values, "fk_values": {}, "row_hash": "row", "bk_hash": "bk",
                          "warnings": [], "business_warnings": []})
        conn = FakeConnection()
        loader._merge_target(conn, config, [candidate], "actor", "batch", "rules-v1")
        sql = conn.sql[-1]
        update_clause = sql.split("WHEN MATCHED THEN UPDATE SET", 1)[1].split("WHEN NOT MATCHED", 1)[0]
        self.assertNotIn('t."ID" =', update_clause)
        self.assertNotIn('"SILVER_ID"', sql)

    def test_watermark_is_excluded_from_eager_control_bootstrap(self):
        created = []
        with patch("silver_scripts.schema._create", side_effect=lambda _conn, name, _defs: created.append(name)):
            ensure_control_tables(FakeConnection(), include_watermark=False)
        self.assertNotIn("SILVER_WATERMARK", created)
        self.assertIn("SILVER_ERROR_RECORDS", created)

    def test_failed_merge_does_not_commit_table_transaction(self):
        config, conn = config_two_fields(), FakeConnection()
        with patch.object(loader, "_fetch_current", return_value={}), \
             patch.object(loader, "_merge_target", side_effect=RuntimeError("injected")), \
             patch.object(loader, "_merge_watermark") as watermark:
            with self.assertRaises(RuntimeError):
                loader.process_table(conn, config, [raw_candidate(config)], [], 1,
                                     "SILVER_BATCH", "rules-v1", {"observed_domains": []}, "test")
        watermark.assert_not_called()
        self.assertEqual(conn.commits, 0)


if __name__ == "__main__":
    unittest.main()
