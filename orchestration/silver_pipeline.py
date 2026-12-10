"""Silver layer entry point and guarded CLI.

Runtime source is Oracle Bronze only. Running this module loads Silver by default;
use --dry-run for read-only profiling. Writes require SILVER_ALLOW_WRITES=true.
"""
import argparse
import json
import sys
from contextlib import closing
from datetime import datetime
from pathlib import Path

# Code Runner may execute this file directly, so make the repository root
# importable before loading the Silver package.
PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from silver_scripts.audit import silver_audit as audit
from silver_scripts.extraction import committed_manifest, extract_manifest_rows, preflight
from silver_scripts.loader import process_table
from silver_scripts.schema import ensure_control_tables, ensure_target_table
from utils.batch import generate_batch_id
from utils.db_utils import get_columns, get_connection, table_exists
from utils.env import get_env
from utils.logger import get_logger, set_batch_id

log = get_logger("silver.run_silver")
CONFIG_DIR = PROJECT_ROOT / "silver_scripts" / "config"
DEPENDENCY_ORDER = [
    "SILVER_EXPENSES", "SILVER_SALES_INVOICES", "SILVER_PURCHASE_ORDERS",
    "SILVER_PLANT_FINANCIAL_SUMMARY_FX_RATES_MONTHLY", "SILVER_PLANT_FINANCIAL_SUMMARY",
    "SILVER_RAW_MATERIAL_PRICES", "SILVER_INVENTORY_SNAPSHOTS_ABC_XYZ_CLASSIFICATION",
    "SILVER_INVENTORY_SNAPSHOTS", "SILVER_FINISHED_GOODS_INVENTORY",
    "SILVER_INTER_PLANT_TRANSFERS", "SILVER_INVENTORY_ADJUSTMENTS", "SILVER_MATERIAL_ISSUES",
    "SILVER_PURCHASE_ORDER_DETAILS", "SILVER_MATERIAL_RECEIPTS", "SILVER_SUPPLIER_INVOICES",
    "SILVER_PURCHASE_INVOICES", "SILVER_RAW_MATERIAL_INVENTORY", "SILVER_EXPORT_TRANSACTIONS",
    "SILVER_SUPPLIER_PERFORMANCE", "SILVER_PAYMENTS", "SILVER_GENERAL_LEDGER", "SILVER_STOCK_MOVEMENTS",
]


def _load_json(filename):
    return json.loads((CONFIG_DIR / filename).read_text(encoding="utf-8"))


def _ordered(configs):
    order = {name: index for index, name in enumerate(DEPENDENCY_ORDER)}
    return sorted(configs, key=lambda item: order.get(item["target_table"], len(order)))


def _new_totals():
    return {"tables": 0, "tables_processed": 0, "tables_failed": 0,
            "read": 0, "insert": 0, "update": 0, "unchanged": 0,
            "duplicate": 0, "reject": 0, "superseded": 0, "review": 0, "warn": 0}


def _result(batch_id, status, totals, warnings):
    return {"layer": "SILVER", "batch_id": batch_id, "status": status,
            "tables": totals["tables"], "tables_processed": totals["tables_processed"],
            "tables_failed": totals["tables_failed"], "read": totals["read"], "insert": totals["insert"],
            "update": totals["update"], "unchanged": totals["unchanged"],
            "duplicate": totals["duplicate"], "reject": totals["reject"], "superseded": totals["superseded"], "warn": totals["warn"],
            "review": totals["review"], "warnings": warnings}


def profile(conn=None, table_selector=None, source_batch_id=None):
    """Read-only schema and manifest profile. Does not create Silver objects."""
    own_connection = conn is None
    conn = conn or get_connection()
    try:
        with conn.cursor() as cur:
            cur.execute("SET TRANSACTION READ ONLY")
        mappings = _load_json("table_mappings.json")["tables"]
        dq = _load_json("dq_rules.json")
        data = [t for t in mappings if not table_selector or table_selector.upper() in
                {t["source_table"], t["target_table"]}]
        schema_profile = preflight(conn, mappings, table_selector)
        manifests, blocked = {}, []
        for config in data:
            entries, partial = committed_manifest(conn, config, source_batch_id)
            manifests[config["target_table"]] = entries
            blocked.extend(partial)
        eligible = sum(len(v) for v in manifests.values())
        profile_status = "FAILED" if blocked or schema_profile["schema_drift"] or schema_profile["unmapped_tables"] else (
            "READY" if eligible else "NO_NEW_DATA")
        return {"layer": "SILVER", "status": profile_status,
                "tables": schema_profile["tables"], "oracle_version": schema_profile["oracle_version"],
                "unmapped_tables": schema_profile["unmapped_tables"], "schema_drift": schema_profile["schema_drift"],
                "manifest_entries": eligible,
                "blocked_partial_batches": len(blocked), "warnings": schema_profile["warnings"],
                "ruleset_version": dq["ruleset_version"],
                "approval_status": dq["approval_status"]}
    finally:
        if own_connection:
            conn.rollback()
            conn.close()


def diagnose_errors(conn=None):
    """Group row errors by source, target and each violated rule."""
    own = conn is None
    conn = conn or get_connection()
    try:
        if not table_exists(conn, "SILVER_ERROR_RECORDS"):
            return {"status": "NO_NEW_DATA", "groups": []}
        with conn.cursor() as cur:
            cur.execute("SELECT SOURCE_TABLE, STATUS, ERROR_CODES_JSON FROM SILVER_ERROR_RECORDS")
            from collections import Counter
            counts = Counter()
            for source, status, payload in cur:
                findings = json.loads(payload.read() if hasattr(payload, "read") else payload)
                for code in {item["code"] for item in findings}:
                    counts[(source, status, code)] += 1
        return {"status": "SUCCESS", "groups": [
            {"source_table": source, "error_type": status, "rule_code": code, "rows": count}
            for (source, status, code), count in sorted(counts.items())]}
    finally:
        if own:
            conn.close()


def _manifest_key(entry):
    return entry["source_batch_id"], entry["source_file_name"]


def _checkpoint(conn, source, lock=True):
    # Lock before reading audit history so concurrent runs cannot claim the same
    # manifest or race to create the first watermark row.
    with conn.cursor() as cur:
        if lock:
            cur.execute("LOCK TABLE SILVER_WATERMARK IN SHARE ROW EXCLUSIVE MODE")
        cur.execute("SELECT LAST_LOAD_TIMESTAMP, LAST_SOURCE_BATCH_ID FROM SILVER_WATERMARK WHERE SOURCE_TABLE=:1 AND LAST_SUCCESS_BATCH_LOG_ID IS NOT NULL",
                    [source])
        watermark = cur.fetchone()
        if watermark is None:
            return None, {}
        cur.execute("SELECT MANIFEST_JSON FROM SILVER_AUDIT_LOG WHERE SOURCE_TABLE=:1 AND STATUS='SUCCESS' AND LOAD_TYPE IS NOT NULL ORDER BY SILVER_ID",
                    [source])
        committed = {}
        for (payload,) in cur:
            for entry in json.loads(payload.read() if hasattr(payload, "read") else payload):
                committed[_manifest_key(entry)] = entry
    return watermark, committed


def _pending_manifests(entries, committed, source_batch_id, replay):
    pending = []
    for entry in entries:
        key = _manifest_key(entry)
        old = committed.get(key)
        if old and any(old.get(field) != entry.get(field) for field in ("file_hash", "source_row_count", "physical_table")):
            raise RuntimeError(f"Committed Bronze manifest metadata changed for {entry['source_table']}: {key}")
        selected = not source_batch_id or entry["source_batch_id"] == source_batch_id
        if selected and (not old or replay):
            pending.append(entry)
    return pending


def _error_text(exc):
    return f"{type(exc).__name__}: {exc}"[:3900]


def _record_failure(batch_id, batch_log_id, totals, config, started, exc, actor, ruleset):
    message = _error_text(exc)
    try:
        with get_connection() as conn:
            ensure_control_tables(conn, include_watermark=config is not None)
            if config:
                with conn.cursor() as cur:
                    cur.execute("""
                        MERGE INTO SILVER_WATERMARK w
                        USING (SELECT :source_table AS SOURCE_TABLE FROM DUAL) s
                        ON (w.SOURCE_TABLE = s.SOURCE_TABLE)
                        WHEN MATCHED THEN UPDATE SET
                            w.PRIMARY_ERROR_CODE = :error_code,
                            w.PRIMARY_ERROR_REASON = :reason,
                            w.UPDATED_AT = SYSTIMESTAMP, w.UPDATED_BY = :actor
                        WHEN NOT MATCHED THEN INSERT
                            (SOURCE_TABLE, RULESET_VERSION, PRIMARY_ERROR_CODE, PRIMARY_ERROR_REASON,
                             CREATED_AT, CREATED_BY, UPDATED_AT, UPDATED_BY)
                        VALUES (s.SOURCE_TABLE, :ruleset, :error_code, :reason,
                                SYSTIMESTAMP, :actor, SYSTIMESTAMP, :actor)
                    """, {"source_table": config["source_table"], "error_code": type(exc).__name__[:128],
                          "reason": message[:1000], "ruleset": ruleset, "actor": actor})
            if batch_log_id is None:
                batch_log_id = audit.start_batch(conn, batch_id, totals["tables"], actor)
            counts = dict(_new_totals(), batch_id=batch_id)
            audit.write_table_audit(conn, batch_log_id,
                                    config["source_table"] if config else "<PIPELINE>",
                                    config["target_table"] if config else "<PIPELINE>",
                                    ruleset, started, counts, "FAILED", "[]", message, actor)
            audit.finish_batch(conn, batch_log_id, batch_id, "FAILED", totals, message, actor)
            conn.commit()
    except Exception:
        log.exception("Could not persist Silver failure audit")
        return False
    return True


def _writes_allowed():
    return get_env("SILVER_ALLOW_WRITES", "false").strip().lower() in {"1", "true", "yes"}


def run(batch_id=None, table_selector=None, source_batch_id=None, replay=False):
    """Read a consistent Bronze snapshot and commit each Silver table atomically."""
    batch_id = batch_id or generate_batch_id()
    set_batch_id(batch_id)
    totals, warnings = _new_totals(), []
    actor = get_env("SILVER_ETL_ACTOR", "PRAGATI_ETL")
    conn = batch_log_id = config = None
    started, ruleset = datetime.now(), "UNKNOWN"
    try:
        if replay and not table_selector:
            raise ValueError("Reprocessing requires an explicit table selector")
        conn = get_connection()
        mappings = _load_json("table_mappings.json")
        ruleset = mappings["ruleset_version"]
        dq = _load_json("dq_rules.json")
        ordered = _ordered(mappings["tables"])
        configs = [table for table in ordered if not table_selector or table_selector.upper()
                   in {table["source_table"], table["target_table"]}]
        with conn.cursor() as cur:
            cur.execute("SET TRANSACTION READ ONLY")
        schema_profile = preflight(conn, ordered, table_selector, count_rows=False)
        if schema_profile["schema_drift"] or schema_profile["unmapped_tables"]:
            if schema_profile["schema_drift"]:
                source = schema_profile["schema_drift"][0]["source_table"]
                config = next(table for table in configs if table["source_table"] == source)
            raise RuntimeError(f"Bronze mapping reconciliation failed: {schema_profile['warnings']}; unmapped={schema_profile['unmapped_tables']}")

        planned_manifests = {}
        checkpoint_available = all(table_exists(conn, name) for name in ("SILVER_WATERMARK", "SILVER_AUDIT_LOG"))
        if checkpoint_available:
            checkpoint_available = "LOAD_TYPE" in get_columns(conn, "SILVER_AUDIT_LOG")
        for config in configs:
            entries, _ = committed_manifest(conn, config)
            if len({_manifest_key(entry) for entry in entries}) != len(entries):
                raise RuntimeError(f"Duplicate Bronze audit manifest for {config['source_table']}")
            committed = _checkpoint(conn, config["source_table"], lock=False)[1] if checkpoint_available else {}
            pending = _pending_manifests(entries, committed, source_batch_id, replay)
            if pending:
                planned_manifests[config["target_table"]] = pending
        conn.rollback()
        config = None
        totals["tables"] = len(configs)
        if not _writes_allowed():
            if planned_manifests:
                warnings.append("Set SILVER_ALLOW_WRITES=true to enable Silver writes.")
            return _result(batch_id, "FAILED" if planned_manifests else "NO_NEW_DATA", totals, warnings)

        ensure_control_tables(conn, include_watermark=bool(planned_manifests))
        required = set(planned_manifests)
        required.update(table["target_table"] for table in configs if table_exists(conn, table["target_table"]))
        for table in reversed(ordered):
            if table["target_table"] in required:
                required.update(rel["parent_table"] for rel in table["relationships"])
        for table in ordered:
            if table["target_table"] in required:
                config = table
                ensure_target_table(conn, table)
        config = None
        batch_log_id = audit.start_batch(conn, batch_id, len(configs), actor)
        types = set()

        for config in configs:
            started = datetime.now()
            planned = planned_manifests.get(config["target_table"], [])
            before, committed = _checkpoint(conn, config["source_table"]) if planned else (None, {})
            entries = _pending_manifests(planned, committed, source_batch_id, replay)

            def read_rows():
                for entry in entries:
                    yield from extract_manifest_rows(conn, config, entry)
                    old = committed.get(_manifest_key(entry))
                    if old and old["manifest_digest"] != entry["manifest_digest"]:
                        raise RuntimeError(f"Committed Bronze manifest changed for {config['source_table']}: {_manifest_key(entry)}")

            with closing(read_rows()) as rows:
                counts, status = process_table(conn, config, rows, entries, batch_log_id, batch_id,
                                               ruleset, dq, actor, before, replay)
            if status == "NO_NEW_DATA":
                audit.write_table_audit(conn, batch_log_id, config["source_table"], config["target_table"],
                                        ruleset, started, counts, status, "[]", actor=actor)
            conn.commit()
            if status == "SUCCESS":
                types.add(counts["load_type"])
                totals["tables_processed"] += 1
            for key in ("read", "insert", "update", "unchanged", "superseded", "duplicate", "reject", "warn"):
                totals[key] += counts[key]

        config = None
        totals["load_type"] = next(iter(types)) if len(types) == 1 else "MIXED" if types else None
        overall = "SUCCESS" if totals["read"] else "NO_NEW_DATA"
        audit.finish_batch(conn, batch_log_id, batch_id, overall, totals, actor=actor)
        conn.commit()
        return _result(batch_id, overall, totals, warnings)
    except Exception as exc:
        if conn is not None:
            try:
                conn.rollback()
            except Exception:
                log.exception("Silver rollback failed")
        totals["tables_failed"] += int(config is not None)
        log.exception("Silver pipeline failed")
        warnings.append(_error_text(exc))
        if _writes_allowed() and not _record_failure(batch_id, batch_log_id, totals, config, started, exc, actor, ruleset):
            warnings.append("Failure audit could not be committed.")
        return _result(batch_id, "FAILED", totals, warnings)
    finally:
        if conn is not None:
            conn.close()


def main(argv=None):
    parser = argparse.ArgumentParser(description="Pragati Silver layer (Oracle Bronze -> Oracle Silver)")
    action = parser.add_mutually_exclusive_group()
    action.add_argument("--dry-run", action="store_true", help="Read-only schema/manifest profile")
    action.add_argument("--apply-schema", action="store_true", help="Create Silver control schema, excluding lazy watermark")
    action.add_argument("--run", action="store_true", help="Process unseen committed Bronze manifests")
    action.add_argument("--diagnose-errors", action="store_true", help="Read Silver row and technical error summaries")
    parser.add_argument("--table", dest="table_selector", help="Bronze or Silver table name")
    parser.add_argument("--batch-id", help="Silver orchestration batch ID to record (defaults to a generated ID)")
    parser.add_argument("--source-batch-id", help="Limit input to one completed Bronze batch")
    parser.add_argument("--replay", action="store_true", help="Replay selected source batch under the configured ruleset")
    args = parser.parse_args(argv)
    try:
        if args.diagnose_errors:
            print(json.dumps(diagnose_errors(), default=str, indent=2))
            return 0
        if args.apply_schema:
            if get_env("SILVER_ALLOW_WRITES", "false").lower() not in {"1", "true", "yes"}:
                parser.error("--apply-schema requires SILVER_ALLOW_WRITES=true for an approved development/test schema")
            conn = get_connection()
            try:
                ensure_control_tables(conn, include_watermark=False)
                conn.commit()
            finally:
                conn.close()
            print(json.dumps({"layer": "SILVER", "status": "SCHEMA_READY", "watermark_created": False}, indent=2))
            return 0
        if args.replay and not args.table_selector:
            parser.error("--replay requires --table")
        if args.dry_run:
            result = profile(table_selector=args.table_selector, source_batch_id=args.source_batch_id)
            print(json.dumps(result, default=str, indent=2))
            return 0 if result["status"] in {"READY", "NO_NEW_DATA"} else 1
        # The no-flag invocation is the normal orchestration path: load Silver.
        result = run(batch_id=args.batch_id, table_selector=args.table_selector,
                     source_batch_id=args.source_batch_id, replay=args.replay)
        summary = {key: value for key, value in result.items() if key != "warn"}
        print(json.dumps(summary, default=str, indent=2))
        return 1 if result["status"] == "FAILED" else 0
    except Exception as exc:
        log.exception("Silver CLI failed: %s", type(exc).__name__)
        return 1


if __name__ == "__main__":
    sys.exit(main())
