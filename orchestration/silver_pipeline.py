"""
Orchestrates all 29 Silver scripts across Master (12), Sales (6), and Production (11)
under one shared `batch_id`, writing to the single `silver_audit_log` and `silver_error_table`.
"""

from __future__ import annotations

import importlib.util
import sys
import traceback
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

IST = timezone(timedelta(hours=5, minutes=30))
PROJECT_ROOT = Path(__file__).resolve().parent.parent
SILVER_SCRIPTS_DIR = PROJECT_ROOT / "silver_scripts"

SILVER_SCRIPTS = [
    # Master Data (12) — must run first for FK checks
    ("Master", "silver_plant_master.py"),
    ("Master", "silver_unit_of_measure_master.py"),
    ("Master", "silver_material_master.py"),
    ("Master", "silver_customer_master.py"),
    ("Master", "silver_dealer_master.py"),
    ("Master", "silver_supplier_master.py"),
    ("Master", "silver_warehouse_master.py"),
    ("Master", "silver_machine_master.py"),
    ("Master", "silver_product_master.py"),
    ("Master", "silver_chart_of_accounts.py"),
    ("Master", "silver_bill_of_materials.py"),
    ("Master", "silver_production_routing.py"),
    # Sales (6)
    ("Sales", "silver_sales_orders.py"),
    ("Sales", "silver_sales_order_details.py"),
    ("Sales", "silver_quotations.py"),
    ("Sales", "silver_export_sales.py"),
    ("Sales", "silver_sales_targets.py"),
    ("Sales", "silver_regional_sales_targets.py"),
    # Production (11)
    ("Production", "silver_production_orders.py"),
    ("Production", "silver_production_details.py"),
    ("Production", "silver_work_orders.py"),
    ("Production", "silver_quality_inspections.py"),
    ("Production", "silver_raw_material_consumption.py"),
    ("Production", "silver_machine_downtime.py"),
    ("Production", "silver_machine_utilization.py"),
    ("Production", "silver_machine_operations.py"),
    ("Production", "silver_production_output.py"),
    ("Production", "silver_shift_production.py"),
    ("Production", "silver_plant_production_targets.py"),
]


def _now_ist() -> str:
    return datetime.now(IST).strftime("%Y-%m-%d %H:%M:%S")


def _log_pipeline_failure(
    batch_id: str,
    domain: str,
    script_name: str,
    exc: BaseException,
    started_ist: str,
    audit_status: str = "FAILED",
) -> None:
    sys.path.insert(0, str(SILVER_SCRIPTS_DIR))
    import silver_audit_log
    import silver_error_table

    eng = silver_error_table.get_oracle_engine()
    exc_name = type(exc).__name__
    exc_msg = str(exc).strip() or ("Pipeline interrupted by user" if isinstance(exc, KeyboardInterrupt) else repr(exc))
    silver_table = script_name[:-3]
    bronze_table = f"bronze_{silver_table.removeprefix('silver_')}"

    err_row = silver_error_table.build_error_row(
        batch_id=batch_id,
        table_name=silver_table,
        record_id="PIPELINE",
        error_reason=f"{exc_name}: {exc_msg}\n{traceback.format_exc()}",
        raw_record={"script": str(SILVER_SCRIPTS_DIR / script_name)},
    )
    silver_error_table.log_errors(eng, [err_row])
    silver_audit_log.log_audit(
        eng=eng,
        batch_id=batch_id,
        domain=domain,
        bronze_table=bronze_table,
        silver_table=silver_table,
        rows_read=0,
        rows_loaded=0,
        rows_inserted=0,
        rows_updated=0,
        rows_skipped=0,
        rows_rejected=1,
        status=audit_status,
        error_message=f"{exc_name}: {exc_msg}",
        started_at_ist=started_ist,
        duration_sec=0.0,
    )


def run_all() -> None:
    batch_id = f"S{datetime.now(IST).strftime('%y%m%d')}-{uuid.uuid4().hex[:6].upper()}"
    print("=" * 112)
    print(" SILVER PIPELINE : Extract new bronze rows (watermark) -> Transform (clean + validate rules) -> Load into silver tables")
    print(f" batch_id = {batch_id} | tables = {len(SILVER_SCRIPTS)} | started = {_now_ist()} IST")
    print(" status guide: SUCCESS = batch processed | SKIPPED = no new bronze rows since last run | FAILED = script error")
    print(" row guide   : inserted = new records | updated = changed records | rejected = bad/duplicate records -> silver_error_table")
    print("=" * 112)
    results = {"SUCCESS": 0, "PARTIAL": 0, "SKIPPED": 0, "FAILED": 0}
    current_domain, current_script, started_ist = "Orchestration", "silver_pipeline.py", _now_ist()

    try:
        for domain, script_name in SILVER_SCRIPTS:
            current_domain, current_script, started_ist = domain, script_name, _now_ist()
            script_path = SILVER_SCRIPTS_DIR / script_name
            try:
                if not script_path.is_file():
                    raise FileNotFoundError(f"Script not found: {script_path}")
                spec = importlib.util.spec_from_file_location(script_path.stem, script_path)
                module = importlib.util.module_from_spec(spec)
                spec.loader.exec_module(module)
                status = module.run(batch_id=batch_id)
                results[status] = results.get(status, 0) + 1
            except Exception as exc:
                results["FAILED"] = results.get("FAILED", 0) + 1
                print(f"[FAILED ] {script_name:<33} {type(exc).__name__}: {exc} (details logged to silver_error_table)")
                try:
                    _log_pipeline_failure(batch_id, domain, script_name, exc, started_ist, audit_status="FAILED")
                except Exception as log_exc:
                    print(f"[ERROR_LOG_FAILED] {script_name}: {log_exc}")
    except KeyboardInterrupt as exc:
        results["INTERRUPTED"] = results.get("INTERRUPTED", 0) + 1
        print(f"\n[STOPPED] Pipeline interrupted by user (Ctrl+C) while running {current_script}")
        try:
            _log_pipeline_failure(batch_id, current_domain, current_script, exc, started_ist, audit_status="INTERRUPTED")
        except Exception as log_exc:
            print(f"[ERROR_LOG_FAILED] {current_script}: {log_exc}")
        print("=" * 112)
        print(f" SILVER PIPELINE INTERRUPTED | batch_id = {batch_id} | " + " | ".join(f"{k}={v}" for k, v in results.items() if v))
        print("=" * 112)
        sys.exit(130)

    print("-" * 112)
    print(f" SILVER PIPELINE FINISHED | batch_id = {batch_id} | " + " | ".join(f"{k}={v}" for k, v in results.items() if v))
    print(" where to look: silver_audit_log = one summary row per table | silver_error_table = every rejected record with reason")
    print("=" * 112)
    if results.get("FAILED", 0) > 0:
        sys.exit(1)


if __name__ == "__main__":
    run_all()
