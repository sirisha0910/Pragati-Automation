"""
Orchestrates all 29 standalone Bronze scripts in `bronze_scripts/` under one shared `batch_id`.
Logs any script import/execution failures into `bronze_error_table` and `bronze_audit_log`.
"""

from __future__ import annotations

import importlib.util
import os
import sys
import traceback
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import quote_plus

import pandas as pd
from dotenv import load_dotenv
from sqlalchemy import String, create_engine, text

IST = timezone(timedelta(hours=5, minutes=30))
PROJECT_ROOT = Path(__file__).resolve().parent.parent
BRONZE_SCRIPTS_DIR = PROJECT_ROOT / "bronze_scripts"

SCRIPTS = [
    "bronze_sales_orders.py",
    "bronze_sales_order_details.py",
    "bronze_quotations.py",
    "bronze_export_sales.py",
    "bronze_sales_targets.py",
    "bronze_regional_sales_targets.py",
    "bronze_production_orders.py",
    "bronze_production_details.py",
    "bronze_work_orders.py",
    "bronze_quality_inspections.py",
    "bronze_raw_material_consumption.py",
    "bronze_machine_downtime.py",
    "bronze_machine_utilization.py",
    "bronze_machine_operations.py",
    "bronze_production_output.py",
    "bronze_shift_production.py",
    "bronze_plant_production_targets.py",
    "bronze_customer_master.py",
    "bronze_dealer_master.py",
    "bronze_product_master.py",
    "bronze_plant_master.py",
    "bronze_machine_master.py",
    "bronze_material_master.py",
    "bronze_unit_of_measure_master.py",
    "bronze_bill_of_materials.py",
    "bronze_production_routing.py",
    "bronze_warehouse_master.py",
    "bronze_chart_of_accounts.py",
    "bronze_supplier_master.py",
]


def get_oracle_engine():
    load_dotenv(dotenv_path=PROJECT_ROOT / ".env", override=False)
    user = os.getenv("ORACLE_USER")
    pwd = os.getenv("ORACLE_PASSWORD")
    host = os.getenv("ORACLE_HOST")
    port = os.getenv("ORACLE_PORT", "1521")
    svc = os.getenv("ORACLE_SERVICE_NAME", "orcl")
    if not all([user, pwd, host, svc]):
        raise EnvironmentError("Missing ORACLE_USER/ORACLE_PASSWORD/ORACLE_HOST/ORACLE_SERVICE_NAME in .env")
    url = f"oracle+oracledb://{quote_plus(user)}:{quote_plus(pwd)}@{host}:{port}/?service_name={quote_plus(svc)}"
    return create_engine(url, pool_pre_ping=True, future=True)


def ensure_control_tables(eng) -> None:
    ddls = {
        "BRONZE_AUDIT_LOG": """CREATE TABLE bronze_audit_log (
            audit_id VARCHAR2(64) PRIMARY KEY, batch_id VARCHAR2(64), domain VARCHAR2(32),
            source_file VARCHAR2(255), bronze_table VARCHAR2(128), file_format VARCHAR2(16),
            rows_read NUMBER(10), rows_loaded NUMBER(10), rows_failed NUMBER(10),
            status VARCHAR2(24), error_message VARCHAR2(4000), created_at_ist VARCHAR2(40),
            updated_at_ist VARCHAR2(40), duration_sec NUMBER(12,3))""",
        "BRONZE_ERROR_TABLE": """CREATE TABLE bronze_error_table (
            error_id VARCHAR2(64) PRIMARY KEY, batch_id VARCHAR2(64), domain VARCHAR2(32),
            source_file VARCHAR2(255), bronze_table VARCHAR2(128), error_stage VARCHAR2(32),
            raw_record VARCHAR2(4000), error_type VARCHAR2(128),
            error_message VARCHAR2(4000), logged_at_ist VARCHAR2(40), system_time VARCHAR2(40))""",
    }
    with eng.begin() as conn:
        for tbl, ddl in ddls.items():
            exists = conn.execute(text("SELECT COUNT(*) FROM user_tables WHERE table_name = :t"), {"t": tbl}).scalar()
            if not exists:
                conn.execute(text(ddl))
            elif tbl == "BRONZE_ERROR_TABLE":
                cols = {r[0].upper() for r in conn.execute(text("SELECT column_name FROM user_tab_columns WHERE table_name = 'BRONZE_ERROR_TABLE'"))}
                if "LOGGED_AT_IST" not in cols:
                    if "LOGGED_AT_UTC" in cols:
                        conn.execute(text("ALTER TABLE bronze_error_table RENAME COLUMN logged_at_utc TO logged_at_ist"))
                    elif "CREATED_AT_IST" in cols:
                        conn.execute(text("ALTER TABLE bronze_error_table RENAME COLUMN created_at_ist TO logged_at_ist"))
                    else:
                        conn.execute(text("ALTER TABLE bronze_error_table ADD (logged_at_ist VARCHAR2(40))"))
                if "SYSTEM_TIME" not in cols:
                    conn.execute(text("ALTER TABLE bronze_error_table ADD (system_time VARCHAR2(40))"))
                if "ROW_NUMBER" in cols:
                    conn.execute(text("ALTER TABLE bronze_error_table DROP COLUMN row_number"))


def _log_pipeline_failure(
    batch_id: str,
    script_name: str,
    exc: BaseException,
    started_ist: str,
    stage: str = "PIPELINE",
    audit_status: str = "FAILED",
) -> None:
    """Self-contained error & audit logger (does not require bronze_error_table.py or bronze_audit_log.py)."""
    eng = get_oracle_engine()
    ensure_control_tables(eng)
    exc_name = type(exc).__name__
    exc_msg = str(exc).strip() or ("Pipeline interrupted by user" if isinstance(exc, KeyboardInterrupt) else repr(exc))
    row = {
        "error_id": f"ERR-{uuid.uuid4().hex[:12].upper()}",
        "batch_id": batch_id,
        "domain": "Orchestration",
        "source_file": str(BRONZE_SCRIPTS_DIR / script_name)[:255],
        "bronze_table": script_name[:-3],
        "error_stage": stage[:32],
        "raw_record": None,
        "error_type": exc_name[:128],
        "error_message": f"{exc_msg}\n{traceback.format_exc()}"[:3900],
        "logged_at_ist": datetime.now(IST).strftime("%Y-%m-%d %H:%M:%S IST"),
        "system_time": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
    }
    err_dtypes = {c: String(4000) for c in row}
    pd.DataFrame([row]).to_sql("bronze_error_table", eng, if_exists="append", index=False, dtype=err_dtypes)

    pd.DataFrame([{
        "audit_id": f"AUD-{uuid.uuid4().hex[:12].upper()}",
        "batch_id": batch_id,
        "domain": "Orchestration",
        "source_file": script_name,
        "bronze_table": script_name[:-3],
        "file_format": "py",
        "rows_read": 0,
        "rows_loaded": 0,
        "rows_failed": 1,
        "status": audit_status[:24],
        "error_message": f"{exc_name}: {exc_msg}"[:4000],
        "created_at_ist": started_ist,
        "updated_at_ist": datetime.now(IST).strftime("%Y-%m-%d %H:%M:%S"),
        "duration_sec": 0.0,
    }]).to_sql("bronze_audit_log", eng, if_exists="append", index=False)


def run_all() -> None:
    batch_id = f"B{datetime.now(IST).strftime('%y%m%d')}-{uuid.uuid4().hex[:6].upper()}"
    print("=" * 112)
    print(" BRONZE PIPELINE : Extract source files (CSV / XLSX / JSON) -> Load raw data into bronze tables")
    print(f" batch_id = {batch_id} | tables = {len(SCRIPTS)} | started = {datetime.now(IST).strftime('%Y-%m-%d %H:%M:%S')} IST")
    print(" status guide: SUCCESS = all rows loaded | PARTIAL = bad rows sent to bronze_error_table | SKIPPED = empty file | FAILED = script error")
    print("=" * 112)
    results = {"SUCCESS": 0, "PARTIAL": 0, "SKIPPED": 0, "FAILED": 0, "INTERRUPTED": 0}
    current_script = "bronze_pipeline.py"
    started_ist = datetime.now(IST).strftime("%Y-%m-%d %H:%M:%S")

    try:
        for script_name in SCRIPTS:
            current_script = script_name
            started_ist = datetime.now(IST).strftime("%Y-%m-%d %H:%M:%S")
            script_path = BRONZE_SCRIPTS_DIR / script_name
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
                print(f"[FAILED ] {script_name:<33} {type(exc).__name__}: {exc} (details logged to bronze_error_table)")
                try:
                    _log_pipeline_failure(batch_id, script_name, exc, started_ist)
                except Exception as log_exc:
                    print(f"[ERROR_LOG_FAILED] {script_name}: {log_exc}")
    except KeyboardInterrupt as exc:
        results["INTERRUPTED"] = results.get("INTERRUPTED", 0) + 1
        print(f"\n[STOPPED] Pipeline interrupted by user (Ctrl+C) while running {current_script}")
        try:
            _log_pipeline_failure(
                batch_id,
                current_script,
                exc,
                started_ist,
                stage="INTERRUPT",
                audit_status="INTERRUPTED",
            )
        except Exception as log_exc:
            print(f"[ERROR_LOG_FAILED] {current_script}: {log_exc}")
        print("=" * 112)
        print(f" BRONZE PIPELINE INTERRUPTED | batch_id = {batch_id} | " + " | ".join(f"{k}={v}" for k, v in results.items() if v))
        print("=" * 112)
        sys.exit(130)

    print("-" * 112)
    print(f" BRONZE PIPELINE FINISHED | batch_id = {batch_id} | " + " | ".join(f"{k}={v}" for k, v in results.items() if v))
    print(" where to look: bronze_audit_log = one summary row per table | bronze_error_table = every rejected record with reason")
    print("=" * 112)
    if results.get("FAILED", 0) > 0:
        sys.exit(1)


if __name__ == "__main__":
    run_all()
