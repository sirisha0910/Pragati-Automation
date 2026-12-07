"""Bronze entry point.

    python bronze_scripts/orchestration_bronze/load_bronze.py

1. Scans source_data/raw (including any NEW sub-folder you add) for csv / xlsx / json files.
2. Loads each file into its bronze_<table_name> table through its own bronze_<table_name>.py
   script. Files without a script are loaded by the generic loader, so a new file or folder
   works without any code change.
3. Moves every successfully loaded file to source_data/processed (same sub-folder).
   Failed files stay in raw so the next run retries them.
"""
import importlib
import pkgutil
import sys
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

import bronze_scripts  # noqa: E402
from bronze_scripts.audit import bronze_audit as audit  # noqa: E402
from bronze_scripts.error_tracking import bronze_error_tracking as errors  # noqa: E402
from utils import file_utils  # noqa: E402
from utils.batch import generate_batch_id  # noqa: E402
from utils.db_utils import get_connection  # noqa: E402
from utils.env import get_path  # noqa: E402
from utils.file_loader import load_source_file  # noqa: E402
from utils.logger import get_logger, set_batch_id  # noqa: E402

log = get_logger("bronze.load_bronze")

ACTIVE_DEPARTMENTS = {"finance", "inventory", "procurement"}


def discover_file_scripts():
    """Map source file name -> its bronze_<table>.py module."""
    registry = {}
    for info in pkgutil.iter_modules(bronze_scripts.__path__):
        if not info.name.startswith("bronze_"):
            continue
        module = importlib.import_module(f"bronze_scripts.{info.name}")
        source_file = getattr(module, "SOURCE_FILE", None)
        if source_file:
            registry[source_file.lower()] = module
    return registry


def _new_totals():
    return {"files_loaded": 0, "files_skipped": 0, "files_failed": 0,
            "records_read": 0, "records_loaded": 0, "records_rejected": 0}


def run(batch_id=None):
    batch_id = batch_id or generate_batch_id()
    set_batch_id(batch_id)
    started = datetime.now()
    raw_dir = get_path("RAW_DATA_DIR", "source_data/raw")
    processed_dir = get_path("PROCESSED_DATA_DIR", "source_data/processed")
    totals = _new_totals()
    log.info("=== BRONZE load started | raw=%s ===", raw_dir)

    conn = get_connection()
    try:
        audit.ensure_audit_tables(conn)
        errors.ensure_error_table(conn)

        files = [
            path for path in file_utils.discover_files(raw_dir)
            if path.relative_to(raw_dir).parts
            and path.relative_to(raw_dir).parts[0].lower() in ACTIVE_DEPARTMENTS
        ]
        audit.start_batch(conn, batch_id, len(files))
        if not files:
            log.info("No files in %s - nothing to load", raw_dir)
            audit.end_batch(conn, batch_id, audit.STATUS_NO_FILES, started, totals)
            return {"layer": "BRONZE", "batch_id": batch_id, "status": audit.STATUS_NO_FILES, **totals}

        registry = discover_file_scripts()
        log.info("%d file(s) to load, %d dedicated bronze script(s) registered",
                 len(files), len(registry))

        for path in files:
            module = registry.get(path.name.lower())
            table_hint = getattr(module, "TABLE_NAME", None) or file_utils.derive_table_name(path)
            try:
                if module:
                    status, results = module.run(conn, batch_id, path)
                else:
                    log.info("No dedicated script for %s - using generic loader", path.name)
                    status, results = load_source_file(conn, batch_id, path)
            except Exception as exc:  # a broken script must not stop the other files
                errors.log_error(conn, batch_id, path.name, table_hint, errors.STAGE_SCRIPT, exc)
                status, results = audit.STATUS_FAILED, []

            for r in results:
                totals["records_read"] += r["records_read"]
                totals["records_loaded"] += r["records_loaded"]
                totals["records_rejected"] += r["records_rejected"]

            if status == audit.STATUS_FAILED:
                totals["files_failed"] += 1
                log.error("%s FAILED - left in raw for the next run", path.name)
                continue
            totals["files_skipped" if status == audit.STATUS_SKIPPED else "files_loaded"] += 1
            try:
                file_utils.move_to_processed(path, raw_dir, processed_dir, batch_id)
            except Exception as exc:
                errors.log_error(conn, batch_id, path.name, table_hint, errors.STAGE_MOVE, exc)

        if totals["files_failed"] == len(files):
            final = audit.STATUS_FAILED
        elif totals["files_failed"] or totals["records_rejected"]:
            final = audit.STATUS_PARTIAL
        else:
            final = audit.STATUS_SUCCESS
        audit.end_batch(conn, batch_id, final, started, totals)
        log.info("=== BRONZE load finished: %s | %s ===", final, totals)
        return {"layer": "BRONZE", "batch_id": batch_id, "status": final, **totals}
    except Exception as exc:
        errors.log_error(conn, batch_id, None, None, errors.STAGE_PIPELINE, exc)
        audit.end_batch(conn, batch_id, audit.STATUS_FAILED, started, totals)
        return {"layer": "BRONZE", "batch_id": batch_id, "status": audit.STATUS_FAILED, **totals}
    finally:
        conn.close()


if __name__ == "__main__":
    result = run()
    sys.exit(1 if result["status"] == audit.STATUS_FAILED else 0)



