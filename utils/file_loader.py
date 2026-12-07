"""Core bronze loader: one source file (all of its sheets) -> bronze table(s)."""
import json
from datetime import datetime
from pathlib import Path

from bronze_scripts.audit import bronze_audit as audit
from bronze_scripts.error_tracking import bronze_error_tracking as errors
from utils import file_utils
from utils.db_utils import (add_missing_columns, create_table_if_missing, insert_rows)
from utils.env import get_env, get_int, get_path
from utils.logger import get_logger

log = get_logger(__name__)

META_BATCH_ID = "BATCH_ID"
META_SOURCE_FILE = "SOURCE_FILE_NAME"
META_LOAD_TS = "LOAD_TIMESTAMP"
META_COLUMNS = [
    (META_BATCH_ID, "VARCHAR2(60)"),
    (META_SOURCE_FILE, "VARCHAR2(500)"),
    (META_LOAD_TS, "TIMESTAMP"),
]


class TableLoadResult(dict):
    """status, table, sheet, records_read, records_loaded, records_rejected."""


def _table_for_sheet(table_name, sheet_tables, sheets, sheet):
    if sheet_tables and sheet in sheet_tables:
        return sheet_tables[sheet]
    primary = sheets.index(sheet) == 0
    return table_name if primary else f"{table_name}_{file_utils.sanitize_identifier(sheet).lower()}"


def load_source_file(conn, batch_id, file_path, table_name=None, sheet_tables=None):
    """Load every sheet of one file. Returns (overall_status, [TableLoadResult, ...])."""
    file_path = Path(file_path)
    table_name = table_name or file_utils.derive_table_name(file_path)
    file_hash = file_utils.sha256_file(file_path)
    try:
        sheets = file_utils.get_sheet_names(file_path)
    except Exception as exc:
        errors.log_error(conn, batch_id, file_path.name, table_name, errors.STAGE_READ, exc)
        return audit.STATUS_FAILED, [TableLoadResult(
            status=audit.STATUS_FAILED, table=table_name, sheet=None,
            records_read=0, records_loaded=0, records_rejected=0)]

    results = []
    for sheet in sheets:
        target = _table_for_sheet(table_name, sheet_tables, sheets, sheet) if sheet else table_name
        results.append(_load_one(conn, batch_id, file_path, file_hash, sheet, target))
    return _overall_status(results), results


def _overall_status(results):
    statuses = {r["status"] for r in results}
    if statuses == {audit.STATUS_FAILED}:
        return audit.STATUS_FAILED
    if audit.STATUS_FAILED in statuses:
        return audit.STATUS_PARTIAL
    if audit.STATUS_PARTIAL in statuses:
        return audit.STATUS_PARTIAL
    if statuses == {audit.STATUS_SKIPPED}:
        return audit.STATUS_SKIPPED
    return audit.STATUS_SUCCESS


def _load_one(conn, batch_id, file_path, file_hash, sheet, table):
    started = datetime.now()
    source_file = file_path.name
    read = loaded = rejected = 0
    status, message = audit.STATUS_FAILED, None
    try:
        if audit.already_loaded(conn, table, sheet, file_hash):
            log.info("%s%s already loaded into %s - skipped", source_file,
                     f" [{sheet}]" if sheet else "", table)
            status = audit.STATUS_SKIPPED
            return TableLoadResult(status=status, table=table, sheet=sheet,
                                   records_read=0, records_loaded=0, records_rejected=0)

        log.info("Loading %s%s -> %s", source_file, f" [{sheet}]" if sheet else "", table)
        data = file_utils.read_file(file_path, sheet)
        read = len(data.rows) + len(data.bad_rows)
        if not data.headers:
            raise ValueError("File has no header row / no columns")

        columns = file_utils.unique_columns(data.headers, reserved=[c for c, _ in META_COLUMNS])
        varchar = f"VARCHAR2({get_int('BRONZE_VARCHAR_LENGTH', 4000)})"
        column_defs = [(c, varchar) for c in columns] + META_COLUMNS
        create_table_if_missing(conn, table, column_defs)
        add_missing_columns(conn, table, column_defs)

        load_ts = datetime.now()
        insert_cols = columns + [c for c, _ in META_COLUMNS]
        rows = [row + [batch_id, source_file, load_ts] for row in data.rows]

        loaded, db_rejects = insert_rows(conn, table, insert_cols, rows,
                                         get_int("INSERT_BATCH_SIZE", 5000))
        conn.commit()

        rejects = list(data.bad_rows)
        for index, msg in db_rejects:
            rejects.append((data.row_numbers[index], msg,
                            dict(zip(columns, data.rows[index]))))
        rejected = len(rejects)
        errors.log_row_errors(conn, batch_id, source_file, table, rejects)

        if read and loaded == 0:
            status, message = audit.STATUS_FAILED, "Every row was rejected"
        else:
            status = audit.STATUS_PARTIAL if rejected else audit.STATUS_SUCCESS
    except Exception as exc:
        message = f"{type(exc).__name__}: {exc}"
        errors.log_error(conn, batch_id, source_file, table, errors.STAGE_LOAD, exc)
        status = audit.STATUS_FAILED
        loaded = 0
    finally:
        audit.record_table_load(conn, batch_id, table, source_file, sheet, file_hash,
                                read, loaded, rejected, status, started, message)
    return TableLoadResult(status=status, table=table, sheet=sheet,
                           records_read=read, records_loaded=loaded, records_rejected=rejected)


def run_standalone(source_file, run_function):
    """Lets one per-file script be run by itself: python bronze_scripts/bronze_x.py"""
    from utils.batch import generate_batch_id
    from utils.db_utils import get_connection
    from utils.logger import set_batch_id

    batch_id = generate_batch_id()
    set_batch_id(batch_id)
    raw_dir = get_path("RAW_DATA_DIR", "source_data/raw")
    matches = [p for p in file_utils.discover_files(raw_dir) if p.name.lower() == source_file.lower()]
    if not matches:
        log.info("%s not found under %s - nothing to load", source_file, raw_dir)
        return
    conn = get_connection()
    try:
        audit.ensure_audit_tables(conn)
        errors.ensure_error_table(conn)
        for path in matches:
            status, results = run_function(conn, batch_id, path)
            if status in (audit.STATUS_SUCCESS, audit.STATUS_PARTIAL, audit.STATUS_SKIPPED):
                file_utils.move_to_processed(
                    path, raw_dir, get_path("PROCESSED_DATA_DIR", "source_data/processed"), batch_id)
            log.info("%s -> %s", source_file, status)
    finally:
        conn.close()
