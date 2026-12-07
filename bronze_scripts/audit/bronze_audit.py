"""Bronze audit tracking: one row per table load and one row per batch."""
from datetime import datetime

from utils.db_utils import create_table_if_missing, quote
from utils.logger import get_logger

log = get_logger(__name__)

AUDIT_TABLE = "bronze_audit_log"
BATCH_TABLE = "bronze_batch_log"

STATUS_SUCCESS = "SUCCESS"
STATUS_PARTIAL = "PARTIAL"      # loaded, but some rows were rejected
STATUS_FAILED = "FAILED"
STATUS_SKIPPED = "SKIPPED"      # identical file already loaded earlier
STATUS_NO_FILES = "NO_NEW_FILES"
STATUS_RUNNING = "RUNNING"

_AUDIT_COLUMNS = [
    ("BATCH_ID", "VARCHAR2(60)"),
    ("TABLE_NAME", "VARCHAR2(200)"),
    ("SOURCE_FILE_NAME", "VARCHAR2(500)"),
    ("SOURCE_SHEET", "VARCHAR2(200)"),
    ("FILE_HASH", "VARCHAR2(64)"),
    ("RECORDS_READ", "NUMBER"),
    ("RECORDS_LOADED", "NUMBER"),
    ("RECORDS_REJECTED", "NUMBER"),
    ("LOAD_STATUS", "VARCHAR2(20)"),
    ("START_TIME", "TIMESTAMP"),
    ("END_TIME", "TIMESTAMP"),
    ("DURATION_SECONDS", "NUMBER"),
    ("ERROR_MESSAGE", "VARCHAR2(4000)"),
]

_BATCH_COLUMNS = [
    ("BATCH_ID", "VARCHAR2(60)"),
    ("BATCH_STATUS", "VARCHAR2(20)"),
    ("START_TIME", "TIMESTAMP"),
    ("END_TIME", "TIMESTAMP"),
    ("DURATION_SECONDS", "NUMBER"),
    ("FILES_FOUND", "NUMBER"),
    ("FILES_LOADED", "NUMBER"),
    ("FILES_SKIPPED", "NUMBER"),
    ("FILES_FAILED", "NUMBER"),
    ("RECORDS_READ", "NUMBER"),
    ("RECORDS_LOADED", "NUMBER"),
    ("RECORDS_REJECTED", "NUMBER"),
]


def ensure_audit_tables(conn):
    create_table_if_missing(conn, AUDIT_TABLE, _AUDIT_COLUMNS)
    create_table_if_missing(conn, BATCH_TABLE, _BATCH_COLUMNS)


def _insert(conn, table, columns_defs, values):
    cols = [c for c, _ in columns_defs]
    sql = (f"INSERT INTO {quote(table)} ({', '.join(quote(c) for c in cols)}) "
           f"VALUES ({', '.join(f':{i}' for i in range(1, len(cols) + 1))})")
    with conn.cursor() as cur:
        cur.execute(sql, values)
    conn.commit()


def already_loaded(conn, table_name, source_sheet, file_hash):
    """True if this exact file content was already loaded into this table."""
    sql = (f"SELECT COUNT(*) FROM {quote(AUDIT_TABLE)} "
           "WHERE TABLE_NAME = :1 AND FILE_HASH = :2 "
           "AND LOAD_STATUS IN ('SUCCESS', 'PARTIAL') "
           "AND (SOURCE_SHEET = :3 OR (SOURCE_SHEET IS NULL AND :4 IS NULL))")
    with conn.cursor() as cur:
        cur.execute(sql, [table_name.upper(), file_hash, source_sheet, source_sheet])
        return cur.fetchone()[0] > 0


def record_table_load(conn, batch_id, table_name, source_file, source_sheet, file_hash,
                      records_read, records_loaded, records_rejected, status,
                      start_time, error_message=None):
    end_time = datetime.now()
    values = [
        batch_id, table_name.upper(), source_file, source_sheet, file_hash,
        records_read, records_loaded, records_rejected, status,
        start_time, end_time, round((end_time - start_time).total_seconds(), 3),
        (error_message or "")[:4000] or None,
    ]
    try:
        _insert(conn, AUDIT_TABLE, _AUDIT_COLUMNS, values)
    except Exception:
        log.exception("Could not write audit row for %s", table_name)
    log.info("AUDIT | %s | %s | read=%s loaded=%s rejected=%s",
             table_name, status, records_read, records_loaded, records_rejected)


def start_batch(conn, batch_id, files_found):
    values = [batch_id, STATUS_RUNNING, datetime.now(), None, None,
              files_found, 0, 0, 0, 0, 0, 0]
    _insert(conn, BATCH_TABLE, _BATCH_COLUMNS, values)


def end_batch(conn, batch_id, status, start_time, totals):
    end_time = datetime.now()
    sql = (f"UPDATE {quote(BATCH_TABLE)} SET BATCH_STATUS = :1, END_TIME = :2, "
           "DURATION_SECONDS = :3, FILES_LOADED = :4, FILES_SKIPPED = :5, FILES_FAILED = :6, "
           "RECORDS_READ = :7, RECORDS_LOADED = :8, RECORDS_REJECTED = :9 WHERE BATCH_ID = :10")
    params = [status, end_time, round((end_time - start_time).total_seconds(), 3),
              totals["files_loaded"], totals["files_skipped"], totals["files_failed"],
              totals["records_read"], totals["records_loaded"], totals["records_rejected"],
              batch_id]
    try:
        with conn.cursor() as cur:
            cur.execute(sql, params)
        conn.commit()
    except Exception:
        log.exception("Could not close batch audit row for %s", batch_id)
