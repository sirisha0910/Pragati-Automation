"""Bronze error tracking: file-level failures and rejected rows go to bronze_error_log."""
import json
import traceback
import uuid
from datetime import datetime

from utils.db_utils import create_table_if_missing, quote
from utils.logger import get_logger

log = get_logger(__name__)

ERROR_TABLE = "bronze_error_log"

STAGE_READ = "READ"
STAGE_LOAD = "LOAD"
STAGE_ROW = "ROW_INSERT"
STAGE_MOVE = "MOVE_FILE"
STAGE_SCRIPT = "SCRIPT"
STAGE_PIPELINE = "PIPELINE"

_ERROR_COLUMNS = [
    ("ERROR_ID", "VARCHAR2(40)"),
    ("BATCH_ID", "VARCHAR2(60)"),
    ("SOURCE_FILE_NAME", "VARCHAR2(500)"),
    ("TABLE_NAME", "VARCHAR2(200)"),
    ("ERROR_STAGE", "VARCHAR2(30)"),
    ("ERROR_TYPE", "VARCHAR2(200)"),
    ("ERROR_MESSAGE", "VARCHAR2(4000)"),
    ("SOURCE_ROW_NUMBER", "NUMBER"),
    ("ROW_DATA", "VARCHAR2(4000)"),
    ("STACK_TRACE", "VARCHAR2(4000)"),
    ("ERROR_TIME", "TIMESTAMP"),
]
_INSERT_SQL = (f"INSERT INTO {quote(ERROR_TABLE)} "
               f"({', '.join(quote(c) for c, _ in _ERROR_COLUMNS)}) "
               f"VALUES ({', '.join(f':{i}' for i in range(1, len(_ERROR_COLUMNS) + 1))})")


def ensure_error_table(conn):
    create_table_if_missing(conn, ERROR_TABLE, _ERROR_COLUMNS)


def _row(batch_id, source_file, table_name, stage, error_type, message,
         row_number=None, row_data=None, stack=None):
    return [
        uuid.uuid4().hex, batch_id, source_file,
        table_name.upper() if table_name else None, stage, (error_type or "")[:200] or None,
        (message or "")[:4000], row_number, (row_data or "")[:4000] or None,
        (stack or "")[:4000] or None, datetime.now(),
    ]


def log_error(conn, batch_id, source_file, table_name, stage, exc=None, message=None):
    """Record a file/table-level error. Never raises, so it cannot hide the real problem."""
    message = message or (str(exc) if exc else "Unknown error")
    stack = traceback.format_exc() if exc else None
    log.error("ERROR | %s | %s | %s | %s", source_file, table_name, stage, message)
    try:
        conn.rollback()
        with conn.cursor() as cur:
            cur.execute(_INSERT_SQL, _row(batch_id, source_file, table_name, stage,
                                          type(exc).__name__ if exc else None,
                                          message, stack=stack))
        conn.commit()
    except Exception:
        log.exception("Could not write to %s (error kept in the log file only)", ERROR_TABLE)


def log_row_errors(conn, batch_id, source_file, table_name, rejects):
    """rejects: list of (source_row_number, message, row_data_dict_or_str)."""
    if not rejects:
        return
    rows = []
    for number, message, data in rejects:
        if not isinstance(data, str):
            data = json.dumps(data, ensure_ascii=False)
        rows.append(_row(batch_id, source_file, table_name, STAGE_ROW, "RowRejected",
                         message, row_number=number, row_data=data))
    log.warning("%s: %d row(s) rejected", source_file, len(rows))
    try:
        with conn.cursor() as cur:
            cur.executemany(_INSERT_SQL, rows)
        conn.commit()
    except Exception:
        log.exception("Could not write rejected rows of %s to %s", source_file, ERROR_TABLE)
