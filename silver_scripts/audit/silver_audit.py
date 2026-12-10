"""Silver batch and table audit writes. Helpers never commit the table transaction."""
from datetime import datetime

import oracledb

from utils.db_utils import quote


def start_batch(conn, batch_id, table_count, actor):
    now = datetime.now()
    sql = (
        'INSERT INTO "SILVER_BATCH_LOG" '
        '("SILVER_BATCH_ID","BATCH_ID","START_TIME","STATUS","TABLES_FOUND","CREATED_AT","CREATED_BY","UPDATED_AT","UPDATED_BY") '
        'VALUES (:batch,:batch,:started,\'RUNNING\',:tables,:created,:actor,:updated,:actor)'
    )
    with conn.cursor() as cur:
        cur.execute(sql, {"batch": batch_id, "started": now, "tables": table_count,
                          "created": now, "actor": actor, "updated": now})
        cur.execute('SELECT "SILVER_ID" FROM "SILVER_BATCH_LOG" WHERE "SILVER_BATCH_ID" = :batch', {"batch": batch_id})
        row = cur.fetchone()
    if not row:
        raise RuntimeError("Could not read back Silver batch audit identity")
    conn.commit()
    return row[0]


def write_table_audit(conn, batch_log_id, source_table, target_table, ruleset,
                      started, counts, status, manifest, error=None, actor="PRAGATI_ETL"):
    ended = datetime.now()
    values = {
        "BATCH_LOG_ID": batch_log_id, "BATCH_ID": counts.get("batch_id"),
        "LOAD_TYPE": counts.get("load_type"), "EXECUTION_DURATION": (ended - started).total_seconds(),
        "RECORDS_SUPERSEDED": counts.get("superseded", 0), "SOURCE_TABLE": source_table, "TARGET_TABLE": target_table,
        "RULESET_VERSION": ruleset, "ATTEMPT_NO": 1, "START_TIME": started, "END_TIME": ended,
        "BEFORE_WATERMARK": counts.get("before_watermark"), "AFTER_WATERMARK": counts.get("after_watermark"),
        "READ_COUNT": counts["read"], "INSERT_COUNT": counts["insert"], "UPDATE_COUNT": counts["update"],
        "UNCHANGED_COUNT": counts["unchanged"], "DUPLICATE_COUNT": counts["duplicate"],
        "REJECT_COUNT": counts["reject"], "REVIEW_COUNT": counts.get("superseded", 0),
        "STATUS": status, "LOAD_STATUS": status, "MANIFEST_JSON": manifest, "ERROR_MESSAGE": error,
        "CREATED_AT": ended, "CREATED_BY": actor, "UPDATED_AT": ended, "UPDATED_BY": actor,
    }
    cols = list(values)
    sql = (f'INSERT INTO {quote("SILVER_AUDIT_LOG")} '
           f'({", ".join(quote(c) for c in cols)}) VALUES '
           f'({", ".join(":" + c for c in cols)})')
    with conn.cursor() as cur:
        cur.setinputsizes(MANIFEST_JSON=oracledb.DB_TYPE_CLOB)
        cur.execute(sql, values)


def finish_batch(conn, batch_log_id, batch_id, status, totals, error=None, actor="PRAGATI_ETL"):
    now = datetime.now()
    sql = (
        'UPDATE "SILVER_BATCH_LOG" SET "END_TIME"=:ended,"STATUS"=:status,"LOAD_STATUS"=:status,"LOAD_TYPE"=:load_type,'
        '"EXECUTION_DURATION"=(CAST(:ended AS DATE)-CAST("START_TIME" AS DATE))*86400,"RECORDS_SUPERSEDED"=:superseded,'
        '"TABLES_PROCESSED"=:processed,"TABLES_FAILED"=:failed,"RECORDS_READ"=:read,'
        '"RECORDS_INSERTED"=:inserted,"RECORDS_UPDATED"=:updated,"RECORDS_UNCHANGED"=:unchanged,'
        '"RECORDS_DUPLICATE"=:duplicate,"RECORDS_REJECTED"=:rejected,"RECORDS_REVIEW"=:review,'
        '"ERROR_MESSAGE"=:error,"UPDATED_AT"=:ended,"UPDATED_BY"=:actor WHERE "SILVER_ID"=:id AND "SILVER_BATCH_ID"=:batch'
    )
    with conn.cursor() as cur:
        cur.execute(sql, {"ended": now, "status": status, "load_type": totals.get("load_type"),
                          "superseded": totals.get("superseded", 0), "processed": totals["tables_processed"],
                          "failed": totals["tables_failed"], "read": totals["read"],
                          "inserted": totals["insert"], "updated": totals["update"],
                          "unchanged": totals["unchanged"], "duplicate": totals["duplicate"],
                          "rejected": totals["reject"], "review": totals["review"],
                          "error": error, "actor": actor, "id": batch_log_id, "batch": batch_id})
