"""Idempotent writes for row-level errors."""
from datetime import datetime

import oracledb

from silver_scripts.batching import executemany_batched
from silver_scripts.transforms.common import canonical_json
from utils.db_utils import quote


def merge_events(conn, table, key_columns, records, clob_columns=()):
    if not records:
        return
    columns = list(records[0])
    using = ", ".join(f":{c} AS {quote(c)}" for c in columns)
    on = " AND ".join(f't.{quote(c)} = s.{quote(c)}' for c in key_columns)
    insert_cols = ", ".join(quote(c) for c in columns)
    insert_values = ", ".join(f's.{quote(c)}' for c in columns)
    sql = (f'MERGE INTO {quote(table)} t USING (SELECT {using} FROM DUAL) s ON ({on}) '
           f'WHEN NOT MATCHED THEN INSERT ({insert_cols}) VALUES ({insert_values})')
    with conn.cursor() as cur:
        if clob_columns:
            cur.setinputsizes(**{c: oracledb.DB_TYPE_CLOB for c in clob_columns})
        executemany_batched(cur, sql, records)


def error_record(batch_log_id, candidate, config, ruleset, code, batch_id, actor="PRAGATI_ETL"):
    now = datetime.now()
    issues = candidate["issues"] or [{"code": code, "message": code}]
    primary = issues[-1] if code == "DuplicateRecordError" else issues[0]
    return {
        "BATCH_ID": batch_id, "TARGET_TABLE": config["target_table"],
        "SOURCE_RECORD_KEY": candidate["business_key_json"], "ERROR_TYPE": code,
        "BUSINESS_RULE_CODE": canonical_json(sorted({issue["code"] for issue in issues})),
        "PRIMARY_ERROR_CODE": primary["code"][:128],
        "PRIMARY_ERROR_REASON": primary["message"][:1000],
        "ERROR_REASON": "\n".join(issue["message"] for issue in issues),
        "INVALID_COLUMNS": canonical_json(sorted({issue["column"] for issue in issues if issue.get("column")})),
        "RAW_RECORD_DATA": canonical_json(candidate["raw"]), "RECORD_HASH": candidate["raw_hash"],
        "BATCH_LOG_ID": batch_log_id, "SOURCE_TABLE": config["source_table"],
        "SOURCE_OCCURRENCE_ID": candidate["source_occurrence_id"], "RAW_HASH": candidate["raw_hash"],
        "BK_HASH": candidate["bk_hash"], "ROW_HASH": candidate.get("row_hash"),
        "BUSINESS_KEY_JSON": candidate.get("business_key_json"),
        "RAW_RECORD_JSON": canonical_json(candidate["raw"]),
        "ERROR_CODES_JSON": canonical_json(candidate.get("issues") or [{"code": code}]),
        "BAD_FIELD_COUNT": candidate.get("bad_field_count"),
        "TOTAL_FIELD_COUNT": candidate.get("total_field_count"),
        "WINNER_OCCURRENCE_ID": None, "SOURCE_BATCH_ID": candidate.get("source_batch_id"),
        "SOURCE_FILE_NAME": candidate.get("source_file_name"), "SOURCE_LOAD_TIMESTAMP": candidate.get("source_load_timestamp"),
        "RULESET_VERSION": ruleset, "ERROR_TIME": now,
        "STATUS": code, "RESOLUTION_NOTE": None,
        "CREATED_AT": now, "CREATED_BY": actor,
        "UPDATED_AT": now, "UPDATED_BY": actor,
    }
