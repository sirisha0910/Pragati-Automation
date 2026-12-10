"""Typed, per-table transactional MERGE and disposition routing."""
import pickle
import sqlite3
from collections import Counter
from contextlib import closing
from itertools import groupby
from pathlib import Path
from tempfile import TemporaryDirectory
from datetime import datetime

import oracledb

from silver_scripts.batching import BATCH_SIZE, executemany_batched
from silver_scripts.audit.silver_audit import write_table_audit
from silver_scripts.deduplication import choose_winner, compare_current, group_by_business_key, prepare_hashes, version
from silver_scripts.error_tracking.silver_error_records import error_record, merge_events
from silver_scripts.schema import target_columns
from silver_scripts.transforms.common import canonical_json
from silver_scripts.validation import business_observations, normalize_record
from utils.db_utils import quote, table_exists


def _fetch_current(conn, config, candidates):
    target = config["target_table"]
    if not table_exists(conn, target) or not candidates:
        return {}
    key_cols = config["business_key"]
    hashes = sorted({row["bk_hash"] for row in candidates})
    current = {}
    hash_to_key = {}
    for offset in range(0, len(hashes), BATCH_SIZE):
        chunk = hashes[offset:offset + BATCH_SIZE]
        binds = ",".join(f":{i + 1}" for i in range(len(chunk)))
        select_cols = [*key_cols, "BK_HASH", "ROW_HASH", "SOURCE_UPDATED_AT", "SOURCE_LOAD_TIMESTAMP", "SOURCE_OCCURRENCE_ID", "RAW_HASH"]
        sql = f"SELECT {', '.join(quote(c) for c in select_cols)} FROM {quote(target)} WHERE {quote('BK_HASH')} IN ({binds})"
        with conn.cursor() as cur:
            cur.execute(sql, chunk)
            for row in cur.fetchall():
                item = dict(zip(select_cols, row))
                item["business_key_tuple"] = tuple(item[k] for k in key_cols)
                key = (item["BK_HASH"], canonical_json(item["business_key_tuple"]))
                canonical_key = canonical_json(item["business_key_tuple"])
                if item["BK_HASH"] in hash_to_key and hash_to_key[item["BK_HASH"]] != canonical_key:
                    raise RuntimeError("Business-key SHA-256 collision in current Silver table")
                hash_to_key[item["BK_HASH"]] = canonical_key
                current[key] = {
                    "business_key_tuple": item["business_key_tuple"],
                    "raw_hash": item["RAW_HASH"], "row_hash": item["ROW_HASH"], "source_updated_at": item["SOURCE_UPDATED_AT"],
                    "source_load_timestamp": item["SOURCE_LOAD_TIMESTAMP"],
                    "source_occurrence_id": item["SOURCE_OCCURRENCE_ID"],
                }
    return current


def _parent_lookup(conn, relation, candidates):
    table = relation["parent_table"]
    if not table_exists(conn, table):
        raise RuntimeError(f"Required Silver parent table {table} is not available")
    parent_key = quote(relation["parent_key"])
    keys = list({row["values"][relation["source_column"]] for row in candidates
                 if row["values"].get(relation["source_column"]) is not None})
    lookup = {}
    with conn.cursor() as cur:
        cur.arraysize = BATCH_SIZE
        for offset in range(0, len(keys), BATCH_SIZE):
            chunk = keys[offset:offset + BATCH_SIZE]
            binds = ",".join(f":{i + 1}" for i in range(len(chunk)))
            cur.execute(f'SELECT "SILVER_ID", {parent_key} FROM {quote(table)} WHERE {parent_key} IN ({binds})', chunk)
            lookup.update((key, silver_id) for silver_id, key in cur)
    return lookup


def _merge_target(conn, config, candidates, actor, batch_id, ruleset):
    if not candidates:
        return
    table = config["target_table"]
    business_cols = [c["target"] for c in config["columns"]]
    derived_cols = [c["target"] for c in config.get("derived_columns", [])]
    fk_cols = [r["fk_column"] for r in config["relationships"]]
    source_updated = any(c["target"] == "SOURCE_UPDATED_AT" for c in config["columns"])
    metadata_cols = [
        "SOURCE_BATCH_ID", "SOURCE_FILE_NAME", "SOURCE_LOAD_TIMESTAMP", "SOURCE_OCCURRENCE_ID",
        "SOURCE_UPDATED_AT", "RAW_HASH", "BK_HASH", "ROW_HASH", "RULESET_VERSION", "DQ_STATUS",
        "LAST_SILVER_BATCH_ID", "CREATED_AT", "CREATED_BY", "UPDATED_AT", "UPDATED_BY",
    ]
    if source_updated:
        metadata_cols.remove("SOURCE_UPDATED_AT")
    target_cols = business_cols + derived_cols + fk_cols + metadata_cols
    update_cols = [c for c in target_cols if c not in {"CREATED_AT", "CREATED_BY", *config["business_key"]}]
    source_sql = ", ".join(f":{c} AS {quote(c)}" for c in target_cols)
    on = " AND ".join(f't.{quote(key)} = s.{quote(key)}' for key in config["business_key"])
    updates = ", ".join(f't.{quote(c)} = s.{quote(c)}' for c in update_cols)
    insert_columns = ", ".join(quote(c) for c in target_cols)
    insert_values = ", ".join(f's.{quote(c)}' for c in target_cols)
    sql = (f'MERGE INTO {quote(table)} t USING (SELECT {source_sql} FROM DUAL) s ON ({on}) '
           f'WHEN MATCHED THEN UPDATE SET {updates} '
           f'WHEN NOT MATCHED THEN INSERT ({insert_columns}) VALUES ({insert_values})')
    now = datetime.now()
    data = []
    for candidate in candidates:
        values = candidate["values"]
        row = {col: values.get(col) for col in business_cols}
        row.update({col: values.get(col) for col in derived_cols})
        row.update({col: candidate["fk_values"].get(col) for col in fk_cols})
        row.update({
            "SOURCE_BATCH_ID": candidate["source_batch_id"], "SOURCE_FILE_NAME": candidate["source_file_name"],
            "SOURCE_LOAD_TIMESTAMP": candidate["source_load_timestamp"],
            "SOURCE_OCCURRENCE_ID": candidate["source_occurrence_id"],
            "SOURCE_UPDATED_AT": values.get("SOURCE_UPDATED_AT") if source_updated else None,
            "RAW_HASH": candidate["raw_hash"], "BK_HASH": candidate["bk_hash"],
            "ROW_HASH": candidate["row_hash"], "RULESET_VERSION": ruleset,
            "DQ_STATUS": "WARN" if candidate["warnings"] or candidate["business_warnings"] else "PASS",
            "LAST_SILVER_BATCH_ID": batch_id, "CREATED_AT": now, "CREATED_BY": actor,
            "UPDATED_AT": now, "UPDATED_BY": actor,
        })
        data.append(row)
    with conn.cursor() as cur:
        types = {"NUMBER": oracledb.DB_TYPE_NUMBER, "DATE": oracledb.DB_TYPE_DATE,
                 "TIMESTAMP": oracledb.DB_TYPE_TIMESTAMP, "CLOB": oracledb.DB_TYPE_CLOB}
        cur.setinputsizes(**{col: types[ddl.split("(")[0].split()[0]]
                             for col, ddl in target_columns(config) if col in target_cols
                             and ddl.split("(")[0].split()[0] in types})
        executemany_batched(cur, sql, data)


def _merge_watermark(conn, config, latest, batch_log_id, read_count, accepted_count, ruleset, actor, before, reasons, reason_text):
    max_ts = latest.get("source_load_timestamp")
    source_batch = latest["source_batch_id"]
    if before and (max_ts is None or before[0] and before[0] > max_ts):
        max_ts, source_batch = before
    primary = min(reasons, key=lambda code: (-reasons[code], code)) if reasons else None
    reason = reason_text.get(primary)
    if primary:
        reason = f"{reasons[primary]} row(s): {reason}"[:1000]
    now = datetime.now()
    sql = (
        'MERGE INTO "SILVER_WATERMARK" t USING '
        '(SELECT :table_name AS "SOURCE_TABLE", :load_ts AS "LAST_LOAD_TIMESTAMP", '
        ':source_batch AS "LAST_SOURCE_BATCH_ID", :batch_log AS "LAST_SUCCESS_BATCH_LOG_ID", '
        ':processed AS "LAST_PROCESSED_AT", :reads AS "READ_COUNT", :accepted AS "ACCEPTED_COUNT", '
        ':ruleset AS "RULESET_VERSION", :error_code AS "PRIMARY_ERROR_CODE", '
        ':error_reason AS "PRIMARY_ERROR_REASON" FROM DUAL) s ON (t."SOURCE_TABLE"=s."SOURCE_TABLE") '
        'WHEN MATCHED THEN UPDATE SET t."LAST_LOAD_TIMESTAMP"=s."LAST_LOAD_TIMESTAMP",'
        't."LAST_SOURCE_BATCH_ID"=s."LAST_SOURCE_BATCH_ID",t."LAST_SUCCESS_BATCH_LOG_ID"=s."LAST_SUCCESS_BATCH_LOG_ID",'
        't."LAST_PROCESSED_AT"=s."LAST_PROCESSED_AT",t."READ_COUNT"=t."READ_COUNT"+s."READ_COUNT",'
        't."ACCEPTED_COUNT"=t."ACCEPTED_COUNT"+s."ACCEPTED_COUNT",t."RULESET_VERSION"=s."RULESET_VERSION",'
        't."PRIMARY_ERROR_CODE"=s."PRIMARY_ERROR_CODE",t."PRIMARY_ERROR_REASON"=s."PRIMARY_ERROR_REASON",'
        't."UPDATED_AT"=s."LAST_PROCESSED_AT",t."UPDATED_BY"=:actor '
        'WHEN NOT MATCHED THEN INSERT ("SOURCE_TABLE","LAST_LOAD_TIMESTAMP","LAST_SOURCE_BATCH_ID",'
        '"LAST_SUCCESS_BATCH_LOG_ID","LAST_PROCESSED_AT","READ_COUNT","ACCEPTED_COUNT","RULESET_VERSION",'
        '"PRIMARY_ERROR_CODE","PRIMARY_ERROR_REASON","CREATED_AT","CREATED_BY","UPDATED_AT","UPDATED_BY") VALUES '
        '(s."SOURCE_TABLE",s."LAST_LOAD_TIMESTAMP",s."LAST_SOURCE_BATCH_ID",s."LAST_SUCCESS_BATCH_LOG_ID",'
        's."LAST_PROCESSED_AT",s."READ_COUNT",s."ACCEPTED_COUNT",s."RULESET_VERSION",s."PRIMARY_ERROR_CODE",s."PRIMARY_ERROR_REASON",s."LAST_PROCESSED_AT",:actor,s."LAST_PROCESSED_AT",:actor)'
    )
    with conn.cursor() as cur:
        cur.setinputsizes(load_ts=oracledb.DB_TYPE_TIMESTAMP)
        cur.execute(sql, {"table_name": config["source_table"], "load_ts": max_ts,
                          "source_batch": source_batch, "batch_log": batch_log_id,
                          "processed": now, "reads": read_count, "accepted": accepted_count,
                          "ruleset": ruleset, "actor": actor, "error_code": primary,
                          "error_reason": reason})


    return max_ts


def _resolve_references(candidate, config, parents):
    issues = []
    for rel in config["relationships"]:
        column = rel["source_column"]
        key = candidate["values"].get(column)
        when = rel.get("when_column")
        if when and str(candidate["values"].get(when) or "").strip().upper() not in {
            str(value).strip().upper() for value in rel.get("when_values", [])
        }:
            continue
        parent = parents[rel["fk_column"]].get(key)
        if key is not None and parent is None:
            issues.append({"code": "PARENT_REFERENCE_UNRESOLVED", "column": column,
                           "message": f"{column}={key!r} does not exist in {rel['parent_table']}. Expected a valid {rel['parent_key']}."})
        candidate["fk_values"][rel["fk_column"]] = parent
    candidate["issues"].extend(issues)
    return not issues


def _candidate_batches(raw_rows, config, dq_config, observe, batch_size=BATCH_SIZE):
    """Keep versions of each business key together, including across fetch chunks."""
    with TemporaryDirectory(prefix="pragati-silver-") as temp, \
         closing(sqlite3.connect(Path(temp) / "incoming.sqlite3")) as stage:
        stage.execute("CREATE TABLE incoming (bk_hash TEXT, occurrence_id TEXT, payload BLOB, "
                      "PRIMARY KEY (bk_hash, occurrence_id)) WITHOUT ROWID")

        def records():
            for raw in raw_rows:
                observe(raw)
                candidate = dict(raw)
                candidate.update(normalize_record(candidate["raw"], config, dq_config))
                prepare_hashes(candidate, config, candidate["values"])
                yield candidate["bk_hash"], candidate["source_occurrence_id"], pickle.dumps(candidate)

        stage.executemany("INSERT INTO incoming VALUES (?, ?, ?)", records())
        stage.commit()
        batch = []
        ordered = stage.execute("SELECT bk_hash, payload FROM incoming ORDER BY bk_hash, occurrence_id")
        for _, group in groupby(ordered, key=lambda row: row[0]):
            batch.extend(pickle.loads(payload) for _, payload in group)
            if len(batch) >= batch_size:
                yield batch
                batch = []
        if batch:
            yield batch


def _process_candidates(conn, config, prepared, batch_log_id, batch_id, ruleset, actor, counts):
    errors, candidates, accepted = [], [], []

    def reject(candidate, error_type, outcome="reject"):
        counts[outcome] += 1
        errors.append(error_record(batch_log_id, candidate, config, ruleset, error_type, batch_id, actor=actor))

    seen = {}
    source_columns = [column["source"] for column in config["columns"]]
    business_columns = [column["target"] for column in [*config["columns"], *config.get("derived_columns", [])]
                        if column["target"] != "SOURCE_UPDATED_AT"]
    # Keep the newest version of equivalent values. Staging order breaks ties by occurrence ID.
    for candidate in sorted(prepared, key=version, reverse=True):
        delivery = (candidate["source_batch_id"], candidate["source_file_name"])
        invalid = candidate["disposition"] == "REJECTED"
        hash_field, payload_field, columns = (
            ("raw_hash", "raw", source_columns) if invalid else ("row_hash", "values", business_columns)
        )
        duplicate_key = (*delivery, hash_field, candidate[hash_field])
        previous = seen.setdefault(duplicate_key, candidate)
        if previous is not candidate:
            if any(previous[payload_field].get(col) != candidate[payload_field].get(col) for col in columns):
                raise RuntimeError("Row SHA-256 collision within delivery")
            candidate["issues"].append({
                "code": "DUPLICATE_RECORD", "column": None,
                "message": f"Additional duplicate occurrence in {candidate['source_file_name']} "
                           f"for business key {candidate['business_key_json']}.",
            })
            reject(candidate, "DuplicateRecordError", "duplicate")
            continue
        if invalid:
            reject(candidate, "BusinessRuleViolationError")
            continue
        candidates.append(candidate)

    current = _fetch_current(conn, config, candidates)
    changed, valid = [], []
    for candidate in candidates:
        key = (candidate["bk_hash"], canonical_json(candidate["business_key_tuple"]))
        candidate["unchanged"] = compare_current(candidate, current.get(key), config)[0] == "UNCHANGED"
        if candidate["unchanged"]:
            valid.append(candidate)
        else:
            changed.append(candidate)

    parents = {rel["fk_column"]: _parent_lookup(conn, rel, changed)
               for rel in config["relationships"]} if changed else {}
    for candidate in changed:
        candidate["fk_values"] = {}
        if not _resolve_references(candidate, config, parents):
            reject(candidate, "ReferentialIntegrityError")
            continue
        candidate["business_warnings"] = business_observations(config, candidate["values"])
        valid.append(candidate)

    for key, group in group_by_business_key(valid).items():
        winner, losers, held, _ = choose_winner(group, config)
        if held:
            for candidate in held:
                if candidate["unchanged"]:
                    counts["unchanged"] += 1
                    continue
                candidate["issues"].append({"code": "CONFLICTING_VERSION_TIE", "column": None,
                                            "message": f"Conflicting values for business key {candidate['business_key_json']} share "
                                                       f"version {version(candidate)}. Expected distinct source update or load timestamps."})
                reject(candidate, "DataValidationError")
            continue
        unchanged_losers = sum(row["unchanged"] for row in losers)
        counts["unchanged"] += unchanged_losers
        counts["superseded"] += len(losers) - unchanged_losers
        action, _ = compare_current(winner, current.get(key), config)
        if action == "REVIEW":
            winner["issues"].append({"code": "CONFLICTING_VERSION_TIE", "column": None,
                                     "message": f"Incoming values for business key {winner['business_key_json']} conflict with "
                                                f"the current version at {version(winner)}."})
            reject(winner, "DataValidationError")
        elif action in {"NEW", "UPDATE"}:
            accepted.append(winner)
            counts["insert" if action == "NEW" else "update"] += 1
        else:
            counts[action.lower()] += 1
        counts["warn"] += int(action in {"NEW", "UPDATE"} and
                              bool(winner["warnings"] or winner["business_warnings"]))

    _merge_target(conn, config, accepted, actor, batch_id, ruleset)
    merge_events(conn, "SILVER_ERROR_RECORDS", ["SOURCE_TABLE", "SOURCE_OCCURRENCE_ID"], errors,
                 ("BUSINESS_KEY_JSON", "RAW_RECORD_JSON", "ERROR_CODES_JSON", "SOURCE_RECORD_KEY",
                  "BUSINESS_RULE_CODE", "ERROR_REASON", "INVALID_COLUMNS", "RAW_RECORD_DATA"))
    return errors


def process_table(conn, config, raw_rows, manifest, batch_log_id, batch_id,
                  ruleset, dq_config, actor, before_watermark=None, replay=False):
    """Stage one table's input and write it atomically in business-key batches."""
    started = datetime.now()
    counts = dict.fromkeys(("read", "insert", "update", "unchanged", "superseded", "duplicate", "reject", "warn", "review"), 0)
    counts.update(batch_id=batch_id,
                  load_type="REPROCESS" if replay else "INCREMENTAL" if before_watermark else "FULL",
                  before_watermark=before_watermark[0] if before_watermark else None)
    latest = None

    def observe(row):
        nonlocal latest
        counts["read"] += 1
        if latest is None or (row["source_load_timestamp"] or datetime.min) > (latest["source_load_timestamp"] or datetime.min):
            latest = row

    reasons, reason_text = Counter(), {}
    with closing(_candidate_batches(raw_rows, config, dq_config, observe)) as batches:
        for batch in batches:
            errors = _process_candidates(conn, config, batch, batch_log_id, batch_id, ruleset, actor, counts)
            for error in errors:
                code = error["PRIMARY_ERROR_CODE"]
                reasons[code] += 1
                reason_text.setdefault(code, error["PRIMARY_ERROR_REASON"])

    if not counts["read"]:
        return counts, "NO_NEW_DATA"
    outcomes = ("insert", "update", "unchanged", "superseded", "duplicate", "reject")
    if counts["read"] != sum(counts[key] for key in outcomes):
        raise RuntimeError(f"Silver reconciliation failed for {config['source_table']}: {counts}")
    counts["after_watermark"] = _merge_watermark(
        conn, config, latest, batch_log_id, counts["read"],
        counts["insert"] + counts["update"] + counts["unchanged"], ruleset, actor,
        before_watermark, reasons, reason_text)
    write_table_audit(conn, batch_log_id, config["source_table"], config["target_table"], ruleset,
                      started, counts, "SUCCESS", canonical_json(manifest), actor=actor)
    return counts, "SUCCESS"
