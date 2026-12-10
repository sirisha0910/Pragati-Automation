"""Read-only Bronze manifest and bounded extraction from committed Oracle rows."""
import hashlib
import re
from collections import Counter

from utils.db_utils import get_columns, quote, table_exists
from utils.file_utils import original_source_stem
from silver_scripts.transforms.common import raw_payload, sha256_json
from silver_scripts.batching import BATCH_SIZE

IDENTIFIER = re.compile(r"^[A-Z][A-Z0-9_]{0,127}$")
BRONZE_META = {"BATCH_ID", "SOURCE_FILE_NAME", "LOAD_TIMESTAMP"}


def safe_identifier(value):
    value = str(value).upper()
    if not IDENTIFIER.fullmatch(value):
        raise ValueError(f"Unsafe Oracle identifier in Silver mapping: {value!r}")
    return value


def preflight(conn, mappings, selector=None, *, count_rows=True):
    """Validate actual Bronze tables/columns and return read-only profile information."""
    expected = [t for t in mappings if selector is None or t["source_table"].lower() == selector.lower()
                or t["target_table"].lower() == selector.lower()]
    if not expected:
        raise ValueError(f"No configured Silver table matches selector {selector!r}")
    profile = {"oracle_version": None, "tables": [], "unmapped_tables": [], "schema_drift": [], "warnings": []}
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT version FROM product_component_version WHERE product LIKE 'Oracle Database%'")
            row = cur.fetchone()
            profile["oracle_version"] = row[0] if row else None
    except Exception as exc:
        profile["warnings"].append(f"Oracle version is not readable: {type(exc).__name__}")

    audit_table, batch_table = "BRONZE_AUDIT_LOG", "BRONZE_BATCH_LOG"
    if not table_exists(conn, audit_table):
        raise RuntimeError("BRONZE_AUDIT_LOG is missing; refusing an unaudited Silver snapshot")
    audit_columns = {c.upper() for c in get_columns(conn, audit_table)}
    required_audit = {"BATCH_ID", "TABLE_NAME", "SOURCE_FILE_NAME", "FILE_HASH", "RECORDS_LOADED", "LOAD_STATUS"}
    missing = required_audit - audit_columns
    if missing:
        raise RuntimeError(f"Bronze audit schema is missing required columns: {sorted(missing)}")
    if not table_exists(conn, batch_table):
        raise RuntimeError("BRONZE_BATCH_LOG is missing; cannot confirm completed source batches")

    configured = {t["source_table"].upper(): t for t in mappings}
    for config in mappings:
        safe_identifier(config["source_table"])
        safe_identifier(config["target_table"])
        for column in config["columns"]:
            safe_identifier(column["source"])
            safe_identifier(column["target"])
        for key in config["business_key"]:
            safe_identifier(key)
        for relation in config["relationships"]:
            for identifier in (relation["parent_table"], relation["parent_key"], relation["fk_column"], relation["source_column"]):
                safe_identifier(identifier)
    with conn.cursor() as cur:
        cur.execute(
            "SELECT DISTINCT a.TABLE_NAME FROM BRONZE_AUDIT_LOG a "
            "JOIN BRONZE_BATCH_LOG b ON b.BATCH_ID = a.BATCH_ID "
            "WHERE b.BATCH_STATUS IN ('SUCCESS','PARTIAL') AND a.LOAD_STATUS IN ('SUCCESS','PARTIAL')"
        )
        audited = {safe_identifier(row[0]) for row in cur.fetchall()}
    aliases = {}
    for physical in sorted(audited - configured.keys()):
        source = original_source_stem(physical)
        if source in configured:
            aliases.setdefault(source, []).append(physical)
        else:
            profile["unmapped_tables"].append(physical)

    for config in expected:
        source = safe_identifier(config["source_table"])
        physical_tables = aliases.get(source, []).copy()
        if table_exists(conn, source):
            physical_tables.insert(0, source)
        if not physical_tables:
            profile["schema_drift"].append({"source_table": source, "missing_columns": ["<TABLE>"],
                                             "unexpected_columns": []})
            profile["warnings"].append(f"Bronze source table {source} is missing; this table will be withheld")
            profile["tables"].append({"source_table": source, "exists": False, "rows": 0, "columns": []})
            continue
        mapped = {safe_identifier(c["source"]) for c in config["columns"]}
        for physical in physical_tables:
            actual = {c.upper() for c in get_columns(conn, physical)}
            absent = (mapped | BRONZE_META) - actual
            unexpected = actual - mapped - BRONZE_META
            if absent or unexpected:
                drift = {"source_table": source, "physical_table": physical, "missing_columns": sorted(absent),
                         "unexpected_columns": sorted(unexpected)}
                profile["schema_drift"].append(drift)
                profile["warnings"].append(
                    f"Schema drift in {physical}: missing={drift['missing_columns']}, "
                    f"unexpected={drift['unexpected_columns']}")
            count = None
            if count_rows and not (absent or unexpected):
                with conn.cursor() as cur:
                    cur.execute(f"SELECT COUNT(*) FROM {quote(physical)}")
                    count = cur.fetchone()[0]
            profile["tables"].append({"source_table": source, "physical_table": physical,
                                      "target_table": config["target_table"], "exists": bool(actual),
                                      "rows": count, "columns": len(mapped), "schema_drift": bool(absent or unexpected)})
    return profile


def committed_manifest(conn, config, batch_id=None):
    """Eligible committed Bronze rows, including successfully loaded portions of partial loads."""
    source = safe_identifier(config["source_table"])
    sql = (
        "SELECT a.TABLE_NAME, a.BATCH_ID, a.SOURCE_FILE_NAME, a.FILE_HASH, "
        "a.RECORDS_LOADED, a.LOAD_STATUS, b.BATCH_STATUS "
        "FROM BRONZE_AUDIT_LOG a JOIN BRONZE_BATCH_LOG b ON b.BATCH_ID = a.BATCH_ID "
        "WHERE (a.TABLE_NAME = :source OR SUBSTR(a.TABLE_NAME, 1, LENGTH(:source) + 1) = :source || '_') "
        "AND b.BATCH_STATUS IN ('SUCCESS','PARTIAL') "
        "AND a.LOAD_STATUS IN ('SUCCESS','PARTIAL') AND NVL(a.RECORDS_LOADED,0) > 0"
    )
    params = {"source": source}
    if batch_id:
        sql += " AND a.BATCH_ID = :batch_id"
        params["batch_id"] = batch_id
    sql += " ORDER BY a.BATCH_ID, a.SOURCE_FILE_NAME, a.FILE_HASH"
    with conn.cursor() as cur:
        cur.execute(sql, params)
        rows = cur.fetchall()
    result, blocked_partial = [], []
    for row in rows:
        table, source_batch, file_name, file_hash, records_loaded, load_status, batch_status = row
        physical = safe_identifier(table)
        if physical != source and original_source_stem(physical) != source:
            continue
        entry = {"source_table": source, "source_batch_id": source_batch,
                 "source_file_name": file_name, "file_hash": file_hash,
                 "source_row_count": int(records_loaded), "load_status": load_status,
                 "batch_status": batch_status}
        if physical != source:
            entry["physical_table"] = physical
        result.append(entry)
    return result, blocked_partial


def extract_manifest_rows(conn, config, manifest_entry, chunk_size=BATCH_SIZE):
    """Read one audited file/batch slice and assign stable multiset occurrence identities."""
    source = safe_identifier(config["source_table"])
    physical = safe_identifier(manifest_entry.get("physical_table", source))
    if physical != source and original_source_stem(physical) != source:
        raise ValueError(f"Bronze table {physical} does not match {source}")
    business = [safe_identifier(c["source"]) for c in config["columns"]]
    selected = business + ["BATCH_ID", "SOURCE_FILE_NAME", "LOAD_TIMESTAMP"]
    sql = (f"SELECT {', '.join(quote(c) for c in selected)} FROM {quote(physical)} "
           f"WHERE {quote('BATCH_ID')} = :1 AND {quote('SOURCE_FILE_NAME')} = :2")
    digest_rows, ordinals = [], Counter()
    with conn.cursor() as cur:
        cur.arraysize = chunk_size
        cur.execute(sql, [manifest_entry["source_batch_id"], manifest_entry["source_file_name"]])
        names = [d[0].upper() for d in cur.description]
        while True:
            chunk = cur.fetchmany(chunk_size)
            if not chunk:
                break
            for record in chunk:
                raw = dict(zip(names, record))
                payload = raw_payload(raw, config["columns"])
                raw_hash = sha256_json(payload)
                occurrence_group = [config["source_table"], raw.get("BATCH_ID"), raw.get("SOURCE_FILE_NAME"),
                                    raw.get("LOAD_TIMESTAMP"), raw_hash]
                group_key = sha256_json(occurrence_group)
                group_key = bytes.fromhex(group_key)
                ordinals[group_key] += 1
                occurrence_id = sha256_json(occurrence_group + [ordinals[group_key]])
                digest_rows.append(bytes.fromhex(occurrence_id + raw_hash))
                yield {"raw": raw, "raw_hash": raw_hash, "source_occurrence_id": occurrence_id,
                       "source_batch_id": raw.get("BATCH_ID"), "source_file_name": raw.get("SOURCE_FILE_NAME"),
                       "source_load_timestamp": raw.get("LOAD_TIMESTAMP")}
    if len(digest_rows) != manifest_entry["source_row_count"]:
        raise RuntimeError(
            f"Bronze audit/source mismatch for {source} batch {manifest_entry['source_batch_id']} "
            f"file {manifest_entry['source_file_name']}: audit={manifest_entry['source_row_count']} rows={len(digest_rows)}"
        )
    # Preserve the canonical digest recorded by earlier versions without creating a second row list.
    digest = hashlib.sha256(b"[")
    for index, pair in enumerate(sorted(digest_rows)):
        if index:
            digest.update(b",")
        digest.update(f'["{pair[:32].hex()}","{pair[32:].hex()}"]'.encode("ascii"))
    digest.update(b"]")
    manifest_entry["manifest_digest"] = digest.hexdigest()
