import csv, io, json, os, time, traceback, uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import quote_plus
import pandas as pd
from dotenv import load_dotenv
from sqlalchemy import String, create_engine, text

IST = timezone(timedelta(hours=5, minutes=30))
DOMAIN = 'Production'
SOURCE_REL_PATH = 'production/raw_material_consumption.csv'
BRONZE_TABLE = 'bronze_raw_material_consumption'
FILE_FORMAT = 'csv'
SHEET_NAME = None
ROOT = Path(__file__).resolve().parent.parent
SOURCE_FILE = ROOT / "source_data" / SOURCE_REL_PATH

def get_oracle_engine():
    load_dotenv(dotenv_path=ROOT / ".env", override=False)
    user = os.getenv("ORACLE_USER")
    pwd = os.getenv("ORACLE_PASSWORD")
    host = os.getenv("ORACLE_HOST")
    port = os.getenv("ORACLE_PORT", "1521")
    svc = os.getenv("ORACLE_SERVICE_NAME", "orcl")
    if not all([user, pwd, host, svc]):
        raise EnvironmentError("Missing ORACLE_USER/ORACLE_PASSWORD/ORACLE_HOST/ORACLE_SERVICE_NAME in .env")
    url = f"oracle+oracledb://{quote_plus(user)}:{quote_plus(pwd)}@{host}:{port}/?service_name={quote_plus(svc)}"
    return create_engine(url, pool_pre_ping=True, future=True)

def ensure_control_tables(eng):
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

def err_row(batch_id, stage, exc_type, msg, raw=None):
    return {"error_id": f"ERR-{uuid.uuid4().hex[:12].upper()}", "batch_id": batch_id, "domain": DOMAIN,
            "source_file": str(SOURCE_FILE)[:255], "bronze_table": BRONZE_TABLE, "error_stage": stage,
            "raw_record": raw[:3900] if raw else None, "error_type": str(exc_type)[:128], "error_message": str(msg)[:3900],
            "logged_at_ist": datetime.now(IST).strftime("%Y-%m-%d %H:%M:%S IST"),
            "system_time": datetime.now().strftime("%Y-%m-%d %H:%M:%S")}

def parse_source(path_or_bytes, batch_id):
    # Explicit field-count validation: pandas' on_bad_lines misses rows whose extra
    # width makes it infer an implicit index, silently corrupting the whole frame.
    errs = []
    raw = path_or_bytes if isinstance(path_or_bytes, (bytes, bytearray)) else Path(path_or_bytes).read_bytes()
    lines = list(csv.reader(io.StringIO(raw.decode("utf-8-sig", errors="replace"))))
    if not lines:
        return pd.DataFrame(), errs
    header = [str(c).strip() for c in lines[0]]
    n_cols = len(header)
    good = []
    for ln, rec in enumerate(lines[1:], start=2):
        if not rec or (len(rec) == 1 and not rec[0].strip()):
            continue
        if len(rec) != n_cols:
            errs.append(err_row(batch_id, "PARSE", "MalformedCSVRow",
                                f"Malformed CSV line {ln}: expected {n_cols} fields, got {len(rec)}; line skipped.",
                                raw=",".join(rec)[:4000]))
        else:
            good.append(["" if v is None else str(v) for v in rec])
    df = pd.DataFrame(good, columns=header, dtype=str) if good else pd.DataFrame(columns=header)
    return df, errs

def run(batch_id=None, load_mode="append"):
    batch_id = batch_id or f"B{datetime.now(IST).strftime('%y%m%d')}-{uuid.uuid4().hex[:6].upper()}"
    eng = get_oracle_engine()
    ensure_control_tables(eng)
    t0, started, status, err_msg, errs = time.perf_counter(), datetime.now(IST).strftime("%Y-%m-%d %H:%M:%S"), "SUCCESS", None, []
    rows_read = rows_loaded = rows_failed = 0
    try:
        if not SOURCE_FILE.is_file():
            raise FileNotFoundError(f"Source file not found: {SOURCE_FILE}")
        df, p_errs = parse_source(SOURCE_FILE, batch_id)
        errs.extend(p_errs)
        rows_failed, rows_read = len(p_errs), len(df) + len(p_errs)
        df.columns = [str(c).strip() for c in df.columns]
        df = df.fillna("")
        for c in df.columns: df[c] = df[c].astype(str)
        src_cols = list(df.columns)
        df["_batch_id"], df["_created_at_ist"], df["_updated_at_ist"], df["_source_file"], df["_source_domain"] = batch_id, started, started, SOURCE_REL_PATH, DOMAIN
        df["_row_number"] = [str(i) for i in range(1, len(df) + 1)]
        if load_mode == "append":
            with eng.begin() as conn:
                tbl_exists = conn.execute(text("SELECT COUNT(*) FROM user_tables WHERE table_name = :t"), {"t": BRONZE_TABLE.upper()}).scalar()
                if tbl_exists:
                    existing_cols = {
                        r[0].upper(): r[0]
                        for r in conn.execute(
                            text("SELECT column_name FROM user_tab_columns WHERE table_name = :t"),
                            {"t": BRONZE_TABLE.upper()},
                        )
                    }
                    if "_UPDATED_AT_IST" not in existing_cols:
                        conn.execute(text(f'ALTER TABLE {BRONZE_TABLE} ADD ("_updated_at_ist" VARCHAR2(4000))'))
                        if "_CREATED_AT_IST" in existing_cols:
                            conn.execute(text(f'UPDATE {BRONZE_TABLE} SET "_updated_at_ist" = "{existing_cols["_CREATED_AT_IST"]}" WHERE "_updated_at_ist" IS NULL'))
                    if "_ROW_HASH" in existing_cols:
                        conn.execute(text(f'ALTER TABLE {BRONZE_TABLE} DROP COLUMN "{existing_cols["_ROW_HASH"]}"'))
                    for c in src_cols:
                        if c.upper() not in existing_cols:
                            conn.execute(text(f'ALTER TABLE {BRONZE_TABLE} ADD ("{c}" VARCHAR2(4000))'))
                            existing_cols[c.upper()] = c
        if df.empty:
            status = "PARTIAL" if rows_failed else "SKIPPED"
            err_msg = f"{rows_failed} row error(s); 0 rows loaded" if rows_failed else "No rows in source file"
        else:
            df.to_sql(BRONZE_TABLE, eng, if_exists=load_mode, index=False, dtype={c: String(4000) for c in df.columns}, chunksize=500)
            rows_loaded = len(df)
            if rows_failed: status, err_msg = "PARTIAL", f"{rows_failed} row error(s) logged"
    except Exception as exc:
        status, err_msg = "FAILED", f"{type(exc).__name__}: {exc}"
        errs.append(err_row(batch_id, "LOAD", type(exc).__name__, f"{exc}\n{traceback.format_exc()}"))
    if errs:
        try:
            err_dtypes = {c: String(4000) for c in errs[0]}
            pd.DataFrame(errs).to_sql("bronze_error_table", eng, if_exists="append", index=False, dtype=err_dtypes)
        except Exception as err_exc:
            print(f"[ERROR_LOG_FAILED] {BRONZE_TABLE}: {err_exc}")
    pd.DataFrame([{
        "audit_id": f"AUD-{uuid.uuid4().hex[:12].upper()}", "batch_id": batch_id, "domain": DOMAIN,
        "source_file": SOURCE_REL_PATH, "bronze_table": BRONZE_TABLE, "file_format": FILE_FORMAT,
        "rows_read": rows_read, "rows_loaded": rows_loaded, "rows_failed": rows_failed, "status": status,
        "error_message": (err_msg or "")[:4000], "created_at_ist": started,
        "updated_at_ist": datetime.now(IST).strftime("%Y-%m-%d %H:%M:%S"), "duration_sec": round(time.perf_counter() - t0, 3),
    }]).to_sql("bronze_audit_log", eng, if_exists="append", index=False)
    print(f"[{status:<7}] {BRONZE_TABLE:<33} extracted={rows_read:<6} loaded={rows_loaded:<6} bad_rows->bronze_error_table={rows_failed:<4} ({round(time.perf_counter() - t0, 2)}s)")
    if status == "SKIPPED":
        print(f"          hint: {SOURCE_REL_PATH} has no data rows - nothing was loaded")
    elif status == "PARTIAL":
        print(f"          hint: {rows_failed} bad line(s) from {SOURCE_REL_PATH} were sent to bronze_error_table - check error_message there")
    return status

if __name__ == "__main__":
    run()
