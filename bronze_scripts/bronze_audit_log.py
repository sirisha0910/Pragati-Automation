import os
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import quote_plus

import pandas as pd
from dotenv import load_dotenv
from sqlalchemy import String, create_engine, text

IST = timezone(timedelta(hours=5, minutes=30))
BRONZE_TABLE = "bronze_audit_log"
ROOT = Path(__file__).resolve().parent.parent


def get_oracle_engine():
    """Create a SQLAlchemy Oracle engine using credentials from .env."""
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


def ensure_table(eng=None):
    """Create bronze_audit_log in Oracle if it does not already exist."""
    eng = eng or get_oracle_engine()
    ddl = """CREATE TABLE bronze_audit_log (
        audit_id VARCHAR2(64) PRIMARY KEY, batch_id VARCHAR2(64), domain VARCHAR2(32),
        source_file VARCHAR2(255), bronze_table VARCHAR2(128), file_format VARCHAR2(16),
        rows_read NUMBER(10), rows_loaded NUMBER(10), rows_failed NUMBER(10),
        status VARCHAR2(24), error_message VARCHAR2(4000), created_at_ist VARCHAR2(40),
        updated_at_ist VARCHAR2(40), duration_sec NUMBER(12,3))"""
    with eng.begin() as conn:
        exists = conn.execute(text("SELECT COUNT(*) FROM user_tables WHERE table_name = :t"), {"t": "BRONZE_AUDIT_LOG"}).scalar()
        if not exists:
            conn.execute(text(ddl))
            print("[CREATED] Oracle table bronze_audit_log created.")
        else:
            print("[OK] Oracle table bronze_audit_log already exists.")
    return eng


def log_audit(
    eng,
    batch_id,
    domain,
    source_file,
    bronze_table,
    file_format,
    rows_read,
    rows_loaded,
    rows_failed,
    status,
    error_message,
    created_at_ist,
    duration_sec,
):
    """Insert one batch execution audit row into bronze_audit_log."""
    ensure_table(eng)
    row = {
        "audit_id": f"AUD-{uuid.uuid4().hex[:12].upper()}",
        "batch_id": batch_id,
        "domain": domain,
        "source_file": source_file,
        "bronze_table": bronze_table,
        "file_format": file_format,
        "rows_read": rows_read,
        "rows_loaded": rows_loaded,
        "rows_failed": rows_failed,
        "status": status,
        "error_message": (error_message or "")[:4000],
        "created_at_ist": created_at_ist,
        "updated_at_ist": datetime.now(IST).strftime("%Y-%m-%d %H:%M:%S"),
        "duration_sec": round(float(duration_sec), 3),
    }
    str_cols = {"audit_id", "batch_id", "domain", "source_file", "bronze_table", "file_format", "status", "error_message", "created_at_ist", "updated_at_ist"}
    pd.DataFrame([row]).to_sql(
        BRONZE_TABLE,
        eng,
        if_exists="append",
        index=False,
        dtype={c: String(4000) for c in row if c in str_cols},
    )
    return row["audit_id"]


def fetch_audit_logs(eng=None, batch_id=None, limit=50):
    """Fetch recent audit log records from bronze_audit_log."""
    eng = eng or get_oracle_engine()
    if batch_id:
        sql = text("SELECT * FROM (SELECT * FROM bronze_audit_log WHERE batch_id = :b ORDER BY created_at_ist DESC) WHERE ROWNUM <= :n")
        params = {"b": batch_id, "n": int(limit)}
    else:
        sql = text("SELECT * FROM (SELECT * FROM bronze_audit_log ORDER BY created_at_ist DESC) WHERE ROWNUM <= :n")
        params = {"n": int(limit)}
    with eng.connect() as conn:
        return pd.read_sql(sql, conn, params=params)


def run():
    eng = ensure_table()
    df = fetch_audit_logs(eng=eng, limit=25)
    print(f"Rows in {BRONZE_TABLE}: {len(df)}")
    if not df.empty:
        print(df.to_string(index=False))


if __name__ == "__main__":
    run()
