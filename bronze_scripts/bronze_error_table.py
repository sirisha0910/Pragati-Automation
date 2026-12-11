import os
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import quote_plus

import pandas as pd
from dotenv import load_dotenv
from sqlalchemy import String, create_engine, text

IST = timezone(timedelta(hours=5, minutes=30))
BRONZE_TABLE = "bronze_error_table"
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
    """Create bronze_error_table in Oracle if it does not already exist."""
    eng = eng or get_oracle_engine()
    ddl = """CREATE TABLE bronze_error_table (
        error_id VARCHAR2(64) PRIMARY KEY, batch_id VARCHAR2(64), domain VARCHAR2(32),
        source_file VARCHAR2(255), bronze_table VARCHAR2(128), error_stage VARCHAR2(32),
        raw_record VARCHAR2(4000), error_type VARCHAR2(128),
        error_message VARCHAR2(4000), logged_at_ist VARCHAR2(40), system_time VARCHAR2(40))"""
    with eng.begin() as conn:
        exists = conn.execute(text("SELECT COUNT(*) FROM user_tables WHERE table_name = :t"), {"t": "BRONZE_ERROR_TABLE"}).scalar()
        if not exists:
            conn.execute(text(ddl))
            print("[CREATED] Oracle table bronze_error_table created.")
        else:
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
            print("[OK] Oracle table bronze_error_table ready.")
    return eng


def build_error_row(batch_id, domain, source_file, bronze_table, stage, exc_type, msg, raw=None):
    """Construct a standardized error record matching bronze_error_table schema."""
    return {
        "error_id": f"ERR-{uuid.uuid4().hex[:12].upper()}",
        "batch_id": batch_id,
        "domain": domain,
        "source_file": str(source_file)[:255],
        "bronze_table": bronze_table,
        "error_stage": stage,
        "raw_record": raw[:3900] if raw else None,
        "error_type": str(exc_type)[:128],
        "error_message": str(msg)[:3900],
        "logged_at_ist": datetime.now(IST).strftime("%Y-%m-%d %H:%M:%S IST"),
        "system_time": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
    }


def log_errors(eng, error_rows):
    """Append a list of error dicts to bronze_error_table."""
    if not error_rows:
        return 0
    ensure_table(eng)
    err_dtypes = {c: String(4000) for c in error_rows[0]}
    pd.DataFrame(error_rows).to_sql(
        BRONZE_TABLE,
        eng,
        if_exists="append",
        index=False,
        dtype=err_dtypes,
    )
    return len(error_rows)


def fetch_errors(eng=None, batch_id=None, limit=50):
    """Fetch recent error records from bronze_error_table."""
    eng = eng or get_oracle_engine()
    if batch_id:
        sql = text("SELECT * FROM (SELECT * FROM bronze_error_table WHERE batch_id = :b ORDER BY logged_at_ist DESC) WHERE ROWNUM <= :n")
        params = {"b": batch_id, "n": int(limit)}
    else:
        sql = text("SELECT * FROM (SELECT * FROM bronze_error_table ORDER BY logged_at_ist DESC) WHERE ROWNUM <= :n")
        params = {"n": int(limit)}
    with eng.connect() as conn:
        return pd.read_sql(sql, conn, params=params)


def run():
    eng = ensure_table()
    df = fetch_errors(eng=eng, limit=25)
    print(f"Rows in {BRONZE_TABLE}: {len(df)}")
    if not df.empty:
        print(df.to_string(index=False))


if __name__ == "__main__":
    run()
