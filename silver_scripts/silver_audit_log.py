import os
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import quote_plus

import pandas as pd
from dotenv import load_dotenv
from sqlalchemy import String, create_engine, inspect, text

IST = timezone(timedelta(hours=5, minutes=30))
SILVER_TABLE = "silver_audit_log"
ROOT = Path(__file__).resolve().parent.parent


def now_ist():
    """Return current IST timestamp string."""
    return datetime.now(IST).strftime("%Y-%m-%d %H:%M:%S")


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
    """Create silver_audit_log if it does not already exist."""
    eng = eng or get_oracle_engine()
    ora = eng.dialect.name == "oracle"
    n10, flt, vc = ("NUMBER(10)", "NUMBER(12,3)", "VARCHAR2") if ora else ("INTEGER", "FLOAT", "VARCHAR")
    ddl = (
        f"CREATE TABLE {SILVER_TABLE} ("
        f"audit_id {vc}(64) PRIMARY KEY, batch_id {vc}(64), domain {vc}(32), "
        f"bronze_table {vc}(128), silver_table {vc}(128), rows_read {n10}, "
        f"rows_loaded {n10}, rows_inserted {n10}, rows_updated {n10}, "
        f"rows_skipped {n10}, rows_rejected {n10}, status {vc}(24), "
        f"error_message {vc}(4000), started_at_ist {vc}(40), "
        f"finished_at_ist {vc}(40), duration_sec {flt})"
    )
    with eng.begin() as conn:
        if not inspect(eng).has_table(SILVER_TABLE):
            conn.execute(text(ddl))
            if __name__ == "__main__":
                print(f"[CREATED] Table {SILVER_TABLE} created.")
        elif __name__ == "__main__":
            print(f"[OK] Table {SILVER_TABLE} already exists.")
    return eng


def log_audit(
    eng,
    batch_id,
    domain,
    bronze_table,
    silver_table,
    rows_read,
    rows_loaded,
    rows_inserted,
    rows_updated,
    rows_skipped,
    rows_rejected,
    status,
    error_message,
    started_at_ist,
    duration_sec,
):
    """Insert one batch execution audit row into silver_audit_log."""
    ensure_table(eng)
    row = {
        "audit_id": f"SAUD-{uuid.uuid4().hex[:12].upper()}",
        "batch_id": batch_id,
        "domain": domain,
        "bronze_table": bronze_table,
        "silver_table": silver_table,
        "rows_read": rows_read,
        "rows_loaded": rows_loaded,
        "rows_inserted": rows_inserted,
        "rows_updated": rows_updated,
        "rows_skipped": rows_skipped,
        "rows_rejected": rows_rejected,
        "status": status[:24],
        "error_message": (error_message or "")[:4000],
        "started_at_ist": started_at_ist,
        "finished_at_ist": now_ist(),
        "duration_sec": round(float(duration_sec), 3),
    }
    str_cols = {
        "audit_id", "batch_id", "domain", "bronze_table", "silver_table",
        "status", "error_message", "started_at_ist", "finished_at_ist",
    }
    pd.DataFrame([row]).to_sql(
        SILVER_TABLE,
        eng,
        if_exists="append",
        index=False,
        dtype={c: String(4000) for c in row if c in str_cols},
    )
    return row["audit_id"]


def fetch_audit_logs(eng=None, batch_id=None, limit=50):
    """Fetch recent audit log records from silver_audit_log."""
    eng = eng or get_oracle_engine()
    ora = eng.dialect.name == "oracle"
    if batch_id:
        q = (
            f"SELECT * FROM (SELECT * FROM {SILVER_TABLE} WHERE batch_id = :b ORDER BY started_at_ist DESC) WHERE ROWNUM <= :n"
            if ora
            else f"SELECT * FROM {SILVER_TABLE} WHERE batch_id = :b ORDER BY started_at_ist DESC LIMIT :n"
        )
        params = {"b": batch_id, "n": int(limit)}
    else:
        q = (
            f"SELECT * FROM (SELECT * FROM {SILVER_TABLE} ORDER BY started_at_ist DESC) WHERE ROWNUM <= :n"
            if ora
            else f"SELECT * FROM {SILVER_TABLE} ORDER BY started_at_ist DESC LIMIT :n"
        )
        params = {"n": int(limit)}
    with eng.connect() as conn:
        return pd.read_sql(text(q), conn, params=params)


def run():
    eng = ensure_table()
    df = fetch_audit_logs(eng=eng, limit=25)
    print(f"Rows in {SILVER_TABLE}: {len(df)}")
    if not df.empty:
        print(df.to_string(index=False))


if __name__ == "__main__":
    run()
