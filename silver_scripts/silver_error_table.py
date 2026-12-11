import json
import os
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import quote_plus

import pandas as pd
from dotenv import load_dotenv
from sqlalchemy import String, create_engine, inspect, text

IST = timezone(timedelta(hours=5, minutes=30))
ERROR_TABLE = "silver_error_table"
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
    """Create silver_error_table if it does not already exist (renaming legacy error_records if present)."""
    eng = eng or get_oracle_engine()
    vc = "VARCHAR2" if eng.dialect.name == "oracle" else "VARCHAR"
    ddl = (
        f"CREATE TABLE {ERROR_TABLE} ("
        f"error_id {vc}(64) PRIMARY KEY, batch_id {vc}(64), table_name {vc}(128), "
        f"record_id {vc}(128), error_reason {vc}(4000), raw_record {vc}(4000), logged_at {vc}(40))"
    )
    insp = inspect(eng)
    with eng.begin() as conn:
        if not insp.has_table(ERROR_TABLE):
            if insp.has_table("error_records"):
                conn.execute(text(f"ALTER TABLE error_records RENAME TO {ERROR_TABLE}"))
                if __name__ == "__main__":
                    print(f"[RENAMED] Table error_records -> {ERROR_TABLE}.")
            else:
                conn.execute(text(ddl))
                if __name__ == "__main__":
                    print(f"[CREATED] Table {ERROR_TABLE} created.")
        elif __name__ == "__main__":
            print(f"[OK] Table {ERROR_TABLE} already exists.")
    return eng


def build_error_row(batch_id, table_name, record_id, error_reason, raw_record=None):
    """Construct a standardized error record matching silver_error_table schema."""
    raw_str = (
        raw_record
        if isinstance(raw_record, str)
        else json.dumps(raw_record, default=str, ensure_ascii=False)
    )
    return {
        "error_id": f"ERR-{uuid.uuid4().hex[:12].upper()}",
        "batch_id": batch_id,
        "table_name": str(table_name)[:128],
        "record_id": str(record_id or "UNKNOWN")[:128],
        "error_reason": str(error_reason)[:3900],
        "raw_record": (raw_str or "")[:3900],
        "logged_at": now_ist(),
    }


def log_errors(eng, error_rows):
    """Append a list of error dicts to silver_error_table."""
    if not error_rows:
        return 0
    ensure_table(eng)
    pd.DataFrame(error_rows).to_sql(
        ERROR_TABLE,
        eng,
        if_exists="append",
        index=False,
        dtype={c: String(4000) for c in error_rows[0]},
        chunksize=500,
    )
    return len(error_rows)


def fetch_errors(eng=None, batch_id=None, limit=50):
    """Fetch recent error records from silver_error_table."""
    eng = eng or get_oracle_engine()
    ora = eng.dialect.name == "oracle"
    if batch_id:
        q = (
            f"SELECT * FROM (SELECT * FROM {ERROR_TABLE} WHERE batch_id = :b ORDER BY logged_at DESC) WHERE ROWNUM <= :n"
            if ora
            else f"SELECT * FROM {ERROR_TABLE} WHERE batch_id = :b ORDER BY logged_at DESC LIMIT :n"
        )
        params = {"b": batch_id, "n": int(limit)}
    else:
        q = (
            f"SELECT * FROM (SELECT * FROM {ERROR_TABLE} ORDER BY logged_at DESC) WHERE ROWNUM <= :n"
            if ora
            else f"SELECT * FROM {ERROR_TABLE} ORDER BY logged_at DESC LIMIT :n"
        )
        params = {"n": int(limit)}
    with eng.connect() as conn:
        return pd.read_sql(text(q), conn, params=params)


def run():
    eng = ensure_table()
    df = fetch_errors(eng=eng, limit=25)
    print(f"Rows in {ERROR_TABLE}: {len(df)}")
    if not df.empty:
        print(df.to_string(index=False))


if __name__ == "__main__":
    run()
