"""Oracle helpers. Connection details come only from .env.

All bronze columns are plain VARCHAR2 and no table gets a primary key,
foreign key or any other constraint.
"""
import oracledb

from utils.env import get_env, get_int
from utils.logger import get_logger

log = get_logger(__name__)
_thick_mode_started = False


def get_connection():
    global _thick_mode_started
    lib_dir = get_env("ORACLE_CLIENT_LIB_DIR")
    if lib_dir and not _thick_mode_started:
        oracledb.init_oracle_client(lib_dir=lib_dir)
        _thick_mode_started = True

    dsn = get_env("ORACLE_DSN")
    if not dsn:
        dsn = oracledb.makedsn(
            get_env("ORACLE_HOST", required=True),
            get_int("ORACLE_PORT", 1521),
            service_name=get_env("ORACLE_SERVICE_NAME", required=True),
        )
    conn = oracledb.connect(
        user=get_env("ORACLE_USER", required=True),
        password=get_env("ORACLE_PASSWORD", required=True),
        dsn=dsn,
    )
    log.info("Connected to Oracle as %s", get_env("ORACLE_USER"))
    return conn


def quote(name):
    """Upper-case + double-quote an identifier so reserved words are safe."""
    return '"' + name.upper().replace('"', "") + '"'


def table_exists(conn, table):
    with conn.cursor() as cur:
        cur.execute("SELECT COUNT(*) FROM user_tables WHERE table_name = :1", [table.upper()])
        return cur.fetchone()[0] > 0


def get_columns(conn, table):
    with conn.cursor() as cur:
        cur.execute(
            "SELECT column_name FROM user_tab_columns WHERE table_name = :1 ORDER BY column_id",
            [table.upper()],
        )
        return [row[0] for row in cur.fetchall()]


def create_table_if_missing(conn, table, column_defs):
    """column_defs: list of (column_name, oracle_type). No constraints are added."""
    if table_exists(conn, table):
        return False
    cols = ", ".join(f"{quote(name)} {ddl}" for name, ddl in column_defs)
    with conn.cursor() as cur:
        cur.execute(f"CREATE TABLE {quote(table)} ({cols})")
    log.info("Created table %s", table.upper())
    return True


def add_missing_columns(conn, table, column_defs):
    """Schema evolution: add columns that exist in a new file but not in the table."""
    existing = {c.upper() for c in get_columns(conn, table)}
    missing = [(n, t) for n, t in column_defs if n.upper() not in existing]
    for name, ddl in missing:
        with conn.cursor() as cur:
            cur.execute(f"ALTER TABLE {quote(table)} ADD ({quote(name)} {ddl})")
        log.info("Added column %s to %s", name.upper(), table.upper())
    return [n for n, _ in missing]


def insert_rows(conn, table, columns, rows, batch_size):
    """Bulk insert. Bad rows are skipped, not fatal.

    Returns (loaded_count, [(index_in_rows, error_message), ...]).
    The caller commits.
    """
    if not rows:
        return 0, []
    col_list = ", ".join(quote(c) for c in columns)
    binds = ", ".join(f":{i}" for i in range(1, len(columns) + 1))
    sql = f"INSERT INTO {quote(table)} ({col_list}) VALUES ({binds})"

    loaded, rejects = 0, []
    with conn.cursor() as cur:
        for start in range(0, len(rows), batch_size):
            chunk = rows[start:start + batch_size]
            cur.executemany(sql, chunk, batcherrors=True)
            errors = cur.getbatcherrors()
            for err in errors:
                rejects.append((start + err.offset, str(err.message).strip()))
            loaded += len(chunk) - len(errors)
    return loaded, rejects
