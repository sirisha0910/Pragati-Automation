import hashlib, math, os, re, sys, time, traceback, uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import quote_plus
import pandas as pd
from dotenv import load_dotenv
from sqlalchemy import Float, Integer, String, create_engine, inspect, text

sys.path.insert(0, str(Path(__file__).resolve().parent))
import silver_audit_log
import silver_error_table

IST = timezone(timedelta(hours=5, minutes=30))
DOMAIN, BRONZE_TABLE, SILVER_TABLE, KEY_COL = "Sales", "bronze_sales_order_details", "silver_sales_order_details", "order_detail_id"
ROOT = Path(__file__).resolve().parent.parent
NULL_TOKENS = {"", "null", "n/a", "na", "none", "nan", "nil", "-", "--", "tbd"}
PLANT_MAP = {"bengaluru unit 1": "Bengaluru Unit 1", "blr-unit-1": "Bengaluru Unit 1",
             "bengaluru unit 2": "Bengaluru Unit 2", "blr-unit-2": "Bengaluru Unit 2",
             "ichalkaranji unit 3": "Ichalkaranji Unit 3", "ich-unit-3": "Ichalkaranji Unit 3",
             "china jiaxing": "China Jiaxing", "cn-jiaxing": "China Jiaxing"}
HASH_COLS = ["order_detail_id", "order_id", "line_number", "product_id", "quantity", "unit_price",
             "discount_pct", "tax_pct", "line_total", "delivery_plant", "line_status"]
COL_DTYPES = {
    "order_detail_id": String(64), "order_id": String(64), "line_number": Integer(), "product_id": String(64),
    "quantity": Integer(), "unit_price": Float(), "discount_pct": Float(), "tax_pct": Float(), "line_total": Float(),
    "delivery_plant": String(64), "line_status": String(32), "tax_pct_missing": Integer(),
    "dq_status": String(16), "dq_reason": String(1000), "batch_id": String(64), "source_file": String(255),
    "silver_hash": String(64), "silver_created_at_ist": String(40), "silver_updated_at_ist": String(40),
}

def now_ist(): return datetime.now(IST).strftime("%Y-%m-%d %H:%M:%S")

def get_oracle_engine():
    load_dotenv(dotenv_path=ROOT / ".env", override=False)
    u, p, h, port, s = os.getenv("ORACLE_USER"), os.getenv("ORACLE_PASSWORD"), os.getenv("ORACLE_HOST"), os.getenv("ORACLE_PORT", "1521"), os.getenv("ORACLE_SERVICE_NAME", "orcl")
    if not all([u, p, h, s]): raise EnvironmentError("Missing Oracle .env credentials")
    return create_engine(f"oracle+oracledb://{quote_plus(u)}:{quote_plus(p)}@{h}:{port}/?service_name={quote_plus(s)}", pool_pre_ping=True, future=True)

def ensure_control_tables(eng):
    insp, vc = inspect(eng), ("VARCHAR2" if eng.dialect.name == "oracle" else "VARCHAR")
    with eng.begin() as conn:
        if not insp.has_table("silver_watermark"):
            conn.execute(text(f"CREATE TABLE silver_watermark (table_name {vc}(128) PRIMARY KEY, last_watermark {vc}(40), last_batch_id {vc}(64), updated_at_ist {vc}(40))"))
    silver_audit_log.ensure_table(eng)
    silver_error_table.ensure_table(eng)

def read_bronze(eng):
    b_cols = [c["name"].lower() for c in inspect(eng).get_columns(BRONZE_TABLE)]
    wm_col = next((c for c in ("_created_at_ist", "_ingested_at_ist", "_ingested_at_utc", "_created_at_utc") if c in b_cols), None)
    with eng.connect() as conn:
        wm_row = conn.execute(text("SELECT last_watermark FROM silver_watermark WHERE table_name = :t"), {"t": SILVER_TABLE}).fetchone()
        wm = wm_row[0] if wm_row and wm_row[0] else None
        df = pd.read_sql(text(f'SELECT * FROM {BRONZE_TABLE} WHERE "{wm_col}" > :wm'), conn, params={"wm": wm}) if (wm and wm_col) else pd.read_sql(text(f"SELECT * FROM {BRONZE_TABLE}"), conn)
    df.columns = [str(c).strip().lower() for c in df.columns]
    max_wm = str(df[wm_col].dropna().astype(str).max()) if (wm_col and not df.empty and wm_col in df.columns) else None
    return df, wm_col, max_wm

def clean_text(v):
    if v is None or (isinstance(v, float) and math.isnan(v)): return None
    s = re.sub(r"\s+", " ", re.sub(r"[\r\n\t\u00a0]+", " ", str(v))).strip()
    return None if s.lower() in NULL_TOKENS else s

def clean_num(v):
    s = clean_text(v)
    if s is None: return None, False
    try: return float(s.replace("₹", "").replace("$", "").replace("€", "").replace(",", "").replace("%", "").strip()), False
    except ValueError: return None, True

def clean_int(v):
    n, err = clean_num(v)
    if err or n is None: return None, err
    return (int(round(n)), False) if abs(n - round(n)) <= 1e-6 else (None, True)

def err_rec(batch_id, rec_id, reason, raw):
    return silver_error_table.build_error_row(batch_id, SILVER_TABLE, rec_id, reason, raw)

def py_val(v):
    if v is None: return None
    try:
        if pd.isna(v): return None
    except TypeError: pass
    return v.item() if hasattr(v, "item") else v

def run(batch_id=None, eng=None):
    batch_id = batch_id or f"S{datetime.now(IST).strftime('%y%m%d')}-{uuid.uuid4().hex[:6].upper()}"
    eng = eng or get_oracle_engine()
    ensure_control_tables(eng)
    t0, started, errs = time.perf_counter(), now_ist(), []
    rows_read = rows_loaded = ins = upd = skip = rej = 0
    max_wm, status, err_msg = None, "SUCCESS", None
    try:
        raw_df, wm_col, max_wm = read_bronze(eng)
        rows_read = len(raw_df)
        if raw_df.empty:
            status, err_msg = "SKIPPED", "No new Bronze rows past watermark"
        else:
            work = raw_df.copy()
            work["_pk"] = [clean_text(v) for v in work.get("order_detail_id", [])]
            for _, r in work[work["_pk"].isna()].iterrows():
                rej += 1; errs.append(err_rec(batch_id, None, "Missing required order_detail_id", dict(r)))
            work = work[work["_pk"].notna()].copy()
            work["order_detail_id"] = work["_pk"].str.upper()
            work["_pos"] = range(len(work))
            sort_by = ([wm_col] if wm_col and wm_col in work.columns else []) + ["_pos"]
            work = work.sort_values(by=sort_by, ascending=[False] * len(sort_by), na_position="last")
            for _, r in work[work.duplicated(subset=[KEY_COL], keep="first")].iterrows():
                rej += 1; errs.append(err_rec(batch_id, r[KEY_COL], "Duplicate order_detail_id superseded by latest ingestion", dict(r)))
            work = work.drop_duplicates(subset=[KEY_COL], keep="first")

            insp = inspect(eng)
            with eng.connect() as conn:
                ord_ctx = {str(x[0]): (x[1], x[2]) for x in conn.execute(text("SELECT order_id, currency, tax_amount FROM silver_sales_orders")).fetchall()} if insp.has_table("silver_sales_orders") else {}
                prod_fk = set(conn.execute(text("SELECT product_id FROM silver_product_master")).scalars()) if insp.has_table("silver_product_master") else None

            clean_rows, now_str = [], now_ist()
            for _, r in work.iterrows():
                odid = r["order_detail_id"]
                raw_d = {k: r[k] for k in raw_df.columns if k in r}
                hard, warn = [], []
                oid = (clean_text(r.get("order_id")) or "").upper() or None
                pid = (clean_text(r.get("product_id")) or "").upper() or None
                if not oid or not pid: hard.append("Missing required order_id or product_id")
                ln, e1 = clean_int(r.get("line_number"))
                qty, e2 = clean_int(r.get("quantity"))
                up, e3 = clean_num(r.get("unit_price"))
                dp, e4 = clean_num(r.get("discount_pct"))
                tp, e5 = clean_num(r.get("tax_pct"))
                lt, e6 = clean_num(r.get("line_total"))
                if any([e1, e2, e3, e4, e5, e6]) or ln is None or qty is None or up is None or lt is None:
                    hard.append("Invalid or missing numeric field")
                else:
                    if qty <= 0: hard.append(f"Invalid quantity <= 0 ({qty})")
                    if up < 0 or lt < 0: hard.append("Negative unit_price or line_total")
                    if dp is not None and not (0.0 <= dp <= 100.0): hard.append(f"discount_pct out of range ({dp})")
                if hard:
                    rej += 1; errs.append(err_rec(batch_id, odid, "; ".join(hard), raw_d)); continue

                net = qty * up * (1.0 - (dp or 0.0) / 100.0)
                if tp is not None:
                    exp_lt = round(net * (1.0 + tp / 100.0), 2)
                    if abs(lt - exp_lt) > 0.05: warn.append(f"line_total ({lt}) != expected ({exp_lt})")
                else:
                    c0, c18 = round(net, 2), round(net * 1.18, 2)
                    p_curr, p_tax = ord_ctx.get(oid, (None, None))
                    if abs(lt - c0) <= 0.05:
                        warn.append("tax_pct blank on INR taxed order; line_total matches 0% tax" if (p_curr == "INR" and (p_tax or 0) > 0) else "tax_pct blank (line_total matches 0% tax)")
                    elif abs(lt - c18) <= 0.05:
                        warn.append("tax_pct blank (line_total matches 18% tax)")
                    else:
                        warn.append(f"tax_pct blank and line_total ({lt}) mismatches 0% ({c0}) or 18% ({c18})")

                if ord_ctx and oid not in ord_ctx: warn.append(f"FK order_id missing: {oid}")
                if prod_fk is not None and pid not in prod_fk: warn.append(f"FK product_id missing: {pid}")

                pl = clean_text(r.get("delivery_plant"))
                ls = clean_text(r.get("line_status"))
                rec = {
                    "order_detail_id": odid, "order_id": oid, "line_number": ln, "product_id": pid,
                    "quantity": qty, "unit_price": round(up, 2),
                    "discount_pct": round(dp, 2) if dp is not None else None,
                    "tax_pct": round(tp, 2) if tp is not None else None,
                    "line_total": round(lt, 2),
                    "delivery_plant": PLANT_MAP.get(pl.lower(), pl) if pl else None,
                    "line_status": ls.capitalize() if ls else None,
                    "tax_pct_missing": 1 if tp is None else 0,
                    "dq_status": "WARNING" if warn else "PASS", "dq_reason": "; ".join(warn)[:1000] if warn else None,
                    "batch_id": batch_id, "source_file": clean_text(r.get("_source_file")),
                    "silver_created_at_ist": now_str, "silver_updated_at_ist": now_str,
                }
                rec["silver_hash"] = hashlib.sha256("|".join("" if rec.get(c) is None else str(rec.get(c)) for c in HASH_COLS).encode()).hexdigest()
                clean_rows.append(rec)

            df = pd.DataFrame(clean_rows, columns=list(COL_DTYPES.keys())) if clean_rows else pd.DataFrame(columns=list(COL_DTYPES.keys()))
            if not insp.has_table(SILVER_TABLE):
                df.to_sql(SILVER_TABLE, eng, if_exists="replace", index=False, dtype=COL_DTYPES, chunksize=500); ins = len(df)
            elif not df.empty:
                with eng.connect() as conn:
                    ex = {str(x[0]): x[1] for x in conn.execute(text(f"SELECT {KEY_COL}, silver_hash FROM {SILVER_TABLE}")).fetchall()}
                    wm_row = conn.execute(text("SELECT last_watermark FROM silver_watermark WHERE table_name = :t"), {"t": SILVER_TABLE}).fetchone()
                    has_wm = bool(wm_row and wm_row[0])
                ins_i, upd_i = [], []
                for idx, row in df.iterrows():
                    k = str(row[KEY_COL])
                    if k not in ex: ins_i.append(idx)
                    elif ex[k] != row["silver_hash"]: upd_i.append(idx)
                    elif has_wm:
                        rej += 1
                        raw_rec = {c: py_val(row[c]) for c in df.columns if c not in {"silver_hash", "silver_created_at_ist", "silver_updated_at_ist", "batch_id", "dq_status", "dq_reason"}}
                        errs.append(err_rec(batch_id, k, f"Duplicate {KEY_COL} already exists in Silver", raw_rec))
                    else: skip += 1
                if upd_i:
                    ucols = [c for c in df.columns if c not in {KEY_COL, "silver_created_at_ist"}]
                    usql = text(f"UPDATE {SILVER_TABLE} SET {', '.join(f'{c} = :{c}' for c in ucols)} WHERE {KEY_COL} = :_pk")
                    with eng.begin() as conn:
                        for idx in upd_i:
                            rr = df.loc[idx]; p = {c: py_val(rr[c]) for c in ucols}; p["_pk"] = py_val(rr[KEY_COL]); conn.execute(usql, p)
                    upd = len(upd_i)
                if ins_i:
                    df.loc[ins_i].to_sql(SILVER_TABLE, eng, if_exists="append", index=False, dtype=COL_DTYPES, chunksize=500); ins = len(ins_i)
            rows_loaded = ins + upd
    except Exception as exc:
        status, err_msg = "FAILED", f"{type(exc).__name__}: {exc}"
        errs.append(err_rec(batch_id, "PIPELINE", f"{err_msg}\n{traceback.format_exc()}", {"bronze": BRONZE_TABLE}))

    silver_error_table.log_errors(eng, errs)
    if status != "FAILED" and max_wm:
        with eng.begin() as conn:
            if conn.execute(text("SELECT COUNT(*) FROM silver_watermark WHERE table_name = :t"), {"t": SILVER_TABLE}).scalar():
                conn.execute(text("UPDATE silver_watermark SET last_watermark=:w, last_batch_id=:b, updated_at_ist=:u WHERE table_name=:t"), {"w": max_wm, "b": batch_id, "u": now_ist(), "t": SILVER_TABLE})
            else:
                conn.execute(text("INSERT INTO silver_watermark VALUES (:t, :w, :b, :u)"), {"t": SILVER_TABLE, "w": max_wm, "b": batch_id, "u": now_ist()})
    silver_audit_log.log_audit(eng, batch_id, DOMAIN, BRONZE_TABLE, SILVER_TABLE, rows_read, rows_loaded, ins, upd, skip, rej, status, err_msg, started, time.perf_counter() - t0)
    print(f"[{status:<7}] {SILVER_TABLE:<33} extracted={rows_read:<6} inserted={ins:<6} updated={upd:<5} skipped={skip:<5} rejected->silver_error_table={rej}")
    if status == "SKIPPED":
        print(f"          hint: no new rows in {BRONZE_TABLE} since last watermark -> if you added source data, run the bronze script first, then rerun silver")
    return status

if __name__ == "__main__":
    run()
