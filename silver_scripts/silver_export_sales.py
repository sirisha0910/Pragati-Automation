import hashlib, math, os, re, sys, time, traceback, uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import quote_plus
import pandas as pd
from dotenv import load_dotenv
from sqlalchemy import Date, Float, Integer, String, create_engine, inspect, text

sys.path.insert(0, str(Path(__file__).resolve().parent))
import silver_audit_log
import silver_error_table

IST = timezone(timedelta(hours=5, minutes=30))
DOMAIN, BRONZE_TABLE, SILVER_TABLE, KEY_COL = "Sales", "bronze_export_sales", "silver_export_sales", "export_id"
ROOT = Path(__file__).resolve().parent.parent
NULL_TOKENS = {"", "null", "n/a", "na", "none", "nan", "nil", "-", "--", "tbd"}
COUNTRY_MAP = {"usa": "USA", "us": "USA", "united states": "USA", "uk": "UK", "united kingdom": "UK",
               "poland": "Poland", "italy": "Italy", "china": "China", "germany": "Germany",
               "czech republic": "Czech Republic", "spain": "Spain", "japan": "Japan"}
HASH_COLS = ["export_id", "order_id", "customer_id", "destination_country", "destination_port", "incoterms",
             "shipping_mode", "customs_clearance_date", "bill_of_lading_no", "export_value_foreign",
             "currency", "fx_rate_to_inr", "export_value_inr", "freight_forwarder",
             "export_incentive_scheme", "compliance_status"]
COL_DTYPES = {
    "export_id": String(64), "order_id": String(64), "customer_id": String(64),
    "destination_country": String(64), "destination_port": String(128), "incoterms": String(16),
    "shipping_mode": String(32), "customs_clearance_date": Date(), "bill_of_lading_no": String(64),
    "export_value_foreign": Float(), "currency": String(16), "fx_rate_to_inr": Float(),
    "export_value_inr": Float(), "freight_forwarder": String(128), "export_incentive_scheme": String(64),
    "compliance_status": String(32), "fx_rate_derived": Integer(), "date_ambiguous": Integer(),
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

def clean_name(v):
    s = clean_text(v)
    return " ".join(w.capitalize() for w in s.split(" ")) if s else None

def clean_num(v):
    s = clean_text(v)
    if s is None: return None, False
    try: return float(s.replace("₹", "").replace("$", "").replace("€", "").replace(",", "").replace("%", "").strip()), False
    except ValueError: return None, True

def parse_sales_date(v):
    s = clean_text(v)
    if s is None: return None, False, False
    def try_f(fmts):
        for f in fmts:
            try: return datetime.strptime(s, f)
            except ValueError: pass
    dt, ambig = None, False
    if re.match(r"^\d{4}[-/]\d{1,2}[-/]\d{1,2}(\s+\d{1,2}:\d{2}(:\d{2})?)?$", s):
        dt = try_f(["%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M", "%Y-%m-%d", "%Y/%m/%d %H:%M:%S", "%Y/%m/%d %H:%M", "%Y/%m/%d"])
    elif re.match(r"^\d{1,2}/\d{1,2}/\d{4}(\s+\d{1,2}:\d{2}(:\d{2})?)?$", s):
        dt = try_f(["%d/%m/%Y %H:%M:%S", "%d/%m/%Y %H:%M", "%d/%m/%Y"])
    elif re.match(r"^\d{1,2}-[A-Za-z]{3}-\d{2,4}(\s+\d{1,2}:\d{2}(:\d{2})?)?$", s):
        dt = try_f(["%d-%b-%Y %H:%M:%S", "%d-%b-%Y %H:%M", "%d-%b-%Y", "%d-%b-%y %H:%M:%S", "%d-%b-%y %H:%M", "%d-%b-%y"])
    elif re.match(r"^\d{1,2}-\d{1,2}-\d{4}(\s+\d{1,2}:\d{2}(:\d{2})?)?$", s):
        dmy = try_f(["%d-%m-%Y %H:%M:%S", "%d-%m-%Y %H:%M", "%d-%m-%Y"])
        mdy = try_f(["%m-%d-%Y %H:%M:%S", "%m-%d-%Y %H:%M", "%m-%d-%Y"])
        if dmy and mdy: dt, ambig = dmy, (dmy.day != dmy.month)
        else: dt = dmy or mdy
    if not dt: return None, False, True
    return dt.date(), ambig, False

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
            work["_pk"] = [clean_text(v) for v in work.get("export_id", [])]
            for _, r in work[work["_pk"].isna()].iterrows():
                rej += 1; errs.append(err_rec(batch_id, None, "Missing required export_id", dict(r)))
            work = work[work["_pk"].notna()].copy()
            work["export_id"] = work["_pk"].str.upper()
            work["_pos"] = range(len(work))
            sort_by = ([wm_col] if wm_col and wm_col in work.columns else []) + ["_pos"]
            work = work.sort_values(by=sort_by, ascending=[False] * len(sort_by), na_position="last")
            for _, r in work[work.duplicated(subset=[KEY_COL], keep="first")].iterrows():
                rej += 1; errs.append(err_rec(batch_id, r[KEY_COL], "Duplicate export_id superseded by latest ingestion", dict(r)))
            work = work.drop_duplicates(subset=[KEY_COL], keep="first")

            insp = inspect(eng)
            with eng.connect() as conn:
                ord_fk = set(conn.execute(text("SELECT order_id FROM silver_sales_orders")).scalars()) if insp.has_table("silver_sales_orders") else None
                cust_fk = set(conn.execute(text("SELECT customer_id FROM silver_customer_master")).scalars()) if insp.has_table("silver_customer_master") else None

            clean_rows, now_str = [], now_ist()
            for _, r in work.iterrows():
                eid = r["export_id"]
                raw_d = {k: r[k] for k in raw_df.columns if k in r}
                hard, warn = [], []
                oid = (clean_text(r.get("order_id")) or "").upper() or None
                cid = (clean_text(r.get("customer_id")) or "").upper() or None
                if not oid or not cid: hard.append("Missing required order_id or customer_id")
                cdt, ambig, d_err = parse_sales_date(r.get("customs_clearance_date"))
                if d_err: hard.append(f"Invalid customs_clearance_date: {r.get('customs_clearance_date')!r}")
                vfor, e1 = clean_num(r.get("export_value_foreign"))
                fx, e2 = clean_num(r.get("fx_rate_to_inr"))
                vinr, e3 = clean_num(r.get("export_value_inr"))
                if any([e1, e2, e3]) or vfor is None or vinr is None: hard.append("Invalid or missing export amount")
                elif vfor <= 0 or vinr <= 0 or (fx is not None and fx <= 0): hard.append("Export amounts/FX rate must be > 0")
                if hard:
                    rej += 1; errs.append(err_rec(batch_id, eid, "; ".join(hard), raw_d)); continue

                fx_derived = 0
                if fx is None:
                    fx, fx_derived = round(vinr / vfor, 4), 1
                comp = clean_name(r.get("compliance_status"))
                bol = (clean_text(r.get("bill_of_lading_no")) or "").upper() or None
                if (comp or "").lower() != "pending customs" and (cdt is None or bol is None):
                    warn.append("Cleared shipment missing customs_clearance_date or bill_of_lading_no")
                if ord_fk is not None and oid not in ord_fk: warn.append(f"FK order_id missing: {oid}")
                if cust_fk is not None and cid not in cust_fk: warn.append(f"FK customer_id missing: {cid}")

                ctry, inco = clean_text(r.get("destination_country")), clean_text(r.get("incoterms"))
                rec = {
                    "export_id": eid, "order_id": oid, "customer_id": cid,
                    "destination_country": COUNTRY_MAP.get(ctry.lower(), clean_name(ctry)) if ctry else None,
                    "destination_port": clean_text(r.get("destination_port")),
                    "incoterms": inco.replace(".", "").upper() if inco else None,
                    "shipping_mode": clean_name(r.get("shipping_mode")),
                    "customs_clearance_date": cdt, "bill_of_lading_no": bol,
                    "export_value_foreign": round(vfor, 2),
                    "currency": (clean_text(r.get("currency")) or "").upper() or None,
                    "fx_rate_to_inr": round(fx, 4), "export_value_inr": round(vinr, 2),
                    "freight_forwarder": clean_text(r.get("freight_forwarder")),
                    "export_incentive_scheme": clean_text(r.get("export_incentive_scheme")),
                    "compliance_status": comp, "fx_rate_derived": fx_derived,
                    "date_ambiguous": 1 if ambig else 0,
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
