import hashlib, math, os, re, sys, time, traceback, uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import quote_plus
import pandas as pd
from dotenv import load_dotenv
from sqlalchemy import Date, DateTime, Float, Integer, String, create_engine, inspect, text

sys.path.insert(0, str(Path(__file__).resolve().parent))
import silver_audit_log
import silver_error_table

IST = timezone(timedelta(hours=5, minutes=30))
DOMAIN, BRONZE_TABLE, SILVER_TABLE, KEY_COL = "Sales", "bronze_sales_orders", "silver_sales_orders", "order_id"
ROOT = Path(__file__).resolve().parent.parent
NULL_TOKENS = {"", "null", "n/a", "na", "none", "nan", "nil", "-", "--", "tbd"}
ACRONYMS = {"AG", "PVT", "LTD", "LLP", "INC", "CORP", "CO", "CNC", "OEM", "ATC", "MMT", "USA", "UK", "INR", "USD", "EUR"}
STATUS_MAP = {"shipped": "Dispatched", "dispatched": "Dispatched", "delivered": "Delivered",
              "in production": "In Production", "confirmed": "Confirmed", "quality check": "Quality Check",
              "cancelled": "Cancelled", "canceled": "Cancelled"}
HASH_COLS = ["order_id", "po_number", "order_date", "customer_id", "quotation_id", "dealer_id",
             "sales_channel", "order_type", "currency", "order_subtotal", "tax_amount",
             "freight_charges", "total_order_amount", "expected_delivery_date",
             "actual_dispatch_date", "order_status", "payment_status", "sales_rep", "updated_at"]
COL_DTYPES = {
    "order_id": String(64), "po_number": String(64), "order_date": Date(), "customer_id": String(64),
    "quotation_id": String(64), "dealer_id": String(64), "sales_channel": String(64), "order_type": String(64),
    "currency": String(16), "order_subtotal": Float(), "tax_amount": Float(), "freight_charges": Float(),
    "total_order_amount": Float(), "expected_delivery_date": Date(), "actual_dispatch_date": Date(),
    "order_status": String(32), "payment_status": String(32), "sales_rep": String(128), "updated_at": DateTime(),
    "date_ambiguous": Integer(), "dq_status": String(16), "dq_reason": String(1000),
    "batch_id": String(64), "source_file": String(255), "silver_hash": String(64),
    "silver_created_at_ist": String(40), "silver_updated_at_ist": String(40),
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
    if not s: return None
    return " ".join(t.upper() if t.strip(".,").upper() in ACRONYMS else (t if t in {"&", "-", "/"} else t.capitalize()) for t in s.split(" "))

def clean_num(v):
    s = clean_text(v)
    if s is None: return None, False
    try: return float(s.replace("₹", "").replace("$", "").replace("€", "").replace(",", "").replace("%", "").strip()), False
    except ValueError: return None, True

def parse_sales_date(v, as_dt=False):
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
    return (dt if as_dt else dt.date()), ambig, False

def err_rec(batch_id, rec_id, reason, raw):
    return silver_error_table.build_error_row(batch_id, SILVER_TABLE, rec_id, reason, raw)

def py_val(v):
    if v is None: return None
    try:
        if pd.isna(v): return None
    except TypeError: pass
    if isinstance(v, pd.Timestamp): return v.to_pydatetime()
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
            work["_upd_sort"] = [parse_sales_date(v, as_dt=True)[0] for v in work.get("updated_at", [])]
            work["_pk"] = [clean_text(v) for v in work.get("order_id", [])]
            for _, r in work[work["_pk"].isna()].iterrows():
                rej += 1; errs.append(err_rec(batch_id, None, "Missing required order_id", dict(r)))
            work = work[work["_pk"].notna()].copy()
            work["order_id"] = work["_pk"].str.upper()
            work["_pos"] = range(len(work))
            sort_by = ["_upd_sort"] + ([wm_col] if wm_col and wm_col in work.columns else []) + ["_pos"]
            work = work.sort_values(by=sort_by, ascending=[False] * len(sort_by), na_position="last")
            dups = work[work.duplicated(subset=[KEY_COL], keep="first")]
            for _, r in dups.iterrows():
                rej += 1; errs.append(err_rec(batch_id, r[KEY_COL], "Duplicate order_id superseded by latest updated_at", dict(r)))
            work = work.drop_duplicates(subset=[KEY_COL], keep="first")

            insp = inspect(eng)
            with eng.connect() as conn:
                cust_fk = set(conn.execute(text("SELECT customer_id FROM silver_customer_master")).scalars()) if insp.has_table("silver_customer_master") else None
                dlr_fk = set(conn.execute(text("SELECT dealer_id FROM silver_dealer_master")).scalars()) if insp.has_table("silver_dealer_master") else None

            clean_rows, now_str = [], now_ist()
            for _, r in work.iterrows():
                oid = r["order_id"]
                raw_d = {k: r[k] for k in raw_df.columns if k in r}
                hard, warn = [], []
                cid = (clean_text(r.get("customer_id")) or "").upper() or None
                if not cid: hard.append("Missing required customer_id")
                odt, a1, e1 = parse_sales_date(r.get("order_date"))
                edt, a2, e2 = parse_sales_date(r.get("expected_delivery_date"))
                ddt, a3, e3 = parse_sales_date(r.get("actual_dispatch_date"))
                udt, a4, e4 = parse_sales_date(r.get("updated_at"), as_dt=True)
                if e1 or odt is None: hard.append(f"Invalid order_date: {r.get('order_date')!r}")
                if e2 or e3 or e4: hard.append("Invalid delivery/dispatch/updated date")
                sub, ne1 = clean_num(r.get("order_subtotal"))
                tax, ne2 = clean_num(r.get("tax_amount"))
                frt, ne3 = clean_num(r.get("freight_charges"))
                tot, ne4 = clean_num(r.get("total_order_amount"))
                if any([ne1, ne2, ne3, ne4]) or sub is None or tot is None: hard.append("Invalid numeric amount")
                elif any(x is not None and x < 0 for x in [sub, tax, frt, tot]): hard.append("Negative order amount")
                if hard:
                    rej += 1; errs.append(err_rec(batch_id, oid, "; ".join(hard), raw_d)); continue

                if ddt and odt and ddt < odt: warn.append(f"actual_dispatch_date ({ddt}) < order_date ({odt})")
                if edt and odt and edt < odt: warn.append(f"expected_delivery_date ({edt}) < order_date ({odt})")
                calc = round((sub or 0) + (tax or 0) + (frt or 0), 2)
                if abs(tot - calc) > 0.05: warn.append(f"total_order_amount ({tot}) != subtotal+tax+freight ({calc})")
                dlr = (clean_text(r.get("dealer_id")) or "").upper() or None
                if cust_fk is not None and cid not in cust_fk: warn.append(f"FK customer_id missing: {cid}")
                if dlr_fk is not None and dlr and dlr not in dlr_fk: warn.append(f"FK dealer_id missing: {dlr}")

                st_raw = clean_text(r.get("order_status"))
                rec = {
                    "order_id": oid, "po_number": (clean_text(r.get("po_number")) or "").upper() or None,
                    "order_date": odt, "customer_id": cid, "quotation_id": (clean_text(r.get("quotation_id")) or "").upper() or None,
                    "dealer_id": dlr, "sales_channel": clean_text(r.get("sales_channel")), "order_type": clean_text(r.get("order_type")),
                    "currency": (clean_text(r.get("currency")) or "").upper() or None,
                    "order_subtotal": round(sub, 2), "tax_amount": round(tax, 2) if tax is not None else None,
                    "freight_charges": round(frt, 2) if frt is not None else None, "total_order_amount": round(tot, 2),
                    "expected_delivery_date": edt, "actual_dispatch_date": ddt,
                    "order_status": STATUS_MAP.get(st_raw.lower(), clean_name(st_raw)) if st_raw else None,
                    "payment_status": clean_name(r.get("payment_status")), "sales_rep": clean_name(r.get("sales_rep")),
                    "updated_at": udt, "date_ambiguous": 1 if any([a1, a2, a3, a4]) else 0,
                    "dq_status": "WARNING" if warn else "PASS", "dq_reason": "; ".join(warn)[:1000] if warn else None,
                    "batch_id": batch_id, "source_file": clean_text(r.get("_source_file")),
                    "silver_created_at_ist": now_str, "silver_updated_at_ist": now_str,
                }
                rec["silver_hash"] = hashlib.sha256("|".join("" if rec.get(c) is None else str(rec.get(c)) for c in HASH_COLS).encode()).hexdigest()
                clean_rows.append(rec)

            df = pd.DataFrame(clean_rows, columns=list(COL_DTYPES.keys())) if clean_rows else pd.DataFrame(columns=list(COL_DTYPES.keys()))
            if not insp.has_table(SILVER_TABLE):
                df.to_sql(SILVER_TABLE, eng, if_exists="replace", index=False, dtype=COL_DTYPES, chunksize=500)
                ins = len(df)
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
                    df.loc[ins_i].to_sql(SILVER_TABLE, eng, if_exists="append", index=False, dtype=COL_DTYPES, chunksize=500)
                    ins = len(ins_i)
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
