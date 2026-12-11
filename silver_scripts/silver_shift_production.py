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
DOMAIN, BRONZE_TABLE, SILVER_TABLE, KEY_COL = "Production", "bronze_shift_production", "silver_shift_production", "shift_log_id"
ROOT = Path(__file__).resolve().parent.parent
NULL_TOKENS = {"", "null", "n/a", "na", "none", "nan", "nil", "-", "--", "tbd"}
ACRONYMS = {"AG", "PVT", "LTD", "LLP", "INC", "CORP", "CO", "CNC", "OEM", "ATC", "MMT", "USA", "UK", "INR", "USD", "EUR", "GST", "ISO", "HMC", "VMC", "CMM", "VDI", "BTP", "HTP", "STP", "SG", "BFW", "LMW", "AMS", "ACE"}
PLANT_MAP = {
    "bengaluru unit 1": "Bengaluru Unit 1", "blr-unit-1": "Bengaluru Unit 1", "blr unit 1": "Bengaluru Unit 1",
    "bengaluru unit 2": "Bengaluru Unit 2", "blr-unit-2": "Bengaluru Unit 2", "blr unit 2": "Bengaluru Unit 2",
    "ichalkaranji unit 3": "Ichalkaranji Unit 3", "ich-unit-3": "Ichalkaranji Unit 3",
    "china jiaxing": "China Jiaxing", "cn-jiaxing": "China Jiaxing", "jiaxing": "China Jiaxing",
}
SHIFT_MAP = {
    "1": "Shift A", "a": "Shift A", "shift a": "Shift A", "shift-1": "Shift A", "shift 1": "Shift A",
    "2": "Shift B", "b": "Shift B", "shift b": "Shift B", "shift-2": "Shift B", "shift 2": "Shift B",
    "3": "Shift C", "c": "Shift C", "shift c": "Shift C", "shift-3": "Shift C", "shift 3": "Shift C", "night": "Shift C",
}
COUNTRY_MAP = {"usa": "USA", "us": "USA", "united states": "USA", "uk": "UK", "united kingdom": "UK",
               "india": "India", "china": "China", "germany": "Germany", "poland": "Poland",
               "italy": "Italy", "spain": "Spain", "czech republic": "Czech Republic",
               "japan": "Japan", "south korea": "South Korea", "turkey": "Turkey", "taiwan": "Taiwan"}
UOM_MAP = {"kg": "KG", "kgs": "KG", "nos": "NOS", "pcs": "NOS", "set": "SET", "sets": "SET", "lot": "LOT"}
CAT_MAP = {"tool_turret": "Tool Turret", "tool turret": "Tool Turret",
           "atc": "Automatic Tool Changer", "automatic tool changer": "Automatic Tool Changer",
           "power chuck cylinder": "Power Chucking Cylinder", "power chucking cylinder": "Power Chucking Cylinder",
           "tool disc & holder": "Tool Disc & Holder", "index table": "Index Table",
           "aftermarket spares": "Aftermarket Spares", "retrofit kit": "Retrofit Kit", "retrofit & spares": "Retrofit & Spares"}
REGION_MAP = {"india - south": "India - South", "india - west": "India - West", "india - north": "India - North",
              "india - east": "India - East", "europe - germany": "Europe - Germany", "europe-germany": "Europe - Germany",
              "de": "Europe - Germany", "europe - rest": "Europe - Rest", "europe-rest": "Europe - Rest",
              "china": "China", "north america": "North America", "rest of asia": "Rest of Asia"}
HASH_COLS = ['shift_log_id', 'shift_date', 'plant_name', 'shift_code', 'supervisor', 'operators_scheduled', 'operators_present', 'overtime_hours', 'prod_order_ids', 'prod_order_count', 'total_planned_units', 'total_produced_units', 'total_scrap_units', 'safety_incidents', 'near_misses', 'quality_holds', 'handover_notes']
COL_DTYPES = {
    "shift_log_id": String(64), "shift_date": Date(), "plant_name": String(128), "shift_code": String(16),
    "supervisor": String(128), "operators_scheduled": Integer(), "operators_present": Integer(),
    "overtime_hours": Float(), "prod_order_ids": String(2000), "prod_order_count": Integer(),
    "total_planned_units": Integer(), "total_produced_units": Integer(), "total_scrap_units": Integer(),
    "safety_incidents": Integer(), "near_misses": Integer(), "quality_holds": Integer(), "handover_notes": String(1000),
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
    if not s: return None
    return " ".join(t.upper() if t.strip(".,()").upper() in ACRONYMS else (t if t in {"&", "-", "/"} else t.capitalize()) for t in s.split(" "))

def clean_num(v):
    s = clean_text(v)
    if s is None: return None, False
    try: return float(s.replace("₹", "").replace("$", "").replace("€", "").replace(",", "").replace("%", "").strip()), False
    except ValueError: return None, True

def clean_int(v):
    n, err = clean_num(v)
    if err or n is None: return None, err
    return (int(round(n)), False) if abs(n - round(n)) <= 1e-6 else (None, True)

def clean_flag(v):
    s = clean_text(v)
    if s is None: return None, False
    low = s.lower()
    if low in {"yes", "y", "1", "1.0", "true", "t", "active"}: return 1, False
    if low in {"no", "n", "0", "0.0", "false", "f", "inactive"}: return 0, False
    return None, True

def normalize_pct(v):
    s = clean_text(v)
    if s is None: return None, False
    has_pct = s.endswith("%")
    num, err = clean_num(s)
    if err or num is None: return None, True
    if not has_pct and 0.0 < num <= 1.0: num *= 100.0
    return round(num, 2), False

def clean_email(v):
    s = clean_text(v)
    if not s: return None, True
    s = re.sub(r"^mailto:", "", s, flags=re.I).strip(" <>;,.").lower()
    valid = bool(re.match(r"^[^@\s]+@[^@\s]+\.[^@\s]+$", s))
    return s, valid

def clean_phone(v):
    s = clean_text(v)
    if not s: return None
    lead_plus = "+" if s.startswith("+") else ""
    digits = re.sub(r"[^0-9]", "", s)
    return f"{lead_plus}{digits}" if digits else None

def parse_date(v, file_group="production", as_dt=False):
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
        if file_group in {"master", "production"}:
            dt = mdy or dmy
        else:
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

def merge_silver(eng, df, col_dtypes=COL_DTYPES, silver_table=SILVER_TABLE, key_col=KEY_COL, batch_id=None, errs_out=None):
    insp = inspect(eng)
    ins = upd = skip = dup_rej = 0
    if not insp.has_table(silver_table):
        df.to_sql(silver_table, eng, if_exists="replace", index=False, dtype=col_dtypes, chunksize=500)
        return len(df), 0, 0, 0
    if df.empty: return 0, 0, 0, 0
    with eng.connect() as conn:
        ex = {str(x[0]): x[1] for x in conn.execute(text(f"SELECT {key_col}, silver_hash FROM {silver_table}")).fetchall()}
        wm_row = conn.execute(text("SELECT last_watermark FROM silver_watermark WHERE table_name = :t"), {"t": silver_table}).fetchone()
        has_wm = bool(wm_row and wm_row[0])
    ins_i, upd_i = [], []
    for idx, row in df.iterrows():
        k = str(row[key_col])
        if k not in ex: ins_i.append(idx)
        elif ex[k] != row["silver_hash"]: upd_i.append(idx)
        elif has_wm and errs_out is not None and batch_id is not None:
            dup_rej += 1
            raw_rec = {c: py_val(row[c]) for c in df.columns if c not in {"silver_hash", "silver_created_at_ist", "silver_updated_at_ist", "batch_id", "dq_status", "dq_reason"}}
            errs_out.append(silver_error_table.build_error_row(batch_id, silver_table, k, f"Duplicate {key_col} already exists in Silver", raw_rec))
        else: skip += 1
    if upd_i:
        ucols = [c for c in df.columns if c not in {key_col, "silver_created_at_ist"}]
        usql = text(f"UPDATE {silver_table} SET {', '.join(f'{c} = :{c}' for c in ucols)} WHERE {key_col} = :_pk")
        with eng.begin() as conn:
            for idx in upd_i:
                rr = df.loc[idx]; p = {c: py_val(rr[c]) for c in ucols}; p["_pk"] = py_val(rr[key_col]); conn.execute(usql, p)
        upd = len(upd_i)
    if ins_i:
        df.loc[ins_i].to_sql(silver_table, eng, if_exists="append", index=False, dtype=col_dtypes, chunksize=500)
        ins = len(ins_i)
    return ins, upd, skip, dup_rej

def load_fk(eng, tbl, col):
    if not inspect(eng).has_table(tbl): return None
    with eng.connect() as conn:
        return {str(v).strip().upper() for v in conn.execute(text(f"SELECT {col} FROM {tbl}")).scalars() if v is not None}

def row_hash(rec, cols=HASH_COLS):
    return hashlib.sha256("|".join("" if rec.get(c) is None else str(rec.get(c)) for c in cols).encode()).hexdigest()

import json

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
            work["_pk"] = [clean_text(v) for v in work.get("shift_log_id", [])]
            for _, r in work[work["_pk"].isna()].iterrows():
                rej += 1; errs.append(err_rec(batch_id, None, "Missing required shift_log_id", dict(r)))
            work = work[work["_pk"].notna()].copy()
            work["shift_log_id"] = work["_pk"].str.upper()
            work["_pos"] = range(len(work))
            sort_by = ([wm_col] if wm_col and wm_col in work.columns else []) + ["_pos"]
            work = work.sort_values(by=sort_by, ascending=[False] * len(sort_by), na_position="last")
            for _, r in work[work.duplicated(subset=[KEY_COL], keep="first")].iterrows():
                rej += 1; errs.append(err_rec(batch_id, r[KEY_COL], "Duplicate shift_log_id superseded by latest record", dict(r)))
            work = work.drop_duplicates(subset=[KEY_COL], keep="first")

            clean_rows, now_str = [], now_ist()
            for _, r in work.iterrows():
                slid = r["shift_log_id"]
                raw_d = {k: r[k] for k in raw_df.columns if k in r}
                hard, warn = [], []
                sdt, _, de = parse_date(r.get("shift_date"))
                osch, e1 = clean_int(r.get("manpower__operators_scheduled"))
                opre, e2 = clean_int(r.get("manpower__operators_present"))
                ovt, e3 = clean_num(r.get("manpower__overtime_hours"))
                tpu, e4 = clean_int(r.get("production_summary__total_planned_units"))
                tpru, e5 = clean_int(r.get("production_summary__total_produced_units"))
                tsu, e6 = clean_int(r.get("production_summary__total_scrap_units"))
                si, e7 = clean_int(r.get("safety_and_quality__safety_incidents"))
                nm, e8 = clean_int(r.get("safety_and_quality__near_misses"))
                qh, e9 = clean_int(r.get("safety_and_quality__quality_holds"))
                if de or any([e1, e2, e3, e4, e5, e6, e7, e8, e9]): hard.append("Invalid shift_date or numeric field")
                elif any(x is not None and x < 0 for x in [osch, opre, ovt, tpu, tpru, tsu, si, nm, qh]): hard.append("Negative manpower/output/safety count")
                if hard:
                    rej += 1; errs.append(err_rec(batch_id, slid, "; ".join(hard), raw_d)); continue

                raw_po_list = clean_text(r.get("production_summary__prod_order_ids"))
                po_ids = []
                if raw_po_list:
                    try:
                        parsed = json.loads(raw_po_list)
                        if isinstance(parsed, list):
                            po_ids = sorted({str(x).strip().upper() for x in parsed if str(x).strip()})
                    except Exception:
                        warn.append("Unparseable prod_order_ids JSON array")
                if osch is not None and opre is not None and opre > osch:
                    warn.append(f"operators_present ({opre}) > operators_scheduled ({osch})")

                pl, sh = clean_text(r.get("plant_name")), clean_text(r.get("shift_code"))
                pl_clean = PLANT_MAP.get(pl.lower(), pl) if pl else None
                sh_clean = SHIFT_MAP.get(sh.lower(), sh) if sh else None

                rec = {
                    "shift_log_id": slid, "shift_date": sdt, "plant_name": pl_clean, "shift_code": sh_clean,
                    "supervisor": clean_name(r.get("supervisor")),
                    "operators_scheduled": osch, "operators_present": opre, "overtime_hours": ovt,
                    "prod_order_ids": json.dumps(po_ids) if po_ids else None, "prod_order_count": len(po_ids),
                    "total_planned_units": tpu, "total_produced_units": tpru, "total_scrap_units": tsu,
                    "safety_incidents": si, "near_misses": nm, "quality_holds": qh,
                    "handover_notes": clean_text(r.get("safety_and_quality__handover_notes")),
                    "dq_status": "WARNING" if warn else "PASS", "dq_reason": "; ".join(warn)[:1000] if warn else None,
                    "batch_id": batch_id, "source_file": clean_text(r.get("_source_file")),
                    "silver_created_at_ist": now_str, "silver_updated_at_ist": now_str,
                }
                rec["silver_hash"] = row_hash(rec)
                clean_rows.append(rec)

            df = pd.DataFrame(clean_rows, columns=list(COL_DTYPES.keys())) if clean_rows else pd.DataFrame(columns=list(COL_DTYPES.keys()))
            ins, upd, skip, dup_rej = merge_silver(eng, df, batch_id=batch_id, errs_out=errs)
            rej += dup_rej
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
