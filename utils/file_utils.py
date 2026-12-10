"""File discovery, reading (csv / xlsx / json), naming and raw -> processed moves."""
import csv
import hashlib
import json
import re
import shutil
from datetime import date, datetime
from pathlib import Path

import openpyxl

from utils.env import get_int
from utils.logger import get_logger

log = get_logger(__name__)

BRONZE_PREFIX = "bronze_"
SUPPORTED_EXTENSIONS = {".csv", ".xlsx", ".json"}


# ---------------------------------------------------------------- discovery
def discover_files(raw_dir):
    """Every supported file under raw_dir, including files in newly added sub-folders."""
    raw_dir = Path(raw_dir)
    if not raw_dir.exists():
        return []
    return sorted(
        p for p in raw_dir.rglob("*")
        if p.is_file()
        and p.suffix.lower() in SUPPORTED_EXTENSIONS
        and not p.name.startswith(("~$", "."))
    )


def sha256_file(path):
    digest = hashlib.sha256()
    with open(path, "rb") as fh:
        for block in iter(lambda: fh.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def move_to_processed(path, raw_dir, processed_dir, batch_id):
    """Move a loaded file to processed/, keeping its sub-folder (e.g. Finance/)."""
    path, raw_dir, processed_dir = Path(path), Path(raw_dir), Path(processed_dir)
    target = processed_dir / path.relative_to(raw_dir)
    target.parent.mkdir(parents=True, exist_ok=True)
    if target.exists():  # same name loaded before -> keep both
        target = target.with_name(f"{target.stem}_{batch_id}{target.suffix}")
    shutil.move(str(path), str(target))
    log.info("Moved %s -> %s", path.name, target)
    return target


# ------------------------------------------------------------------- naming
def sanitize_identifier(name, max_len=None):
    """'trade_instrument.payment_method' -> 'TRADE_INSTRUMENT_PAYMENT_METHOD'."""
    max_len = max_len or get_int("DB_MAX_IDENTIFIER_LENGTH", 128)
    cleaned = re.sub(r"[^0-9A-Za-z_]+", "_", str(name).strip())
    cleaned = re.sub(r"_+", "_", cleaned).strip("_").upper() or "COLUMN"
    if not cleaned[0].isalpha():
        cleaned = "C_" + cleaned
    return cleaned[:max_len]


def unique_columns(headers, reserved=()):
    """Sanitise headers and make them unique (also against reserved metadata names)."""
    max_len = get_int("DB_MAX_IDENTIFIER_LENGTH", 128)
    used = {r.upper() for r in reserved}
    result = []
    for header in headers:
        base = sanitize_identifier(header, max_len)
        name, n = base, 1
        while name in used:
            suffix = f"_{n}"
            name = base[:max_len - len(suffix)] + suffix
            n += 1
        used.add(name)
        result.append(name)
    return result


def derive_table_name(source_file, sheet=None, primary_sheet=True):
    """bronze_<file name>; extra Excel sheets become bronze_<file name>_<sheet>."""
    stem = sanitize_identifier(Path(source_file).stem).lower()
    name = f"{BRONZE_PREFIX}{stem}"
    if sheet and not primary_sheet:
        name += "_" + sanitize_identifier(sheet).lower()
    return name


# ------------------------------------------------------------------ reading
class ReadResult:
    def __init__(self, headers, rows, bad_rows=None, row_numbers=None):
        self.headers = headers      # list[str]
        self.rows = rows            # list[list[str | None]]
        self.bad_rows = bad_rows or []  # [(row_number, message, raw_data)]
        self.row_numbers = row_numbers or []  # source row number of each entry in rows


def _to_text(value):
    """Everything lands in bronze as text, exactly as it appears in the source."""
    if value is None:
        return None
    if isinstance(value, str):
        return value if value != "" else None
    if isinstance(value, (list, dict)):
        return json.dumps(value, ensure_ascii=False)
    if isinstance(value, datetime):
        return value.isoformat(sep=" ")
    if isinstance(value, date):
        return value.isoformat()
    return str(value)


def get_sheet_names(path):
    if Path(path).suffix.lower() != ".xlsx":
        return [None]
    wb = openpyxl.load_workbook(path, read_only=True, data_only=True)
    try:
        return list(wb.sheetnames)
    finally:
        wb.close()


def read_file(path, sheet=None):
    ext = Path(path).suffix.lower()
    if ext == ".csv":
        return _read_csv(path)
    if ext == ".xlsx":
        return _read_xlsx(path, sheet)
    if ext == ".json":
        return _read_json(path)
    raise ValueError(f"Unsupported file type: {ext}")


def _read_csv(path):
    for encoding in ("utf-8-sig", "cp1252"):
        try:
            with open(path, newline="", encoding=encoding) as fh:
                records = list(csv.reader(fh))
            break
        except UnicodeDecodeError:
            continue
    else:
        raise UnicodeDecodeError("csv", b"", 0, 1, f"Cannot decode {path}")
    if not records:
        return ReadResult([], [])
    headers = [h.strip() for h in records[0]]
    return _shape(headers, records[1:], first_row_number=2)


def _read_xlsx(path, sheet):
    wb = openpyxl.load_workbook(path, read_only=True, data_only=True)
    try:
        ws = wb[sheet] if sheet else wb.worksheets[0]
        records = list(ws.iter_rows(values_only=True))
    finally:
        wb.close()
    if not records:
        return ReadResult([], [])
    headers = ["" if h is None else str(h).strip() for h in records[0]]
    return _shape(headers, records[1:], first_row_number=2)


def _flatten(obj, parent="", sep="_"):
    out = {}
    for key, value in obj.items():
        full = f"{parent}{sep}{key}" if parent else str(key)
        if isinstance(value, dict):
            out.update(_flatten(value, full, sep))
        else:
            out[full] = value
    return out


def _read_json(path):
    with open(path, encoding="utf-8-sig") as fh:
        data = json.load(fh)
    if isinstance(data, dict):  # {"records": [...]} style wrapper
        lists = [v for v in data.values() if isinstance(v, list)]
        data = lists[0] if len(lists) == 1 else [data]
    flat = [_flatten(r) for r in data if isinstance(r, dict)]
    headers = []
    for record in flat:
        for key in record:
            if key not in headers:
                headers.append(key)
    rows = [[rec.get(h) for h in headers] for rec in flat]
    return _shape(headers, rows, first_row_number=1)


def _shape(headers, records, first_row_number):
    """Drop blank-header columns / empty rows, pad short rows, flag over-long rows."""
    keep = [i for i, h in enumerate(headers) if h != ""]
    width = max(keep, default=-1) + 1
    headers = [headers[i] for i in keep]
    rows, row_numbers, bad = [], [], []
    for offset, record in enumerate(records):
        record = list(record)
        number = first_row_number + offset
        if all(_to_text(v) is None for v in record):
            continue
        if any(_to_text(v) is not None for v in record[width:]):
            bad.append((number, "Row has more values than the header has columns",
                        json.dumps([_to_text(v) for v in record], ensure_ascii=False)))
            continue
        record += [None] * (width - len(record))
        rows.append([_to_text(record[i]) for i in keep])
        row_numbers.append(number)
    return ReadResult(headers, rows, bad, row_numbers)


_PROCESSED_SUFFIX = re.compile(
    r"_20[0-9]{6}(?:_[0-9]{6}_[0-9]{6})?(?:_BATCH_20[0-9]{6}_[0-9]{6}_[0-9a-f]{8}(?:_[0-9]+)?)?$",
    re.IGNORECASE,
)


def original_source_stem(stem):
    return _PROCESSED_SUFFIX.sub("", stem)
