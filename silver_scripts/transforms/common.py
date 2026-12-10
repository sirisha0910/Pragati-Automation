"""Strict, deterministic Silver conversions and canonical hashes."""
import hashlib
import json
import re
import unicodedata

from silver_scripts.schema import PLANT_COLUMNS
from datetime import date, datetime, time, timezone
from decimal import Decimal, InvalidOperation


_ISO_DATE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_MONTH = re.compile(r"^(\d{4})-(\d{2})$")
_NUMERIC = re.compile(r"^[+-]?(?:\d+|\d{1,3}(?:,\d{3})+)(?:\.\d+)?$")
_PLACEHOLDERS = {"NULL", "N/A", "NA", "-", "–", "—"}


def _alias_key(value):
    normalized = unicodedata.normalize("NFKC", str(value)).casefold().strip()
    return re.sub(r"[^\w]+", " ", normalized, flags=re.UNICODE).strip()


def normalize_plant(value, approved_mappings):
    """Map only explicitly approved aliases to one of the four reporting plants."""
    aliases = {}
    for canonical, definition in approved_mappings.get("plant_aliases", {}).items():
        for alias in [canonical, definition["code"], *definition["aliases"]]:
            key = _alias_key(alias)
            previous = aliases.get(key)
            if previous is not None and previous != canonical:
                raise ValueError("Configured plant alias maps to more than one canonical plant")
            aliases[key] = canonical
    canonical = aliases.get(_alias_key(value))
    if canonical is None:
        raise ConversionIssue("PLANT_ALIAS_UNMAPPED", "Plant alias is not in the approved mapping table")
    return canonical



class DataValidationError(ValueError):
    """A row cannot satisfy a mandatory validation."""


class ConversionIssue(DataValidationError):
    def __init__(self, code, message):
        super().__init__(message)
        self.code = code


def _json_value(value):
    if isinstance(value, Decimal):
        normalized = value.normalize() if value else Decimal(0)
        return {"$decimal": format(normalized, "f")}
    if isinstance(value, datetime):
        return {"$datetime": value.isoformat()}
    if isinstance(value, date):
        return {"$date": value.isoformat()}
    if isinstance(value, bytes):
        return {"$bytes": value.hex()}
    return value


def canonical_json(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"),
                      default=_json_value, allow_nan=False)


def sha256_json(value):
    return hashlib.sha256(canonical_json(value).encode("utf-8")).hexdigest()


def raw_payload(raw, columns):
    """Hash ordered raw business fields before normalization; preserve explicit nulls."""
    return [{"column": c["source"], "value": raw.get(c["source"])} for c in columns]


def _datetime_from_iso(value):
    candidate = value[:-1] + "+00:00" if value.endswith(("Z", "z")) else value
    try:
        return datetime.fromisoformat(candidate)
    except ValueError:
        return None


def parse_date(value, month_first=False):
    text = str(value).strip()
    if not text:
        raise ConversionIssue("MISSING_VALUE", "Date is blank")
    match = _MONTH.fullmatch(text) if month_first else None
    if match:
        try:
            return date(int(match.group(1)), int(match.group(2)), 1)
        except ValueError as exc:
            raise ConversionIssue("INVALID_DATE", "Expected a valid calendar month") from exc
    year_first = re.fullmatch(r"(\d{4})[/-](\d{1,2})[/-](\d{1,2})", text)
    if year_first:
        year, month, day = map(int, year_first.groups())
        try:
            return date(year, month, day)
        except ValueError as exc:
            raise ConversionIssue("INVALID_DATE", "Invalid calendar date") from exc

    iso = _datetime_from_iso(text)
    if iso:
        if iso.tzinfo is not None:
            raise ConversionIssue("TIMEZONE_UNCONFIRMED", "Timezone-bearing value needs an approved timezone contract")
        return iso.date()
    if _ISO_DATE.fullmatch(text):
        try:
            return date.fromisoformat(text)
        except ValueError as exc:
            raise ConversionIssue("INVALID_DATE", "Invalid ISO calendar date") from exc
    for fmt in ("%d-%b-%Y", "%d-%B-%Y"):
        try:
            return datetime.strptime(text, fmt).date()
        except ValueError:
            pass
    numeric = re.fullmatch(r"(\d{1,2})([/-])(\d{1,2})\2(\d{4})", text)
    if numeric:
        first, separator, second, year = numeric.groups()
        first, second, year = int(first), int(second), int(year)
        # Documented source conventions: slash is DD/MM/YYYY; hyphen is MM-DD-YYYY.
        if separator == "/":
            day, month = first, second
        else:
            month, day = first, second
        try:
            return date(year, month, day)
        except ValueError as exc:
            raise ConversionIssue("INVALID_DATE", "Invalid calendar date") from exc
    raise ConversionIssue("INVALID_DATE_FORMAT", "Date does not match an approved unambiguous format")


def parse_timestamp(value):
    text = str(value).strip()
    if not text:
        raise ConversionIssue("MISSING_VALUE", "Timestamp is blank")
    parsed = _datetime_from_iso(text)
    if parsed is None:
        for fmt in ("%Y/%m/%d %H:%M:%S", "%d/%m/%Y %H:%M:%S",
                    "%m-%d-%Y %H:%M:%S", "%d-%b-%Y %H:%M:%S",
                    "%d-%B-%Y %H:%M:%S"):
            try:
                parsed = datetime.strptime(text, fmt)
                break
            except ValueError:
                continue
        if parsed is None:
            d = parse_date(text)
            return datetime.combine(d, time.min)
    if parsed.tzinfo is not None:
        raise ConversionIssue("TIMEZONE_UNCONFIRMED", "Timezone-bearing value needs an approved timezone contract")
    return parsed


def parse_decimal(value, oracle_type, currency=None):
    text = str(value).strip()
    if not text:
        raise ConversionIssue("MISSING_VALUE", "Numeric value is blank")
    percent_explicit = text.endswith("%")
    if percent_explicit:
        text = text[:-1].strip()
    symbols = {"₹": {"INR"}, "$": {"USD"}, "€": {"EUR"}, "£": {"GBP"}}
    symbols.update({"\u20b9": {"INR"}, "\u20ac": {"EUR"}, "\u00a3": {"GBP"}})
    for symbol, currencies in symbols.items():
        if symbol in text:
            if (currency or "").upper() not in currencies:
                raise ConversionIssue("CURRENCY_SYMBOL_MISMATCH", "Currency symbol does not match the row currency")
            text = text.replace(symbol, "").strip()
    if not _NUMERIC.fullmatch(text):
        raise ConversionIssue("INVALID_NUMBER", "Numeric value has invalid grouping or characters")
    try:
        result = Decimal(text.replace(",", ""))
    except InvalidOperation as exc:
        raise ConversionIssue("INVALID_NUMBER", "Numeric value is not a valid decimal") from exc
    precision_scale = re.search(r"NUMBER\((\d+)(?:,(\d+))?\)", oracle_type.upper())
    if precision_scale:
        precision = int(precision_scale.group(1))
        scale = int(precision_scale.group(2) or 0)
        normalized = result.copy_abs().normalize()
        tup = normalized.as_tuple()
        fractional = max(-tup.exponent, 0)
        integer = max(len(tup.digits) + tup.exponent, 0)
        if fractional > scale or integer > precision - scale:
            raise ConversionIssue("NUMERIC_PRECISION_OVERFLOW", f"Value exceeds {oracle_type}; no rounding is permitted")
    return result, percent_explicit


def parse_boolean(value):
    text = str(value).strip().upper()
    if text in {"1", "TRUE", "YES"}:
        return 1
    if text in {"0", "FALSE", "NO"}:
        return 0
    if text in _PLACEHOLDERS:
        raise ConversionIssue("BOOLEAN_ALIAS_PENDING", "Placeholder/boolean alias requires approved mapping")
    raise ConversionIssue("INVALID_BOOLEAN", "Boolean must be explicitly 0/1, true/false, or yes/no")


def normalize_field(raw_value, column, row):
    """Return typed value and non-blocking normalization warnings, or raise a safe issue."""
    approved = row.get("_approved_transformations", {})
    table_target = column.get("table_target", "")
    configured_fills = approved.get("null_fill_values", {}).get(table_target, {})
    fill_value = column.get("null_fill_value", configured_fills.get(column.get("target")))
    if raw_value is None:
        return (fill_value, [{"code": "APPROVED_NULL_FILL", "column": column["target"]}]) if fill_value else (None, [])
    if not isinstance(raw_value, str):
        raw_value = str(raw_value)
    value = raw_value.strip()
    if not value:
        return (fill_value, [{"code": "APPROVED_NULL_FILL", "column": column["target"]}]) if fill_value else (None, [])
    if any(ord(ch) < 32 for ch in value):
        raise ConversionIssue("CONTROL_CHARACTER", "Field contains control characters")
    varchar = re.search(r"VARCHAR2\((\d+)\s+CHAR\)", column["oracle_type"].upper())
    if varchar and len(value) > int(varchar.group(1)):
        raise ConversionIssue("STRING_LENGTH_OVERFLOW", f"Value exceeds {varchar.group(1)} characters; no truncation is permitted")

    kind = column["kind"]
    transform = column.get("transform", "")
    warnings = []
    if fill_value and value.upper() in _PLACEHOLDERS:
        return fill_value, [{"code": "APPROVED_PLACEHOLDER_FILL", "column": column["target"]}]
    if column.get("placeholder_policy") == "CONDITIONAL_OWNER_APPROVED_PARTY_TYPE" and value.upper() in _PLACEHOLDERS:
        return None, [{"code": "PARTY_ID_PLACEHOLDER_NORMALIZED_TO_NULL", "column": column["target"]}]
    if value.upper() in _PLACEHOLDERS and kind != "boolean":
        return None, warnings
    if kind == "date":
        result = parse_date(value, month_first=column.get("month_to_first_day", column["source"] == "MONTH"))
        return datetime.combine(result, time.min), warnings
    if kind == "timestamp":
        return parse_timestamp(value), warnings
    currency_aliases = approved.get("currency_aliases", {})
    currency_fields = {"CURRENCY", "CURRENCY_ORIGIN", "FINANCIALS_CURRENCY", "REMITTANCE_CURRENCY"}
    if column["target"] in currency_fields:
        normalized = currency_aliases.get(value.upper(), value.upper())
        if not re.fullmatch(r"[A-Z]{3}", normalized):
            raise ConversionIssue("INVALID_CURRENCY", "Expected a three-letter ISO currency code")
        return normalized, warnings
    if kind == "decimal":
        raw_currency = next((str(row[k]).strip().upper() for k in sorted(currency_fields) if row.get(k)), None)
        currency = "INR" if column["target"].endswith("_INR") else currency_aliases.get(raw_currency, raw_currency)
        result, percent_explicit = parse_decimal(value, column["oracle_type"], currency)
        if percent_explicit and "_PCT" not in column["target"]:
            raise ConversionIssue("UNEXPECTED_PERCENT_SYMBOL", "Percent sign is only accepted for a percentage field")
        fraction_fields = approved.get("percentage_fraction_fields", {})
        fraction_key = f"{column.get('table_target', '')}.{column['target']}"
        fraction_factor = fraction_fields.get(fraction_key)
        if fraction_factor and not percent_explicit and Decimal(0) < abs(result) <= Decimal(1):
            result *= Decimal(str(fraction_factor))
            warnings.append({"code": "APPROVED_FRACTION_TO_PERCENT_POINTS", "column": column["target"]})
        elif "_PCT" in column["target"] and not percent_explicit and Decimal(0) < abs(result) <= Decimal(1):
            warnings.append({"code": "PERCENT_SCALE_UNCONFIRMED", "column": column["target"]})
        if percent_explicit:
            warnings.append({"code": "PERCENT_SYMBOL_NORMALIZED", "column": column["target"]})
        return result, warnings
    if kind == "boolean":
        if column["target"] == "IS_ACTIVE" and value.casefold() == "expired":
            return 0, [{"code": "EXPIRED_STATUS_MAPPED_TO_INACTIVE", "column": column["target"]}]
        return parse_boolean(value), warnings
    if column["target"] in PLANT_COLUMNS:
        return normalize_plant(value, approved), warnings
    if column["target"] in {"UOM", "ITEM_UOM", "CARGO_UOM"}:
        aliases = approved.get("uom_aliases", {})
        key = re.sub(r"\s+", " ", value.strip()).upper()
        normalized = aliases.get(key, key)
        if normalized != value:
            warnings.append({"code": "APPROVED_UOM_ALIAS", "column": column["target"]})
        return normalized, warnings
    if transform == "identifier_upper" or transform == "controlled_upper_pending_domain":
        normalized = value.upper()
        if normalized != raw_value:
            warnings.append({"code": "CASE_NORMALIZED", "column": column["target"]})
        return normalized, warnings
    if transform == "fiscal_year_pending_calendar":
        # Formatting-only removal of an explicit FY prefix; range semantics stay pending.
        normalized = re.sub(r"^FY\s*", "", value, flags=re.IGNORECASE).strip()
        if normalized != value:
            warnings.append({"code": "FY_PREFIX_REMOVED", "column": column["target"]})
        return normalized, warnings
    if column.get("semantic_kind") == "name" and not any(char.isalpha() for char in value):
        raise ConversionIssue("NONLEXICAL_NAME", "Name contains no letters; verify against an authoritative source")
    if value != raw_value:
        warnings.append({"code": "TRIMMED", "column": column["target"]})
    return value, warnings
