"""Field and relationship validation. Unapproved business formulas remain observational."""
import math
from decimal import Decimal

from silver_scripts.transforms.common import ConversionIssue, normalize_field

_KEY_PLACEHOLDERS = {"NULL", "N/A", "NA", "-", "–", "—"}


def normalize_record(raw, table_config, dq_config):
    typed, issues, warnings = {}, [], []
    approved = dq_config.get("approved_transformations", {})
    for column in table_config["columns"]:
        source, target = column["source"], column["target"]
        context = dict(raw)
        context["_approved_transformations"] = approved
        conversion = dict(column)
        conversion["table_target"] = table_config["target_table"]
        try:
            typed[target], field_warnings = normalize_field(raw.get(source), conversion, context)
            warnings.extend(field_warnings)
        except ConversionIssue as exc:
            typed[target] = None
            issues.append({"code": exc.code, "column": target, "message": f"{target} has value {raw.get(source)!r}. Expected valid {column['kind']}: {exc}."})

    name = table_config["target_table"]
    if name == "SILVER_PAYMENTS":
        party_type = str(typed.get("PARTY_TYPE") or "").strip().casefold()
        party_id_missing = typed.get("PARTY_ID") is None or str(typed.get("PARTY_ID")).strip().upper() in _KEY_PLACEHOLDERS
        if party_id_missing and party_type in {"customer", "supplier"}:
            issues.append({"code": "PARTY_ID_REQUIRED_FOR_MASTER_LOOKUP", "column": "PARTY_ID", "message": "Customer/supplier IDs must be resolved through an authoritative master"})

    if name == "SILVER_MATERIAL_RECEIPTS":
        received = typed.get("RECEIVED_QTY")
        accepted = typed.get("ACCEPTED_QTY")
        rejected = typed.get("REJECTED_QTY_IQC")
        reason = typed.get("IQC_REJECTION_REASON")
        if reason is None and rejected == 0:
            typed["IQC_REJECTION_REASON"] = "NO REJECTION"
            warnings.append({"code": "ZERO_REJECTS_NO_REJECTION_REASON", "column": "IQC_REJECTION_REASON"})
        elif reason is None and rejected is not None and rejected > 0:
            issues.append({"code": "IQC_REJECTION_REASON_REQUIRED", "column": "IQC_REJECTION_REASON", "message": f"Rejected quantity is {rejected} and the rejection reason is NULL. Expected a reason for a positive rejected quantity."})
        if rejected is not None and rejected < 0:
            issues.append({"code": "NEGATIVE_IQC_REJECTED_QUANTITY", "column": "REJECTED_QTY_IQC", "message": f"Rejected quantity is {rejected}. Expected a quantity of zero or greater."})
        if any(value is not None and value < 0 for value in (received, accepted)):
            issues.append({"code": "NEGATIVE_RECEIPT_QUANTITY", "column": "RECEIVED_QTY" if received is not None and received < 0 else "ACCEPTED_QTY", "message": "Receipt quantities cannot be negative"})

    if name == "SILVER_PURCHASE_ORDER_DETAILS" and typed.get("TAX_PCT") is None:
        qty, price, discount, line_total = (typed.get(k) for k in ("ORDERED_QTY", "UNIT_PRICE", "DISCOUNT_PCT", "LINE_TOTAL"))
        if all(value is not None for value in (qty, price, discount, line_total)):
            base = qty * price * (Decimal(1) - discount / Decimal(100))
            if base > 0:
                rate_matches = []
                for approved_rate in approved.get("approved_tax_rates_percent", []):
                    rate = Decimal(str(approved_rate))
                    amount = base * (Decimal(1) + rate / Decimal(100))
                    delta = abs(line_total - amount)
                    if delta <= Decimal(approved.get("tax_amount_tolerance", "0.01")):
                        rate_matches.append(rate)
                if len(rate_matches) == 1:
                    typed["TAX_PCT"] = rate_matches[0]
                    warnings.append({"code": "TAX_PCT_DERIVED_FROM_LINE_TOTAL", "column": "TAX_PCT", "rate": str(rate_matches[0])})
                else:
                    issues.append({"code": "TAX_PCT_DERIVATION_AMBIGUOUS_OR_UNMATCHED", "column": "TAX_PCT", "message": "No unique approved rate matches the discounted line base within tolerance"})
            elif qty != 0:
                issues.append({"code": "TAX_PCT_BASE_NOT_POSITIVE", "column": "TAX_PCT", "message": "Tax rate cannot be derived from a non-positive line base"})

    if name == "SILVER_EXPORT_TRANSACTIONS":
        realized_amount = typed.get("REMITTANCE_REALIZED_AMOUNT_FOREIGN")
        realization_date = typed.get("REMITTANCE_REALIZATION_DATE")
        if realized_amount is not None and realized_amount == 0 and realization_date is None:
            typed["REMITTANCE_REALIZATION_STATUS"] = "NOT_REALIZED"
        elif realized_amount is not None and realized_amount > 0 and realization_date is None:
            typed["REMITTANCE_REALIZATION_STATUS"] = "DATE_MISSING"
            issues.append({"code": "REALIZED_AMOUNT_MISSING_REALIZATION_DATE", "column": "REMITTANCE_REALIZATION_DATE", "message": "Positive realized amount has no bank realization date"})
        elif realization_date is not None:
            typed["REMITTANCE_REALIZATION_STATUS"] = "REALIZED"
        else:
            typed["REMITTANCE_REALIZATION_STATUS"] = "UNKNOWN"

    if name == "SILVER_SALES_INVOICES":
        invoice_date, due_date = typed.get("INVOICE_DATE"), typed.get("DUE_DATE")
        if invoice_date is not None and due_date is not None and invoice_date > due_date:
            issues.append({"code": "SALES_INVOICE_DATE_NOT_BEFORE_DUE_DATE", "column": "DUE_DATE", "disposition": "REJECTED", "message": f"Invoice date {invoice_date.date()} is greater than due date {due_date.date()}. Expected invoice date on or before due date."})

    if name == "SILVER_PURCHASE_INVOICES":
        invoice_date, posting_date, due_date = (typed.get(k) for k in ("INVOICE_DATE", "POSTING_DATE", "DUE_DATE"))
        if invoice_date is not None and posting_date is not None and posting_date < invoice_date:
            issues.append({"code": "AP_POSTING_BEFORE_INVOICE", "column": "POSTING_DATE", "disposition": "REJECTED", "message": f"Posting date {posting_date.date()} precedes invoice date {invoice_date.date()}. Expected posting date on or after invoice date."})
        if posting_date is not None and due_date is not None and due_date <= posting_date:
            issues.append({"code": "AP_DUE_NOT_AFTER_POSTING", "column": "DUE_DATE", "disposition": "REJECTED", "message": f"Due date {due_date.date()} is on or before posting date {posting_date.date()}. Expected due date after posting date."})

    if name == "SILVER_SUPPLIER_PERFORMANCE":
        rating = typed.get("COMMERCIAL_METRICS_OVERALL_RATING_100")
        if rating is not None and not Decimal(0) <= rating <= Decimal(100):
            issues.append({"code": "OVERALL_RATING_OUT_OF_RANGE", "column": "COMMERCIAL_METRICS_OVERALL_RATING_100", "disposition": "REJECTED", "message": f"Supplier overall rating is {rating}. Expected range: 0 to 100."})

    if name == "SILVER_SUPPLIER_INVOICES":
        invoice_date, due_date = typed.get("INVOICE_DATE"), typed.get("DUE_DATE")
        if invoice_date is not None and due_date is not None and invoice_date > due_date:
            issues.append({"code": "SUPPLIER_INVOICE_DATE_AFTER_DUE_DATE", "column": "DUE_DATE",
                           "disposition": "REJECTED",
                           "message": f"Invoice date {invoice_date.date()} is greater than due date {due_date.date()}. Expected invoice date on or before due date."})

    if name == "SILVER_PLANT_FINANCIAL_SUMMARY_FX_RATES_MONTHLY":
        for field in ("AVG_FX_RATE_TO_INR", "CLOSING_FX_RATE_TO_INR"):
            value = typed.get(field)
            if value is not None and value <= 0:
                issues.append({"code": "NONPOSITIVE_FX_RATE", "column": field, "disposition": "REJECTED",
                               "message": f"{field} is {value}. Expected a rate greater than zero."})

    if name == "SILVER_SUPPLIER_PERFORMANCE":
        for subset, total_field in (
            ("DELIVERY_METRICS_ON_TIME_DELIVERIES", "DELIVERY_METRICS_TOTAL_POS"),
            ("QUALITY_METRICS_LOTS_REJECTED", "QUALITY_METRICS_LOTS_INSPECTED"),
        ):
            value, total = typed.get(subset), typed.get(total_field)
            if value is not None and total is not None and value > total:
                issues.append({"code": "SUPPLIER_COUNT_EXCEEDS_TOTAL", "column": subset,
                               "disposition": "REJECTED",
                               "message": f"{subset}={value} exceeds {total_field}={total}. Expected {subset} <= {total_field}."})

    if name == "SILVER_RAW_MATERIAL_PRICES":
        start, end = typed.get("EFFECTIVE_FROM"), typed.get("EFFECTIVE_TO")
        if start is not None and end is not None and start > end:
            issues.append({"code": "PRICE_END_BEFORE_START", "column": "EFFECTIVE_TO",
                           "disposition": "REJECTED",
                           "message": f"Effective start date {start.date()} is greater than effective end date {end.date()}. Expected start <= end."})
        for field, minimum, inclusive in (("UNIT_PRICE", 0, False), ("FX_RATE_TO_INR", 0, False),
                                           ("MIN_ORDER_QTY", 0, True)):
            value = typed.get(field)
            if value is not None and (value < minimum or (value == minimum and not inclusive)):
                operator = ">=" if inclusive else ">"
                issues.append({"code": "PRICE_VALUE_OUT_OF_RANGE", "column": field,
                               "disposition": "REJECTED",
                               "message": f"{field} is {value}. Expected {field} {operator} {minimum}."})

    required = set(table_config["business_key"])
    required.update(c["target"] for c in table_config["columns"] if "NOT NULL" in c["oracle_type"])
    by_target = {c["target"]: c["source"] for c in table_config["columns"]}
    for key in sorted(required):
        if typed.get(key) is None or (isinstance(typed[key], str) and typed[key].upper() in _KEY_PLACEHOLDERS):
            issues.append({"code": "BUSINESS_KEY_MISSING" if key in table_config["business_key"] else "MANDATORY_VALUE_MISSING",
                           "column": key, "disposition": "REJECTED",
                           "message": f"{key} has value {raw.get(by_target.get(key, key))!r}. Expected a valid non-null value."})
    applicable = required | {target for target, source in by_target.items() if raw.get(source) is not None}
    bad_count = len({item["column"] for item in issues if item.get("column")})
    total = len(applicable)
    majority = dq_config.get("majority_validation", {}).get("fraction", 0.5)
    threshold = math.floor(total * majority) + 1
    if bad_count >= threshold:
        issues.append({"code": "STRICT_MAJORITY_INVALID", "column": None, "disposition": "REJECTED",
                       "message": f"{bad_count} out of {total} applicable business columns contain invalid values. Expected fewer than {threshold}."})
    confirmed = {"NEGATIVE_IQC_REJECTED_QUANTITY", "NEGATIVE_RECEIPT_QUANTITY",
                 "IQC_REJECTION_REASON_REQUIRED", "PARTY_ID_REQUIRED_FOR_MASTER_LOOKUP",
                 "REALIZED_AMOUNT_MISSING_REALIZATION_DATE", "PLANT_ALIAS_UNMAPPED"}
    if any(item.get("disposition") == "REJECTED" or item["code"] in confirmed for item in issues):
        disposition = "REJECTED"
    else:
        warnings.extend(issues)
        disposition = "WARN" if warnings else "READY"

    for item in table_config.get("derived_columns", []):
        typed.setdefault(item["target"], None)
    return {"values": typed, "issues": issues, "warnings": warnings,
            "bad_field_count": bad_count, "total_field_count": total,
            "disposition": disposition}

def business_observations(table_config, typed):
    """Return unapproved formula findings as observational warnings; never overwrite values."""
    name = table_config["target_table"]
    checks = []

    def flag(code, fields):
        checks.append({"code": code, "fields": fields, "severity": "OBSERVATION"})

    def values(*fields):
        return [typed.get(field) for field in fields]

    def differs(actual, expected, tolerance=Decimal("0.01")):
        if actual is None or expected is None:
            return False
        return abs(Decimal(actual) - Decimal(expected)) > tolerance

    def date_order(earlier, later, code):
        left, right = typed.get(earlier), typed.get(later)
        if left is not None and right is not None and right < left:
            flag(code, [earlier, later])

    if name == "SILVER_PLANT_FINANCIAL_SUMMARY":
        revenue, cogs = typed.get("REVENUE_ACTUAL_INR"), typed.get("COGS_ACTUAL_INR")
        gross = typed.get("GROSS_PROFIT_INR")
        if all(v is not None for v in (revenue, cogs, gross)) and gross != revenue - cogs:
            checks.append({"code": "GROSS_PROFIT_RECONCILIATION_PENDING", "fields": ["REVENUE_ACTUAL_INR", "COGS_ACTUAL_INR", "GROSS_PROFIT_INR"], "severity": "OBSERVATION"})
        ebitda, opex = typed.get("EBITDA_INR"), typed.get("OPEX_ACTUAL_INR")
        if gross is not None and opex is not None and ebitda is not None and ebitda != gross - opex:
            checks.append({"code": "EBITDA_RECONCILIATION_PENDING", "fields": ["GROSS_PROFIT_INR", "OPEX_ACTUAL_INR", "EBITDA_INR"], "severity": "OBSERVATION"})
        revenue, ebitda, margin = values("REVENUE_ACTUAL_INR", "EBITDA_INR", "EBITDA_MARGIN_PCT")
        if revenue not in (None, 0) and ebitda is not None and margin is not None and differs(margin, ebitda / revenue * Decimal(100)):
            flag("EBITDA_MARGIN_RECONCILIATION_PENDING", ["REVENUE_ACTUAL_INR", "EBITDA_INR", "EBITDA_MARGIN_PCT"])
    elif name == "SILVER_FINISHED_GOODS_INVENTORY":
        if all(typed.get(k) is not None for k in ("QTY_ON_HAND", "QTY_ALLOCATED_TO_SO", "QTY_AVAILABLE")) and typed["QTY_AVAILABLE"] != typed["QTY_ON_HAND"] - typed["QTY_ALLOCATED_TO_SO"]:
            checks.append({"code": "AVAILABLE_QTY_RECONCILIATION_PENDING", "fields": ["QTY_ON_HAND", "QTY_ALLOCATED_TO_SO", "QTY_AVAILABLE"], "severity": "OBSERVATION"})
        on_hand, unit_value, total_value = values("QTY_ON_HAND", "UNIT_VALUATION_INR", "TOTAL_VALUATION_INR")
        if all(v is not None for v in (on_hand, unit_value, total_value)) and differs(total_value, on_hand * unit_value):
            flag("STOCK_VALUATION_RECONCILIATION_PENDING", ["QTY_ON_HAND", "UNIT_VALUATION_INR", "TOTAL_VALUATION_INR"])
        if typed.get("QTY_AVAILABLE") is not None and typed["QTY_AVAILABLE"] < 0:
            flag("NEGATIVE_AVAILABLE_QTY_PENDING", ["QTY_AVAILABLE"])
    elif name == "SILVER_RAW_MATERIAL_INVENTORY":
        if all(typed.get(k) is not None for k in ("QTY_ON_HAND", "QTY_RESERVED", "QTY_AVAILABLE")) and typed["QTY_AVAILABLE"] != typed["QTY_ON_HAND"] - typed["QTY_RESERVED"]:
            checks.append({"code": "AVAILABLE_QTY_RECONCILIATION_PENDING", "fields": ["QTY_ON_HAND", "QTY_RESERVED", "QTY_AVAILABLE"], "severity": "OBSERVATION"})
        on_hand, unit_cost, total_value = values("QTY_ON_HAND", "UNIT_COST_INR", "TOTAL_STOCK_VALUE_INR")
        if all(v is not None for v in (on_hand, unit_cost, total_value)) and differs(total_value, on_hand * unit_cost):
            flag("STOCK_VALUATION_RECONCILIATION_PENDING", ["QTY_ON_HAND", "UNIT_COST_INR", "TOTAL_STOCK_VALUE_INR"])
        if typed.get("EXPIRY_OR_RETEST_DATE") and typed.get("LAST_RECEIVED_DATE") and typed["EXPIRY_OR_RETEST_DATE"] < typed["LAST_RECEIVED_DATE"]:
            flag("EXPIRY_BEFORE_RECEIPT_PENDING", ["EXPIRY_OR_RETEST_DATE", "LAST_RECEIVED_DATE"])
    elif name == "SILVER_INVENTORY_ADJUSTMENTS":
        if all(typed.get(k) is not None for k in ("PHYSICAL_COUNTED_QTY", "SYSTEM_QTY", "VARIANCE_QTY")) and typed["VARIANCE_QTY"] != typed["PHYSICAL_COUNTED_QTY"] - typed["SYSTEM_QTY"]:
            checks.append({"code": "VARIANCE_RECONCILIATION_PENDING", "fields": ["PHYSICAL_COUNTED_QTY", "SYSTEM_QTY", "VARIANCE_QTY"], "severity": "OBSERVATION"})
    elif name == "SILVER_MATERIAL_RECEIPTS":
        if all(typed.get(k) is not None for k in ("RECEIVED_QTY", "ACCEPTED_QTY", "REJECTED_QTY_IQC")) and typed["RECEIVED_QTY"] != typed["ACCEPTED_QTY"] + typed["REJECTED_QTY_IQC"]:
            checks.append({"code": "RECEIPT_QTY_RECONCILIATION_PENDING", "fields": ["RECEIVED_QTY", "ACCEPTED_QTY", "REJECTED_QTY_IQC"], "severity": "OBSERVATION"})
        if typed.get("REJECTED_QTY_IQC") is not None and typed["REJECTED_QTY_IQC"] < 0:
            flag("NEGATIVE_REJECTED_QTY_PENDING", ["REJECTED_QTY_IQC"])
    elif name == "SILVER_SALES_INVOICES":
        total, paid, balance = values("TOTAL_INVOICE_AMOUNT", "AMOUNT_PAID", "BALANCE_DUE")
        if all(v is not None for v in (total, paid, balance)) and differs(balance, total - paid):
            flag("INVOICE_BALANCE_RECONCILIATION_PENDING", ["TOTAL_INVOICE_AMOUNT", "AMOUNT_PAID", "BALANCE_DUE"])
        date_order("INVOICE_DATE", "DUE_DATE", "DUE_BEFORE_INVOICE_PENDING")
    elif name == "SILVER_PURCHASE_INVOICES":
        date_order("INVOICE_DATE", "DUE_DATE", "DUE_BEFORE_INVOICE_PENDING")
        date_order("INVOICE_DATE", "POSTING_DATE", "POSTING_BEFORE_INVOICE_PENDING")
        rate = typed.get("FX_RATE_TO_INR")
        if rate is not None and rate <= 0:
            flag("NONPOSITIVE_FX_RATE_PENDING", ["FX_RATE_TO_INR"])
    elif name == "SILVER_SUPPLIER_INVOICES":
        date_order("INVOICE_DATE", "DUE_DATE", "DUE_BEFORE_INVOICE_PENDING")
    elif name == "SILVER_PURCHASE_ORDERS":
        date_order("PO_DATE", "EXPECTED_DELIVERY_DATE", "DELIVERY_BEFORE_ORDER_PENDING")
        subtotal, tax, freight, total = values("PO_SUBTOTAL", "TAX_AMOUNT", "FREIGHT_CHARGES", "TOTAL_PO_AMOUNT")
        if all(v is not None for v in (subtotal, tax, freight, total)) and differs(total, subtotal + tax + freight):
            flag("PO_TOTAL_RECONCILIATION_PENDING", ["PO_SUBTOTAL", "TAX_AMOUNT", "FREIGHT_CHARGES", "TOTAL_PO_AMOUNT"])
    elif name == "SILVER_INTER_PLANT_TRANSFERS":
        date_order("TRANSFER_DATE", "DISPATCH_DATE", "DISPATCH_BEFORE_TRANSFER_PENDING")
        date_order("DISPATCH_DATE", "RECEIVED_DATE", "RECEIPT_BEFORE_DISPATCH_PENDING")
        shipped, received, damaged = values("CARGO_SHIPPED_QTY", "CARGO_RECEIVED_QTY", "CARGO_DAMAGED_IN_TRANSIT_QTY")
        if all(v is not None for v in (shipped, received, damaged)) and differs(shipped, received + damaged):
            flag("TRANSFER_QTY_RECONCILIATION_PENDING", ["CARGO_SHIPPED_QTY", "CARGO_RECEIVED_QTY", "CARGO_DAMAGED_IN_TRANSIT_QTY"])
    elif name == "SILVER_INVENTORY_SNAPSHOTS":
        opening, receipts, issues, closing = values("OPENING_QTY", "RECEIPTS_QTY", "ISSUES_QTY", "CLOSING_QTY")
        if all(v is not None for v in (opening, receipts, issues, closing)) and differs(closing, opening + receipts - issues):
            flag("CLOSING_QTY_RECONCILIATION_PENDING", ["OPENING_QTY", "RECEIPTS_QTY", "ISSUES_QTY", "CLOSING_QTY"])
        closing, cost, value = values("CLOSING_QTY", "AVG_UNIT_COST_INR", "CLOSING_STOCK_VALUE_INR")
        if all(v is not None for v in (closing, cost, value)) and differs(value, closing * cost):
            flag("CLOSING_VALUE_RECONCILIATION_PENDING", ["CLOSING_QTY", "AVG_UNIT_COST_INR", "CLOSING_STOCK_VALUE_INR"])
    elif name == "SILVER_INVENTORY_ADJUSTMENTS":
        if all(typed.get(k) is not None for k in ("PHYSICAL_COUNTED_QTY", "SYSTEM_QTY", "VARIANCE_QTY")) and differs(typed["VARIANCE_QTY"], typed["PHYSICAL_COUNTED_QTY"] - typed["SYSTEM_QTY"], Decimal(0)):
            flag("VARIANCE_RECONCILIATION_PENDING", ["PHYSICAL_COUNTED_QTY", "SYSTEM_QTY", "VARIANCE_QTY"])
    elif name == "SILVER_MATERIAL_ISSUES":
        requested, issued, returned = values("REQUESTED_QTY", "ISSUED_QTY", "RETURNED_QTY")
        if requested is not None and issued is not None and issued > requested:
            flag("ISSUED_OVER_REQUESTED_PENDING", ["REQUESTED_QTY", "ISSUED_QTY"])
        if issued is not None and returned is not None and returned > issued:
            flag("RETURNED_OVER_ISSUED_PENDING", ["ISSUED_QTY", "RETURNED_QTY"])
        if returned is not None and returned < 0:
            flag("NEGATIVE_RETURNED_QTY_PENDING", ["RETURNED_QTY"])
    elif name == "SILVER_PURCHASE_ORDER_DETAILS":
        qty = typed.get("ORDERED_QTY")
        if qty is not None and qty <= 0:
            flag("NONPOSITIVE_ORDER_QTY_PENDING", ["ORDERED_QTY"])
    elif name == "SILVER_RAW_MATERIAL_PRICES":
        for field in ("UNIT_PRICE", "FX_RATE_TO_INR"):
            if typed.get(field) is not None and typed[field] <= 0:
                flag("NONPOSITIVE_PRICE_OR_FX_PENDING", [field])
        date_order("EFFECTIVE_FROM", "EFFECTIVE_TO", "PRICE_END_BEFORE_START_PENDING")
    elif name == "SILVER_SUPPLIER_PERFORMANCE":
        total_pos, on_time = values("DELIVERY_METRICS_TOTAL_POS", "DELIVERY_METRICS_ON_TIME_DELIVERIES")
        inspected, rejected = values("QUALITY_METRICS_LOTS_INSPECTED", "QUALITY_METRICS_LOTS_REJECTED")
        if total_pos is not None and on_time is not None and on_time > total_pos:
            flag("ON_TIME_EXCEEDS_TOTAL_PENDING", ["DELIVERY_METRICS_ON_TIME_DELIVERIES", "DELIVERY_METRICS_TOTAL_POS"])
        if inspected is not None and rejected is not None and rejected > inspected:
            flag("REJECTED_EXCEEDS_INSPECTED_PENDING", ["QUALITY_METRICS_LOTS_REJECTED", "QUALITY_METRICS_LOTS_INSPECTED"])
    elif name == "SILVER_PLANT_FINANCIAL_SUMMARY_FX_RATES_MONTHLY":
        for field in ("AVG_FX_RATE_TO_INR", "CLOSING_FX_RATE_TO_INR"):
            if typed.get(field) is not None and typed[field] <= 0:
                flag("NONPOSITIVE_FX_RATE_PENDING", [field])
    elif name == "SILVER_PAYMENTS":
        amount = typed.get("FINANCIALS_AMOUNT_PAID")
        if amount is not None and amount < 0:
            flag("NEGATIVE_PAYMENT_AMOUNT_PENDING", ["FINANCIALS_AMOUNT_PAID"])
    elif name == "SILVER_GENERAL_LEDGER":
        debit, credit = values("DEBIT_AMOUNT_INR", "CREDIT_AMOUNT_INR")
        if debit not in (None, 0) and credit not in (None, 0):
            flag("DEBIT_AND_CREDIT_BOTH_NONZERO_PENDING", ["DEBIT_AMOUNT_INR", "CREDIT_AMOUNT_INR"])
    return checks
