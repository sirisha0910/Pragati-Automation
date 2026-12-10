"""Canonical business-key grouping, collision checks and deterministic winner choice."""
from collections import defaultdict
from datetime import datetime

from silver_scripts.transforms.common import canonical_json, sha256_json


def prepare_hashes(record, config, typed):
    keys = [{"column": key, "value": typed.get(key)} for key in config["business_key"]]
    payload = [{"column": c["target"], "value": typed.get(c["target"])}
               for c in [*config["columns"], *config.get("derived_columns", [])] if c["target"] != "SOURCE_UPDATED_AT"]
    record["bk_hash"] = sha256_json(keys)
    record["row_hash"] = sha256_json(payload)
    record["business_key_json"] = canonical_json(keys)
    record["business_key_tuple"] = tuple(typed.get(key) for key in config["business_key"])


def group_by_business_key(records):
    groups = defaultdict(list)
    hash_keys = defaultdict(set)
    placeholders = {"NULL", "N/A", "NA", "-", "–", "—"}
    for record in records:
        key_values = tuple(record["business_key_tuple"])
        canonical_key = canonical_json(key_values)
        if any(value is None or (isinstance(value, str) and value.strip().upper() in placeholders)
               for value in key_values):
            canonical_key = "MISSING:" + record["source_occurrence_id"]
        hash_keys[record["bk_hash"]].add(canonical_json(key_values))
        groups[(record["bk_hash"], canonical_key)].append(record)
    if any(len(keys) > 1 for keys in hash_keys.values()):
        raise RuntimeError("Business-key SHA-256 collision in current Bronze candidates")
    return groups


def version(record):
    updated = record.get("values", {}).get("SOURCE_UPDATED_AT") or record.get("source_updated_at")
    loaded = record.get("source_load_timestamp")
    return updated or loaded or datetime.min, loaded or datetime.min


def choose_winner(group, config):
    latest = max(version(row) for row in group)
    contenders = [row for row in group if version(row) == latest]
    if len({row["row_hash"] for row in contenders}) > 1:
        return None, [], group, "CONFLICTING_VERSION_TIE"
    winner = min(contenders, key=lambda row: row["source_occurrence_id"])
    losers = [row for row in group if row is not winner]
    reason = "DUPLICATE_EXACT" if all(row["raw_hash"] == winner["raw_hash"] for row in group) else "DUPLICATE_SUPERSEDED"
    return winner, losers, [], reason


def compare_current(candidate, current, config):
    if current is None:
        return "NEW", None
    if tuple(current["business_key_tuple"]) != tuple(candidate["business_key_tuple"]):
        raise RuntimeError("Business-key SHA-256 collision detected")
    if current["row_hash"] == candidate["row_hash"]:
        return "UNCHANGED", None
    if current["source_occurrence_id"] == candidate["source_occurrence_id"]:
        return "UPDATE", None
    if version(candidate) > version(current):
        return "UPDATE", None
    if version(candidate) < version(current):
        return "SUPERSEDED", None
    return "REVIEW", "CONFLICTING_VERSION_TIE"
