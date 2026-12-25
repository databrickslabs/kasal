"""Order-independent comparison of filter conditions between two expressions."""

import re
from typing import Dict, List

from .comparison_outcome import ComparisonOutcome


def filter_signature(parsed_condition: Dict) -> tuple:
    """Return a hashable, order-independent signature for a parsed filter condition.

    Signatures are used for set-based (order-independent) filter comparison.
    """
    cond_type = parsed_condition.get("type", "UNKNOWN")
    if cond_type == "IN":
        # Normalise values to a sorted, lower-cased frozenset so that
        # value-order and casing differences do not cause false negatives.
        values = frozenset(v.lower() for v in parsed_condition.get("values", []))
        column = parsed_condition.get("column", "").lower()
        # Strip table prefix for cross-format comparison
        if "." in column:
            column = column.split(".", 1)[1]
        return ("IN", column, values)
    if cond_type == "EQUALS":
        column = parsed_condition.get("column", "").lower()
        value = str(parsed_condition.get("value", "")).lower()
        # Strip table prefix for cross-format comparison
        if "." in column:
            column = column.split(".", 1)[1]
        return ("EQUALS", column, value)
    # Fallback: try re-parsing the raw condition before giving up
    if cond_type == "UNKNOWN":
        raw = parsed_condition.get("raw", "")
        # Try re-parsing as IN clause with bare column
        in_retry = re.search(r"(\w+)\s+IN\s*\(([^)]+)\)", raw, re.IGNORECASE)
        if in_retry:
            column = in_retry.group(1).lower()
            values = frozenset(
                v.strip().strip("'\"").lower() for v in in_retry.group(2).split(",")
            )
            return ("IN", column, values)
        # Try re-parsing as equality
        eq_retry = re.search(r'(\w+)\s*=\s*[\'"]?([^\'")\s]+)', raw, re.IGNORECASE)
        if eq_retry:
            return ("EQUALS", eq_retry.group(1).lower(), eq_retry.group(2).lower())
    return ("UNKNOWN", parsed_condition.get("raw", "").lower())


def compare_filters(
    db_filters: List[Dict], dax_filters: List[Dict]
) -> ComparisonOutcome:
    """Compare filter conditions between expressions (order-independent).

    Filters are compared as an unordered collection: each filter is reduced
    to a canonical signature and the two *sets* of signatures are compared.
    This means ``WHERE a=1 AND b=2`` and ``WHERE b=2 AND a=1`` are treated
    as equivalent.
    """
    db_count = len(db_filters)
    dax_count = len(dax_filters)

    # Both sides have no filters → trivial match
    if db_count == 0 and dax_count == 0:
        return {"match": True, "details": "No filters in either expression"}

    # One side has filters, the other does not
    if db_count == 0:
        return {
            "match": False,
            "details": (
                f"Filter count mismatch: UCMV has 0 filter(s), "
                f"DAX has {dax_count} filter(s)"
            ),
            "recommendation": (
                f"Add {dax_count} filter(s) to the UCMV expression to match DAX"
            ),
        }
    if dax_count == 0:
        return {
            "match": False,
            "details": (
                f"Filter count mismatch: UCMV has {db_count} filter(s), "
                f"DAX has 0 filter(s)"
            ),
            "recommendation": (
                "Remove extra UCMV filter(s) or add them to the DAX expression"
            ),
        }

    # Build signature sets (order-independent comparison)
    db_sigs = {filter_signature(f.get("parsed_condition", {})) for f in db_filters}
    dax_sigs = {filter_signature(f.get("parsed_condition", {})) for f in dax_filters}

    missing_in_db = dax_sigs - db_sigs
    extra_in_db = db_sigs - dax_sigs

    if missing_in_db or extra_in_db:
        details = "Filter content mismatch:"
        if missing_in_db:
            details += f" In DAX but not UCMV: {list(missing_in_db)}."
        if extra_in_db:
            details += f" In UCMV but not DAX: {list(extra_in_db)}."
        return {
            "match": False,
            "details": details,
            "recommendation": (
                "Ensure all filter conditions are present in both expressions"
            ),
        }

    return {
        "match": True,
        "details": f"{db_count} filter(s) match (order-independent)",
    }
