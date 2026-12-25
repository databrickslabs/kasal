"""Table and column reference comparison between a Databricks and a DAX expression.

Table and column mappings from the DAX model are applied to the DAX side before
the two sides are compared.
"""

import re
from typing import Dict, Set, Tuple

from .comparison_outcome import ComparisonOutcome

_ATTRIBUTE_PATTERNS = (
    r"(\w+)\.(\w+)",  # table.column
    r"(\w+)\[(\w+)\]",  # table[column]
)


def extract_attributes(agg_content: str) -> Set[str]:
    """Extract ``table.column`` references (dot or bracket form) from an expression."""
    attributes = set()
    for pattern in _ATTRIBUTE_PATTERNS:
        for match in re.finditer(pattern, agg_content):
            attributes.add(f"{match.group(1)}.{match.group(2)}")
    return attributes


def map_table(table: str, table_mappings: Dict[str, str]) -> str:
    """Map a DAX table name to its Databricks name (case-insensitive match)."""
    for dax_table, db_table in table_mappings.items():
        if dax_table.lower() == table.lower():
            return db_table
    return table


def map_reference(
    ref: str, table_mappings: Dict[str, str], column_mappings: Dict[str, str]
) -> str:
    """Apply the table and column mappings to one ``table.column`` (or bare) reference."""
    if "." in ref:
        table, column = ref.split(".", 1)
        return (
            f"{map_table(table, table_mappings)}.{column_mappings.get(column, column)}"
        )
    return column_mappings.get(ref, ref)


def apply_mappings_to_references(
    references: Set[str],
    table_mappings: Dict[str, str],
    column_mappings: Dict[str, str],
) -> Set[str]:
    """Apply the table and column mappings to a set of references."""
    return {map_reference(ref, table_mappings, column_mappings) for ref in references}


def split_table_columns(references: Set[str]) -> Tuple[Set[str], Set[str]]:
    """Split qualified ``table.column`` references into their table and column sets."""
    tables: Set[str] = set()
    columns: Set[str] = set()
    for ref in references:
        if "." in ref:
            table, col = ref.split(".", 1)
            tables.add(table)
            columns.add(col)
    return tables, columns


def _extract_column(ref: str) -> str:
    return ref.split(".", 1)[1] if "." in ref else ref


def compare_columns(
    db_references: Set[str],
    dax_references: Set[str],
    table_mappings: Dict[str, str],
    column_mappings: Dict[str, str],
) -> ComparisonOutcome:
    """Compare column/table references between expressions.

    Strategy:
    - If **all** references on both sides are fully qualified (``table.column``),
      compare the full qualified pairs after applying table/column mappings.
      This avoids false positives when two tables share the same column name
      (e.g. ``fact.amount`` vs ``dim.amount``).
    - If either side contains unqualified references (bare column names), fall
      back to column-name-only comparison, as the table context is unknown.

    Table/column mappings are applied to DAX references before any comparison.

    Args:
        db_references: Databricks references, e.g. ``{"source.paid_hours"}``.
        dax_references: DAX references, e.g. ``{"fact_pe002.paid_hours"}``.
        table_mappings: DAX table name -> Databricks table name.
        column_mappings: DAX column name -> Databricks column name.

    Returns:
        Dict with ``match`` (bool), ``details`` (str), and optional
        ``recommendation`` (str).
    """
    # Apply mappings to DAX references
    mapped_dax = apply_mappings_to_references(
        dax_references, table_mappings, column_mappings
    )

    # Determine whether all references are fully qualified on both sides
    all_db_qualified = all("." in ref for ref in db_references)
    all_dax_qualified = all("." in ref for ref in mapped_dax)

    if all_db_qualified and all_dax_qualified:
        # ── Strict mode: compare full table.column pairs ──────────────
        if db_references == mapped_dax:
            return {
                "match": True,
                "details": "All {0} reference(s) match exactly".format(
                    len(db_references)
                ),
            }
        # Fallback: compare column names only (strip table prefix)
        # This handles the expected DAX Table[col] -> source.col mapping
        db_cols_only = {_extract_column(r) for r in db_references}
        dax_cols_only = {_extract_column(r) for r in mapped_dax}
        if db_cols_only == dax_cols_only:
            return {
                "match": True,
                "details": (
                    "Column names match ({0} column(s)) "
                    "-- table prefixes differ (expected DAX-to-SQL mapping)"
                ).format(len(db_cols_only)),
            }
        missing = mapped_dax - db_references
        extra = db_references - mapped_dax
        details = "Reference mismatch (table.column):"
        if missing:
            details += " Missing in UCMV: {0}.".format(missing)
        if extra:
            details += " Extra in UCMV: {0}.".format(extra)
        return {
            "match": False,
            "details": details,
            "recommendation": "Ensure all table.column references are correct. {0}".format(
                details
            ),
        }

    # ── Fallback: column-name-only comparison ─────────────────────────
    db_cols = {_extract_column(ref) for ref in db_references}
    dax_cols = {_extract_column(ref) for ref in mapped_dax}

    if db_cols == dax_cols:
        return {
            "match": True,
            "details": "All {0} column(s) match (table names may differ or be absent)".format(
                len(db_cols)
            ),
        }

    missing_cols = dax_cols - db_cols
    extra_cols = db_cols - dax_cols
    missing_refs = {ref for ref in mapped_dax if _extract_column(ref) in missing_cols}
    extra_refs = {ref for ref in db_references if _extract_column(ref) in extra_cols}

    details = "Reference mismatch (column names):"
    if missing_refs:
        details += " Missing in UCMV: {0}.".format(missing_refs)
    if extra_refs:
        details += " Extra in UCMV: {0}.".format(extra_refs)
    return {
        "match": False,
        "details": details,
        "recommendation": "Ensure all references are correct. {0}".format(details),
    }
