"""Which measures the selection pass settles, and the view a measure held by a table with no
view moves to (``slicer_parameters``; ``selection_measures`` option).

A selection measure reads a disconnected selector (``SELECTEDVALUE`` of a table with no
relationship) or tests the query's filters (``ISFILTERED`` / ``HASONEVALUE`` / ``ISINSCOPE``).
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Mapping

from .slicer_parameter_dax import reads_query_grouping, selector_refs

_WHOLE_REF = re.compile(r"\[([^\]]+)\]")
_TABLE_REF = re.compile(r"(?:'([^']+)'|(\w+))\s*\[")
# Calls whose table argument is not a table the measure reads data from (rehome_candidates).
_SELECTOR_CALL = re.compile(
    r"\b(?:SELECTEDVALUE|ISFILTERED|HASONEVALUE|ISINSCOPE)\s*\([^()]*\)", re.IGNORECASE
)


def connected_tables(relationships: Iterable[Mapping[str, object]]) -> set[str]:
    """Every table that a relationship names (either end)."""
    connected: set[str] = set()
    for rel in relationships:
        for key in ("from_table", "to_table"):
            if rel.get(key):
                connected.add(str(rel[key]))
    return connected


def _pbi_name(row: Mapping[str, object]) -> str:
    return str(row.get("original_name") or row.get("measure_name") or "")


def _dax(row: Mapping[str, object]) -> str:
    return str(row.get("dax_expression") or row.get("expression") or "")


def _selects_disconnected(dax: str, connected: set[str]) -> bool:
    # With no relationship known, a selector table cannot be told from a dimension.
    return bool(connected) and any(
        ref.table not in connected for ref in selector_refs(dax)
    )


def _is_selection(dax: str, connected: set[str]) -> bool:
    """A measure this module settles: a disconnected selector read, or a grouping test."""
    return reads_query_grouping(dax) or _selects_disconnected(dax, connected)


def rehome_candidates(
    rows: list[dict], fact_keys: set[str], connected: set[str]
) -> dict[str, str]:
    """Move each selector measure held by a table with no view to the view it reads.

    The holder tables of a model (``Measures``, ``Calculation`` and the like) have no
    warehouse source, so a measure allocated there is in no view. The view is the first
    fact its DAX reads as ``Table[col]``, else the view of the first measure it references
    as ``[Name]``. Returns the moved measures and their new view."""
    by_name = {_pbi_name(row): row for row in rows if _pbi_name(row)}
    moved: dict[str, str] = {}
    for row in rows:
        name = _pbi_name(row)
        dax = _dax(row)
        if not name or not _is_selection(dax, connected):
            continue
        if str(row.get("proposed_allocation") or "") in fact_keys:
            continue
        target = _fact_home(dax, by_name, fact_keys, {name})
        if target is not None:
            row["proposed_allocation"] = target
            moved[name] = target
    return moved


def _fact_home(
    dax: str,
    by_name: Mapping[str, dict],
    fact_keys: set[str],
    seen: set[str],
    depth: int = 0,
) -> str | None:
    """The view a DAX reads: its first fact table reference, else (up to four measure hops)
    the view of the first measure it references that has one."""
    others = False
    for match in _TABLE_REF.finditer(_SELECTOR_CALL.sub(" ", dax)):
        table = match.group(1) or match.group(2)
        if table in fact_keys:
            return table
        others = True
    # A measure that reads a table with no view of its own (a table the model has but the
    # warehouse does not) is not moved to another measure's view: its columns are not there.
    if others or depth >= 4:
        return None
    for ref in _WHOLE_REF.finditer(dax):
        name = ref.group(1)
        row = by_name.get(name)
        if row is None or name in seen:
            continue
        seen.add(name)
        home = str(row.get("proposed_allocation") or "")
        if home in fact_keys:
            return home
        found = _fact_home(_dax(row), by_name, fact_keys, seen, depth + 1)
        if found is not None:
            return found
    return None


def unplaced_candidates(
    all_rows: list[dict], connected: set[str], placed: set[str]
) -> list[str]:
    """Power BI names of the measures that read a disconnected selector but no view carried."""
    names = []
    for row in all_rows:
        name = _pbi_name(row)
        if name and name not in placed and _is_selection(_dax(row), connected):
            names.append(name)
    return sorted(set(names))
