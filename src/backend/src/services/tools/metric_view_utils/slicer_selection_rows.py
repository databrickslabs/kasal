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
_MAX_HOPS = 8


def connected_tables(
    relationships: Iterable[Mapping[str, object]],
    reaching: Iterable[str] | None = None,
) -> set[str]:
    """The tables a selection could filter data through.

    Without ``reaching``: every table that a relationship names (either end).

    With ``reaching`` (the fact tables): only the tables whose relationships lead, over any
    number of them and in either direction, to one of those facts, and the facts themselves. A
    selector table related only to other selector tables (``Pick_Detail[Key] -> Pick_Kpi[Key]``)
    filters no fact row, so it is still a disconnected selector. Either direction is followed,
    so a table that could reach a fact through a two-way filter is never taken as disconnected.
    With no relationship at all the set is empty: a selector cannot be told from a dimension.
    """
    rels = list(relationships)
    named = {
        str(rel[key])
        for rel in rels
        for key in ("from_table", "to_table")
        if rel.get(key)
    }
    if reaching is None or not named:
        return named
    pairs = [
        (str(rel["from_table"]), str(rel["to_table"]))
        for rel in rels
        if rel.get("from_table") and rel.get("to_table")
    ]
    if not pairs:
        return named
    neighbours: dict[str, set[str]] = {}
    for left, right in pairs:
        neighbours.setdefault(left, set()).add(right)
        neighbours.setdefault(right, set()).add(left)
    start = {str(table) for table in reaching}
    found = set(start)
    pending = [table for table in start if table in neighbours]
    while pending:
        for other in neighbours[pending.pop()]:
            if other not in found:
                found.add(other)
                pending.append(other)
    return found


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
    warehouse source, so a measure allocated there is in no view. It moves only when every
    fact it reads (its own ``Table[col]`` references and, transitively, the measures it
    references as ``[Name]``) is one fact: a selector over the measures of two facts reads
    neither view's columns alone, and stays where it is (reported as in no view, with its
    facts). Returns the moved measures and their new view."""
    by_name = {_pbi_name(row): row for row in rows if _pbi_name(row)}
    moved: dict[str, str] = {}
    for row in rows:
        name = _pbi_name(row)
        dax = _dax(row)
        if not name or not _is_selection(dax, connected):
            continue
        if str(row.get("proposed_allocation") or "") in fact_keys:
            continue
        target = _fact_home(dax, by_name, fact_keys)
        if target is not None:
            row["proposed_allocation"] = target
            moved[name] = target
    return moved


def _own_tables(dax: str) -> list[str]:
    """The tables a DAX reads as ``Table[col]``, selector calls left out."""
    return [
        match.group(1) or match.group(2)
        for match in _TABLE_REF.finditer(_SELECTOR_CALL.sub(" ", dax))
    ]


def facts_read(
    dax: str,
    by_name: Mapping[str, Mapping[str, object]],
    fact_keys: set[str],
    _seen: set[str] | None = None,
    _depth: int = 0,
) -> set[str] | None:
    """Every fact a DAX reads: its own ``Table[col]`` references to a fact, and for each
    measure it references as ``[Name]`` that measure's home when it is a fact and the facts
    of its own DAX (transitively). None when the references go deeper than eight hops, so
    the answer is not known."""
    seen = set() if _seen is None else _seen
    if _depth > _MAX_HOPS:
        return None
    facts = {table for table in _own_tables(dax) if table in fact_keys}
    for ref in _WHOLE_REF.finditer(_SELECTOR_CALL.sub(" ", dax)):
        name = ref.group(1)
        row = by_name.get(name)
        if row is None or name in seen:
            continue
        seen.add(name)
        home = str(row.get("proposed_allocation") or "")
        if home in fact_keys:
            facts.add(home)
        inner = facts_read(_dax(row), by_name, fact_keys, seen, _depth + 1)
        if inner is None:
            return None
        facts |= inner
    return facts


def cross_fact_reason(
    dax: str,
    table_key: str,
    by_name: Mapping[str, Mapping[str, object]],
    fact_keys: set[str],
    allowed: Iterable[str] = (),
) -> str:
    """Why ``dax`` is not ``table_key``'s to translate, "" when it is: it reads another fact
    (``facts_read``) than ``table_key`` and the ``allowed`` facts (those of a multi-fact
    view). Translated on this view, the other fact's columns would be resolved by
    name against this view's source, another column than Power BI reads. With no facts known
    there is nothing to check."""
    if not fact_keys:
        return ""
    facts = facts_read(dax, by_name, fact_keys)
    if facts is None:
        return "refers to measures too deeply to tell which facts it reads"
    others = sorted(facts - {table_key} - set(allowed))
    if not others:
        return ""
    return (
        f"reads {', '.join(others)}, another fact than this view's {table_key}; "
        "a view reads one fact"
    )


def _fact_home(
    dax: str, by_name: Mapping[str, dict], fact_keys: set[str]
) -> str | None:
    """The one fact a DAX reads, else None (no fact, several facts, or not known)."""
    own = _own_tables(dax)
    # A measure that reads a table with no view of its own (a table the model has but the
    # warehouse does not) is not moved to another measure's view: its columns are not there.
    if own and not any(table in fact_keys for table in own):
        return None
    facts = facts_read(dax, by_name, fact_keys)
    if facts is None or len(facts) != 1:
        return None
    return next(iter(facts))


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
