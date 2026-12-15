"""Leave the calendar's rows out of widgets grouped by a dimension that is not the calendar's.

A metric view built with ``calendar_rows: calendar`` (``metric_view_utils/calendar_rows.py``) has a
row for every calendar period without facts. Those rows have NULL in every fact column, so NULL in
every dimension that is not the calendar's: grouped by a customer's nation, they form one group with
an empty member that Power BI does not have. A group exists wherever the source has a row, whatever
the measures return, so no measure can remove it. The view has the dimension ``kasal_fact_row``
(1 on the fact's rows, 0 on the calendar's), and ``kasal_fact_row = 1`` takes away exactly the
calendar's rows. They are all in the empty group, so no other group and no value changes; a fact
row whose key has no match stays, as Power BI's blank member.

``view_facts`` reads, from a view's YAML, the fact-row dimension and the dimensions that read only
the calendar join (they are on every row, the calendar's too). ``fact_row_dimension`` says which
dimension a widget should filter on: only when it groups by something else. A widget grouped by the
calendar alone keeps the calendar's rows (the months without facts Power BI shows), and so does a
widget with no dimension (a total is the same either way).
"""

from __future__ import annotations

import re
from collections.abc import Mapping

from src.services.tools.metric_view_utils.calendar_rows import (
    CALENDAR_KEY,
    FACT_ROW_DIMENSION,
)

_REFERENCE = re.compile(r"(?<![\w.`])([A-Za-z_]\w*)\.(\w+)")
_STRING = re.compile(r"'(?:[^']|'')*'")

#: The outcome note of a widget the condition was added to.
FILTERED = "calendar rows left out (kasal_fact_row = 1): the view has a row for every calendar period"
#: The outcome note of a widget a page filter reaches (it keeps its metric-view dataset).
NOT_FILTERED = (
    "grouped by a dimension that is not the calendar's: the calendar's rows show as an empty "
    "member (a page filter reaches this widget, so it keeps the metric-view dataset)"
)


def _calendar_join(spec: Mapping[str, object]) -> str:
    """The name of the join that reads the calendar key ("" when there is none)."""
    joins = spec.get("joins")
    for join in joins if isinstance(joins, list) else []:
        if not isinstance(join, Mapping):
            continue
        on = str(join.get("on") or join.get("join_on") or "")
        if f"source.{CALENDAR_KEY}" in on:
            return str(join.get("name") or "")
    return ""


def _reads_calendar_only(expr: str, calendar: str) -> bool:
    """Whether a dimension's expression reads nothing but the calendar join (or the calendar key)."""
    for alias, column in _REFERENCE.findall(_STRING.sub("''", expr)):
        if alias == calendar or (alias == "source" and column == CALENDAR_KEY):
            continue
        return False
    return True


def view_facts(spec: Mapping[str, object]) -> dict[str, object] | None:
    """``{"fact_row_dimension", "calendar_dimensions"}`` of a view built with calendar rows; None
    for any other view."""
    dims = spec.get("dimensions")
    entries = [
        d for d in (dims if isinstance(dims, list) else []) if isinstance(d, Mapping)
    ]
    if not any(d.get("name") == FACT_ROW_DIMENSION for d in entries):
        return None
    calendar = _calendar_join(spec)
    if not calendar:
        return None
    calendar_dims = [
        str(d["name"])
        for d in entries
        if d.get("name")
        and d.get("name") != FACT_ROW_DIMENSION
        and _reads_calendar_only(str(d.get("expr") or ""), calendar)
    ]
    return {
        "fact_row_dimension": FACT_ROW_DIMENSION,
        "calendar_dimensions": calendar_dims,
    }


def is_fact_row(dimension: Mapping[str, object]) -> bool:
    """Whether a dimension of a view's YAML is the fact-row one (kept out of the mapper's prompt:
    nothing in a Power BI report groups by it)."""
    return dimension.get("name") == FACT_ROW_DIMENSION


def by_view(specs: Mapping[str, object]) -> dict[str, dict[str, object]]:
    """``view_facts`` of each view built with calendar rows, by view name (``specs``: view name to
    the parsed YAML)."""
    found: dict[str, dict[str, object]] = {}
    for name, spec in specs.items():
        facts = view_facts(spec) if isinstance(spec, Mapping) else None
        if facts:
            found[name] = facts
    return found


def fact_row_dimension(dims: list[str], facts: Mapping[str, object] | None) -> str:
    """The dimension a widget grouped by ``dims`` filters on (= 1); "" when it keeps every row."""
    if not facts:
        return ""
    name = str(facts.get("fact_row_dimension") or "")
    calendar = facts.get("calendar_dimensions")
    keep = set(calendar if isinstance(calendar, list) else []) | {name}
    return name if name and any(d not in keep for d in dims) else ""


def mark_mappings(mappings: list, view_facts_by_name: Mapping[str, object]) -> None:
    """Set ``fact_row_dimension`` on each mapping that groups by a dimension that is not the
    calendar's of a view with calendar rows (the mapper calls this; the creator reads it).
    """
    for m in mappings:
        if not isinstance(m, dict):
            continue
        facts = view_facts_by_name.get(str(m.get("ucmv_view") or ""))
        dims = m.get("dimensions")
        dim = fact_row_dimension(
            [str(d) for d in (dims if isinstance(dims, list) else [])],
            facts if isinstance(facts, Mapping) else None,
        )
        if dim:
            m["fact_row_dimension"] = dim
        else:
            m.pop("fact_row_dimension", None)
