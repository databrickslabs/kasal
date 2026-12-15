"""CALCULATE filters that REPLACE the query's filter on a column, and the caveat they need.

In DAX a boolean column filter argument of CALCULATE, ``CALCULATE(SUM(Fact[a]), Fact[b] = 1)``,
replaces any filter the query already puts on ``Fact[b]`` (its GROUP BY or a slicer). A row
grouped by b=2 still shows the b=1 total. ``FILTER(Fact, ...)`` and ``KEEPFILTERS(...)`` do not
replace: they intersect with the query's filter. The translated SQL, ``SUM(...) FILTER (WHERE
source.b = 1)``, is ANDed with the query's grouping and slicers, so the metric view shows the
value only where b is 1. The translator cannot make the two agree, so a measure with a
replacing filter on a column that the view exposes as a dimension is caveated in its comment.

Also here: the migration report section that lists those measures.

Pure functions over the DAX text and the view spec: no I/O.
"""

from __future__ import annotations

import re
from dataclasses import dataclass

from .data_classes import MetricViewSpec

_CALCULATE = re.compile(r"\bCALCULATE\s*\(", re.IGNORECASE)
_HEAD = re.compile(r"\s*\w+\s*\(")
_COLUMN_REF = re.compile(r"(?:'([^']+)'|([A-Za-z_]\w*))\s*\[([^\]]+)\]")


@dataclass(frozen=True)
class ReplacingFilter:
    """A measure's replacing filter on a column that the view exposes as dimensions."""

    columns: tuple[str, ...]
    dimensions: tuple[str, ...]


def _masked(dax: str) -> str:
    """``dax`` with the contents of its double-quoted strings and its comments blanked, the
    same length, so positions match ``dax``. Quoted table names are kept: they are references."""
    out: list[str] = []
    pos = 0
    while pos < len(dax):
        if dax.startswith("//", pos):
            end = dax.find("\n", pos)
            end = len(dax) if end < 0 else end
        elif dax.startswith("/*", pos):
            end = dax.find("*/", pos + 2)
            end = len(dax) if end < 0 else end + 2
        elif dax[pos] == '"':
            end = pos + 1
            while end < len(dax):
                if dax[end] == '"':
                    if dax[end + 1 : end + 2] == '"':
                        end += 2
                        continue
                    break
                end += 1
            end = min(end + 1, len(dax))
        else:
            out.append(dax[pos])
            pos += 1
            continue
        out.append(" " * (end - pos))
        pos = end
    return "".join(out)


def _argument_spans(masked: str, open_at: int) -> list[tuple[int, int]] | None:
    """``(start, end)`` of each top-level argument of the call whose ``(`` is at ``open_at``;
    None when the call does not close."""
    depth = 0
    start = open_at + 1
    spans: list[tuple[int, int]] = []
    for index in range(open_at, len(masked)):
        char = masked[index]
        if char in "([{":
            depth += 1
        elif char in ")]}":
            depth -= 1
            if depth == 0:
                spans.append((start, index))
                return spans
        elif char == "," and depth == 1:
            spans.append((start, index))
            start = index + 1
    return None


def _columns_of_table(text: str, table: str) -> list[str]:
    """The columns of ``table`` a boolean filter argument reads; none when the argument is a
    function call (``FILTER``, ``KEEPFILTERS``, ``ALL``, a time function): those intersect or
    are not a column filter."""
    if _HEAD.match(text):
        return []
    columns: list[str] = []
    for quoted, bare, column in _COLUMN_REF.findall(text):
        if (quoted or bare).lower() == table.lower() and column not in columns:
            columns.append(column)
    return columns


def replacing_columns(dax: str, table: str) -> list[str]:
    """The columns of ``table`` that a CALCULATE in ``dax`` filters by REPLACING the query's
    filter: a filter argument that is a boolean (or ``IN``) over the column, not wrapped in
    ``FILTER`` or ``KEEPFILTERS``. The first argument (the aggregate) is not a filter."""
    masked = _masked(dax or "")
    columns: list[str] = []
    for call in _CALCULATE.finditer(masked):
        spans = _argument_spans(masked, call.end() - 1)
        for start, end in (spans or [])[1:]:
            for column in _columns_of_table(masked[start:end].strip(), table):
                if column.lower() not in {c.lower() for c in columns}:
                    columns.append(column)
    return columns


def table_alias(spec: MetricViewSpec, table: str) -> str:
    """The name the view's expressions use for ``table``: ``source`` for the fact, the join's
    name for a joined table, "" when the view does not have the table."""
    if table.lower() == spec.fact_table_key.lower():
        return "source"
    for join in spec.joins:
        name = str(join.get("name") or "")
        if name and name.lower() == table.lower():
            return name
    return ""


def _exposed_as(spec: MetricViewSpec, table: str, columns: list[str]) -> list[str]:
    """The dimensions of the view whose expression is one of ``columns`` of ``table``."""
    alias = table_alias(spec, table)
    if not alias or not columns:
        return []
    wanted = {f"{alias}.{column}".lower() for column in columns}
    names: list[str] = []
    for dimension in spec.dimensions:
        expr = re.sub(r"[`\s]", "", str(dimension.get("expr") or "")).lower()
        name = str(dimension.get("name") or "")
        if name and expr in wanted and name not in names:
            names.append(name)
    return names


def replacing_filter(spec: MetricViewSpec, dax: str) -> ReplacingFilter | None:
    """The replacing filters of ``dax`` that the view exposes as dimensions, None when there
    are none (no caveat)."""
    tables = [spec.fact_table_key, *(str(j.get("name") or "") for j in spec.joins)]
    columns: list[str] = []
    dimensions: list[str] = []
    for table in dict.fromkeys(t for t in tables if t):
        found = replacing_columns(dax, table)
        exposed = _exposed_as(spec, table, found)
        if exposed:
            columns.extend(found)
            dimensions.extend(d for d in exposed if d not in dimensions)
    if not dimensions:
        return None
    return ReplacingFilter(tuple(dict.fromkeys(columns)), tuple(dimensions))


def caveat_text(found: ReplacingFilter) -> str:
    """The comment added to a measure with a replacing filter (``yaml_measure_render``)."""
    dims = " or ".join(found.dimensions)
    columns = ", ".join(found.columns)
    return (
        f" · replacing filter: Power BI's filter on {columns} replaces the "
        "query's filter on it. Grouped or filtered by "
        f"{dims}, Power BI shows this value on every row; this view shows it only where "
        f"{dims} matches"
    )


def replacing_filter_section(rows: list[tuple[str, str, ReplacingFilter]]) -> list[str]:
    """The migration report section for the measures the emitted YAML caveats, as
    ``(view, measure, finding)`` rows; empty when there are none."""
    if not rows:
        return []
    count = len(rows)
    noun = "measure" if count == 1 else "measures"
    body = [
        f"| {view} | {measure} | {', '.join(found.columns)} | {' or '.join(found.dimensions)} |"
        for view, measure, found in rows
    ]
    return [
        "## CALCULATE Filters That Replace the Query's Filter",
        "",
        f"{count} {noun} filter a column by a CALCULATE that replaces the query's filter on "
        "it, and the view exposes that column as a dimension. Power BI shows the value on "
        "every row when the view is grouped by the column; this view shows it only where "
        "the column matches. The comment on each measure says so.",
        "",
        "| View | Measure | Filtered column | Dimension of the view |",
        "|---|---|---|---|",
        *body,
        "",
    ]
