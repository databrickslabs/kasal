"""Joins whose fact-side key column the fact does not have.

A Power BI relationship can join on a column the model computes (a DAX calculated column, a
Power Query column of another step), e.g. ``Fact[date_key] -> Calendar[date_id]``. The
relationship is real in Power BI, but the Databricks source has no ``date_key``, so the
generated join (``source.date_key = dim_calendar.date_id``) makes the whole metric view fail on
deploy. When the fact's columns are known, such a join is dropped (with its dimensions) and the
reason recorded; when they are not known, nothing is dropped.

Pure functions: no I/O.
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Mapping

from .data_classes import MetricViewSpec, TableInfo
from .m_native_query import extract_native_query_sql

_SOURCE_COLUMN = re.compile(r"\bsource\.`?([A-Za-z_]\w*)`?")
_SELECT = re.compile(
    r"^\s*SELECT\s+(?:DISTINCT\s+)?(.*?)\s+FROM\s", re.IGNORECASE | re.DOTALL
)
# Power Query steps that add, rename or reshape columns: the native SQL's select list is then
# not the table's column list.
_RESHAPING_M_STEP = re.compile(
    r"\bTable\.(?:AddColumn|AddIndexColumn|DuplicateColumn|RenameColumns|"
    r"TransformColumnNames|Expand\w*Column|Unpivot\w*|Pivot|SplitColumn|CombineColumns|"
    r"PromoteHeaders|Group|Join|NestedJoin|Combine|FromRows|ReorderColumns|"
    r"RemoveColumns|SelectColumns)\s*\("
)
_ALIAS = re.compile(r"\bAS\s+`?([A-Za-z_]\w*)`?\s*$", re.IGNORECASE)
_PLAIN = re.compile(r"^(?:`?[A-Za-z_]\w*`?\.)?`?([A-Za-z_]\w*)`?$")


def _split_top_level(text: str) -> list[str]:
    parts: list[str] = []
    current: list[str] = []
    depth = 0
    for ch in text:
        if ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
        if ch == "," and depth == 0:
            parts.append("".join(current))
            current = []
        else:
            current.append(ch)
    parts.append("".join(current))
    return parts


def select_list_items(sql: str) -> list[tuple[str, bool]] | None:
    """``[(output column, read as is)]`` of a SELECT in select-list order, or None when the
    list cannot be known (``*``, an unnamed expression). "Read as is": the item is a bare
    column (``t.col``, or ``col AS col``), so the table the SELECT reads has that column.
    """
    without_comments = re.sub(r"--[^\n]*|/\*.*?\*/", " ", sql or "", flags=re.DOTALL)
    match = _SELECT.match(without_comments)
    if not match:
        return None
    items: list[tuple[str, bool]] = []
    for part in _split_top_level(match.group(1)):
        item = part.strip()
        if not item:
            continue
        if item == "*" or item.endswith(".*") or re.search(r"\*\s+EXCEPT", item, re.I):
            return None
        alias = _ALIAS.search(item)
        plain = _PLAIN.match(item)
        if alias:
            inner = _PLAIN.match(item[: alias.start()].strip())
            same = (
                inner is not None and inner.group(1).lower() == alias.group(1).lower()
            )
            items.append((alias.group(1).lower(), same))
        elif plain:
            items.append((plain.group(1).lower(), True))
        else:
            return None  # an unnamed expression: the list is not fully known
    return items


def select_list_columns(sql: str) -> set[str] | None:
    """Output column names of a SELECT, or None when they cannot be known (``*``)."""
    items = select_list_items(sql)
    return None if items is None else {name for name, _ in items}


def final_select(sql: str) -> str:
    """The statement's final SELECT: after a ``WITH`` block, the SELECT that follows its CTEs.

    "" when there is none at the top level. Parentheses inside string literals and comments
    are not counted.
    """
    from .m_native_sql import without_outer_parentheses

    text = re.sub(
        r"--[^\n]*|/\*.*?\*/", " ", without_outer_parentheses(sql), flags=re.S
    )
    if not re.match(r"(?i)\s*WITH\b", text):
        return text if re.match(r"(?i)\s*SELECT\b", text) else ""
    depth, in_str = 0, False
    for i, ch in enumerate(text):
        if ch == "'":
            in_str = not in_str
        elif not in_str and ch == "(":
            depth += 1
        elif not in_str and ch == ")":
            depth -= 1
        elif (
            not in_str
            and depth == 0
            and re.match(r"(?i)SELECT\b", text[i : i + 7])
            and not re.match(r"\w", text[i - 1 : i] or " ")
        ):
            return text[i:]
    return ""


def native_output_columns(sql: str) -> set[str] | None:
    """Output column names of a native query, None when they cannot be known."""
    return select_list_columns(final_select(sql))


def keep_output_aggregates(info: TableInfo, native_sql: str) -> None:
    """Drop aggregate columns a native query computes only inside a CTE.

    ``WITH a AS (SELECT SUM(kbi_value) AS value ...) SELECT ... AS result FROM a`` has no
    ``value`` column: a base measure ``SUM(source.value)`` on it cannot deploy.
    """
    columns = native_output_columns(native_sql) if native_sql else None
    if columns:
        info.aggregate_columns = [
            a
            for a in info.aggregate_columns
            if str(a.get("name", "")).lower() in columns
        ]


def known_fact_columns(info: TableInfo | None) -> list[str]:
    """The fact's columns when they are fully known (its native SQL's select list), else []."""
    if info is None:
        return []
    m_text = info.raw_transpiled_sql or ""
    if _RESHAPING_M_STEP.search(m_text):
        return []  # Power Query adds or renames columns after the native query
    native = info.native_query_sql or extract_native_query_sql(m_text)
    columns = native_output_columns(native or "")
    return sorted(columns) if columns else []


def missing_join_columns(join_on: str, fact_columns: Iterable[str]) -> list[str]:
    """Fact-side columns a join's ON clause uses that the fact does not have."""
    known = {c.lower() for c in fact_columns}
    if not known:
        return []
    used = {m.group(1) for m in _SOURCE_COLUMN.finditer(join_on or "")}
    return sorted(c for c in used if c.lower() not in known)


def _loose(name: str) -> str:
    """A column name without case, underscores or spaces: ``FormatedDate`` and
    ``formated_date`` are one column."""
    return re.sub(r"[^a-z0-9]", "", name.lower())


def add_join_key_dimensions(
    spec: MetricViewSpec,
    excluded: Iterable[str] = (),
    through_join: Mapping[str, str] | None = None,
) -> list[str]:
    """Make the fact's own key of every join a dimension of the view.

    A relationship column such as ``FormatedDate`` reaches the join snake-cased
    (``formated_date``); the source has no such column, the join is dropped, and with it the
    only date the view has: nothing to slice by, and no period to compare with Power BI by.
    The fact's column itself is added (under the name the source gives it) unless a dimension
    already reads it, a dimension or measure has its name, or the pipeline config excludes it. Only
    when the fact's columns are fully known. Returns the names it added.

    ``through_join`` (``{join name: "<alias>.<dimension key>"}``, from
    ``dimension_tables.through_join_keys``): the key of such a join is read from the
    dimension table through the join, as Power BI groups by the dimension's column."""
    through = dict(through_join or {})
    if not spec.fact_columns:
        return []
    by_loose: dict[str, list[str]] = {}
    for column in spec.fact_columns:
        by_loose.setdefault(_loose(column), []).append(column)
    # Only a dimension that already reads the key stands in for it. A measure that filters on
    # the key (``... FILTER (WHERE source.date < ...)``) does not make the view sliceable by it.
    exprs = [str(d.get("expr") or "") for d in spec.dimensions]
    read = {c.lower() for expr in exprs for c in _SOURCE_COLUMN.findall(expr)}
    taken = {str(d.get("name") or "").lower() for d in spec.dimensions}
    taken |= {str(m.measure_name or "").lower() for m in spec.measures}
    taken |= {str(name).lower() for name in excluded}
    added: list[str] = []
    for join in spec.joins:
        on = str(join.get("join_on") or join.get("on") or "")
        for key in _SOURCE_COLUMN.findall(on):
            matches = by_loose.get(_loose(key), [])
            if len(matches) != 1:
                continue
            name = matches[0].lower()
            if name in read or name in taken:
                continue
            joined = through.get(str(join.get("name") or ""))
            if joined and matches[0].lower() == key.lower():
                expr = joined
                comment = (
                    f"{name.replace('_', ' ').capitalize()}: the key of "
                    f"{join.get('name')}, read from it through the join"
                )
            else:
                expr = f"source.{matches[0]}"
                comment = (
                    f"{name.replace('_', ' ').capitalize()} (key to {join.get('name')})"
                )
            spec.dimensions.append({"name": name, "expr": expr, "comment": comment})
            taken.add(name)
            added.append(name)
    return added
