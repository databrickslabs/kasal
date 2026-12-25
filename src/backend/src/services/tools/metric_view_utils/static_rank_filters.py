"""A rank condition put into the aggregates of a view measure's SQL (option ``static_ranks``).

A measure that keeps its value where a rank holds (``IF([Rank] <= 3, [M])``) becomes ``M``'s SQL with each
aggregate limited to the rows of those members: ``SUM(x) FILTER (WHERE source.<rank attr> <= 3)``. An
aggregate that already has a ``FILTER`` keeps it and adds the rank to it. A ratio of two aggregates is
limited on both sides, which is what the Power BI ratio of the members is.

Pure string functions: no I/O. A measure with no aggregate, or one that reads other view measures
(``MEASURE()``), has no such form and yields None.
"""

from __future__ import annotations

import re

_AGGREGATE = re.compile(r"\b(SUM|AVG|MIN|MAX|COUNT)\s*\(", re.IGNORECASE)
_FILTER = re.compile(r"\s+FILTER\s*\(\s*WHERE\s", re.IGNORECASE)
_SOURCE_REF = re.compile(r"\bsource\.(\w+)")


def _close(text: str, open_at: int) -> int:
    """Index of the parenthesis that closes the one at ``open_at``; raises when there is none."""
    depth = 0
    quote: str | None = None
    for index in range(open_at, len(text)):
        char = text[index]
        if quote is not None:
            if char == quote:
                quote = None
            continue
        if char in "'\"":
            quote = char
        elif char == "(":
            depth += 1
        elif char == ")":
            depth -= 1
            if depth == 0:
                return index
    raise ValueError("unbalanced parentheses in an aggregate")


def has_aggregate(sql: str) -> bool:
    """Whether the SQL holds at least one aggregate call."""
    return _AGGREGATE.search(sql) is not None


def filter_aggregates(sql: str, condition: str) -> str | None:
    """``sql`` with ``condition`` added to every aggregate's rows. None when it has no aggregate, or
    when it is not plain SQL over the source (a ``MEASURE()`` reads a view measure, a window is not
    a row filter)."""
    if not has_aggregate(sql) or "MEASURE(" in sql.upper() or " OVER " in sql.upper():
        return None
    try:
        starts = [m.end() - 1 for m in _AGGREGATE.finditer(sql)]
        edits: list[tuple[int, int, str]] = (
            []
        )  # (start, end, replacement) on the original text
        for open_at in starts:
            close = _close(sql, open_at)
            after = _FILTER.match(sql, close + 1)
            if after is None:
                edits.append((close + 1, close + 1, f" FILTER (WHERE {condition})"))
                continue
            filter_open = sql.index("(", after.start())
            filter_close = _close(sql, filter_open)
            edits.append((filter_close, filter_close, f" AND ({condition})"))
    except ValueError:
        return None
    out = sql
    for start, end, text in sorted(edits, reverse=True):
        out = out[:start] + text + out[end:]
    return out


def rename_source(sql: str, alias: str) -> str:
    """``sql`` with its ``source.<column>`` references read from ``alias`` (a subquery's alias)."""
    return _SOURCE_REF.sub(lambda m: f"{alias}.{m.group(1)}", sql)


def foreign_aliases(sql: str) -> set[str]:
    """The table aliases ``sql`` qualifies its columns with, other than ``source``; text literals and
    decimals are not references."""
    unquoted = re.sub(r"'(?:[^'\\]|''|\\.)*'", "''", sql)
    found = set(re.findall(r"(?<![\w.])([A-Za-z_]\w*)\.\w+", unquoted))
    return {alias for alias in found if alias.lower() != "source"}
