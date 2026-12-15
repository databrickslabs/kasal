"""A ``FILTER (WHERE ...)`` clause on something that is not an aggregate call.

SQL allows ``FILTER (WHERE cond)`` only right after an aggregate function call:
``SUM(x) FILTER (WHERE c)``. An LLM translation sometimes puts it after the function around the
aggregate, ``NULLIF(SUM(x), 0) FILTER (WHERE c)`` or ``COALESCE(SUM(x), 0) FILTER (...)``, which
Unity Catalog refuses for the whole view (the deploy then removes the measure by bisection).

``move_into_aggregate`` rewrites the clause into the aggregate when the call around it holds
exactly one aggregate and that one has no FILTER of its own: the clause then filters the rows
of that aggregate, which is the one thing it can mean (``NULLIF(SUM(x) FILTER (WHERE c), 0)``).
``misplaced_filter`` names what is left: a clause after a call or a parenthesis that holds no
aggregate, or several (``(SUM(a) - SUM(b)) FILTER (...)``), where the meaning is not one
aggregate's filter; the measure is refused (``sql_measure_sanitizer.detect_silent_wrong``).

Pure functions over the SQL text; string literals are not read as SQL.
"""

from __future__ import annotations

import re

# Aggregate functions a FILTER clause may follow (Databricks SQL), and MEASURE() of a metric view.
_AGGREGATES = frozenset(
    {
        "sum",
        "avg",
        "mean",
        "min",
        "max",
        "count",
        "count_if",
        "any_value",
        "first",
        "first_value",
        "last",
        "last_value",
        "stddev",
        "stddev_pop",
        "stddev_samp",
        "std",
        "variance",
        "var_pop",
        "var_samp",
        "median",
        "mode",
        "percentile",
        "percentile_approx",
        "approx_percentile",
        "approx_count_distinct",
        "collect_list",
        "collect_set",
        "array_agg",
        "bool_and",
        "bool_or",
        "every",
        "some",
        "any",
        "max_by",
        "min_by",
        "try_sum",
        "try_avg",
        "corr",
        "covar_pop",
        "covar_samp",
        "kurtosis",
        "skewness",
        "string_agg",
        "listagg",
        "bit_and",
        "bit_or",
        "bit_xor",
        "measure",
    }
)
_FILTER = re.compile(r"\bFILTER\s*\(\s*WHERE\b", re.IGNORECASE)
_CALL_NAME = re.compile(r"([A-Za-z_][A-Za-z0-9_]*)\s*$")
_CALL = re.compile(r"\b([A-Za-z_][A-Za-z0-9_]*)\s*\(")
_STRING = re.compile(r"'(?:[^']|'')*'")


def _blank_strings(sql: str) -> str:
    """``sql`` with each string literal's content replaced by spaces (same length)."""
    return _STRING.sub(lambda m: "'" + " " * (len(m.group(0)) - 2) + "'", sql)


def _close_of(text: str, open_at: int) -> int:
    depth = 0
    for i in range(open_at, len(text)):
        if text[i] == "(":
            depth += 1
        elif text[i] == ")":
            depth -= 1
            if depth == 0:
                return i
    return -1


def _open_of(text: str, close_at: int) -> int:
    depth = 0
    for i in range(close_at, -1, -1):
        if text[i] == ")":
            depth += 1
        elif text[i] == "(":
            depth -= 1
            if depth == 0:
                return i
    return -1


def _clauses(text: str) -> list[tuple[int, int, int, str]]:
    """Each FILTER clause that follows a call or a parenthesis: ``(group open, clause start,
    clause end, the call's name or "")``, last first."""
    found = []
    for match in _FILTER.finditer(text):
        before = text[: match.start()].rstrip()
        if not before.endswith(")"):
            continue
        close = len(before) - 1
        opened = _open_of(text, close)
        end = _close_of(text, match.start() + match.group(0).index("("))
        if opened < 0 or end < 0:
            continue
        name = _CALL_NAME.search(text[:opened])
        found.append(
            (opened, len(before), end + 1, name.group(1).lower() if name else "")
        )
    return sorted(found, reverse=True)


def _inner_aggregates(text: str, start: int, stop: int) -> list[tuple[int, int]]:
    """``(call start, close paren)`` of each aggregate call inside ``text[start:stop]``."""
    out = []
    for call in _CALL.finditer(text, start, stop):
        if call.group(1).lower() not in _AGGREGATES:
            continue
        close = _close_of(text, call.end() - 1)
        if 0 <= close < stop:
            out.append((call.start(), close))
    return out


def _has_own_filter(text: str, close: int) -> bool:
    return bool(re.match(r"\s*FILTER\s*\(\s*WHERE\b", text[close + 1 :], re.IGNORECASE))


def move_into_aggregate(sql: str | None) -> str | None:
    """``sql`` with each FILTER clause that follows a call around one aggregate moved onto that
    aggregate (module docstring); everything else unchanged."""
    if not sql or not _FILTER.search(sql):
        return sql
    for _ in range(8):  # one clause per pass; a pass may shift the others
        text = _blank_strings(sql)
        moved = False
        for opened, start, end, name in _clauses(text):
            if name in _AGGREGATES:
                continue
            inner = _inner_aggregates(text, opened, start)
            if len(inner) != 1 or _has_own_filter(text, inner[0][1]):
                continue
            clause = sql[start:end].strip()
            close = inner[0][1]
            sql = f"{sql[: close + 1]} {clause}{sql[close + 1 : start].rstrip()}{sql[end:]}"
            moved = True
            break
        if not moved:
            break
    return sql


def misplaced_filter(sql: str | None) -> str | None:
    """What a FILTER clause follows when that is no aggregate call, else None."""
    if not sql or not _FILTER.search(sql):
        return None
    text = _blank_strings(sql)
    for match in _FILTER.finditer(text):
        if not text[: match.start()].rstrip().endswith(")"):
            return "FILTER (WHERE ...) after something that is not an aggregate call"
    for _opened, _start, _end, name in _clauses(text):
        if name not in _AGGREGATES:
            what = f"{name.upper()}(...)" if name else "a parenthesis"
            return f"FILTER (WHERE ...) on {what}, which is not an aggregate function"
    return None
