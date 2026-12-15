"""Prior-year, previous-period and to-date windows count only the fact rows the calendar matches.

Power BI's time intelligence (``SAMEPERIODLASTYEAR``, ``DATEADD``, ``TOTALYTD`` ...) is a filter
on the calendar: a fact row whose date key has no row in the calendar (Power BI's blank member) is
in no set of dates, so it never reaches such a measure. Grouped by company, a company whose rows are
all unmatched is blank; so is the blank member itself, and the grand total when no row matches.

The view's window orders by a calendar dimension, which is NULL on an unmatched row. A metric view
window treats NULL as one more period, the period of itself: checked on a warehouse, a group whose
rows all have a NULL order (a company with only unmatched rows, the grand total of a fact none of
whose dates is in the calendar) reads ``semiadditive: last`` at NULL, and the window at NULL is the
group's own value. So the "prior year" showed the current value where Power BI is blank. (A group
with matched rows reads its last non-NULL period, which is right.)

So each aggregate of such a measure is limited to the rows the calendar matches (``FILTER (WHERE
<calendar column> IS NOT NULL)``, the same edit ``calendar_rows`` makes for its fact rows). A
``MEASURE(m)`` it reads is written out as ``m``'s own expression first: in a metric view the two
are the same value in the same query, and only the written-out form can be limited. Nothing else
changes: on the matched rows the measure is what it was.

When the measure cannot be limited (a SQL window function, a measure it reads that is itself a
window or is not in the view) it keeps its value and states the difference, naming the groups.
Pure functions over the view spec; no I/O.
"""

from __future__ import annotations

import re

from . import window_specs
from .calendar_rows import fact_rows_only
from .data_classes import MetricViewSpec, TranslationResult
from .stated_differences import window_difference

_MEASURE = re.compile(r"\bMEASURE\s*\(\s*`?(\w+)`?\s*\)", re.IGNORECASE)
_FILTER_AT = re.compile(r"\s*FILTER\s*\(\s*WHERE\b", re.IGNORECASE)
_COLUMN = re.compile(r"[A-Za-z_]\w*\.\w+")
_COLUMN_IN = re.compile(r"(?<![\w.`])[A-Za-z_]\w*\.`?\w+`?")
_DEPTH = 8

UNMATCHED_DIFFERENCE = (
    "fact rows whose date has no row in the calendar are counted: grouped by a dimension that is "
    "not the calendar's, a group with only such rows (and the calendar's empty member) shows its "
    "own value, where Power BI is blank"
)


def match_expression(spec: MetricViewSpec, calendar_date: str, window: object) -> str:
    """A column (``alias.column``) that is NULL exactly on the rows the calendar does not match:
    the calendar's date when known, else the column of the calendar's join the window's order
    dimension reads. "" when neither (the order is a column of the fact)."""
    if _COLUMN.fullmatch(calendar_date):
        return calendar_date
    joins = {str(j.get("name") or "") for j in spec.joins}
    exprs = {str(d.get("name")): str(d.get("expr") or "") for d in spec.dimensions}
    for order in window_specs.orders(window):
        expr = exprs.get(order, "")
        columns = _COLUMN_IN.findall(expr)
        if columns and {c.split(".", 1)[0] for c in columns} <= joins:
            return str(columns[0]).replace("`", "")
    return ""


def without_limit(sql: str, aliases: set[str]) -> str:
    """``sql`` without the limit to the rows a join in ``aliases`` matches: once that join is
    dropped (``source_column_guard``) there is no calendar to match, and the window orders by the
    fact's own column. Undoes each form ``fact_rows_only`` writes, also after ``calendar_rows``
    added its own condition."""
    for alias in aliases:
        cond = rf"{re.escape(alias)}\.\w+ IS NOT NULL"
        sql = re.sub(rf" FILTER \(WHERE {cond}\)", "", sql)
        sql = re.sub(rf" AND \({cond}\)", "", sql)
        sql = re.sub(rf"\({cond}\) AND ", "", sql)
    return sql


def _trailing_filter(sql: str, at: int) -> tuple[str, int] | None:
    """``(condition, end)`` of a ``FILTER (WHERE condition)`` starting at ``sql[at:]``."""
    clause = _FILTER_AT.match(sql, at)
    if clause is None:
        return None
    depth = 1
    for i in range(clause.end(), len(sql)):
        depth += {"(": 1, ")": -1}.get(sql[i], 0)
        if depth == 0:
            return sql[clause.end() : i].strip(), i + 1
    return None


def _written_out(sql: str, spec: MetricViewSpec, depth: int = 0) -> str | None:
    """``sql`` with each ``MEASURE(m)`` as ``(m's expression)``; None when ``m`` is a window,
    is not in the view, or the references nest too deep.

    ``MEASURE(m) FILTER (WHERE c)`` cannot become ``(m) FILTER (WHERE c)``: a FILTER after a
    parenthesis does not parse (PARSE_SYNTAX_ERROR). ``c`` goes onto each aggregate of ``m``
    instead, which is the same rows for the same value."""
    if not _MEASURE.search(sql):
        return sql
    if depth >= _DEPTH:
        return None
    by_name = {m.measure_name.lower(): m for m in spec.measures}
    parts: list[str] = []
    pos = 0
    for match in _MEASURE.finditer(sql):
        if match.start() < pos:
            continue  # inside a FILTER clause written out already
        base = by_name.get(match.group(1).lower())
        if base is None or base.window_spec or not base.sql_expr:
            return None
        inner = _written_out(str(base.sql_expr), spec, depth + 1)
        end = match.end()
        clause = _trailing_filter(sql, end)
        if inner is not None and clause is not None:
            inner, end = fact_rows_only(inner, clause[0]), clause[1]
        if inner is None:
            return None
        parts += [sql[pos : match.start()], f"({inner})"]
        pos = end
    return "".join(parts) + sql[pos:]


def limit_to_matched_rows(
    spec: MetricViewSpec, measure: TranslationResult, calendar_date: str
) -> bool:
    """Limit a window measure to the rows the calendar matches (see the module docstring).
    True when limited; False when it states the difference instead (or nothing is known).
    """
    match = match_expression(spec, calendar_date, measure.window_spec)
    if not match or not measure.sql_expr:
        return False
    written = _written_out(str(measure.sql_expr), spec)
    limited = (
        None if written is None else fact_rows_only(written, f"{match} IS NOT NULL")
    )
    if limited is None or limited == written:
        own = measure.stated_difference or window_difference(measure.window_spec)
        measure.stated_difference = (
            f"{own}; {UNMATCHED_DIFFERENCE}" if own else UNMATCHED_DIFFERENCE
        )
        return False
    measure.sql_expr = limited
    return True
