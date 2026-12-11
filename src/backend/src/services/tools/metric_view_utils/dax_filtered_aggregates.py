"""Filtered aggregates of one table: DAX shapes that are a SQL ``FILTER (WHERE ...)``.

Covered (``T`` is the view's own table, ``c`` a column of it):

* ``CALCULATE(<agg>(T[c]), FILTER(T, <cond>), ...)`` where ``<agg>`` is ``SUM``, ``COUNT``,
  ``AVERAGE``, or ``SUMX`` / ``COUNTX`` / ``COUNTAX`` / ``AVERAGEX`` over ``T`` with the same
  column. ``FILTER`` and plain predicate arguments are conjoined. A row filter of the
  table, evaluated on the same rows the aggregate reads, is exactly ``FILTER (WHERE)``.
* ``COUNTX`` / ``COUNTAX`` over ``T`` with ``TRUE()`` (or over ``FILTER(T, <cond>)``): every
  row that passes the filter counts, so ``COUNT(*)`` with the filter.

Not covered here, on purpose: ``ALL``, ``ALLSELECTED``, ``REMOVEFILTERS``, ``USERELATIONSHIP``,
``CROSSFILTER``, ``KEEPFILTERS`` (not unwrapped by the preclean) and any filter on another
table. Each stays a gap, because removing filter context or switching a relationship is not a
row filter of the view.
"""

from __future__ import annotations

import re
from typing import Callable

from .dax_whole_call import filter_call_parts, whole_call_args

#: Calls that a CALCULATE filter argument may be and that are not a row filter here.
_NOT_A_ROW_FILTER = re.compile(
    r"^\s*(ALL|ALLSELECTED|ALLEXCEPT|ALLNOBLANKROW|REMOVEFILTERS|USERELATIONSHIP|"
    r"CROSSFILTER|KEEPFILTERS|TREATAS|VALUES|SAMEPERIODLASTYEAR|DATEADD|PARALLELPERIOD|"
    r"PREVIOUS\w+|NEXT\w+|DATESYTD|TOTAL\w+|DATESINPERIOD|DATESBETWEEN)\s*\(",
    re.IGNORECASE,
)
_PLAIN_COLUMN = re.compile(r"(\w+)\[(\w+)\]")
_FUNCTION_OF_COLUMN = {"SUM": "SUM", "AVERAGE": "AVG", "COUNT": "COUNT"}
_ITERATOR_OF_COLUMN = {
    "SUMX": "SUM",
    "AVERAGEX": "AVG",
    "COUNTX": "COUNT",
    "COUNTAX": "COUNT",
}


def _aggregate_of_column(text: str) -> tuple[str, str, str] | None:
    """``(func, table, column)`` of ``SUM(T[c])`` (or AVERAGE/COUNT) or of
    ``SUMX(T, T[c])`` (or AVERAGEX/COUNTX/COUNTAX) with the same table, None otherwise."""
    single = whole_call_args(text, "SUM|AVERAGE|COUNT")
    if single and len(single) == 1:
        head = re.match(r"\s*(SUM|AVERAGE|COUNT)\s*\(", text, re.IGNORECASE)
        column = _PLAIN_COLUMN.fullmatch(single[0].strip())
        if head and column:
            return (
                _FUNCTION_OF_COLUMN[head.group(1).upper()],
                column.group(1),
                column.group(2),
            )
        return None
    iterated = whole_call_args(text, "SUMX|AVERAGEX|COUNTX|COUNTAX")
    if not iterated or len(iterated) != 2:
        return None
    head = re.match(r"\s*(SUMX|AVERAGEX|COUNTX|COUNTAX)\s*\(", text, re.IGNORECASE)
    table = iterated[0].strip()
    column = _PLAIN_COLUMN.fullmatch(iterated[1].strip())
    if not head or not re.fullmatch(r"\w+", table) or not column:
        return None
    if column.group(1).lower() != table.lower():
        return None
    return _ITERATOR_OF_COLUMN[head.group(1).upper()], table, column.group(2)


def match_calculate_filtered_aggregate(dax: str) -> dict | None:
    """``CALCULATE(<aggregate of T[c]>, <row filters of T>)`` as a match dict:
    ``{"func", "table", "column", "condition"}`` where ``condition`` is the conjunction of
    the filters (DAX text). None unless the whole expression has that shape."""
    arguments = whole_call_args(dax, "CALCULATE")
    if not arguments or len(arguments) < 2:
        return None
    aggregate = _aggregate_of_column(arguments[0].strip())
    if aggregate is None:
        return None
    func, table, column = aggregate
    conditions: list[str] = []
    for argument in arguments[1:]:
        text = argument.strip()
        if _NOT_A_ROW_FILTER.match(text):
            return None
        parts = filter_call_parts(text)
        if parts is not None:
            filter_table, condition = parts
            if filter_table.lower() != table.lower():
                return None
            conditions.append(condition)
        elif re.match(r"\s*FILTER\s*\(", text, re.IGNORECASE):
            return None  # a FILTER this shape does not read in full
        else:
            conditions.append(text)
    if not conditions:
        return None
    joined = " && ".join(f"({condition})" for condition in conditions)
    return {"func": func, "table": table, "column": column, "condition": joined}


def match_countx_rows(dax: str) -> dict | None:
    """``COUNTX`` / ``COUNTAX`` of the rows of ``T`` (``TRUE()``) or of ``FILTER(T, <cond>)``.

    Returns ``{"table", "condition"}`` (``condition`` may be "" for every row), else None."""
    arguments = whole_call_args(dax, "COUNTX|COUNTAX")
    if not arguments or len(arguments) != 2:
        return None
    if arguments[1].strip().upper() not in ("TRUE()", "TRUE"):
        return None
    source = arguments[0].strip()
    if re.fullmatch(r"\w+", source):
        return {"table": source, "condition": ""}
    parts = filter_call_parts(source)
    if parts is None:
        return None
    return {"table": parts[0], "condition": parts[1]}


def translate_filtered_aggregate(
    filtered_agg: Callable[[str, dict], tuple[str | None, str]],
    match: dict,
    table_key: str,
) -> tuple[str | None, str]:
    """SQL of a filtered aggregate match, or a gap. ``filtered_agg(func, match)`` renders
    ``AGG(source.c) FILTER (WHERE ...)`` and gives a gap when the condition is not readable."""
    if match["table"].lower() != table_key.lower():
        return None, f"filtered aggregate of table {match['table']}, not of this view"
    return filtered_agg(match["func"], match)


def count_rows_sql(
    translate_condition: Callable[[str], str], match: dict, table_key: str
) -> tuple[str | None, str]:
    """``COUNT(*)`` of the rows of the view, with the filter when there is one."""
    if match["table"].lower() != table_key.lower():
        return None, f"row count of table {match['table']}, not of this view"
    condition = match["condition"]
    if not condition:
        return "COUNT(*)", ""
    sql = translate_condition(condition)
    if not sql:
        return None, f"Untranslatable FILTER condition: {condition}"
    return (
        f"COUNT(*) FILTER (WHERE {sql})",
        "",
    )  # sql built from escaped literals — nosemgrep: tmp.databricks.sql-injection.fstring-where
