"""A measure that is another measure of the view under a filter on the fact's own columns.

``CALCULATE([Sales Amount], Sales[channel] = "Online")`` where ``[Sales Amount]`` is one
aggregate of a fact column becomes that aggregate with the filter::

    SUM(source.sales_amount) FILTER (WHERE source.channel = 'Online')

The translator has this shape only for measures the pipeline config resolves
(``measure_resolutions``); a reference to a measure of the same view had no rule, the measure
arithmetic then took it and left the ``CALCULATE`` in the SQL. This is the rule.

It is deliberately narrow, because a metric view filter narrows the query's rows while a DAX
filter argument replaces the filter on its column:

* the DAX is exactly one ``CALCULATE([measure], filter, ...)``;
* the referenced measure is one plain aggregate of the fact (``SUM(source.x)``,
  ``COUNT(*)``, ...): no filter of its own, no arithmetic, no window;
* every filter argument is a literal predicate (``=``, ``<>``, a comparison, ``IN {...}``,
  ``&&`` / ``||`` of those) on columns of the view's own fact table, and each column is one the
  Power Query groups by. A column the query aggregates is refused: the view reads the
  ungrouped source, where the same predicate tests other rows. ``ALL``, ``REMOVEFILTERS``,
  time functions, a column of a dimension: not this rule.

The result equals Power BI wherever the report does not itself filter or group by the
filtered column (there Power BI shows the filtered value in every row, the view only in the
matching one). The same holds for the translator's existing filtered aggregates.

Pure functions: no I/O.
"""

from __future__ import annotations

import re
from collections.abc import Callable, Iterable, Mapping

from .data_classes import TranslationResult
from .dax_condition_sql import split_top_level_args
from .sql_measure_sanitizer import rejection_reason

_CALCULATE_OF_MEASURE = re.compile(
    r"^\s*CALCULATE\s*\(\s*\[([^\]]+)\]\s*,(.+)\)\s*$", re.IGNORECASE | re.DOTALL
)
_PLAIN_AGGREGATE = re.compile(
    r"^(?:(?:SUM|AVG|MIN|MAX|COUNT)\(source\.\w+\)|COUNT\(DISTINCT source\.\w+\)|"
    r"COUNT\(\*\))$",
    re.IGNORECASE,
)
_COLUMN = re.compile(r"(?:'([^']+)'|\b([A-Za-z_]\w*))?\s*\[([^\]]+)\]")

# ``(condition, table_key) -> SQL``, "" when any part of the condition is not translated.
ConditionToSql = Callable[[str, str], str]


def plain_aggregate(sql: str | None) -> str | None:
    """``sql`` when it is one aggregate of a fact column, else None."""
    text = (sql or "").strip()
    return text if _PLAIN_AGGREGATE.match(text) else None


def _balanced(text: str) -> bool:
    """Whether every parenthesis of ``text`` closes inside it (strings skipped)."""
    depth = 0
    in_string = False
    for char in text:
        if char == '"':
            in_string = not in_string
        elif in_string:
            continue
        elif char == "(":
            depth += 1
        elif char == ")":
            depth -= 1
            if depth < 0:
                return False
    return depth == 0 and not in_string


def _reads_only(predicate: str, table_key: str, columns: frozenset[str]) -> bool:
    """Whether every column of ``predicate`` is ``<fact>[<group-by column>]``."""
    found = _COLUMN.findall(predicate)
    if not found:
        return False
    for quoted, bare, column in found:
        table = quoted or bare
        if table.lower() != table_key.lower() or column.lower() not in columns:
            return False
    return True


def filtered_reference_sql(
    dax: str,
    table_key: str,
    aggregates: Mapping[str, str],
    group_by_columns: Iterable[str],
    condition_to_sql: ConditionToSql,
) -> str | None:
    """SQL for ``CALCULATE([measure], <predicates on the fact's group-by columns>)``, None
    when the DAX is anything else. ``aggregates``: Power BI measure name to its SQL, for the
    measures of the view that are one plain aggregate."""
    match = _CALCULATE_OF_MEASURE.match(dax or "")
    if match is None or not _balanced(match.group(2)):
        return None
    base = aggregates.get(match.group(1).strip())
    if base is None:
        return None
    columns = frozenset(c.lower() for c in group_by_columns)
    conditions: list[str] = []
    for argument in split_top_level_args(match.group(2)):
        predicate = argument.strip()
        if not predicate or not _reads_only(predicate, table_key, columns):
            return None
        condition = condition_to_sql(predicate, table_key)
        if not condition:
            return None
        conditions.append(condition)
    if not conditions:
        return None
    sql = f"{base} FILTER (WHERE {' AND '.join(conditions)})"  # conditions: escaped literals on \w+ columns — nosemgrep: tmp.databricks.sql-injection.fstring-where
    return None if rejection_reason(dax, sql) else sql


def resolve_filtered_references(
    untranslatable: list[TranslationResult],
    table_key: str,
    aggregates: Mapping[str, str],
    group_by_columns: Iterable[str],
    condition_to_sql: ConditionToSql,
) -> list[TranslationResult]:
    """Translate the measures of ``untranslatable`` this rule covers, in place. Returns them
    (the caller moves them to its translated list)."""
    columns = list(group_by_columns)
    resolved: list[TranslationResult] = []
    for measure in untranslatable:
        if measure.category != "unassigned":
            continue  # a cross-table or external measure is not this rule's
        sql = filtered_reference_sql(
            measure.dax_expression, table_key, aggregates, columns, condition_to_sql
        )
        if sql is None:
            continue
        measure.sql_expr = sql
        measure.is_translatable = True
        measure.skip_reason = ""
        measure.confidence = "high"
        measure.category = "single_table"
        resolved.append(measure)
    return resolved
