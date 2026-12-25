"""A row for every period of the model's calendar (option ``calendar_rows``).

Power BI evaluates a measure for every member of the calendar a query groups by, rows or none: after
the last order a to-date total carries on, a prior-year value shows the year before, and
``1 - DIVIDE([Net Revenue], [Gross Revenue])`` is 1. A metric view has a group only where its source
has a row, so it returns nothing in those months. The Databricks window-measure page says the same
for windows: densify the source to a complete set of periods when gaps are possible.

``off`` (the default) leaves every view as it is. ``calendar``: a view whose window measures order by
a dimension of one calendar join (``source.<date> = <calendar>.<key>``) gets as its source::

    SELECT _cr_f.*, COALESCE(_cr_f.<date>, _cr_c._cr_key) AS _kasal_calendar_key
    FROM (SELECT _cr_b.*, 1 AS _kasal_fact_row FROM (<the fact>) _cr_b) _cr_f
    FULL OUTER JOIN (SELECT DISTINCT <key> AS _cr_key FROM <calendar>) _cr_c
      ON _cr_f.<date> = _cr_c._cr_key

so each fact row is there once, unchanged, and each calendar key without a fact row is one row whose
fact columns are NULL. The calendar join reads ``source._kasal_calendar_key``. Each aggregate of
every measure is limited to the fact rows (``FILTER (WHERE source._kasal_fact_row = 1)``), so a base
measure is what it was wherever the view had rows, and blank (NULL) on the calendar's own rows, as in
DAX: a count over no rows is blank there, not 0 (``NULLIF(COUNT(...), 0)``). The windows then read
the calendar's months: a to-date total carries on, a prior-year value shows the year before. A sum or
difference with a quotient term counts the blank quotient as 0, as DAX does
(``sql_blank_arithmetic``, ``quotients``).

Why not shifted copies of the fact (the fact rows again, twelve months later, for the prior year):
they give a row only where the year before had one, double the rows every measure must then filter,
and leave a to-date total with no row in a month whose year before was empty. The calendar rows are
the periods Power BI evaluates, and the windows the view already has do the shifting.

Grouped by a dimension that is not the calendar's (a customer's nation), the calendar's rows have
NULL in every fact column, so NULL in every joined dimension: they form one group with an empty
member. Power BI has no such member. No form of the view removes it: a view-level ``filter`` would
take the calendar rows from the calendar queries too, and a group exists wherever the source has a
row, whatever its measures return (the base measures are blank there; a measure whose value over no
rows is not blank, such as ``1 - DIVIDE``, shows that value). So the view gets the dimension
``kasal_fact_row`` (1 on the fact's rows, 0 on the calendar's own), and a query grouped by such a
dimension leaves the group out with ``WHERE kasal_fact_row = 1``. That takes away only the calendar's
rows: they are all in the empty group, so no other group, and no value, changes (a fact row whose
key has no match stays, as Power BI's blank member).

Without that filter one more thing would change: a prior-year or previous-period window queried
without its order dimension (by company, or the grand total) is read at the last period of the
group, which the calendar's rows move to the calendar's end, in the empty group and at the grand
total. Such a measure reads the window over the fact's rows unless the query is at one period
(``calendar_row_offsets.py``), so grouped by a dimension that is not the calendar's it gives the
value the view without calendar rows gives. The dashboard creator adds the condition to each
widget grouped by such a dimension (``dashboard_creator_utils/calendar_rows_filter.py``). A measure
whose value over no rows is not blank carries the stated difference for other queries.

In read mode (``read_from_source_layer``) the same query reads the fact's source view and the
calendar join's source view (``source_template.py``): ``<the fact>`` is ``SELECT * FROM <fact's
source view>`` and the calendar keys come from the view the join reads. The source views stay as
they are; the metric view's source is the query.

A combined multi-fact view (``multi_fact_views``) gets them the same way, around its union: its
source is rebuilt from the facts' emitted views at emit, inside this query (``reassemble``), and
each arm of a fact whose own view has calendar rows reads that fact's rows only
(``_kasal_fact_row = 1``), so a calendar row is never one more row of a fact there.

The view is left as it is, with the reason, when it has no such join, or when a measure is not one
this can limit to the fact rows (a SQL window function, unbalanced text). Recorded under
``limitations["calendar_rows"]``.
"""

from __future__ import annotations

import re
from collections.abc import Mapping

from src.utils.sql_compose import SQL, Identifier

from . import window_specs
from .calendar_row_offsets import guard_offset_windows
from .data_classes import MetricViewSpec
from .disconnected_totals import COLUMN_PREFIX
from .source_template import wrap_fact_source
from .sql_blank_arithmetic import blank_as_zero_sums
from .sql_constant_value import constant_value
from .static_ranks import fact_query
from .yaml_scalars import uc_yaml_name

OPTION = "calendar_rows"
MODES = ("off", "calendar")
FACT_ROW = "_kasal_fact_row"
CALENDAR_KEY = "_kasal_calendar_key"
CONDITION = f"source.{FACT_ROW} = 1"
FACT_ROW_DIMENSION = "kasal_fact_row"
DIFFERENCE = (
    "calendar rows: grouped by a dimension that is not the calendar's, the calendar's rows without "
    "facts form one group with an empty member, where this measure shows its value over no rows; "
    "Power BI has no such member (leave it out with WHERE kasal_fact_row = 1)"
)
FACT_ROW_COMMENT = (
    "1 on the fact's rows, 0 on the calendar's rows without facts. Grouped by a dimension that is "
    "not the calendar's, those rows form one group with an empty member that Power BI does not "
    "have: filter kasal_fact_row = 1 to leave it out (no other value changes)"
)

_AGGREGATE = re.compile(
    r"\b(SUM|TRY_SUM|AVG|TRY_AVG|MEAN|MIN|MAX|COUNT|COUNT_IF|APPROX_COUNT_DISTINCT|ANY_VALUE|"
    r"FIRST|FIRST_VALUE|LAST|LAST_VALUE|MEDIAN|MODE|PERCENTILE|PERCENTILE_APPROX|"
    r"APPROX_PERCENTILE|STDDEV|STDDEV_POP|STDDEV_SAMP|STD|VARIANCE|VAR_POP|VAR_SAMP|MIN_BY|"
    r"MAX_BY|BOOL_AND|BOOL_OR|EVERY|SOME|COLLECT_SET|COLLECT_LIST|ARRAY_AGG|STRING_AGG|LISTAGG)"
    r"\s*\(",
    re.IGNORECASE,
)
_COUNTS = frozenset({"COUNT", "COUNT_IF", "APPROX_COUNT_DISTINCT"})
_FILTER = re.compile(r"\s*FILTER\s*\(\s*WHERE\s", re.IGNORECASE)
_SQL_WINDOW = re.compile(r"\)\s*OVER\s*\(", re.IGNORECASE)
_SOURCE_REF = re.compile(r"\bsource\.(\w+)")
_ON = re.compile(r"^\s*source\.(\w+)\s*=\s*(\w+)\.(\w+)\s*$")
_ON_REVERSED = re.compile(r"^\s*(\w+)\.(\w+)\s*=\s*source\.(\w+)\s*$")
_MEASURE = re.compile(r"\bMEASURE\s*\(\s*`?(\w+)`?\s*\)", re.IGNORECASE)
_ALIAS = re.compile(r"(?<![\w.`])([A-Za-z_]\w*)\.\w+")


def parse_mode(raw: object) -> str:
    """The option's value: ``off`` or ``calendar``. Raises ``ValueError`` on anything else."""
    if raw is None or raw is False or (isinstance(raw, str) and not raw.strip()):
        return "off"
    text = str(raw).strip().lower()
    if text not in MODES:
        raise ValueError(f"{OPTION} must be one of {', '.join(MODES)}; got {raw!r}")
    return text


def enabled(config: Mapping[str, object] | None) -> bool:
    return parse_mode((config or {}).get(OPTION)) == "calendar"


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
        if char in "'\"`":
            quote = char
        elif char == "(":
            depth += 1
        elif char == ")":
            depth -= 1
            if depth == 0:
                return index
    raise ValueError("unbalanced parentheses")


def _reads_totals_only(call: str) -> bool:
    """Whether an aggregate reads only the constant totals (``disconnected_totals``): they are on
    the calendar's rows too, as the total is on every row in Power BI."""
    refs = _SOURCE_REF.findall(call)
    return bool(refs) and all(ref.startswith(COLUMN_PREFIX) for ref in refs)


def fact_rows_only(sql: str, condition: str = CONDITION) -> str | None:
    """``sql`` with every aggregate limited to the rows ``condition`` holds on (the fact rows),
    and each count blank over no rows. None on a SQL window function or SQL that does not parse.
    """
    if _SQL_WINDOW.search(sql):
        return None
    try:
        edits: list[tuple[int, int, str]] = (
            []
        )  # (at, order, text) inserted into the original
        covered = -1
        for match in _AGGREGATE.finditer(sql):
            if match.start() <= covered:
                continue  # inside an aggregate already limited
            close = _close(sql, match.end() - 1)
            end = close + 1
            clause = _FILTER.match(sql, end)
            if clause is not None:
                end = _close(sql, sql.index("(", clause.start())) + 1
            covered = end - 1
            if _reads_totals_only(sql[match.start() : end]):
                continue
            if clause is None:
                edits.append((close + 1, 0, f" FILTER (WHERE {condition})"))
            else:  # the call's own condition stays one operand, whatever its OR
                edits.append((clause.end(), 0, "("))
                edits.append((end - 1, 0, f") AND ({condition})"))
            if match.group(1).upper() in _COUNTS:
                edits.append((match.start(), 1, "NULLIF("))
                edits.append((end, 1, ", 0)"))
    except ValueError:
        return None
    out = sql
    for at, _, text in sorted(edits, key=lambda e: (e[0], e[1]), reverse=True):
        out = out[:at] + text + out[at:]
    return out


def _over_no_rows(sql: str, values: Mapping[str, object]) -> str | None:
    """``sql`` with every aggregate (its ``FILTER`` included) as NULL and every ``MEASURE(m)`` as
    ``values[m]``: the measure over no rows, as an expression of constants. None when it reads a
    measure whose value is not known yet. A total (``disconnected_totals``) is on those rows: 1.
    """
    out, last = [], 0
    for match in _AGGREGATE.finditer(sql):
        if match.start() < last:
            continue
        end = _close(sql, match.end() - 1) + 1
        clause = _FILTER.match(sql, end)
        if clause is not None:
            end = _close(sql, sql.index("(", clause.start())) + 1
        value = "1" if _reads_totals_only(sql[match.start() : end]) else "NULL"
        out.append(sql[last : match.start()] + value)
        last = end
    text = "".join(out) + sql[last:]
    missing = False

    def measure(m: re.Match) -> str:
        nonlocal missing
        name = m.group(1).lower()
        if name not in values:
            missing = True
            return "NULL"
        value = values[name]
        return "NULL" if value is None else repr(value)

    text = _MEASURE.sub(measure, text)
    return None if missing else text


def shows_over_no_rows(measures: list) -> list:
    """The measures whose value over no rows is not blank (``1 - DIVIDE``, a ratio with an
    alternate result of 0), found by evaluating each over no rows (``sql_constant_value``). A window
    measure, or SQL that evaluation does not read, is taken as blank: it is not named.
    """
    values: dict[str, object] = {}
    pending = [m for m in measures if not m.window_spec and m.sql_expr]
    progressed = True
    while pending and progressed:
        progressed = False
        for measure in list(pending):
            try:
                text = _over_no_rows(str(measure.sql_expr), values)
                found = None if text is None else constant_value(text)
            except ValueError:
                text, found = "", None
            if text is None:
                continue  # reads a measure whose value is not known yet
            values[measure.measure_name.lower()] = found
            pending.remove(measure)
            progressed = True
    return [m for m in measures if values.get(m.measure_name.lower()) is not None]


def _calendar_join(spec: MetricViewSpec) -> tuple[dict | None, str, str, str]:
    """The calendar join the windows order by: (join, fact column, calendar key, reason)."""
    orders = {o for m in spec.measures for o in window_specs.orders(m.window_spec)}
    if not orders:
        return None, "", "", "no window measure: nothing orders by the calendar"
    exprs = {str(d.get("name")): str(d.get("expr") or "") for d in spec.dimensions}
    joins = {str(j.get("name") or ""): j for j in spec.joins}
    aliases: set[str] = set()
    for order in orders:
        aliases |= set(_ALIAS.findall(exprs.get(order, "")))
    read = sorted(a for a in aliases if a in joins)
    if not read:
        return (
            None,
            "",
            "",
            "the windows order by a column of the fact, not by a calendar join",
        )
    if len(read) > 1:
        return (
            None,
            "",
            "",
            f"the windows order by more than one join ({', '.join(read)})",
        )
    join = joins[read[0]]
    on = str(join.get("join_on") or join.get("on") or "")
    direct, reversed_ = _ON.match(on), _ON_REVERSED.match(on)
    if direct is not None and direct.group(2) == read[0]:
        return join, direct.group(1), direct.group(3), ""
    if reversed_ is not None and reversed_.group(1) == read[0]:
        return join, reversed_.group(3), reversed_.group(2), ""
    return (
        None,
        "",
        "",
        f"the join {read[0]} is not one equality on a column of the fact",
    )


def compose_source(body: str, fact_column: str, calendar: str, key: str) -> str:
    """The source query: the fact rows, and one row per calendar key without a fact row.

    ``fact_column`` and ``key`` are plain column names (``_ON`` matched them as ``\\w+``);
    ``calendar`` is the ``uc_yaml_name`` of the join's source, or a subquery."""
    table = SQL(
        calendar if not any(c in calendar for c in " ()\n") else f"({calendar})"
    )
    return (
        SQL(
            "SELECT _cr_f.*, COALESCE(_cr_f.{fact}, _cr_c._cr_key) AS {calendar_key}\n"
            "FROM (SELECT _cr_b.*, 1 AS {fact_row} FROM (\n{body}\n) _cr_b) _cr_f\n"
            "FULL OUTER JOIN (SELECT DISTINCT _cr_cs.{key} AS _cr_key FROM {table} _cr_cs) _cr_c\n"
            "  ON _cr_f.{fact} = _cr_c._cr_key"
        )
        .format(
            fact=Identifier(fact_column),
            calendar_key=Identifier(CALENDAR_KEY),
            fact_row=Identifier(FACT_ROW),
            body=SQL(body),
            key=Identifier(key),
            table=table,
        )
        .render("databricks")
    )


def _apply(spec: MetricViewSpec) -> tuple[str, dict[str, str]]:
    """Give one view its calendar rows. Returns the reason it was left as it is ("" when done) and
    what was built."""
    join, fact_column, key, reason = _calendar_join(spec)
    if join is None:
        return reason, {}
    rewritten: list[str] = []
    for measure in spec.measures:
        sql = fact_rows_only(str(measure.sql_expr or ""))
        if sql is None:
            name = measure.original_name or measure.measure_name
            return f"[{name}] cannot be limited to the fact rows", {}
        rewritten.append(blank_as_zero_sums(sql, quotients=True))
    for measure, sql in zip(spec.measures, rewritten, strict=False):
        measure.sql_expr = sql
    for measure in shows_over_no_rows(spec.measures):
        if not measure.stated_difference:
            measure.stated_difference = DIFFERENCE
    calendar = uc_yaml_name(str(join.get("source") or ""))
    alias = str(join.get("name") or "")
    # In read mode the fact is its source view and the calendar the join's (source_template.py).
    wrap_fact_source(
        spec,
        lambda body, names: compose_source(
            body, fact_column, names.join(alias, calendar), key
        ),
        fact_query,
    )
    pattern = re.compile(rf"\bsource\.{re.escape(fact_column)}\b")
    for field in ("join_on", "on"):
        if join.get(field):
            join[field] = pattern.sub(f"source.{CALENDAR_KEY}", str(join[field]))
    for column in (FACT_ROW, CALENDAR_KEY):
        if column not in spec.derived_source_columns:
            spec.derived_source_columns.append(column)
    if not any(d.get("name") == FACT_ROW_DIMENSION for d in spec.dimensions):
        spec.dimensions.append(
            {
                "name": FACT_ROW_DIMENSION,
                "expr": f"COALESCE(source.{FACT_ROW}, 0)",
                "comment": FACT_ROW_COMMENT,
            }
        )
    built = {
        "join": str(join.get("name")),
        "fact_column": fact_column,
        "calendar_key": key,
        "fact_row_dimension": FACT_ROW_DIMENSION,
    }
    # A prior-year or previous-period window read without its order would move to the
    # calendar's end: it reads the fact's window then (calendar_row_offsets.py).
    guarded = guard_offset_windows(spec)
    if guarded:
        built["offset_windows_on_fact_rows"] = ", ".join(guarded)
    return "", built


def add_calendar_rows(
    specs: Mapping[str, MetricViewSpec],
    config: Mapping[str, object] | None,
    limitations: dict,
) -> list[str]:
    """Give every view its calendar rows when the option is ``calendar``. Returns the views that
    changed (their comments are rebuilt by the caller)."""
    if not enabled(config):
        return []
    report: list[dict[str, str]] = []
    changed: list[str] = []
    for key, spec in specs.items():
        reason, built = _apply(spec)
        if not reason:
            changed.append(key)
            report.append({"view": key, "status": "calendar rows added", **built})
        elif spec.measures:
            report.append({"view": key, "status": "not added", "reason": reason})
    if report:
        limitations["calendar_rows"] = report
    return changed
