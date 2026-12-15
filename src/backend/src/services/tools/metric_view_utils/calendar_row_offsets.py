"""Prior-year and previous-period windows on a view with calendar rows (``calendar_rows.py``).

A window with an ``offset`` and ``semiadditive: last`` that is queried without its order dimension
(grouped by a company, or the grand total) is read at the LAST value of the order in the group.
The calendar rows add the calendar's keys, so that last value moves to the calendar's end: the
grand total, and the group of the calendar's rows with the fact rows whose dimension key has no
match (both have NULL in every joined dimension), then show the value a year before the calendar's
end instead of a year before the fact's last period. Checked on a warehouse: on a fact whose last
period is 2025-03, the prior year at the grand total is 7.0 without calendar rows and NULL with
them; the other way round when the calendar ends a year after rows that have no company.

A metric view has no form that keeps the calendar's rows out of one window and in another, and a
group exists wherever its source has a row. So each such measure ``m`` becomes two helpers and a
choice between them:

* ``m_calendar_rows``: the window as it was (ordered by the calendar's dimension ``o``): the value
  per period, the months without facts included, as Power BI shows them;
* ``m_fact_rows``: the same window ordered by ``kasal_fact_<o>``, the dimension ``o`` on the fact's
  rows and NULL on the calendar's own rows, so its last value is the fact's last period, as
  without calendar rows;
* ``m`` = ``CASE WHEN MIN(<o>) = MAX(<o>) THEN MEASURE(m_calendar_rows) ELSE
  MEASURE(m_fact_rows) END``: a query at one period of ``o`` (grouped or filtered by it) reads the
  calendar's window; any other query reads the fact's, and gets exactly the value the view without
  calendar rows gives.

So grouped by a dimension that is not the calendar's the calendar rows change no value of these
measures. The measure keeps its stated difference (``stated_differences.window_difference``): its
value is Power BI's when grouped by ``o``. Pure functions over the view spec; no I/O.
"""

from __future__ import annotations

import copy

from . import window_specs
from .data_classes import MetricViewSpec, TranslationResult
from .stated_differences import window_difference

CALENDAR_SUFFIX = "_calendar_rows"
FACT_SUFFIX = "_fact_rows"
FACT_DIMENSION_PREFIX = "kasal_fact_"
_FACT_DIMENSION_COMMENT = (
    "{order} on the fact's rows, NULL on the calendar's rows without facts: the order of the "
    "prior-year and previous-period windows when a query does not read one {order} (internal)"
)


def _guardable(measure: TranslationResult) -> str:
    """The order dimension of a measure whose window shifts by an offset over one dimension; ""
    for any other measure."""
    window = measure.window_spec
    if not window_specs.is_offset(window):
        return ""
    names = set(window_specs.orders(window))
    if len(names) != 1:
        return ""
    return names.pop()


def _helper(
    measure: TranslationResult,
    suffix: str,
    window: dict | list[dict] | None,
    label: str,
) -> TranslationResult:
    host = measure.helper_of or measure.original_name or measure.measure_name
    return TranslationResult(
        measure_name=f"{measure.measure_name}{suffix}",
        original_name=f"{measure.original_name or measure.measure_name} ({label})",
        sql_expr=measure.sql_expr,
        is_translatable=True,
        skip_reason="",
        dax_expression=measure.dax_expression,
        confidence=measure.confidence,
        category="calendar_rows_helper",
        window_spec=window,
        helper_of=host,
    )


def _fact_window(
    window: dict | list[dict] | None, fact_dimension: str
) -> dict | list[dict] | None:
    moved = copy.deepcopy(window)
    for spec in window_specs.specs(moved):
        spec["order"] = fact_dimension
    return moved


def guard_offset_windows(spec: MetricViewSpec) -> list[str]:
    """Give every offset window of a view with calendar rows its two helpers and the choice
    between them (see the module docstring). Returns the measures changed."""
    exprs = {str(d.get("name")): str(d.get("expr") or "") for d in spec.dimensions}
    taken = {m.measure_name for m in [*spec.measures, *spec.untranslatable]}
    changed: list[str] = []
    added: list[TranslationResult] = []
    for measure in list(spec.measures):
        order = _guardable(measure)
        expr = exprs.get(order, "")
        calendar_name = f"{measure.measure_name}{CALENDAR_SUFFIX}"
        fact_name = f"{measure.measure_name}{FACT_SUFFIX}"
        if not expr or not measure.sql_expr or {calendar_name, fact_name} & taken:
            continue
        fact_dimension = f"{FACT_DIMENSION_PREFIX}{order}"
        if fact_dimension not in exprs:
            spec.dimensions.append(
                {
                    "name": fact_dimension,
                    "expr": f"CASE WHEN source._kasal_fact_row = 1 THEN {expr} END",
                    "comment": _FACT_DIMENSION_COMMENT.format(order=order),
                }
            )
            exprs[fact_dimension] = expr
        window = measure.window_spec
        added += [
            _helper(measure, CALENDAR_SUFFIX, copy.deepcopy(window), "per period"),
            _helper(
                measure, FACT_SUFFIX, _fact_window(window, fact_dimension), "fact rows"
            ),
        ]
        taken |= {calendar_name, fact_name}
        if not measure.stated_difference:
            measure.stated_difference = window_difference(window)
        measure.sql_expr = (
            f"CASE WHEN MIN({expr}) = MAX({expr}) THEN MEASURE({calendar_name}) "
            f"ELSE MEASURE({fact_name}) END"
        )
        measure.window_spec = None
        changed.append(measure.measure_name)
    # The helpers before the measures that read them.
    spec.measures[:0] = added
    return changed
