"""Prior-year and period measures in the metric view pipeline.

A metric view has the time shift as a window on a measure. A prior-year measure::

    - name: sales_py
      expr: MEASURE(sales)
      window:
        - order: fiscper_key
          range: current
          offset: -1000
          semiadditive: last

Three steps, around the translation the pipeline already does:

1. ``take_out_shifts`` (before allocation): every prior-year measure gets the DAX of the
   calculation it shifts (``prior_year_dax.unshifted``). From here on it is an ordinary measure:
   it is homed on the fact its columns are on and translated by the rules or the LLM.
2. ``follow_base_measures`` (after allocation): the prior year of one other measure lives on
   the table that measure lives on.
3. ``add_windows`` (after the tables are processed): each translated prior-year measure gets
   the window, the view gets the dimension the window orders by, and the measure gets its
   original DAX back.

A period measure (``prior_year_dax``) is the same kind of window:

- one month, quarter or year back (``DATEADD``, ``PARALLELPERIOD``, ``PREVIOUSMONTH``): an
  offset on the month (``-1 month``, ``-3 month``; a year on the month uses ``-1 year``);
- a to-date total (``TOTALYTD`` / ``DATESQTD`` ...): two windows, cumulative over the month
  (or the day, for a month to date) and ``current`` over the year (quarter, month) it resets
  in. The reset is a window of its own, not a clause of the cumulative one; without it the
  total runs on across years.

Offsets are dated on the calendar, so the view gets ``<date>_month`` (and ``_quarter``,
``_year``, ``_day`` for to-date totals) as ``DATE_TRUNC`` of the calendar date.

The window orders by a number or a date, so the view needs one of:

- a period column whose values are year-first keys (``fiscper`` YYYYPPP, ``calmonth`` YYYYMM;
  more with ``prior_year_period_steps`` in the pipeline config): the view gets ``<period>_key``
  (the period as a number), and one year back is 1000 (or 100) keys back;
- the calendar the DAX shifts on, joined: the view gets ``<date>_month`` (the month of the
  calendar's date), and one year back is ``-1 year``. The join is the one the pipeline
  config declares (``join_key_map``), or one built from the model's relationships whose key
  is the shifted column.

A prior-year measure in a view with neither is not emitted (with the reason). Queried, a
prior-year measure returns a value when the query groups by that dimension and by no other
time dimension: the window moves along it and keeps every other grouped value fixed.

``prior_year_measures: false`` in the pipeline config turns all of this off.
"""

from __future__ import annotations

import re
from collections.abc import Mapping

import copy

from .calendar_match import limit_to_matched_rows
from .data_classes import MetricViewSpec, TranslationResult
from .measure_allocator import (
    extract_column_refs,
    extract_measure_refs,
    measure_home,
    move_measure_home,
)
from .dimension_tables import TABLE_COLUMN
from .prior_year_dax import refusal, unshifted

MARK = "_prior_year"
# Mapping key on an entry whose time intelligence is refused: the reason it is not a window.
REFUSED = "_time_intel_refused"
# Mapping key on a helper measure (prior_year_mixed.py): the Power BI measure it shifts.
HELPER_OF = "_prior_year_helper_of"
# Year-first period keys, and how many keys one year is.
PERIOD_STEPS: dict[str, int] = {
    "fiscper": 1000,
    "calmonth": 100,
    "yearmonth": 100,
    "year_month": 100,
}
_MEASURE_REF = re.compile(r"\bMEASURE\(\s*`?(\w+)`?\s*\)", re.IGNORECASE)


def enabled(config: Mapping[str, object]) -> bool:
    return config.get("prior_year_measures") is not False


def take_out_shifts(mapping: list[dict], config: Mapping[str, object]) -> int:
    """Give every prior-year measure the DAX of what it shifts; the original and the calendar
    stay under ``MARK``. Time intelligence no window can stand for is marked ``REFUSED``
    (its measure is reported, not translated). Returns how many measures were changed."""
    if not enabled(config):
        return 0
    changed = 0
    for entry in mapping:
        dax = entry.get("dax_expression")
        found = unshifted(dax)
        if found is None:
            reason = refusal(dax)
            if reason:
                entry[REFUSED] = reason
            continue
        entry[MARK] = {
            "dax": dax,
            "calendar": found.calendar,
            "column": found.column,
            "months": found.months,
            "reset": found.reset,
            "helper_of": entry.get(HELPER_OF),
        }
        entry["dax_expression"] = found.dax
        changed += 1
    return changed


def _key(name: object) -> str:
    return re.sub(r"\s+", "", str(name or "")).lower()


def follow_base_measures(mapping: list[dict]) -> None:
    """The prior year of one other measure (``[Sales]`` one year back) is homed where that
    measure is: only there can it be written as ``MEASURE(sales)``."""
    by_name = {
        _key(entry.get(field)): entry
        for entry in mapping
        for field in ("measure_name", "original_name")
        if entry.get(field)
    }
    for entry in mapping:
        if MARK not in entry:
            continue
        dax = str(entry.get("dax_expression") or "")
        references = extract_measure_refs(dax)
        if len(references) != 1 or extract_column_refs(dax):
            continue
        base = by_name.get(next(iter(references)))
        home = measure_home(base) if base is not None and base is not entry else None
        if home and home != measure_home(entry):
            move_measure_home(entry, home)


def _period_dimension(
    spec: MetricViewSpec, steps: Mapping[str, int]
) -> tuple[dict, int] | None:
    by_name = {str(d.get("name") or "").lower(): d for d in spec.dimensions}
    known = {str(c).lower() for c in spec.fact_columns}
    for name, step in steps.items():
        dimension = by_name.get(name.lower())
        if (
            dimension is None
            or not dimension.get("expr")
            or dimension.get(TABLE_COLUMN)
        ):
            continue
        # A period the fact is known not to have is not emitted (a phantom dimension).
        read = re.findall(r"\bsource\.`?(\w+)`?", str(dimension["expr"]))
        if known and any(column.lower() not in known for column in read):
            continue
        return dimension, step
    return None


def _loose(name: object) -> str:
    return re.sub(r"[^a-z0-9]", "", str(name).lower())


def _calendar_date(
    spec: MetricViewSpec, info: Mapping[str, object], config: Mapping[str, object]
) -> str:
    """``alias.column`` of the shift's calendar date in this view, "" when the view does not
    join that calendar or the column's name there is not known."""
    joined = config.get("join_key_map")
    entry = joined.get(info.get("calendar")) if isinstance(joined, Mapping) else None
    if not isinstance(entry, Mapping):
        return _relationship_calendar_date(spec, info)
    alias = str(entry.get("alias") or "")
    if not alias or not any(j.get("name") == alias for j in spec.joins):
        return ""
    wanted = _loose(info.get("column"))
    columns = [entry.get("dim_key"), *(entry.get("dim_columns") or [])]
    for column in columns:
        if column and _loose(column) == wanted:
            return f"{alias}.{column}"
    return ""


def _relationship_calendar_date(
    spec: MetricViewSpec, info: Mapping[str, object]
) -> str:
    """``alias.column`` when the view joins the shift's calendar on the shifted column
    itself, by a join the generator built from the model's relationships (no
    ``join_key_map`` entry). Only the join's own key is taken: it is the one calendar
    column the view is known to have."""
    calendar, wanted = _loose(info.get("calendar")), _loose(info.get("column"))
    if not calendar or not wanted:
        return ""
    for join in spec.joins:
        alias = str(join.get("name") or "")
        if _loose(alias) != calendar:
            continue
        on = str(join.get("join_on") or join.get("on") or "")
        for column in re.findall(rf"\b{re.escape(alias)}\.`?(\w+)`?", on):
            if _loose(column) == wanted:
                return f"{alias}.{column}"
    return ""


def _free_name(spec: MetricViewSpec, wanted: str, expr: str) -> str:
    """``wanted``, or a variant no other dimension or measure of the view has."""
    taken = {str(d.get("name")): str(d.get("expr")) for d in spec.dimensions}
    taken.update({m.measure_name: "" for m in spec.measures})
    name = wanted
    while name in taken and taken[name] != expr:
        name += "_py"
    return name


TO_DATE_TEXT = (
    "Period of the calendar date, for to-date measures (year, quarter or month to date): "
    "they reset in it. Group by the month (or the day, for a month to date), and by no "
    "coarser time dimension."
)


def _months(info: Mapping[str, object]) -> int:
    return int(str(info.get("months", -12)))


def _offset(order: str, offset: object) -> dict:
    return {
        "order": order,
        "range": "current",
        "offset": offset,
        "semiadditive": "last",
    }


class _Order:
    """The dimensions a view's period windows order by: found once per calendar and shift,
    and added to the view when the first measure needs them."""

    def __init__(self, spec: MetricViewSpec, config: Mapping[str, object]) -> None:
        self.spec = spec
        self.config = config
        self._found: dict[tuple[str, int, str], dict | list[dict] | None] = {}

    def _add(self, after: dict | None, wanted: str, expr: str, text: str) -> str:
        name = _free_name(self.spec, wanted, expr)
        if not any(d.get("name") == name for d in self.spec.dimensions):
            dimension = {"name": name, "expr": expr, "comment": text}
            at = (
                self.spec.dimensions.index(after) + 1
                if after is not None
                else len(self.spec.dimensions)
            )
            self.spec.dimensions.insert(at, dimension)
        return name

    def for_shift(self, info: Mapping[str, object]) -> dict | list[dict] | None:
        """The window (a spec, or the two of a to-date total) for a shift on ``info``'s
        calendar, None when the view has nothing a window can order by. A copy: each measure
        owns its window."""
        key = (str(info.get("calendar")), _months(info), str(info.get("reset") or ""))
        if key not in self._found:
            self._found[key] = self._find(info)
        return copy.deepcopy(self._found[key])

    def _find(self, info: Mapping[str, object]) -> dict | list[dict] | None:
        reset = str(info.get("reset") or "")
        date = _calendar_date(self.spec, info, self.config)
        # The shift must be on the calendar's date: a column the view joins as the calendar's
        # date, or one named as a date. Any other column (``DATEADD(Fact[amount], ...)``) is
        # not a step in time that a window can stand for, whatever period the view has.
        if not date and not _is_date_column(info):
            return None
        if _months(info) == -12 and not reset:
            period = self._period_window()
            if period is not None:
                return period
        if not date:
            return None
        base = date.split(".", 1)[1]
        if reset:
            return self._to_date(date, base, reset)
        month = self._month(date, base)
        if _months(info) == -12:
            return _offset(month, "-1 year")
        return _offset(month, f"{_months(info)} month")

    def _period_window(self) -> dict | None:
        """The window on a year-first period key (``fiscper``, ``calmonth``): one year back is
        one step of the key, so only a year is taken this way."""
        configured = self.config.get("prior_year_period_steps")
        steps = {**PERIOD_STEPS}
        if isinstance(configured, Mapping):
            steps.update({str(k): int(v) for k, v in configured.items()})
        period = _period_dimension(self.spec, steps)
        if period is None:
            return None
        dimension, step = period
        name = self._add(
            dimension,
            f"{dimension['name']}_key",
            f"TRY_CAST({dimension['expr']} AS INT)",
            f"{dimension['name']} as a number. Prior-year measures are read by it: group by "
            f"it, and by no other time dimension.",
        )
        return _offset(name, -step)

    def _month(self, date: str, base: str) -> str:
        return self._add(
            None,
            f"{base}_month",
            f"DATE_TRUNC('MONTH', TRY_CAST({date} AS DATE))",
            "Month of the calendar date. Prior-year and previous-period measures are read by "
            "it: group by it, and by no other time dimension.",
        )

    def _to_date(self, date: str, base: str, reset: str) -> list[dict]:
        """Cumulative over the month (the day, for a month to date), and ``current`` over the
        year, quarter or month it resets in."""
        month = self._month(date, base)
        if reset == "month":
            day = self._add(
                None,
                f"{base}_day",
                f"DATE_TRUNC('DAY', TRY_CAST({date} AS DATE))",
                TO_DATE_TEXT,
            )
            return [
                {"order": day, "range": "cumulative"},
                {"order": month, "range": "current"},
            ]
        within = self._add(
            None,
            f"{base}_{reset}",
            f"DATE_TRUNC('{reset.upper()}', TRY_CAST({date} AS DATE))",
            TO_DATE_TEXT,
        )
        return [
            {"order": month, "range": "cumulative"},
            {"order": within, "range": "current"},
        ]


def _demote(spec: MetricViewSpec, measure: TranslationResult, reason: str) -> None:
    measure.is_translatable = False
    measure.sql_expr = None
    measure.window_spec = None
    measure.skip_reason = reason
    spec.measures.remove(measure)
    spec.untranslatable.append(measure)


def _demote_dependents(spec: MetricViewSpec, gone: set[str]) -> None:
    """A measure that reads a measure the view no longer has goes with it."""
    while True:
        dependents = [
            m
            for m in spec.measures
            if gone & {n.lower() for n in _MEASURE_REF.findall(str(m.sql_expr or ""))}
        ]
        if not dependents:
            return
        for measure in dependents:
            gone.add(measure.measure_name.lower())
            _demote(
                spec,
                measure,
                "uses a prior-year measure that is not in this view "
                "(the view has no period a window can order by)",
            )


_DATE_COLUMN = re.compile(r"date|^dt$|_dt$|^day$", re.IGNORECASE)


def _is_date_column(info: Mapping[str, object]) -> bool:
    """Whether the shift's column is named as a date (``Date``, ``OrderDate``, ``DateKey``)."""
    return _DATE_COLUMN.search(str(info.get("column") or "")) is not None


def _no_window_reason(measure: TranslationResult, info: Mapping[str, object]) -> str:
    if measure.window_spec:
        return "prior year of a measure that is a window already"
    if not _is_date_column(info):
        return (
            f"time intelligence on {info.get('calendar')}.{info.get('column')}, which is "
            "not a date column: a window steps back through the calendar's dates, so it "
            "cannot stand for a shift on any other column"
        )
    if str(info.get("reset") or ""):
        return (
            "to-date total: the view has no date a window can order by "
            "(the date's calendar must be joined to the view)"
        )
    return (
        "prior year: the view has no period a window can order by "
        "(a fiscper / calmonth column, or the measure's calendar joined)"
    )


def _base_of_window(
    spec: MetricViewSpec, info: Mapping[str, object]
) -> TranslationResult | None:
    """The measure of this view a window reads, when the measure without its shift is a bare
    reference to it (``[Sales]`` for ``[Sales PY]``): no column, no other measure. None
    otherwise."""
    shift = unshifted(str(info.get("dax") or ""))
    if shift is None:
        return None
    dax = shift.dax
    references = extract_measure_refs(dax)
    if len(references) != 1 or extract_column_refs(dax):
        return None
    wanted = next(iter(references))
    for candidate in spec.measures:
        if wanted in (_key(candidate.original_name), _key(candidate.measure_name)):
            return (
                candidate if candidate.is_translatable and candidate.sql_expr else None
            )
    return None


def _window_one_view(
    spec: MetricViewSpec,
    marked: Mapping[str, Mapping[str, object]],
    refused: Mapping[str, str],
    config: Mapping[str, object],
) -> list[str]:
    order = _Order(spec, config)
    windowed: list[str] = []
    gone: set[str] = set()
    placed: list[tuple[TranslationResult, Mapping[str, object]]] = []
    for measure in list(spec.measures):
        reason = refused.get(measure.original_name) or refused.get(measure.measure_name)
        if reason:
            gone.add(measure.measure_name.lower())
            _demote(spec, measure, reason)
            continue
        info = marked.get(measure.original_name)
        if info is None:
            continue
        measure.dax_expression = str(info["dax"])
        found = None if measure.window_spec else order.for_shift(info)
        if found is None:
            gone.add(measure.measure_name.lower())
            _demote(spec, measure, _no_window_reason(measure, info))
            continue
        measure.window_spec = found
        placed.append((measure, info))
        helper_of = info.get("helper_of")
        measure.helper_of = str(helper_of) if helper_of else None
        windowed.append(measure.measure_name)
    for measure in spec.untranslatable:
        reason = refused.get(measure.original_name) or refused.get(measure.measure_name)
        if reason:
            measure.skip_reason = reason
    _demote_dependents(spec, gone)
    # A window of one measure reads that measure: MEASURE(base), not the base's SQL again. Set
    # before the calendar limit below, which wraps the reads it is given.
    for measure, info in placed:
        if measure in spec.measures:
            base = _base_of_window(spec, info)
            if base is not None and base is not measure:
                measure.sql_expr = f"MEASURE({base.measure_name})"
    # Time intelligence filters the calendar: an unmatched fact row never counts. After every
    # window is placed, so a measure read through MEASURE() is known to be a window or not.
    for measure, info in placed:
        if measure in spec.measures:
            limit_to_matched_rows(spec, measure, _calendar_date(spec, info, config))
    for measure in spec.untranslatable:
        info = marked.get(measure.original_name)
        if info is not None:
            measure.dax_expression = str(info["dax"])
    return windowed


def add_windows(
    specs: Mapping[str, MetricViewSpec],
    mapping: list[dict],
    config: Mapping[str, object],
) -> dict[str, list[str]]:
    """Add the window to each translated prior-year measure and give every prior-year
    measure its original DAX back (in ``specs`` and in ``mapping``). Returns the measures
    that got a window, per view."""
    marked = {
        str(entry.get(field)): entry[MARK]
        for entry in mapping
        if MARK in entry
        for field in ("original_name", "measure_name")
        if entry.get(field)
    }
    refused = {
        str(entry.get(field)): str(entry[REFUSED])
        for entry in mapping
        if REFUSED in entry
        for field in ("original_name", "measure_name")
        if entry.get(field)
    }
    done: dict[str, list[str]] = {}
    if marked or refused:
        for key, spec in specs.items():
            windowed = _window_one_view(spec, marked, refused, config)
            if windowed:
                done[key] = windowed
    for entry in mapping:
        entry.pop(REFUSED, None)
        info = entry.pop(MARK, None)
        if info is not None:
            entry["dax_expression"] = info["dax"]
    return done
