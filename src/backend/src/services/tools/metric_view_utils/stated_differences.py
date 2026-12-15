"""Where a translated measure differs from its Power BI measure, as the measure states it (``stated_difference``).

A measure whose value can differ from Power BI's says so in its comment and in the per-measure output the
benchmark reads. Three kinds of measure carry it:

* a rank over a dimension, and a measure that reads one (``static_ranks.py``);
* a what-if parameter fixed at a value (``what_if_mode`` ``constant``; ``what_if_values.py``);
* a window that is correct only at its grain: a to-date total and a previous-period or prior-year value
  (``window_specs.py``). Their texts are written by ``yaml_measure_render._window_caveat``; the field here
  is set from the same predicates, so the comment and the record agree;
* a CALCULATE filter that replaces the query's filter on a dimension of the view, where no window over
  that dimension could be placed (``replacing_filters.py``): grouped by the dimension the view shows the
  value only where it matches. The comment carries ``replacing_filters.caveat_text``;
* a plain ``/`` whose denominator can be zero (``division_difference``): Power BI gives Infinity (NaN
  for 0/0) where the view gives blank, so the value differs on such a group;
* a selection measure (option ``selection_measures``): a slicer read as a view parameter, or a switch
  on the query's filters at its grand-total branch or behind a parameter. The text starts with
  ``selection: `` and is set where the measure is translated (``slicer_parameters``); a measure that
  reads one carries it too (``selection_measures.inherit_differences``).

A measure that reads a measure with a stated difference, by any arithmetic (``[A PY] - [B PY]``
in its DAX, ``MEASURE(a_py)`` in its SQL, at any depth), carries it too as ``through [Name]: <its
text>`` (``inherit``): a sum of prior-year measures is a prior-year value with the same envelope,
and must not be counted exact. Selection differences are carried by
``selection_measures.inherit_differences``, which runs after this pass.

A window caveat that says how to read a value (context removed, semi-additive) is not a difference from
Power BI: the value is the one Power BI gives, read at its grain. It carries no ``stated_difference``.
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Mapping

from . import window_specs
from .data_classes import MetricViewSpec, TranslationResult
from .dax_var_chain import code_text
from .replacing_filters import replacing_filter
from .selection_grouping import PREFIX as SELECTION_PREFIX

#: A what-if parameter fixed at its value: the measure reads a number Power BI reads from a slicer.
FIXED_TEXT = "fixed at {value}; not interactive"


#: A replacing filter the view intersects with the query's filter (no window over the dimension).
REPLACING_PREFIX = "replacing filter: "


def replacing_difference(spec: MetricViewSpec, measure: TranslationResult) -> str:
    """The stated difference of a measure whose CALCULATE filter replaces the query's filter on a
    dimension of the view and is not placed by a ``range: all`` window over it; "" otherwise. The
    conditions are those of the comment's caveat (``yaml_measure_render``), whichever translator
    (a rule or the LLM) wrote the SQL."""
    if measure.keep_filters:
        return ""
    found = replacing_filter(spec, measure.dax_expression or "")
    if found is None or window_specs.covers_all(measure.window_spec, found.dimensions):
        return ""
    dims = " or ".join(found.dimensions)
    return (
        f"{REPLACING_PREFIX}grouped or filtered by {dims}, Power BI shows the value on every "
        f"row; this view shows it only where {dims} matches"
    )


def window_difference(window: object) -> str:
    """The stated difference of a window, or "" when the window is not a difference from Power BI. The
    branches mirror ``yaml_measure_render._window_caveat`` in its order."""
    found = window_specs.specs(window)
    if not found or window_specs.only_all(window):
        return ""
    if window_specs.is_cumulative(window):
        order = window_specs.orders(window)[0]
        return (
            f"to-date total: correct only when grouped by {order}; grouped by a coarser period it "
            "is not the to-date value"
        )
    if window_specs.is_offset(window):
        spec = found[0]
        order, offset = str(spec.get("order", "period")), str(spec.get("offset"))
        if offset in {"-1 year", "-1000", "-100"}:
            return f"prior year: correct only when grouped by {order} and by no other time dimension"
        return (
            f"previous period: correct only when grouped by {order} and by no other time dimension; "
            "grouped by a coarser period it is not the previous period"
        )
    return ""


#: A plain ``/`` (not DIVIDE) whose denominator can be zero: DAX gives Infinity (NaN for 0/0), the view NULL.
DIVISION_TEXT = (
    "division by zero: Power BI gives Infinity (NaN for 0/0), this view gives blank"
)

_DAX_COMMENT_TEXT = re.compile(r"//[^\n]*|/\*.*?\*/", re.DOTALL)
_NONZERO_LITERAL_AFTER = re.compile(r"\s*\(?\s*(\d+(?:\.\d+)?)\s*\)?(?![\w.\[(])")


def division_difference(dax: str | None) -> str:
    """The stated difference of a plain ``/`` in ``dax`` whose denominator is not a non-zero literal
    (``x / 100`` cannot be zero); "" when there is none. Quoted names, strings and [bracketed] column
    names are not operators, and comments are skipped."""
    text = _DAX_COMMENT_TEXT.sub(" ", dax or "")
    code = code_text(text)
    for match in re.finditer(r"/", code):
        literal = _NONZERO_LITERAL_AFTER.match(code, match.end())
        if literal and float(literal.group(1)) != 0:
            continue
        return DIVISION_TEXT
    return ""


def apply(specs: Mapping[str, MetricViewSpec]) -> None:
    """Set the window, replacing-filter and division differences on the translated measures of every
    view. A difference another pass set (a rank, a fixed what-if value) is kept."""
    for spec in specs.values():
        for measure in spec.measures:
            if measure.stated_difference:
                continue
            parts = (
                window_difference(measure.window_spec),
                replacing_difference(spec, measure),
                division_difference(measure.dax_expression),
            )
            measure.stated_difference = "; ".join(part for part in parts if part)


def already_stated(measure: TranslationResult) -> bool:
    """Whether the comment already carries the measure's difference (a window caveat or a what-if note)."""
    return (
        bool(window_difference(measure.window_spec))
        or bool(measure.what_if_note)
        or measure.stated_difference.startswith(REPLACING_PREFIX)
    )


def comment_suffix(measure: TranslationResult) -> str:
    """The comment text of a stated difference the comment does not yet carry; "" otherwise."""
    if not measure.stated_difference or already_stated(measure):
        return ""
    return f" · stated difference: {measure.stated_difference}"


_DAX_REF = re.compile(r"\[([^\]]+)\]")
_SQL_MEASURE = re.compile(r"\bMEASURE\s*\(\s*`?(\w+)`?\s*\)", re.IGNORECASE)
_THROUGH = "through ["


def view_names(measures: Iterable[TranslationResult]) -> dict[str, str]:
    """View measure name -> Power BI name, both lower case (for ``reads``)."""
    return {
        m.measure_name.lower(): str(m.original_name or m.measure_name).lower()
        for m in measures
    }


def reads(measure: TranslationResult, by_view_name: Mapping[str, str]) -> set[str]:
    """Lower-case Power BI names of the measures ``measure`` reads: ``[Name]`` in its DAX and
    ``MEASURE(name)`` in its SQL (``by_view_name``: view name -> Power BI name, both lower).
    """
    found = {
        ref.strip().lower() for ref in _DAX_REF.findall(measure.dax_expression or "")
    }
    for ref in _SQL_MEASURE.findall(measure.sql_expr or ""):
        name = by_view_name.get(ref.lower())
        if name:
            found.add(name)
    found.discard(str(measure.original_name or "").lower())
    return found


def inherit(specs: Mapping[str, MetricViewSpec]) -> list[str]:
    """A translated measure that reads (transitively, across views) a measure with a stated
    difference carries it, after its own, as ``through [Name]: <text>`` (each root once, never
    nested). Selection differences are left to ``selection_measures.inherit_differences``.
    Returns the views whose measures changed."""
    measures = [(key, m) for key, spec in specs.items() for m in spec.measures]
    by_view_name = view_names(m for _, m in measures)
    # Lower-case Power BI name -> the differences it carries at the root: (name, own text).
    roots: dict[str, list[tuple[str, str]]] = {
        str(m.original_name or m.measure_name).lower(): [
            (str(m.original_name or m.measure_name), m.stated_difference)
        ]
        for _, m in measures
        if m.stated_difference and not m.stated_difference.startswith(SELECTION_PREFIX)
    }
    changed: set[str] = set()
    while roots:
        grown = False
        for key, measure in measures:
            original = str(measure.original_name or measure.measure_name).lower()
            if original in roots or measure.helper_of:
                continue
            bases = sorted(ref for ref in reads(measure, by_view_name) if ref in roots)
            if not bases:
                continue
            own = measure.stated_difference
            found = list(dict.fromkeys(root for base in bases for root in roots[base]))
            roots[original] = found
            grown = True
            # A difference the measure already states (its own window, read through its
            # helpers) is not repeated.
            new = [(name, text) for name, text in found if text not in own]
            if not new:
                continue
            text = "; ".join(f"{_THROUGH}{name}]: {diff}" for name, diff in new)
            measure.stated_difference = f"{own}; {text}" if own else text
            changed.add(key)
        if not grown:
            break
    return sorted(changed)
