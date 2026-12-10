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
* a selection measure (option ``selection_measures``): a slicer read as a view parameter, or a switch
  on the query's filters at its grand-total branch or behind a parameter. The text starts with
  ``selection: `` and is set where the measure is translated (``slicer_parameters``); a measure that
  reads one carries it too (``selection_measures.inherit_differences``).

A window caveat that says how to read a value (context removed, semi-additive) is not a difference from
Power BI: the value is the one Power BI gives, read at its grain. It carries no ``stated_difference``.
"""

from __future__ import annotations

from collections.abc import Mapping

from . import window_specs
from .data_classes import MetricViewSpec, TranslationResult
from .replacing_filters import replacing_filter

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
            return (
                f"prior year: correct only when grouped by {order} and by no other time dimension"
            )
        return (
            f"previous period: correct only when grouped by {order} and by no other time dimension; "
            "grouped by a coarser period it is not the previous period"
        )
    return ""


def apply(specs: Mapping[str, MetricViewSpec]) -> None:
    """Set the window differences on the translated measures of every view. A difference another pass
    set (a rank, a fixed what-if value) is kept."""
    for spec in specs.values():
        for measure in spec.measures:
            if measure.stated_difference:
                continue
            measure.stated_difference = window_difference(
                measure.window_spec
            ) or replacing_difference(spec, measure)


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
