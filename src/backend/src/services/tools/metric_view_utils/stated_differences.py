"""Where a translated measure differs from its Power BI measure, as the measure states it (``stated_difference``).

A measure whose value can differ from Power BI's says so in its comment and in the per-measure output the
benchmark reads. Three kinds of measure carry it:

* a rank over a dimension, and a measure that reads one (``static_ranks.py``);
* a what-if parameter fixed at a value (``what_if_mode`` ``constant``; ``what_if_values.py``);
* a window that is correct only at its grain: a to-date total and a previous-period or prior-year value
  (``window_specs.py``). Their texts are written by ``yaml_measure_render._window_caveat``; the field here
  is set from the same predicates, so the comment and the record agree.

A window caveat that says how to read a value (context removed, semi-additive) is not a difference from
Power BI: the value is the one Power BI gives, read at its grain. It carries no ``stated_difference``.
"""

from __future__ import annotations

from collections.abc import Mapping

from . import window_specs
from .data_classes import MetricViewSpec, TranslationResult

#: A what-if parameter fixed at its value: the measure reads a number Power BI reads from a slicer.
FIXED_TEXT = "fixed at {value}; not interactive"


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
            measure.stated_difference = window_difference(measure.window_spec)


def already_stated(measure: TranslationResult) -> bool:
    """Whether the comment already carries the measure's difference (a window caveat or a what-if note)."""
    return bool(window_difference(measure.window_spec)) or bool(measure.what_if_note)


def comment_suffix(measure: TranslationResult) -> str:
    """The comment text of a stated difference the comment does not yet carry; "" otherwise."""
    if not measure.stated_difference or already_stated(measure):
        return ""
    return f" · stated difference: {measure.stated_difference}"
