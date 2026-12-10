"""Measures the YAML writer leaves out are reported, not lost.

The writer (``yaml_emitter.emit_yaml``) works on a copy of a view's specification and drops
what would not deploy: a measure on a column the fact does not have, a window whose order
dimension is not in the view. The pipeline's results are built from the specification, not
from the copy, so such a measure was counted as translated, was in no view, and was in no list
of open measures either.

``report_unemitted`` writes each view once, and moves every translated Power BI measure that
is not in the written view to the view's untranslated list, with the reason.

No I/O.
"""

from __future__ import annotations

import re
from collections.abc import Callable

import yaml

from . import window_specs
from .data_classes import MetricViewSpec, TranslationResult
from .placeholder_sql import placeholder_reason

NOT_WRITTEN = (
    "not written to the view: a column, join or dimension it reads is not in the view"
)


_MEASURE_CALL = re.compile(r"\bMEASURE\s*\(\s*`?(\w+)`?\s*\)", re.IGNORECASE)


def _unwritten_dependency(
    measure: TranslationResult, spec: MetricViewSpec, written: set[str]
) -> str:
    """The Power BI name of the first measure the SQL calls that the view does not have; ""
    when it calls none."""
    have = {name.lower() for name in written}
    for name in _MEASURE_CALL.findall(str(measure.sql_expr or "")):
        if name.lower() in have:
            continue
        for other in [*spec.untranslatable, *spec.measures]:
            if other.measure_name.lower() == name.lower() and other.original_name:
                return str(other.original_name)
        return str(name)
    return ""


def _reason(
    measure: TranslationResult,
    dimensions: set[str],
    spec: MetricViewSpec | None = None,
    written: set[str] | None = None,
) -> str:
    placeholder = placeholder_reason(measure.sql_expr)
    if placeholder:
        return placeholder
    if spec is not None and written is not None:
        dependency = _unwritten_dependency(measure, spec, written)
        if dependency:
            return f"depends on [{dependency}], which is not translated"
    window = measure.window_spec
    missing = [o for o in window_specs.orders(window) if o not in dimensions]
    if missing:
        kind = "prior year: " if window_specs.is_offset(window) else ""
        return (
            f"{kind}the view has no dimension {missing[0]} for the window to order by"
        )
    return NOT_WRITTEN


def unwritten_reason(
    measure: TranslationResult,
    dimensions: set[str],
    spec: MetricViewSpec,
    written: set[str],
) -> str:
    """Why the writer leaves ``measure`` out of the view whose written measures are
    ``written`` and dimensions ``dimensions``."""
    return _reason(measure, dimensions, spec, written)


def _written(text: str) -> tuple[set[str], set[str]] | None:
    """The measure and dimension names of a written view, None when it cannot be read."""
    if not text.strip():
        return set(), set()
    try:
        view = yaml.safe_load(text)
    except yaml.YAMLError:
        return None
    if not isinstance(view, dict):
        return None
    names = [
        {
            str(item.get("name"))
            for item in view.get(key) or []
            if isinstance(item, dict)
        }
        for key in ("measures", "dimensions")
    ]
    return names[0], names[1]


def report_unemitted(
    specs: dict[str, MetricViewSpec],
    write: Callable[[str, MetricViewSpec], str],
) -> dict[str, list[str]]:
    """Move the Power BI measures ``write(key, spec)`` leaves out of a view to
    ``spec.untranslatable``. Returns the moved measure names per view. Column sums (no
    DAX) are not Power BI measures and are left as they are."""
    moved: dict[str, list[str]] = {}
    for key, spec in specs.items():
        candidates = [m for m in spec.measures if m.dax_expression and m.sql_expr]
        if not candidates:
            continue
        written = _written(write(key, spec))
        if written is None:
            continue
        measures, dimensions = written
        for measure in candidates:
            if measure.measure_name in measures:
                continue
            measure.skip_reason = _reason(measure, dimensions, spec, measures)
            measure.is_translatable = False
            measure.sql_expr = None
            measure.window_spec = None
            spec.measures.remove(measure)
            spec.untranslatable.append(measure)
            moved.setdefault(key, []).append(measure.measure_name)
    return moved
