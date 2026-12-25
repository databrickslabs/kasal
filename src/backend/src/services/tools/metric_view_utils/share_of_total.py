"""A share of a total: ``DIVIDE([M], CALCULATE([M], ALL(Dim[col])))`` as a ratio of the view's
measure and a helper measure that is ``M`` over the whole of the removed dimension.

The removal is a ``range: all`` window of the helper (``context_removal``), so the helper ignores
the query's grouping and filter on the dimension, as the denominator of the DAX does. The ratio is
then ``MEASURE(m) / NULLIF(MEASURE(m_all), 0)``: DAX ``DIVIDE`` gives BLANK for a zero denominator,
and the NULLIF gives NULL for it. A removal the view cannot place (a derived dimension reads the
column, the table has no dimension in the view) is not translated, with the reason of the window.

The helper is marked ``helper_of`` the ratio, so reconciliation does not compare it on its own (see
``prior_year.py``). Pure functions over the view spec: no I/O.
"""

from __future__ import annotations

import re
from collections.abc import Mapping

from . import context_removal as cr
from .data_classes import MetricViewSpec, TranslationResult
from .utils import to_snake_case

_SHARE = re.compile(
    r"^\s*DIVIDE\s*\(\s*\[\s*([^\]]+?)\s*\]\s*,\s*CALCULATE\s*\(\s*\[\s*([^\]]+?)\s*\]\s*,"
    r"(.*)\)\s*\)\s*$",
    re.IGNORECASE | re.DOTALL,
)


def share_parts(dax: str | None) -> tuple[str, list[dict]] | None:
    """``(name of M, removed targets)`` when the DAX is ``DIVIDE([M], CALCULATE([M], <removals>))``
    with no row filter left in the CALCULATE; None for any other DAX."""
    match = _SHARE.match(dax or "")
    if match is None:
        return None
    numerator, denominator, filters = match.group(1), match.group(2), match.group(3)
    if numerator.strip().lower() != denominator.strip().lower():
        return None
    split = cr.split_removals(filters)
    if split is None:
        return None
    kept, removed = split
    if kept or not removed:
        return None
    return numerator, removed


def _base_measure(spec: MetricViewSpec, name: str) -> TranslationResult | None:
    """The view's translated measure of ``name``, when it is one plain aggregate with no window:
    the only shape a window can be placed on (``context_removal._leaf_reason``)."""
    snake = to_snake_case(name)
    for measure in spec.measures:
        # A base measure (a column the view sums) is named by its column, not its DAX name.
        if (
            measure.measure_name != snake
            and (measure.original_name or "").strip().lower() != name.strip().lower()
        ):
            continue
        if measure.window_spec or measure.removed_context or measure.helper_of:
            return None
        if not measure.is_translatable or not cr.single_aggregate(measure.sql_expr):
            return None
        return measure
    return None


def _windows(spec: MetricViewSpec, removed: list[dict]) -> list[dict] | None:
    """The ``range: all`` windows of the removed targets, None when one cannot be placed or the
    view has no dimension the removal changes (then the ratio is 1 and is not a share).
    """
    windows: list[dict] = []
    for target in removed:
        found = cr.dimensions_for(spec, target)
        if isinstance(found, str) or not found:
            return None
        for name in found:
            if name not in [w["order"] for w in windows]:
                windows.append({"order": name, "range": "all"})
    return windows


def _add_one(spec: MetricViewSpec) -> bool:
    changed = False
    for measure in list(spec.untranslatable):
        parts = share_parts(measure.dax_expression)
        if parts is None:
            continue
        base = _base_measure(spec, parts[0])
        if base is None:
            continue
        windows = _windows(spec, parts[1])
        if windows is None:
            continue
        helper_name = f"{base.measure_name}_all"
        taken = {m.measure_name for m in [*spec.measures, *spec.untranslatable]}
        if helper_name in taken:
            continue
        helper = TranslationResult(
            measure_name=helper_name,
            original_name=f"{base.original_name} (all)",
            sql_expr=base.sql_expr,
            is_translatable=True,
            skip_reason="",
            dax_expression=f"CALCULATE([{base.original_name}], <removal>)",
            confidence="high",
            category="share_helper",
            window_spec=windows,
            helper_of=measure.original_name,
        )
        measure.sql_expr = (
            f"MEASURE({base.measure_name}) / NULLIF(MEASURE({helper_name}), 0)"
        )
        measure.is_translatable = True
        measure.skip_reason = ""
        measure.category = "share_of_total"
        spec.untranslatable.remove(measure)
        spec.measures.extend([helper, measure])
        changed = True
    return changed


def add_share_helpers(specs: Mapping[str, MetricViewSpec]) -> list[str]:
    """Translate each share of a total whose removal the views place, adding its helper measure.
    Returns the views that changed (their comments are rebuilt by the caller)."""
    return sorted(key for key, spec in specs.items() if _add_one(spec))
