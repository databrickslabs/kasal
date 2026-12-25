"""Measures that depend on the report's selection: the option ``selection_measures``.

``parameter`` (the default) translates three shapes into a parameterised metric view, each with a
``stated_difference`` that says under which query the value is Power BI's:

* a reader of a disconnected slicer table, ``SELECTEDVALUE(T[c] [, alt])``: a string parameter
  named from the column, default the alternate, else ``''`` for "nothing selected" (the measure
  reads ``NULLIF(<param>, '')``, BLANK); ``slicer_parameters.py``;
* a measure that chooses by the slicer value (``SWITCH(SELECTEDVALUE(Sel[Metric]), "A", [MA], ...)``):
  ``CASE <param> WHEN 'A' THEN ... ELSE <the DAX default> END``, the cases listed on the parameter;
* a switch on the query's filters (``ISFILTERED`` / ``HASONEVALUE`` / ``ISINSCOPE``):
  ``selection_grouping.py``.

``off`` leaves them all gaps. The old switch ``slicer_parameters`` (true / false) is read when
``selection_measures`` is not set.

A measure that reads one of these by arithmetic is translated once its base is
(``resolve_dependents``) and carries the base's difference (``inherit_differences``).
"""

from __future__ import annotations

import re
from collections.abc import Callable, Iterable, Mapping

from .data_classes import MetricViewSpec, TranslationResult
from .measure_arithmetic import DivideArgs, resolve_measure_arithmetic
from .selection_grouping import PREFIX
from .selection_readers import compose_comparison, held_equality

OPTION = "selection_measures"
LEGACY_OPTION = "slicer_parameters"
MODES = ("parameter", "off")
_TRUE_STRINGS = frozenset({"true", "1", "yes", "on"})
_FALSE_STRINGS = frozenset({"false", "0", "no"})
_REF = re.compile(r"\[([^\]]+)\]")


def _flag(raw: object) -> bool:
    if isinstance(raw, str):
        return raw.strip().lower() in _TRUE_STRINGS
    return bool(raw)


def selection_mode(config: Mapping[str, object] | None) -> str:
    """``parameter`` or ``off``. ``selection_measures`` wins; else ``slicer_parameters``
    (true: parameter); else ``parameter``. Any other value is refused (ValueError)."""
    config = config or {}
    raw = config.get(OPTION)
    if raw is None or (isinstance(raw, str) and not raw.strip()):
        legacy = config.get(LEGACY_OPTION)
        if legacy is None or (isinstance(legacy, str) and not legacy.strip()):
            return "parameter"
        return "parameter" if _flag(legacy) else "off"
    if isinstance(raw, bool):
        return "parameter" if raw else "off"
    text = str(raw).strip().lower()
    if text in _TRUE_STRINGS:
        return "parameter"
    if text in _FALSE_STRINGS:
        return "off"
    if text not in MODES:
        raise ValueError(f"{OPTION} must be one of: {', '.join(MODES)}")
    return text


def selector_difference(params: Iterable[Mapping[str, object]]) -> str:
    """Stated difference of a measure that reads slicer parameters (``SelectorParameter.to_dict``)."""
    parts = []
    for param in params:
        values = param.get("allowed_values")
        cases = list(values) if isinstance(values, (list, tuple)) else []
        numeric = bool(param.get("numeric"))
        allowed = ", ".join(str(v) if numeric else f"'{v}'" for v in cases)
        listed = f" (the cases {allowed})" if allowed else ""
        shown = str(param.get("default")) if numeric else f"'{param.get('default')}'"
        if param.get("nothing_selected"):
            unset = "with no value passed it is Power BI's result with nothing selected"
            if numeric:
                unset += (
                    f" (the default {shown} stands for it: no case takes it, so the ELSE "
                    "branch, or BLANK, answers)"
                )
        else:
            unset = (
                f"with no value passed it is Power BI's result with nothing selected, where "
                f"SELECTEDVALUE returns its alternate {shown}"
            )
        parts.append(
            f"equals Power BI when the report's slicer on {param.get('selector')} has the value "
            f"passed as {param.get('name')}{listed}; {unset}"
        )
    return PREFIX + "; ".join(parts)


def _refs(measure: TranslationResult) -> set[str]:
    return {ref.strip().lower() for ref in _REF.findall(measure.dax_expression or "")}


def resolve_dependents(
    spec: MetricViewSpec,
    selection_names: set[str],
    *,
    resolve_var_chain_fn: Callable[[str], str],
    extract_divide_args_fn: Callable[[str], DivideArgs | None],
) -> None:
    """Translate the gaps of ``spec`` that are arithmetic over measures of the view and read
    (directly or through each other) a measure the selection pass translated
    (``selection_names``: Power BI names). The others are left as they are."""
    if not selection_names:
        return
    reached = {name.lower() for name in selection_names}
    candidates: list[TranslationResult] = []
    grown = True
    while grown:
        grown = False
        for entry in spec.untranslatable:
            if entry in candidates or not _refs(entry) & reached:
                continue
            candidates.append(entry)
            reached.add(str(entry.original_name or "").lower())
            grown = True
    if not candidates:
        return
    rest = [u for u in spec.untranslatable if u not in candidates]
    translated = list(spec.measures)
    # Comparisons over the measures placed by the selection pass (``IF([X] > 0, A, B)``) first:
    # ``selection_readers`` gives BLANK the value 0 as DAX does. A comparison it refuses (``=``,
    # ``<>``, a reader it cannot compose) goes to the arithmetic resolver, which rewrites it
    # textually. One pass: each step sees what the step before it placed.
    placed = {
        str(m.original_name or "").lower(): m.measure_name
        for m in translated
        if m.is_translatable and m.original_name
    }
    readers = [m for m in candidates if compose_comparison(m, placed)]
    translated.extend(readers)
    held = [
        m for m in candidates if held_equality(m) and not any(m is r for r in readers)
    ]
    candidates = [
        m
        for m in candidates
        if not any(m is r for r in readers) and not any(m is h for h in held)
    ]
    base_names = {m.measure_name for m in translated}
    translated, still = resolve_measure_arithmetic(
        translated,
        candidates,
        base_names,
        {},
        {},
        resolve_var_chain_fn=resolve_var_chain_fn,
        extract_divide_args_fn=extract_divide_args_fn,
    )
    spec.measures[:] = translated
    spec.untranslatable[:] = rest + held + still


def inherit_differences(specs: Mapping[str, MetricViewSpec]) -> None:
    """A translated measure that reads (by ``[Name]``, transitively) a measure with a selection
    difference carries that difference too, after its own."""
    # Lower-case Power BI name -> (the name as written, its selection difference).
    by_name: dict[str, tuple[str, str]] = {}
    measures = [m for spec in specs.values() for m in spec.measures]
    for measure in measures:
        if measure.stated_difference.startswith(PREFIX):
            original = str(measure.original_name or "")
            by_name[original.lower()] = (original, measure.stated_difference)
    if not by_name:
        return
    for _ in range(8):
        grown = False
        for measure in measures:
            original = str(measure.original_name or "")
            if original.lower() in by_name:
                continue
            bases = sorted(ref for ref in _refs(measure) if ref in by_name)
            if not bases:
                continue
            inherited = "; ".join(
                f"through [{by_name[base][0]}]: {by_name[base][1][len(PREFIX):]}"
                for base in bases
            )
            text = PREFIX + inherited
            own = measure.stated_difference
            measure.stated_difference = f"{own}; {text}" if own else text
            by_name[original.lower()] = (original, text)
            grown = True
        if not grown:
            break
