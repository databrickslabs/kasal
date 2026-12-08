"""The reason a measure is not in the view, named by its cause where the generic one hides it.

A measure the rules cannot translate ends with ``No matching pattern`` or ``DIVIDE sub-expression
not translatable``. Two causes are knowable and worth naming for the migration report:

* it reads a measure that is not translated (``IF([Store Top N] > 3, ...)``): the reason names that
  measure, so the report reads as a chain rather than as independent gaps;
* it uses a function with no metric-view form (``RANKX``, ``ISINSCOPE``, ``ALLSELECTED``,
  ``SELECTEDVALUE``): the reason names the function.

Only the generic reasons are replaced; a reason the rules set (a display artifact, a table the model
does not have, a window the view cannot order by) stays. Pure functions over the view specs.
"""

from __future__ import annotations

import re
from collections.abc import Mapping

from .data_classes import MetricViewSpec, TranslationResult

GENERIC_REASONS = frozenset(
    {"No matching pattern", "DIVIDE sub-expression not translatable"}
)

#: A bare ``[Measure]`` reference, or a measure qualified by its table, ``'Table'[Measure]``.
#: A qualified name is a measure only when the table is not the fact (a column of a table is
#: written the same way); the untranslated names it is matched against are measure names.
_BARE_REF = re.compile(r"(?<![\w'\]])\[([^\]]+)\]|(?:'[^']+'|\b\w+)\[([^\]]+)\]")
_TEXT_LITERAL = re.compile(r'^\s*"[^"]*"\s*$')
_TEXT_RESULT = re.compile(r'"[^"]*"')
_AGGREGATE = re.compile(
    r"\b(SUM|AVERAGE|COUNT|DISTINCTCOUNT|MIN|MAX|CALCULATE)\w*\s*\(", re.IGNORECASE
)
_MEASURE_ITERATOR = re.compile(
    r"\b(SUMX|AVERAGEX|MINX|MAXX|COUNTX|PRODUCTX)\s*\(\s*\w+\s*,\s*\[", re.IGNORECASE
)

_RANKX = (
    "RANKX over a dimension (a rank among its members): a metric view ranks the rows of a query, "
    "not the members of a dimension (probed: a filter or a second grouping changes the ranked set), "
    "so it has no faithful view form"
)
_FUNCTIONS = (
    (
        re.compile(r"\bISINSCOPE\s*\(", re.IGNORECASE),
        "ISINSCOPE (report visual context): no view form",
    ),
    (
        re.compile(r"\bALLSELECTED\s*\(", re.IGNORECASE),
        "ALLSELECTED (the visual's own selection): no view form",
    ),
    (
        re.compile(r"\bSELECTEDVALUE\s*\(", re.IGNORECASE),
        "SELECTEDVALUE (a slicer or what-if value, not in the model): no default to fix",
    ),
)


def _is_generic(measure: TranslationResult) -> bool:
    return (measure.skip_reason or "") in GENERIC_REASONS


def _named_function(dax: str) -> str | None:
    if re.search(r"\bRANKX\s*\(", dax, re.IGNORECASE):
        return _RANKX
    for pattern, text in _FUNCTIONS:
        if pattern.search(dax):
            return text
    return None


def _refined(measure: TranslationResult, untranslated: set[str]) -> str | None:
    """The named reason of a generic one, None when the measure's cause is not known."""
    dax = str(measure.dax_expression or "")
    named = _named_function(dax)
    if named is not None:
        return named
    if _TEXT_LITERAL.match(dax):
        return "a text literal (display only, not a number)"
    if _TEXT_RESULT.search(dax) and not _AGGREGATE.search(dax):
        return "a conditional text result (display only, not a number)"
    if _MEASURE_ITERATOR.search(dax):
        return "a row iterator over a measure (AVERAGEX / SUMX of [Measure]): a view aggregate cannot iterate a measure"
    own = {measure.original_name, measure.measure_name}
    deps = [
        bare or qualified
        for bare, qualified in _BARE_REF.findall(dax)
        if (bare or qualified) not in own and (bare or qualified) in untranslated
    ]
    if deps:
        return f"depends on [{deps[0]}], which is not translated"
    return None


def refine(specs: Mapping[str, MetricViewSpec]) -> list[str]:
    """Replace the generic reasons of the untranslated measures with their named causes, in place.
    Returns the views whose untranslated measures changed."""
    untranslated = {
        m.original_name for spec in specs.values() for m in spec.untranslatable
    }
    changed: list[str] = []
    for key, spec in specs.items():
        touched = False
        for measure in spec.untranslatable:
            if not _is_generic(measure):
                continue
            reason = _refined(measure, untranslated)
            if reason is not None:
                measure.skip_reason = reason
                touched = True
        if touched:
            changed.append(key)
    return changed
