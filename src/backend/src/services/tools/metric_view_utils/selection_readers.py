"""A comparison over a measure placed by the selection route: ``IF([X] > 0, A, B)``.

After the selection pass (``selection_grouping``) has placed a measure, a measure that reads it
through a comparison is still untranslated: the arithmetic resolver composes only ``+ - *`` and
``DIVIDE``. This module composes one such reader, once, after the selection pass:

* the condition is ``<operand> <op> <operand>`` with ``op`` one of ``>``, ``<``, ``>=``, ``<=``;
  an operand is a measure of the view or a number. A measure is ``COALESCE(MEASURE(x), 0)``: in
  DAX a BLANK compares as 0, and the same holds here;
* each branch is a reference or an arithmetic composition of measures of the view (the composer
  of ``slicer_branch``), a number, or BLANK (NULL). Nothing else is translated here.

The result is the ``CASE WHEN ... THEN ... ELSE ... END`` with the same guards as the arithmetic
resolver. The measure inherits the selection's stated difference through its reference, from
``selection_measures.inherit_differences``; this module adds no difference of its own.

Refused (the measure stays untranslated): ``=`` and ``<>`` (a BLANK is not the same in SQL), a
condition that is not one comparison, and a branch that is not a composition of view measures.

No I/O.
"""

from __future__ import annotations

import re
from collections.abc import Mapping

from .data_classes import TranslationResult
from .slicer_branch import branch_sql
from .slicer_parameter_dax import DispatchDecline, _whole_call, expanded_body
from .sql_measure_sanitizer import not_emitted_reason, rejection_reason

CATEGORY = "single_table"
_OPERAND = r"(?:\[[^\]]+\]|-?\d+(?:\.\d+)?)"
_COMPARE = re.compile(rf"^\s*({_OPERAND})\s*(>=|<=|>|<)\s*({_OPERAND})\s*$")
_EQUALITY = re.compile(rf"^\s*{_OPERAND}\s*(?:=|<>)\s*{_OPERAND}\s*$")
_REF = re.compile(r"^\[([^\]]+)\]$")
_NUMBER = re.compile(r"^-?\d+(?:\.\d+)?$")


def _operand(text: str, placed: Mapping[str, str]) -> str:
    text = text.strip()
    ref = _REF.match(text)
    if ref is None:
        return text
    name = placed.get(ref.group(1).strip().lower())
    if name is None:
        raise DispatchDecline(f"[{ref.group(1)}] is not a measure of this view")
    return f"COALESCE(MEASURE({name}), 0)"


def _branch(text: str, placed: Mapping[str, str]) -> str:
    def resolve_ref(name: str) -> str:
        snake = placed.get(name.strip().lower())
        if snake is None:
            raise DispatchDecline(
                f"branch reads [{name}], which is not a measure of this view"
            )
        return f"MEASURE({snake})"

    def translate_text(value: str) -> str:
        if _NUMBER.match(value):
            return value
        if value.replace(" ", "").upper() == "BLANK()":
            return "NULL"
        raise DispatchDecline(
            f"branch {value[:60]!r} is not a composition of measures of this view"
        )

    return branch_sql(text, resolve_ref, translate_text)


def held_equality(measure: TranslationResult) -> bool:
    """Whether ``measure`` is ``IF(<a> = <b>, ...)`` or ``<>`` over measures or numbers. DAX
    compares a BLANK as 0 (``[M] = 0`` is TRUE where ``[M]`` is BLANK), and SQL gives NULL, so
    the arithmetic resolver's textual ``IF(MEASURE(m) = 0, ...)`` is not the same measure. Such
    a reader is held as a gap, not translated."""
    args = _whole_call(expanded_body(measure.dax_expression or ""), "IF")
    if not args:
        return False
    return _EQUALITY.match(args[0]) is not None


def compose_comparison(measure: TranslationResult, placed: Mapping[str, str]) -> bool:
    """Set ``measure``'s SQL when it is ``IF(<comparison>, A, B)`` over measures placed in the
    view (``placed``: lower-case Power BI name -> measure name). True when it did."""
    if measure.is_translatable or not (measure.dax_expression or "").strip():
        return False
    args = _whole_call(expanded_body(measure.dax_expression), "IF")
    if args is None or len(args) not in (2, 3):
        return False
    compare = _COMPARE.match(args[0])
    if compare is None:
        return False
    try:
        left = _operand(compare.group(1), placed)
        right = _operand(compare.group(3), placed)
        yes = _branch(args[1], placed)
        no = _branch(args[2], placed) if len(args) == 3 else "NULL"
    except DispatchDecline:
        return False
    sql = f"CASE WHEN {left} {compare.group(2)} {right} THEN {yes} ELSE {no} END"
    bad = rejection_reason(measure.dax_expression, sql)
    if bad:
        if not (measure.skip_reason or "").startswith("LLM "):
            measure.skip_reason = not_emitted_reason(bad)
        return False
    measure.sql_expr = sql
    measure.is_translatable = True
    measure.skip_reason = ""
    measure.category = CATEGORY
    return True
