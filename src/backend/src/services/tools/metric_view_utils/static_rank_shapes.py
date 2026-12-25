"""The DAX shapes of a rank over a dimension, and of the measures that read one (option ``static_ranks``).

A rank is ``RANKX(ALL(Dim) | ALL(Dim[col]), [Measure] [, , ASC|DESC] [, DENSE|SKIP])``, optionally the rank
branch of ``SWITCH(TRUE(), ISINSCOPE(Dim[col]), RANKX(...), ..., RANKX(...))``. A measure reads the rank as a
condition: ``IF([Rank] < 4, [M], 0)``, ``CALCULATE([M], FILTER(ALL(Dim), [Rank] <= 3))`` and
``SUMX(FILTER(VALUES(Dim[col]), [Rank] <= 3), [M])``.

Pure functions over the DAX text: no I/O. Each parser returns the shape, or None with the reason the
shape is not one the view can compute (the reason goes to the measure's gap).
"""

from __future__ import annotations

import re
from dataclasses import dataclass

from .dax_condition_sql import split_top_level_args

OPTION = "static_ranks"

_RANKX_CALL = re.compile(r"^\s*RANKX\s*\((.*)\)\s*$", re.IGNORECASE | re.DOTALL)
_SWITCH_CALL = re.compile(r"^\s*SWITCH\s*\((.*)\)\s*$", re.IGNORECASE | re.DOTALL)
_ISINSCOPE = re.compile(r"^\s*ISINSCOPE\s*\((.*)\)\s*$", re.IGNORECASE | re.DOTALL)
_FUNCTION_ARG = re.compile(
    r"^\s*(ALL|ALLSELECTED|VALUES)\s*\((.*)\)\s*$", re.IGNORECASE | re.DOTALL
)
_TABLE_ARG = re.compile(
    r"^\s*(?:'((?:[^']|'')+)'|([A-Za-z_]\w*))\s*(?:\[\s*([^\]]+?)\s*\])?\s*$"
)
_MEASURE_REF = re.compile(r"^\s*\[\s*([^\]]+?)\s*\]\s*$")
_CONDITION = re.compile(r"^\s*\[\s*([^\]]+?)\s*\]\s*(<=|>=|<|>|=)\s*(\d+)\s*$")
_CALCULATE_FILTER = re.compile(
    r"^\s*CALCULATE\s*\(\s*\[([^\]]+)\]\s*,\s*FILTER\s*\(\s*((?:ALL|VALUES)\s*\(.*?\))\s*,"
    r"\s*\[([^\]]+)\]\s*(<=|>=|<|>|=)\s*(\d+)\s*\)\s*\)\s*$",
    re.IGNORECASE | re.DOTALL,
)
_SUMX_FILTER = re.compile(
    r"^\s*SUMX\s*\(\s*FILTER\s*\(\s*((?:ALL|VALUES)\s*\(.*?\))\s*,\s*\[([^\]]+)\]\s*"
    r"(<=|>=|<|>|=)\s*(\d+)\s*\)\s*,\s*\[([^\]]+)\]\s*\)\s*$",
    re.IGNORECASE | re.DOTALL,
)
_IF_CALL = re.compile(r"^\s*IF\s*\((.*)\)\s*$", re.IGNORECASE | re.DOTALL)
_NEGATED = {"<": ">=", "<=": ">", ">": "<=", ">=": "<", "=": "<>"}
_ZERO = frozenset({"0", "BLANK()"})
_TRUE = "TRUE()"
_TRUE_VALUES = frozenset({"1", "true", "yes", "on"})
_FALSE_VALUES = frozenset({"", "0", "false", "no", "off"})


@dataclass(frozen=True)
class DimensionArg:
    """A dimension the rank ranks over: a whole table (its key) or one of its columns."""

    table: str
    column: str | None


@dataclass(frozen=True)
class RankShape:
    """A rank a view can compute, as DAX says it.

    Attributes:
        measure: The ranked measure, by its Power BI name.
        dimension: The dimension whose members are ranked.
        descending: ``DESC`` (the default), the largest value is rank 1.
        dense: ``DENSE`` ties share a rank with no gap; ``SKIP`` (the default) leaves a gap.
        scope: The column of the ``ISINSCOPE`` branch the rank was taken from, when the rank is
            one branch of a ``SWITCH(TRUE())``; None for a plain ``RANKX``.
        other_branches: How many arguments the ``SWITCH`` has after the rank's branch (the other
            conditions and results, the default included).
    """

    measure: str
    dimension: DimensionArg
    descending: bool
    dense: bool
    scope: str | None = None
    other_branches: int = 0


@dataclass(frozen=True)
class RankReader:
    """A measure that keeps its value where a rank holds, as ``rank <operator> number``.

    Attributes:
        measure: The measure whose value is kept, by its Power BI name.
        rank: The rank measure read, by its Power BI name.
        operator: The condition under which the measure keeps its value (``<``, ``<=``, ``>``,
            ``>=`` or ``=``), already negated for an ``IF`` whose measure is in the false branch.
        number: The rank the condition compares with.
        dimension: The dimension a ``FILTER`` ranges over; None for an ``IF``.
        all_members: The filter ranges over ``ALL(...)``: Power BI then gives the total of the top
            members in every row of the query, not each member's own value.
        otherwise_zero: An ``IF`` whose other branch is the number 0: where the rank does not hold
            the measure is 0, not blank.
    """

    measure: str
    rank: str
    operator: str
    number: int
    dimension: DimensionArg | None
    all_members: bool
    otherwise_zero: bool = False


def flag(raw: object) -> bool:
    """The option's value: a boolean, or its text (``"true"``, ``"false"``). Anything else is refused."""
    if raw is None:
        return False
    if isinstance(raw, bool):
        return raw
    text = str(raw).strip().lower()
    if text in _TRUE_VALUES:
        return True
    if text in _FALSE_VALUES:
        return False
    raise ValueError(f"{OPTION} must be true or false, not {raw!r}")


def _dimension(
    text: str, functions: tuple[str, ...]
) -> tuple[DimensionArg | None, str]:
    """The dimension a ``ALL(...)`` / ``VALUES(...)`` argument names, or the reason it names none."""
    found = _FUNCTION_ARG.match(text)
    if found is None:
        return None, "the ranked table is not ALL(...) of a dimension"
    function = found.group(1).upper()
    if function == "ALLSELECTED":
        return None, (
            "ALLSELECTED: the members of the visual's own selection, not all members; a view "
            "has no static form for that"
        )
    if function not in functions:
        return None, f"{function}(...) of a dimension has no static form here"
    table = _TABLE_ARG.match(found.group(2))
    if table is None:
        return None, "the ranked table is not a table or a column of a table"
    name = (table.group(1) or table.group(2) or "").replace("''", "'")
    return DimensionArg(name, table.group(3) or None), ""


def _rankx(text: str, scope: str | None, other: int) -> tuple[RankShape | None, str]:
    call = _RANKX_CALL.match(text)
    if call is None:
        return (
            None,
            "RANKX inside a larger expression: the view can compute a rank only as a whole",
        )
    args = split_top_level_args(call.group(1))
    if not 2 <= len(args) <= 5:
        return None, "RANKX with an unexpected number of arguments"
    dimension, reason = _dimension(args[0], ("ALL",))
    if dimension is None:
        return None, f"RANKX over {reason}"
    measure = _MEASURE_REF.match(args[1])
    if measure is None:
        return None, "RANKX ranks an expression, not a measure of the view"
    if len(args) > 2 and args[2].strip():
        return None, "RANKX with a value argument ranks that value, not the measure"
    order = args[3].strip().upper() if len(args) > 3 else ""
    ties = args[4].strip().upper() if len(args) > 4 else ""
    if order not in ("", "DESC", "ASC"):
        return None, f"RANKX with an order of {order!r}"
    if ties not in ("", "SKIP", "DENSE"):
        return None, f"RANKX with a tie rule of {ties!r}"
    return (
        RankShape(
            measure=measure.group(1),
            dimension=dimension,
            descending=order != "ASC",
            dense=ties == "DENSE",
            scope=scope,
            other_branches=other,
        ),
        "",
    )


def _switch_rank(text: str) -> tuple[RankShape | None, str]:
    """``SWITCH(TRUE(), ISINSCOPE(c1), RANKX(...), ISINSCOPE(c2), RANKX(...), RANKX(...))``: the rank of
    the first branch, the finest level of the visual. The other levels are named by the caller.
    """
    switch = _SWITCH_CALL.match(text)
    if switch is None:
        return None, "not a SWITCH call"
    args = split_top_level_args(switch.group(1))
    if args[0].strip().upper() != _TRUE or len(args) < 3:
        return None, "SWITCH on a condition other than TRUE() with ISINSCOPE branches"
    scope = _ISINSCOPE.match(args[1])
    if scope is None:
        return None, "SWITCH whose first branch is not ISINSCOPE(...)"
    column = _TABLE_ARG.match(scope.group(1))
    if column is None or column.group(3) is None:
        return None, "ISINSCOPE of something other than a column"
    return _rankx(args[2], column.group(3), len(args) - 3)


def parse_rank(dax: str) -> tuple[RankShape | None, str]:
    """The rank a measure's DAX is, when the view can compute it; else None and the reason."""
    text = dax.strip()
    if _SWITCH_CALL.match(text):
        return _switch_rank(text)
    return _rankx(text, None, 0)


def _is_zero(text: str) -> bool:
    return text.strip().upper() in _ZERO


def _if_reader(text: str) -> tuple[RankReader | None, str]:
    call = _IF_CALL.match(text)
    if call is None:
        return None, ""
    args = split_top_level_args(call.group(1))
    if len(args) not in (2, 3):
        return None, "IF with an unexpected number of arguments"
    condition = _CONDITION.match(args[0])
    if condition is None:
        return None, "IF whose condition is not a rank compared with a number"
    true_part = args[1].strip()
    false_part = args[2].strip() if len(args) == 3 else "0"
    operator = condition.group(2)
    true_ref = _MEASURE_REF.match(true_part)
    false_ref = _MEASURE_REF.match(false_part)
    if _is_zero(false_part) and true_ref is not None:
        measure, other = true_ref.group(1), false_part
    elif _is_zero(true_part) and false_ref is not None:
        measure, other = false_ref.group(1), true_part
        operator = _NEGATED[operator]
    else:
        return (
            None,
            "IF of two measures: only a measure kept where a rank holds is a rank reader",
        )
    return (
        RankReader(
            measure,
            condition.group(1),
            operator,
            int(condition.group(3)),
            None,
            False,
            # An omitted third argument is blank, and so is BLANK(): only a written 0 is a zero.
            otherwise_zero=len(args) == 3 and other.strip() == "0",
        ),
        "",
    )


def _filter_reader(text: str) -> tuple[RankReader | None, str]:
    found = _CALCULATE_FILTER.match(text) or _SUMX_FILTER.match(text)
    if found is None:
        return None, ""
    if _CALCULATE_FILTER.match(text):
        measure, ranges, rank, operator, number = found.groups()
    else:
        ranges, rank, operator, number, measure = found.groups()
    dimension, reason = _dimension(ranges, ("ALL", "VALUES"))
    if dimension is None:
        return None, f"a rank filter over {reason}"
    return (
        RankReader(
            measure,
            rank,
            operator,
            int(number),
            dimension,
            ranges.strip().upper().startswith("ALL"),
        ),
        "",
    )


def parse_reader(dax: str) -> tuple[RankReader | None, str]:
    """The rank condition a measure keeps its value under, when its DAX is one of the reader shapes.

    None with an empty reason when the DAX is not a reader at all (the caller leaves its gap as it is);
    None with a reason when it reads a rank in a shape the view cannot compute.
    """
    text = dax.strip()
    reader, reason = _if_reader(text)
    if reader is not None or reason:
        return reader, reason
    return _filter_reader(text)
