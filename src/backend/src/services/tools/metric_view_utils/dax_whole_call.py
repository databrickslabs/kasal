"""Whole-call matching: a DAX expression that is exactly one function call.

The pattern matchers of ``dax_translator`` used to search for a call anywhere in the
expression. A search finds the first ``SUMX(...)`` inside a ``VAR`` block, or inside a
larger expression (``SUMX(...) / SUM(...)``), and the translation then keeps that call and
drops the rest: a filter argument of a ``VAR``, a denominator, a second term. A match here
is only made when the whole expression is the call (optionally wrapped in one
``CALCULATE``), with balanced parentheses, so anything else is left to the matchers that
read the whole shape, or is a reported gap.
"""

from __future__ import annotations

import re

from .dax_condition_sql import split_top_level_args

#: A ``FILTER (`` call with optional space before the parenthesis (the spaced form is
#: how Power BI's own DAX writes it).
FILTER_CALL = re.compile(r"\bFILTER\s*\(", re.IGNORECASE)


def _closing_index(text: str, open_at: int) -> int | None:
    """Index of the parenthesis closing the one opened at ``open_at``; string literals are
    skipped. None when it does not close."""
    depth = 0
    in_string = False
    for index in range(open_at, len(text)):
        char = text[index]
        if char == '"':
            in_string = not in_string
        elif in_string:
            continue
        elif char == "(":
            depth += 1
        elif char == ")":
            depth -= 1
            if depth == 0:
                return index
    return None


def whole_call_args(
    text: str, names: str, *, in_calculate: bool = False
) -> list[str] | None:
    """The top-level arguments of ``<name>(...)`` when ``text`` is exactly that call.

    ``names`` is a regular expression of the function names accepted (``"SUM|AVERAGE"``).
    With ``in_calculate`` the call may also be wrapped in a ``CALCULATE(...)`` that has no
    other argument. Anything around the call (a ``VAR``, an operator, a second argument of
    the wrapper) gives None.
    """
    body = text.strip()
    wrap = re.match(r"CALCULATE\s*\(", body, re.IGNORECASE) if in_calculate else None
    if wrap is not None:
        if _closing_index(body, wrap.end() - 1) != len(body) - 1:
            return None
        body = body[wrap.end() : -1].strip()
    head = re.match(rf"(?:{names})\s*\(", body, re.IGNORECASE)
    if not head or _closing_index(body, head.end() - 1) != len(body) - 1:
        return None
    return split_top_level_args(body[head.end() : -1])


def filter_call_parts(text: str) -> tuple[str, str] | None:
    """``(table, condition)`` of ``FILTER(<table>, <condition>)`` when ``text`` is exactly
    that call with a bare table name, None otherwise."""
    arguments = whole_call_args(text, "FILTER")
    if not arguments or len(arguments) != 2:
        return None
    # KEEPFILTERS(T) as the table argument of FILTER changes nothing: the KEEPFILTERS
    # modifies the filter arguments of a CALCULATE, and FILTER's table is not one.
    table = re.fullmatch(r"\s*(?:KEEPFILTERS\s*\(\s*(\w+)\s*\)|(\w+))\s*", arguments[0])
    if table is None:
        return None
    return (table.group(1) or table.group(2)), arguments[1].strip()


#: ``Table[column]`` as one whole argument.
_COLUMN_REF = re.compile(r"\s*(\w+)\[(\w+)\]\s*")


def sumx_of_column(text: str) -> dict | None:
    """``{"table", "column"}`` when the text is exactly ``SUMX(T, T[c])`` (or that inside
    one ``CALCULATE``), None otherwise."""
    args = whole_call_args(text, "SUMX", in_calculate=True)
    if not args or len(args) != 2:
        return None
    table = re.fullmatch(r"\s*(\w+)\s*", args[0])
    column = _COLUMN_REF.fullmatch(args[1])
    if table is None or column is None:
        return None
    return {"table": table.group(1), "column": column.group(2)}


def filtered_iterator(text: str, names: str) -> dict | None:
    """``{"table", "column", "condition", "filter_table"}`` when the text is exactly
    ``NAME(FILTER(T, <cond>), T2[c])`` for one of the iterators ``names`` (optionally in one
    ``CALCULATE``). The filter's table is the iterator's first argument."""
    args = whole_call_args(text, names, in_calculate=True)
    if not args or len(args) != 2:
        return None
    parts = filter_call_parts(args[0].strip())
    column = _COLUMN_REF.fullmatch(args[1])
    if parts is None or column is None:
        return None
    table, condition = parts
    return {
        "table": table,
        "column": column.group(2),
        "condition": condition,
        "filter_table": table,
    }
