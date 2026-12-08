"""Division in the emitted SQL, the way DAX divides.

DAX ``DIVIDE(a, b[, alt])`` returns BLANK when ``b`` is zero or blank, or the constant
``alt`` when one is given (https://learn.microsoft.com/en-us/dax/divide-function-dax). Its
best-practice page says a measure usually returns BLANK, and that ``/`` is for a denominator
that cannot be zero
(https://learn.microsoft.com/en-us/dax/best-practices/dax-divide-function-operator).

Databricks SQL raises DIVIDE_BY_ZERO for ``a / 0`` under ANSI mode. So every quotient the
generator emits divides by ``NULLIF(b, 0)``: a zero or NULL denominator gives NULL, which
is the metric view's BLANK. A constant alternate result is applied with a ``CASE`` on the
same ``NULLIF``. A non-constant alternate is not a DAX construct (the docs require a
constant), so it is reported by the caller, not guessed here.

Pure string functions: no I/O.
"""

from __future__ import annotations

import re

_OPERATOR_OUTSIDE = re.compile(r"[-+*/]")
_NUMBER = re.compile(r"^\s*-?\d+(?:\.\d+)?\s*$")
#: BLANK() in DAX; ``NULL`` once the DAX preclean has rewritten it.
_BLANK_CALL = re.compile(r"^\s*(?:BLANK\s*\(\s*\)|NULL)\s*$", re.IGNORECASE)
_NAME = r"(?:[A-Za-z_]\w*|`[^`]+`)"
_NAME_CHAIN = re.compile(rf"{_NAME}(?:\.{_NAME})*")
_NUMBER_LITERAL = re.compile(r"\d+(?:\.\d+)?(?:[eE][+-]?\d+)?")
_WORD = re.compile(r"\w+")
_CALL_OPEN = re.compile(r"\s*\(")
_CAST = re.compile(rf"\s*::\s*{_NAME}(?:\s*\.\s*{_NAME})*")
_SUBSCRIPT = re.compile(r"\s*\[")
#: Keywords that cannot start a division's operand (``a / NOT b``, ``a / INTERVAL 1 DAY``).
_NOT_AN_OPERAND = frozenset(
    {
        "NOT",
        "INTERVAL",
        "DISTINCT",
        "ALL",
        "ANY",
        "SOME",
        "EXISTS",
        "SELECT",
        "IS",
        "IN",
        "LIKE",
        "BETWEEN",
        "AND",
        "OR",
        "WHEN",
        "THEN",
        "ELSE",
        "END",
        "WHERE",
        "FROM",
    }
)
_QUOTES = "'\"`"


def operand(text: str) -> str:
    """``text`` as one operand of a division: in parentheses when it is itself a sum,
    difference, product or quotient (``a + b + c / d`` would divide only ``c``)."""
    text = text.strip()
    flat = text
    while True:  # what is inside parentheses does not decide
        inner = re.sub(r"\([^()]*\)", "", flat)
        if inner == flat:
            break
        flat = inner
    return f"({text})" if _OPERATOR_OUTSIDE.search(flat) else text


def divide_sql(numerator: str, denominator: str, alternate: str | None = None) -> str:
    """SQL for ``numerator / denominator`` that is NULL on a zero or NULL denominator.

    ``alternate`` is the SQL of a constant returned instead of NULL (from
    :func:`constant_alternate`); None means BLANK.
    """
    num = operand(numerator)
    guarded = f"NULLIF({denominator.strip()}, 0)"
    if alternate is None:
        return f"{num} / {guarded}"
    return f"CASE WHEN {guarded} IS NULL THEN {alternate} ELSE {num} / {guarded} END"


def constant_alternate(text: str | None) -> tuple[bool, str | None]:
    """The alternate result of a DIVIDE as ``(usable, sql)``.

    ``(True, None)``: none given, or ``BLANK()`` (the default). ``(True, "<n>")``: a numeric
    constant. ``(False, None)``: anything else, which DAX does not allow and which the
    caller must not translate as if it were absent.
    """
    if text is None or not text.strip() or _BLANK_CALL.match(text):
        return True, None
    if _NUMBER.match(text):
        return True, text.strip()
    return False, None


def _skip_quoted(sql: str, start: int) -> int:
    """Index just past the quoted run that opens at ``start`` (doubled quotes escape)."""
    quote = sql[start]
    pos = start + 1
    while pos < len(sql):
        if sql[pos] == quote:
            if pos + 1 < len(sql) and sql[pos + 1] == quote:
                pos += 2
                continue
            return pos + 1
        pos += 1
    return len(sql)


def _skip_non_code(sql: str, pos: int) -> int:
    """Index just past the string, quoted name or comment that starts at ``pos``; ``pos``
    itself when no such run starts there."""
    if sql[pos] in _QUOTES:
        return _skip_quoted(sql, pos)
    if sql.startswith("/*", pos):
        end = sql.find("*/", pos + 2)
        return len(sql) if end < 0 else end + 2
    if sql.startswith("--", pos):
        end = sql.find("\n", pos)
        return len(sql) if end < 0 else end
    return pos


def _skip_blank(sql: str, pos: int) -> int:
    """Index of the first character at or after ``pos`` that is neither whitespace nor part
    of a comment."""
    while pos < len(sql):
        if sql[pos].isspace():
            pos += 1
            continue
        after = _skip_non_code(sql, pos)
        if after == pos or not sql.startswith(("/*", "--"), pos):
            return pos
        pos = after
    return pos


def _closing(sql: str, open_at: int) -> int | None:
    """Index of the bracket that closes the parenthesis or square bracket at ``open_at``,
    None when unbalanced. Strings, quoted names and comments are skipped."""
    depth = 0
    pos = open_at
    while pos < len(sql):
        after = _skip_non_code(sql, pos)
        if after > pos:
            pos = after
            continue
        ch = sql[pos]
        if ch in "([":
            depth += 1
        elif ch in ")]":
            depth -= 1
            if depth == 0:
                return pos
        pos += 1
    return None


def _case_end(sql: str, start: int) -> int | None:
    """Index just past the ``END`` that closes the ``CASE`` at ``start``, None when none does."""
    depth = 0
    pos = start
    while pos < len(sql):
        after = _skip_non_code(sql, pos)
        if after > pos:
            pos = after
            continue
        word = _WORD.match(sql, pos)
        if word is None:
            pos += 1
            continue
        keyword = word.group(0).upper()
        if keyword == "CASE":
            depth += 1
        elif keyword == "END":
            depth -= 1
            if depth == 0:
                return word.end()
        pos = word.end()
    return None


def _postfix_end(sql: str, pos: int) -> int | None:
    """End of the casts (``::type``, the type's own arguments) and subscripts (``[i]``) that
    bind to the operand before ``pos``; None when one is not closed."""
    while True:
        cast = _CAST.match(sql, pos)
        if cast:
            pos = cast.end()
            arguments = _CALL_OPEN.match(sql, pos)
            if arguments:
                close = _closing(sql, arguments.end() - 1)
                if close is None:
                    return None
                pos = close + 1
            continue
        subscript = _SUBSCRIPT.match(sql, pos)
        if subscript:
            close = _closing(sql, subscript.end() - 1)
            if close is None:
                return None
            pos = close + 1
            continue
        return pos


def _operand_end(sql: str, start: int) -> int | None:
    """End of the one operand a division takes at ``start``: a sign, then a parenthesised
    group, a number, a name or a call, or a ``CASE`` block, then any casts and subscripts.
    None when the text there is not an operand this module can guard (``NOT``, an
    ``INTERVAL``, a string, a dangling operator, an unbalanced bracket)."""
    pos = start
    while pos < len(sql) and sql[pos] in "+-":
        pos = _skip_blank(sql, pos + 1)
    if pos >= len(sql):
        return None
    if sql[pos] == "(":
        close = _closing(sql, pos)
        return None if close is None else _postfix_end(sql, close + 1)
    number = _NUMBER_LITERAL.match(sql, pos)
    if number:
        return _postfix_end(sql, number.end())
    name = _NAME_CHAIN.match(sql, pos)
    if name is None:
        return None
    word = name.group(0)
    if "." not in word and word.upper() in _NOT_AN_OPERAND:
        return None
    if "." not in word and word.upper() == "CASE":
        end = _case_end(sql, pos)
        return None if end is None else _postfix_end(sql, end)
    end = name.end()
    call = _CALL_OPEN.match(sql, end)
    if call:
        close = _closing(sql, call.end() - 1)
        return None if close is None else _postfix_end(sql, close + 1)
    return _postfix_end(sql, end)


def _is_guarded(text: str) -> bool:
    """A denominator that cannot be zero (a non-zero literal) or is one whole ``NULLIF(...)``:
    nothing to add. ``NULLIF(b, 0)::int`` is not one: the cast is outside the guard."""
    body = text.strip()
    while body[:1] in ("+", "-"):
        body = body[1:].lstrip()
    if _NUMBER.match(body):
        return float(body) != 0
    head = re.match(r"NULLIF\s*\(", body, re.IGNORECASE)
    return head is not None and _closing(body, head.end() - 1) == len(body) - 1


def _guard(sql: str) -> tuple[str, list[str]]:
    """``sql`` with each division's denominator guarded, and the divisions whose denominator
    is not an operand this module can guard (left as they are)."""
    out: list[str] = []
    unguarded: list[str] = []
    pos = 0
    while pos < len(sql):
        after = _skip_non_code(sql, pos)
        if after > pos:
            out.append(sql[pos:after])
            pos = after
            continue
        if sql[pos] != "/":
            out.append(sql[pos])
            pos += 1
            continue
        start = _skip_blank(sql, pos + 1)
        end = _operand_end(sql, start)
        if end is None:
            unguarded.append(sql[start : start + 40].strip() or "(nothing)")
            out.append("/")
            pos += 1
            continue
        operand_text = sql[start:end]
        if _is_guarded(operand_text):
            out.append("/")
            pos += 1
            continue
        inner, inner_unguarded = _guard(operand_text)
        unguarded.extend(inner_unguarded)
        out.append(f"/{sql[pos + 1 : start]}NULLIF({inner}, 0)")
        pos = end
    return "".join(out), unguarded


def null_safe_divisions(sql: str) -> str:
    """``sql`` with each bare ``/`` operator's denominator wrapped in ``NULLIF(·, 0)``.

    ``a / b`` becomes ``a / NULLIF(b, 0)``. The denominator is one operand: a sign, a
    parenthesised group, a name or call, a ``CASE`` block, with its casts and subscripts
    (``a / b::int`` guards ``b::int``). The numerator is kept as it is: ``/`` and ``*`` bind
    left to right, so ``a * b / NULLIF(c, 0)`` is ``(a * b) / c`` as before. Denominators that
    cannot be zero (a non-zero literal) and those already one ``NULLIF`` are left alone.
    Strings, quoted names and comments are not touched. A denominator this scanner cannot
    read is left as it is, and :func:`unguarded_divisions` reports it.
    """
    return _guard(sql)[0]


def unguarded_divisions(sql: str) -> list[str]:
    """The text of each division in ``sql`` whose denominator :func:`null_safe_divisions`
    could not guard. Empty when every division is guarded."""
    return _guard(sql)[1]


def divide_or_reason(
    num_sql: str, den_sql: str, alternate_dax: str | None
) -> tuple[str | None, str]:
    """SQL of a DIVIDE over translated operands, or ``(None, reason)`` when its alternate
    result is not a constant (DAX requires one, so the call is not guessed at)."""
    usable, alternate = constant_alternate(alternate_dax)
    if not usable:
        return None, "DIVIDE alternate result is not a constant"
    return divide_sql(num_sql, den_sql, alternate), ""
