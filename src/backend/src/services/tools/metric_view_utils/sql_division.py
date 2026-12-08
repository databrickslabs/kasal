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
_OPERAND_NAME = re.compile(rf"{_NAME}(?:\.{_NAME})*")
_UNSIGNED_NUMBER = re.compile(r"\d+(?:\.\d+)?")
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


def _closing(sql: str, open_at: int) -> int | None:
    """Index of the parenthesis that closes the one at ``open_at``, None when unbalanced."""
    depth = 0
    pos = open_at
    while pos < len(sql):
        ch = sql[pos]
        if ch in _QUOTES:
            pos = _skip_quoted(sql, pos)
            continue
        if ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
            if depth == 0:
                return pos
        pos += 1
    return None


def _denominator_end(sql: str, start: int) -> int | None:
    """End of the operand that starts at ``start`` (a parenthesised group, a name or a
    call, or a number, with a leading sign), None when there is no simple operand."""
    pos = start
    if pos < len(sql) and sql[pos] in "+-":
        pos += 1
        while pos < len(sql) and sql[pos].isspace():
            pos += 1
    if pos < len(sql) and sql[pos] == "(":
        close = _closing(sql, pos)
        return None if close is None else close + 1
    number = _UNSIGNED_NUMBER.match(sql, pos)
    if number:
        return number.end()
    name = _OPERAND_NAME.match(sql, pos)
    if not name:
        return None
    end = name.end()
    call = re.compile(r"\s*\(").match(sql, end)
    if call:
        close = _closing(sql, call.end() - 1)
        return None if close is None else close + 1
    return end


def _already_guarded(text: str) -> bool:
    """A denominator that cannot be zero (or is ``NULLIF`` already): nothing to add."""
    body = text.lstrip("+-").lstrip()
    if _NUMBER.match(body):
        return float(body) != 0
    return bool(re.match(r"NULLIF\s*\(", body, re.IGNORECASE))


def null_safe_divisions(sql: str) -> str:
    """``sql`` with each bare ``/`` operator's denominator wrapped in ``NULLIF(·, 0)``.

    ``a / b`` becomes ``a / NULLIF(b, 0)``. The numerator is kept as it is: ``/`` and ``*``
    bind left to right, so ``a * b / NULLIF(c, 0)`` is ``(a * b) / c`` as before. Denominators
    that cannot be zero (a non-zero literal) and those already guarded are left alone. A
    denominator that is not a simple operand (a ``CASE``) is left as it is, and the sanitizer
    guards are the place to reject such a measure. Quoted text is not touched.
    """
    out: list[str] = []
    pos = 0
    while pos < len(sql):
        ch = sql[pos]
        if ch in _QUOTES:
            end = _skip_quoted(sql, pos)
            out.append(sql[pos:end])
            pos = end
            continue
        if ch != "/" or sql.startswith("/*", pos):
            out.append(ch)
            pos += 1
            continue
        start = pos + 1
        while start < len(sql) and sql[start].isspace():
            start += 1
        operand_end = _denominator_end(sql, start)
        if operand_end is None or _already_guarded(sql[start:operand_end]):
            out.append(ch)
            pos += 1
            continue
        inner = null_safe_divisions(sql[start:operand_end])
        out.append(f"/{sql[pos + 1 : start]}NULLIF({inner}, 0)")
        pos = operand_end
    return "".join(out)


def divide_or_reason(
    num_sql: str, den_sql: str, alternate_dax: str | None
) -> tuple[str | None, str]:
    """SQL of a DIVIDE over translated operands, or ``(None, reason)`` when its alternate
    result is not a constant (DAX requires one, so the call is not guessed at)."""
    usable, alternate = constant_alternate(alternate_dax)
    if not usable:
        return None, "DIVIDE alternate result is not a constant"
    return divide_sql(num_sql, den_sql, alternate), ""
