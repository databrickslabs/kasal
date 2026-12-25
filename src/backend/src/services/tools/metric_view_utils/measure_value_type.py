"""Whether a measure's value is text, so it gets no numeric ``format`` (pure).

Unity Catalog refuses a metric view whose measure has a ``format`` (``number``, ``percentage``,
``currency``) unless the value is numeric: ``COLUMN_FORMAT_INCOMPATIBLE_WITH_COLUMN_TYPE``. A Power BI
measure keeps its ``formatString`` whatever it returns, so a flag such as
``IF(MONTH(MAX(t[d])) = MONTH(TODAY()), "Y", "N")`` with ``0.00`` would carry a number format into
the view, and the whole view would fail to deploy. A boolean flag (``CASE WHEN ... THEN TRUE ELSE
FALSE END``) is refused the same way, and an aggregate over it would otherwise get the ``number``
format that the aggregate rule derives.

``text_valued`` answers from the SQL the view holds, else from the DAX. It says "text" only where
the expression's result is text for certain: a string literal, a ``CASE`` / ``IF`` / ``COALESCE``
with a result that is text (the common type of text and a number is text), a string function, a
``CAST(... AS STRING)``, a ``||`` concatenation, or ``MEASURE(m)`` of a measure in ``text_names``.
Anything it cannot read is not text: the format stays as it was.

No I/O.
"""

from __future__ import annotations

import re
from collections.abc import Collection

#: The comment note of a measure whose format was left out.
NOTE = (
    " · no display format: the value is text or boolean, not a number "
    "(Power BI's number format does not apply)"
)

_SQL_TEXT_FUNCTIONS = frozenset(
    {
        "CONCAT",
        "CONCAT_WS",
        "FORMAT_NUMBER",
        "FORMAT_STRING",
        "DATE_FORMAT",
        "LPAD",
        "RPAD",
        "UPPER",
        "LOWER",
        "UCASE",
        "LCASE",
        "TRIM",
        "LTRIM",
        "RTRIM",
        "SUBSTRING",
        "SUBSTR",
        "LEFT",
        "RIGHT",
        "REPLACE",
        "INITCAP",
        "STRING",
        "ARRAY_JOIN",
        "REPEAT",
        "REVERSE",
        "TRANSLATE",
        "TO_CHAR",
        "CHAR",
        "CHR",
        "MONTHNAME",
        "DAYNAME",
    }
)
_DAX_TEXT_FUNCTIONS = frozenset(
    {
        "FORMAT",
        "CONCATENATE",
        "CONCATENATEX",
        "UPPER",
        "LOWER",
        "TRIM",
        "LEFT",
        "RIGHT",
        "MID",
        "SUBSTITUTE",
        "REPLACE",
        "REPT",
        "FIXED",
        "UNICHAR",
        "COMBINEVALUES",
    }
)
#: Functions whose result is one of their arguments: text when every result argument is.
_PASS_THROUGH = frozenset({"COALESCE", "IFNULL", "NVL", "NULLIF", "IF", "IFF", "NVL2"})
_CAST_TEXT = re.compile(
    r"^(?:TRY_)?CAST\s*\(.*\bAS\s+(?:STRING|VARCHAR|CHAR)\b[^)]*\)$",
    re.IGNORECASE | re.DOTALL,
)
_CALL = re.compile(r"^([A-Za-z_][\w.]*)\s*\(", re.DOTALL)
_MEASURE = re.compile(r"^MEASURE\s*\(\s*`?(\w+)`?\s*\)$", re.IGNORECASE)
_WORD = re.compile(r"[A-Za-z_]\w*")


def _strip_parens(text: str) -> str:
    text = text.strip()
    while text.startswith("(") and _close(text, 0) == len(text) - 1:
        text = text[1:-1].strip()
    return text


def _close(text: str, at: int) -> int:
    """Index of the parenthesis that closes the one at ``at``; -1 when there is none."""
    depth, quote = 0, ""
    for i in range(at, len(text)):
        ch = text[i]
        if quote:
            if ch == quote:
                quote = ""
            continue
        if ch in "'\"":
            quote = ch
        elif ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
            if depth == 0:
                return i
    return -1


def _top_level(text: str) -> list[tuple[int, str]]:
    """``(position, token)`` of the words and commas at depth 0, outside quotes."""
    out: list[tuple[int, str]] = []
    depth, quote, i = 0, "", 0
    while i < len(text):
        ch = text[i]
        if quote:
            if ch == quote:
                quote = ""
            i += 1
            continue
        if ch in "'\"":
            quote = ch
        elif ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
        elif depth == 0:
            if ch == ",":
                out.append((i, ","))
            elif ch == "|" and text[i : i + 2] == "||":
                out.append((i, "||"))
                i += 2
                continue
            elif ch == "&":
                out.append((i, "&"))
            else:
                word = _WORD.match(text, i)
                if word and (
                    i == 0 or not (text[i - 1].isalnum() or text[i - 1] == "_")
                ):
                    out.append((i, word.group(0).upper()))
                    i = word.end()
                    continue
        i += 1
    return out


def _is_literal(text: str) -> bool:
    text = text.strip()
    if len(text) < 2 or text[0] not in "'\"" or text[-1] != text[0]:
        return False
    body = text[1:-1].replace(text[0] * 2, "")
    return text[0] not in body


def _is_null(text: str) -> bool:
    return text.strip().upper() in {"NULL", "BLANK()"}


def _args(inner: str) -> list[str]:
    commas = [pos for pos, token in _top_level(inner) if token == ","]
    bounds = [-1, *commas, len(inner)]
    return [inner[a + 1 : b].strip() for a, b in zip(bounds, bounds[1:], strict=False)]


def _results_text(results: list[str], names: Collection[str], dax: bool) -> bool:
    """Some result is text: the common type of text and a number is text (``CASE ... THEN 1
    ELSE 'n/a' END`` is a STRING column)."""
    return any(not _is_null(r) and _text(r, names, dax) for r in results)


def _case_results(body: str) -> list[str] | None:
    """The THEN and ELSE results of ``CASE ... END`` (``body`` without CASE and END)."""
    tokens = [
        (p, t)
        for p, t in _top_level(body)
        if t in {"WHEN", "THEN", "ELSE", "CASE", "END"}
    ]
    results: list[str] = []
    for index, (pos, token) in enumerate(tokens):
        if token in {"CASE", "END"}:
            return None  # a nested CASE at depth 0 (no parentheses): not read
        if token in {"THEN", "ELSE"}:
            end = tokens[index + 1][0] if index + 1 < len(tokens) else len(body)
            results.append(body[pos + len(token) : end].strip())
    if not any(t == "ELSE" for _, t in tokens):
        results.append("NULL")
    return results


def _text(expr: str, names: Collection[str], dax: bool) -> bool:
    text = _strip_parens(expr)
    if not text:
        return False
    if _is_literal(text):
        return True
    top = _top_level(text)
    # ``||`` concatenates in SQL; ``&`` concatenates in DAX (in SQL it is a bitwise AND).
    if any(token == ("&" if dax else "||") for _, token in top):
        return True
    if not dax and top and top[0] == (0, "CASE") and top[-1][1] == "END":
        if top[-1][0] == len(text) - 3:
            results = _case_results(text[4:-3])
            return results is not None and _results_text(results, names, dax)
    if (
        not dax
        and _CAST_TEXT.match(text)
        and _close(text, text.index("(")) == len(text) - 1
    ):
        return True
    measure = _MEASURE.match(text)
    if measure:
        return measure.group(1).lower() in names
    call = _CALL.match(text)
    if not call or _close(text, call.end() - 1) != len(text) - 1:
        return False
    name = call.group(1).upper()
    inner = text[call.end() : -1]
    if name in (_DAX_TEXT_FUNCTIONS if dax else _SQL_TEXT_FUNCTIONS):
        return True
    args = _args(inner)
    if name in {"IF", "IFF"} and len(args) >= 2:
        return _results_text(args[1:3], names, dax)
    if name == "NVL2" and len(args) == 3:
        return _results_text(args[1:], names, dax)
    if name == "NULLIF" and args:
        return _results_text(args[:1], names, dax)
    if name in _PASS_THROUGH:
        return _results_text(args, names, dax)
    if dax and name == "SWITCH" and len(args) >= 3:
        # SWITCH(expr, v1, r1, v2, r2, ..., [else]): the results are every second argument.
        results = args[2::2] + (args[-1:] if len(args) % 2 == 0 else [])
        return _results_text(results, names, dax)
    return False


def text_valued(
    sql_expr: str | None, dax_expr: str | None = "", text_names: Collection[str] = ()
) -> bool:
    """Whether the measure's value is text: from the SQL when there is one, else from the DAX.
    ``text_names``: lower-case names of the view's measures already known to be text."""
    names = {name.lower() for name in text_names}
    if sql_expr and sql_expr.strip():
        return _text(sql_expr, names, dax=False)
    return bool(dax_expr) and _text(str(dax_expr), names, dax=True)


_BOOLEAN_LITERAL = re.compile(r"^(TRUE|FALSE)(\(\))?$", re.IGNORECASE)


def _all_boolean(results: list[str]) -> bool:
    """Every result that is not NULL is a boolean literal, and at least one is."""
    kept = [_strip_parens(r) for r in results if not _is_null(r)]
    return bool(kept) and all(_BOOLEAN_LITERAL.match(r) for r in kept)


def _boolean(expr: str, dax: bool) -> bool:
    """Whether the expression's result is a boolean for certain: a TRUE/FALSE literal, or a
    ``CASE`` / ``IF`` / ``SWITCH`` whose results are all TRUE/FALSE literals. A boolean in a
    numeric context (``CASE WHEN x THEN 1 ELSE 0``) is a number and is not read here."""
    text = _strip_parens(expr)
    if not text:
        return False
    if _BOOLEAN_LITERAL.match(text):
        return True
    top = _top_level(text)
    if not dax and top and top[0] == (0, "CASE") and top[-1][1] == "END":
        if top[-1][0] == len(text) - 3:
            results = _case_results(text[4:-3])
            return results is not None and _all_boolean(results)
    call = _CALL.match(text)
    if not call or _close(text, call.end() - 1) != len(text) - 1:
        return False
    name = call.group(1).upper()
    args = _args(text[call.end() : -1])
    if name in {"IF", "IFF"} and len(args) == 3:
        return _all_boolean(args[1:])
    if dax and name == "SWITCH" and len(args) >= 3:
        results = args[2::2] + (args[-1:] if len(args) % 2 == 0 else [])
        return _all_boolean(results)
    return False


def boolean_valued(sql_expr: str | None, dax_expr: str | None = "") -> bool:
    """Whether the measure's value is a boolean: from the SQL when there is one, else from the
    DAX. Mirrors :func:`text_valued`."""
    if sql_expr and sql_expr.strip():
        return _boolean(sql_expr, dax=False)
    return bool(dax_expr) and _boolean(str(dax_expr), dax=True)


def compatible_format(
    fmt: dict | None,
    sql_expr: str | None,
    dax_expr: str | None = "",
    text_names: Collection[str] = (),
) -> tuple[dict | None, bool]:
    """``(format, dropped)``: the format, or None with ``dropped`` when the value is text or a
    boolean (neither is a number)."""
    if fmt and (
        text_valued(sql_expr, dax_expr, text_names)
        or boolean_valued(sql_expr, dax_expr)
    ):
        return None, True
    return fmt, False
