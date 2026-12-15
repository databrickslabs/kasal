"""DAX variable-chain and DIVIDE argument helpers (pure string transforms).

``resolve_var_chain`` inlines simple scalar VAR assignments into the RETURN
expression; ``extract_divide_args`` locates the first DIVIDE(...) call and its
numerator/denominator.
"""

from __future__ import annotations

import re
from collections.abc import Mapping

# Text that is not DAX code for a name: string literals, quoted table names, [column] and
# [measure] references, and `quoted` identifiers. A variable name is never read inside them.
_NON_CODE = re.compile(r"\"(?:[^\"]|\"\")*\"|'(?:[^']|'')*'|\[[^\]]*\]|`[^`]*`")
# ``CALCULATE([measure])`` with no filter is the measure itself.
_CALCULATE_OF_MEASURE = re.compile(
    r"CALCULATE\s*\(\s*(\[[^\[\]]+\])\s*\)", re.IGNORECASE
)
# A VAR whose value is a filter or an iterator is not inlined (not a measure reference).
_NOT_INLINED = re.compile(
    r"\b(CALCULATE|SUMX|FILTER|COUNTX|AVERAGEX)\s*\(", re.IGNORECASE
)
# ``RETURN`` opens a line, and its expression may run on the lines after it.
_RETURN_KEYWORD = re.compile(r"^\s*return\b", re.IGNORECASE | re.MULTILINE)


# A value that needs no parentheses wherever it is inlined: one name, one number, one [column] or
# [measure] reference (also table-qualified), one string literal, or one function call.
_ATOM = re.compile(
    r"[A-Za-z_]\w*|\d+(?:\.\d+)?|\[[^\[\]]+\]|[A-Za-z_]\w*\[[^\]]+\]"
    r"|'[^']+'\[[^\]]+\]|\"(?:[^\"]|\"\")*\"|'(?:[^']|'')*'"
)
_CALL_START = re.compile(r"[A-Za-z_]\w*\s*\(")


def code_text(text: str) -> str:
    """``text`` with its string literals, quoted names and [bracketed] references blanked, one
    space for each character: what is left is the code a bare name could be read from, at the
    same positions as in ``text``."""
    return _NON_CODE.sub(lambda m: " " * len(m.group(0)), text)


def _closing_paren(text: str, open_at: int) -> int:
    """Index of the ``)`` that closes the ``(`` at ``open_at`` (outside strings and brackets);
    -1 when it is never closed."""
    code = code_text(text)
    depth = 0
    for index in range(open_at, len(code)):
        if code[index] == "(":
            depth += 1
        elif code[index] == ")":
            depth -= 1
            if depth == 0:
                return index
    return -1


def _is_atom(text: str) -> bool:
    """Whether ``text`` binds tighter than any operator, so it can be inlined unparenthesised:
    an atom, a parenthesised expression as a whole, or a single function call."""
    if _ATOM.fullmatch(text):
        return True
    if text.startswith("("):
        return _closing_paren(text, 0) == len(text) - 1
    call = _CALL_START.match(text)
    if call is None:
        return False
    return _closing_paren(text, call.end() - 1) == len(text) - 1


def _operand(text: str) -> str:
    """An inlined VAR value as one operand: in parentheses unless it is one atom. DAX binds a
    variable's value as a whole (``var a = [x] + [y]`` then ``a / [z]`` is ``([x] + [y]) / [z]``),
    so the text it is pasted into must not split it."""
    text = text.strip()
    return text if _is_atom(text) else f"({text})"


def _substitute(text: str, values: Mapping[str, str]) -> str:
    """``text`` with each variable in ``values`` (keys in lower case) replaced by its value.

    DAX names are case-insensitive, so ``a`` in ``var a = ...`` is ``A`` in ``RETURN``. The
    names are whole words, outside string literals and bracketed or quoted names, and are read
    in one pass, so a value that contains another name is not read again."""
    if not values:
        return text
    names = "|".join(re.escape(n) for n in sorted(values, key=len, reverse=True))
    word = re.compile(rf"(?<![\w.])({names})(?![\w(])", re.IGNORECASE)

    def code(part: str) -> str:
        return word.sub(lambda m: values[m.group(1).lower()], part)

    out: list[str] = []
    last = 0
    for match in _NON_CODE.finditer(text):
        out.append(code(text[last : match.start()]))
        out.append(match.group(0))
        last = match.end()
    out.append(code(text[last:]))
    return "".join(out)


def resolve_var_chain(dax: str) -> str:
    """Resolve chained VAR assignments and inline them into the RETURN expression.

    For example:
        var a = SUM(t[x])
        var b = A + 1
        return B
    becomes:
        var a = SUM(t[x])
        var b = A + 1
        return SUM(t[x]) + 1

    Names are case-insensitive. A variable whose value is ``CALCULATE([measure])`` is inlined as
    the measure reference (``[measure]``), which the caller translates like any other. A value
    with another filter or an iterator (``CALCULATE`` with a filter, ``SUMX``) is not inlined, and
    neither is any variable that uses it. The VAR lines themselves are kept.
    """
    # Normalize single-line multi-var
    dax = re.sub(r"\s+(?=\bvar\s)", "\n", dax, flags=re.IGNORECASE)
    dax = re.sub(r"\s+(?=\breturn\s)", "\n", dax, flags=re.IGNORECASE)
    returned = _RETURN_KEYWORD.search(dax)
    if returned is None:
        return dax
    head, tail = dax[: returned.start()], dax[returned.end() :]
    var_map: dict[str, str] = {}
    for line in head.split("\n"):
        m = re.match(r"\s*var\s+(\w+)\s*=\s*(.+)", line.strip(), re.IGNORECASE)
        if not m:
            continue
        name = m.group(1).lower()
        expr = m.group(2).strip()
        if expr.count("(") != expr.count(")"):
            continue
        measure = _CALCULATE_OF_MEASURE.fullmatch(expr)
        if measure:
            var_map[name] = measure.group(1)
            continue
        if _NOT_INLINED.search(expr):
            continue
        var_map[name] = _operand(_substitute(expr, var_map))
    if not var_map:
        return dax
    ret_expr = _substitute(tail.strip(), var_map)
    kept = head.rstrip()
    return f"{kept}\nreturn {ret_expr}" if kept else f"return {ret_expr}"


def extract_divide_args(raw: str) -> tuple[int, int, str, str] | None:
    """Return (start, end, numerator, denominator) of the first DIVIDE(...) in *raw*."""
    m = re.search(r"DIVIDE\s*\(", raw, re.IGNORECASE)
    if not m:
        return None
    div_start = m.start()
    inner_start = m.end()
    depth = 1
    pos = inner_start
    comma_positions: list[int] = []
    while pos < len(raw) and depth > 0:
        ch = raw[pos]
        if ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
            if depth == 0:
                break
        elif ch == "," and depth == 1:
            comma_positions.append(pos)
        pos += 1
    if len(comma_positions) >= 1:
        num = raw[inner_start : comma_positions[0]]
        if len(comma_positions) >= 2:
            den = raw[comma_positions[0] + 1 : comma_positions[1]]
        else:
            den = raw[comma_positions[0] + 1 : pos]
        div_end = pos + 1  # past the closing paren
        return div_start, div_end, num.strip(), den.strip()
    return None


def divide_alternate(raw: str) -> str | None:
    """The alternate result (third argument) of the first DIVIDE(...) in *raw*, stripped;
    None when the call has no third argument."""
    m = re.search(r"DIVIDE\s*\(", raw, re.IGNORECASE)
    if not m:
        return None
    depth = 1
    pos = m.end()
    commas: list[int] = []
    while pos < len(raw) and depth > 0:
        ch = raw[pos]
        if ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
            if depth == 0:
                break
        elif ch == "," and depth == 1:
            commas.append(pos)
        pos += 1
    if len(commas) < 2:
        return None
    return raw[commas[1] + 1 : pos].strip()
