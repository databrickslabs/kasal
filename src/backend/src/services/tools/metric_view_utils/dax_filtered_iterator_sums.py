"""``SUMX(FILTER(T, <cond>), T[x])`` terms added or subtracted: a rule, so the LLM is not asked.

Covered, when ``T`` is the view's own fact and every column read is a column of ``T``:

* ``VAR a = CALCULATE(SUMX(FILTER(T, T[c] = "v"), T[x])) VAR b = ... RETURN a - b`` (each
  variable is one filtered iterator, with or without the ``CALCULATE`` around it; the result
  is the variables combined with ``+`` and ``-``, or one of them);
* the same terms written inline: ``SUMX(FILTER(T, ...), T[x]) + SUMX(FILTER(T, ...), T[y])``.

Each term is ``SUM(source.x) FILTER (WHERE source.c = 'v')``, built by the translator's
existing single-term rule. The terms are combined the way DAX adds (``sql_blank_arithmetic``):
a term with no rows counts as 0, and the result is NULL only when every term is.

Not covered here: a product or quotient of the variables, a variable that is anything else
(a measure reference, a second ``CALCULATE`` argument), a table that is not the fact. Those
are left to the rules that read them, or stay a gap.
"""

from __future__ import annotations

import re
from typing import Callable

from .dax_whole_call import filtered_iterator, whole_call_args
from .sql_blank_arithmetic import blank_as_zero_sums

_KEYWORD = re.compile(r"\b(VAR|RETURN)\b", re.IGNORECASE)
_ASSIGNMENT = re.compile(r"\s*(\w+)\s*=\s*(.+?)\s*", re.DOTALL)
_SIGNED_NAME = re.compile(r"\s*([+-]?)\s*(\w+)\s*")
_TABLE_OF_COLUMN = re.compile(r"(?:'([^']+)'|(\w+))\s*\[")


def _top_level(text: str, pattern: re.Pattern[str]) -> list[re.Match[str]]:
    """Matches of ``pattern`` outside parentheses and string literals."""
    found: list[re.Match[str]] = []
    depth, i, in_string = 0, 0, False
    while i < len(text):
        ch = text[i]
        if ch == '"':
            in_string = not in_string
        elif not in_string:
            if ch == "(":
                depth += 1
            elif ch == ")":
                depth -= 1
            elif depth == 0 and (m := pattern.match(text, i)):
                found.append(m)
                i = m.end()
                continue
        i += 1
    return found


def _own_filtered_sumx(text: str, fact: str) -> dict | None:
    """The part of ``SUMX(FILTER(fact, <cond>), fact[x])`` (optionally in one ``CALCULATE``)
    whose condition reads only the fact's columns; None for anything else."""
    part = filtered_iterator(text, "SUMX")
    arguments = whole_call_args(text, "SUMX", in_calculate=True)
    if part is None or not arguments:
        return None
    tables = [
        quoted or bare
        for quoted, bare in _TABLE_OF_COLUMN.findall(
            f"{arguments[1]} {part['condition']}"
        )
    ]
    if any(t.lower() != fact.lower() for t in [part["table"], *tables]):
        return None
    return part


def _signed_pieces(text: str) -> list[tuple[str, str]] | None:
    """``a - b + c`` as ``[("+", "a"), ("-", "b"), ("+", "c")]``, cut at the top-level signs."""
    signs = _top_level(text, re.compile(r"[+-]"))
    pieces: list[tuple[str, str]] = []
    start, sign = 0, "+"
    for m in signs:
        head = text[start : m.start()].strip()
        if not head:
            if pieces or start:
                return None  # two operators in a row
            sign = m.group(0)
        else:
            pieces.append((sign, head))
            sign = m.group(0)
        start = m.end()
    tail = text[start:].strip()
    if not tail:
        return None
    pieces.append((sign, tail))
    return pieces


def _unwrapped(text: str) -> str:
    body = text.strip()
    while body.startswith("(") and body.endswith(")"):
        inner = body[1:-1]
        depth = 0
        for ch in inner:
            depth += (ch == "(") - (ch == ")")
            if depth < 0:
                return body
        body = inner.strip()
    return body


def match_filtered_iterator_sum(dax: str, fact: str) -> dict | None:
    """``{"terms": [(sign, part), ...]}`` for the shapes of this module, else None."""
    text = "\n".join(
        line for line in dax.split("\n") if not line.strip().startswith("//")
    ).strip()
    if not fact or "FILTER" not in text.upper():
        return None
    keywords = _top_level(text, _KEYWORD)
    if not keywords:
        pieces = _signed_pieces(text)
        if not pieces or len(pieces) < 2:
            return None  # one term is the simple filtered SUMX rule
        terms: list[tuple[str, dict]] = []
        for sign, piece in pieces:
            part = _own_filtered_sumx(_unwrapped(piece), fact)
            if part is None:
                return None
            terms.append((sign, part))
        return {"terms": terms}
    if keywords[0].start() != 0 or keywords[-1].group(1).upper() != "RETURN":
        return None
    variables: dict[str, dict] = {}
    for keyword, following in zip(keywords, keywords[1:], strict=False):
        if keyword.group(1).upper() != "VAR":
            return None  # a second RETURN
        assignment = _ASSIGNMENT.fullmatch(text[keyword.end() : following.start()])
        if assignment is None:
            return None
        part = _own_filtered_sumx(assignment.group(2), fact)
        if part is None:
            return None
        variables[assignment.group(1).lower()] = part
    result = _signed_pieces(_unwrapped(text[keywords[-1].end() :]))
    if not result or not variables:
        return None
    terms = []
    for sign, piece in result:
        name = _unwrapped(piece).lower()
        if name not in variables:
            return None
        terms.append((sign, variables[name]))
    return {"terms": terms}


def translate_filtered_iterator_sum(
    match: dict, term_sql: Callable[[dict], tuple[str | None, str]]
) -> tuple[str | None, str]:
    """SQL of a match: ``term_sql(part)`` gives each term (or a gap), combined as DAX adds."""
    pieces: list[str] = []
    for index, (sign, part) in enumerate(match["terms"]):
        sql, reason = term_sql(part)
        if not sql:
            return None, reason or "Untranslatable filtered SUMX term"
        if index == 0:
            pieces.append(f"-({sql})" if sign == "-" else sql)
        else:
            pieces.append(f"{sign} {sql}")
    return blank_as_zero_sums(" ".join(pieces)), ""
