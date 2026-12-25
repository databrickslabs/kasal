"""``SUMX(T, T[a] + T[b] + ...)``: a row expression summed over the table.

DAX adds the non-blank terms of a row: a row where one term is blank still counts the others.
``SUM(source.a + source.b)`` in SQL makes the whole row NULL when one term is NULL, so the row
drops out of the sum. Each term is therefore taken as ``COALESCE(term, 0)``.

All-blank rows: a row whose terms are all blank is blank in DAX and contributes nothing;
``COALESCE(term, 0)`` gives it 0, which is the same sum. The total of a set where every row is
all-blank is blank in DAX, but 0 in SQL, so the emitted measure is NULL when no row has a
non-null term (``COUNT(COALESCE(a, b, ...)) = 0``), as Power BI shows blank.
"""

from __future__ import annotations

import re

_TERM = r"'?[A-Za-z_]\w*'?\[\w+\]"
_TERMS = re.compile(rf"\s*[+-]?\s*{_TERM}(?:\s*[+-]\s*{_TERM})*\s*", re.IGNORECASE)
_SUMX_TERMS = re.compile(
    r"\s*(CALCULATE\s*\(\s*)?SUMX\s*\(\s*(\w+)\s*,\s*(.+?)\s*\)(\s*\))?\s*",
    re.IGNORECASE | re.DOTALL,
)
_ONE_TERM = re.compile(r"\s*([+-]?)\s*'?[A-Za-z_]\w*'?\[(\w+)\]\s*")


def match_sumx_terms(dax: str) -> dict | None:
    """``{"terms": ...}`` for signed column terms (see ``_match_terms``), else the row-expression
    match of :func:`match_sumx_row`."""
    return _match_terms(dax) or match_sumx_row(dax)


def _match_terms(dax: str) -> dict | None:
    """``{"terms": [(sign, column), ...]}`` for ``SUMX(T, T[a] +/- T[b] ...)`` (optionally
    inside one CALCULATE), when the row expression is nothing but signed column terms.
    """
    m = _SUMX_TERMS.fullmatch(dax)
    if not m:
        return None
    wrapped, closed = m.group(1) is not None, m.group(4) is not None
    if wrapped != closed:
        return None
    body = m.group(3)
    if not _TERMS.fullmatch(body):
        return None
    terms = [
        (t.group(1) or "+", t.group(2))
        for t in (_ONE_TERM.fullmatch(p) for p in _split_signed(body))
        if t is not None
    ]
    if len(terms) < 2:
        return None  # a single term is the simple SUMX, handled elsewhere
    return {"terms": terms}


def _split_signed(body: str) -> list[str]:
    """``a + b - c`` as ``["a", "+ b", "- c"]`` (each piece keeps its sign)."""
    return [p for p in re.split(r"(?=[+-])", body.strip()) if p.strip()]


def translate_sumx_terms(match: dict, table_key: str) -> tuple[str | None, str]:
    """SQL for a match from :func:`match_sumx_terms`: ``(sql, "")``, or a reason when the
    iterator is over a table that is not the measure's fact (its columns are not this view's).
    """
    if "sql" in match:
        if str(match["table"]).lower() != table_key.lower():
            return (
                None,
                f"SUMX over {match['table']}, which is not the fact {table_key}",
            )
        return match["sql"], ""
    return _terms_sql(match["terms"])


def _terms_sql(terms: list[tuple[str, str]]) -> tuple[str, str]:
    pieces = []
    for i, (sign, col) in enumerate(terms):
        term = f"COALESCE(source.{col}, 0)"
        if i == 0:
            pieces.append(f"-{term}" if sign == "-" else term)
        else:
            pieces.append(f"{sign} {term}")
    total = " ".join(pieces)
    any_term = ", ".join(f"source.{col}" for _, col in terms)
    return (
        f"CASE WHEN COUNT(COALESCE({any_term})) = 0 THEN NULL "
        f"ELSE SUM({total}) END",
        "",
    )


_ROW_SUMX = re.compile(
    r"\s*SUMX\s*\(\s*'?(\w+)'?\s*,\s*(.+?)\s*\)\s*", re.IGNORECASE | re.DOTALL
)
_ROW_TOKEN = re.compile(r"\s*(?:(?:'(\w+)'|(\w+))\[(\w+)\]|(\d+(?:\.\d+)?)|([-+*()]))")


def _row_tokens(body: str) -> list[tuple] | None:
    """Tokens of a row expression: ``('col', table, column)``, ``('num', text)``, or an operator
    ``('op', char)``. None when the text holds anything else."""
    tokens: list[tuple] = []
    pos = 0
    text = body.strip()
    while pos < len(text):
        match = _ROW_TOKEN.match(text, pos)
        if match is None or match.end() == pos:
            return None
        if match.group(3) is not None:
            tokens.append(("col", match.group(1) or match.group(2), match.group(3)))
        elif match.group(4) is not None:
            tokens.append(("num", match.group(4)))
        else:
            tokens.append(("op", match.group(5)))
        pos = match.end()
    return tokens


def _row_sql(tokens: list[tuple]) -> tuple[str, str] | None:
    """SQL of a row expression of ``+ - *`` over columns and numbers, parenthesised, with the
    table of its columns; None when it is not one. A DAX blank propagates through ``+ - *``
    exactly as a SQL NULL does, so the row is left out of the SUM in both."""
    pos = 0

    def atom() -> tuple[str, str] | None:
        nonlocal pos
        if pos >= len(tokens):
            return None
        kind = tokens[pos]
        if kind[0] == "col":
            pos += 1
            return f"source.{kind[2]}", kind[1]
        if kind[0] == "num":
            pos += 1
            return kind[1], ""
        if kind == ("op", "("):
            pos += 1
            inner = expr()
            if inner is None or pos >= len(tokens) or tokens[pos] != ("op", ")"):
                return None
            pos += 1
            return f"({inner[0]})", inner[1]
        return None

    def product() -> tuple[str, str] | None:
        nonlocal pos
        left = atom()
        while left is not None and pos < len(tokens) and tokens[pos] == ("op", "*"):
            pos += 1
            right = atom()
            if right is None:
                return None
            left = (f"{left[0]} * {right[0]}", left[1] or right[1])
        return left

    def expr() -> tuple[str, str] | None:
        nonlocal pos
        left = product()
        while (
            left is not None
            and pos < len(tokens)
            and tokens[pos] in (("op", "+"), ("op", "-"))
        ):
            operator = tokens[pos][1]
            pos += 1
            right = product()
            if right is None:
                return None
            left = (f"{left[0]} {operator} {right[0]}", left[1] or right[1])
        return left

    result = expr()
    if result is None or pos != len(tokens):
        return None
    return result


def match_sumx_row(dax: str) -> dict | None:
    """``{"table", "sql"}`` for ``SUMX(T, <row expression>)`` where the row expression is
    ``+ - *`` over T's columns and numbers (``SUMX(Sales, Sales[q] * Sales[p] * (1 - Sales[d]))``):
    the SUM of the row SQL. The table is checked by the translator (it must be the measure's fact).
    """
    match = _ROW_SUMX.fullmatch(dax)
    if match is None:
        return None
    table, body = match.group(1), match.group(2)
    tokens = _row_tokens(body)
    # A bare column is the simple SUMX (dax_whole_call.sumx_of_column), not a row expression.
    if not tokens or len(tokens) < 3 or not any(t[0] == "col" for t in tokens):
        return None
    if any(t[0] == "col" and t[1].lower() != table.lower() for t in tokens):
        return None
    built = _row_sql(tokens)
    if built is None or built[1].lower() not in ("", table.lower()):
        return None
    return {"table": table, "sql": f"SUM({built[0]})"}
