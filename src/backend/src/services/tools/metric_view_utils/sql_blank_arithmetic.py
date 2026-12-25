"""Sums and differences of aggregates, the way DAX adds.

In DAX a BLANK operand of ``+`` or ``-`` counts as 0, and the result is BLANK only when
every operand is (``BLANK - BLANK`` is BLANK, ``BLANK + 5`` is 5). In SQL one NULL operand
makes the whole result NULL: ``SUM(x) FILTER (WHERE k = 'A') - SUM(x) FILTER (WHERE k = 'B')``
gives nothing for a group with no ``B`` rows, where Power BI shows the ``A`` value.

:func:`blank_as_zero_sums` rewrites such a chain to::

    CASE WHEN COALESCE(t1, t2) IS NOT NULL THEN (COALESCE(t1, 0) - COALESCE(t2, 0)) END

A term is one aggregate (``SUM``/``AVG``/``MIN``/``MAX``/``COUNT``, with or without
``FILTER (WHERE ...)``), one ``MEASURE(name)``, either in parentheses, or a number. A number is
never blank, so a chain with one needs no ``CASE``.

Left as they are, on purpose: a product (a BLANK factor gives BLANK in DAX, as NULL does in
SQL), a quotient (``sql_division`` owns division), and a chain with any other kind of term
(a ``CASE``, a product as a term), which is not rewritten in part.

It is applied by ``sql_measure_sanitizer.sanitize_measure_sql`` to every measure, whichever
path translated it, and is idempotent. Pure string functions: no I/O.
"""

from __future__ import annotations

import re

_AGGREGATE = re.compile(r"(SUM|AVG|MIN|MAX|COUNT|MEASURE)\s*\(", re.IGNORECASE)
_FILTER = re.compile(r"\s*FILTER\s*\(", re.IGNORECASE)
_NUMBER = re.compile(r"\d+(?:\.\d+)?")
_SCALE = re.compile(r"\s*[*/]\s*\d+(?:\.\d+)?\s*")
_QUOTES = "'\"`"


def _skip_quoted(text: str, i: int) -> int:
    """Index just after the quoted run that starts at ``i`` (a doubled quote or a backslash
    escapes the quote character)."""
    quote = text[i]
    i += 1
    while i < len(text):
        if text[i] == "\\" and quote != "`":
            i += 2
            continue
        if text[i] == quote:
            if text[i + 1 : i + 2] == quote:
                i += 2
                continue
            return i + 1
        i += 1
    return len(text)


def _closing(text: str, open_at: int) -> int:
    """Index of the parenthesis that closes the one at ``open_at``; -1 when it does not."""
    depth, i = 0, open_at
    while i < len(text):
        ch = text[i]
        if ch in _QUOTES:
            i = _skip_quoted(text, i)
            continue
        if ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
            if depth == 0:
                return i
        i += 1
    return -1


def _split(text: str, separators: str) -> list[tuple[str, str]] | None:
    """``[(separator before the piece, piece), ...]`` of ``text`` cut at the top-level
    ``separators``; a sign that starts an operand is not a separator. None when the
    parentheses do not balance."""
    pieces: list[tuple[str, str]] = []
    depth, start, i, before = 0, 0, 0, ""
    while i < len(text):
        ch = text[i]
        if ch in _QUOTES:
            i = _skip_quoted(text, i)
            continue
        if ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
            if depth < 0:
                return None
        elif depth == 0 and ch in separators:
            head = text[start:i].strip()
            # "a * -b", "1e-3" and a leading sign: the sign belongs to the operand.
            unary = ch in "+-" and (not head or head[-1] in "*/%(,=<>|&")
            exponent = ch in "+-" and re.search(r"\d[eE]$", head) is not None
            if not unary and not exponent:
                pieces.append((before, text[start:i]))
                before, start = ch, i + 1
        i += 1
    if depth:
        return None
    pieces.append((before, text[start:]))
    return pieces


def _unwrapped(term: str) -> str:
    text = term.strip()
    while text.startswith("(") and _closing(text, 0) == len(text) - 1:
        text = text[1:-1].strip()
    return text


def _is_aggregate(term: str) -> bool:
    """One aggregate call (with or without ``FILTER (...)``) or one ``MEASURE(name)``."""
    text = _unwrapped(term)
    head = _AGGREGATE.match(text)
    if head is None:
        return False
    close = _closing(text, head.end() - 1)
    if close < 0:
        return False
    rest = text[close + 1 :]
    if not rest.strip():
        return True
    if head.group(1).upper() == "MEASURE":
        return False
    clause = _FILTER.match(rest)
    return clause is not None and (
        _closing(rest, clause.end() - 1) == len(rest.rstrip()) - 1
    )


_NULLIF_ZERO = re.compile(r"NULLIF\s*\((.*),\s*0\s*\)", re.IGNORECASE | re.DOTALL)


def _is_quotient(term: str) -> bool:
    """A quotient of aggregates (``MEASURE(a) / NULLIF(MEASURE(b), 0)``): blank when either is."""
    pieces = _split(_unwrapped(term), "/")
    if pieces is None or len(pieces) < 2:
        return False
    for _, piece in pieces:
        text = _unwrapped(piece)
        guarded = _NULLIF_ZERO.fullmatch(text)
        if guarded is not None and _closing(text, text.index("(")) == len(text) - 1:
            text = guarded.group(1)
        if not (_is_aggregate(text) or _NUMBER.fullmatch(text.strip())):
            return False
    return True


def _chain(text: str, quotients: bool = False) -> str | None:
    """``text`` as a DAX-style sum when it is nothing but ``term (+|-) term ...``; else None.
    With ``quotients``, a quotient of aggregates is a term too (blank when DAX's DIVIDE is).
    """
    pieces = _split(text, "+-")
    if pieces is None or len(pieces) < 2:
        return None
    first = pieces[0][1].strip()
    sign = ""
    if first[:1] in ("+", "-"):
        sign, first = first[0] if first[0] == "-" else "", first[1:]
    terms = [first] + [piece.strip() for _, piece in pieces[1:]]
    aggregates = [
        t for t in terms if _is_aggregate(t) or (quotients and _is_quotient(t))
    ]
    numbers = [t for t in terms if _NUMBER.fullmatch(t)]
    if not aggregates or len(aggregates) + len(numbers) != len(terms):
        return None
    shown = [t if _NUMBER.fullmatch(t) else f"COALESCE({t}, 0)" for t in terms]
    total = sign + shown[0]
    for (operator, _), term in zip(pieces[1:], shown[1:], strict=False):
        total += f" {operator} {term}"
    if numbers:
        return f"({total})"  # a number is never blank, so neither is the sum
    return f"CASE WHEN COALESCE({', '.join(aggregates)}) IS NOT NULL THEN ({total}) END"


def _whole(text: str, quotients: bool = False) -> str | None:
    """The rewrite of an expression that is one chain, or ``(chain)`` scaled by a number."""
    body = text.strip()
    chain = _chain(body, quotients)
    if chain is not None:
        return chain
    if not body.startswith("("):
        return None
    close = _closing(body, 0)
    if close < 0 or not _SCALE.fullmatch(body[close + 1 :]):
        return None
    chain = _chain(body[1:close], quotients)
    if chain is None or not chain.startswith("CASE"):
        return None
    return f"{chain[: -len(' END')]} {body[close + 1 :].strip()} END"


def _inside(text: str, quotients: bool = False) -> str:
    """``text`` with the chains inside its parentheses rewritten (an operand of a division,
    an argument of a function)."""
    out: list[str] = []
    i, last = 0, 0
    while i < len(text):
        ch = text[i]
        if ch in _QUOTES:
            i = _skip_quoted(text, i)
            continue
        if ch == "(":
            close = _closing(text, i)
            if close < 0:
                break
            arguments = _split(text[i + 1 : close], ",") or []
            rewritten = ",".join(
                (
                    piece
                    if (new := _chain(piece, quotients)) is None
                    else piece[: len(piece) - len(piece.lstrip())] + new
                )
                for piece in (_inside(argument, quotients) for _, argument in arguments)
            )
            out.append(text[last : i + 1] + rewritten)
            i = last = close
            continue
        i += 1
    out.append(text[last:])
    return "".join(out)


def blank_as_zero_sums(sql: str, *, quotients: bool = False) -> str:
    """``sql`` with its sums and differences of aggregates made blank-as-zero (see module).

    ``quotients`` also takes a quotient of aggregates as a term (``1 - a / NULLIF(b, 0)`` is 1
    where ``a`` is blank, as ``1 - DIVIDE(a, b)`` is in DAX). Off by default: the calendar rows
    (``calendar_rows.py``) turn it on for their views, where such a group is one with no rows.
    """
    if not sql or ("+" not in sql and "-" not in sql):
        return sql
    whole = _whole(sql, quotients)
    return whole if whole is not None else _inside(sql, quotients)
