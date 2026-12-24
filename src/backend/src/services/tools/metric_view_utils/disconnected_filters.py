"""A total over a disconnected table, filtered on that table's own columns (``disconnected_totals``).

``CALCULATE(MAX(Daily[month]), Daily[Date_Flag] = "Current Date")`` over a table no relationship
reaches is still one number in every cell: the query's filters never reach the table, and the
CALCULATE filter only restricts that table's rows. It is the table's aggregate over the rows the
condition keeps, a scalar subquery with that ``WHERE``.

The conditions read here, each on columns of the aggregated table only:

* ``T[c] = <literal>``, ``<>``, ``IN { <literals> }``; ``<``, ``<=``, ``>``, ``>=`` with a number;
* ``&&``, ``||``, ``AND(a, b)``, ``OR(a, b)``, parentheses, ``KEEPFILTERS(<condition>)``;
* ``FILTER(T, <condition>)`` and ``FILTER(ALL(T), <condition>)`` as a CALCULATE argument.

Comparison as DAX makes it: text compares with text without regard to case
(``LOWER(CAST(c AS STRING)) = 'x'``), a number with a number (``TRY_CAST(c AS DOUBLE)``: a text
column is never cast implicitly), and BLANK equals ``""`` and ``0`` (a NULL row passes
``= ""``, ``= 0`` and ``<> "x"``). Every condition is TRUE or FALSE, never NULL.

Anything else in a filter is refused with the reason: a column of another table, a measure, a
function (``TODAY()``, ``SELECTEDVALUE``, ``ISFILTERED``), a variable. Pure.
"""

from __future__ import annotations

import hashlib
import re
from collections.abc import Callable
from dataclasses import dataclass

from src.utils.sql_compose import Literal

_TOKEN = re.compile(
    r"""\s*(?:
        (?P<str>"(?:[^"]|"")*")
      | (?P<num>\d+(?:\.\d+)?)
      | (?P<col>(?:'(?:[^']|'')+'|[A-Za-z_][\w.]*)\s*\[[^\]]+\])
      | (?P<qname>'(?:[^']|'')+')
      | (?P<ref>\[[^\]]+\])
      | (?P<op>&&|\|\||<>|<=|>=|==|=|<|>|\(|\)|\{|\}|,|-)
      | (?P<word>[A-Za-z_][\w.]*)
    )""",
    re.VERBOSE,
)
_COLUMN = re.compile(r"^(?:'((?:[^']|'')+)'|([A-Za-z_][\w.]*))\s*\[([^\]]+)\]$")


class Refused(Exception):
    """A filter that is not a condition on the table's own columns; the message says why."""


@dataclass(frozen=True)
class _Tok:
    kind: str
    text: str


def _tokens(text: str) -> list[_Tok]:
    out: list[_Tok] = []
    pos = 0
    text = text.rstrip()
    while pos < len(text):
        m = _TOKEN.match(text, pos)
        if m is None or m.end() == pos:
            raise Refused(f"the filter {text.strip()[:60]!r} is not read")
        kind = m.lastgroup or ""
        out.append(_Tok(kind, m.group(kind)))
        pos = m.end()
    return out


def _key(name: str) -> str:
    return re.sub(r"\s+", "", name).lower()


class _Parser:
    """A condition over ``table``'s columns, as SQL over ``alias``."""

    def __init__(
        self,
        text: str,
        table: str,
        column_of: Callable[[str], str | None],
        alias: str,
    ) -> None:
        self.toks = _tokens(text)
        self.i = 0
        self.table = table
        self.column_of = column_of
        self.alias = alias

    def peek(self, text: str | None = None) -> _Tok | None:
        tok = self.toks[self.i] if self.i < len(self.toks) else None
        if text is None or tok is None:
            return tok
        return tok if tok.text.upper() == text.upper() else None

    def take(self, text: str | None = None) -> _Tok:
        tok = self.peek(text)
        if tok is None:
            raise Refused("a filter of the total is not read")
        self.i += 1
        return tok

    def done(self) -> bool:
        return self.i >= len(self.toks)

    # condition := and ('||' and)*
    def condition(self) -> str:
        parts = [self.conjunction()]
        while self.peek("||"):
            self.take()
            parts.append(self.conjunction())
        return parts[0] if len(parts) == 1 else "(" + " OR ".join(parts) + ")"

    def conjunction(self) -> str:
        parts = [self.atom()]
        while self.peek("&&"):
            self.take()
            parts.append(self.atom())
        return parts[0] if len(parts) == 1 else "(" + " AND ".join(parts) + ")"

    def atom(self) -> str:
        tok = self.take()
        if tok.text == "(":
            inner = self.condition()
            self.take(")")
            return inner
        if tok.kind == "word":
            return self.call(tok.text.upper())
        if tok.kind == "col":
            return self.comparison(self.column(tok.text))
        if tok.kind == "ref":
            raise Refused(f"its filter reads the measure {tok.text}")
        raise Refused(f"its filter reads {tok.text!r}")

    def call(self, name: str) -> str:
        if name in ("AND", "OR"):
            self.take("(")
            a = self.condition()
            self.take(",")
            b = self.condition()
            self.take(")")
            return f"({a} {name} {b})"
        if name == "KEEPFILTERS":
            self.take("(")
            inner = self.condition()
            self.take(")")
            return inner
        if name == "FILTER":
            self.take("(")
            self.table_argument()
            self.take(",")
            inner = self.condition()
            self.take(")")
            return inner
        if self.peek("("):
            raise Refused(f"its filter calls {name}(), which depends on the query")
        raise Refused(f"its filter reads {name}, not a column of {self.table}")

    def table_argument(self) -> None:
        tok = self.take()
        if tok.kind == "word" and tok.text.upper() == "ALL" and self.peek("("):
            self.take("(")
            self.table_argument()
            self.take(")")
            return
        if tok.kind not in ("word", "qname"):
            raise Refused("its FILTER iterates something else than the table")
        name = tok.text[1:-1].replace("''", "'") if tok.kind == "qname" else tok.text
        if _key(name) != _key(self.table):
            raise Refused(f"its filter iterates {name}, another table")

    def column(self, text: str) -> str:
        m = _COLUMN.match(text.strip())
        if m is None:
            raise Refused(f"its filter reads {text.strip()}, not a plain column")
        table = (m.group(1) or "").replace("''", "'") or m.group(2)
        if _key(table) != _key(self.table):
            raise Refused(f"its filter reads {table}, another table")
        own = self.column_of(m.group(3))
        if own is None:
            raise Refused(f"its filter reads {m.group(3)}, not a column of {table}")
        return f"{self.alias}.`{own}`"

    def literal(self) -> tuple[str, str]:
        """``(kind, value)``: text or number."""
        tok = self.take()
        if tok.kind == "str":
            return "text", tok.text[1:-1].replace('""', '"')
        following = self.peek()
        if tok.text == "-" and following is not None and following.kind == "num":
            return "number", "-" + self.take().text
        if tok.kind == "num":
            return "number", tok.text
        if tok.kind == "word" and tok.text.upper() == "BLANK" and self.peek("("):
            self.take("(")
            self.take(")")
            return "blank", ""
        if tok.kind == "word" and self.peek("("):
            raise Refused(f"its filter calls {tok.text}(), which depends on the query")
        if tok.kind == "ref":
            raise Refused(f"its filter reads the measure {tok.text}")
        if tok.kind == "col":
            raise Refused(f"its filter compares with the column {tok.text}")
        if tok.text == "(":
            raise Refused(
                "its filter compares with an expression (a measure?), not a literal"
            )
        raise Refused(f"its filter compares with {tok.text!r}, not a literal")

    def comparison(self, col: str) -> str:
        if self.peek("IN"):
            self.take()
            self.take("{")
            values = [self.literal()]
            while self.peek(","):
                self.take()
                values.append(self.literal())
            self.take("}")
            return "(" + " OR ".join(_equal(col, k, v) for k, v in values) + ")"
        op = self.take().text
        if op not in ("=", "<>", "<", "<=", ">", ">="):
            raise Refused(f"its filter uses {op!r}")
        kind, value = self.literal()
        if op == "=":
            return _equal(col, kind, value)
        if op == "<>":
            return f"NOT {_equal(col, kind, value)}"
        if kind != "number":
            raise Refused("its filter orders text")
        return f"COALESCE(COALESCE(TRY_CAST({col} AS DOUBLE), 0) {op} {value}, FALSE)"


def _sql_text(value: str) -> str:
    return Literal(value.replace("\x00", "")).render("databricks")


def _equal(col: str, kind: str, value: str) -> str:
    """DAX ``=``: text without regard to case, a number as a number, BLANK as "" and 0."""
    if kind == "blank":
        return f"({col} IS NULL)"
    if kind == "text":
        test = f"LOWER(CAST({col} AS STRING)) = {_sql_text(value.lower())}"
        blank = value == ""
    else:
        test = f"TRY_CAST({col} AS DOUBLE) = {value}"
        blank = float(value) == 0
    out = f"COALESCE({test}, FALSE)"
    return f"({out} OR {col} IS NULL)" if blank else out


def where_sql(
    conditions: list[str],
    table: str,
    column_of: Callable[[str], str | None],
    alias: str,
) -> str:
    """The ``WHERE`` of CALCULATE's filter arguments (ANDed); raises ``Refused``."""
    parts = []
    for text in conditions:
        parser = _Parser(text, table, column_of, alias)
        parts.append(parser.condition())
        if not parser.done():
            raise Refused(f"the filter {text.strip()[:60]!r} is not read")
    return " AND ".join(parts)


def suffix(where: str) -> str:
    """A short name part that tells totals with different filters apart."""
    return "f" + hashlib.sha256(where.encode()).hexdigest()[:8]


# ── CALCULATE calls ────────────────────────────────────────────────────────


def _close(text: str, open_at: int) -> int:
    """The index of the ``)`` that closes the ``(`` at ``open_at``; -1 when there is none."""
    depth, quote, i = 0, "", open_at
    while i < len(text):
        ch = text[i]
        if quote:
            if ch == quote:
                quote = ""
        elif ch in "\"'":
            quote = ch
        elif ch == "[":
            i = text.find("]", i)
            if i < 0:
                return -1
        elif ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
            if depth == 0:
                return i
        i += 1
    return -1


def arguments(text: str, open_at: int, close_at: int) -> list[str]:
    """The top-level arguments between ``open_at`` and ``close_at``."""
    out, depth, start, quote = [], 0, open_at + 1, ""
    i = open_at + 1
    while i < close_at:
        ch = text[i]
        if quote:
            if ch == quote:
                quote = ""
        elif ch in "\"'":
            quote = ch
        elif ch == "[":
            i = max(i, text.find("]", i))
        elif ch in "({":
            depth += 1
        elif ch in ")}":
            depth -= 1
        elif ch == "," and depth == 0:
            out.append(text[start:i])
            start = i + 1
        i += 1
    out.append(text[start:close_at])
    return out


_CALCULATE = re.compile(r"\bCALCULATE\s*\(", re.IGNORECASE)


@dataclass(frozen=True)
class CalculateCall:
    """``CALCULATE(<first>, <filters>…)`` at ``start``..``end`` (exclusive) of a DAX text."""

    start: int
    end: int
    first: str
    filters: list[str]


def calculate_calls(dax: str) -> list[CalculateCall]:
    """Every CALCULATE call of ``dax`` (nested ones too), in order."""
    out = []
    for m in _CALCULATE.finditer(dax):
        close = _close(dax, m.end() - 1)
        if close < 0:
            continue
        args = arguments(dax, m.end() - 1, close)
        out.append(CalculateCall(m.start(), close + 1, args[0], args[1:]))
    return out
