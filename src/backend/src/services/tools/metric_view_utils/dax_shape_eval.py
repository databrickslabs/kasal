"""A small, exact DAX evaluator for the shapes the LLM answer's shape test can compute.

The shape test (``dax_llm_shape_tests``) builds a table of a few rows from the view's columns and
compares what the DAX gives on it with what the answer's SQL gives. This module is the DAX side.
It evaluates only what it can compute exactly and raises :class:`Unsupported` for anything else,
in which case the test is skipped (never failed):

* aggregates over the fact's rows: ``SUM``, ``AVERAGE``, ``MIN``, ``MAX``, ``COUNT``, ``COUNTA``,
  ``DISTINCTCOUNT`` (a BLANK is a value), ``DISTINCTCOUNTNOBLANK``, ``COUNTROWS``;
* row iterators over the fact or ``FILTER(<fact>, <row condition>)``: ``SUMX``, ``AVERAGEX``,
  ``MINX``, ``MAXX``, ``COUNTX``, with a row expression of columns, numbers and ``+ - * /``;
* ``CALCULATE`` with boolean filters on the fact's columns (a filter REPLACES the query's filter
  on its columns), ``KEEPFILTERS`` (intersects) and ``FILTER(<fact>, ...)`` (intersects);
* measure references (``[Name]``, by the view's DAX), ``DIVIDE`` with its alternate, ``IF``,
  ``COALESCE``, ``BLANK()``, numbers, and ``+ - * /`` with DAX's BLANK rules (``BLANK + 5`` is 5,
  ``BLANK * 5`` is BLANK);
* comparisons ``= <> < <= > >=``, ``IN { ... }``, ``&&``, ``||``, ``NOT``, with DAX's BLANK
  rules for text (``BLANK <> "A"`` is TRUE).

Anything that reads another table, removes filters (``ALL``, ``REMOVEFILTERS``), shifts time, reads
a selection, uses a variable or text is not computed. Pure functions: no I/O.
"""

from __future__ import annotations

import re
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass

Row = Mapping[str, object]
Value = float | str | bool | None


class Unsupported(Exception):
    """The DAX has a shape this evaluator does not compute exactly: the test is skipped."""


_TOKEN = re.compile(
    r"""\s*(?:
    (?P<str>"(?:[^"]|"")*")
    |(?P<num>\d+(?:\.\d+)?)
    |(?P<col>(?:'(?:[^']|'')+'|[A-Za-z_][\w]*)?\[[^\]]+\])
    |(?P<name>[A-Za-z_][\w.]*)
    |(?P<op>&&|\|\||<>|<=|>=|[=<>+\-*/(),{}&])
    )""",
    re.VERBOSE,
)
_COMMENT = re.compile(r"//[^\n]*|--[^\n]*|/\*.*?\*/", re.DOTALL)
_AGGREGATES = {
    "SUM",
    "AVERAGE",
    "MIN",
    "MAX",
    "COUNT",
    "COUNTA",
    "DISTINCTCOUNT",
    "DISTINCTCOUNTNOBLANK",
}
_ITERATORS = {"SUMX", "AVERAGEX", "MINX", "MAXX", "COUNTX"}
_MAX_DEPTH = 6


def letters(name: str) -> str:
    """A name's letters and digits, lower case: how a DAX column is matched to a SQL column."""
    return re.sub(r"[^0-9a-z]", "", name.lower())


def tokenize(dax: str) -> list[tuple[str, str]]:
    text = _COMMENT.sub(" ", dax or "")
    out: list[tuple[str, str]] = []
    pos = 0
    while pos < len(text):
        if text[pos:].strip() == "":
            break
        match = _TOKEN.match(text, pos)
        if match is None or match.end() == pos:
            raise Unsupported(f"unreadable DAX near {text[pos:pos + 12]!r}")
        kind = match.lastgroup or ""
        out.append((kind, match.group(kind)))
        pos = match.end()
    return out


@dataclass(frozen=True)
class Filter:
    """One filter of the context: the columns it is on (None: a table filter, every column)."""

    columns: frozenset[str] | None
    keep: Callable[[Row], bool]


class _Parser:
    """Recursive descent over the tokens, to tuples: ``(kind, ...)``."""

    def __init__(self, tokens: list[tuple[str, str]]):
        self.tokens = tokens
        self.i = 0

    def peek(self, offset: int = 0) -> tuple[str, str]:
        j = self.i + offset
        return self.tokens[j] if j < len(self.tokens) else ("eof", "")

    def take(self, value: str | None = None) -> tuple[str, str]:
        token = self.peek()
        if value is not None and token[1].upper() != value:
            raise Unsupported(f"expected {value}, found {token[1]!r}")
        self.i += 1
        return token

    def parse(self) -> tuple:
        node = self.expr()
        if self.peek()[0] != "eof":
            raise Unsupported(f"unexpected {self.peek()[1]!r}")
        return node

    def expr(self) -> tuple:
        node = self.conj()
        while self.peek()[1] == "||":
            self.take()
            node = ("or", node, self.conj())
        return node

    def conj(self) -> tuple:
        node = self.comparison()
        while self.peek()[1] == "&&":
            self.take()
            node = ("and", node, self.comparison())
        return node

    def comparison(self) -> tuple:
        node = self.additive()
        kind, value = self.peek()
        if value in ("=", "<>", "<", "<=", ">", ">="):
            self.take()
            return ("cmp", value, node, self.additive())
        if kind == "name" and value.upper() == "IN":
            self.take()
            self.take("{")
            items = [self.additive()]
            while self.peek()[1] == ",":
                self.take()
                items.append(self.additive())
            self.take("}")
            return ("in", node, items)
        return node

    def additive(self) -> tuple:
        node = self.term()
        while self.peek()[1] in ("+", "-"):
            op = self.take()[1]
            node = ("bin", op, node, self.term())
        if self.peek()[1] == "&":
            raise Unsupported("text concatenation")
        return node

    def term(self) -> tuple:
        node = self.unary()
        while self.peek()[1] in ("*", "/"):
            op = self.take()[1]
            node = ("bin", op, node, self.unary())
        return node

    def unary(self) -> tuple:
        if self.peek()[1] == "-":
            self.take()
            return ("neg", self.unary())
        if self.peek()[1] == "+":
            self.take()
            return self.unary()
        return self.atom()

    def atom(self) -> tuple:
        kind, value = self.take()
        if kind == "num":
            return ("num", float(value))
        if kind == "str":
            return ("str", value[1:-1].replace('""', '"'))
        if kind == "col":
            table, _, column = value.partition("[")
            table = table.strip().strip("'").replace("''", "'")
            column = column[:-1]
            return ("col", table, column) if table else ("ref", column)
        if value == "(":
            node = self.expr()
            self.take(")")
            return node
        if kind == "name":
            upper = value.upper()
            if self.peek()[1] == "(":
                self.take("(")
                args: list[tuple] = []
                if self.peek()[1] != ")":
                    args.append(self.expr())
                    while self.peek()[1] == ",":
                        self.take()
                        args.append(self.expr())
                self.take(")")
                return ("call", upper, args)
            if upper in ("TRUE", "FALSE"):
                return ("bool", upper == "TRUE")
            if upper in ("VAR", "RETURN"):
                raise Unsupported("variables")
            return ("table", value)
        raise Unsupported(f"unexpected {value!r}")


def parse(dax: str) -> tuple:
    return _Parser(tokenize(dax)).parse()


class Evaluator:
    """Evaluates parsed DAX over ``rows`` of the fact ``fact``. ``measures``: the view's DAX by
    Power BI name (for ``[Name]``); ``column_key``: maps a DAX column name to the row key.
    """

    def __init__(
        self,
        fact: str,
        rows: Sequence[Row],
        measures: Mapping[str, str],
        column_key: Callable[[str], str],
    ):
        self.fact = letters(fact)
        self.rows = list(rows)
        self.measures = {name.strip().lower(): dax for name, dax in measures.items()}
        self.column_key = column_key

    # -- tables and filters -------------------------------------------------------------------
    def _column(self, node: tuple) -> str:
        if node[0] != "col" or letters(node[1]) != self.fact:
            raise Unsupported("a column of another table")
        return self.column_key(node[2])

    def _visible(self, context: list[Filter]) -> list[Row]:
        return [r for r in self.rows if all(f.keep(r) for f in context)]

    def _table_rows(self, node: tuple, context: list[Filter]) -> list[Row]:
        if node[0] == "table" and letters(node[1]) == self.fact:
            return self._visible(context)
        if node[0] == "call" and node[1] == "FILTER" and len(node[2]) == 2:
            rows = self._table_rows(node[2][0], context)
            return [r for r in rows if self._truth(self.row_value(node[2][1], r))]
        raise Unsupported("a table expression other than the fact or FILTER over it")

    def _columns_of(self, node: tuple) -> set[str]:
        if node[0] == "col":
            return {self._column(node)}
        if node[0] in ("ref", "call", "table"):
            raise Unsupported("a filter argument that is not a condition on columns")
        out: set[str] = set()
        for part in node[1:]:
            if isinstance(part, tuple):
                out |= self._columns_of(part)
            elif isinstance(part, list):
                for item in part:
                    out |= self._columns_of(item)
        return out

    def _filter_of(
        self, arg: tuple, outer: list[Filter]
    ) -> tuple[Filter, frozenset[str]]:
        """One CALCULATE filter argument: the filter, and the columns whose outer filters it
        replaces (none for ``KEEPFILTERS`` and ``FILTER(<fact>, ...)``, which intersect).
        """
        if arg[0] == "call" and arg[1] == "KEEPFILTERS" and len(arg[2]) == 1:
            cond = arg[2][0]
            columns = frozenset(self._columns_of(cond))
            return Filter(columns, self._predicate(cond)), frozenset()
        if arg[0] == "call" and arg[1] == "FILTER":
            keep = {id(r) for r in self._table_rows(arg, outer)}

            def _kept(row: Row) -> bool:
                return id(row) in keep

            return Filter(None, _kept), frozenset()
        columns = frozenset(self._columns_of(arg))
        if not columns:
            raise Unsupported("a filter on no column")
        return Filter(columns, self._predicate(arg)), columns

    def _predicate(self, cond: tuple) -> Callable[[Row], bool]:
        def _keep(row: Row) -> bool:
            return self._truth(self.row_value(cond, row))

        return _keep

    def _calculate_context(
        self, args: list[tuple], outer: list[Filter]
    ) -> list[Filter]:
        """The context of ``CALCULATE(e, args...)``: the outer filters a boolean argument's columns
        replace are dropped; the arguments themselves intersect each other."""
        added: list[Filter] = []
        replaced: set[str] = set()
        for arg in args:
            new, columns = self._filter_of(arg, outer)
            added.append(new)
            replaced |= columns
        kept: list[Filter] = []
        for f in outer:
            if replaced and f.columns is None:
                raise Unsupported("a column filter over a table filter")
            if f.columns and f.columns <= replaced:
                continue
            if f.columns and f.columns & replaced:
                raise Unsupported("a filter that replaces part of another")
            kept.append(f)
        return [*kept, *added]

    # -- values -------------------------------------------------------------------------------
    @staticmethod
    def _truth(value: Value) -> bool:
        if value is None:
            return False
        if isinstance(value, bool):
            return value
        if isinstance(value, (int, float)):
            return value != 0
        raise Unsupported("text as a condition")

    @staticmethod
    def _number(value: Value) -> float | None:
        if value is None or isinstance(value, bool):
            return None if value is None else float(value)
        if isinstance(value, (int, float)):
            return float(value)
        raise Unsupported("text where a number is needed")

    def _arith(self, op: str, a: Value, b: Value) -> Value:
        x, y = self._number(a), self._number(b)
        if op in ("+", "-"):
            if x is None and y is None:
                return None
            x, y = x or 0.0, y or 0.0
            return x + y if op == "+" else x - y
        if op == "*":
            return None if x is None or y is None else x * y
        if x is None:
            return None
        if not y:
            raise Unsupported("a division by zero or BLANK (infinite in DAX)")
        return x / y

    @staticmethod
    def _compare(op: str, a: Value, b: Value) -> bool:
        if isinstance(a, str) or isinstance(b, str):
            if (isinstance(a, (int, float)) and not isinstance(a, bool)) or (
                isinstance(b, (int, float)) and not isinstance(b, bool)
            ):
                raise Unsupported("text compared with a number")
            if a == "" or b == "":
                raise Unsupported("a comparison with an empty text")
            s, t = (
                str(a or "").casefold(),
                str(b or "").casefold(),
            )  # DAX compares text case-blind
            if op in ("=", "<>"):
                return (s == t) == (op == "=")
            raise Unsupported("an ordering of text")
        x = 0.0 if a is None else float(a)
        y = 0.0 if b is None else float(b)
        if op in ("=", "<>"):
            return (x == y) == (op == "=")
        if op == "<":
            return x < y
        if op == "<=":
            return x <= y
        if op == ">":
            return x > y
        return x >= y

    def _in(self, value: Value, items: list[Value]) -> bool:
        if value is None and any(i in (0, 0.0, "") for i in items):
            raise Unsupported("BLANK tested against 0 or an empty text")
        return any(value is not None and self._compare("=", value, i) for i in items)

    def row_value(self, node: tuple, row: Row) -> Value:
        """A row expression: columns of the row, numbers, text and arithmetic, no aggregate."""
        kind = node[0]
        if kind == "col":
            return cell(row.get(self._column(node)))
        if kind in ("num", "str", "bool"):
            literal: Value = node[1]
            return literal
        if kind == "bin":
            return self._arith(
                node[1], self.row_value(node[2], row), self.row_value(node[3], row)
            )
        if kind == "neg":
            value = self._number(self.row_value(node[1], row))
            return None if value is None else -value
        if kind == "cmp":
            return self._compare(
                node[1], self.row_value(node[2], row), self.row_value(node[3], row)
            )
        if kind == "in":
            return self._in(
                self.row_value(node[1], row), [self.row_value(i, row) for i in node[2]]
            )
        if kind == "and":
            return self._truth(self.row_value(node[1], row)) and self._truth(
                self.row_value(node[2], row)
            )
        if kind == "or":
            return self._truth(self.row_value(node[1], row)) or self._truth(
                self.row_value(node[2], row)
            )
        if kind == "call" and node[1] == "NOT" and len(node[2]) == 1:
            return not self._truth(self.row_value(node[2][0], row))
        if kind == "call" and node[1] == "BLANK" and not node[2]:
            return None
        raise Unsupported("a row expression with a measure, an aggregate or a function")

    def value(self, node: tuple, context: list[Filter], depth: int = 0) -> Value:
        """A scalar in the filter context ``context`` (no row context)."""
        if depth > _MAX_DEPTH:
            raise Unsupported("too deep")
        kind = node[0]
        if kind in ("num", "bool"):
            constant: Value = node[1]
            return constant
        if kind == "str":
            raise Unsupported("a text measure")
        if kind == "ref":
            dax = self.measures.get(node[1].strip().lower())
            if dax is None:
                raise Unsupported(f"[{node[1]}] has no DAX in this view")
            return self.value(parse(dax), context, depth + 1)
        if kind == "bin":
            a = self.value(node[2], context, depth + 1)
            return self._arith(node[1], a, self.value(node[3], context, depth + 1))
        if kind == "neg":
            value = self._number(self.value(node[1], context, depth + 1))
            return None if value is None else -value
        if kind == "cmp":
            a = self.value(node[2], context, depth + 1)
            return self._compare(node[1], a, self.value(node[3], context, depth + 1))
        if kind in ("and", "or"):
            a = self._truth(self.value(node[1], context, depth + 1))
            b = self._truth(self.value(node[2], context, depth + 1))
            return (a and b) if kind == "and" else (a or b)
        if kind == "call":
            return self._call(node[1], node[2], context, depth)
        raise Unsupported(f"a {kind} where a value is needed")

    def _call(
        self, name: str, args: list[tuple], context: list[Filter], depth: int
    ) -> Value:
        if name in _AGGREGATES and len(args) == 1:
            key = self._column(args[0])
            return _aggregate(name, [cell(r.get(key)) for r in self._visible(context)])
        if name == "COUNTROWS" and len(args) == 1:
            return float(len(self._table_rows(args[0], context))) or None
        if name in _ITERATORS and len(args) == 2:
            rows = self._table_rows(args[0], context)
            values = [self.row_value(args[1], r) for r in rows]
            if name == "COUNTX":
                return float(sum(v is not None for v in values)) or None
            return _aggregate(name[:-1], values)
        if name == "CALCULATE" and args:
            return self.value(
                args[0], self._calculate_context(args[1:], context), depth + 1
            )
        if name == "DIVIDE" and len(args) in (2, 3):
            a = self._number(self.value(args[0], context, depth + 1))
            b = self._number(self.value(args[1], context, depth + 1))
            if not b:
                return (
                    self._number(self.value(args[2], context, depth + 1))
                    if len(args) == 3
                    else None
                )
            return None if a is None else a / b
        if name == "IF" and len(args) in (2, 3):
            if self._truth(self.value(args[0], context, depth + 1)):
                return self.value(args[1], context, depth + 1)
            return self.value(args[2], context, depth + 1) if len(args) == 3 else None
        if name == "COALESCE" and args:
            for arg in args:
                value = self.value(arg, context, depth + 1)
                if value is not None:
                    return value
            return None
        if name == "BLANK" and not args:
            return None
        if name == "NOT" and len(args) == 1:
            return not self._truth(self.value(args[0], context, depth + 1))
        raise Unsupported(f"{name}()")


def cell(value: object) -> Value:
    """A row's value as the evaluator reads it: a number as float, text, BLANK."""
    if value is None or isinstance(value, (str, bool, float)):
        return value
    if isinstance(value, int):
        return float(value)
    raise Unsupported("a value that is no number or text")


def _aggregate(name: str, values: list[Value]) -> Value:
    if name == "DISTINCTCOUNT":
        return float(len({v for v in values})) or None
    present = [v for v in values if v is not None]
    if name == "DISTINCTCOUNTNOBLANK":
        return float(len(set(present))) or None
    if name in ("COUNT", "COUNTA"):
        return float(len(present)) or None
    if any(isinstance(v, str) for v in present):
        raise Unsupported("an aggregate of text")
    numbers = [float(v) for v in present if isinstance(v, (int, float))]
    if not numbers:
        return None
    if name == "SUM":
        return sum(numbers)
    if name == "AVERAGE":
        return sum(numbers) / len(numbers)
    if name == "MIN":
        return min(numbers)
    if name == "MAX":
        return max(numbers)
    raise Unsupported(f"{name}()")


def dax_columns(dax: str) -> list[tuple[str, str]]:
    """Every ``(table, column)`` the DAX names, in order, without repeats."""
    out: list[tuple[str, str]] = []
    for kind, value in tokenize(dax):
        if kind == "col" and not value.startswith("["):
            table, _, column = value.partition("[")
            pair = (table.strip().strip("'"), column[:-1])
            if pair not in out:
                out.append(pair)
    return out
