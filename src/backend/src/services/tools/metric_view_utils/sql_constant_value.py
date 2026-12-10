"""The value of a SQL expression of constants: numbers, NULL, arithmetic, ``CASE``, ``COALESCE``,
``NULLIF``, ``ROUND``, ``ABS``, ``TRY_DIVIDE``.

``calendar_rows`` uses it to tell which measures are not blank over no rows: each aggregate is put as
NULL and the rest is evaluated. NULL follows SQL: an operand NULL makes arithmetic and comparison
NULL, a division by 0 is NULL, a ``CASE`` branch is taken only when its condition is true.

Pure functions: no I/O. Anything else raises ``ValueError`` (the caller takes it as unknown).
"""

from __future__ import annotations

import re
from typing import Optional

Value = Optional[object]  # None (NULL), a number, a string or a bool

_TOKEN = re.compile(
    r"\s*(?:(\d+(?:\.\d*)?(?:[eE][-+]?\d+)?)|('(?:[^']|'')*')|([A-Za-z_]\w*)|(<>|!=|<=|>=|[-+*/%(),=<>]))"
)
_FUNCTIONS = frozenset(
    {"COALESCE", "IFNULL", "NVL", "NULLIF", "ROUND", "ABS", "TRY_DIVIDE"}
)


def _tokens(text: str) -> list[str]:
    out, at = [], 0
    while at < len(text):
        if text[at:].strip() == "":
            break
        match = _TOKEN.match(text, at)
        if match is None:
            raise ValueError(f"cannot read {text[at:at + 20]!r}")
        out.append(next(g for g in match.groups() if g is not None))
        at = match.end()
    return out


def _arith(op: str, a: Value, b: Value) -> Value:
    if a is None or b is None:
        return None
    if not isinstance(a, (int, float)) or not isinstance(b, (int, float)):
        raise ValueError("arithmetic on a value that is not a number")
    if op == "+":
        return a + b
    if op == "-":
        return a - b
    if op == "*":
        return a * b
    if b == 0:
        return None
    return a / b if op == "/" else a % b


def _compare(op: str, a: Value, b: Value) -> Value:
    if a is None or b is None:
        return None
    ops = {"=": a == b, "<>": a != b, "!=": a != b}
    if op in ops:
        return ops[op]
    if not isinstance(a, (int, float)) or not isinstance(b, (int, float)):
        raise ValueError("ordering a value that is not a number")
    return {"<": a < b, ">": a > b, "<=": a <= b, ">=": a >= b}[op]


class _Parser:
    def __init__(self, text: str) -> None:
        self.tokens = _tokens(text)
        self.at = 0

    def peek(self) -> str:
        return self.tokens[self.at].upper() if self.at < len(self.tokens) else ""

    def take(self, expected: str | None = None) -> str:
        if self.at >= len(self.tokens):
            raise ValueError("unexpected end")
        token = self.tokens[self.at]
        if expected is not None and token.upper() != expected:
            raise ValueError(f"expected {expected}, found {token}")
        self.at += 1
        return token

    def done(self) -> Value:
        value = self.or_()
        if self.at != len(self.tokens):
            raise ValueError(f"unexpected {self.tokens[self.at]}")
        return value

    def or_(self) -> Value:
        value = self.and_()
        while self.peek() == "OR":
            self.take()
            other = self.and_()
            value = (
                True
                if True in (value, other)
                else (None if None in (value, other) else False)
            )
        return value

    def and_(self) -> Value:
        value = self.not_()
        while self.peek() == "AND":
            self.take()
            other = self.not_()
            value = (
                False
                if False in (value, other)
                else (None if None in (value, other) else True)
            )
        return value

    def not_(self) -> Value:
        if self.peek() == "NOT":
            self.take()
            value = self.not_()
            return None if value is None else not value
        return self.comparison()

    def comparison(self) -> Value:
        value = self.additive()
        if self.peek() == "IS":
            self.take()
            negated = self.peek() == "NOT"
            if negated:
                self.take()
            self.take("NULL")
            return (value is not None) if negated else (value is None)
        if self.peek() in ("=", "<>", "!=", "<", ">", "<=", ">="):
            op = self.take()
            return _compare(op, value, self.additive())
        return value

    def additive(self) -> Value:
        value = self.term()
        while self.peek() in ("+", "-"):
            op = self.take()
            value = _arith(op, value, self.term())
        return value

    def term(self) -> Value:
        value = self.unary()
        while self.peek() in ("*", "/", "%"):
            op = self.take()
            value = _arith(op, value, self.unary())
        return value

    def unary(self) -> Value:
        if self.peek() == "-":
            self.take()
            return _arith("-", 0, self.unary())
        if self.peek() == "+":
            self.take()
        return self.primary()

    def primary(self) -> Value:
        token = self.take()
        upper = token.upper()
        if token[0].isdigit():
            return float(token)
        if token.startswith("'"):  # a text literal: the text between its quotes
            return token.strip("'").replace("''", "'") if len(token) > 2 else ""
        if upper in ("NULL", "TRUE", "FALSE"):
            return {"NULL": None, "TRUE": True, "FALSE": False}[upper]
        if token == "(":
            value = self.or_()
            self.take(")")
            return value
        if upper == "CASE":
            return self.case()
        if upper in _FUNCTIONS:
            return self.function(upper)
        raise ValueError(f"cannot evaluate {token}")

    def case(self) -> Value:
        result: Value = None
        chosen = False
        while self.peek() == "WHEN":
            self.take()
            condition = self.or_()
            self.take("THEN")
            value = self.or_()
            if not chosen and condition is True:
                result, chosen = value, True
        if self.peek() == "ELSE":
            self.take()
            value = self.or_()
            if not chosen:
                result = value
        self.take("END")
        return result

    def function(self, name: str) -> Value:
        self.take("(")
        args = [self.or_()]
        while self.peek() == ",":
            self.take()
            args.append(self.or_())
        self.take(")")
        if name in ("COALESCE", "IFNULL", "NVL"):
            return next((a for a in args if a is not None), None)
        if name == "NULLIF":
            return None if args[0] is not None and args[0] == args[1] else args[0]
        if name == "TRY_DIVIDE":
            return _arith("/", args[0], args[1])
        value = args[0]
        if value is None:
            return None
        if not isinstance(value, (int, float)):
            raise ValueError(f"{name} of a value that is not a number")
        if name == "ABS":
            return abs(value)
        digits = (
            int(args[1]) if len(args) > 1 and isinstance(args[1], (int, float)) else 0
        )
        return round(value, digits)


def constant_value(text: str) -> Value:
    """The value of ``text``, an expression of constants. Raises ``ValueError`` on anything else."""
    return _Parser(text).done()
