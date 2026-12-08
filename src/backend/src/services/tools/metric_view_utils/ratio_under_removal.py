"""A ratio under a removed context: ``CALCULATE([R], ALL(Dim[col]))`` where ``R`` is arithmetic over
aggregates and view measures (``DIVIDE([A], [B])``, ``ROUND(...)``, ``a / b``).

DAX evaluates the whole ratio in the modified filter context, so its value is the same arithmetic
over each leaf taken in that context. A window applies to one aggregate, so every leaf gets a
``range: all`` helper over the removed dimensions (``<leaf>_all``, the convention of
``share_of_total.py``), and the measure is the same arithmetic over the helpers:

    DIVIDE([Returns], [Amount])  ->  MEASURE(returns_all) / NULLIF(MEASURE(sum_amount_all), 0)

Accepted: ``+ - *``, ``/``, ``DIVIDE`` (two or three arguments), ``ROUND`` with a literal digit count,
parentheses, numeric literals, ``SUM`` / ``MIN`` / ``MAX`` of a column of the view's fact or of a
joined table, and view measures ``[Name]`` that are one aggregate or are themselves such arithmetic
(expanded from their DAX). Anything else, a leaf the view cannot window, a removal the view cannot
place (``context_removal.dimensions_for``), or a name taken by a different helper keeps the decision
the rules already made. Pure functions over the DAX text and the view spec: no I/O.
"""

from __future__ import annotations

import math
import re
from collections.abc import Mapping
from dataclasses import dataclass, field

from . import context_removal as cr
from .data_classes import MetricViewSpec, TranslationResult
from .dax_condition_sql import split_top_level_args
from .replacing_filters import table_alias
from .utils import to_snake_case

_MAX_DEPTH = 4
_HEAD = re.compile(r"^\s*CALCULATE\s*\(", re.IGNORECASE)
_TOKEN = re.compile(
    r"\s*(?:(?P<num>\d+(?:\.\d+)?)"
    r"|(?P<col>(?:'[^']+'|[A-Za-z_]\w*)\s*\[\s*[^\]]+?\s*\])"
    r"|(?P<ref>\[\s*[^\]]+?\s*\])"
    r"|(?P<func>[A-Za-z_]\w*)(?=\s*\()"
    r"|(?P<op>[-+*/(),]))"
)
_COLUMN = re.compile(r"^\s*(?:'([^']+)'|([A-Za-z_]\w*))\s*\[\s*([^\]]+?)\s*\]\s*$")


class _Unsupported(Exception):
    """The expression is not one this module can place: the rules keep their decision."""


@dataclass(frozen=True)
class _Num:
    text: str


@dataclass(frozen=True)
class _Ref:
    name: str


@dataclass(frozen=True)
class _Col:
    table: str
    column: str


@dataclass(frozen=True)
class _Agg:
    func: str
    col: _Col


@dataclass(frozen=True)
class _Op:
    op: str
    left: "_Node"
    right: "_Node"


@dataclass(frozen=True)
class _Div:
    num: "_Node"
    den: "_Node"
    alt: "_Node | None"


@dataclass(frozen=True)
class _Round:
    value: "_Node"
    digits: _Num


_Node = _Num | _Ref | _Agg | _Op | _Div | _Round


def _tokenize(text: str) -> list[tuple[str, str]]:
    tokens: list[tuple[str, str]] = []
    pos = 0
    text = text.strip()
    while pos < len(text):
        match = _TOKEN.match(text, pos)
        if match is None or match.end() == pos:
            raise _Unsupported(f"unsupported token in {text!r}")
        kind = match.lastgroup or ""
        tokens.append((kind, match.group(kind)))
        pos = match.end()
    return tokens


class _Parser:
    """Recursive descent over the tokens of one arithmetic expression."""

    def __init__(self, text: str) -> None:
        self._tokens = _tokenize(text)
        self._pos = 0

    def parse(self) -> _Node:
        node = self._expr()
        if self._pos != len(self._tokens):
            raise _Unsupported("trailing tokens")
        return node

    def _peek(self) -> tuple[str, str] | None:
        return self._tokens[self._pos] if self._pos < len(self._tokens) else None

    def _is_op(self, *ops: str) -> bool:
        tok = self._peek()
        return tok is not None and tok[0] == "op" and tok[1] in ops

    def _take(self, kind: str, value: str | None = None) -> str:
        tok = self._peek()
        if tok is None or tok[0] != kind or (value is not None and tok[1] != value):
            raise _Unsupported(f"expected {value or kind}")
        self._pos += 1
        return tok[1]

    def _expr(self) -> _Node:
        node = self._term()
        while self._is_op("+", "-"):
            op = self._take("op")
            node = _Op(op, node, self._term())
        return node

    def _term(self) -> _Node:
        node = self._factor()
        while self._is_op("*", "/"):
            if self._take("op") == "*":
                node = _Op("*", node, self._factor())
            else:
                node = _Div(node, self._factor(), None)
        return node

    def _factor(self) -> _Node:
        tok = self._peek()
        if tok is None:
            raise _Unsupported("unexpected end")
        kind, value = tok
        if kind == "num":
            self._pos += 1
            return _Num(value)
        if kind == "ref":
            self._pos += 1
            return _Ref(value[1:-1].strip())
        if kind == "op" and value == "(":
            self._pos += 1
            node = self._expr()
            self._take("op", ")")
            return node
        if kind == "func":
            return self._call()
        raise _Unsupported(f"unexpected {value!r}")

    def _call(self) -> _Node:
        name = self._take("func").upper()
        self._take("op", "(")
        if name == "DIVIDE":
            num = self._expr()
            self._take("op", ",")
            den = self._expr()
            alt = None
            if self._is_op(","):
                self._take("op", ",")
                alt = self._expr()
            self._take("op", ")")
            return _Div(num, den, alt)
        if name == "ROUND":
            value = self._expr()
            self._take("op", ",")
            digits = _Num(self._take("num"))
            self._take("op", ")")
            return _Round(value, digits)
        if name in ("SUM", "MIN", "MAX"):
            column = _COLUMN.match(self._take("col"))
            if column is None:
                raise _Unsupported("column argument")
            self._take("op", ")")
            col = _Col(column.group(1) or column.group(2), column.group(3))
            return _Agg(name, col)
        raise _Unsupported(f"function {name}")


def parse_arithmetic(text: str) -> _Node:
    """The arithmetic tree of one DAX expression (raises ``_Unsupported`` outside the grammar)."""
    return _Parser(text).parse()


def _evaluate(node: _Node) -> float | None:
    """The value of a constant tree (None: BLANK, as DAX's DIVIDE of a zero denominator gives).
    A reference or an aggregate is not constant: ``_Unsupported``."""
    if isinstance(node, _Num):
        return float(node.text)
    if isinstance(node, _Ref | _Agg):
        raise _Unsupported("not a constant")
    if isinstance(node, _Op):
        left, right = _evaluate(node.left), _evaluate(node.right)
        if left is None or right is None:
            return None
        return (
            left + right
            if node.op == "+"
            else left - right
            if node.op == "-"
            else left * right
        )
    if isinstance(node, _Round):
        value = _evaluate(node.value)
        if value is None:
            return None
        scale = 10 ** int(float(node.digits.text))
        rounded = math.floor(abs(value) * scale + 0.5) / scale
        return math.copysign(rounded, value)
    numerator, denominator = _evaluate(node.num), _evaluate(node.den)
    if denominator is None or denominator == 0:
        return _evaluate(node.alt) if node.alt is not None else None
    return None if numerator is None else numerator / denominator


def constant_value(text: str | None) -> float | None:
    """The value of a DAX expression of numeric literals and arithmetic; None when it reads anything
    or is BLANK."""
    try:
        return _evaluate(parse_arithmetic(text or ""))
    except _Unsupported:
        return None


def _close_index(text: str, open_at: int) -> int | None:
    depth = 0
    quote: str | None = None
    for index in range(open_at, len(text)):
        char = text[index]
        if quote is not None:
            if char == quote:
                quote = None
            continue
        if char in "'\"":
            quote = char
        elif char == "(":
            depth += 1
        elif char == ")":
            depth -= 1
            if depth == 0:
                return index
    return None


def ratio_parts(dax: str | None) -> tuple[str, list[dict]] | None:
    """``(the arithmetic, removed targets)`` when the whole DAX is ``CALCULATE(<arithmetic>, <removals>)``
    with no row filter left; None for any other DAX."""
    text = (dax or "").strip()
    head = _HEAD.match(text)
    if head is None:
        return None
    close = _close_index(text, head.end() - 1)
    if close is None or close != len(text) - 1:
        return None
    args = split_top_level_args(text[head.end() : close])
    if len(args) < 2:
        return None
    split = cr.split_removals(", ".join(args[1:]))
    if split is None:
        return None
    kept, removed = split
    if kept or not removed:
        return None
    return args[0], removed


def _windows_of(spec: MetricViewSpec, removed: list[dict]) -> list[dict] | None:
    """The ``range: all`` windows of the removed targets; None when one is not placed."""
    windows: list[dict] = []
    for target in removed:
        found = cr.dimensions_for(spec, target)
        if isinstance(found, str) or not found:
            return None
        for name in found:
            if name not in [w["order"] for w in windows]:
                windows.append({"order": name, "range": "all"})
    return windows


def _view_measure(spec: MetricViewSpec, name: str) -> TranslationResult | None:
    snake = to_snake_case(name)
    for measure in spec.measures:
        if (
            measure.measure_name == snake
            or (measure.original_name or "").strip().lower() == name.strip().lower()
        ):
            return measure
    return None


@dataclass
class _Build:
    """One ratio being built: the view, its windows, and the helpers it adds (committed at the end)."""

    spec: MetricViewSpec
    windows: list[dict]
    origin: str
    helpers: dict[str, TranslationResult] = field(default_factory=dict)

    def existing(self, name: str) -> TranslationResult | None:
        if name in self.helpers:
            return self.helpers[name]
        return next(
            (
                m
                for m in [*self.spec.measures, *self.spec.untranslatable]
                if m.measure_name == name
            ),
            None,
        )

    def leaf(self, name: str, sql: str) -> str:
        """``MEASURE(name)`` for a helper that holds ``sql`` with the windows; a name taken by a
        different helper is not reused (raises)."""
        found = self.existing(name)
        if found is not None:
            if found.sql_expr != sql or found.window_spec != self.windows:
                raise _Unsupported(f"helper name {name} is taken")
            return f"MEASURE({name})"
        self.helpers[name] = TranslationResult(
            measure_name=name,
            original_name=f"{self.origin} (all)",
            sql_expr=sql,
            is_translatable=True,
            skip_reason="",
            dax_expression=f"CALCULATE([{self.origin}], <removal>)",
            confidence="high",
            category="removal_helper",
            window_spec=[dict(w) for w in self.windows],
            helper_of=self.origin,
        )
        return f"MEASURE({name})"


def _render_ref(build: _Build, name: str, depth: int) -> str:
    measure = _view_measure(build.spec, name)
    if measure is None or not measure.is_translatable:
        raise _Unsupported(f"[{name}] is not translated in this view")
    if measure.window_spec or measure.removed_context or measure.helper_of:
        raise _Unsupported(f"[{name}] carries a window already")
    if cr.single_aggregate(measure.sql_expr):
        return build.leaf(f"{measure.measure_name}_all", str(measure.sql_expr))
    if depth >= _MAX_DEPTH or not measure.dax_expression:
        raise _Unsupported(f"[{name}] is not one aggregate")
    inner = parse_arithmetic(measure.dax_expression)
    return f"({_render(build, inner, depth + 1)})"


def _render_agg(build: _Build, node: _Agg) -> str:
    alias = table_alias(build.spec, node.col.table)
    if not alias:
        raise _Unsupported(f"the view does not have {node.col.table}")
    snake = to_snake_case(node.col.column)
    name = f"{snake}_all" if node.func == "SUM" else f"{node.func.lower()}_{snake}_all"
    return build.leaf(name, f"{node.func}({alias}.{node.col.column})")


def _render(build: _Build, node: _Node, depth: int = 0) -> str:
    if isinstance(node, _Num):
        return node.text
    if isinstance(node, _Ref):
        return _render_ref(build, node.name, depth)
    if isinstance(node, _Agg):
        return _render_agg(build, node)
    if isinstance(node, _Op):
        return f"({_render(build, node.left, depth)} {node.op} {_render(build, node.right, depth)})"
    if isinstance(node, _Round):
        return f"ROUND({_render(build, node.value, depth)}, {node.digits.text})"
    num = _render(build, node.num, depth)
    den = _render(build, node.den, depth)
    if isinstance(node.den, _Num) and float(node.den.text) != 0:
        return f"({num} / {den})"
    if node.alt is None:
        return f"({num} / NULLIF({den}, 0))"
    alt = _render(build, node.alt, depth)
    return f"(CASE WHEN NULLIF({den}, 0) IS NULL THEN {alt} ELSE {num} / NULLIF({den}, 0) END)"


def _is_one_aggregate(spec: MetricViewSpec, tree: _Node) -> bool:
    if isinstance(tree, _Agg):
        return True
    if isinstance(tree, _Ref):
        measure = _view_measure(spec, tree.name)
        return measure is not None and cr.single_aggregate(measure.sql_expr)
    return False


def _build(
    spec: MetricViewSpec, measure: TranslationResult
) -> tuple[str, _Build] | None:
    parts = ratio_parts(measure.dax_expression)
    if parts is None:
        return None
    windows = _windows_of(spec, parts[1])
    if not windows:
        return None
    try:
        tree = parse_arithmetic(parts[0])
    except _Unsupported:
        return None
    if _is_one_aggregate(spec, tree):
        # One aggregate, or one measure that is one, under a removal is context_removal's window.
        return None
    build = _Build(spec=spec, windows=windows, origin=measure.original_name)
    try:
        sql = _render(build, tree)
    except _Unsupported:
        return None
    return sql, build


def _add_one(spec: MetricViewSpec) -> bool:
    changed = False
    for measure in list(spec.untranslatable):
        built = _build(spec, measure)
        if built is None:
            continue
        sql, build = built
        spec.untranslatable.remove(measure)
        measure.sql_expr = sql
        measure.is_translatable = True
        measure.skip_reason = ""
        measure.window_spec = None
        measure.removed_context = []
        measure.category = "removed_ratio"
        spec.measures.append(measure)
        spec.measures.extend(build.helpers.values())
        changed = True
    return changed


def add_ratio_helpers(specs: Mapping[str, MetricViewSpec]) -> list[str]:
    """Translate each ratio under a removed context whose leaves and removal the view places, with
    its ``range: all`` helpers. Returns the views that changed (their comments are rebuilt)."""
    return sorted(key for key, spec in specs.items() if _add_one(spec))
