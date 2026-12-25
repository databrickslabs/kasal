"""A measure that switches on the query's filters (``ISFILTERED``, ``HASONEVALUE``, ``ISINSCOPE``).

A metric view cannot ask whether the query filters or groups by a column, so Power BI's test has
no SQL form. Under ``selection_measures: parameter`` (``selection_measures.py``) two shapes are
translated, both marked with a ``stated_difference`` that says under which query the value is
Power BI's:

* ``SWITCH(TRUE(), <cond>, A, <cond>, B, ..., C)`` and ``IF(<cond>, A, C)``, where each condition
  is one ``ISFILTERED`` / ``HASONEVALUE`` / ``ISINSCOPE`` of a column or a table, or ``NOT`` of one,
  or a ``&&`` / ``||`` combination of these with parentheses. When every branch translates, each
  test becomes an ``int`` parameter of the view, default ``0`` (the test is false: nothing filtered,
  the grand total), and the measure is ``CASE WHEN <condition over the parameters> THEN A ... ELSE C
  END``. A caller who groups by the column passes ``1``.
* when a branch does not translate, the measure is the branch Power BI takes when every test is
  false (the grand total), with the other branches named in the stated difference. A measure
  whose grand-total branch is BLANK stays a gap (a measure that is always NULL says nothing).

What a test is at its default is never read from data. In particular ``HASONEVALUE`` is not
``COUNT(DISTINCT col) = 1``: on a column that is NULL on every row that is true at the grand total,
where Power BI's test is false, which is the wrong branch at the total.

Anything else that reads these functions (a test inside an expression, a ``NOT`` of a compound
condition, a test of something other than a column or table, a condition on a measure's value) is
refused with the reason. A metric view has no query context to introspect, so those stay gaps.
"""

from __future__ import annotations

import re
from collections.abc import Callable
from dataclasses import dataclass, replace
from typing import Union

from .slicer_parameter_dax import (
    DispatchDecline,
    _strip_parens,
    _whole_call,
    expanded_body,
)
from .utils import to_snake_case

PREFIX = "selection: "

_TEST = re.compile(
    r"(ISFILTERED|HASONEVALUE|ISINSCOPE)\s*\(\s*(?:'([^']+)'|([A-Za-z_]\w*))"
    r"\s*(?:\[\s*([^\]]+?)\s*\])?\s*\)",
    re.IGNORECASE,
)
_NOT = re.compile(r"NOT\b\s*(.+)$", re.IGNORECASE | re.DOTALL)
_ATOM_HEAD = re.compile(r"(ISFILTERED|HASONEVALUE|ISINSCOPE)\s*\(", re.IGNORECASE)
_NOT_WORD = re.compile(r"NOT\b", re.IGNORECASE)
_NOT_READ = (
    "a condition is not one ISFILTERED/HASONEVALUE/ISINSCOPE test of a column or table"
)

# What each test is, where it is false and where it is true (Power BI's definitions).
_FALSE_TEXT = {
    "ISFILTERED": "{t} is neither filtered nor grouped (the grand total, with no filter on {t})",
    "ISINSCOPE": "the query does not group by {t} (the grand total, or a level above {t})",
    "HASONEVALUE": (
        "more than one value of {t} is in the cell's filters (the grand total, where {t} "
        "has more than one value)"
    ),
}
_TRUE_TEXT = {
    "ISFILTERED": "{t} is filtered or grouped",
    "ISINSCOPE": "the query groups by {t}",
    "HASONEVALUE": "exactly one value of {t} is in the cell's filters (grouped by {t}, or one value selected)",
}


@dataclass(frozen=True)
class GroupingTest:
    """One ``FN(table[column])`` (or ``FN(table)``) condition, possibly under ``NOT``."""

    function: str  # upper case
    table: str
    column: str | None
    negated: bool = False

    @property
    def target(self) -> str:
        return f"{self.table}[{self.column}]" if self.column else self.table

    @property
    def call(self) -> str:
        text = f"{self.function}({self.target})"
        return f"NOT {text}" if self.negated else text

    def base_name(self) -> str:
        words = to_snake_case(f"{self.table}_{self.column or ''}")
        name = re.sub(r"[^a-z0-9_]", "_", f"{self.function.lower()}_{words}")
        return re.sub(r"_+", "_", name).strip("_")

    def true_text(self) -> str:
        """Where the function (not the condition: ``NOT`` aside) is true in Power BI."""
        return _TRUE_TEXT[self.function].format(t=self.target)

    def false_text(self) -> str:
        """Where the function is false in Power BI: the state the parameter's default stands for."""
        return _FALSE_TEXT[self.function].format(t=self.target)


@dataclass(frozen=True)
class Leaf:
    """One test as a condition."""

    test: GroupingTest


@dataclass(frozen=True)
class Junction:
    """``&&`` (``AND``) or ``||`` (``OR``) of two or more conditions."""

    op: str  # "AND" | "OR"
    items: tuple[Node, ...]


Node = Union[Leaf, Junction]


def leaves(node: Node) -> list[GroupingTest]:
    """The tests of a condition, in order of appearance, each once."""
    if isinstance(node, Leaf):
        return [node.test]
    found: list[GroupingTest] = []
    for item in node.items:
        found.extend(leaves(item))
    return list(dict.fromkeys(found))


def at_default(node: Node) -> bool:
    """Whether the condition holds when every test function is false (the grand total): a plain
    test is false there, a ``NOT`` of one is true."""
    if isinstance(node, Leaf):
        return node.test.negated
    values = [at_default(item) for item in node.items]
    return all(values) if node.op == "AND" else any(values)


def condition_sql(node: Node, names: dict[GroupingTest, str]) -> str:
    """The condition over the parameters: ``<param> = 1`` for a test, ``= 0`` for a ``NOT`` of one."""
    if isinstance(node, Leaf):
        flag = 0 if node.test.negated else 1
        return f"{names[node.test]} = {flag}"
    return (
        "("
        + f" {node.op} ".join(condition_sql(item, names) for item in node.items)
        + ")"
    )


def describe(node: Node) -> str:
    """The condition in Power BI's terms (where it holds)."""
    if isinstance(node, Leaf):
        return node.test.false_text() if node.test.negated else node.test.true_text()
    word = " and " if node.op == "AND" else " or "
    parts = [
        f"({describe(item)})" if isinstance(item, Junction) else describe(item)
        for item in node.items
    ]
    return word.join(parts)


@dataclass(frozen=True)
class GroupingShape:
    """``options``: (condition, DAX branch) in order; ``otherwise``: the last branch (None: BLANK)."""

    options: tuple[tuple[Node, str], ...]
    otherwise: str | None

    def tests(self) -> list[GroupingTest]:
        """Every test the shape reads, in order, each once."""
        found: list[GroupingTest] = []
        for cond, _ in self.options:
            found.extend(leaves(cond))
        return list(dict.fromkeys(found))

    def default_branch(self) -> tuple[int | None, str | None]:
        """The branch Power BI takes when every test function is false: (index, DAX). The index
        is that of the option (None: the ``otherwise`` branch); the DAX None means BLANK.
        """
        for index, (cond, branch) in enumerate(self.options):
            if at_default(cond):
                return index, branch
        return None, self.otherwise


def parse_test(condition: str) -> GroupingTest:
    """One test, or ``DispatchDecline``."""
    text = _strip_parens(condition)
    negated = False
    head = _NOT.match(text)
    if head is not None:
        negated = True
        text = _strip_parens(head.group(1))
    match = _TEST.fullmatch(text.strip())
    if match is None:
        raise DispatchDecline(f"{_NOT_READ}: {condition.strip()[:80]}")
    return GroupingTest(
        function=match.group(1).upper(),
        table=match.group(2) or match.group(3),
        column=match.group(4),
        negated=negated,
    )


def _close_index(text: str, open_index: int) -> int | None:
    """Index of the parenthesis that closes the one at ``open_index``; None when unbalanced.
    Text inside single quotes (a quoted table name) is skipped."""
    depth = 0
    quoted = False
    for i in range(open_index, len(text)):
        ch = text[i]
        if ch == "'":
            quoted = not quoted
        elif not quoted and ch == "(":
            depth += 1
        elif not quoted and ch == ")":
            depth -= 1
            if depth == 0:
                return i
    return None


def _refuse(text: str) -> DispatchDecline:
    return DispatchDecline(
        f"{_NOT_READ}: {' '.join(text.split())[:80]}; a metric view has no query context to "
        "read the query's filters"
    )


def _tokens(text: str) -> list[tuple[str, str]]:
    """The tokens of a condition: AND, OR, NOT, ( ), and ATOM (one test's text)."""
    out: list[tuple[str, str]] = []
    i = 0
    while i < len(text):
        ch = text[i]
        if ch.isspace():
            i += 1
        elif text.startswith("&&", i):
            out.append(("AND", ""))
            i += 2
        elif text.startswith("||", i):
            out.append(("OR", ""))
            i += 2
        elif ch in "()":
            out.append((ch, ""))
            i += 1
        elif (word := _NOT_WORD.match(text, i)) is not None:
            out.append(("NOT", ""))
            i = word.end()
        elif (head := _ATOM_HEAD.match(text, i)) is not None:
            close = _close_index(text, head.end() - 1)
            if close is None:
                raise _refuse(text)
            out.append(("ATOM", text[i : close + 1]))
            i = close + 1
        else:
            raise _refuse(text)
    return out


class _ConditionParser:
    """``expr := term ('||' term)*``, ``term := factor ('&&' factor)*``,
    ``factor := 'NOT' factor | '(' expr ')' | test``. ``NOT`` reads one test, or a parenthesised
    single test; a ``NOT`` of a compound condition is refused."""

    def __init__(self, tokens: list[tuple[str, str]], text: str) -> None:
        self.tokens = tokens
        self.pos = 0
        self.text = text

    def _peek(self) -> str | None:
        return self.tokens[self.pos][0] if self.pos < len(self.tokens) else None

    def _take(self) -> tuple[str, str]:
        if self.pos >= len(self.tokens):
            raise _refuse(self.text)
        token = self.tokens[self.pos]
        self.pos += 1
        return token

    def expr(self) -> Node:
        return self._chain("OR", self.term)

    def term(self) -> Node:
        return self._chain("AND", self.factor)

    def _chain(self, op: str, operand: Callable[[], Node]) -> Node:
        items = [operand()]
        while self._peek() == op:
            self.pos += 1
            items.append(operand())
        return items[0] if len(items) == 1 else Junction(op, tuple(items))

    def factor(self) -> Node:
        kind, value = self._take()
        if kind == "NOT":
            inner = self.factor()
            if isinstance(inner, Leaf) and not inner.test.negated:
                return Leaf(replace(inner.test, negated=True))
            raise DispatchDecline(
                f"{_NOT_READ}: a NOT of a compound condition or of a negated test is not read: "
                f"{' '.join(self.text.split())[:80]}"
            )
        if kind == "(":
            node = self.expr()
            if self._take()[0] != ")":
                raise _refuse(self.text)
            return node
        if kind == "ATOM":
            return Leaf(parse_test(value))
        raise _refuse(self.text)


def parse_condition(condition: str) -> Node:
    """A condition of the query's filters: one test, ``NOT`` of one, or ``&&`` / ``||`` of these
    with parentheses. Raises ``DispatchDecline``."""
    parser = _ConditionParser(_tokens(condition), condition)
    node = parser.expr()
    if parser.pos != len(parser.tokens):
        raise _refuse(condition)
    return node


def parse_grouping(dax: str) -> GroupingShape:
    """Read a measure as a choice on grouping tests. Raises ``DispatchDecline``."""
    body = expanded_body(dax)
    args = _whole_call(body, "SWITCH")
    if args is not None:
        if len(args) < 3 or _strip_parens(args[0]).upper().replace(" ", "") != "TRUE()":
            raise DispatchDecline(
                "a SWITCH on the query's filters that is not SWITCH(TRUE(), ...)"
            )
        rest = args[1:]
        otherwise = rest[-1] if len(rest) % 2 == 1 else None
        pairs = rest[:-1] if otherwise is not None else rest
        options = tuple(
            (parse_condition(pairs[i]), pairs[i + 1]) for i in range(0, len(pairs), 2)
        )
        return GroupingShape(options, otherwise)
    args = _whole_call(body, "IF")
    if args is not None:
        if len(args) not in (2, 3):
            raise DispatchDecline(
                "IF on the query's filters without a true and a false branch"
            )
        return GroupingShape(
            ((parse_condition(args[0]), args[1]),), args[2] if len(args) == 3 else None
        )
    raise DispatchDecline(
        "reads ISFILTERED/HASONEVALUE/ISINSCOPE inside an expression: a metric view has no query "
        "context to test the query's filters, so only a SWITCH(TRUE(), ...) or IF whose "
        "conditions are these tests (with && / || / NOT) is translated"
    )


def _short(dax: str) -> str:
    text = " ".join(dax.split())
    return text if len(text) <= 60 else text[:57] + "..."


def _at_default(shape: GroupingShape) -> str:
    return " and ".join(dict.fromkeys(test.false_text() for test in shape.tests()))


def parameter_difference(shape: GroupingShape, names: dict[GroupingTest, str]) -> str:
    """Stated difference of the parameter route (every branch translated)."""
    passes = "; ".join(
        dict.fromkeys(
            f"where {test.true_text()}, pass {names[test]} => 1"
            for test in shape.tests()
        )
    )
    return (
        f"{PREFIX}a metric view cannot test the query's filters; with every parameter at its "
        f"default 0 this equals Power BI where {_at_default(shape)}. Elsewhere Power BI takes "
        f"another branch: {passes}"
    )


def grand_total_difference(shape: GroupingShape, refused: str) -> str:
    """Stated difference of the grand-total route (a branch did not translate)."""
    index, _ = shape.default_branch()
    others = [
        f"{_short(branch)} (taken where {describe(cond)})"
        for i, (cond, branch) in enumerate(shape.options)
        if i != index
    ]
    if index is not None and shape.otherwise is not None:
        others.append(f"{_short(shape.otherwise)} (the last branch)")
    return (
        f"{PREFIX}the branch Power BI takes at the grand total; equals Power BI where "
        f"{_at_default(shape)}. Elsewhere Power BI returns another branch, not translated "
        f"here: {'; '.join(others)} ({refused[:120]})"
    )


def parameter_sql(
    shape: GroupingShape,
    names: dict[GroupingTest, str],
    branch_sql: Callable[[str], str],
) -> str:
    """``CASE WHEN <condition over the parameters> THEN ... ELSE ... END``. Raises ``DispatchDecline``."""
    pieces = ["CASE"]
    for cond, branch in shape.options:
        pieces.append(f"WHEN {condition_sql(cond, names)} THEN {branch_sql(branch)}")
    if shape.otherwise is not None:
        pieces.append(f"ELSE {branch_sql(shape.otherwise)}")
    pieces.append("END")
    return " ".join(pieces)


@dataclass(frozen=True)
class Settled:
    """The outcome of one grouping measure: ``sql`` None means a gap with ``text`` its reason;
    else ``text`` is the stated difference and ``parameters`` the names the SQL reads.
    """

    sql: str | None
    text: str
    parameters: tuple[str, ...] = ()
    route: str = ""  # "parameter" | "grand_total"


def settle(
    shape: GroupingShape,
    register: Callable[[GroupingTest], str],
    branch_sql: Callable[[str], str],
) -> Settled:
    """The parameter route when every branch translates, else the grand-total branch, else a gap.
    ``register`` names a test's parameter; ``branch_sql`` raises ``DispatchDecline``."""
    try:
        names = {test: register(test) for test in shape.tests()}
        sql = parameter_sql(shape, names, branch_sql)
        return Settled(
            sql,
            parameter_difference(shape, names),
            tuple(dict.fromkeys(names.values())),
            "parameter",
        )
    except DispatchDecline as exc:
        refused = str(exc)
    try:
        sql = grand_total_sql(shape, branch_sql)
    except DispatchDecline as exc:
        return Settled(None, f"{refused}; {exc}" if str(exc) != refused else refused)
    return Settled(sql, grand_total_difference(shape, refused), (), "grand_total")


def grand_total_sql(shape: GroupingShape, branch_sql: Callable[[str], str]) -> str:
    """The SQL of the branch Power BI takes when every test is false. Raises ``DispatchDecline``."""
    _, branch = shape.default_branch()
    if branch is None:
        raise DispatchDecline(
            "at the grand total the measure is BLANK, and the other branches are not translated"
        )
    return branch_sql(branch)
