"""A measure that switches on the query's filters (``ISFILTERED``, ``HASONEVALUE``, ``ISINSCOPE``).

A metric view cannot ask whether the query filters or groups by a column, so Power BI's test has
no SQL form. Under ``selection_measures: parameter`` (``selection_measures.py``) two shapes are
translated, both marked with a ``stated_difference`` that says under which query the value is
Power BI's:

* ``SWITCH(TRUE(), <test>, A, <test>, B, ..., C)`` and ``IF(<test>, A, C)``, where each test is one
  ``ISFILTERED`` / ``HASONEVALUE`` / ``ISINSCOPE`` of a column or a table, or ``NOT`` of one. When
  every branch translates, each test becomes an ``int`` parameter of the view, default ``0`` (the
  test is false: nothing filtered, the grand total), and the measure is
  ``CASE WHEN <param> = 1 THEN A ... ELSE C END``. A caller who groups by the column passes ``1``.
* when a branch does not translate, the measure is the branch Power BI takes when every test is
  false (the grand total), with the other branches named in the stated difference. A measure
  whose grand-total branch is BLANK stays a gap (a measure that is always NULL says nothing).

What a test is at its default is never read from data. In particular ``HASONEVALUE`` is not
``COUNT(DISTINCT col) = 1``: on a column that is NULL on every row that is true at the grand total,
where Power BI's test is false, which is the wrong branch at the total.

Anything else that reads these functions (a test inside an expression, a test combined with
``&&`` / ``||``, a test of something other than a column or table) is refused with the reason.
"""

from __future__ import annotations

import re
from collections.abc import Callable
from dataclasses import dataclass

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
class GroupingShape:
    """``options``: (test, DAX branch) in order; ``otherwise``: the last branch (None: BLANK)."""

    options: tuple[tuple[GroupingTest, str], ...]
    otherwise: str | None

    def default_branch(self) -> tuple[int | None, str | None]:
        """The branch Power BI takes when every test function is false: (index, DAX). The index
        is that of the option (None: the ``otherwise`` branch); the DAX None means BLANK.
        """
        for index, (test, branch) in enumerate(self.options):
            if test.negated:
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
        raise DispatchDecline(
            "a condition is not one ISFILTERED/HASONEVALUE/ISINSCOPE test of a column or table: "
            f"{condition.strip()[:80]}"
        )
    return GroupingTest(
        function=match.group(1).upper(),
        table=match.group(2) or match.group(3),
        column=match.group(4),
        negated=negated,
    )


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
            (parse_test(pairs[i]), pairs[i + 1]) for i in range(0, len(pairs), 2)
        )
        return GroupingShape(options, otherwise)
    args = _whole_call(body, "IF")
    if args is not None:
        if len(args) not in (2, 3):
            raise DispatchDecline(
                "IF on the query's filters without a true and a false branch"
            )
        return GroupingShape(
            ((parse_test(args[0]), args[1]),), args[2] if len(args) == 3 else None
        )
    raise DispatchDecline(
        "reads ISFILTERED/HASONEVALUE/ISINSCOPE inside an expression; only a SWITCH(TRUE(), ...) "
        "or IF whose conditions are these tests is translated"
    )


def _short(dax: str) -> str:
    text = " ".join(dax.split())
    return text if len(text) <= 60 else text[:57] + "..."


def _at_default(shape: GroupingShape) -> str:
    return " and ".join(dict.fromkeys(test.false_text() for test, _ in shape.options))


def parameter_difference(shape: GroupingShape, names: dict[GroupingTest, str]) -> str:
    """Stated difference of the parameter route (every branch translated)."""
    passes = "; ".join(
        dict.fromkeys(
            f"where {test.true_text()}, pass {names[test]} => 1"
            for test, _ in shape.options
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
        f"{_short(branch)} (taken where {test.true_text()})"
        for i, (test, branch) in enumerate(shape.options)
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
    """``CASE WHEN <param> = 1 THEN ... ELSE ... END``. Raises ``DispatchDecline``."""
    pieces = ["CASE"]
    for test, branch in shape.options:
        flag = 0 if test.negated else 1
        pieces.append(f"WHEN {names[test]} = {flag} THEN {branch_sql(branch)}")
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
        names = {test: register(test) for test, _ in shape.options}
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
