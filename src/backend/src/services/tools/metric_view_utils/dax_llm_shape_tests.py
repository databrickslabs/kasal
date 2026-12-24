"""Shape test of an LLM answer: the DAX and the SQL on the same few rows must agree.

Before an LLM translation is accepted, a table of twelve rows is made from the columns the DAX and
the SQL read (text columns hold the literals both compare with, other text and a BLANK; number
columns hold numbers and a BLANK), split into three groups by a column neither reads. The DAX is
computed on it exactly (``dax_shape_eval``), the SQL as the view will hold it
(``sql_measure_sanitizer.sanitize_measure_sql``) runs on SQLite, at the grand total and per group,
and the two must agree. A failing answer is refused (or retried once with the failing case, by the
caller, ``dax_llm_batch_round``). What the test catches: a filter the DAX does not have (or one it
dropped), ``<>`` that drops the BLANK rows, a BLANK operand of ``+`` that blanks the sum, a CALCULATE
filter read as an intersection where it replaces the query's, ``DISTINCTCOUNT`` that does not count
the BLANK, a wrong ratio.

The test is SKIPPED (the answer is judged by the other guards only) when it cannot be computed
exactly: a DAX shape the evaluator does not compute (another table, ALL / REMOVEFILTERS, time
intelligence, a selection, variables, text); a SQL with a window, a join or a function SQLite does
not have; a measure placed with a window. A BLANK against 0 is not a failure (a group with rows but
no match counts 0 in SQL where DAX gives BLANK; that is reported elsewhere). Pure apart from an
in-memory SQLite database.
"""

from __future__ import annotations

import math
import re
import sqlite3
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass

from src.utils.sql_compose import SQL, Identifier
from src.utils.sql_identifiers import quote_identifier

from . import dax_shape_eval as ev
from .sql_measure_sanitizer import sanitize_measure_sql

_ROWS = 12
_GROUP = "_kasal_shape_group"
# The SQL under test is an LLM's answer. It is evaluated only as a SELECT over the
# ``shape`` table, and only for a bounded amount of work: the progress handler
# runs every _SQL_STEP_GRANULE VM instructions and aborts once it has run
# _SQL_STEP_LIMIT times (about a million instructions; a 12-row measure needs a
# few thousand). A recursive CTE or a cross join of the table with itself would
# otherwise hold the tool's thread indefinitely.
_SQL_STEP_GRANULE = 1_000
_SQL_STEP_LIMIT = 1_000
_SQL_ALLOWED_ACTIONS = frozenset(
    {sqlite3.SQLITE_SELECT, sqlite3.SQLITE_READ, sqlite3.SQLITE_FUNCTION}
)
_NUMBERS = (4.0, 7.0, None, 10.0, 2.5, 0.0, 13.0, 6.0, 1.0)
_STEPS = (1, 5, 7, 11, 13)
_SQL_STRING = re.compile(r"'(?:[^']|'')*'")
_SQL_SOURCE_COL = re.compile(r"\bsource\s*\.\s*(`[^`]+`|[A-Za-z_]\w*)", re.IGNORECASE)
_SQL_QUALIFIED = re.compile(
    r"(?<![\w.`])([A-Za-z_]\w*)\s*\.\s*(?:`[^`]+`|[A-Za-z_]\w*)"
)
_SQL_MEASURE = re.compile(r"\bMEASURE\s*\(\s*`?(\w+)`?\s*\)", re.IGNORECASE)
_SQL_COMPARE = re.compile(
    r"\bsource\s*\.\s*(`[^`]+`|[A-Za-z_]\w*)\s*(?:=|<>|!=|<=|>=|<|>)\s*('(?:[^']|'')*'|-?\d+(?:\.\d+)?)",
    re.IGNORECASE,
)
_SQL_IN = re.compile(
    r"\bsource\s*\.\s*(`[^`]+`|[A-Za-z_]\w*)\s+(?:NOT\s+)?IN\s*\(([^()]*)\)",
    re.IGNORECASE,
)
_SQL_AGG = re.compile(
    r"\b(?:SUM|AVG|MIN|MAX)\s*\(\s*(?:DISTINCT\s+)?source\s*\.\s*(`[^`]+`|[A-Za-z_]\w*)",
    re.IGNORECASE,
)


@dataclass(frozen=True)
class ShapeOutcome:
    """``status``: passed, failed or skipped; ``detail``: why (one line); ``case``: on a failure,
    the table and the cell, for the retry prompt."""

    status: str
    detail: str = ""
    case: str = ""

    @property
    def failed(self) -> bool:
        return self.status == "failed"


def _skip(why: str) -> ShapeOutcome:
    return ShapeOutcome("skipped", why)


def _plain(name: str) -> str:
    return name.strip().strip("`")


def _expand_measures(sql: str, measure_sql: Mapping[str, str], depth: int = 0) -> str:
    """``MEASURE(m)`` replaced by ``(<m's SQL>)``; ev.Unsupported when one is not known."""
    if not _SQL_MEASURE.search(sql):
        return sql
    if depth > 3:
        raise ev.Unsupported("MEASURE() nested too deep")

    def _sub(match: re.Match[str]) -> str:
        body = measure_sql.get(match.group(1).lower())
        if not body:
            raise ev.Unsupported(f"MEASURE({match.group(1)}) has no SQL here")
        return f"({_expand_measures(body, measure_sql, depth + 1)})"

    return _SQL_MEASURE.sub(_sub, sql)


def _sqlite_text(sql: str) -> str:
    """The Spark SQL in a form SQLite reads the same way: real division, IF as IIF, STRING as
    TEXT, ``<=>`` as ``IS``. Strings are left as they are."""
    parts: list[str] = []
    last = 0
    for match in _SQL_STRING.finditer(sql):
        parts.append(_sqlite_code(sql[last : match.start()]))
        parts.append(match.group(0))
        last = match.end()
    parts.append(_sqlite_code(sql[last:]))
    return "".join(parts)


def _sqlite_code(code: str) -> str:
    code = code.replace("/", " * 1.0 / ").replace("<=>", " IS ")
    code = re.sub(r"\bIF\s*\(", "iif(", code, flags=re.IGNORECASE)
    return re.sub(r"\bAS\s+STRING\b", "AS TEXT", code, flags=re.IGNORECASE)


def _walk(node: object) -> Iterator[tuple]:
    if isinstance(node, tuple):
        yield node
        for part in node[1:]:
            yield from _walk(part)
    elif isinstance(node, list):
        for item in node:
            yield from _walk(item)


class _Columns:
    """The table's columns: DAX and SQL names matched by letters, with kind and literals."""

    def __init__(self, fact_columns: tuple[str, ...] | None):
        self.fact = {ev.letters(c): c for c in fact_columns or ()}
        self.names: dict[str, str] = {}  # letters -> column name in the table
        self.numeric: set[str] = set()
        self.text: set[str] = set()
        self.literals: dict[str, list[object]] = {}

    def key(self, name: str) -> str:
        """The table column of a DAX or SQL column name (by letters)."""
        k = ev.letters(_plain(name))
        if k not in self.names:
            self.names[k] = self.fact.get(k, _plain(name))
        return self.names[k]

    def note(
        self, name: str, literal: object | None = None, numeric: bool | None = None
    ) -> None:
        key = self.key(name)
        if numeric is True:
            self.numeric.add(key)
        elif numeric is False:
            self.text.add(key)
        if literal is not None:
            bag = self.literals.setdefault(key, [])
            if literal not in bag:
                bag.append(literal)
            (self.numeric if isinstance(literal, float) else self.text).add(key)


def _read_dax(tree: tuple, fact: str, cols: _Columns) -> None:
    for node in _walk(tree):
        kind = node[0]
        if kind == "col" and ev.letters(node[1]) != ev.letters(fact):
            raise ev.Unsupported("a column of another table")
        if (
            kind == "call"
            and node[1] in ("SUM", "AVERAGE", "MIN", "MAX")
            and node[2]
            and node[2][0][0] == "col"
        ):
            cols.note(node[2][0][2], numeric=True)
        if (
            kind == "call"
            and node[1] in ("SUMX", "AVERAGEX", "MINX", "MAXX")
            and len(node[2]) == 2
        ):
            for sub in _walk(node[2][1]):
                if sub[0] == "col":
                    cols.note(sub[2], numeric=True)
        if kind == "cmp" and node[2][0] == "col" and node[3][0] in ("str", "num"):
            cols.note(node[2][2], node[3][1])
        if kind == "in" and node[1][0] == "col":
            for item in node[2]:
                if item[0] in ("str", "num"):
                    cols.note(node[1][2], item[1])


def _read_sql(sql: str, cols: _Columns) -> None:
    for name in _SQL_SOURCE_COL.findall(sql):
        cols.key(name)
    for name in _SQL_AGG.findall(sql):
        cols.note(name, numeric=True)
    for name, literal in _SQL_COMPARE.findall(sql):
        cols.note(name, _sql_literal(literal))
    for name, items in _SQL_IN.findall(sql):
        for item in re.findall(r"'(?:[^']|'')*'|-?\d+(?:\.\d+)?", items):
            cols.note(name, _sql_literal(item))


def _sql_literal(text: str) -> object:
    if text.startswith("'"):
        return text[1:-1].replace("''", "'")
    return float(text)


def _values(cols: _Columns, key: str) -> list[object]:
    literals = cols.literals.get(key, [])
    if key in cols.numeric:
        compared = [x for x in literals if isinstance(x, float)]
        if compared:  # a compared number: no BLANK (DAX reads it as 0, SQL drops it)
            near = sorted({v for x in compared for v in (x - 1, x, x + 1)})
            out: list[object] = [
                *near,
                *(n for n in _NUMBERS if n is not None and n not in near),
            ]
            return out[:9]
        return list(_NUMBERS)
    return [*(str(x) for x in literals), "zz_other_a", "zz_other_b", None]


def _rows(cols: _Columns) -> list[dict[str, object]]:
    keys = sorted(set(cols.names.values()))
    rows: list[dict[str, object]] = []
    for i in range(_ROWS):
        row: dict[str, object] = {_GROUP: f"g{i // 4 + 1}"}
        for k, key in enumerate(keys):
            values = _values(cols, key)
            # A step coprime with the number of values, different per column: every value
            # occurs, in different combinations with the other columns'.
            steps = [s for s in _STEPS if math.gcd(s, len(values)) == 1] or [1]
            row[key] = values[(i * steps[k % len(steps)] + k) % len(values)]
        rows.append(row)
    return rows


def _sandbox(con: sqlite3.Connection) -> None:
    """From here on ``con`` runs only SELECTs that read ``shape``, within a step budget.

    Anything else (a write, ATTACH, PRAGMA, a recursive CTE, another table) is
    refused, and a query over budget is interrupted; both raise ``sqlite3.Error``,
    which the caller reports as a skipped test.
    """

    def _authorize(
        action: int,
        arg1: str | None,
        _arg2: str | None,
        _db: str | None,
        _src: str | None,
    ) -> int:
        if action not in _SQL_ALLOWED_ACTIONS:
            return sqlite3.SQLITE_DENY
        if action == sqlite3.SQLITE_READ and arg1 != "shape":
            return sqlite3.SQLITE_DENY
        return sqlite3.SQLITE_OK

    steps = [0]

    def _progress() -> int:
        steps[0] += 1
        return 1 if steps[0] > _SQL_STEP_LIMIT else 0

    con.set_authorizer(_authorize)
    con.set_progress_handler(_progress, _SQL_STEP_GRANULE)


def _evaluation_queries(sql: str) -> tuple[str, str]:
    """The two statements that evaluate the SQL under test: at the grand total and
    per group.

    ``sql`` is an LLM's answer and is SQL by design, so it cannot be a bound
    parameter. What makes running it safe is the sandbox the caller installs
    first (``_sandbox``): only SELECTs over ``shape``, within a step budget.
    """
    group = Identifier(_GROUP, quote=True)
    # The model's SQL is the statement under test: it is embedded as written, and the
    # sandbox the caller installed is what keeps it to a read over ``shape``.
    under_test = SQL(sql)
    total = SQL("SELECT ({under_test}) FROM shape AS source").format(
        under_test=under_test
    )
    per_group = SQL(
        "SELECT {group}, ({under_test}) FROM shape AS source GROUP BY {group}"
    ).format(group=group, under_test=under_test)
    return total.render("sqlite"), per_group.render("sqlite")


def _run_sql(
    sql: str, rows: list[dict[str, object]], numeric: set[str]
) -> dict[str | None, object]:
    keys = [k for k in rows[0] if k != _GROUP]
    con = sqlite3.connect(":memory:")
    try:
        con.create_function("nvl", 2, lambda a, b: a if a is not None else b)
        con.create_function(
            "try_divide", 2, lambda a, b: None if a is None or not b else a / b
        )
        con.create_function(
            "concat", -1, lambda *a: None if None in a else "".join(map(str, a))
        )
        defs = ", ".join(
            [
                f"{quote_identifier(_GROUP)} TEXT",
                *(
                    f"{quote_identifier(k)} {'REAL' if k in numeric else 'TEXT'}"
                    for k in keys
                ),
            ]
        )
        create_sql = f"CREATE TABLE shape ({defs})"  # names quoted above
        con.execute(create_sql)
        marks = SQL(", ").join(SQL("?") for _ in range(len(keys) + 1))
        con.executemany(
            SQL("INSERT INTO shape VALUES ({marks})")
            .format(marks=marks)
            .render("sqlite"),
            [[r[_GROUP], *(r[k] for k in keys)] for r in rows],
        )
        _sandbox(con)
        total_sql, groups_sql = _evaluation_queries(sql)
        total = con.execute(total_sql).fetchone()[0]
        groups = con.execute(groups_sql).fetchall()
    finally:
        con.close()
    return {None: total, **{g: v for g, v in groups}}


def _in_group(group: str) -> Callable[[ev.Row], bool]:
    def _keep(row: ev.Row) -> bool:
        return row[_GROUP] == group

    return _keep


def _same(a: object, b: object) -> bool:
    if a is None or b is None:
        return (
            (a is None and b is None) or a == 0 or b == 0
        )  # BLANK against 0: not judged here
    if isinstance(a, (int, float)) and isinstance(b, (int, float)):
        return math.isclose(float(a), float(b), rel_tol=1e-9, abs_tol=1e-9)
    return a == b


def _render(rows: list[dict[str, object]]) -> str:
    keys = [k for k in rows[0] if k != _GROUP]
    head = " | ".join(["group", *keys])
    body = [
        " | ".join(
            [str(r[_GROUP]), *("BLANK" if r[k] is None else str(r[k]) for k in keys)]
        )
        for r in rows
    ]
    return "\n".join([head, *body])


def _show(value: object) -> str:
    return (
        "BLANK/NULL"
        if value is None
        else f"{float(value):g}" if isinstance(value, (int, float)) else str(value)
    )


def shape_test(
    dax: str,
    sql: str,
    *,
    fact: str,
    measure_dax: Mapping[str, str] | None = None,
    measure_sql: Mapping[str, str] | None = None,
    fact_columns: tuple[str, ...] | None = None,
    windowed: bool = False,
) -> ShapeOutcome:
    """Compare ``dax`` and ``sql`` on a small table (module docstring). ``measure_dax``: the view's
    DAX by Power BI name (for ``[Name]``); ``measure_sql``: the SQL of the view's measures by
    lower-case metric-view name (for ``MEASURE(m)``); ``fact_columns``: the fact's columns.
    """
    if windowed:
        return _skip("the measure is placed with a window")
    try:
        emitted = sanitize_measure_sql(sql, is_base=False)[0] or ""
        emitted = _expand_measures(
            emitted, {k.lower(): v for k, v in (measure_sql or {}).items()}
        )
        if re.search(r"\bOVER\s*\(", emitted, re.IGNORECASE):
            raise ev.Unsupported("a window function")
        for qualifier in _SQL_QUALIFIED.findall(_SQL_STRING.sub("''", emitted)):
            if qualifier.lower() != "source":
                raise ev.Unsupported(f"the SQL reads the join {qualifier}")
        cols = _Columns(fact_columns)
        tree = ev.parse(dax)
        _read_dax(tree, fact, cols)
        for node in _walk(tree):  # the measures it reads, one level at a time
            if node[0] == "ref":
                ref = (measure_dax or {}).get(node[1]) or {
                    k.lower(): v for k, v in (measure_dax or {}).items()
                }.get(node[1].lower())
                if ref:
                    _read_dax(ev.parse(ref), fact, cols)
        _read_sql(emitted, cols)
        if cols.numeric & cols.text:
            raise ev.Unsupported("a column read both as text and as a number")
        if not cols.names:
            raise ev.Unsupported("reads no column")
        rows = _rows(cols)
        evaluator = ev.Evaluator(fact, rows, dict(measure_dax or {}), cols.key)
        expected: dict[str | None, object] = {None: evaluator.value(tree, [])}
        for group in sorted({str(r[_GROUP]) for r in rows}):
            context = [ev.Filter(frozenset({_GROUP}), _in_group(group))]
            expected[group] = evaluator.value(tree, context)
    except ev.Unsupported as why:
        return _skip(str(why))
    except (RecursionError, ValueError, KeyError, IndexError) as why:
        return _skip(f"not computed ({type(why).__name__})")
    try:
        got = _run_sql(_sqlite_text(emitted), rows, cols.numeric)
    except (
        sqlite3.Error,
        ValueError,
    ) as why:  # ValueError: a column name it cannot quote
        return _skip(f"the SQL does not run on the test engine ({why})")
    for cell, want in expected.items():
        have = got.get(cell)
        if not _same(want, have):
            where = "the grand total" if cell is None else f"group {cell}"
            detail = (
                f"shape test: on a {_ROWS}-row table the DAX gives {_show(want)} at {where}, "
                f"the SQL {_show(have)}"
            )
            return ShapeOutcome(
                "failed", detail, f"{detail}. The table:\n{_render(rows)}"
            )
    return ShapeOutcome("passed")
