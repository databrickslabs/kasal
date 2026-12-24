"""Power Query M steps compiled to SQL only where the SQL holds the same rows.

``m_combine`` reads a table that ``Table.Combine``-s other queries of the model. Each of
those queries is a ``Value.NativeQuery`` followed by steps, and the union is only right
when every step of every member is reproduced. This module compiles one ``let`` block to
one SQL query and its output columns, step by step, and raises ``NotExact`` naming the
step for anything it cannot reproduce exactly. It never approximates: a step it does not
know makes the whole query unreadable, which the caller reports.

Steps reproduced, and how:

* ``Value.NativeQuery(conn, sql, null, [...])``: the SQL itself, with model parameters
  spliced in (``m_native_sql``); a parameter with no known value is refused.
* ``if <param> > 0 then <step> else <step>`` over a model parameter: the branch the
  parameter's value selects. A null parameter takes the ``else`` branch and is reported.
* ``Table.FirstN(t, <parameter>)`` with the parameter set (a development row limit, as
  ``if RowLimit > 0 then Table.FirstN(Source, RowLimit) else Source``): read as ALL rows and
  recorded in ``CompileContext.row_limits``; the caller labels the measures an approximation
  or refuses the table (``m_combine``). The first N rows are not reproduced: M's row order
  is not defined for a SQL source, so no ``LIMIT`` names the rows Power BI kept. Any other
  ``Table.FirstN`` is refused (it keeps whichever rows come first).
* ``Table.SelectRows(t, each <condition>)``: ``WHERE``. Conditions are ``and`` / ``or`` /
  ``not`` over ``[column] = literal`` and ``[column] <> literal``. M compares by type
  (``1 = "1"`` is false, ``null <> "a"`` is true) where Spark casts the literal; the SQL
  therefore tests the column's type with ``typeof`` and never relies on an implicit cast.
* ``Table.AddColumn(t, "c", each <literal>)``: a literal column.
* ``Table.RenameColumns`` / ``SelectColumns`` / ``RemoveColumns`` / ``ReorderColumns``.
* ``Table.ReplaceValue`` with ``Replacer.ReplaceText`` (``replace``) or
  ``Replacer.ReplaceValue`` (a ``CASE`` on M equality).
* ``Table.UnpivotOtherColumns`` / ``Table.Unpivot``: ``UNPIVOT EXCLUDE NULLS`` (M drops
  null values too); the attribute holds each column's name as Power Query wrote it.
* ``Table.TransformColumnTypes``: only the conversions ``mquery_steps.type_change_sql``
  reproduces exactly.

Pure functions: no I/O.
"""

from __future__ import annotations

import re
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field

from src.utils.sql_compose import SQL, Identifier

from .dax_condition_sql import _sql_str_literal
from .join_columns import _ALIAS, _PLAIN, _SELECT, _split_top_level, final_select
from .m_native_sql import (
    native_sql_with_parameters,
    without_leading_comments,
    without_outer_parentheses,
)
from .m_text_literal import decode_m_text
from .mquery_let_evaluator import (
    _extract_call_args,
    _extract_let_block,
    _parse_binding,
    _skip_string,
)
from .mquery_parser import strip_m_comments
from .mquery_steps import type_change_sql
from .sql_guard import is_read_only_view_body

ParameterValue = str | float | bool | None


class NotExact(Exception):
    """A step that no SQL reproduces exactly; the message names it."""


@dataclass(frozen=True)
class Relation:
    """One SQL query and its output columns, in order, as Power Query names them."""

    sql: str
    columns: tuple[str, ...]


@dataclass(frozen=True)
class RowLimit:
    """A ``Table.FirstN`` by a model parameter that has a value, read as all rows."""

    step: str
    parameter: str
    value: float

    def shown(self) -> str:
        """The value as Power Query writes it: ``1000``, not ``1000.0``."""
        return f"{self.value:g}" if self.value != int(self.value) else str(int(self.value))


@dataclass
class CompileContext:
    """What a compile needs besides the M: the model's parameter values, a resolver for
    references to other queries of the model, and the notes it collects."""

    parameters: Mapping[str, ParameterValue]
    external: Callable[[str], Relation]
    notes: list[str] = field(default_factory=list)
    row_limits: list[RowLimit] = field(default_factory=list)
    counter: list[int] = field(default_factory=lambda: [0])

    def alias(self) -> str:
        self.counter[0] += 1
        return f"_m{self.counter[0]}"


def quote(name: str) -> str:
    """A back-quoted SQL identifier."""
    return "`" + name.replace("`", "``") + "`"


def find_column(columns: tuple[str, ...] | list[str], name: str) -> str | None:
    """The column called ``name``, ignoring case as Spark does; None if absent."""
    for column in columns:
        if column.lower() == name.lower():
            return column
    return None


# ---- literals and M equality ---------------------------------------------------------

_TEXT = re.compile(r'"((?:[^"]|"")*)"')
_NUMBER = re.compile(r"-?\d+(?:\.\d+)?")
_NUMERIC_TYPES = "'^(tinyint|smallint|int|bigint|float|double|decimal.*)$'"


def m_literal(expr: str) -> tuple[str, object] | None:
    """``(kind, value)`` of an M literal: text, number, logical or null; None otherwise."""
    e = expr.strip()
    text = _TEXT.fullmatch(e)
    if text:
        return "text", decode_m_text(text.group(1))
    if _NUMBER.fullmatch(e):
        return "number", e
    if e in ("true", "false"):
        return "logical", e == "true"
    if e == "null":
        return "null", None
    return None


def sql_literal(kind: str, value: object) -> str:
    """The SQL literal of an M literal."""
    if kind == "text":
        return _sql_str_literal(value)
    if kind == "number":
        return str(value)
    if kind == "logical":
        return "TRUE" if value else "FALSE"
    return "NULL"


def m_equal_sql(column: str, kind: str, value: object) -> str:
    """SQL that is true exactly when M's ``[column] = literal`` is true, never NULL.

    M compares a number with text as unequal and ``null`` only with ``null``; Spark would
    cast ``'0000'`` to the column's type (``0 = '0000'`` is true). The column's own type is
    therefore tested, and the comparison runs in that type."""
    col = quote(column)
    if kind == "null":
        return f"({col} IS NULL)"
    lit = sql_literal(kind, value)
    if kind == "text":
        test = f"typeof({col}) = 'string' AND CAST({col} AS STRING) = {lit}"
    elif kind == "number":
        test = f"typeof({col}) RLIKE {_NUMERIC_TYPES} AND CAST({col} AS DOUBLE) = {lit}"
    else:
        test = f"typeof({col}) = 'boolean' AND CAST({col} AS BOOLEAN) = {lit}"
    return f"COALESCE({test}, FALSE)"


# ---- conditions of Table.SelectRows --------------------------------------------------

_TOKEN = re.compile(
    r'\s*(\(|\)|<>|=|\[[^\]]+\]|"(?:[^"]|"")*"|-?\d+(?:\.\d+)?|[A-Za-z_]\w*)'
)


def _tokens(text: str) -> list[str]:
    out: list[str] = []
    i = 0
    while i < len(text):
        if text[i].isspace():
            i += 1
            continue
        m = _TOKEN.match(text, i)
        if not m:
            raise NotExact(f"condition not read: {text.strip()[:80]}")
        out.append(m.group(1))
        i = m.end()
    return out


class _Condition:
    """Recursive descent over ``or`` < ``and`` < ``not`` < comparison."""

    def __init__(self, text: str, columns: tuple[str, ...]):
        self.tokens = _tokens(text)
        self.pos = 0
        self.columns = columns

    def parse(self) -> str:
        sql = self._or()
        if self.pos != len(self.tokens):
            raise NotExact(f"condition not read: {' '.join(self.tokens)[:80]}")
        return sql

    def _peek(self) -> str | None:
        return self.tokens[self.pos] if self.pos < len(self.tokens) else None

    def _take(self) -> str:
        token = self._peek()
        if token is None:
            raise NotExact("condition ends early")
        self.pos += 1
        return token

    def _or(self) -> str:
        parts = [self._and()]
        while self._peek() == "or":
            self.pos += 1
            parts.append(self._and())
        return parts[0] if len(parts) == 1 else "(" + " OR ".join(parts) + ")"

    def _and(self) -> str:
        parts = [self._not()]
        while self._peek() == "and":
            self.pos += 1
            parts.append(self._not())
        return parts[0] if len(parts) == 1 else "(" + " AND ".join(parts) + ")"

    def _not(self) -> str:
        if self._peek() == "not":
            self.pos += 1
            return f"(NOT {self._not()})"
        return self._atom()

    def _atom(self) -> str:
        token = self._take()
        if token == "(":
            inner = self._or()
            if self._take() != ")":
                raise NotExact("condition: unbalanced parentheses")
            return inner
        if token in ("true", "false"):
            return token.upper()
        left, op, right = token, self._take(), self._take()
        if op not in ("=", "<>"):
            raise NotExact(f"condition: operator {op!r} is not reproduced")
        if right.startswith("[") and not left.startswith("["):
            left, right = right, left
        if not left.startswith("["):
            raise NotExact("condition: a comparison that reads no column")
        column = find_column(self.columns, left[1:-1])
        literal = m_literal(right)
        if column is None:
            raise NotExact(f"condition reads column {left} that the step does not have")
        if literal is None:
            raise NotExact(f"condition compares {left} with {right}, not a literal")
        equal = m_equal_sql(column, *literal)
        return equal if op == "=" else f"(NOT {equal})"


# ---- native SQL -----------------------------------------------------------------------


def native_columns(sql: str) -> tuple[str, ...] | None:
    """Output columns of a query, in order and with their case; None when not known.

    ``SELECT * [EXCEPT (...)] FROM (<subquery>)`` reads the subquery's columns."""
    text = final_select(sql)
    match = _SELECT.match(text)
    if not match:
        return None
    items = [p.strip() for p in _split_top_level(match.group(1)) if p.strip()]
    star = (
        re.fullmatch(r"\*(?:\s+EXCEPT\s*\(([^()]*)\))?", items[0], re.I)
        if items
        else None
    )
    if star and len(items) == 1:
        sub = _subquery_after(text, match.end())
        inner = native_columns(sub) if sub else None
        if inner is None:
            return None
        dropped = {
            c.strip().strip("`").lower() for c in (star.group(1) or "").split(",")
        }
        return tuple(c for c in inner if c.lower() not in dropped)
    columns: list[str] = []
    for item in items:
        alias = _ALIAS.search(item)
        plain = _PLAIN.match(item)
        if alias:
            columns.append(alias.group(1))
        elif plain:
            columns.append(plain.group(1))
        else:
            return None
    return tuple(columns)


def _subquery_after(text: str, start: int) -> str | None:
    """The parenthesised subquery right after a SELECT list's FROM (``start`` is past it)."""
    i = start
    while i < len(text) and text[i].isspace():
        i += 1
    if i >= len(text) or text[i] != "(":
        return None
    depth, in_str = 0, False
    for j in range(i, len(text)):
        ch = text[j]
        if ch == "'":
            in_str = not in_str
        elif not in_str and ch == "(":
            depth += 1
        elif not in_str and ch == ")":
            depth -= 1
            if depth == 0:
                return text[i + 1 : j]
    return None


def native_relation(expr: str, ctx: CompileContext) -> Relation:
    """The relation of a ``Value.NativeQuery`` binding."""
    text_params = {k: v for k, v in ctx.parameters.items() if isinstance(v, str)}
    sql, assumed = native_sql_with_parameters(expr, text_params)
    if not sql:
        raise NotExact(
            "the native query's SQL is not one text assembled from parameters"
        )
    if assumed:
        raise NotExact(
            f"the native query uses parameter(s) with no value: {', '.join(assumed)}"
        )
    call = re.search(r"Value\.NativeQuery\s*\(", expr)
    args = _extract_call_args(expr, call.end()) if call else None
    if args and len(args) >= 3 and args[2].strip() not in ("null", "[]"):
        raise NotExact("the native query takes query parameters")
    sql = without_outer_parentheses(without_leading_comments(sql))
    if not is_read_only_view_body(sql) or sql.count("(") != sql.count(")"):
        raise NotExact("the native query is not one read-only SELECT")
    columns = native_columns(sql)
    if not columns:
        raise NotExact("the native query's output columns cannot be read from its SQL")
    return Relation(sql, columns)


# ---- step compiler --------------------------------------------------------------------

_CALL = re.compile(r"(?P<fn>[A-Za-z_]\w*(?:\.[A-Za-z_]\w*)+)\s*\(")
_IF = re.compile(
    r"if\s+(?P<p>#\"[^\"]+\"|[A-Za-z_]\w*)\s*(?P<op>>|>=|<|<=|=|<>)\s*(?P<v>-?\d+(?:\.\d+)?)"
    r"\s+then\s+(?P<a>#\"[^\"]+\"|[A-Za-z_]\w*)\s+else\s+(?P<b>#\"[^\"]+\"|[A-Za-z_]\w*)",
    re.S,
)


def ref_name(expr: str) -> str | None:
    """``#"Quoted"`` or a bare identifier -> the name, else None."""
    e = expr.strip()
    m = re.fullmatch(r'#"((?:[^"]|"")*)"', e)
    if m:
        return m.group(1).replace('""', '"')
    return e if re.fullmatch(r"[A-Za-z_]\w*", e) else None


def text_list(arg: str) -> list[str]:
    """``{"a", "b"}`` -> ``["a", "b"]``; NotExact for anything else."""
    body = arg.strip()
    if not (body.startswith("{") and body.endswith("}")):
        raise NotExact(f"not a list of names: {body[:60]}")
    inner = body[1:-1].strip()
    if not inner:
        return []
    items = [p.strip() for p in split_m(inner)]
    out = []
    for item in items:
        lit = m_literal(item)
        if not lit or lit[0] != "text":
            raise NotExact(f"not a list of names: {body[:60]}")
        out.append(str(lit[1]))
    return out


def pair_list(arg: str) -> list[tuple[str, str]]:
    """``{{"a", "b"}, {"c", "d"}}`` -> pairs; a single ``{"a", "b"}`` is one pair."""
    body = arg.strip()
    inner = body[1:-1].strip() if body.startswith("{") and body.endswith("}") else ""
    if inner.startswith("{"):
        pairs = [text_list(p) for p in split_m(inner)]
    else:
        pairs = [text_list(body)]
    if any(len(p) != 2 for p in pairs):
        raise NotExact(f"not a list of name pairs: {body[:60]}")
    return [(p[0], p[1]) for p in pairs]


def split_m(text: str) -> list[str]:
    """Split on top-level commas, outside M strings and brackets."""
    parts, depth, start, i = [], 0, 0, 0
    while i < len(text):
        ch = text[i]
        if ch == '"':
            i = _skip_string(text, i)
            continue
        if ch in "([{":
            depth += 1
        elif ch in ")]}":
            depth -= 1
        elif ch == "," and depth == 0:
            parts.append(text[start:i])
            start = i + 1
        i += 1
    parts.append(text[start:])
    return parts


def _select(
    items: list[str], source: Relation, ctx: CompileContext, tail: str = ""
) -> str:
    body = ",\n  ".join(items)
    return f"SELECT\n  {body}\nFROM (\n{source.sql}\n) AS {ctx.alias()}{tail}"  # names back-quoted, literals escaped — nosemgrep: tmp.databricks.sql-injection.fstring-select


def _keep_all(rel: Relation) -> list[str]:
    return [quote(c) for c in rel.columns]


def _need(rel: Relation, name: str, step: str) -> str:
    column = find_column(rel.columns, name)
    if column is None:
        raise NotExact(
            f"{step} reads column {name!r}, which the step before it does not have"
        )
    return column


def compile_let(mquery: str, ctx: CompileContext) -> Relation:
    """Compile a ``let`` block (or a single reference) to a relation, or raise NotExact."""
    text = strip_m_comments(mquery or "").strip()
    single = ref_name(text)
    if single is not None:
        return ctx.external(single)
    parsed = _extract_let_block(text)
    if not parsed:
        raise NotExact("the M is not one let block")
    bindings_raw, final_expr = parsed
    bindings: dict[str, str] = {}
    for raw in bindings_raw:
        pb = _parse_binding(raw)
        if not pb:
            raise NotExact(f"step not read: {raw.strip()[:60]}")
        bindings[pb[0]] = pb[1]
    final = ref_name(final_expr)
    if final is None:
        raise NotExact(f"the result is not a step: {final_expr.strip()[:60]}")
    memo: dict[str, Relation] = {}

    def rel(name: str, depth: int = 0) -> Relation:
        if depth > 200:
            raise NotExact("steps refer to each other in a cycle")
        if name not in bindings:
            return ctx.external(name)
        if name not in memo:
            memo[name] = _step(name, bindings[name], lambda n: rel(n, depth + 1), ctx)
        return memo[name]

    return rel(final)


def _step(
    name: str, expr: str, rel: Callable[[str], Relation], ctx: CompileContext
) -> Relation:
    """One binding's relation."""
    e = expr.strip()
    ref = ref_name(e)
    if ref is not None:
        return rel(ref)
    branch = _IF.fullmatch(e)
    if branch:
        return rel(_taken_branch(name, branch, ctx))
    head = _CALL.match(e)
    if not head:
        raise NotExact(f"step {name!r} is not reproduced: {e[:60]}")
    fn = head.group("fn")
    args = _extract_call_args(e, head.end())
    if args is None or e[_call_close(e, head.end()) + 1 :].strip():
        raise NotExact(f"step {name!r} ({fn}) is not one call")
    if fn == "Value.NativeQuery":
        return native_relation(e, ctx)
    if fn == "Table.Combine":
        return combine(name, args, rel, ctx)
    handler = _STEPS.get(fn)
    if handler is None:
        raise NotExact(f"step {name!r} ({fn}) is not reproduced")
    source_name = ref_name(args[0]) if args else None
    if source_name is None:
        raise NotExact(f"step {name!r} ({fn}) does not read a step")
    return handler(name, rel(source_name), args[1:], ctx)


def _call_close(text: str, after_open: int) -> int:
    depth, i = 1, after_open
    while i < len(text):
        ch = text[i]
        if ch == '"':
            i = _skip_string(text, i)
            continue
        if ch in "([{":
            depth += 1
        elif ch in ")]}":
            depth -= 1
            if depth == 0:
                return i
        i += 1
    return len(text)


def _taken_branch(name: str, branch: re.Match[str], ctx: CompileContext) -> str:
    """The step an ``if <parameter> <op> <number>`` selects."""
    param = ref_name(branch.group("p")) or ""
    if param not in ctx.parameters:
        raise NotExact(f"step {name!r} tests {param}, which is not a model parameter")
    value = ctx.parameters[param]
    then_step, else_step = ref_name(branch.group("a")), ref_name(branch.group("b"))
    if value is None:
        ctx.notes.append(
            f"parameter {param} is null in the model; step {name!r} is read as its else branch"
        )
        return else_step or ""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise NotExact(
            f"step {name!r} compares parameter {param}, which is not a number"
        )
    limit = float(branch.group("v"))
    holds = {
        ">": value > limit,
        ">=": value >= limit,
        "<": value < limit,
        "<=": value <= limit,
        "=": value == limit,
        "<>": value != limit,
    }[branch.group("op")]
    return (then_step if holds else else_step) or ""


def _first_n(
    name: str, src: Relation, args: list[str], ctx: CompileContext
) -> Relation:
    """All rows of ``src`` when the count is a model parameter with a positive value (recorded
    in ``ctx.row_limits``); NotExact for any other count (see the module doc)."""
    param = ref_name(args[0]) if args else None
    value = ctx.parameters.get(param) if param is not None else None
    if (
        param is not None
        and isinstance(value, (int, float))
        and not isinstance(value, bool)
        and value > 0
    ):
        ctx.row_limits.append(RowLimit(name, param, float(value)))
        return src
    raise NotExact(f"step {name!r} (Table.FirstN) keeps only the rows that come first")


def row_limit_refusal(limit: RowLimit) -> str:
    """Why the step is not exact: the reason a table gets when approximations are off."""
    return (
        f"step {limit.step!r} (Table.FirstN) keeps only the rows that come first "
        f"({limit.parameter} = {limit.shown()})"
    )


def _select_rows(
    name: str, src: Relation, args: list[str], ctx: CompileContext
) -> Relation:
    cond = args[0].strip() if args else ""
    if not cond.startswith("each "):
        raise NotExact(f"step {name!r} (Table.SelectRows) has no 'each' condition")
    body = cond[len("each ") :].strip()
    if body == "true":
        return src
    where = _Condition(body, src.columns).parse()
    return Relation(_select(_keep_all(src), src, ctx, f"\nWHERE {where}"), src.columns)


def _add_column(
    name: str, src: Relation, args: list[str], ctx: CompileContext
) -> Relation:
    if len(args) < 2:
        raise NotExact(f"step {name!r} (Table.AddColumn) has no column")
    new = m_literal(args[0])
    body = args[1].strip()
    value = m_literal(body[len("each ") :]) if body.startswith("each ") else None
    if not new or new[0] != "text" or value is None:
        raise NotExact(f"step {name!r} (Table.AddColumn) adds a computed column")
    column = str(new[1])
    if find_column(src.columns, column):
        raise NotExact(f"step {name!r} adds {column!r}, a column the table already has")
    item = f"{sql_literal(*value)} AS {quote(column)}"
    return Relation(_select(_keep_all(src) + [item], src, ctx), src.columns + (column,))


def _rename(name: str, src: Relation, args: list[str], ctx: CompileContext) -> Relation:
    pairs = {
        _need(src, old, f"step {name!r}").lower(): new
        for old, new in pair_list(args[0])
    }
    columns = tuple(pairs.get(c.lower(), c) for c in src.columns)
    items = [f"{quote(c)} AS {quote(n)}" for c, n in zip(src.columns, columns)]
    return Relation(_select(items, src, ctx), columns)


def _select_columns(
    name: str, src: Relation, args: list[str], ctx: CompileContext
) -> Relation:
    columns = tuple(_need(src, c, f"step {name!r}") for c in text_list(args[0]))
    return Relation(_select([quote(c) for c in columns], src, ctx), columns)


def _remove_columns(
    name: str, src: Relation, args: list[str], ctx: CompileContext
) -> Relation:
    dropped = {_need(src, c, f"step {name!r}").lower() for c in text_list(args[0])}
    columns = tuple(c for c in src.columns if c.lower() not in dropped)
    return Relation(_select([quote(c) for c in columns], src, ctx), columns)


def _reorder(
    name: str, src: Relation, args: list[str], ctx: CompileContext
) -> Relation:
    return src  # column order does not change what a view holds


def _replace_value(
    name: str, src: Relation, args: list[str], ctx: CompileContext
) -> Relation:
    if len(args) != 4:
        raise NotExact(f"step {name!r} (Table.ReplaceValue) is not reproduced")
    old, new = m_literal(args[0]), m_literal(args[1])
    replacer = args[2].strip()
    targets = {_need(src, c, f"step {name!r}").lower() for c in text_list(args[3])}
    if old is None or new is None:
        raise NotExact(f"step {name!r} (Table.ReplaceValue) replaces a computed value")
    items = []
    for column in src.columns:
        col = quote(column)
        if column.lower() not in targets:
            items.append(col)
        elif replacer == "Replacer.ReplaceText":
            if old[0] != "text" or new[0] != "text" or not old[1]:
                raise NotExact(f"step {name!r} (Replacer.ReplaceText) needs two texts")
            items.append(
                f"replace({col}, {sql_literal(*old)}, {sql_literal(*new)}) AS {col}"
            )
        elif replacer == "Replacer.ReplaceValue":
            items.append(
                f"CASE WHEN {m_equal_sql(column, *old)} THEN {sql_literal(*new)} "
                f"ELSE {col} END AS {col}"
            )
        else:
            raise NotExact(f"step {name!r} uses {replacer}, which is not reproduced")
    return Relation(_select(items, src, ctx), src.columns)


def _unpivot(
    name: str,
    src: Relation,
    unpivoted: list[str],
    attr: str,
    value: str,
    ctx: CompileContext,
) -> Relation:
    if not unpivoted:
        raise NotExact(f"step {name!r} unpivots no column")
    kept = tuple(
        c for c in src.columns if c.lower() not in {u.lower() for u in unpivoted}
    )
    cols = SQL(", ").join(Identifier(c, quote=True) for c in unpivoted)
    sql = (
        SQL(
            "SELECT * FROM (\n{source}\n) AS {alias}\n"
            "UNPIVOT EXCLUDE NULLS ({value} FOR {attr} IN ({cols}))"
        )
        .format(
            source=SQL(src.sql),
            alias=Identifier(ctx.alias()),
            value=Identifier(value, quote=True),
            attr=Identifier(attr, quote=True),
            cols=cols,
        )
        .render("databricks")
    )
    return Relation(sql, kept + (attr, value))


def _unpivot_other(
    name: str, src: Relation, args: list[str], ctx: CompileContext
) -> Relation:
    if len(args) != 3:
        raise NotExact(f"step {name!r} (Table.UnpivotOtherColumns) is not reproduced")
    kept = {_need(src, c, f"step {name!r}").lower() for c in text_list(args[0])}
    attr, value = m_literal(args[1]), m_literal(args[2])
    if not attr or not value or attr[0] != "text" or value[0] != "text":
        raise NotExact(f"step {name!r} (Table.UnpivotOtherColumns) names no columns")
    others = [c for c in src.columns if c.lower() not in kept]
    return _unpivot(name, src, others, str(attr[1]), str(value[1]), ctx)


def _unpivot_listed(
    name: str, src: Relation, args: list[str], ctx: CompileContext
) -> Relation:
    if len(args) != 3:
        raise NotExact(f"step {name!r} (Table.Unpivot) is not reproduced")
    listed = [_need(src, c, f"step {name!r}") for c in text_list(args[0])]
    attr, value = m_literal(args[1]), m_literal(args[2])
    if not attr or not value or attr[0] != "text" or value[0] != "text":
        raise NotExact(f"step {name!r} (Table.Unpivot) names no columns")
    return _unpivot(name, src, listed, str(attr[1]), str(value[1]), ctx)


def _transform_types(
    name: str, src: Relation, args: list[str], ctx: CompileContext
) -> Relation:
    body = args[0].strip() if args else ""
    pairs = re.findall(r'\{\s*"((?:[^"]|"")*)"\s*,\s*([^{}]+?)\s*\}', body)
    if not pairs:
        raise NotExact(f"step {name!r} (Table.TransformColumnTypes) is not read")
    converted: dict[str, str] = {}
    for col, typ in pairs:
        column = _need(src, col.replace('""', '"'), f"step {name!r}")
        sql = type_change_sql(column, typ)
        if sql is None:
            raise NotExact(
                f"step {name!r} converts {column} to {typ.strip()}, not reproduced"
            )
        converted[column.lower()] = sql
    items = [
        f"{converted[c.lower()]} AS {quote(c)}" if c.lower() in converted else quote(c)
        for c in src.columns
    ]
    return Relation(_select(items, src, ctx), src.columns)


def combine(
    name: str, args: list[str], rel: Callable[[str], Relation], ctx: CompileContext
) -> Relation:
    """``Table.Combine({a, b, ...})``: the members' rows, each projected onto the union of
    their columns (first member's columns first), a missing column NULL, as M fills it.

    Spark has no ``UNION ALL BY NAME`` on every warehouse, so each arm lists the columns.
    A column whose members disagree in type gets Spark's union type (text wins over a
    number: ``0`` becomes ``'0'``, as the model's text column also holds it)."""
    if len(args) != 1:
        raise NotExact(f"step {name!r} (Table.Combine) passes column types")
    body = args[0].strip()
    if not (body.startswith("{") and body.endswith("}")):
        raise NotExact(
            f"step {name!r} (Table.Combine) does not combine a list of queries"
        )
    refs = [ref_name(p) for p in split_m(body[1:-1])]
    if not refs or any(r is None for r in refs):
        raise NotExact(f"step {name!r} (Table.Combine) combines computed tables")
    members: list[tuple[str, Relation]] = []
    for ref in refs:
        try:
            members.append((str(ref), rel(str(ref))))
        except NotExact as exc:
            raise NotExact(f"Table.Combine member {ref}: {exc}") from None
    columns: list[str] = []
    for _ref, member in members:
        columns += [c for c in member.columns if find_column(columns, c) is None]
    arms = []
    for _ref, member in members:
        items = []
        for column in columns:
            own = find_column(member.columns, column)
            items.append(
                f"{quote(own)} AS {quote(column)}"
                if own
                else f"NULL AS {quote(column)}"
            )
        arms.append(_select(items, member, ctx))
    return Relation("\nUNION ALL\n".join(arms), tuple(columns))


_STEPS: dict[str, Callable[[str, Relation, list[str], CompileContext], Relation]] = {
    "Table.FirstN": _first_n,
    "Table.SelectRows": _select_rows,
    "Table.AddColumn": _add_column,
    "Table.RenameColumns": _rename,
    "Table.SelectColumns": _select_columns,
    "Table.RemoveColumns": _remove_columns,
    "Table.ReorderColumns": _reorder,
    "Table.ReplaceValue": _replace_value,
    "Table.UnpivotOtherColumns": _unpivot_other,
    "Table.Unpivot": _unpivot_listed,
    "Table.TransformColumnTypes": _transform_types,
}
