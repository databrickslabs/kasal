"""Deterministic checks of an LLM translation against what the view can read.

The LLM is told the columns of the fact and the joins of the view, and it still sometimes writes
a name of its own: ``sales_stage`` for the column ``Sales Stage``, a number for a measure that
reads a parameter. Such a measure was counted as translated and failed the deploy of its whole
view, or carried a number nobody supplied. Two checks, each a reason the measure keeps:

* ``identifier_violation``: a name in the SQL that is no column of the fact, no column of a
  joined table, and no dimension, measure or parameter of the view. Checked only against the
  column lists that are known; a table whose columns are not known is not checked.
* ``constant_violation``: a SQL that is a number, for a DAX that is not one.

A measure that reads a refused one is left out by the YAML writer and reported with the measure
it depends on (``emitted_measures``).

Pure functions over the SQL text and the tables' parsed columns: no I/O.
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field, replace

from .data_classes import TableInfo
from .ratio_under_removal import constant_value
from .source_columns import QUALIFIER, bare_columns_read

_COMMENT = re.compile(r"--[^\n]*|/\*.*?\*/", re.DOTALL)
_STRING = re.compile(r"'(?:[^'\\]|\\.|'')*'")
_NAME = re.compile(r"`([^`]+)`|\b([A-Za-z_]\w*)\b")
_SELECT_HEAD = re.compile(r"\s*SELECT\s+(?:DISTINCT\s+)?", re.IGNORECASE)
_QUALIFIED = re.compile(
    r"(?<![\w.`])(`[^`]+`|[A-Za-z_]\w*)\s*\.\s*(`[^`]+`|[A-Za-z_]\w*)"
)
_TABLE_COLUMN = re.compile(r"(?:'[^']+'|\b[A-Za-z_]\w*)\[([^\]]+)\]")
_NUMBER_ONLY = re.compile(r"[\s\d.()+\-*/]+")
# Syntax of a select list. A column may be called ``date`` or ``year``, so the list is short.
_LIST_WORDS = frozenset(
    {
        "as",
        "distinct",
        "case",
        "when",
        "then",
        "else",
        "end",
        "and",
        "or",
        "not",
        "is",
        "null",
        "in",
        "over",
        "partition",
        "by",
        "order",
        "between",
        "like",
        "true",
        "false",
    }
)
# Words Spark SQL reads without parentheses or as syntax, beyond ``source_columns._SQL_WORDS``.
_EXTRA_WORDS = frozenset(
    {
        "current_date",
        "current_timestamp",
        "current_user",
        "current_timezone",
        "both",
        "leading",
        "trailing",
        "days",
        "weeks",
        "months",
        "quarters",
        "years",
        "hours",
        "minutes",
        "seconds",
        "microsecond",
        "millisecond",
        "dayofweek",
        "dayofyear",
        "doy",
        "dow",
        "ignore",
        "respect",
        "within",
        "group",
        "long",
        "short",
        "byte",
        "date_format",
        "struct",
        "array",
        "map",
        "to",
        "lateral",
        "using",
        "with",
        "on",
        "having",
        "limit",
        "select",
        "union",
        "intersect",
        "except",
        "rlike",
        "regexp",
        "similar",
        "unknown",
        "symmetric",
        "x",
        "e",
        "pi",
    }
)


def _plain(name: str) -> str:
    return name.strip().strip("`").lower()


def _top_level_from(text: str) -> int | None:
    """Where the ``FROM`` of the outer SELECT starts; None when there is none."""
    depth = 0
    for match in re.finditer(r"[()]|\bFROM\b", text, re.IGNORECASE):
        token = match.group(0)
        if token == "(":
            depth += 1
        elif token == ")":
            depth -= 1
        elif depth == 0:
            return match.start()
    return None


def select_columns(sql: str | None) -> list[str] | None:
    """Every column name the select list of a plain ``SELECT ... FROM`` writes: the columns it
    reads and the names it gives them, as written. None when the columns cannot be known: the
    text is not one SELECT, the list has a ``*`` that stands for columns, or it holds a query.

    Both sides of ``a AS b`` are kept: the metric view reads the table the query selects from, or
    a view of the query, and which of the two is not decided here. The list is used to refuse a
    name that is in neither."""
    text = _STRING.sub("''", _COMMENT.sub(" ", sql or ""))
    head = _SELECT_HEAD.match(text)
    if head is None:
        return None
    end = _top_level_from(text[head.end() :])
    if end is None:
        return None
    body = text[head.end() : head.end() + end]
    if re.search(
        r"(?<![(\w])\s*\*\s*(?:,|$|EXCEPT\b)|\.\*", body.strip(), re.IGNORECASE
    ):
        return None
    if body.strip().startswith("*") or re.search(r"\bSELECT\b", body, re.IGNORECASE):
        return None  # every column, or a query inside the list: not read here
    names: list[str] = []
    for match in _NAME.finditer(body):
        name = match.group(1) or match.group(2)
        if match.group(2) and (
            name.lower() in _LIST_WORDS or re.match(r"\s*\(", body[match.end() :])
        ):
            continue  # syntax, or a function
        if name not in names:
            names.append(name)
    return names or None


def table_columns(
    info: TableInfo | None, real: Iterable[str] | None = None
) -> list[str] | None:
    """The column names of a table as the run knows them: its source view's real columns when the
    run has them (``real``), else the select list of its query with the columns the parser read
    from it. None when neither is known."""
    known = [str(c) for c in real or [] if str(c).strip()]
    if known:
        return known
    if info is None:
        return None
    for sql in (info.native_query_sql, info.raw_transpiled_sql, info.full_sql):
        names = select_columns(sql)
        if names is not None:
            break
    else:
        return None
    for column in info.aggregate_columns or []:
        names += [str(column.get(k)) for k in ("name", "source_col") if column.get(k)]
    names += [str(c) for c in info.group_by_columns or []]
    names += [
        str(c.get("name")) for c in info.calculated_columns or [] if c.get("name")
    ]
    names += [str(c) for c in info.calc_view_columns or []]
    return list(dict.fromkeys(names))


@dataclass(frozen=True)
class KnownNames:
    """What an LLM translation of one view may name.

    ``fact``: the fact's columns as written, None when they are not known (nothing read from the
    fact is then checked). ``joins``: each join's name with its table's columns, None for a join
    whose columns are not known. ``names``: the dimensions, measures and parameters of the view.
    """

    fact: tuple[str, ...] | None = None
    joins: Mapping[str, tuple[str, ...] | None] = field(default_factory=dict)
    names: frozenset[str] = frozenset()
    # The rules' SQL of the view's measures, by Power BI name: what a reference keeps.
    measure_sql: Mapping[str, str] = field(default_factory=dict)
    # The other facts of the model (tables with a source that are neither this fact nor a join).
    other_facts: frozenset[str] = frozenset()
    # Measures over several facts homed on this fact (approximation_homes), by Power BI name.
    homed: frozenset[str] = frozenset()

    def with_measure_sql(self, measure_sql: Mapping[str, str]) -> "KnownNames":
        return replace(self, measure_sql=dict(measure_sql))


def _letters(name: str) -> str:
    return re.sub(r"[^0-9a-z]", "", name.lower())


def _hint(name: str, columns: Iterable[str]) -> str:
    """The one real column whose letters and digits are those of ``name``, as a hint."""
    same = [c for c in columns if _letters(c) == _letters(name) and c.lower() != name]
    if len(same) != 1:
        return ""
    return f" (the column is `{same[0]}`)"


def _dax_columns(dax: str) -> set[str]:
    """The column names the DAX itself writes, lower case: a name the model has, whatever the
    parsed query lists."""
    return {c.strip().lower() for c in _TABLE_COLUMN.findall(dax or "")}


def identifier_violation(dax: str, sql: str, known: KnownNames | None) -> str | None:
    """None when every name the SQL reads is known, else the reason, naming the first unknown one.

    A name read from the fact (``source.<name>``, or with no qualifier) must be a column of the
    fact, a column the DAX names, or a dimension, measure or parameter of the view. A name read
    through a join (``<join>.<name>``) must be a column of the join's table. A qualifier that is
    neither the fact's nor a join's is refused when it is no column either (a struct's field is
    read through its column)."""
    if known is None:
        return None
    text = _STRING.sub("''", sql or "")
    fact = None if known.fact is None else {c.lower() for c in known.fact}
    allowed = _dax_columns(dax) | known.names
    joins = {alias.lower(): cols for alias, cols in known.joins.items()}
    for match in _QUALIFIED.finditer(text):
        alias, name = _plain(match.group(1)), _plain(match.group(2))
        if alias == QUALIFIER:
            if fact is not None and name not in fact and name not in allowed:
                return (
                    f"the SQL reads {QUALIFIER}.{name}, which is not a column of the source"
                    + _hint(name, known.fact or ())
                )
        elif alias in joins:
            columns = joins[alias]
            if columns is not None and name not in {c.lower() for c in columns}:
                return (
                    f"the SQL reads {alias}.{name}, which is not a column of the joined table "
                    f"{alias}" + _hint(name, columns)
                )
        elif fact is not None and alias not in fact and alias not in allowed:
            return f"the SQL reads {alias}.{name}, and the view has no join {alias}"
    if fact is None:
        return None
    for name in sorted(bare_columns_read(text)):
        if name in fact or name in allowed or name in joins or name in _EXTRA_WORDS:
            continue
        return (
            f"the SQL reads {name}, which is not a column of the source and not a dimension "
            "or measure of the view" + _hint(name, known.fact or ())
        )
    return None


_FILTER_WHERE = re.compile(r"\bFILTER\s*\(\s*WHERE\b", re.IGNORECASE)
_BARE_REF = re.compile(r"(?<![\w'\]])\[([^\]]+)\]")
_MEASURE_CALL = re.compile(r"\bMEASURE\s*\(\s*`?(\w+)`?\s*\)", re.IGNORECASE)


def _conjuncts(text: str) -> list[str]:
    """``text`` split on the ``AND`` outside parentheses and strings."""
    parts: list[str] = []
    depth = 0
    start = 0
    for match in re.finditer(r"'(?:[^']|'')*'|[()]|\bAND\b", text, re.IGNORECASE):
        token = match.group(0)
        if token == "(":
            depth += 1
        elif token == ")":
            depth -= 1
        elif token.upper() == "AND" and depth == 0:
            parts.append(text[start : match.start()])
            start = match.end()
    parts.append(text[start:])
    return [p.strip() for p in parts if p.strip()]


def own_filters(sql: str | None) -> list[str]:
    """The predicates of every ``FILTER (WHERE ...)`` of ``sql``, one per ``AND`` term."""
    from .sql_division import _closing

    text = sql or ""
    out: list[str] = []
    for match in _FILTER_WHERE.finditer(text):
        close = _closing(text, text.index("(", match.start()))
        if close is not None:
            out += _conjuncts(text[match.end() : close])
    return out


def _flat(text: str) -> str:
    """Text for comparing predicates: lower case, no back-quotes, no fact qualifier, no space."""
    flat = text.lower().replace("`", "").replace('"', "'")
    flat = re.sub(rf"\b{QUALIFIER}\.", "", flat)
    return re.sub(r"\s+", "", flat)


def referenced_filter_violation(
    dax: str,
    sql: str,
    known: KnownNames | None,
    original_to_snake: Mapping[str, str] | None = None,
) -> str | None:
    """A measure the DAX references keeps its own filters in the SQL.

    ``CALCULATE([M], T[k] IN {...})`` where ``[M]`` is ``SUM(x)`` filtered on a version still
    filters on that version: DAX applies ``[M]``'s own filter inside. An answer that writes the
    aggregate with only the outer filter drops it. The referenced measure's own filters are
    read from the rules' SQL of it (``known.measure_sql``); the answer keeps them when it calls
    ``MEASURE(m)`` or carries each predicate. None when it does, or nothing is known."""
    if known is None or not known.measure_sql:
        return None
    called = {name.lower() for name in _MEASURE_CALL.findall(sql or "")}
    body = _flat(sql or "")
    for ref in sorted(set(_BARE_REF.findall(dax or ""))):
        rule = known.measure_sql.get(ref)
        if not rule:
            continue
        snake = (original_to_snake or {}).get(ref, "").lower()
        if snake and snake in called:
            continue
        for predicate in own_filters(rule):
            if _flat(predicate) not in body:
                return f"the DAX reads [{ref}], whose own filter ({predicate}) the SQL drops"
    return None


def constant_violation(dax: str, sql: str) -> str | None:
    """A SQL that is only a number (or arithmetic of numbers) for a DAX that is not: the value is
    the translator's own. A DAX that is a number keeps its number."""
    if not (sql or "").strip() or _NUMBER_ONLY.fullmatch(sql) is None:
        return None
    if not re.search(r"\d", sql):
        return None
    if constant_value(dax) is not None:
        return None
    return "the SQL is a constant and the DAX is not: a value nobody supplied"


def _backticked(name: str) -> str:
    return name if re.fullmatch(r"[A-Za-z_]\w*", name) else f"`{name}`"


def column_line(columns: Iterable[str] | None) -> str:
    """The line of the LLM's table context that lists the fact's columns as they are written in
    SQL; "" when they are not known."""
    names = list(columns or [])
    if not names:
        return ""
    return (
        "- columns of the source (the ONLY names valid as source.<col>; a name with a space "
        "is written in backticks, as listed): "
        + ", ".join(_backticked(n) for n in names[:200])
    )


def known_names(
    table_key: str,
    joins: Iterable[Mapping[str, object]],
    tables: Mapping[str, TableInfo],
    source_columns: Mapping[str, list[str]],
    names: Iterable[str],
) -> KnownNames:
    """What an LLM translation of the view of ``table_key`` may name: the fact's columns, each
    join's columns (a join is matched to its table by name, whatever the case), and ``names``
    (the measures and parameters of the view)."""
    by_lower = {key.lower(): key for key in tables}
    fact = table_columns(tables.get(table_key), source_columns.get(table_key))
    joined: dict[str, tuple[str, ...] | None] = {}
    for join in joins:
        alias = str(join.get("name") or "")
        if not alias:
            continue
        key = by_lower.get(alias.lower())
        columns = (
            table_columns(tables.get(key), source_columns.get(key)) if key else None
        )
        joined[alias] = tuple(columns) if columns is not None else None
    reached = {table_key.lower(), *(alias.lower() for alias in joined)}
    own = tables.get(table_key)
    return KnownNames(
        tuple(fact) if fact is not None else None,
        joined,
        frozenset(n.lower() for n in names if n),
        other_facts=frozenset(
            key
            for key, info in tables.items()
            if info.is_fact and info.source_table and key.lower() not in reached
        ),
        homed=frozenset(own.approximation_homes) if own is not None else frozenset(),
    )


def other_fact_violation(
    dax: str, known: KnownNames | None, statement: str = ""
) -> str | None:
    """An approximation of a DAX that reads another fact of the model: the view has none of that
    fact's rows, so the closest form leaves that fact's part out. Allowed only when the statement
    names the fact (``the part from <fact> is not included``); otherwise refused with the fact
    named, as the part would be left out silently (``dax_llm_approximation``)."""
    if known is None:
        return None
    named = _letters(statement)
    for table in sorted(known.other_facts):
        reads = re.search(
            rf"(?<![\w'])'?{re.escape(table)}'?\s*(\[|[,)])", dax, re.IGNORECASE
        )
        if reads and _letters(table) not in named:
            return (
                f"the DAX reads {table}, another fact: the view has none of its rows, and the "
                "answer does not say that the part from it is not included"
            )
    return None
