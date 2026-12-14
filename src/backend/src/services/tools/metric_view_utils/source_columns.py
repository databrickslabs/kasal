"""The columns of the source-layer views, as the warehouse reports them.

In read mode a metric view reads one source-layer view per Power BI table. The generator
translates the measures before those views exist, so it guesses their columns from the
Power Query text; the guess is often empty. When the loop has deployed the views it reads
their real columns and passes them in as ``{table key: [{name, type}]}`` (``source_columns_json``).

Two things follow from a known column list and are decided here, once:

* the fact's column set (``spec.fact_columns``) and the joined views' column sets, so a
  reference to a column a view does not have is not emitted;
* a column named like the fact's alias (``source``) is exposed under another name. In a metric
  view ``source.<name>`` is the fact's column reference; when the fact has a column called
  ``source`` and a reference to a column it lacks is written, Databricks reports
  ``INVALID_EXTRACT_BASE_FIELD_TYPE`` on ``source`` instead of the missing column, and the
  healer cannot tell which reference to remove.

Pure functions: no I/O.
"""

from __future__ import annotations

import json
import re
from collections.abc import Iterable, Mapping

from .utils import to_snake_case

#: The alias a metric view gives its fact; a fact column with this name collides with it.
QUALIFIER = "source"
_RENAME_SUFFIX = "_"
#: A column name Delta and the metric view take as it is: ASCII letters, digits, underscore.
_PHYSICAL_NAME = re.compile(r"[A-Za-z0-9_]+")


def source_columns_enabled(config: Mapping[str, object] | None) -> bool:
    """The pipeline config switch ``use_source_columns`` (default true). Off: the loop does not read
    the source views' columns and the generator ignores any it is given, so a run can be compared
    with and without them."""
    raw = (config or {}).get("use_source_columns", True)
    if isinstance(raw, str):
        return raw.strip().lower() not in ("0", "false", "no", "off")
    return bool(raw)


def parse_source_columns(raw: object) -> dict[str, list[str]]:
    """``{table key: [column names]}`` from the JSON input (or an already parsed mapping).

    Accepts ``{key: [{"name": ..., "type": ...}]}`` and ``{key: ["name", ...]}``. A key with an
    empty list means its view exists but its columns are unknown (the parsed ones are used); a
    key that is not there has no source view at all. A malformed value is left out.
    """
    if isinstance(raw, str):
        text = raw.strip()
        if not text:
            return {}
        try:
            raw = json.loads(text)
        except json.JSONDecodeError:
            return {}
    if not isinstance(raw, Mapping):
        return {}
    out: dict[str, list[str]] = {}
    for key, columns in raw.items():
        if not isinstance(columns, list):
            continue
        names: list[str] = []
        for column in columns:
            name = column.get("name") if isinstance(column, Mapping) else column
            if isinstance(name, str) and name.strip() and name.strip() not in names:
                names.append(name.strip())
        out[str(key)] = names
    return out


def parse_source_column_types(raw: object) -> dict[str, dict[str, str]]:
    """``{table key: {column (lower case): data type (lower case)}}`` from the same JSON input
    as ``parse_source_columns``. Only entries that carry a ``type`` are kept: a plain list of
    names gives no types."""
    if isinstance(raw, str):
        try:
            raw = json.loads(raw) if raw.strip() else {}
        except json.JSONDecodeError:
            return {}
    if not isinstance(raw, Mapping):
        return {}
    out: dict[str, dict[str, str]] = {}
    for key, columns in raw.items():
        for column in columns if isinstance(columns, list) else []:
            if not isinstance(column, Mapping):
                continue
            name, dtype = column.get("name"), column.get("type")
            if isinstance(name, str) and name.strip() and isinstance(dtype, str):
                if dtype.strip():
                    out.setdefault(str(key), {})[
                        name.strip().lower()
                    ] = dtype.strip().lower()
    return out


def physical_column_name(name: str) -> str:
    """The safe physical name of a column: ``to_snake_case`` of it (``Plant Name`` ->
    ``plant_name``, ``KBI (Value)`` -> ``kbi_value``, ``sum(gross_profit)`` ->
    ``sum_gross_profit``). Deterministic; ``column`` when nothing is left of the name.
    """
    return to_snake_case(name) or "column"


def is_physical_name(name: str) -> bool:
    """True when the column name is already a physical one, so it is never renamed."""
    return bool(_PHYSICAL_NAME.fullmatch(name))


def physical_column_map(names: Iterable[str]) -> dict[str, str]:
    """``{column name: physical name}`` for the names of one view that are not physical yet.

    Physical names keep their spelling and reserve it (case-insensitively). Each other name
    gets ``physical_column_name`` and, when that is taken in the view, the first free
    ``_2``, ``_3``... suffix. Names are processed in sorted order, so the result does not
    depend on the order the warehouse lists the columns."""
    unique = sorted({n.strip() for n in names if n and n.strip()}, key=str.lower)
    taken = {n.lower() for n in unique if is_physical_name(n)}
    out: dict[str, str] = {}
    for name in unique:
        if is_physical_name(name):
            continue
        base = physical_column_name(name)
        candidate = base
        number = 2
        while candidate.lower() in taken:
            candidate = f"{base}_{number}"
            number += 1
        taken.add(candidate.lower())
        out[name] = candidate
    return out


def column_renames(columns: Mapping[str, list[str]]) -> dict[str, dict[str, str]]:
    """``{table key: {column (lower case): new name}}`` for each view that needs renames:

    * a column named like the fact alias (``source``) becomes ``source_`` (or more
      underscores when that is taken);
    * a column whose name is not a physical one (spaces, commas, parentheses...: Delta refuses
      those in a materialized view's column names) gets its ``physical_column_map`` name.

    The DDL, the probed columns and the metric view's references all take their names from
    this one map, so they cannot disagree."""
    out: dict[str, dict[str, str]] = {}
    for key, names in columns.items():
        renames: dict[str, str] = {}
        exposed = list(names)
        taken = {name.lower() for name in names}
        if QUALIFIER in taken:
            new = QUALIFIER + _RENAME_SUFFIX
            while new in taken:
                new += _RENAME_SUFFIX
            renames[QUALIFIER] = new
            exposed = [new if name.lower() == QUALIFIER else name for name in names]
        for name, physical in physical_column_map(exposed).items():
            renames[name.lower()] = physical
        if renames:
            out[key] = renames
    return out


def view_column_renames(
    source_columns: Mapping[str, list[str]],
    mquery_expressions: Mapping[str, str] | None,
) -> dict[str, dict[str, str]]:
    """``column_renames`` over the columns the views are known to have: the probed ones, and for
    a table with no probe yet, the column list of its embedded rows (``Table.FromRows``). The
    embedded list is the first pass's only source of names, before any view has been deployed.
    """
    from .embedded_tables import embedded_column_names

    known = {key: list(names) for key, names in (source_columns or {}).items()}
    for key, expression in (mquery_expressions or {}).items():
        if key not in known:
            names = embedded_column_names(expression or "")
            if names:
                known[key] = names
    return column_renames(known)


def renamed_columns(
    columns: Mapping[str, list[str]], renames: Mapping[str, Mapping[str, str]]
) -> dict[str, list[str]]:
    """The columns each view exposes once the renames are applied."""
    return {
        key: [renames.get(key, {}).get(name.lower(), name) for name in names]
        for key, names in columns.items()
    }


_ALIAS_REFERENCE = r"`([^`]+)`|(\w+)"


def rename_references(text: str, alias: str, renames: Mapping[str, str]) -> str:
    """``alias.col`` (back-quoted or not) rewritten to ``alias.<new name>`` for each renamed
    column, matched case-insensitively. A back-quoted reference stays back-quoted. Text without
    such a reference is returned unchanged.
    """
    if not text or not renames:
        return text
    pattern = re.compile(
        rf"(?<![\w.])({re.escape(alias)})\.(?:{_ALIAS_REFERENCE})(?!\w)", re.IGNORECASE
    )

    def _sub(match: re.Match[str]) -> str:
        quoted = match.group(2) is not None
        name = match.group(2) if quoted else match.group(3)
        new = renames.get(name.lower())
        if new is None:
            return match.group(0)
        quote = "`" if quoted else ""
        return f"{match.group(1)}.{quote}{new}{quote}"

    return pattern.sub(_sub, text)


_UNNAMED_SELECT_ITEM = re.compile(
    r"^(?P<indent>[ \t]*)(?P<expr>[A-Za-z_]\w*\([^()\n]*\))"
    r"(?:(?P<comma>[ \t]*,)|(?=[ \t]*\n[ \t]*(?:FROM|UNION|GROUP|WHERE|ORDER|HAVING)\b))"
    r"[ \t]*$",
    re.MULTILINE | re.IGNORECASE,
)


def name_unnamed_select_items(sql: str) -> str:
    """Native SQL with an unaliased function call as a select item given that item's physical
    name: ``  sum(co012.gross_profit_total),`` -> ``  sum(co012.gross_profit_total) AS
    sum_co012_gross_profit_total,``. Databricks names such an item after its expression text, and
    a column named ``sum(...)`` is refused by a materialized view.

    Only a call alone on its line, with a comma after it or with the FROM / UNION / GROUP / WHERE
    clause on the next line, is taken as a select item; a call in the middle of an expression is
    left as written. The name is not the expression's, so only the physical name is guaranteed.
    """

    def _sub(match: re.Match[str]) -> str:
        expr = match.group("expr")
        comma = match.group("comma") or ""
        return f"{match.group('indent')}{expr} AS {physical_column_name(expr)}{comma.strip()}"

    return _UNNAMED_SELECT_ITEM.sub(_sub, sql)


def spec_texts(spec: object) -> list[str]:
    """The SQL texts of a view's specification: dimension and measure expressions, join ONs."""
    texts = [str(d.get("expr") or "") for d in getattr(spec, "dimensions", [])]
    texts += [str(m.sql_expr or "") for m in getattr(spec, "measures", [])]
    for join in getattr(spec, "joins", []):
        texts.append(str(join.get("join_on") or join.get("on") or ""))
    return texts


def _letters(name: str) -> str:
    """A column name without case, underscores or spaces: ``Order_Date`` and ``orderdate``."""
    return re.sub(r"[^0-9a-z]", "", name.lower())


def known_name_fixes(
    texts: Iterable[str], alias: str, columns: Iterable[str]
) -> dict[str, str]:
    """``{name as written (lower case): the view's column}`` for each ``alias.<name>`` in
    ``texts`` that the view does not have under that spelling but has under exactly one other
    spelling of the same letters and digits (``order_date`` for ``OrderDate``, ``acc_code``
    for ``acccode``).

    The generator names columns from the Power BI model and the Power Query; the source view
    keeps what its SQL says. The two differ in underscores and case only often enough that a
    measure, or the join to the calendar, was dropped for a column the view does have. A name
    that matches no column, or more than one, is left as written."""
    by_letters: dict[str, set[str]] = {}
    present: set[str] = set()
    for column in columns:
        present.add(column.lower())
        by_letters.setdefault(_letters(column), set()).add(column)
    fixes: dict[str, str] = {}
    for text in texts:
        for name in columns_read(text, alias):
            if name in present:
                continue
            candidates = by_letters.get(_letters(name), set())
            if len(candidates) == 1:
                fixes[name] = next(iter(candidates))
    return fixes


def columns_read(text: str, alias: str) -> set[str]:
    """Lower-cased column names read as ``alias.col`` in a measure or dimension expression."""
    pattern = re.compile(
        rf"(?<![\w.]){re.escape(alias)}\.(?:{_ALIAS_REFERENCE})(?!\w)", re.IGNORECASE
    )
    return {(quoted or bare).lower() for quoted, bare in pattern.findall(text or "")}


_STRING_LITERAL = re.compile(r"'(?:[^'\\]|\\.|'')*'|\"(?:[^\"\\]|\\.)*\"")
_MEASURE_CALL = re.compile(r"\bMEASURE\s*\(\s*`?\w+`?\s*\)", re.IGNORECASE)
_TYPE_AFTER_AS = re.compile(r"\bAS\s+[A-Za-z_]\w*", re.IGNORECASE)
_QUALIFIED = re.compile(
    r"(?<![\w.`])(?:`[^`]+`|[A-Za-z_]\w*)\s*\.\s*(?:`[^`]+`|[A-Za-z_]\w*)"
)
_BACKTICKED = re.compile(r"`([^`]+)`")
_BARE_WORD = re.compile(r"(?<![\w.])([A-Za-z_]\w*)")
# Words that are SQL syntax, not column names, when they stand alone in an expression.
_SQL_WORDS = frozenset(
    {
        "and",
        "or",
        "not",
        "in",
        "is",
        "null",
        "case",
        "when",
        "then",
        "else",
        "end",
        "between",
        "like",
        "ilike",
        "exists",
        "any",
        "all",
        "some",
        "escape",
        "as",
        "filter",
        "where",
        "distinct",
        "over",
        "partition",
        "by",
        "order",
        "rows",
        "range",
        "unbounded",
        "preceding",
        "following",
        "current",
        "row",
        "asc",
        "desc",
        "nulls",
        "first",
        "last",
        "true",
        "false",
        "date",
        "timestamp",
        "interval",
        "day",
        "week",
        "month",
        "quarter",
        "year",
        "hour",
        "minute",
        "second",
        "int",
        "integer",
        "bigint",
        "smallint",
        "tinyint",
        "double",
        "float",
        "decimal",
        "numeric",
        "string",
        "varchar",
        "char",
        "boolean",
        "binary",
        "from",
        "div",
        "mod",
    }
)


def bare_columns_read(text: str) -> set[str]:
    """Lower-cased column names written WITHOUT a qualifier in an expression: ``filter_code`` in
    ``sum(case when filter_code in ('A1') then amount end)``.

    Databricks resolves such a name against the fact's own columns, so it fails the deploy when
    the fact has no column of that name, as ``source.<col>`` does. Not counted: string literals,
    qualified references (``alias.col``), function names (followed by ``(``), SQL keywords and
    type names, the argument of ``MEASURE(...)``, and the fact alias itself.
    """
    if not text:
        return set()
    body = _STRING_LITERAL.sub(" ", text)
    body = _MEASURE_CALL.sub(" ", body)
    body = _TYPE_AFTER_AS.sub(" ", body)
    body = _QUALIFIED.sub(" ", body)
    names: set[str] = set()
    for match in _BACKTICKED.finditer(body):
        if not re.match(r"\s*\(", body[match.end() :]):
            names.add(match.group(1).lower())
    body = _BACKTICKED.sub(" ", body)
    for match in _BARE_WORD.finditer(body):
        word = match.group(1)
        if re.match(r"\s*\(", body[match.end() :]) or word.lower() in _SQL_WORDS:
            continue
        names.add(word.lower())
    names.discard(QUALIFIER)
    return names


_QUALIFIED = re.compile(r"(?<![\w.])(\w+)\.(`?)(\w+)\2(?!\w)")


def rebind_dropped_join_columns(
    expr: str, dropped: set[str], fact_columns: frozenset[str] | set[str] | None
) -> str:
    """``expr`` with every ``<dropped join>.<col>`` read as ``source.<col>``, when the fact has
    each such ``col`` itself; else ``""``. Whatever wraps the column stays as written
    (``TRY_CAST(alias.col AS INT)``, ``DATE_TRUNC('MONTH', alias.col)``): the dimension keeps
    its meaning on the fact's own column instead of vanishing with the join. The YAML writer
    and the source column guard both use it, so they keep the same dimensions (a prior-year
    window orders by such a key)."""
    if not fact_columns:
        return ""
    rebound = False
    missing = False

    def rebind(match: re.Match[str]) -> str:
        nonlocal rebound, missing
        alias, column = match.group(1), match.group(3)
        if alias not in dropped:
            return match.group(0)
        if column.lower() not in fact_columns:
            missing = True
            return match.group(0)
        rebound = True
        return f"{QUALIFIER}.{column}"

    text = _QUALIFIED.sub(rebind, expr)
    return text if rebound and not missing else ""
