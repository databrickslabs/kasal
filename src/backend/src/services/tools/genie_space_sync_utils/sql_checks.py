"""SQL text helpers for the Genie space checks (pure, no execution).

Everything here only builds or reads statement text. The checker runs the
statements built here through an injected executor and never returns rows.

The statements wrap SQL the space's author wrote (example queries, snippets),
which is the point of the checks. That text enters as ``AuthoredSQL``, and the
caller (``checks_space``) runs every finished statement through
``is_read_only_view_body`` before executing it.
"""

from __future__ import annotations

import re

from src.utils.sql_compose import SQL, AuthoredSQL, Composable, Identifier

#: One part of a three-part name: plain identifier or back-quoted.
_PART = re.compile(r"[A-Za-z0-9_][A-Za-z0-9_\-]*")
_NOT_NAME = re.compile(r"[^\w.`\-]+")
_MEASURE_CALL = re.compile(r"\bMEASURE\s*\(\s*`?([A-Za-z_]\w*)`?\s*\)", re.IGNORECASE)
_SCALED_AFTER = re.compile(r"^\s*\*\s*100(?![\d.])")
_SCALED_BEFORE = re.compile(r"(?<![\d.])100\s*\*\s*$")
_SCALE_ANYWHERE = re.compile(r"\*\s*100(?![\d.])|(?<![\d.])100\s*\*")
_SNIPPET_KINDS = frozenset({"filters", "expressions", "measures"})


def quote_name(table: str) -> str:
    """``catalog.schema.table`` as a back-quoted name; anything else is refused.

    Identifiers come from a space definition, so only plain three-part names are
    accepted. That keeps them out of the statement text as SQL.
    """
    return _table_name(table).render("databricks")


def _table_name(table: str) -> Identifier:
    parts = table.split(".")
    if len(parts) != 3 or not all(_PART.fullmatch(part) for part in parts):
        raise ValueError(f"not a catalog.schema.name identifier: {table!r}")
    return Identifier(*parts, quote=True)


def strip_statement(sql: str) -> str:
    text = sql.strip()
    while text.endswith(";"):
        text = text[:-1].rstrip()
    return text


#: The closing parenthesis sits on its own line, so a trailing ``--`` comment in
#: the wrapped statement cannot swallow it.
_COUNT = SQL("SELECT COUNT(*) AS n FROM (\n{body}\n)")
_FILTER = SQL("SELECT 1 FROM {source} WHERE {snippet} LIMIT 1")
_MEASURE = SQL("SELECT {snippet} FROM {source}")
_EXPRESSION = SQL("SELECT {snippet} FROM {source} LIMIT 1")


def _count(body: Composable) -> str:
    return _COUNT.format(body=body).render("databricks")


def count_statement(sql: str) -> str:
    """Wraps a statement so the warehouse only returns its row count."""
    return _count(AuthoredSQL(strip_statement(sql)))


def referenced_tables(sql: str) -> set[str]:
    """Three-part names a statement mentions (back-quotes removed, lower-cased).

    A fourth part is a column of the table, so it is dropped.
    """
    found: set[str] = set()
    for token in _NOT_NAME.split(sql):
        parts = token.replace("`", "").split(".")
        if len(parts) >= 3 and all(parts[:3]) and not parts[0].isdigit():
            found.add(".".join(parts[:3]).lower())
    return found


def _snippet_source(sql: str, tables: list[str]) -> Composable:
    """The FROM clause for a snippet: the view it qualifies its columns with."""
    for table in tables:
        alias = table.split(".")[-1]
        if re.search(rf"(?<![\w`]){re.escape(alias)}\.", sql):
            return SQL("{table} AS {alias}").format(
                table=_table_name(table), alias=Identifier(alias)
            )
    if not tables:
        raise ValueError("the space has no data source to run a snippet against")
    return _table_name(tables[0])


def snippet_statement(kind: str, sql: str, tables: list[str]) -> str | None:
    """A statement that exercises one snippet against its view, or None for an unknown kind."""
    if kind not in _SNIPPET_KINDS:
        return None
    template = {"filters": _FILTER, "measures": _MEASURE}.get(kind, _EXPRESSION)
    source = _snippet_source(sql, tables)
    return _count(template.format(source=source, snippet=AuthoredSQL(sql.strip())))


def _line_at(sql: str, position: int) -> str:
    start = sql.rfind("\n", 0, position) + 1
    end = sql.find("\n", position)
    return sql[start:] if end == -1 else sql[start:end]


def percent_scaling(
    sql: str, percent_measures: frozenset[str]
) -> tuple[list[str], list[str]]:
    """Percentage measures that the SQL multiplies by 100, as ``(direct, computed)``.

    ``direct``: the measure call itself is scaled (``MEASURE(x) * 100``). The
    percentage format already scales it, so this is a double scaling.
    ``computed``: the measure sits in an expression on the same line that scales
    by 100. Such values (old/new fallbacks, differences) are legitimate when they
    are named ``*_pct``, so they are reported for review, not as a failure.
    """
    direct: set[str] = set()
    computed: set[str] = set()
    for match in _MEASURE_CALL.finditer(sql):
        name = match.group(1).lower()
        if name not in percent_measures:
            continue
        after = sql[match.end() : match.end() + 24]
        before = sql[max(0, match.start() - 24) : match.start()]
        if _SCALED_AFTER.match(after) or _SCALED_BEFORE.search(before):
            direct.add(name)
        elif _SCALE_ANYWHERE.search(_line_at(sql, match.start())):
            computed.add(name)
    return sorted(direct), sorted(computed - direct)
