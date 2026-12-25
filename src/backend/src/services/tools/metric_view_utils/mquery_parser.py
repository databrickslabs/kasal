"""MQuery Parser — extract table structure from transpiled SQL."""

from __future__ import annotations

import json
import logging
import re
from collections.abc import Callable
from dataclasses import dataclass, field

from src.utils.sql_compose import SQL, Identifier

from .data_classes import TableInfo
from .join_columns import keep_output_aggregates
from .m_native_query import extract_native_query_sql, strip_m_comments
from .mquery_sql_structure import (
    aggregate_columns,
    aggregate_scan_sql,
    calculated_columns,
    clean_group_columns,
    final_select,
    group_by_columns,
    is_cte_query,
    join_sources,
    normalize_m_escapes,
    source_table,
    sql_aliases,
    static_filters,
)
from .mquery_steps import (
    MStep,
    build_select_clause,
    classify_m_steps,
    steps_after_native_query,
)
from .sql_guard import is_read_only_view_body

logger = logging.getLogger(__name__)

# Connector functions for "Get Data → browse catalog/schema/table" navigation
# UIs. Not Databricks-specific: Snowflake/Postgres/MySQL/Oracle/Redshift/
# BigQuery's catalog-browse connectors emit the identical [Name=,Kind=]
# navigation-chain shape (a shared Power Query SDK convention), so the same
# regex walk in extract_source_table/resolve_mquery_to_sql applies to all of
# them — only the connector-function gate below differs per family.
_CATALOG_NAV_CONNECTORS = re.compile(
    r"\b(Databricks(?:MultiCloud)?\.\w+|Snowflake\.Databases|PostgreSQL\.Database|"
    r"MySQL\.Database|Oracle\.Database|AmazonRedshift\.Database|"
    r"GoogleBigQuery\.Database)\b"
)


def _is_pbi_only(mquery: str) -> bool:
    """A table Power BI builds itself (embedded rows, Excel, SharePoint, web): no source
    table can be recovered from it, by any parser or LLM."""
    from .pbi_only_ingestion import detect_pbi_only_source

    return detect_pbi_only_source(mquery) is not None


def looks_like_raw_mquery(sql: str) -> bool:
    """Heuristic: does this string look like raw Power Query M rather than SQL?

    Raw M (``let ... in ...``, ``Source = Sql.Database(...)``) has no SELECT/FROM
    the parser can read, so it yields is_fact=False + empty source_table and the
    table is silently dropped from view generation. Detecting it lets callers
    route the expression to the M→SQL LLM fallback.
    """
    if not sql or not isinstance(sql, str):
        return False
    s = sql.strip()
    upper = s.upper()
    has_select = bool(re.search(r"\bSELECT\b", upper))
    # M markers: `let`/`in` blocks or Power Query connector functions.
    has_m_markers = bool(
        re.search(r"^\s*let\b", s, re.IGNORECASE)
        or re.search(r"\bin\b\s*$", s, re.IGNORECASE)
        or re.search(
            r"\b(Sql\.Database|Value\.NativeQuery|Databricks(?:MultiCloud)?\.\w+|"
            r'Source\s*\{|\[Schema\s*=|\[Item\s*=|Table\.|#"|Excel\.Workbook)\b',
            s,
        )
    )
    return has_m_markers and not has_select


def _is_base64_rows(m: str) -> bool:
    return bool(
        re.search(r"Table\.FromRows\s*\(\s*Json\.Document\s*\(\s*Binary\.Decompress", m)
    )


def _is_literal_rows(m: str) -> bool:
    return bool(re.search(r"Table\.FromRows\s*\(\s*\{", m))


def _is_dax_calc(m: str) -> bool:
    """A DAX calculated table or a parameter query."""
    # (?<!\.) excludes M's dotted standard-library calls (Table.SelectColumns,
    # Table.AddColumns, ...) — DAX never namespaces a function with a leading
    # dot, so a bare match preceded by "." is always M, not the DAX function of
    # the same name. Without this, a Databricks.Catalogs (or any other
    # catalog-nav) source with an ordinary Table.SelectColumns step downstream
    # got mis-classified as 'dax_calc' and short-circuited before ever reaching
    # the 'extractable' branch — an M source with a real physical table lost
    # to a DAX-function-name collision purely because it also selected columns.
    mu = m.upper()
    return bool(
        re.search(
            r"(?<!\.)\b(GENERATESERIES|SUMMARIZECOLUMNS|SUMMARIZE|CALCULATETABLE|"
            r"ADDCOLUMNS|SELECTCOLUMNS|VALUES|CALENDAR|CALENDARAUTO)\s*\(",
            mu,
        )
        or re.match(r"^\s*ROW\s*\(", mu)
        or re.match(r"^\s*\{\s*\(", m)
        or re.search(r"IsParameterQuery\s*=\s*true", m, re.IGNORECASE)
    )


def _is_external(m: str) -> bool:
    return bool(
        re.search(
            r"\b(Access\.Database|Excel\.Workbook|PowerBI\.Dataflows|Dataflows|"
            r"AnalysisServices\.Database|SharePoint\.|Web\.Contents|Folder\.Files)\b",
            m,
        )
    )


def _is_extractable(m: str) -> bool:
    return bool(
        re.search(r"\b(Value\.NativeQuery|Sql\.Databases?|Spark\.)\b", m)
        or _CATALOG_NAV_CONNECTORS.search(m)
    )


# (test, category, reason), first match wins. The order matters: an inline table or a
# DAX table can carry a connector name, and is still not a warehouse source.
_SOURCE_RULES: tuple[tuple[Callable[[str], bool], str, str], ...] = (
    (
        _is_base64_rows,
        "inline_const",
        "inline constant table (slicer/selector helper, base64-embedded) — "
        "no warehouse source; correctly skipped",
    ),
    (
        _is_literal_rows,
        "inline_const",
        "inline constant table (hardcoded literal rows) — "
        "no warehouse source; correctly skipped",
    ),
    (
        _is_dax_calc,
        "dax_calc",
        "DAX calculated table / parameter query — computed in-model, "
        "no source SQL exists; correctly skipped",
    ),
    (
        _is_external,
        "external",
        "non-warehouse external source (dataflow / file / AAS) — needs a "
        "customer-supplied source-table mapping",
    ),
)


def _extraction_gap_reason(m: str) -> str:
    """Name the row-level steps the deterministic resolver refused, so the report says
    why the table has no view instead of a generic gap."""
    _, unhandled = classify_m_steps(m)
    steps = [u for u in unhandled if re.search(r"\b(Table|List)\.", u)]
    detail = (
        "; Power Query steps not reproduced in SQL: " + ", ".join(steps[:5])
        if steps
        else ""
    )
    return (
        "looks extractable (native query / catalog-browsing warehouse "
        "connector) but no source table was resolved — extraction gap, "
        f"investigate{detail}"
    )


def classify_mquery_source(mquery: str) -> tuple[str, str]:
    """Classify a raw Power Query M source expression that produced no SQL.

    Returns ``(category, human_reason)``. Categories:
      * ``inline_const``  — hardcoded table (`Table.FromRows(Json.Document(
        Binary.Decompress(Binary.FromText("…Base64"))))`): a slicer/selector
        helper. No warehouse source — correctly skipped.
      * ``dax_calc``      — DAX-defined calculated table (`GENERATESERIES`,
        `SUMMARIZECOLUMNS`, `VALUES(...)`, `Row(...)`, parameter query): computed
        in-model, no source SQL exists — correctly skipped.
      * ``external``      — non-warehouse connector (`Access.Database`,
        `Excel.Workbook`, `PowerBI.Dataflows`, `AnalysisServices`): source lives
        outside the lakehouse; needs a customer-supplied mapping.
      * ``extractable``   — looks like it SHOULD yield SQL (native query /
        Databricks connector / Sql.Database) but the parser found no source: a
        real extraction gap worth investigating, not a benign skip.
      * ``unknown``       — none of the above.

    Used to (a) skip benign non-warehouse tables with a clear reason instead of
    routing them to M→SQL recovery, and (b) emit the original M-query as a note
    (mirroring how untranslatable measures are surfaced).
    """
    if not mquery or not isinstance(mquery, str):
        return ("unknown", "empty source expression")
    # Classify on the ACTIVE source only — a disabled `// …Excel.Workbook…` or
    # `// Source = Sql.Database(…)` comment must not decide the category.
    m = strip_m_comments(mquery)
    for matches, category, reason in _SOURCE_RULES:
        if matches(m):
            return (category, reason)
    if _is_extractable(m):
        return ("extractable", _extraction_gap_reason(m))
    return ("unknown", "unrecognized M source shape")


def native_query_as_subquery(mquery: str, alias: str = "_src") -> str | None:
    """Wrap a native query's SQL as a derived-table source: ``(<SQL>\\n) AS <alias>``.

    For callers that need the native query in a ``FROM`` position (a fact/dim source
    or a join source) rather than as a standalone view body. Returns ``None`` when
    there is no native query to wrap. The alias is validated to ``[A-Za-z_]\\w*``.
    """
    sql = extract_native_query_sql(mquery)
    if not sql:
        return None
    safe_alias = alias if re.match(r"^[A-Za-z_]\w*$", alias) else "_src"
    return f"(\n{sql}\n) AS {safe_alias}"


# 3-level UC name: catalog.schema.table (identifiers, optionally back-quoted).
_FQN_RE = re.compile(
    # Only at the start of a name: without it a search rescans a long name from every
    # character (quadratic on model text).
    r"(?<![\w`])"
    r"([A-Za-z_][\w]*|`[^`]+`)\."
    r"([A-Za-z_][\w]*|`[^`]+`)\."
    r"([A-Za-z_][\w]*|`[^`]+`)"
)


def _unquote(ident: str) -> str:
    """Strip back-quotes/brackets from a single M identifier."""
    return ident.strip().strip("`").strip("[]").strip('"')


# The first ``FROM <catalog>.<schema>.<table>`` of a SQL text (parts optionally back-quoted).
_FROM_FQN_RE = re.compile(
    r"\bFROM\s+((?:`[^`]+`|[A-Za-z_]\w*)" r"(?:\.(?:`[^`]+`|[A-Za-z_]\w*)){2})",
    re.IGNORECASE,
)


def _from_target_fqn(sql: str) -> str | None:
    """The first FROM target of ``sql`` as an unquoted ``catalog.schema.table``."""
    fm = _FROM_FQN_RE.search(sql)
    parts = _FQN_RE.match(fm.group(1)) if fm else None
    return ".".join(_unquote(p) for p in parts.groups()) if parts else None


def _parameter_built_fqn(mquery: str, expressions: dict) -> str | None:
    """The FROM target of a source whose SQL is built from model parameters
    (``mquery_let_evaluator``), or ``None``."""
    from .mquery_let_evaluator import (
        extract_parameter_defaults,
        resolve_via_let_evaluation,
    )

    params = extract_parameter_defaults(expressions)
    if not params:
        return None
    resolved_sql = resolve_via_let_evaluation(mquery, params)
    return _from_target_fqn(resolved_sql) if resolved_sql else None


def _native_query_fqn(m: str) -> str | None:
    """``Value.NativeQuery(<src>, "… FROM cat.sch.tbl …")``: the first FROM target."""
    if not re.search(r"\bValue\.NativeQuery\b", m):
        return None
    return _from_target_fqn(m)


def _bare_fqn(m: str) -> str | None:
    """Last resort: a bare qualified 3-level name literal anywhere in the M."""
    bare = _FQN_RE.search(m)
    return ".".join(_unquote(p) for p in bare.groups()) if bare else None


def extract_source_table(mquery: str, expressions: dict | None = None) -> str | None:
    """Parse a physical ``catalog.schema.table`` out of an *extractable* M source.

    Only runs for sources ``classify_mquery_source`` tags ``extractable`` (Databricks
    connector navigation, ``Sql.Database`` table nav, ``Value.NativeQuery`` with an
    embedded ``FROM``). Returns the fully-qualified 3-level name, or ``None`` when it
    cannot resolve one confidently — it never guesses (a wrong ``source_table`` would
    silently wire a bad join). Used to fill ``join_key_map[dim].source_table`` during
    config-generation enrichment.

    ``expressions`` (optional): the model's ``{name: raw_M}`` named/shared expressions.
    When given, a source whose physical table is BUILT from parameters at model-open
    time — ``FromClause = Catalog & "." & Db & "." & Object`` inside a ``let`` block —
    is resolved via ``mquery_let_evaluator`` (which the literal-FROM extractor and
    ``PbiParameterResolver`` can't handle, since the table NAME itself is parametric).
    Fail-open: falls through to the literal-extraction logic below on any miss.
    """
    if not mquery or not isinstance(mquery, str):
        return None
    # Drop disabled `// Source = …` / `/* */` lines before any pattern match, so a
    # stale commented-out source (common after a Synapse→Databricks migration)
    # can't be read as the live one. String-literal aware, so a NativeQuery's
    # embedded SQL survives intact.
    mquery = strip_m_comments(mquery)
    # Parameter-driven source: resolve the let block to literal SQL first, then pull
    # the FROM target out of the resolved SQL. Only when expressions are supplied.
    parametric = _parameter_built_fqn(mquery, expressions) if expressions else None
    if parametric:
        return parametric
    if classify_mquery_source(mquery)[0] != "extractable":
        return None
    # Databricks navigation chain, native query FROM, Sql.Database navigation, then
    # any bare qualified name: the first that resolves.
    for strategy in (
        _databricks_navigation_fqn,
        _native_query_fqn,
        _sql_database_navigation_fqn,
        _bare_fqn,
    ):
        fqn = strategy(mquery)
        if fqn:
            return fqn
    return None


def _databricks_navigation_fqn(m: str) -> str | None:
    """Walk the ordered ``[Name="…"]`` chain (catalog, schema, table)."""
    if not re.search(r"\bDatabricks(?:MultiCloud)?\.\w+", m):
        return None
    names = re.findall(r'\[\s*Name\s*=\s*"([^"]+)"', m)
    if len(names) >= 3:
        return f"{names[0]}.{names[1]}.{names[2]}"
    # Some connectors expose a Catalog/Schema/Table keyed nav instead.
    cat = re.search(r'\[\s*Catalog\s*=\s*"([^"]+)"', m)
    sch = re.search(r'\[\s*(?:Schema|Database)\s*=\s*"([^"]+)"', m)
    tbl = re.search(r'\[\s*(?:Item|Table)\s*=\s*"([^"]+)"', m)
    if cat and sch and tbl:
        return f"{cat.group(1)}.{sch.group(1)}.{tbl.group(1)}"
    return None


def _sql_database_navigation_fqn(m: str) -> str | None:
    """``db.schema.table`` from ``Sql.Database(server, db){[Schema=, Item=]}``.

    Schema/Item can sit anywhere in the record (after ``[`` or a comma), so the
    key regexes must not require a leading bracket.
    """
    if not re.search(r"\bSql\.Databases?\b", m):
        return None
    db = re.search(r'Sql\.Databases?\s*\(\s*"[^"]*"\s*,\s*"([^"]+)"', m)
    sch = re.search(r'\bSchema\s*=\s*"([^"]+)"', m)
    tbl = re.search(r'\bItem\s*=\s*"([^"]+)"', m)
    if db and sch and tbl:
        return f"{db.group(1)}.{sch.group(1)}.{tbl.group(1)}"
    return None


def resolve_mquery_to_sql(mquery: str) -> str | None:
    """Deterministically compile an *extractable* M source into a compact SQL
    string — ``SELECT col, col2 AS alias, ... FROM catalog.schema.table`` —
    that the downstream ``MQueryParser`` (SQL-only) can read directly.

    This is what closes the gap for "click-together" M authored via a
    catalog-browse connector (``Databricks.Catalogs`` et al): those sources
    have no embedded SQL text for the parser to find, and previously the only
    way to recover them was routing the FULL raw M through an LLM. Query
    folding for this shape is trivial and fully structural — a source
    navigation chain plus, at most, a column projection/rename — so it needs
    no LLM: the navigation chain gives the physical table, and the column-only
    steps after it (``mquery_steps.COLUMN_ONLY_STEPS``) give the projection.

    Returns ``None`` ("not resolvable") unless EVERY applied step is on that
    allowlist. A row filter, dedup, group, join or computed column changes the
    rows the table holds, so compiling past it would make each measure
    aggregate rows Power BI excluded; the caller then ships the raw M (or
    routes it to the LLM recovery path) instead. Also ``None`` when the
    physical table can't be resolved from the navigation itself.
    """
    steps, unhandled = classify_m_steps(mquery)
    if unhandled:
        logger.info(
            "[MQueryParser] M not resolved deterministically; steps not "
            "reproduced in SQL: %s",
            "; ".join(unhandled[:5]),
        )
        return None
    return _compile_steps(mquery, steps)


def _compile_steps(source_m: str, steps: list[MStep]) -> str | None:
    """``SELECT <projection> FROM <fqn>`` for already-allowlisted steps."""
    fqn = _databricks_navigation_fqn(source_m) or _sql_database_navigation_fqn(source_m)
    select_clause = build_select_clause(steps)
    if not fqn or select_clause is None:
        return None
    # The FQN is one dotted name from the M source: each part is quoted on its own.
    return (
        SQL("SELECT {columns} FROM {table}")
        .format(columns=SQL(select_clause), table=Identifier(*fqn.split(".")))
        .render("databricks")
    )


def _resolve_through_reference(
    mquery: str, referenced: str, passthrough: bool
) -> str | None:
    """Resolve a table that reads another named query, honouring BOTH sets of
    steps: the referenced query's and the table's own (``passthrough`` = the
    table adds none). Either side carrying a step not on the allowlist (its
    own ``Table.SelectRows``, say) makes the whole table unresolvable."""
    ref_steps, ref_unhandled = classify_m_steps(referenced)
    own_steps: list[MStep] = []
    own_unhandled: list[str] = []
    if not passthrough:
        own_steps, own_unhandled = classify_m_steps(mquery, source_is_reference=True)
    if ref_unhandled or own_unhandled:
        return None
    return _compile_steps(referenced, ref_steps + own_steps)


# A table whose M is nothing but a passthrough to another named expression —
# a disabled "staging query" referenced by the tables that actually load. Two
# shapes seen in practice: `let Source = #"Other Name" in Source` (or a bare
# unquoted reference), and — for some Admin-Scanner-reported tables — just the
# referenced name on its own with no `let` wrapper at all.
_BARE_LET_REF_RE = re.compile(
    r'^\s*let\s+(?:\w+|#"[^"]+")\s*=\s*(?:#"([^"]+)"|([A-Za-z_]\w*))\s*'
    r'(?:,\s*)?in\s+(?:\w+|#"[^"]+")\s*$',
    re.IGNORECASE | re.DOTALL,
)


def _as_reference_name(expr: str) -> str | None:
    """If ``expr`` (already isolated — e.g. one `let` binding's RHS) is
    nothing but a reference to another name — ``#"Quoted Name"``, a bare
    identifier, or a plain quoted string — return that name. ``None`` for
    anything with actual logic (a function call, an operator, ...)."""
    e = (expr or "").strip()
    m = re.fullmatch(r'#"([^"]+)"', e)
    if m:
        return m.group(1)
    if re.fullmatch(r'"(?:[^"]|"")+"', e):
        return e[1:-1].replace('""', '"')
    if re.fullmatch(r"[A-Za-z_]\w*", e):
        return e
    return None


def _extract_bare_reference(mquery: str) -> str | None:
    """If ``mquery`` does nothing but reference another named expression (no
    transformation of its own), return that expression's name. ``None`` for
    anything with real logic."""
    s = (mquery or "").strip()
    if not s:
        return None
    direct = _as_reference_name(s)
    if direct:
        return direct
    m = _BARE_LET_REF_RE.match(s)
    if m:
        return m.group(1) or m.group(2)
    return None


# Any of these combine MULTIPLE sources into one table (union/join/merge) —
# when present, "the M's first binding is a reference" is no longer a safe
# signal of the WHOLE table's physical source (it might be only one side of a
# union), so _extract_first_binding_reference refuses to guess.
_COMBINING_FUNCTIONS_RE = re.compile(
    r"\b(Table\.Combine|Table\.Append|Table\.NestedJoin|Table\.Join|"
    r"Table\.FuzzyNestedJoin|Table\.Merge)\b",
    re.IGNORECASE,
)


def _extract_first_binding_reference(mquery: str) -> str | None:
    """If ``mquery``'s FIRST ``let`` binding is a bare reference to another
    named expression, return that name — even when later bindings do more
    than pass the result straight through (``Table.TransformColumnTypes``,
    ``Table.RenameColumns``, ``Table.SelectColumns``, ...). Those reshape
    columns; they don't change which physical table is being read, so a
    reference in the first binding is still the real source — UNLESS
    anything in the M combines multiple sources (see
    ``_COMBINING_FUNCTIONS_RE``), in which case trusting "the first binding"
    could silently pick only one side of a union. Bails to ``None`` there
    rather than guess.
    """
    if not mquery or _COMBINING_FUNCTIONS_RE.search(mquery):
        return None
    from .mquery_let_evaluator import _extract_let_block, _parse_binding

    parsed = _extract_let_block(mquery)
    if not parsed:
        return None
    bindings, _final_expr = parsed
    if not bindings:
        return None
    pb = _parse_binding(bindings[0])
    if not pb:
        return None
    _, first_raw_expr = pb
    return _as_reference_name(first_raw_expr)


def resolve_mquery_with_context(
    mquery: str,
    expressions: dict[str, str] | None = None,
) -> str | None:
    """``resolve_mquery_to_sql``, extended with model-level context for the
    shapes a table's own M can't resolve on its own:

    1. **Reference-following** — the table's M is only a passthrough to a
       separate named/shared expression (a "staging query" disabled from
       load, referenced by the tables that actually load) — recurse into
       that expression's own M via the direct resolver. Covers both a pure
       passthrough (``let Source = #"Other Name" in Source``) and a
       reference followed by column-level cleanup that doesn't change the
       physical source (``Table.TransformColumnTypes``/``RenameColumns``/
       ``SelectColumns`` after it) — see ``_extract_first_binding_reference``.
    2. **Parameter-driven sources** — the physical table (or the whole native
       query) is built from string concatenation of model parameters at
       model-open time — resolved via ``mquery_let_evaluator`` using each
       parameter's current default value, both pulled from the SAME
       ``expressions`` map (Admin Scanner / Fabric TMDL report parameters as
       ordinary named expressions tagged ``IsParameterQuery = true``).

    ``expressions`` is the model's ``{name: raw_M}`` map of named/shared
    expressions — absent (or empty) callers just get the direct resolver's
    result. Never guesses: ``None`` if nothing resolves confidently.
    """
    direct = resolve_mquery_to_sql(mquery)
    if direct:
        return direct
    if not expressions:
        return None

    for ref_name, passthrough in (
        (_extract_bare_reference(mquery), True),
        (_extract_first_binding_reference(mquery), False),
    ):
        if ref_name and ref_name in expressions and expressions[ref_name] != mquery:
            resolved = _resolve_through_reference(
                mquery, expressions[ref_name], passthrough
            )
            if resolved:
                return resolved

    from .mquery_let_evaluator import (
        extract_parameter_defaults,
        resolve_via_let_evaluation,
    )

    params = extract_parameter_defaults(expressions)
    if params and not steps_after_native_query(mquery):
        return resolve_via_let_evaluation(mquery, params)
    return None


def _use_source_sql(info: TableInfo, source_sql: str) -> None:
    """Make a config-generator SQL (``mquery_handoff.combined_entry``) the table's source.

    It is the whole table: the source view reads it (``native_query_sql``), a view that
    reads no source layer inlines it (``raw_transpiled_sql`` in the ``... AS\\n<SQL>``
    shape the table processor reads), and its WHERE clauses belong to the members, so
    none is lifted to the view."""
    info.native_query_sql = source_sql
    info.raw_transpiled_sql = f"CREATE VIEW combined_source AS\n{source_sql}"
    info.static_filters = []
    # An aggregate the parser found inside a member (``SUM(fltp) AS kbi_value``) is a
    # column of the union under its alias.
    info.aggregate_columns = [
        {"name": a["name"], "source_col": a["name"]} for a in info.aggregate_columns
    ]


def _load_entries(json_path: str | list | dict) -> list | dict:
    """The report entries: given as data, as a JSON string, or as a file path."""
    if isinstance(json_path, (list, dict)):
        return json_path
    if isinstance(json_path, str):
        stripped = json_path.strip()
        if stripped.startswith(("{", "[")):
            loaded: list | dict = json.loads(stripped)
            return loaded
        with open(json_path) as f:
            from_file: list | dict = json.load(f)
            return from_file
    return json_path


def _passes_validation(status: object, sql: str) -> bool:
    """A transpilation marked valid, or an aggregate query (``SUM`` + ``GROUP BY``)."""
    if isinstance(status, str) and status.startswith("Yes"):
        return True
    return "SUM(" in sql.upper() and "GROUP BY" in sql.upper()


def _adopt_native_query(info: TableInfo, raw_m: str | None) -> None:
    """S4: the native query of the table's raw M, verbatim, as its source SQL."""
    if not raw_m:
        return
    native_sql = extract_native_query_sql(raw_m)
    if native_sql:
        info.native_query_sql = native_sql


@dataclass
class _ParseDiagnostics:
    """Tables that will not become views, named so the failure is visible."""

    dropped_validation: int = 0
    non_fact_tables: list[str] = field(default_factory=list)
    pbi_only_tables: list[str] = field(default_factory=list)
    raw_m_tables: list[str] = field(default_factory=list)

    def note(self, table_name: str, info: TableInfo, sql: str) -> None:
        if info.is_fact:
            return
        self.non_fact_tables.append(table_name)
        if not looks_like_raw_mquery(sql):
            return
        if _is_pbi_only(sql):
            self.pbi_only_tables.append(table_name)
        else:
            self.raw_m_tables.append(table_name)

    def log(self, parsed: int) -> None:
        if self.dropped_validation:
            logger.warning(
                "[MQueryParser] Dropped %d entr(ies) with validation_passed != 'Yes' "
                "(and no SUM+GROUP BY). These tables cannot become UC views.",
                self.dropped_validation,
            )
        if self.non_fact_tables:
            logger.info(
                "[MQueryParser] %d/%d parsed table(s) are NOT facts (no aggregate columns) "
                "and will be skipped for view generation: %s",
                len(self.non_fact_tables),
                parsed,
                ", ".join(self.non_fact_tables[:20]),
            )
        if self.pbi_only_tables:
            logger.info(
                "[MQueryParser] %d Power BI-only table(s) (rows in the model, Excel, "
                "SharePoint, web): no warehouse source by nature; the source layer reads "
                "embedded rows, the others need their ingestion task: %s",
                len(self.pbi_only_tables),
                ", ".join(self.pbi_only_tables[:20]),
            )
        if self.raw_m_tables:
            logger.warning(
                "[MQueryParser] %d table(s) look like RAW Power Query M (no embedded SQL) — "
                "the parser cannot extract a source table or detect facts from M syntax, so "
                "these yield 0 views without the M→SQL LLM fallback: %s",
                len(self.raw_m_tables),
                ", ".join(self.raw_m_tables[:20]),
            )


class MQueryParser:
    """Parse MQuery conversion report (JSON or Excel) and extract table structure per table."""

    def parse_json(
        self, json_path: str | list | dict, mquery_expressions: dict | None = None
    ) -> dict[str, TableInfo]:
        """Parse mquery_transpilation JSON — accepts file path, raw list, or JSON string.

        ``mquery_expressions`` (optional) maps ``table_name -> raw Power Query M``
        (as in ``proposed_config.table_mquery_expressions``). When supplied, each
        table's ``TableInfo.native_query_sql`` is filled from its
        ``Value.NativeQuery`` source (S4) so downstream source-SQL emission can use
        the native query verbatim instead of ``SELECT * FROM <source_table>``, which
        loses the query's derived columns and filters. Strictly additive: absent →
        prior behaviour unchanged.
        """
        tables: dict[str, TableInfo] = {}
        diagnostics = _ParseDiagnostics()
        for entry in _load_entries(json_path):
            table_name = entry.get("table_name", "")
            sql = entry.get("transpiled_sql", "")
            if not table_name or not sql:
                continue
            if not _passes_validation(entry.get("validation_passed", ""), sql):
                diagnostics.dropped_validation += 1
                continue
            info = self._entry_info(entry, table_name, sql, mquery_expressions)
            tables[table_name] = info
            # ── Diagnostics: make silent fact/source failures visible ──
            diagnostics.note(table_name, info, sql)
        diagnostics.log(len(tables))
        return tables

    def _entry_info(
        self,
        entry: dict,
        table_name: str,
        sql: str,
        mquery_expressions: dict | None,
    ) -> TableInfo:
        """The table's structure, with what the config generator recorded about it."""
        info = self._parse_sql(table_name, sql)
        whole = entry.get("whole_source") is True and is_read_only_view_body(sql)
        keep_output_aggregates(
            info, sql if whole else extract_native_query_sql(sql) or ""
        )
        info.raw_transpiled_sql = sql
        info.type_changes = [str(n) for n in entry.get("type_changes") or []]
        info.source_refusal = str(entry.get("source_refusal") or "")
        info.source_approximation = str(entry.get("source_approximation") or "")
        info.source_stated_difference = str(entry.get("source_stated_difference") or "")
        if whole:
            _use_source_sql(info, sql)
        elif mquery_expressions:
            _adopt_native_query(info, mquery_expressions.get(table_name))
        return info

    def parse(self, xlsx_path: str) -> dict[str, TableInfo]:
        """Parse MQuery_Conversion_Report.xlsx (requires openpyxl)."""
        import openpyxl

        wb = openpyxl.load_workbook(xlsx_path, data_only=True)
        ws = wb["MQuery Conversion Report"]
        headers = [ws.cell(row=1, column=c).value for c in range(1, ws.max_column + 1)]
        col_idx = {h: i + 1 for i, h in enumerate(headers)}
        tables: dict[str, TableInfo] = {}
        for r in range(2, ws.max_row + 1):
            raw_table_name = ws.cell(row=r, column=col_idx["Table Name"]).value
            status = str(
                ws.cell(row=r, column=col_idx["Validation Passed"]).value or ""
            )
            sql = str(ws.cell(row=r, column=col_idx["Transpiled SQL"]).value or "")
            if not raw_table_name or not sql:
                continue
            if not _passes_validation(status, sql):
                continue
            table_name = str(raw_table_name)
            tables[table_name] = self._parse_sql(table_name, sql)
        return tables

    def _parse_sql(self, table_name: str, sql: str) -> TableInfo:
        """Parse transpiled SQL to extract structure (``mquery_sql_structure``)."""
        # Normalize Power Query M escape tokens BEFORE parsing so they never leak
        # into extracted column/dimension names or the source SQL.
        sql = normalize_m_escapes(sql)
        is_cte = is_cte_query(sql)
        main_sql = final_select(sql) if is_cte else sql
        joined = join_sources(sql)
        agg_cols = aggregate_columns(aggregate_scan_sql(sql, main_sql, is_cte))
        agg_names = {col["name"] for col in agg_cols}
        return TableInfo(
            table_name=table_name,
            source_table=source_table(sql, main_sql),
            aggregate_columns=agg_cols,
            group_by_columns=clean_group_columns(group_by_columns(main_sql, agg_names)),
            calculated_columns=calculated_columns(sql),
            is_fact=len(agg_cols) > 0,
            full_sql=sql,
            dim_source_tables=joined,
            static_filters=static_filters(main_sql, sql_aliases(sql, joined)),
        )
