"""MQuery Parser — extract table structure from transpiled SQL."""

from __future__ import annotations

import json
import logging
import re

from .constants import (
    RE_AGG_COL,
    RE_CALC_COL,
    RE_CASE_AGG,
    RE_COALESCE_AGG,
    RE_FROM_CLAUSE,
    RE_GROUP_BY,
    RE_LEFT_JOIN,
)
from .data_classes import TableInfo
from .m_text_literal import decode_m_escapes, decode_m_text
from .sql_guard import is_read_only_view_body
from .mquery_steps import (
    MStep,
    build_select_clause,
    classify_m_steps,
    steps_after_native_query,
)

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
    mu = m.upper()
    if re.search(r"Table\.FromRows\s*\(\s*Json\.Document\s*\(\s*Binary\.Decompress", m):
        return (
            "inline_const",
            "inline constant table (slicer/selector helper, base64-embedded) — "
            "no warehouse source; correctly skipped",
        )
    if re.search(r"Table\.FromRows\s*\(\s*\{", m):
        return (
            "inline_const",
            "inline constant table (hardcoded literal rows) — "
            "no warehouse source; correctly skipped",
        )
    # (?<!\.) excludes M's dotted standard-library calls (Table.SelectColumns,
    # Table.AddColumns, ...) — DAX never namespaces a function with a leading
    # dot, so a bare match preceded by "." is always M, not the DAX function of
    # the same name. Without this, a Databricks.Catalogs (or any other
    # catalog-nav) source with an ordinary Table.SelectColumns step downstream
    # got mis-classified as 'dax_calc' and short-circuited before ever reaching
    # the 'extractable' branch — an M source with a real physical table lost
    # to a DAX-function-name collision purely because it also selected columns.
    if (
        re.search(
            r"(?<!\.)\b(GENERATESERIES|SUMMARIZECOLUMNS|SUMMARIZE|CALCULATETABLE|"
            r"ADDCOLUMNS|SELECTCOLUMNS|VALUES|CALENDAR|CALENDARAUTO)\s*\(",
            mu,
        )
        or re.match(r"^\s*ROW\s*\(", mu)
        or re.match(r"^\s*\{\s*\(", m)
        or re.search(r"IsParameterQuery\s*=\s*true", m, re.IGNORECASE)
    ):
        return (
            "dax_calc",
            "DAX calculated table / parameter query — computed in-model, "
            "no source SQL exists; correctly skipped",
        )
    if re.search(
        r"\b(Access\.Database|Excel\.Workbook|PowerBI\.Dataflows|Dataflows|"
        r"AnalysisServices\.Database|SharePoint\.|Web\.Contents|Folder\.Files)\b",
        m,
    ):
        return (
            "external",
            "non-warehouse external source (dataflow / file / AAS) — needs a "
            "customer-supplied source-table mapping",
        )
    if re.search(
        r"\b(Value\.NativeQuery|Sql\.Databases?|Spark\.)\b", m
    ) or _CATALOG_NAV_CONNECTORS.search(m):
        # Name the row-level steps the deterministic resolver refused, so the
        # report says why the table has no view instead of a generic gap.
        _, unhandled = classify_m_steps(m)
        steps = [u for u in unhandled if re.search(r"\b(Table|List)\.", u)]
        detail = (
            "; Power Query steps not reproduced in SQL: " + ", ".join(steps[:5])
            if steps
            else ""
        )
        return (
            "extractable",
            "looks extractable (native query / catalog-browsing warehouse "
            "connector) but no source table was resolved — extraction gap, "
            f"investigate{detail}",
        )
    return ("unknown", "unrecognized M source shape")


def strip_m_comments(mquery: str) -> str:
    """Remove M ``//`` line and ``/* */`` block comments, preserving newlines.

    String-literal aware: a ``//`` or ``/*`` INSIDE a double-quoted M string is
    left untouched — critical because a ``Value.NativeQuery(src, "<SQL>")`` source
    carries the whole SQL as a string literal (which may legitimately contain
    ``/``), and that text is exactly what we must keep. M escapes a quote inside a
    string by doubling it (``""``), which this honours.

    Why this matters: a Power BI table migrated off Synapse routinely keeps the old
    ``// Source = Sql.Database(…)`` / ``//… Source{[Schema=…,Item=…]}`` lines as
    disabled comments above the live source. Parsing those as code makes the
    resolver read a stale table (OTC Fact_NPS resolved to the commented
    ``datalake…cust_exp_fact_data_v2`` instead of its real ``Value.NativeQuery``
    source). Stripping first is the generic fix.
    """
    if not mquery or "//" not in mquery and "/*" not in mquery:
        return mquery
    out: list[str] = []
    i, n, in_str = 0, len(mquery), False
    while i < n:
        c = mquery[i]
        if in_str:
            if c == '"':
                if i + 1 < n and mquery[i + 1] == '"':  # "" = escaped quote
                    out.append('""')
                    i += 2
                    continue
                in_str = False
            out.append(c)
            i += 1
            continue
        if c == '"':
            in_str = True
            out.append(c)
            i += 1
            continue
        if c == "/" and i + 1 < n and mquery[i + 1] == "/":
            j = mquery.find("\n", i)
            if j == -1:
                break
            i = j  # keep the newline for the next iteration
            continue
        if c == "/" and i + 1 < n and mquery[i + 1] == "*":
            j = mquery.find("*/", i + 2)
            if j == -1:
                break
            i = j + 2
            continue
        out.append(c)
        i += 1
    return "".join(out)


# Bracket pairs used when scanning M call arguments (parens, records, lists).
_M_OPEN = frozenset("([{")
_M_CLOSE = frozenset(")]}")


def _skip_m_string(s: str, i: int) -> int:
    """Given ``s[i] == '"'``, return the index just past the closing quote.

    Honours M's doubled-quote escape (``""`` is a literal quote, not a terminator).
    """
    n = len(s)
    i += 1
    while i < n:
        if s[i] == '"':
            if i + 1 < n and s[i + 1] == '"':
                i += 2
                continue
            return i + 1
        i += 1
    return n


def _unescape_m_native_sql(sql: str) -> str:
    """Turn a Power Query native-SQL string literal back into plain SQL text.

    M encodes characters as ``#(lf)`` / ``#(cr,lf)`` / ``#(tab)`` / ``#(XXXX)`` and escapes
    embedded double quotes by doubling them (``m_text_literal``). This restores them
    verbatim so the SQL's derived columns, window functions and filters read exactly as
    the author wrote them (the whole point of S4: nothing is discarded)."""
    return decode_m_text(sql)


def extract_native_query_sql(mquery: str) -> str | None:
    """Extract the full SQL from a ``Value.NativeQuery(<src>, "<SQL>", …)`` M source.

    The old path (``extract_source_table``) pulled only the FROM table name out of
    a native query, discarding everything the query actually computes — derived
    columns (``TO_DATE(concat(...)) fiscper_date``), window functions
    (``COUNT(...) OVER (PARTITION BY ...)``), CASE remaps and WHERE filters. Those
    columns/filters exist only inside this SQL, not in any base table, so dropping
    them made the generated view unbuildable. This returns the embedded SQL
    verbatim (M escapes un-done) so it can be used as the view's source directly.

    Returns ``None`` when the M has no ``Value.NativeQuery`` or the string argument
    can't be located — the caller then falls back to ``source_table``. Generic:
    argument-boundary aware (brackets + string literals), so the connector's own
    quoted host/catalog arguments and the record commas inside
    ``{[Name="…",Kind="Database"]}`` never fool the SQL-argument scan.
    """
    if not mquery or not isinstance(mquery, str):
        return None
    m = strip_m_comments(mquery)
    idx = m.find("Value.NativeQuery")
    if idx < 0:
        return None
    p = m.find("(", idx)
    if p < 0:
        return None
    # Walk the first argument (the connector source expression) to the top-level
    # comma that begins the SQL string argument. Track all bracket kinds + strings.
    i, depth, n = p + 1, 1, len(m)
    found_comma = False
    while i < n:
        c = m[i]
        if c == '"':
            i = _skip_m_string(m, i)
            continue
        if c in _M_OPEN:
            depth += 1
        elif c in _M_CLOSE:
            depth -= 1
            if depth == 0:
                return None  # closed NativeQuery before any SQL arg
        elif c == "," and depth == 1:
            i += 1
            found_comma = True
            break
        i += 1
    if not found_comma:
        return None
    while i < n and m[i].isspace():
        i += 1
    if i >= n or m[i] != '"':
        return None
    start = i
    end = _skip_m_string(m, i)
    sql = _unescape_m_native_sql(m[start + 1 : end - 1]).strip()
    return sql or None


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
    if expressions:
        from .mquery_let_evaluator import (
            extract_parameter_defaults,
            resolve_via_let_evaluation,
        )

        _params = extract_parameter_defaults(expressions)
        if _params:
            _resolved_sql = resolve_via_let_evaluation(mquery, _params)
            if _resolved_sql:
                _fm = re.search(
                    r"\bFROM\s+((?:`[^`]+`|[A-Za-z_]\w*)"
                    r"(?:\.(?:`[^`]+`|[A-Za-z_]\w*)){2})",
                    _resolved_sql,
                    re.IGNORECASE,
                )
                if _fm:
                    _parts = _FQN_RE.match(_fm.group(1))
                    if _parts:
                        return ".".join(_unquote(p) for p in _parts.groups())

    category, _ = classify_mquery_source(mquery)
    if category != "extractable":
        return None
    m = mquery

    # 1. Databricks.Catalogs(...){[Name="cat"]}[Data]{[Name="sch"]}[Data]{[Name="tbl"]}[Data]
    fqn = _databricks_navigation_fqn(m)
    if fqn:
        return fqn

    # 2. Value.NativeQuery(<src>, "… FROM cat.sch.tbl …") — pull the first FROM target.
    if re.search(r"\bValue\.NativeQuery\b", m):
        fm = re.search(
            r"\bFROM\s+((?:`[^`]+`|[A-Za-z_]\w*)" r"(?:\.(?:`[^`]+`|[A-Za-z_]\w*)){2})",
            m,
            re.IGNORECASE,
        )
        if fm:
            parts = _FQN_RE.match(fm.group(1))
            if parts:
                return ".".join(_unquote(p) for p in parts.groups())

    # 3. Sql.Database(server, db){[Schema="s", Item="t"]} — db.schema.table.
    fqn = _sql_database_navigation_fqn(m)
    if fqn:
        return fqn

    # 4. Last resort: a bare qualified 3-level name literal anywhere in the M.
    bare = _FQN_RE.search(m)
    if bare:
        return ".".join(_unquote(p) for p in bare.groups())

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


def _quote_sql_ident(name: str) -> str:
    """Backtick-quote a SQL identifier unless it's already a plain token.

    ``extract_source_table`` returns the FQN un-quoted (existing callers use it
    as a plain dotted config value, e.g. ``join_key_map[dim].source_table``),
    but a catalog/schema/column name containing a space or other special
    character (M's connector nav routinely surfaces these, e.g. a catalog
    literally named ``Databricks Data Catalog``) is not valid unquoted SQL —
    ``resolve_mquery_to_sql`` must quote it before it lands in a FROM/SELECT.
    """
    if re.fullmatch(r"[A-Za-z_]\w*", name):
        return name
    return "`" + name.replace("`", "``") + "`"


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
    fqn_quoted = ".".join(_quote_sql_ident(p) for p in fqn.split("."))
    return f"SELECT {select_clause} FROM {fqn_quoted}"  # columns and FQN parts all back-quoted — nosemgrep: tmp.databricks.sql-injection.fstring-select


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


def _keep_output_aggregates(info: TableInfo, native_sql: str) -> None:
    """Drop aggregate columns a native query computes only inside a CTE.

    ``WITH a AS (SELECT SUM(kbi_value) AS value ...) SELECT ... AS result FROM a`` has no
    ``value`` column: a base measure ``SUM(source.value)`` on it cannot deploy.
    """
    from .join_columns import native_output_columns

    columns = native_output_columns(native_sql) if native_sql else None
    if columns:
        info.aggregate_columns = [
            a
            for a in info.aggregate_columns
            if str(a.get("name", "")).lower() in columns
        ]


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
        if isinstance(json_path, (list, dict)):
            entries = json_path
        elif isinstance(json_path, str):
            stripped = json_path.strip()
            if stripped.startswith(("{", "[")):
                entries = json.loads(stripped)
            else:
                with open(json_path) as f:
                    entries = json.load(f)
        else:
            entries = json_path
        tables: dict[str, TableInfo] = {}
        dropped_validation = 0
        raw_m_tables: list[str] = []
        pbi_only_tables: list[str] = []
        non_fact_tables: list[str] = []
        for entry in entries:
            table_name = entry.get("table_name", "")
            sql = entry.get("transpiled_sql", "")
            status = entry.get("validation_passed", "")
            if not table_name or not sql:
                continue
            if not isinstance(status, str) or not status.startswith("Yes"):
                if not ("SUM(" in sql.upper() and "GROUP BY" in sql.upper()):
                    dropped_validation += 1
                    continue
            info = self._parse_sql(table_name, sql)
            whole = entry.get("whole_source") is True and is_read_only_view_body(sql)
            _keep_output_aggregates(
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
                raw_m = mquery_expressions.get(table_name)
                if raw_m:
                    native_sql = extract_native_query_sql(raw_m)
                    if native_sql:
                        info.native_query_sql = native_sql
            tables[table_name] = info
            # ── Diagnostics: make silent fact/source failures visible ──
            if not info.is_fact:
                non_fact_tables.append(table_name)
                if looks_like_raw_mquery(sql):
                    if _is_pbi_only(sql):
                        pbi_only_tables.append(table_name)
                    else:
                        raw_m_tables.append(table_name)

        if dropped_validation:
            logger.warning(
                "[MQueryParser] Dropped %d entr(ies) with validation_passed != 'Yes' "
                "(and no SUM+GROUP BY). These tables cannot become UC views.",
                dropped_validation,
            )
        if non_fact_tables:
            logger.info(
                "[MQueryParser] %d/%d parsed table(s) are NOT facts (no aggregate columns) "
                "and will be skipped for view generation: %s",
                len(non_fact_tables),
                len(tables),
                ", ".join(non_fact_tables[:20]),
            )
        if pbi_only_tables:
            logger.info(
                "[MQueryParser] %d Power BI-only table(s) (rows in the model, Excel, "
                "SharePoint, web): no warehouse source by nature; the source layer reads "
                "embedded rows, the others need their ingestion task: %s",
                len(pbi_only_tables),
                ", ".join(pbi_only_tables[:20]),
            )
        if raw_m_tables:
            logger.warning(
                "[MQueryParser] %d table(s) look like RAW Power Query M (no embedded SQL) — "
                "the parser cannot extract a source table or detect facts from M syntax, so "
                "these yield 0 views without the M→SQL LLM fallback: %s",
                len(raw_m_tables),
                ", ".join(raw_m_tables[:20]),
            )
        return tables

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
            table_name = str(raw_table_name)
            if not isinstance(status, str) or not status.startswith("Yes"):
                if not ("SUM(" in sql.upper() and "GROUP BY" in sql.upper()):
                    continue
            info = self._parse_sql(table_name, sql)
            tables[table_name] = info
        return tables

    def _parse_sql(self, table_name: str, sql: str) -> TableInfo:
        """Parse transpiled SQL to extract structure."""
        # Normalize Power Query M escape tokens BEFORE parsing so they never leak
        # into extracted column/dimension names or the source SQL:
        # the #(...) character escapes (m_text_literal) and doubled-quote literals ("" .. "").
        sql = decode_m_escapes(sql)
        sql = re.sub(r'""([^"]*)""', r"'\1'", sql)
        is_cte = sql.strip().upper().startswith("CREATE") and "WITH " in sql.upper()
        main_sql = self._extract_final_select(sql) if is_cte else sql

        # Extract source table from FROM clause
        source_table = ""
        all_from = list(RE_FROM_CLAUSE.finditer(sql))
        main_from = list(RE_FROM_CLAUSE.finditer(main_sql))
        if main_from:
            for m in main_from:
                if "." in m.group(1):
                    source_table = m.group(1)
                    break
        if not source_table and all_from:
            for m in all_from:
                if "." in m.group(1):
                    source_table = m.group(1)
                    break

        # Extract JOIN tables
        dim_source_tables: dict[str, str] = {}
        for m in RE_LEFT_JOIN.finditer(sql):
            join_table = m.group(1)
            join_alias = m.group(2)
            if "." in join_table:
                dim_source_tables[join_alias] = join_table

        # Collect ALL SQL aliases for filter rewriting
        all_sql_aliases: set[str] = set(dim_source_tables.keys())
        for m_from in re.finditer(
            r"\bFROM\s+[\w.]+\s+(?:AS\s+)?(\w+)", sql, re.IGNORECASE
        ):
            all_sql_aliases.add(m_from.group(1))
        for m_join in re.finditer(
            r"\bJOIN\s+[\w.]+\s+(?:AS\s+)?(\w+)\s+ON\b", sql, re.IGNORECASE
        ):
            all_sql_aliases.add(m_join.group(1))

        # Extract aggregate columns
        agg_scan_sql = main_sql
        if is_cte and not RE_AGG_COL.search(main_sql):
            agg_scan_sql = sql

        agg_cols = []
        seen_agg_names: set[str] = set()
        for m in RE_AGG_COL.finditer(agg_scan_sql):
            source_col = m.group(1)
            alias = m.group(2)
            if alias not in seen_agg_names:
                agg_cols.append({"name": alias, "source_col": source_col})
                seen_agg_names.add(alias)

        for m in RE_COALESCE_AGG.finditer(agg_scan_sql):
            alias = m.group(3)
            if alias not in seen_agg_names:
                expr = f"COALESCE(SUM(source.{m.group(1)}), 0) - COALESCE(SUM(source.{m.group(2)}), 0)"
                agg_cols.append({"name": alias, "source_col": alias, "expr": expr})
                seen_agg_names.add(alias)

        for m in RE_CASE_AGG.finditer(agg_scan_sql):
            alias = m.group(1)
            if alias not in seen_agg_names:
                full_match = m.group(0)
                agg_cols.append(
                    {
                        "name": alias,
                        "source_col": alias,
                        "expr": full_match.rsplit(" AS ", 1)[0].strip(),
                    }
                )
                seen_agg_names.add(alias)

        # Extract GROUP BY
        group_cols = []
        gb_match = RE_GROUP_BY.search(main_sql)
        if gb_match:
            gb_text = gb_match.group(1).strip()
            if gb_text.upper() == "ALL":
                group_cols = self._infer_group_by_all(main_sql, seen_agg_names)
            else:
                for col in gb_text.split(","):
                    col = col.strip().rstrip(",")
                    if col:
                        if "." in col:
                            col = col.split(".")[-1]
                        group_cols.append(col)

        # Clean group cols
        _valid_ident = re.compile(r"^[a-zA-Z_]\w*$")
        seen_dims: set[str] = set()
        clean_cols: list[str] = []
        for c in group_cols:
            if _valid_ident.match(c) and c not in seen_dims:
                seen_dims.add(c)
                clean_cols.append(c)
        _base_col_names = set(clean_cols)
        filtered_cols = []
        for c in clean_cols:
            m_suffix = re.match(r"^(.+?)(\d)$", c)
            if m_suffix and m_suffix.group(1) in _base_col_names:
                continue
            filtered_cols.append(c)
        group_cols = filtered_cols

        # Extract WHERE conditions
        static_filters: list[str] = []
        where_match = re.search(
            r"\bWHERE\b\s+(.*?)(?:\bGROUP\s+BY\b|\bORDER\s+BY\b|\bHAVING\b|$)",
            main_sql,
            re.IGNORECASE | re.DOTALL,
        )
        if where_match:
            where_text = where_match.group(1).strip()
            conditions = self._split_where_conditions(where_text)
            for cond in conditions:
                cond = cond.strip()
                if not cond:
                    continue
                if re.search(r"[:$]\{?\w+\}?", cond):
                    continue
                if re.search(r"\bCASE\b", cond, re.IGNORECASE):
                    case_count = len(re.findall(r"\bCASE\b", cond, re.IGNORECASE))
                    end_count = len(re.findall(r"\bEND\b", cond, re.IGNORECASE))
                    if case_count > end_count:
                        continue
                single_quotes = cond.count("'")
                if single_quotes % 2 != 0:
                    continue
                if (
                    not re.search(r"[a-zA-Z_]\w*\s*[=<>!]", cond)
                    and "IN" not in cond.upper()
                ):
                    continue
                for alias in all_sql_aliases:
                    cond = re.sub(rf"\b{re.escape(alias)}\.(\w+)", r"source.\1", cond)
                cond = re.sub(r"\b[a-z]\d*\.(\w+)", r"source.\1", cond)
                static_filters.append(cond)

        # Extract calculated columns
        calc_cols = []
        in_calc_section = False
        for line in sql.split("\n"):
            if "-- Calculated Columns" in line:
                in_calc_section = True
                continue
            if in_calc_section:
                cm = RE_CALC_COL.match(line)
                if cm:
                    expr = cm.group(1).strip().rstrip(",")
                    name = cm.group(2)
                    calc_cols.append({"name": name, "expr": expr})
                elif line.strip().startswith("FROM") or line.strip().startswith(
                    "WHERE"
                ):
                    in_calc_section = False

        is_fact = len(agg_cols) > 0
        return TableInfo(
            table_name=table_name,
            source_table=source_table,
            aggregate_columns=agg_cols,
            group_by_columns=group_cols,
            calculated_columns=calc_cols,
            is_fact=is_fact,
            full_sql=sql,
            dim_source_tables=dim_source_tables,
            static_filters=static_filters,
        )

    def _extract_final_select(self, sql: str) -> str:
        """For CTE queries, extract the first top-level SELECT after CTEs."""
        lines = sql.split("\n")
        first_select_idx = -1
        in_paren_depth = 0
        for i, line in enumerate(lines):
            stripped = line.strip()
            in_paren_depth += stripped.count("(") - stripped.count(")")
            if stripped.upper().startswith("SELECT") and in_paren_depth <= 0:
                first_select_idx = i
                break
        if first_select_idx > 0:
            return "\n".join(lines[first_select_idx:])
        return sql

    @staticmethod
    def _split_where_conditions(where_text: str) -> list[str]:
        """Split WHERE clause on top-level AND, respecting parentheses."""
        conditions: list[str] = []
        depth = 0
        current: list[str] = []
        for token in re.split(r"\b(AND)\b", where_text, flags=re.IGNORECASE):
            if token.upper() == "AND" and depth == 0:
                conditions.append(" ".join(current).strip())
                current = []
            else:
                depth += token.count("(") - token.count(")")
                current.append(token)
        if current:
            conditions.append(" ".join(current).strip())
        return conditions

    def _infer_group_by_all(self, sql: str, agg_names: set[str]) -> list[str]:
        """For GROUP BY ALL, infer dimensions from SELECT columns that aren't aggregates."""
        union_match = re.search(r"\bUNION\s+(?:ALL\s+)?SELECT\b", sql, re.IGNORECASE)
        if union_match:
            sql = sql[: union_match.start()]
        cols: list[str] = []
        select_match = re.search(r"SELECT\s+([\s\S]+?)\s+FROM\s+", sql, re.IGNORECASE)
        if not select_match:
            return cols
        select_block = select_match.group(1)
        column_exprs = self._split_select_columns(select_block)
        for expr in column_exprs:
            expr = expr.strip()
            if not expr:
                continue
            if re.match(r"(?:sum|count|avg|min|max)\s*\(", expr, re.IGNORECASE):
                continue
            if "COALESCE(SUM" in expr.upper():
                continue
            if "-- Calculated" in expr:
                continue
            as_match = re.search(r"\bAS\s+`?(\w+)`?\s*$", expr, re.IGNORECASE)
            if as_match:
                name = as_match.group(1)
            else:
                name = expr.split(".")[-1].strip().rstrip(",")
            if name and name not in agg_names and re.match(r"^[a-zA-Z_]\w*$", name):
                cols.append(name)
        return cols

    def _split_select_columns(self, text: str) -> list[str]:
        """Split SELECT column list on commas, respecting parentheses."""
        parts = []
        depth = 0
        current = []
        for ch in text:
            if ch == "(":
                depth += 1
                current.append(ch)
            elif ch == ")":
                depth -= 1
                current.append(ch)
            elif ch == "," and depth == 0:
                parts.append("".join(current))
                current = []
            else:
                current.append(ch)
        if current:
            parts.append("".join(current))
        return parts
