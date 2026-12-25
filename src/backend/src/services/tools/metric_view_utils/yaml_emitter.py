"""YAML Emitter — generate UC Metric View YAML from MetricViewSpec.

Exact port of emit_yaml() from the monolith generate_metric_views.py
(lines 4570-5038) plus its helper functions (_yaml_scalar, _yaml_val,
_yaml_needs_quoting, _clean_filter_prefixes).

The scalar formatting lives in ``yaml_scalars``, the measure comment
annotations in ``yaml_annotations`` and the per-bucket measure blocks in
``yaml_measure_render``; they are re-exported here so existing imports keep
resolving against this module.
"""

from __future__ import annotations

import copy
import logging
import re
from typing import TypedDict, Unpack

from .data_classes import MetricViewSpec, TranslationResult
from .join_alias_collisions import unshadow_join_aliases
from .join_columns import missing_join_columns
from .measure_column_binding import bind_measure_columns, rewrite_cross_table_refs
from .metadata_generator import MetadataGenerator
from .placeholder_sql import placeholder_reason
from .slicer_parameter_yaml import insert_parameter_block
from .source_columns import rebind_dropped_join_columns
from .sql_guard import SIDE_EFFECT_FUNCTIONS
from .utils import spark_sql_compat
from .yaml_annotations import _MAX_EXPLANATION as _MAX_EXPLANATION
from .yaml_annotations import _categorize_untranslatable as _categorize_untranslatable
from .yaml_annotations import (
    _indirect_visual_usage_suffix as _indirect_visual_usage_suffix,
)
from .yaml_annotations import _provenance_suffix as _provenance_suffix
from .yaml_annotations import _usage_suffix as _usage_suffix
from .yaml_annotations import _visual_usage_suffix as _visual_usage_suffix
from .yaml_dimensions import finish_dimensions, render_dimensions
from .yaml_known_columns import drop_phantom_dimensions
from .yaml_known_columns import known_source_columns as _known_source_columns
from .yaml_known_columns import unknown_column_refs
from .yaml_measure_references import (
    drop_dangling_measure_refs,
    drop_undeclared_alias_measures,
    spell_spec_columns,
)
from .yaml_measure_render import (
    render_measure_sections,
    render_untranslatable_comments,
)
from .yaml_scalars import _yaml_needs_quoting as _yaml_needs_quoting
from .yaml_scalars import (
    _yaml_scalar,
)
from .yaml_scalars import _yaml_val as _yaml_val
from .yaml_scalars import is_pbi_auto_date_table as _is_pbi_auto_date_table
from .yaml_scalars import (
    uc_yaml_name,
)

logger = logging.getLogger(__name__)


# ─── SQL injection prevention ────────────────────────────────────────────────


def _check_dangerous_sql(expr: str) -> bool:
    """Check if a SQL expression contains dangerous patterns.

    Returns True if the expression is SAFE, False if dangerous.
    """
    if not expr:
        return True
    # Check for SQL injection patterns
    _DANGEROUS_PATTERNS = re.compile(
        r"(?:"
        r"\b(?:DROP\s+TABLE|DROP\s+VIEW|DROP\s+SCHEMA|DROP\s+DATABASE|"
        r"DELETE\s+FROM|TRUNCATE\s+TABLE|ALTER\s+TABLE|"
        r"INSERT\s+INTO|UPDATE\s+\w+\s+SET|"
        r"GRANT\s+|REVOKE\s+|CREATE\s+USER|xp_cmdshell|"
        # A measure expression must never define objects — block CREATE DDL too.
        r"CREATE\s+(?:OR\s+REPLACE\s+)?(?:TABLE|VIEW|FUNCTION|SCHEMA|DATABASE))\b"
        r"|\bEXEC\s*\(|\bEXECUTE\s*\("
        r"|;\s*(?:DROP|DELETE|INSERT|UPDATE|CREATE|ALTER|GRANT|REVOKE)\b"
        # Dollar-quote delimiter — would break out of a $$...$$ quoted DDL body.
        r"|\$\$" r"|\bUNION\s+SELECT\s+.*\bFROM\s+information_schema\b"
        # A measure never calls a model, the network, files or the JVM.
        r"|" + SIDE_EFFECT_FUNCTIONS + r")",
        re.IGNORECASE,
    )
    return not _DANGEROUS_PATTERNS.search(expr)


# ─── Metadata limits check ───────────────────────────────────────────────────


def _check_metadata_limits(spec: MetricViewSpec) -> list[str]:
    """Check UC Metric View metadata limits. Returns list of warnings."""
    warnings: list[str] = []
    MAX_MEASURES = 500
    MAX_DIMENSIONS = 200
    MAX_JOINS = 50
    MAX_COMMENT_LENGTH = 4000
    MAX_EXPR_LENGTH = 4000

    if len(spec.measures) > MAX_MEASURES:
        warnings.append(f"Too many measures: {len(spec.measures)} > {MAX_MEASURES}")
    if len(spec.dimensions) > MAX_DIMENSIONS:
        warnings.append(
            f"Too many dimensions: {len(spec.dimensions)} > {MAX_DIMENSIONS}"
        )
    if len(spec.joins) > MAX_JOINS:
        warnings.append(f"Too many joins: {len(spec.joins)} > {MAX_JOINS}")
    if spec.comment and len(spec.comment) > MAX_COMMENT_LENGTH:
        warnings.append(f"Comment too long: {len(spec.comment)} > {MAX_COMMENT_LENGTH}")
    warnings.extend(
        f"Expression too long for {m.measure_name}: {len(m.sql_expr)} > {MAX_EXPR_LENGTH}"
        for m in spec.measures
        if m.sql_expr and len(m.sql_expr) > MAX_EXPR_LENGTH
    )
    return warnings


# Unity Catalog rejects a view/column COMMENT longer than 4000 chars, so the
# emitted comment must fit even when provenance/usage annotations make it long.
_UC_MAX_COMMENT_LENGTH = 4000


def _fit_comment(comment: str) -> str:
    """Truncate a comment to Unity Catalog's 4000-char limit so deploy succeeds.

    The metadata lint only WARNS about an over-long comment; this is what makes it
    deployable. Cuts on a line boundary where possible and appends a marker so a
    reviewer knows the comment was shortened (the full provenance still lives in
    the migration report).
    """
    if not comment or len(comment) <= _UC_MAX_COMMENT_LENGTH:
        return comment
    marker = "\n… [truncated to fit Unity Catalog's 4000-char comment limit]"
    budget = _UC_MAX_COMMENT_LENGTH - len(marker)
    head = comment[:budget]
    nl = head.rfind("\n")
    if nl > budget - 400:  # prefer a clean line break when one is close to the end
        head = head[:nl]
    return head.rstrip() + marker


# ─── FILTER prefix cleaning ──────────────────────────────────────────────────


def _clean_filter_prefixes(
    expr: str,
    fact_table_key: str,
    valid_join_aliases: set[str] | None = None,
    fact_join_map: dict | None = None,
) -> str:
    """Strip/rewrite table-name prefixes in FILTER clauses for UC Metric View compatibility.

    UC MV FILTER uses bare column names for source-table columns and join-alias
    prefixes for cross-table columns.  Rewrites inside FILTER (WHERE ...) only:
      - 'source.col'             -> 'col'       (source prefix stripped)
      - 'fact_table_name.col'    -> 'col'       (current PBI table stripped)
      - 'other_pbi_table.col'    -> 'alias.col' (cross-table -> join alias)
      - 'unknown_prefix.col'     -> 'col'       (any unrecognised prefix stripped)
    """
    _valid = valid_join_aliases or set()
    _fjm = fact_join_map or {}
    # Prefixes to strip entirely (-> bare column name)
    strip_prefixes = {"source"}
    if fact_table_key:
        strip_prefixes.add(fact_table_key.lower())

    # Build rewrite map: lowered PBI table name -> join alias (for cross-table refs)
    pbi_to_alias: dict[str, str] = {}
    for pbi_name, cfg in _fjm.items():
        low = pbi_name.lower()
        if low not in strip_prefixes:
            pbi_to_alias[low] = cfg["alias"]

    # Process each FILTER clause independently
    def _strip_in_filter(m: re.Match[str]) -> str:
        filter_body = m.group(1)
        # 1. Strip source-table prefixes -> bare column names
        for pfx in strip_prefixes:
            filter_body = re.sub(rf"\b{re.escape(pfx)}\.(\w+)", r"\1", filter_body)
        # 2. Rewrite known cross-table PBI names -> join aliases
        for pbi_low, alias in pbi_to_alias.items():
            filter_body = re.sub(
                rf"\b{re.escape(pbi_low)}\.(\w+)", rf"{alias}.\1", filter_body
            )
        # 3. Keep prefixes that are valid join aliases or unknown (for later validation).
        # Only strip prefixes that were explicitly in strip_prefixes (already handled above).
        # Unknown prefixes like dim_wkctr.col are left as-is so join-alias validation can catch them.
        pass  # no further prefix stripping — unknown prefixes preserved
        # 4. Deduplicate identical AND conditions
        parts = [p.strip() for p in filter_body.split(" AND ")]
        seen: list[str] = []
        seen_norm: set[str] = set()
        for p in parts:
            norm = p.replace(" ", "")
            if norm not in seen_norm:
                seen.append(p)
                seen_norm.add(norm)
        filter_body = " AND ".join(seen)
        return f"FILTER (WHERE {filter_body})"  # de-duplicates predicates already in expr — nosemgrep: tmp.databricks.sql-injection.fstring-where

    return re.sub(r"FILTER\s*\(WHERE\s+(.*?)\)", _strip_in_filter, expr)


def _drop_unusable_joins(spec: MetricViewSpec, known_missing: set) -> None:
    """Drop joins that cannot deploy (a known-missing table, a Power BI auto date
    table) and repeated join names, then every dimension that reads a dropped
    join. Measures on a dropped join are dropped later, with the other undeclared
    aliases."""
    if not spec.joins:
        return
    dropped: set[str] = set()
    seen: set[str] = set()
    valid_joins = []
    for j in spec.joins:
        tbl_short = j["source"].split(".")[-1] if "." in j["source"] else j["source"]
        if tbl_short in known_missing or _is_pbi_auto_date_table(tbl_short):
            dropped.add(j["name"])
            continue
        missing = missing_join_columns(
            str(j.get("join_on") or j.get("on") or ""),
            (
                [*spec.fact_columns, *spec.derived_source_columns]
                if spec.fact_columns
                else []
            ),
        )
        if missing:
            dropped.add(j["name"])
            spec.comment += (
                f"\nJoin {j['name']} dropped: the source has no column "
                f"{', '.join(missing)} (in Power BI a computed column)."
            )
            continue
        # Drop duplicate join names (CORRECTNESS: a repeated join alias is
        # invalid YAML — e.g. dim_plant emitted twice from two detectors).
        # Keep the first; later same-name joins are the redundant repeats.
        if j["name"] in seen:
            continue
        seen.add(j["name"])
        valid_joins.append(j)
    spec.joins = valid_joins
    if dropped:
        dropped_ref = re.compile(
            r"\b(" + "|".join(map(re.escape, sorted(dropped))) + r")\."
        )
        own = {c.lower() for c in spec.fact_columns}
        for d in spec.dimensions:
            # A dimension of a dropped join whose column the fact itself has (a fiscper
            # read through the calendar) reads the fact's column instead of vanishing.
            # Whatever wraps the column stays (the period key of a prior-year window is
            # TRY_CAST(<calendar>.fiscper AS INT)).
            rebound = rebind_dropped_join_columns(
                str(d.get("expr") or ""), dropped, own
            )
            if rebound:
                d["expr"] = rebound
        spec.dimensions = [
            d
            for d in spec.dimensions
            if not dropped_ref.search(str(d.get("expr") or ""))
        ]


def _settle_joins(
    spec: MetricViewSpec, known_missing: set, fact_join_map: dict
) -> dict:
    """The joins that deploy (``_drop_unusable_joins``), none of them named like a dimension
    (``join_alias_collisions``). Returns the fact-join map under the joins' final names.
    """
    _drop_unusable_joins(spec, known_missing)
    return unshadow_join_aliases(spec, fact_join_map)


def _drop_unknown_filter_columns(
    spec: MetricViewSpec,
    measure_lists: tuple[list[TranslationResult], ...],
    known_source_cols: set[str],
) -> None:
    """Drop a measure whose FILTER clause names a column that neither the source nor a
    joined table has (checked after the FILTER prefixes are stripped)."""
    _join_cols_fv: set[str] = set()
    if spec.joins:
        for j in spec.joins:
            on_clause = j.get("join_on") or j.get("on") or ""
            _join_cols_fv.update(re.findall(r"\w+\.(\w+)", str(on_clause)))
    _all_known_filter_cols = known_source_cols | _join_cols_fv
    for measure_list in measure_lists:
        drop_idx = []
        for i, m in enumerate(measure_list):
            if m.sql_expr and "FILTER" in m.sql_expr:
                for fc_m in re.finditer(r"FILTER\s*\(WHERE\s+([^)]+)\)", m.sql_expr):
                    filter_body = fc_m.group(1)
                    bare_in_filter = set(
                        re.findall(
                            r"(?<!\.)(?<!\w)\b([a-z_]\w*)\s*(?:=|<>|!=|IN\b|<|>|<=|>=|LIKE\b)",
                            filter_body,
                        )
                    )
                    _SQL_KW_FV = {
                        "AND",
                        "OR",
                        "NOT",
                        "IN",
                        "IS",
                        "NULL",
                        "BETWEEN",
                        "LIKE",
                        "TRUE",
                        "FALSE",
                    }
                    bare_in_filter = {
                        c for c in bare_in_filter if c.upper() not in _SQL_KW_FV
                    }
                    unknown_filter_cols = bare_in_filter - _all_known_filter_cols
                    if unknown_filter_cols:
                        m.is_translatable = False
                        m.skip_reason = (
                            f"FILTER references unknown columns: "
                            f"{unknown_filter_cols}"
                        )
                        m.sql_expr = None
                        spec.untranslatable.append(m)
                        drop_idx.append(i)
                        break
        for i in reversed(drop_idx):
            measure_list.pop(i)


def _drop_unemittable_measures(
    spec: MetricViewSpec, measure_lists: tuple[list[TranslationResult], ...]
) -> None:
    """Move to the untranslated list each measure whose SQL must not be emitted: a dangerous
    pattern (security), or a placeholder ("TODO: ...", "/* UNRESOLVED */", placeholder_sql),
    which is a gap and never part of a view. The MEASURE() cascade drops what reads them.
    """
    for measure_list in measure_lists:
        for m in list(measure_list):
            if not m.sql_expr:
                continue
            if not _check_dangerous_sql(m.sql_expr):
                logger.warning(
                    f"[SECURITY] Dangerous SQL detected in {m.measure_name}: {m.sql_expr[:100]}"
                )
                reason = "Blocked: dangerous SQL pattern detected"
            else:
                reason = placeholder_reason(m.sql_expr)
                if not reason:
                    continue
            m.is_translatable, m.skip_reason, m.sql_expr = False, reason, None
            spec.untranslatable.append(m)
            measure_list.remove(m)


def _record_dropped(spec: MetricViewSpec, dropped: dict[str, str] | None) -> None:
    """Name, in ``dropped``, each measure the writer took out of the view and why."""
    if dropped is None:
        return
    for measure in spec.untranslatable:
        if measure.measure_name and measure.skip_reason:
            dropped.setdefault(measure.measure_name, str(measure.skip_reason))


class EmitOptions(TypedDict, total=False):
    """The optional keyword inputs of ``emit_yaml``; each defaults to none."""

    measure_metadata: dict | None
    dimension_metadata: dict | None
    dimension_order: list[str] | None
    column_alias_map: dict | None
    known_missing_tables: set | None
    fact_join_map: dict | None
    percentage_multiplier_patterns: list[str] | None
    budget_suffix: str | None
    pbi_format_strings: dict[str, str] | None
    findings: list | None
    dropped: dict[str, str] | None


_EMIT_OPTION_NAMES = EmitOptions.__optional_keys__

# The buckets a measure is emitted in: (base, DAX-translated, SWITCH decomposition,
# implicit visual column).
_Buckets = tuple[
    list[TranslationResult],
    list[TranslationResult],
    list[TranslationResult],
    list[TranslationResult],
]

_OWN_SECTION_CATEGORIES = ("base", "switch_decomposition", "implicit_visual_column")


def _catalog_schema(source_table: str) -> tuple[str, str]:
    """The catalog and schema of a qualified source table ("" for an unqualified one)."""
    parts = source_table.split(".")
    if len(parts) >= 2:
        return parts[0], parts[1]
    return "", ""


def _guard_source(spec: MetricViewSpec, catalog: str, schema: str) -> None:
    """Make the source filter Spark SQL and drop a dangerous inline source SQL."""
    # Apply T-SQL -> Spark SQL compatibility to source_filter BEFORE emitting YAML
    if spec.source_filter:
        spec.source_filter = spark_sql_compat(spec.source_filter, catalog, schema)

    # SEC #6: dangerous-SQL check on the inline source_sql BEFORE it is emitted
    # into the view body (defense-in-depth for non-deployer consumers that render
    # the YAML without the deployer's whole-document scan). source_sql originates
    # from transpiled/native-query M — a crafted Value.NativeQuery could embed
    # DROP/GRANT/stacked statements. On hit, drop the inline SQL (falls back to the
    # plain source_table below) rather than emit a dangerous body.
    # NOTE: _check_dangerous_sql returns True when SAFE — drop when NOT safe.
    if spec.source_sql and not _check_dangerous_sql(spec.source_sql):
        logger.warning(
            f"[SECURITY] Dangerous SQL in source_sql for {getattr(spec, 'view_name', '?')} "
            f"— dropping inline source, falling back to source_table."
        )
        spec.source_sql = ""


def _render_header(lines: list[str], spec: MetricViewSpec) -> None:
    """Append the version, the source (inline SQL, or the table and its filter) and the
    view comment."""
    lines.append("version: '1.1'")
    lines.append("")
    if spec.source_sql:
        lines.append("source: |-")
        lines.extend(f"  {sql_line}" for sql_line in spec.source_sql.split("\n"))
    else:
        lines.append(f"source: {_yaml_scalar(uc_yaml_name(spec.source_table))}")
        if spec.source_filter:
            lines.append(f"filter: {_yaml_scalar(spec.source_filter, indent=0)}")
    lines.append("")
    lines.append("comment: |-")
    lines.extend(
        f"  {comment_line}" for comment_line in _fit_comment(spec.comment).split("\n")
    )


def _expand_calc_columns(on_clause: str, calc_col_exprs: dict[str, str]) -> str:
    """Expand calculated column refs in an ON clause (e.g. source.plant_workcenter_key
    -> CONCAT(source.plant, '/', source.workcenter))."""
    for calc_name, calc_expr in calc_col_exprs.items():
        on_clause = re.sub(rf"\bsource\.{re.escape(calc_name)}\b", calc_expr, on_clause)
    return on_clause


def _render_joins(lines: list[str], spec: MetricViewSpec) -> None:
    """Append the ``joins:`` block (nothing when there are none)."""
    # Build calculated-column expansion map: source.<calc_name> -> actual expression
    # e.g. source.plant_workcenter_key -> CONCAT(source.plant, '/', source.workcenter)
    calc_col_exprs = {
        d["name"]: d["expr"]
        for d in spec.dimensions
        if d.get("comment", "").startswith("Calculated:")
    }
    if not spec.joins:
        return
    lines.append("")
    lines.append("# \u2500\u2500\u2500 Joins " + "\u2500" * 68)
    lines.append("")
    lines.append("joins:")
    for j in spec.joins:
        lines.append(f'  - name: {j["name"]}')
        lines.append(f'    source: {_yaml_scalar(uc_yaml_name(j["source"]), indent=4)}')
        on_str = _expand_calc_columns(
            str(j.get("join_on") or j.get("on") or ""), calc_col_exprs
        )
        # YAML 1.1 treats bare 'on' as boolean True — must quote the key
        lines.append(f'    "on": {_yaml_scalar(on_str, indent=4)}')
        if j.get("join_type"):
            lines.append(f'    type: {j["join_type"]}')


def _bucket_measures(measures: list[TranslationResult]) -> _Buckets:
    """Split the measures into the sections they are emitted in."""
    base_measures = [m for m in measures if m.category == "base"]
    dax_measures = [m for m in measures if m.category not in _OWN_SECTION_CATEGORIES]
    switch_measures = [m for m in measures if m.category == "switch_decomposition"]
    # Raw columns with PBI's own implicit aggregation, drawn/filtered in a
    # visual with no named DAX measure — kept in its OWN bucket (not lumped
    # into dax_measures) so the emitted YAML clearly separates "this came
    # from DAX translation" from "this is a column PBI itself aggregates,
    # included only because the report visibly uses it" (see the comment
    # each one carries — always includes _visual_usage_suffix's "Used on:").
    implicit_measures = [m for m in measures if m.category == "implicit_visual_column"]
    return base_measures, dax_measures, switch_measures, implicit_measures


def _rename_source_columns(expr: str, renames: dict) -> str:
    """``source.<old>`` -> ``source.<new>`` for each pair of ``renames``."""
    for old_name, new_name in renames.items():
        expr = re.sub(rf"\bsource\.{re.escape(old_name)}\b", f"source.{new_name}", expr)
    return expr


def _apply_column_aliases(
    spec: MetricViewSpec, measures: list[TranslationResult], column_alias_map: dict
) -> None:
    """Rewrite known MQuery column aliases -> physical columns (e.g.
    nr_of_deliveries_final -> nr_of_deliveries), in the measures and the dimensions."""
    if not column_alias_map:
        return
    for m in measures:
        if m.sql_expr:
            m.sql_expr = _rename_source_columns(m.sql_expr, column_alias_map)
    for d in spec.dimensions:
        d["expr"] = _rename_source_columns(d["expr"], column_alias_map)


def _measure_physical_columns(base_measures: list[TranslationResult]) -> dict[str, str]:
    """Each base measure named unlike the column it reads -> that physical column."""
    measure_to_phys: dict[str, str] = {}
    for m in base_measures:
        if m.sql_expr:
            col_match = re.search(r"source\.(\w+)", m.sql_expr)
            if col_match and col_match.group(1) != m.measure_name:
                measure_to_phys[m.measure_name] = col_match.group(1)
    return measure_to_phys


def _rewrite_measure_name_columns(
    base_measures: list[TranslationResult], measures: list[TranslationResult]
) -> None:
    """Rewrite measure-name-as-column refs: source.{measure_name} -> source.{physical_col}.
    DAX may use SUM(source.<alias>) where alias is a measure name, not a physical column.
    """
    measure_to_phys = _measure_physical_columns(base_measures)
    if not measure_to_phys:
        return
    for m in measures:
        if m.sql_expr:
            m.sql_expr = _rename_source_columns(m.sql_expr, measure_to_phys)


def _clean_measure_filters(
    spec: MetricViewSpec, measures: list[TranslationResult], fact_join_map: dict
) -> None:
    """Clean FILTER clause prefixes: UC MV FILTER uses bare column names."""
    # Collect valid join aliases from the spec's declared joins
    join_aliases = {j["name"].lower() for j in spec.joins} if spec.joins else set()
    for m in measures:
        if m.sql_expr and "FILTER" in m.sql_expr:
            m.sql_expr = _clean_filter_prefixes(
                m.sql_expr, spec.fact_table_key, join_aliases, fact_join_map
            )


def _normalise_measure_sql(buckets: _Buckets, catalog: str, schema: str) -> None:
    """Strip what UC MV cannot parse from the measure SQL, then make it Spark SQL."""
    base_measures = buckets[0]
    measures = [m for bucket in buckets for m in bucket]
    # Strip SQL single-line comments (-- ...) from expressions — breaks YAML parser
    for m in measures:
        if m.sql_expr and "--" in m.sql_expr:
            m.sql_expr = re.sub(r"--\s*\w[^\n)]*", "", m.sql_expr).strip()

    # Strip trailing " as <alias>" from base measure expressions (invalid in UC MV)
    for m in base_measures:
        if m.sql_expr:
            m.sql_expr = re.sub(r"\s+[Aa][Ss]\s+\w+\s*$", "", m.sql_expr).strip()

    # Apply T-SQL -> Spark SQL compatibility to all measure expressions
    for m in measures:
        if m.sql_expr:
            m.sql_expr = spark_sql_compat(m.sql_expr, catalog, schema)


def _bind_measure_sql(
    spec: MetricViewSpec,
    buckets: _Buckets,
    column_alias_map: dict,
    fact_join_map: dict,
) -> None:
    """Point every measure's column references at the columns the view reads."""
    base_measures, dax_measures, switch_measures, _implicit = buckets
    measures = [m for bucket in buckets for m in bucket]
    _apply_column_aliases(spec, measures, column_alias_map)
    _rewrite_measure_name_columns(base_measures, dax_measures + switch_measures)
    # Fix cross-table column refs: source.col -> alias.col when col belongs
    # to a joined fact table, not the source table.
    rewrite_cross_table_refs(spec, measures, fact_join_map)
    _clean_measure_filters(spec, measures, fact_join_map)
    # A bare name a dimension shadows reads the table the DAX names (fact or dimension).
    bind_measure_columns(spec, measures)


def _guard_source_filter(spec: MetricViewSpec) -> None:
    """Security: drop a source filter that holds a dangerous SQL pattern."""
    if spec.source_filter and not _check_dangerous_sql(spec.source_filter):
        logger.warning(
            f"[SECURITY] Dangerous SQL in source_filter: {spec.source_filter[:100]}"
        )
        spec.source_filter = ""


def _drop_unknown_source_columns(
    spec: MetricViewSpec,
    measure_lists: tuple[list[TranslationResult], ...],
    known_source_cols: set[str],
) -> None:
    """Drop a measure whose ``source.<column>`` names a column the source lacks (a
    dimension-table column, an MQuery computed column)."""
    for measure_list in measure_lists:
        drop_idx = []
        for i, m in enumerate(measure_list):
            if not m.sql_expr:
                continue
            src_refs = set(re.findall(r"\bsource\.(\w+)", m.sql_expr))
            unknown = unknown_column_refs(src_refs, known_source_cols)
            if unknown:
                m.is_translatable = False
                m.skip_reason = f"References unknown source columns: {unknown}"
                m.sql_expr = None
                spec.untranslatable.append(m)
                drop_idx.append(i)
        for i in reversed(drop_idx):
            measure_list.pop(i)


def _drop_unresolvable_measures(spec: MetricViewSpec, buckets: _Buckets) -> None:
    """Drop the measures whose references the view cannot resolve."""
    base_measures, dax_measures, switch_measures, implicit_measures = buckets
    refs = (dax_measures, switch_measures, implicit_measures)
    spell_spec_columns(spec, refs)
    drop_undeclared_alias_measures(spec, refs)

    # Validate source.column refs against known columns — drop measures with
    # unresolvable references (dimension-table columns, MQuery computed columns).
    known_source_cols = _known_source_columns(
        spec, base_measures, implicit_measures, switch_measures
    )
    if known_source_cols:
        _drop_unknown_source_columns(spec, refs, known_source_cols)

    drop_dangling_measure_refs(spec, base_measures, refs)

    if known_source_cols:
        _drop_unknown_filter_columns(
            spec,
            refs,
            known_source_cols | {str(p["name"]) for p in spec.parameters},
        )


def _render_body(
    lines: list[str],
    spec: MetricViewSpec,
    buckets: _Buckets,
    meta_gen: MetadataGenerator,
    options: EmitOptions,
) -> None:
    """Append the dimensions, the measure sections and the untranslated measures."""
    render_dimensions(lines, spec.dimensions)

    lines.append("")

    render_measure_sections(
        lines,
        spec,
        buckets,
        options.get("measure_metadata") or {},
        meta_gen,
        options.get("budget_suffix") or "_bp",
        options.get("percentage_multiplier_patterns"),
        options.get("findings"),
    )

    # Untranslatable measures as comments (see render_untranslatable_comments).
    if spec.untranslatable:
        render_untranslatable_comments(lines, spec)


def emit_yaml(spec: MetricViewSpec, **options: Unpack[EmitOptions]) -> str:
    """Emit UC Metric View YAML from a MetricViewSpec."""
    for name in options:
        if name not in _EMIT_OPTION_NAMES:
            raise TypeError(f"emit_yaml() got an unexpected keyword argument '{name}'")
    spec = copy.deepcopy(spec)

    # Check metadata limits (warn, don't block)
    for w in _check_metadata_limits(spec):
        logger.warning(f"[UCMV] Metadata limit exceeded: {w}")

    catalog, schema = _catalog_schema(spec.source_table)
    _guard_source(spec, catalog, schema)
    fact_join_map = _settle_joins(
        spec,
        options.get("known_missing_tables") or set(),
        options.get("fact_join_map") or {},
    )

    lines: list[str] = []
    _render_header(lines, spec)
    # The parameters block is set in here after the measures (slicer_parameter_yaml).
    parameters_at = len(lines)
    _render_joins(lines, spec)

    # Measures — split into sections (needed for dimension validation below)
    buckets = _bucket_measures(spec.measures)
    _bind_measure_sql(
        spec, buckets, options.get("column_alias_map") or {}, fact_join_map
    )
    _normalise_measure_sql(buckets, catalog, schema)
    _drop_unemittable_measures(spec, buckets)
    _guard_source_filter(spec)
    _drop_unresolvable_measures(spec, buckets)

    # Handle empty measures: if ALL measures were dropped, skip the view entirely
    if not any(buckets):
        _record_dropped(spec, options.get("dropped"))
        return ""

    base_measures, dax_measures, switch_measures, implicit_measures = buckets
    drop_phantom_dimensions(
        spec, base_measures, implicit_measures, dax_measures, switch_measures
    )

    meta_gen = MetadataGenerator(pbi_format_strings=options.get("pbi_format_strings"))
    finish_dimensions(
        spec,
        {m.measure_name for bucket in buckets for m in bucket},
        meta_gen,
        options.get("dimension_metadata") or {},
        options.get("dimension_order"),
    )
    _render_body(lines, spec, buckets, meta_gen, options)
    insert_parameter_block(
        lines, parameters_at, spec, [m for bucket in buckets for m in bucket]
    )

    _record_dropped(spec, options.get("dropped"))
    lines.append("")
    return "\n".join(lines)
