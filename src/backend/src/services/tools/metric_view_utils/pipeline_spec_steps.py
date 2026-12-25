"""Steps of a ``MetricViewPipeline`` run that work on one spec (or all of them) at a time.

Kept beside ``pipeline.py``: the silent-wrong guard on each view's measures, the
reclassification of secondary allocations, a view's statistics and its YAML comment
block, and the SQL of the tables a Power Query generates.
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Mapping

from . import context_removal
from .artifact_cascade import count_artifacts
from .data_classes import MetricViewSpec, TranslationResult
from .utils import to_snake_case


def clean_unresolved_vars(expr: str | None) -> str | None:
    """Strip unresolved scorecard variable artifacts like +a1, +b1, +res11."""
    if not expr:
        return expr
    expr = re.sub(r"\)\s*\+\s*[a-z]\w*\b", ")", expr)
    return expr


def validate_filter_consistency(measures: list[TranslationResult]) -> list[str]:
    """Check DIVIDE measures for mismatched filter sets on numerator vs denominator.

    Returns list of warning strings for measures where numerator and denominator
    use different FILTER clauses (which may cause NULL vs value discrepancies).
    """
    warnings = []
    for m in measures:
        expr = m.sql_expr or ""
        if "/ NULLIF(" not in expr:
            continue
        parts = expr.split("/ NULLIF(", 1)
        if len(parts) != 2:
            continue
        num_filters = set(re.findall(r"FILTER\s*\(WHERE\s+([^)]+)\)", parts[0]))
        den_filters = set(re.findall(r"FILTER\s*\(WHERE\s+([^)]+)\)", parts[1]))
        if num_filters and den_filters and num_filters != den_filters:
            warnings.append(
                f"{m.measure_name}: numerator and denominator have different FILTER clauses — "
                f"may produce NULL vs value discrepancies in LEFT JOIN scenarios"
            )
    return warnings


def _demotion_reason(m: TranslationResult, new_sql: str | None, is_base: bool) -> str:
    """Why a measure's SQL would be silently wrong, or "" (base measures never are).

    Two silent-wrong checks: (a) malformed/invalid SQL markers, and (b) a DAX component
    (ratio denom, prior-year, exclusion) that the SQL silently dropped — the latter needs
    the ORIGINAL dax to compare.
    """
    from .sql_measure_sanitizer import rejection_reason

    if is_base:
        return ""
    return (
        rejection_reason(
            getattr(m, "dax_expression", ""),
            new_sql,
            windowed=context_removal.is_windowed(m),
            approximated=bool(getattr(m, "approximation", "")),
        )
        or ""
    )


def sanitize_spec_measures(spec: MetricViewSpec, filter_warnings: list[str]) -> None:
    """P5 correctness batch + PROP-3a/4a silent-wrong guard.

    First applies the SQL sanitizer (no-op divisions, self-divisions, NULL-safe
    base aggregates). Then demotes any measure whose SQL would silently produce
    a WRONG or invalid result (empty ratio, malformed NULLIF, unresolved DAX
    ref, un-applied prior-year, untranslated SUMX/CALCULATE, dangling var) to
    untranslatable — an honest TODO comment beats a number that is quietly
    wrong or SQL that won't run.
    """
    from .sql_measure_sanitizer import not_emitted_reason, sanitize_measure_sql

    kept = []
    demoted = []
    for m in getattr(spec, "measures", None) or []:
        is_base = getattr(m, "category", "") == "base"
        new_sql, note = sanitize_measure_sql(m.sql_expr, is_base=is_base)
        m.sql_expr = new_sql
        if note:
            _reason = getattr(m, "skip_reason", "") or ""
            if "self-division" not in _reason:
                m.skip_reason = (f"{_reason} [{note}]").strip()
            filter_warnings.append(f"{spec.fact_table_key}: {m.measure_name}: {note}")
        # Base measures are simple SUM(COALESCE(...)) and are never demoted.
        bad = _demotion_reason(m, new_sql, is_base)
        if bad:
            m.is_translatable = False
            m.sql_expr = None
            m.skip_reason = not_emitted_reason(bad)
            demoted.append(m)
            filter_warnings.append(
                f"{spec.fact_table_key}: {m.measure_name}: demoted to TODO ({bad})"
            )
        else:
            kept.append(m)
    if demoted:
        spec.measures = kept
        existing = getattr(spec, "untranslatable", None)
        if existing is None:
            spec.untranslatable = demoted
        else:
            existing.extend(demoted)


def _is_artifact(m: TranslationResult, keywords: Iterable[str]) -> bool:
    return any(k in m.skip_reason for k in keywords)


def _covered_names(
    all_specs: Mapping[str, MetricViewSpec], keywords: Iterable[str]
) -> set[str]:
    """The names (as written and snake-cased) of every measure a view carries, or drops as
    a display artifact."""
    covered: set[str] = set()
    for spec in all_specs.values():
        names = [m.original_name for m in spec.measures] + [
            m.original_name for m in spec.untranslatable if _is_artifact(m, keywords)
        ]
        for name in names:
            covered.add(name)
            covered.add(to_snake_case(name))
    return covered


def _primary_tables(mapping: Iterable[dict]) -> dict[str, str]:
    """``{measure name: its primary table allocation}``."""
    measure_primary: dict[str, str] = {}
    for m_entry in mapping:
        for alloc in m_entry.get("all_allocations", []):
            if alloc["role"] == "primary":
                measure_primary[m_entry["measure_name"]] = alloc["table"]
    return measure_primary


def reclassify_secondary_allocations(
    all_specs: Mapping[str, MetricViewSpec],
    mapping: Iterable[dict],
    artifact_keywords: Iterable[str],
) -> None:
    """Phase 2b: reclassify secondary allocations that are covered on the primary table."""
    keywords = tuple(artifact_keywords)
    global_covered = _covered_names(all_specs, keywords)
    measure_primary = _primary_tables(mapping)
    for spec in all_specs.values():
        for m in spec.untranslatable:
            if _is_artifact(m, keywords):
                continue  # already an artifact
            primary_table = measure_primary.get(m.original_name)
            if not primary_table or primary_table == spec.fact_table_key:
                continue
            if (
                m.original_name in global_covered
                or to_snake_case(m.original_name) in global_covered
            ):
                m.skip_reason = "Covered on primary table (secondary allocation)"


def table_stats(spec: MetricViewSpec, yaml_content: str) -> dict:
    """Phase 3: one view's statistics; a view whose YAML is empty is a skipped table."""
    if not yaml_content:
        return {
            "total": len(spec.untranslatable),
            "translated": 0,
            "untranslatable": len(spec.untranslatable),
            "artifacts": count_artifacts(spec.untranslatable),
            "cross_table": 0,
            "base": 0,
            "dax": 0,
            "switch": 0,
            "implicit_column": 0,
            "manual_override": 0,
            "skipped": True,
            "skip_reason": "All measures dropped by validation (no deployable measures)",
        }
    return {
        "total": len(spec.measures) + len(spec.untranslatable),
        "translated": len(spec.measures),
        "untranslatable": len(spec.untranslatable),
        "artifacts": count_artifacts(spec.untranslatable),
        "cross_table": sum(
            1 for m in spec.untranslatable if m.category == "cross_table"
        ),
        "base": spec.base_measure_count,
        "dax": spec.dax_measure_count,
        "switch": spec.switch_measure_count,
        "implicit_column": spec.implicit_measure_count,
        "manual_override": sum(
            1 for m in spec.measures if getattr(m, "category", "") == "manual_override"
        ),
        "skipped": False,
    }


def rebuild_comment(spec: MetricViewSpec) -> None:
    """Rebuild the YAML comment block from current spec state.

    Called after cross-table cascade to ensure skip_reasons in the comment
    match the (possibly updated) untranslatable list.
    """
    src = spec.source_table
    table_short = (
        spec.fact_table_key.replace("fact_", "").replace("FT_", "").replace("Fact_", "")
    )
    cross_ct = sum(
        1 for m in spec.measures if getattr(m, "category", "") == "cross_table"
    )
    lines = [
        f"{table_short.upper()} — UC Metric View ({spec.fact_table_key})",
        "Auto-generated from MQuery Conversion Report + DAX translation.",
        "",
        f'Source: {src.split(".")[-1]}',
        f'Target catalog/schema: {".".join(src.split(".")[:2])}',
        "",
        f"{spec.base_measure_count} base measures (from MQuery SUM columns)",
        f"{spec.dax_measure_count} DAX-translated measures"
        + (f" ({cross_ct} cross-table)" if cross_ct else ""),
    ]
    if spec.switch_measure_count:
        lines.append(f"{spec.switch_measure_count} SWITCH-decomposed measures")
    if spec.implicit_measure_count:
        lines.append(
            f"{spec.implicit_measure_count} aggregated-column measures "
            "(used in visuals, no named PBI measure)"
        )
    lines.append(
        f"{len(spec.untranslatable)} untranslatable DAX measures (documented below)"
    )
    lines += spec.dimension_notes  # before the list, which a long comment cuts
    if spec.untranslatable:
        lines.append("")
        lines.append("Untranslatable:")
        for r in spec.untranslatable:
            lines.append(f"  {r.original_name} — {r.skip_reason}")
    spec.comment = "\n".join(lines)


def generated_view_sql(
    generated_tables: Iterable[str], mquery_expressions: Mapping[str, str]
) -> dict[str, str]:
    """Gap 3 materialization: CREATE VIEW SQL for generated calendars (List.Dates etc.)
    so the reviewer can create the missing source; tables with no SQL are left out."""
    from .generated_table_emitter import emit_view_sql

    gen_sql = {}
    for table in generated_tables:
        sql = emit_view_sql(
            mquery_expressions.get(table, ""),
            f"{{catalog}}.{{schema}}.{to_snake_case(table)}",
        )
        if sql:
            gen_sql[table] = sql
    return gen_sql
