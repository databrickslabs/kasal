"""The table-collection phases of a ``MetricViewPipeline`` run, in execution order.

Phase 0 homes each measure on the fact whose columns it reads (``allocate_by_columns``).
Phase 1 builds a spec for every table that gets a view: SQL facts and mapping-only tables
(``process_fact_tables``), plain-source tables that carry allocated measures
(``promote_measure_driven_facts``) and scan-only tables (``process_scan_only_tables``).
Phase 2b-fix resolves the physical names the Power Query M generates
(``resolve_generated_table_names``). Each step takes the pipeline as a ``PipelinePort``.
"""

from __future__ import annotations

import logging
from dataclasses import replace
from typing import TYPE_CHECKING

from .data_classes import TableInfo
from .pipeline_spec_steps import generated_view_sql
from .scan_columns import extract_columns_from_scan, extract_source_table_from_scan

if TYPE_CHECKING:
    from .pipeline_port import PipelinePort

logger = logging.getLogger(__name__)


def skip_stat(tinfo: TableInfo) -> dict:
    """Build a skip stat that classifies WHY a table produced no view and
    carries the original M-query so it can be emitted as a note (mirrors
    how untranslatable measures are surfaced)."""
    from .mquery_parser import classify_mquery_source

    raw = getattr(tinfo, "raw_transpiled_sql", "") or ""
    category, reason = classify_mquery_source(raw)
    return {
        "total": 0,
        "translated": 0,
        "untranslatable": 0,
        "cross_table": 0,
        "base": 0,
        "dax": 0,
        "skipped": True,
        "skip_reason": reason,
        "skip_category": category,
        # original M-query, capped, for the "not emitted" note in the report
        "original_mquery": raw[:2000],
    }


def allocate_by_columns(pipeline: PipelinePort) -> None:
    """Phase 0: home each measure on the fact whose columns its DAX references."""
    # ── Phase 0: column-based allocation (KASAL_FIXES M6/M7/M10) ──────
    # Home each measure on the fact whose COLUMNS its DAX references, before
    # grouping — so the existing routing places rescued/re-homed measures on
    # the right fact and keeps broken/cross-fact ones out of every fact.
    # Conservative: a correctly-homed measure is left untouched. Default on;
    # set allocate_by_columns=False for the exact prior behaviour.
    if not pipeline.config.get("allocate_by_columns", True):
        pipeline._allocation_report = None
        return
    from .measure_allocator import reallocate_by_columns

    report = reallocate_by_columns(
        pipeline.mapping,
        pipeline.mquery_tables,
        config=pipeline.config,
        source_columns=pipeline.source_columns,
    )
    pipeline._allocation_report = report
    if any(report.get(k) for k in ("rescued", "rehomed", "broken", "cross_fact")):
        pipeline._limitations["measure_allocation"] = report
        logger.info(
            "[MetricViewPipeline] column-based allocation: "
            "%d rescued, %d re-homed, %d broken, %d cross-fact",
            len(report.get("rescued", [])),
            len(report.get("rehomed", [])),
            len(report.get("broken", [])),
            len(report.get("cross_fact", [])),
        )


def process_fact_tables(
    pipeline: PipelinePort, measure_groups: dict[str, list[dict]]
) -> None:
    """Phase 1: specs for SQL fact tables and mapping-only tables."""
    for table_key, table_info in pipeline.mquery_tables.items():
        if not table_info.is_fact or not table_info.source_table:
            # Non-fact / raw-M tables: record a classified skip (not a silent
            # drop) so the report can emit the original M-query with a reason.
            pipeline.stats[table_key] = skip_stat(table_info)
            continue

        dax_measures = measure_groups.get(table_key, [])
        spec = pipeline._process_table(table_key, table_info, dax_measures)
        pipeline.all_specs[table_key] = spec

    # Handle mapping-only tables (measures in PBI mapping but no MQuery SQL)
    mapping_only_cfg = pipeline.config.get("mapping_only_tables", {})
    for table_key, tbl_cfg in mapping_only_cfg.items():
        dax_measures = measure_groups.get(table_key, [])
        if not dax_measures:
            continue
        stub_info = TableInfo(
            table_name=table_key,
            source_table=tbl_cfg["source_table"],
            aggregate_columns=tbl_cfg.get("aggregate_columns", []),
            group_by_columns=tbl_cfg.get("dimensions", []),
            calculated_columns=[],
            is_fact=True,
            full_sql="",
        )
        spec = pipeline._process_table(table_key, stub_info, dax_measures)
        pipeline.all_specs[table_key] = spec


def promote_measure_driven_facts(
    pipeline: PipelinePort, measure_groups: dict[str, list[dict]]
) -> None:
    """Phase 1b: promote plain-source tables that carry allocated measures."""
    # Phase 1b: Measure-driven facts ──────────────────────────────────────
    # A table can parse WITH a source_table yet NOT be detected as a fact
    # because its M-Query resolved to a plain table read (no aggregate SQL /
    # GROUP BY) — typical of "click-together" Power Query sources. If such a
    # table has DAX measures allocated to it, the aggregation lives in the
    # MEASURES, not the source query, so it IS a fact. Promote it here.
    #
    # STRICTLY ADDITIVE + ISOLATED:
    #   - only touches tables NOT already in all_specs (Phase 1 SQL facts and
    #     mapping-only facts are never re-processed),
    #   - only tables the parser gave a real source_table (nothing invented),
    #   - only tables that actually have measures allocated,
    #   - gated by allow_measure_driven_facts (default on; set False to get
    #     the exact prior behaviour).
    # The only tables it can affect are ones that produce ZERO output today.
    if not pipeline.config.get("allow_measure_driven_facts", True):
        return
    promoted = 0
    for table_key, table_info in pipeline.mquery_tables.items():
        if table_key in pipeline.all_specs:
            continue  # Phase 1 / mapping-only owns it
        if table_info.is_fact:
            continue  # real SQL fact — not ours
        if not table_info.source_table:
            continue  # no source to point a view at
        dax_measures = measure_groups.get(table_key, [])
        if not dax_measures:
            continue  # no measures → correctly skipped
        forced_info = replace(table_info, is_fact=True)
        spec = pipeline._process_table(table_key, forced_info, dax_measures)
        pipeline.all_specs[table_key] = spec
        promoted += 1
    if promoted:
        logger.info(
            "[MetricViewPipeline] Promoted %d measure-driven fact table(s) "
            "(plain source + allocated DAX measures, no aggregate SQL)",
            promoted,
        )


def process_scan_only_tables(
    pipeline: PipelinePort, measure_groups: dict[str, list[dict]]
) -> None:
    """Specs for PBI scan tables that have measures but no MQuery entry."""
    # Handle scan-data-only tables (in PBI scan + have DAX measures, but no MQuery/mapping entry)
    for table_key, scan_info in (pipeline.scan_data or {}).items():
        if table_key in pipeline.all_specs:
            continue  # already processed
        dax_measures = measure_groups.get(table_key, [])
        if not dax_measures:
            continue  # no measures -> skip
        agg_cols, grp_cols = extract_columns_from_scan(scan_info)
        source_table = extract_source_table_from_scan(scan_info)
        if not source_table:
            source_table = f"scan_only.{table_key}"
        stub_info = TableInfo(
            table_name=table_key,
            source_table=source_table,
            aggregate_columns=agg_cols,
            group_by_columns=grp_cols,
            calculated_columns=[],
            is_fact=True,
            full_sql="",
        )
        spec = pipeline._process_table(table_key, stub_info, dax_measures)
        pipeline.all_specs[table_key] = spec


def resolve_generated_table_names(pipeline: PipelinePort) -> None:
    """Phase 2b-fix: resolve physical table/column names from the Power Query M."""
    # Phase 2b-fix: resolve physical table/column names from the Power Query M
    # (KASAL_FIXES Gaps 1-3). Fail-open — unresolved identifiers are left as-is.
    if not pipeline._mquery_expressions:
        return
    from .physical_name_resolver import resolve_physical_names

    resolved = resolve_physical_names(
        pipeline.all_specs, pipeline.mquery_tables, pipeline._mquery_expressions
    )
    if not resolved.get("generated_tables"):
        return
    pipeline._limitations["generated_tables"] = resolved["generated_tables"]
    view_sql = generated_view_sql(
        resolved["generated_tables"], pipeline._mquery_expressions
    )
    if view_sql:
        pipeline._limitations["generated_view_sql"] = view_sql
        logger.info(
            "[MetricViewPipeline] emitted CREATE VIEW SQL for %d generated "
            "table(s): %s",
            len(view_sql),
            ", ".join(sorted(view_sql)),
        )
