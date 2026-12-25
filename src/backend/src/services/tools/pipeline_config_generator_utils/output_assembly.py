"""The JSON payload of a config-gen run: the config, the UCMV handoff arrays and a summary."""

import json
import logging
from dataclasses import dataclass
from typing import Optional

from src.services.tools.pipeline_config_generator_utils.extraction_outcome import (
    degraded_inputs,
)
from src.services.tools.pipeline_config_generator_utils.run_state import ConfigGenRun

logger = logging.getLogger("src.services.tools.pipeline_config_generator_tool")


def count_auto_and_todo(config: dict) -> tuple[int, int]:
    """Top-level config keys that are auto-filled vs still carry a TODO marker."""
    auto_count = 0
    todo_count = 0
    for val in config.values():
        val_str = json.dumps(val, default=str)
        if "TODO" in val_str:
            todo_count += 1
        elif val:
            auto_count += 1
    return auto_count, todo_count


def usage_ranking(config: dict, ucmv_measures: list[dict]) -> list[dict]:
    """Measures ranked by how many other measures reference them.

    Reviewers use this to prioritise gaps: a high-usage measure left as a TODO
    blocks many downstream translations. Also stamps ``referenced_by`` onto each
    UCMV measure. Zero-usage measures are left out of the ranking.
    """
    usage = config.get("measure_usage", {}) or {}
    ranking = [
        {"measure_name": name, "referenced_by": count}
        for name, count in sorted(usage.items(), key=lambda kv: kv[1], reverse=True)
        if count > 0
    ]
    for um in ucmv_measures:
        um["referenced_by"] = usage.get(
            um.get("original_name") or um.get("measure_name"), 0
        )
    return ranking


def context_resolved(ucmv_mquery: list[dict]) -> int:
    """Tables whose M resolved to SQL with the shared expressions in context."""
    return sum(
        1
        for entry in ucmv_mquery
        if entry.get("transpiled_sql", "").strip().upper().startswith("SELECT")
    )


def table_mquery_expressions(admin_tables: dict) -> dict:
    """Raw M per table, so UCMV can resolve physical names and materialise generated
    (List.Dates) tables without a separate scan_data handoff."""
    return {
        name: (info.get("mquery_expression") or info.get("mquery") or "")
        for name, info in (admin_tables or {}).items()
        if isinstance(info, dict)
        and (info.get("mquery_expression") or info.get("mquery"))
    }


def implicit_column_measures(
    run: ConfigGenRun, config: dict, ucmv_measures: list[dict]
) -> dict:
    """Implicit-aggregation columns drawn in a visual with no named measure behind them
    (asks the model for each column's summarizeBy)."""
    from src.services.powerbi.column_metadata import extract_column_summarize_by
    from src.services.powerbi.implicit_column_measures import (
        derive_implicit_column_measures,
    )

    column_summarize_by = extract_column_summarize_by(
        run.token, run.workspace_id, run.dataset_id
    )
    implicit = derive_implicit_column_measures(
        run.visual_usage_index,
        ucmv_measures,
        column_summarize_by,
        fact_tables=set(config.get("fact_join_map", {}).keys()),
    )
    if implicit:
        logger.info(
            "[PipelineConfigGen]   → %s implicit visual-column measure(s) across %s table(s)",
            sum(len(v) for v in implicit.values()),
            len(implicit),
        )
    return implicit


def direct_mquery_count(admin_tables: dict) -> int:
    """Tables whose M resolves through the direct path alone (no shared expressions)."""
    from src.services.tools.metric_view_utils.mquery_parser import (
        resolve_mquery_to_sql as _direct_resolve,
    )

    return sum(
        1
        for _tname, tinfo in (admin_tables or {}).items()
        if isinstance(tinfo, dict)
        and _direct_resolve(
            (tinfo.get("mquery_expression") or tinfo.get("mquery") or "").strip()
        )
    )


def reconciliation_scaffolds(
    run: ConfigGenRun, config: dict, ucmv_measures: list[dict]
) -> list[dict]:
    """rec#10: dqa/kpi_reconciliation scaffolds, one per fact."""
    from src.services.tools.metric_view_utils.tmdl_enrichment import (
        build_reconciliation_mapping_scaffolds,
    )

    return build_reconciliation_mapping_scaffolds(
        ucmv_measures,
        config,
        workspace_id=run.workspace_id,
        dataset_id=run.dataset_id,
        catalog=run.inputs.catalog,
        schema=run.inputs.schema,
        fiscal_calendars=run.fiscal_calendars,
    )


@dataclass
class OutputParts:
    """What the tool computed for the payload, in the order it computed it."""

    config_json: str  # the config as it was before the handoff added keys
    auto_count: int
    todo_count: int
    ucmv_measures: list[dict]
    ucmv_mquery: list[dict]
    implicit_column_measures: dict
    direct_resolved: Optional[int]
    context_resolved: int
    usage_ranking: list[dict]
    rec_scaffolds: list[dict]
    scope_outputs: dict
    enrichment_log: list[dict]
    trace_context_seen: object


def assemble_output(run: ConfigGenRun, config: dict, parts: OutputParts) -> dict:
    """The tool's JSON payload."""
    implicit_column_measures = parts.implicit_column_measures
    return {
        "proposed_config": config,
        # Consumed by the flow handoff → UCMV JSON mode.
        "measures_json": parts.ucmv_measures,
        "mquery_json": parts.ucmv_mquery,
        "relationships_json": run.relationships,
        # Measures ranked by how many other measures reference them.
        "measure_usage_ranking": parts.usage_ranking,
        # dqa/kpi_reconciliation scaffolds, one per fact, direct binding.
        "reconciliation_mapping_scaffolds": parts.rec_scaffolds,
        # {original_measure_name: [{page, visual_type, role}, ...]}
        "visual_usage_index": run.visual_usage_index,
        # Reachability scope draft + hashed semantic snapshot (drift monitor).
        **parts.scope_outputs,
        # {table: [raw columns drawn in a visual with no named measure behind them]}
        "implicit_column_measures": implicit_column_measures,
        "summary": {
            "total_keys": len(config),
            "auto_filled": parts.auto_count,
            "needs_human_review": parts.todo_count,
            "empty_null": len(config) - parts.auto_count - parts.todo_count,
            "total_todo_markers": parts.config_json.count("TODO"),
            "relationships_extracted": len(run.relationships),
            "measures_extracted": len(run.measures),
            "measures_with_real_dax": run.with_real_dax,
            "dax_degraded": run.dax_degraded,
            "measures_referenced_by_others": len(parts.usage_ranking),
            "mquery_tables_for_ucmv": len(parts.ucmv_mquery),
            "admin_tables_scanned": len(run.admin_tables),
            "calculated_column_tables": len(run.calculated_columns),  # S6
            "fiscal_calendar_tables_detected": len(run.fiscal_calendars),  # S9
            "measures_with_tmdl_description": len(run.measure_metadata),  # rec#9
            "reconciliation_scaffolds_emitted": len(parts.rec_scaffolds),  # rec#10
            "admin_tables_source": run.admin_tables_source,
            "expressions_captured": len(run.expressions),
            "expressions_source": run.expressions_source,
            "mquery_resolved_direct_only": parts.direct_resolved,
            "mquery_resolved_with_context": parts.context_resolved,
            "implicit_column_measures_found": sum(
                len(v) for v in implicit_column_measures.values()
            ),
        },
        "warnings": run.warnings,
        # Inputs missing from this answer although the model has them (see
        # ``extraction_outcome``). Empty: the extraction is complete.
        "degraded": degraded_inputs(run.admin_tables, run.tmdl_failure),
        # Additive-enrichment audit trail: what was auto-filled and what still
        # needs review. Surfaced in the Config Editor.
        "enrichment_log": parts.enrichment_log,
        # Same diagnostic as UC Metric View Generator's "trace_context_seen", so
        # the two tools' job ids can be compared on one run.
        "trace_context_seen": parts.trace_context_seen,
    }
