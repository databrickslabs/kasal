"""One single-pass run of the UC Metric View Generator (the reconciliation loop not involved).

The tool resolves the call into a ``SinglePass``; then ``build_pipeline`` (rerun pins, config
overlays, the M sources, the parsed model, the pipeline run), ``emit_views`` (visual usage,
YAML and SQL, the audits, the catch-all view, best effort, the source layers) and
``answer_of`` (the JSON answer). ``history_record`` is what the run stores. The reconciliation
gate, the DB fallback, the Power BI API and the storing itself stay in the tool.
"""

from __future__ import annotations

import logging
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import TYPE_CHECKING

from src.services.tools.metric_view_utils.config_target import (
    retarget as retarget_config,
)
from src.services.tools.metric_view_utils.source_approximation import (
    apply_option as apply_source_option,
)

from .best_effort_step import apply_best_effort
from .conversion_history_writer import DaxHistoryRecord, untranslatable_record
from .join_key_types import answer_notes
from .manual_overrides import ManualOverrides
from .model_inputs import ParsedModelInputs, parse_model_inputs, restore_full_mquery
from .output_steps import (
    audit_source_mquery,
    build_none_allocated,
    build_resolved_measures_by_table,
    llm_translation_warning_for,
    run_expression_validation,
)
from .pipeline_config_assembly import (
    RawMRecovery,
    apply_config_overlays,
    capture_raw_sources,
    recover_raw_m_sources,
)
from .pipeline_run import run_pipeline, source_column_inputs
from .previous_run_pins import pin_report, plan_previous_run_pins
from .report_scope_step import finalize_report_scope
from .result_views import (
    build_fallback_extract,
    build_raw_dax_extract,
    measures_given,
    untranslatable_items_of,
)
from .shared_types import RawInputs, RunAsync, UCMVDiagnostics
from .source_layer_steps import SourceLayerOutputs, build_source_layer_outputs
from .visual_usage_triage import (
    VisualUsageResult,
    apply_visual_usage,
    derive_mapping_and_connections,
)
from .zero_view_diagnosis import diagnose_zero_views

if TYPE_CHECKING:
    from src.services.tools.metric_view_utils.pipeline import MetricViewPipeline

logger = logging.getLogger("src.services.tools.uc_metric_view_generator_tool")


@dataclass(frozen=True)
class CallSettings:
    """The plain options of one call: the call's value, else the configured one."""

    catalog: str
    schema: str
    inner_dim_joins: bool
    unflatten_tables: bool
    use_llm: bool
    llm_model: str | None
    prune_non_visual_measures: bool
    allow_best_effort: object
    fact_source_map: object
    validate_against_pbi: bool
    access_token: str | None
    workspace_id: str | None
    dataset_id: str | None
    pbi_api_base_url: str | None


@dataclass(frozen=True)
class SinglePass:
    """One call, as the tool resolved it before the pipeline is built.

    ``get_json`` reads a JSON-shaped option when a step needs it (it warns about a
    placeholder the agent passed, so it is asked in the order the steps run).
    """

    settings: CallSettings
    kwargs: Mapping[str, object]
    get: Callable[[str], object]
    get_json: Callable[[str], object]
    raw: RawInputs
    diag: UCMVDiagnostics
    recon_skipped: str | None
    llm_config: dict[str, object] | None
    measures: list[dict]
    mquery_entries: list[dict]
    config: dict[str, object]
    overrides: ManualOverrides


@dataclass(frozen=True)
class PipelineBuild:
    """What ``build_pipeline`` made."""

    pipeline: MetricViewPipeline
    parsed: ParsedModelInputs
    mquery_entries: list[dict]  # as the pipeline read them, after the M recovery
    raw_source_by_name: dict[str, str]
    m_recovery: RawMRecovery
    retargeted: dict[str, object] | None


@dataclass(frozen=True)
class EmittedViews:
    """What ``emit_views`` made: the views and everything the answer reports about them."""

    visual: VisualUsageResult
    pbi_ucmv_mapping: dict[str, str]
    live_connections: dict
    yaml_output: dict
    sql_output: dict[str, str]
    results: dict
    source_mquery: dict[str, str]
    source_transform_todos: dict[str, list[str]]
    llm_translation_warning: str | None
    validation_results: dict[str, dict[str, int]]
    measures_for_validation: list[object]
    resolved_measures_by_table: dict[str, list[dict[str, object]]]
    fallback_extract: list[dict[str, object]]
    zero_view_diagnosis: dict[str, object] | None
    best_effort_report: dict | None
    generated_view_count: int
    source_layers: SourceLayerOutputs
    untranslatable_items: list[dict[str, object]]


def overlay_options(
    get: Callable[[str], object], get_json: Callable[[str], object]
) -> dict[str, object]:
    """The options that overlay the generator's configuration (``apply_config_overlays``)."""
    return {
        "what_if_raw": get_json("what_if_values"),
        "what_if_mode_raw": get("what_if_mode"),
        "static_ranks_raw": get("static_ranks"),
        "selection_measures_raw": get("selection_measures"),
        "calendar_rows_raw": get("calendar_rows"),
        "approximations_raw": get("approximations"),
        "approximation_scope_raw": get("approximation_scope"),
    }


def build_pipeline(run: SinglePass, run_async: RunAsync) -> PipelineBuild:
    """Rerun pins and config overlays, then the M sources, the parsed model and the run."""
    settings, config = run.settings, run.config
    # Rerun pins from a previous output (see previous_run_pins). Pins are planned
    # against this run's DAX; this run's refinement feedback is never pinned again.
    pin_plan = plan_previous_run_pins(
        run.get_json("previous_output"),
        run.measures,
        config,
        run.get_json("refinement_feedback"),
    )
    apply_config_overlays(
        config,
        in_recon_loop=bool(run.kwargs.get("_in_recon_loop")),
        naming_raw=run.get_json("naming_config"),
        implicit_column_measures_raw=run.raw.implicit_column_measures,
        manual_overrides_raw=run.overrides,
        pinned_overrides=pin_plan.overrides,
        **overlay_options(run.get, run.get_json),
    )
    # made for another target
    retargeted = retarget_config(config, settings.catalog, settings.schema)
    # The whole M per table, before the M → SQL recovery; row limits: source_approximation.
    mquery_entries = restore_full_mquery(
        apply_source_option(run.mquery_entries, config), config
    )
    raw_source_by_name = capture_raw_sources(mquery_entries)
    m_recovery = recover_raw_m_sources(
        mquery_entries,
        use_llm=settings.use_llm,
        llm_model=settings.llm_model,
        run_async=run_async,
    )
    mquery_entries = m_recovery.entries

    # Parse MQuery, relationships and scan data, then build and run the pipeline.
    parsed = parse_model_inputs(
        mquery_entries=mquery_entries,
        measures=run.measures,
        relationships_raw=run.raw.relationships,
        scan_raw=run.raw.scan,
    )
    pipeline = run_pipeline(
        measures=run.measures,
        parsed=parsed,
        config=config,
        inner_dim_joins=settings.inner_dim_joins,
        unflatten_tables=settings.unflatten_tables,
        llm_config=run.llm_config,
        pins=pin_plan,
        **source_column_inputs(run.get_json("source_columns_json"), run.kwargs),
    )
    return PipelineBuild(
        pipeline=pipeline,
        parsed=parsed,
        mquery_entries=mquery_entries,
        raw_source_by_name=raw_source_by_name,
        m_recovery=m_recovery,
        retargeted=retargeted,
    )


def emit_views(run: SinglePass, build: PipelineBuild) -> EmittedViews:
    """Tag the visual usage, emit YAML and SQL, then audit, complete and report the views."""
    settings, measures, pipeline = run.settings, run.measures, build.pipeline
    # Visual usage: tag measures (direct, indirect), optional triage, then the
    # mapping and live-connection flags. All of it runs before emission.
    visual = apply_visual_usage(
        pipeline,
        run.raw.visual_usage,
        prune_requested=settings.prune_non_visual_measures,
    )
    pbi_ucmv_mapping, live_connections = derive_mapping_and_connections(pipeline)

    # Emit YAML + SQL
    yaml_output: dict = pipeline.emit_all_yaml(
        catalog=settings.catalog, schema=settings.schema
    )
    sql_output = pipeline.emit_all_sql(catalog=settings.catalog, schema=settings.schema)
    results = pipeline.get_results()

    source_mquery, source_transform_todos = audit_source_mquery(
        pipeline, build.raw_source_by_name
    )
    llm_translation_warning = llm_translation_warning_for(
        use_llm=settings.use_llm,
        view_count=len(yaml_output or {}),
        raw_m_count=build.m_recovery.raw_m_count,
        raw_m_recovered=build.m_recovery.raw_m_recovered,
    )

    # Catch-all so no reference measure is silently dropped: measures that never
    # landed on a fact view go into a synthetic `none_allocated_measures` view.
    # Merged into yaml_output after validation below, so it is not validated.
    none_allocated_yaml = build_none_allocated(
        measures=measures,
        pipeline=pipeline,
        yaml_output=yaml_output,
        visual_usage_obj=visual.visual_usage_obj,
    )

    validation_results = run_expression_validation(yaml_output, run.raw.measures)

    # Store measures with DAX for downstream validation
    measures_for_validation = measures_given(measures)
    resolved_measures_by_table = build_resolved_measures_by_table(results)

    # Worst-case fallback: per-table tabular extract, populated regardless of
    # whether the transpilation pipeline produced any view.
    fallback_extract = build_fallback_extract(measures, build.mquery_entries)

    zero_view_diagnosis = _zero_view_diagnosis(run, build, yaml_output)
    yaml_output, best_effort_report = apply_best_effort(
        yaml_output,
        allow=settings.allow_best_effort,
        fact_source_map=settings.fact_source_map,
        config=run.config,
        measures=measures,
    )

    # Count only the real generated views; the catch-all is added next and must
    # not inflate views_generated.
    generated_view_count = len(yaml_output) if isinstance(yaml_output, dict) else 0
    # Surface the catch-all as its own downloadable file (none_allocated_measures.yaml).
    if none_allocated_yaml:
        yaml_output = {
            **yaml_output,
            "none_allocated_measures": none_allocated_yaml,
        }

    source_layers = build_source_layer_outputs(
        pipeline=pipeline,
        mquery_tables=build.parsed.mquery_tables,
        config=run.config,
        catalog=settings.catalog,
        schema=settings.schema,
        yaml_output=yaml_output,
        validate_against_pbi=settings.validate_against_pbi,
        access_token=settings.access_token,
        workspace_id=settings.workspace_id,
        dataset_id=settings.dataset_id,
        pbi_api_base_url=settings.pbi_api_base_url,
    )

    return EmittedViews(
        visual=visual,
        pbi_ucmv_mapping=pbi_ucmv_mapping,
        live_connections=live_connections,
        yaml_output=yaml_output,
        sql_output=sql_output,
        results=results,
        source_mquery=source_mquery,
        source_transform_todos=source_transform_todos,
        llm_translation_warning=llm_translation_warning,
        validation_results=validation_results,
        measures_for_validation=measures_for_validation,
        resolved_measures_by_table=resolved_measures_by_table,
        fallback_extract=fallback_extract,
        zero_view_diagnosis=zero_view_diagnosis,
        best_effort_report=best_effort_report,
        generated_view_count=generated_view_count,
        source_layers=source_layers,
        untranslatable_items=untranslatable_items_of(results),
    )


def _zero_view_diagnosis(
    run: SinglePass, build: PipelineBuild, yaml_output: dict
) -> dict[str, object] | None:
    """When nothing generated, always explain WHY.

    When the user also opted in (allow_best_effort) AND supplied fact_source_map,
    ``apply_best_effort`` then drafts thin views from the measures that already resolved
    to real SQL. Every drafted measure is TODO.
    """
    if yaml_output:
        return None
    diagnosis = diagnose_zero_views(build.mquery_entries, run.measures, run.config)
    logger.warning(
        "[UCMVGenerator] 0 views — %s: %s",
        diagnosis["case"],
        diagnosis["recommended_action"],
    )
    return diagnosis


def answer_of(
    run: SinglePass, build: PipelineBuild, emitted: EmittedViews
) -> dict[str, object]:
    """The tool's JSON answer (``config_target`` notes are added by the tool after this)."""
    results, visual = emitted.results, emitted.visual
    mquery_entries = build.mquery_entries
    return {
        "yaml": emitted.yaml_output,
        "sql": emitted.sql_output,
        # Full raw Power Query M per view (keyed like `sql`) + an audit of the
        # transformation steps it carries that may not be reflected in that SQL.
        "source_mquery": emitted.source_mquery,
        "source_transform_todos": emitted.source_transform_todos,
        # Loud, specific reason when LLM translation was on but produced nothing.
        # None when translation produced views.
        "llm_translation_warning": emitted.llm_translation_warning,
        "stats": results["stats"],
        "migration_report": results.get("migration_report", ""),
        "limitations": results.get("limitations", {}),
        "validation": emitted.validation_results,
        "measures_with_dax": emitted.measures_for_validation,
        "resolved_measures_by_table": emitted.resolved_measures_by_table,
        "mquery_raw": mquery_entries if isinstance(mquery_entries, list) else [],
        # Always present; the UI shows it as a tabular reference and falls back
        # to it as the primary artifact when `yaml` is empty (0 views).
        "fallback_extract": emitted.fallback_extract,
        # Present only when best-effort mode fired: surfaces the coverage gap.
        "best_effort_report": emitted.best_effort_report,
        # Present when 0 views generated: actionable "why + what to do".
        "zero_view_diagnosis": emitted.zero_view_diagnosis,
        "views_generated": emitted.generated_view_count,
        "specs_summary": {
            k: {
                "view_name": v.get("view_name"),
                "measures": v.get("measures_count"),
                "untranslatable": v.get("untranslatable_count"),
            }
            for k, v in results.get("specs", {}).items()
        },
        # The "Not transpiled" panel's measures, and the capability that judged them.
        **untranslatable_record(emitted.untranslatable_items),
        # How many measures got a non-empty used_in_visuals (a sanity count).
        "visual_usage_annotated_count": visual.annotated,
        # How many measures gained INDIRECT usage (backtraced sub-KPIs).
        "indirect_visual_usage_count": visual.indirect_annotated,
        # How many measures were pruned by visual-usage triage (opt-in).
        "measures_pruned_non_visual": visual.pruned,
        # {view_name: mapping_candidates_yaml_text} — the reconciliation
        # framework's input, deterministically derived. A DRAFT.
        "pbi_ucmv_mapping": emitted.pbi_ucmv_mapping,
        # reconciliation_skipped (+ a `warnings` entry): wanted, but did not run.
        **answer_notes(
            run.recon_skipped, build.pipeline, run.get_json("source_columns_json")
        ),
        # {view_name: {server, database, table}} — views backed by a live connection.
        "live_connections": emitted.live_connections,
        # rec#3 source-layer DDL (+ read mode), S8 ingestion tasks, rec#4 validation.
        **emitted.source_layers.answer(),
        "report_scope": finalize_report_scope(
            run.get_json("report_scope"), build.pipeline
        ),
        "_diagnostics": run.diag,
        # Rerun pins: which measures kept their previous SQL (empty without previous_output).
        **pin_report(build.pipeline),
    }


def history_record(run: SinglePass, emitted: EmittedViews) -> DaxHistoryRecord:
    """What the run stores in conversion_history: the raw DAX extract and the views."""
    source_layers = emitted.source_layers
    return DaxHistoryRecord(
        raw_dax=build_raw_dax_extract(emitted.measures_for_validation),
        yaml_output=emitted.yaml_output,
        sql_output=emitted.sql_output,
        workspace_id=run.get("workspace_id"),
        dataset_id=run.get("dataset_id"),
        catalog=run.settings.catalog,
        schema=run.settings.schema,
        untranslatable_items=emitted.untranslatable_items or [],
        pbi_ucmv_mapping=emitted.pbi_ucmv_mapping or {},
        live_connections=emitted.live_connections or {},
        source_layer_ddl=source_layers.source_layer_ddl or {},
        pbi_only_ingestion_tasks=source_layers.pbi_only_ingestion_tasks or [],
        pbi_validation=source_layers.pbi_validation or {},
        reconciliation_skipped=run.recon_skipped,
    )
