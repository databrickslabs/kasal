"""Pipeline Config Generator Tool — calls PBI APIs directly, no LLM intermediation.

Wraps the Power BI pipeline configuration library as a CrewAI tool with its own Kasal UI config form (both SP credential sets).
"""

import json
import logging
from types import ModuleType
from typing import Any, Optional, Type

import requests
from pydantic import BaseModel, PrivateAttr

from src.services.powerbi.dataset_parameters import with_live_parameters
from src.services.tools.base import BaseTool
from src.services.tools.metric_view_utils.config_target import (
    stamp as stamp_config_target,
)
from src.services.tools.metric_view_utils.mquery_handoff import (
    build_ucmv_mquery,
    enrich_join_source_tables,
)
from src.services.tools.metric_view_utils.utils import run_async as _run_async
from src.services.tools.pipeline_config_generator_utils.credentials import (
    PbiCredential,
    admin_credential,
    data_credential,
    resolve_token,
)
from src.services.tools.pipeline_config_generator_utils.dax_enrichment import (
    enrich_config_from_dax,
)
from src.services.tools.pipeline_config_generator_utils.extraction_chain import (
    PbiExtractionMixin,
)
from src.services.tools.pipeline_config_generator_utils.extraction_outcome import (
    extraction_error,
    model_definition_warning,
)
from src.services.tools.pipeline_config_generator_utils.inputs import (
    ConfigGenInputs,
    input_error,
    resolve_inputs,
)
from src.services.tools.pipeline_config_generator_utils.output_assembly import (
    OutputParts,
    assemble_output,
    context_resolved,
    count_auto_and_todo,
    direct_mquery_count,
    implicit_column_measures,
    reconciliation_scaffolds,
    table_mquery_expressions,
    usage_ranking,
)
from src.services.tools.pipeline_config_generator_utils.persistence import (
    ExtractionRecord,
    save_conversion_history,
    save_powerbi_extraction,
)
from src.services.tools.pipeline_config_generator_utils.run_state import ConfigGenRun
from src.services.tools.pipeline_config_generator_utils.schema import (
    PipelineConfigGeneratorSchema,
)
from src.services.tools.pipeline_config_generator_utils.scope_outputs import (
    parse_tracked_tables,
    report_scope,
    semantic_snapshot,
    tracked_rows,
)
from src.services.tools.pipeline_config_generator_utils.source_access import (
    rejected_login_error,
)
from src.services.tools.pipeline_config_generator_utils.tmdl_config import (
    apply_tmdl_signals,
    harvest_tmdl_signals,
    merge_scanned_columns,
)
from src.services.tools.pipeline_config_generator_utils.ucmv_handoff import (
    DAX_TABLE_REF,
    build_ucmv_measures,
    resolve_measure_allocations,
)
from src.services.tools.pipeline_config_generator_utils.warehouse_enrichment import (
    detect_cross_fact_merge,
    enrich_fact_join_map_llm,
    enrich_filter_sets_from_warehouse,
    enrichment_entry,
)

logger = logging.getLogger(__name__)

# DAX ``Table[Column]`` reference, kept importable under its historical name
# (switch_decomposition.py cites it). Module-level because BaseTool is a Pydantic
# model; a class attribute would be treated as a model field.
_DAX_TABLE_REF = DAX_TABLE_REF


class PipelineConfigGeneratorTool(PbiExtractionMixin, BaseTool):
    """Generate pipeline_config.json by calling 4 PBI APIs directly.

    The extraction chain (API 1-4 and their fallbacks) is ``PbiExtractionMixin``
    (``pipeline_config_generator_utils/extraction_chain``).
    """

    name: str = "Pipeline Config Generator"
    description: str = (
        "Generate pipeline_config.json by calling 4 Power BI APIs directly — "
        "no LLM intermediation, no data truncation. Produces all 26 config keys "
        "with auto-filled values and TODO markers where human input is needed. "
        "Requires two credential sets — non-admin (Execute Queries API) and "
        "admin (Admin Scanner API) — each of which may be a Service Principal "
        "(client_id + client_secret) or a Service Account (client_id + username "
        "+ password). If the Admin Scanner rejects a Service Account token, it "
        "falls back to Fabric TMDL to read the model. Output is the full config "
        "JSON ready for the UC Metric View Generator (Tool 86)."
    )
    args_schema: Type[BaseModel] = PipelineConfigGeneratorSchema
    _default_config: dict = PrivateAttr(default_factory=dict)

    model_config = {"arbitrary_types_allowed": True, "extra": "allow"}

    def __init__(self, **kwargs: Any) -> None:
        config_keys = (
            "workspace_id",
            "dataset_id",
            "report_id",
            "tenant_id",
            "client_id",
            "client_secret",
            "username",
            "password",
            "access_token",
            "auth_method",
            "admin_client_id",
            "admin_client_secret",
            "admin_username",
            "admin_password",
            "catalog",
            "schema_name",
            # Optional warehouse-enrichment (P2/P3): when a warehouse_id is
            # supplied, config-gen runs SELECT DISTINCT / cross-fact probes to fill
            # keys the PBI APIs can't (filter-set values, fact-join strategy).
            "warehouse_id",
            "databricks_host",
            # Small PBI tables whose rows are semantics (semantic snapshot).
            "tracked_tables",
        )
        default_config = {}
        for key in config_keys:
            val = kwargs.pop(key, None)
            if val is not None:
                default_config[key] = val
        super().__init__(**kwargs)
        self._default_config = default_config

    def _resolve_execution_id(self) -> Optional[str]:
        """Job id used as the provenance key on persisted extraction rows.

        Prefers this instance's attached ``trace_context`` job_id, then falls
        back to the process-scoped current execution id. The fallback is what
        makes the handoff reliable: ToolFactory can rebuild this tool at
        task-execution time — after ``attach_tools_trace_context`` tagged an
        earlier instance — leaving ``self.trace_context`` empty. Without it the
        powerbi_extraction row is saved with a NULL execution_id and the UC
        Metric View Generator's DB-fallback cannot find it (0 views).
        """
        try:
            from src.services.execution.kernel.trace_context import (
                resolve_tool_execution_id,
            )

            return resolve_tool_execution_id(self)
        except Exception:
            logger.debug(
                "[PipelineConfigGen] trace context unavailable; using attached job id",
                exc_info=True,
            )
            return (getattr(self, "trace_context", None) or {}).get("job_id")

    def _run(self, **kwargs: Any) -> str:
        """Execute the pipeline config generation."""
        inputs = resolve_inputs(kwargs, self._default_config)
        error = input_error(inputs)
        if error:
            return json.dumps({"error": error})
        try:
            gen = self._import_generate_config()
            run = self._acquire_tokens(gen, inputs)
            self._extract_pbi_artifacts(run)
            error = rejected_login_error(
                run.admin_tables, run.warnings
            ) or extraction_error(run.failed, run.measures)
            if error:
                logger.error("[PipelineConfigGen] %s", error)
                return json.dumps({"error": error})
            config: dict = self._build_proposed_config(run)
            enrichment_log = self._enrich_config(run, config)
            output = self._assemble_output(run, config, enrichment_log)
            self._persist_run(run, config)
            return json.dumps(output, indent=2, default=str)
        except Exception as e:
            logger.exception("[PipelineConfigGen] Failed")
            return json.dumps({"error": str(e)})

    # ── Token acquisition ─────────────────────────────────────────────────

    def _acquire_tokens(self, gen: ModuleType, inputs: ConfigGenInputs) -> ConfigGenRun:
        """Resolve both credential sets through the shared AadService.

        Same auth path as the UC Metric View Generator: an explicit auth_method is
        honoured, otherwise Service Principal is tried first, then Service Account.
        """
        logger.info("[PipelineConfigGen] Acquiring tokens via shared AadService...")
        token = self._resolve_token(
            credential=data_credential(inputs), label="non-admin"
        )
        admin_token = self._resolve_token(
            credential=admin_credential(inputs), label="admin"
        )
        return ConfigGenRun(
            inputs=inputs,
            gen=gen,
            workspace_id=inputs.workspace_id or "",
            dataset_id=inputs.dataset_id or "",
            token=token,
            admin_token=admin_token,
        )

    # ── Config build and enrichment ───────────────────────────────────────

    def _build_proposed_config(self, run: ConfigGenRun) -> dict:
        """Build the config and derive the DAX-driven keys the UCMV tool needs."""
        logger.info("[PipelineConfigGen] Building config...")
        inputs = run.inputs
        config: dict = run.gen.build_config(
            run.relationships,
            run.measures,
            run.admin_tables,
            run.report_def,
            catalog=inputs.catalog,
            schema=inputs.schema,
        )
        # The target the names above were written for; a run elsewhere rewrites them.
        stamp_config_target(config, inputs.catalog, inputs.schema)
        if enrich_config_from_dax(config, run.measures):
            logger.info(
                "[PipelineConfigGen] DAX enrichment: %s filter sets, %s switch tables, %s measure resolutions",
                len(config.get("filter_sets", {})),
                len(config.get("switch_decompositions", {})),
                len(config.get("measure_resolutions", {})),
            )
        return with_live_parameters(config, run.token, run.workspace_id, run.dataset_id)

    def _enrich_config(self, run: ConfigGenRun, config: dict) -> list[dict]:
        """Additive enrichment post-pass. Returns the audit trail.

        Only writes a slot that is absent, empty or TODO, never a human or derived
        value. P1 is deterministic; P2/P3 need a warehouse; TMDL adds signals only
        the TMDL carries.
        """
        enrichment_log: list[dict] = []
        # P1 (always): join_key_map[dim].source_table from the dimension's M query.
        enrichment_log += self._enrich_source_tables_from_mquery(
            config, run.admin_tables, run.expressions
        )
        if run.inputs.warehouse_id:
            self._enrich_from_warehouse(run, config, enrichment_log)
        self._enrich_from_tmdl(run, config)
        return enrichment_log

    def _enrich_from_warehouse(
        self, run: ConfigGenRun, config: dict, enrichment_log: list[dict]
    ) -> None:
        """P2 (filter_sets) and P3 (fact_join_map). Enrichment never aborts config-gen."""
        from src.services.tools.async_bridge import run_async_with_context

        inputs = run.inputs
        warehouse_id = inputs.warehouse_id or ""
        try:
            enrichment_log += run_async_with_context(
                enrich_filter_sets_from_warehouse(
                    config,
                    run.admin_tables,
                    run.measures,
                    warehouse_id,
                    inputs.databricks_host,
                ),
                timeout=300,
            )
        except Exception as e:
            logger.warning(
                "[PipelineConfigGen] Warehouse filter_sets enrichment failed: %s",
                e,
                exc_info=True,
            )
            enrichment_log.append(
                enrichment_entry(
                    "P2", "filter_sets", "error", f"warehouse enrichment failed: {e}"
                )
            )

        # P3 is doubly gated: a warehouse AND a detected cross-fact merge. Without
        # the merge there is no LLM call (the cost gate).
        involved = detect_cross_fact_merge(run.relationships)
        if not involved:
            enrichment_log.append(
                enrichment_entry(
                    "P3",
                    "fact_join_map",
                    "skipped",
                    "no cross-fact merge detected (no LLM call)",
                )
            )
            return
        try:
            enrichment_log += run_async_with_context(
                enrich_fact_join_map_llm(
                    config, involved, warehouse_id, inputs.databricks_host
                ),
                timeout=300,
            )
        except Exception as e:
            logger.warning(
                "[PipelineConfigGen] fact_join_map enrichment failed: %s",
                e,
                exc_info=True,
            )
            enrichment_log.append(
                enrichment_entry(
                    "P3", "fact_join_map", "error", f"cross-fact enrichment failed: {e}"
                )
            )

    def _enrich_from_tmdl(self, run: ConfigGenRun, config: dict) -> None:
        """TMDL enrichment (calculated columns, fiscal calendars, measure metadata).

        Fail-open. When only the Admin Scanner ran, a Fabric TMDL fetch is attempted
        just for the signals it uniquely carries.
        """
        if not run.tmdl_parts and run.admin_tables and not run.tmdl_tried:
            self._fetch_enrichment_tmdl(run)
        if run.tmdl_parts:
            try:
                harvest_tmdl_signals(run, config)
            except Exception as e:
                logger.warning(
                    "[PipelineConfigGen] TMDL enrichment failed (non-fatal): %s",
                    e,
                    exc_info=True,
                )

        self._merge_scanned_calculated_columns(run, config)  # S6, Admin Scanner
        apply_tmdl_signals(run, config)

    def _fetch_enrichment_tmdl(self, run: ConfigGenRun) -> None:
        """The TMDL, asked only for the enrichment (the Admin Scanner gave the model)."""
        try:
            run.tmdl_parts = self._fetch_model_tmdl(run) or []
        except Exception as e:
            msg = model_definition_warning(f"{type(e).__name__}: {e}", False)
            logger.warning("[PipelineConfigGen] %s", msg, exc_info=True)
            run.warnings.append(msg)

    def _merge_scanned_calculated_columns(
        self, run: ConfigGenRun, config: dict
    ) -> None:
        """Add the calculated columns of the Admin Scanner result to ``run.calculated_columns``.

        TMDL keeps precedence per table (``merge_calculated_columns``). The scan also gives the
        DAX kind of each plain column of those tables, which the source-layer translator needs
        (``config['calculated_column_kinds']``). Fail-open: a scan that cannot be read adds
        nothing and the run continues as before.
        """
        if not run.scan_result:
            return
        try:
            merge_scanned_columns(run, config)
        except Exception as e:
            logger.warning(
                "[PipelineConfigGen] Admin Scanner calculated columns skipped: %s",
                e,
                exc_info=True,
            )

    # ── Output assembly ───────────────────────────────────────────────────

    def _assemble_output(
        self, run: ConfigGenRun, config: dict, enrichment_log: list[dict]
    ) -> dict:
        """The tool's JSON payload: config, UCMV handoff arrays, and a summary."""
        # Measured before the handoff below adds keys to config, as before.
        config_json = json.dumps(config, default=str)
        auto_count, todo_count = count_auto_and_todo(config)

        # UCMV handoff payload. The downstream UC Metric View Generator runs in
        # JSON mode and builds from measures_json + mquery_json, not the pipeline
        # config, so both arrays are emitted here in UCMV's own shape.
        ucmv_measures: list[dict] = self._build_ucmv_measures(
            run.measures, admin_tables=run.admin_tables, config=config
        )
        ucmv_mquery = self._build_ucmv_mquery(
            run.admin_tables, run.expressions, run.warnings
        )
        if run.measure_metadata:
            self._apply_measure_metadata(ucmv_measures, run.measure_metadata)
        implicit = self._implicit_column_measures(run, config, ucmv_measures)
        direct_resolved = self._count_direct_mquery(run.admin_tables)
        with_context = context_resolved(ucmv_mquery)
        ranking = usage_ranking(config, ucmv_measures)
        config["table_mquery_expressions"] = table_mquery_expressions(run.admin_tables)
        rec_scaffolds = self._reconciliation_scaffolds(run, config, ucmv_measures)
        scope = self._scope_outputs(run, config)
        trace_context = getattr(self, "trace_context", None)
        output = assemble_output(
            run,
            config,
            OutputParts(
                config_json=config_json,
                auto_count=auto_count,
                todo_count=todo_count,
                ucmv_measures=ucmv_measures,
                ucmv_mquery=ucmv_mquery,
                implicit_column_measures=implicit,
                direct_resolved=direct_resolved,
                context_resolved=with_context,
                usage_ranking=ranking,
                rec_scaffolds=rec_scaffolds,
                scope_outputs=scope,
                enrichment_log=enrichment_log,
                trace_context_seen=(
                    dict(trace_context or {})
                    if isinstance(trace_context, dict)
                    else trace_context
                ),
            ),
        )

        logger.info(
            "[PipelineConfigGen] Done: %s auto-filled, %s need review, %s TODO markers",
            auto_count,
            todo_count,
            config_json.count("TODO"),
        )
        return output

    @staticmethod
    def _apply_measure_metadata(
        ucmv_measures: list[dict], measure_metadata: dict
    ) -> None:
        """rec#9: inject description/display_name/comment from TMDL measure tags."""
        try:
            from src.services.tools.metric_view_utils.tmdl_enrichment import (
                enrich_ucmv_measures_with_metadata,
            )

            enrich_ucmv_measures_with_metadata(ucmv_measures, measure_metadata)
        except Exception as e:
            logger.warning(
                "[PipelineConfigGen] measure metadata enrichment failed: %s",
                e,
                exc_info=True,
            )

    def _scope_outputs(self, run: ConfigGenRun, config: dict) -> dict:
        """``report_scope`` + ``semantic_snapshot`` (``pipeline_config_generator_utils/scope_outputs``)."""
        from src.services.powerbi.pipeline_config import _execute_queries

        def dax(query: str) -> requests.Response:
            return _execute_queries(run.token, run.workspace_id, run.dataset_id, query)

        tables = parse_tracked_tables(self._default_config.get("tracked_tables"))
        tracked = tracked_rows(tables, dax, run.warnings) if tables else None
        scope = report_scope(
            run.tmdl_parts, run.report_def, run.relationships, config,
            scan_result=run.scan_result, dataset_id=run.dataset_id, report_id=run.report_id or "",
        )  # fmt: skip
        snapshot = semantic_snapshot(
            run.tmdl_parts, run.report_def, run.relationships, tracked=tracked
        )
        return {"report_scope": scope, "semantic_snapshot": snapshot}

    def _implicit_column_measures(
        self, run: ConfigGenRun, config: dict, ucmv_measures: list[dict]
    ) -> dict:
        """Implicit-aggregation columns drawn in a visual with no named measure behind them."""
        if not run.visual_usage_index:
            return {}
        try:
            return implicit_column_measures(run, config, ucmv_measures)
        except Exception as e:
            logger.warning(
                "[PipelineConfigGen] Implicit column measure detection failed: %s",
                e,
                exc_info=True,
            )
            return {}

    @staticmethod
    def _count_direct_mquery(admin_tables: dict) -> Optional[int]:
        """Tables that resolve through the direct M path alone (no ``expressions``).

        Diagnostic: when this equals the context-aware count although expressions
        were captured, the context half is not contributing at runtime (a stale
        deploy rather than a data problem). ``None`` when the probe is unavailable.
        """
        try:
            return direct_mquery_count(admin_tables)
        except Exception:
            logger.debug(
                "[PipelineConfigGen] direct M-resolve diagnostic unavailable",
                exc_info=True,
            )
            return None

    def _reconciliation_scaffolds(
        self, run: ConfigGenRun, config: dict, ucmv_measures: list[dict]
    ) -> list[dict]:
        """rec#10: dqa/kpi_reconciliation scaffolds, one per fact (fail-open)."""
        try:
            return reconciliation_scaffolds(run, config, ucmv_measures)
        except Exception as e:
            logger.warning(
                "[PipelineConfigGen] reconciliation scaffold build failed (non-fatal): %s",
                e,
                exc_info=True,
            )
            return []

    # ── Durable persistence ───────────────────────────────────────────────

    def _persist_run(self, run: ConfigGenRun, config: dict) -> None:
        """Write conversion_history, then powerbi_extraction. Both fail open."""
        record = ExtractionRecord(
            measures=run.measures,
            config=config,
            relationships=run.relationships,
            admin_tables=run.admin_tables,
            workspace_id=run.workspace_id,
            dataset_id=run.dataset_id,
            report_def=run.report_def,
            warnings=run.warnings,
            report_id=run.report_id,
            expressions=run.expressions,
        )
        try:
            _run_async(self._save_to_conversion_history(record))
        except Exception as e:
            logger.warning(
                "[PipelineConfigGen] conversion_history persistence skipped: %s",
                e,
                exc_info=True,
            )
        try:
            _run_async(self._save_powerbi_extraction(record))
        except Exception as e:
            logger.warning(
                "[PipelineConfigGen] powerbi_extraction persistence skipped: %s",
                e,
                exc_info=True,
            )

    async def _save_to_conversion_history(self, record: ExtractionRecord) -> None:
        """Persist the config-gen result to conversion_history (fail-open)."""
        await save_conversion_history(record, self._resolve_execution_id)

    async def _save_powerbi_extraction(self, record: ExtractionRecord) -> None:
        """Persist the full raw extraction to powerbi_extraction (fail-open)."""
        await save_powerbi_extraction(record, self._resolve_execution_id)

    # ── Thin delegates to the helper modules (stable call surface) ────────

    @staticmethod
    def _resolve_measure_allocations(
        dax: str,
        home_table: str,
        fact_tables: set,
        table_lookup: dict,
    ) -> list[dict]:
        """See ``ucmv_handoff.resolve_measure_allocations``."""
        return resolve_measure_allocations(dax, home_table, fact_tables, table_lookup)

    @staticmethod
    def _build_ucmv_measures(
        measures: list[dict],
        admin_tables: Optional[dict] = None,
        config: Optional[dict] = None,
    ) -> list[dict]:
        """See ``ucmv_handoff.build_ucmv_measures``."""
        return build_ucmv_measures(measures, admin_tables=admin_tables, config=config)

    @staticmethod
    def _build_ucmv_mquery(
        admin_tables: dict,
        expressions: dict | None = None,
        warnings: list[str] | None = None,
    ) -> list[dict]:
        """admin_tables -> the UCMV ``mquery_json`` entries (see
        ``metric_view_utils.mquery_handoff.build_ucmv_mquery``)."""
        return build_ucmv_mquery(admin_tables, expressions, warnings)

    @staticmethod
    def _enrich_source_tables_from_mquery(
        config: dict, admin_tables: dict, expressions: dict | None = None
    ) -> list[dict]:
        """P1: fill ``join_key_map[dim].source_table`` from the dimension's M,
        only when that M keeps every row of the table (see
        ``metric_view_utils.mquery_handoff.enrich_join_source_tables``)."""
        return enrich_join_source_tables(config, admin_tables, expressions)

    @staticmethod
    def _import_generate_config() -> ModuleType:
        """Load the shared Power BI library through its canonical package."""
        from src.services.powerbi import pipeline_config

        return pipeline_config

    @staticmethod
    def _resolve_token(*, credential: PbiCredential, label: str) -> str:
        """Resolve a Power BI token via the shared AadService (``credentials.resolve_token``).

        Same auth path as the UC Metric View Generator: honours an explicit
        ``auth_method``; otherwise auto-detects Service Principal first, then
        Service Account.
        """
        return resolve_token(credential, label)
