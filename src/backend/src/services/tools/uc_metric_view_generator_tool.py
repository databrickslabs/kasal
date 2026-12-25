"""UC Metric View Generator Tool for CrewAI — full pipeline.

The tool class orchestrates the generation steps, which live in the
``uc_metric_view_generator_utils`` package. Its public surface (this module,
``UCMetricViewGeneratorSchema`` and ``UCMetricViewGeneratorTool``) is unchanged.
"""

import json
import logging
from types import ModuleType
from typing import Any, Callable, ClassVar, Optional, Tuple, Type

from pydantic import BaseModel, PrivateAttr

from src.services.tools.base import BaseTool
from src.services.tools.metric_view_utils.config_target import (
    add_notes as add_config_target_notes,
)
from src.services.tools.uc_metric_view_generator_utils.conversion_history_writer import (
    DaxHistoryRecord,
    save_dax_to_conversion_history,
)
from src.services.tools.uc_metric_view_generator_utils.db_fallback import (
    apply_db_fallback,
)
from src.services.tools.uc_metric_view_generator_utils.llm_config import (
    build_llm_config,
)
from src.services.tools.uc_metric_view_generator_utils.manual_overrides import (
    manual_overrides_of,
)
from src.services.tools.uc_metric_view_generator_utils.pbi_api_extraction import (
    extract_from_pbi_api,
    merge_extracted,
    validate_pbi_inputs,
)
from src.services.tools.uc_metric_view_generator_utils.pbi_extraction_fallbacks import (
    extract_measures_fallback,
    extract_mquery_fallback,
    import_generate_config,
    tmdl_tables_to_measures,
    tmdl_tables_to_mquery,
)
from src.services.tools.uc_metric_view_generator_utils.pbi_source import PbiSource
from src.services.tools.uc_metric_view_generator_utils.reconciliation_gate import (
    run_reconciliation_gate,
)
from src.services.tools.uc_metric_view_generator_utils.result_views import (
    build_fallback_extract,
    build_raw_dax_extract,
)
from src.services.tools.uc_metric_view_generator_utils.schema import (
    UCMetricViewGeneratorSchema,
)
from src.services.tools.uc_metric_view_generator_utils.shared_types import (
    RawInputs,
    parse_json_input,
    preinject_diagnostics,
)
from src.services.tools.uc_metric_view_generator_utils.single_pass import (
    CallSettings,
    EmittedViews,
    SinglePass,
    answer_of,
    build_pipeline,
    emit_views,
    history_record,
)

logger = logging.getLogger(__name__)


from src.services.tools.metric_view_utils.utils import (  # noqa: E402 - import follows module initialization
    run_async as _run_async,
)


def _attach_refinement_feedback(llm_config: dict | None, raw: object) -> None:
    """Iterative-reconciliation feedback for the DAX LLM, as ``{measure -> hint}`` on
    ``llm_config`` (only when the LLM fallback is on). Advisory: a feedback that does not parse
    is logged and left out."""
    if not raw or llm_config is None:
        return
    try:
        from src.services.tools.metric_view_utils.reconciliation import (
            feedback_to_prompt_map,
        )

        fb_map = feedback_to_prompt_map(parse_json_input(raw, None))
        if fb_map:
            llm_config["refinement_feedback_by_measure"] = fb_map
    except Exception as e:  # feedback is advisory
        logger.warning(
            "[UCMV] Could not parse refinement_feedback: %s", e, exc_info=True
        )


def _looks_like_json(v: Any) -> bool:
    if not isinstance(v, (str, list, dict)):
        return False
    if isinstance(v, (list, dict)):
        return True
    s = v.strip()
    return s.startswith("{") or s.startswith("[")


def _json_arg(kwargs: dict, defaults: dict, key: str) -> object:
    """A JSON-shaped argument: a valid kwarg, else the flow-injected default, else the kwarg."""
    kw_val = kwargs.get(key)
    default_val = defaults.get(key)
    # Prefer a valid kwarg; else the injected default; else the kwarg as-is.
    if kw_val is not None and _looks_like_json(kw_val):
        return kw_val
    if default_val is not None and _looks_like_json(default_val):
        if kw_val is not None and not _looks_like_json(kw_val):
            logger.warning(
                "[UCMV] agent passed non-JSON %s=%r; using flow-injected value instead",
                key,
                str(kw_val)[:40],
            )
        return default_val
    return kw_val or default_val


def _raw_inputs(get_json: Callable[[str], object]) -> RawInputs:
    """The JSON inputs as they arrived (``_json_arg`` reads each; asked in this order)."""
    measures_raw = get_json("measures_json") or "[]"
    mquery_raw = get_json("mquery_json") or "[]"
    relationships_raw = get_json("relationships_json")
    scan_raw = get_json("scan_data_json")
    visual_usage_raw = get_json("visual_usage_index")
    config_raw = get_json("config_json") or "{}"
    return RawInputs(
        measures=measures_raw,
        mquery=mquery_raw,
        config=config_raw,
        relationships=relationships_raw,
        scan=scan_raw,
        visual_usage=visual_usage_raw,
        implicit_column_measures=get_json("implicit_column_measures"),
    )


class UCMetricViewGeneratorTool(BaseTool):
    """Generate UC Metric View YAML + deploy SQL from PBI measures and MQuery data."""

    name: str = "UC Metric View Generator"
    description: str = (
        "Full pipeline: generates UC Metric View YAML + deploy SQL per fact table. "
        "TWO MODES: (1) API mode — provide workspace_id + dataset_id + PBI credentials, "
        "and the tool extracts measures, MQuery, and relationships from the PBI API automatically. "
        "(2) JSON mode — provide pre-extracted measures_json + mquery_json from upstream tools. "
        "Combines MQuery parsing, DAX translation (14+ patterns + LLM fallback), "
        "Kahn's dependency graph, join detection, and YAML/SQL emission."
    )
    args_schema: Type[BaseModel] = UCMetricViewGeneratorSchema
    _default_config: dict = PrivateAttr(default_factory=dict)
    #: Parameters a skill attached to the agent may fill (Configuration → Skills,
    #: tagged ``kasal-tool-param``) — see execution/kernel/skill_tool_context.py.
    skill_context_params: ClassVar[Tuple[str, ...]] = ("domain_context",)

    model_config = {"arbitrary_types_allowed": True, "extra": "allow"}

    def __init__(self, **kwargs: Any) -> None:
        config_keys = (
            "measures_json",
            "mquery_json",
            "relationships_json",
            "scan_data_json",
            "visual_usage_index",
            "implicit_column_measures",
            "report_scope",
            "config_json",
            "manual_overrides",
            "naming_config",
            "what_if_values",
            "source_columns_json",
            "domain_context",
            "refinement_feedback",
            "previous_output",
            "enable_reconciliation",
            "max_reconciliation_cycles",
            "reconciliation_target_pct",
            "reference_years",
            "warehouse_id",
            "prune_non_visual_measures",
            "catalog",
            "schema_name",
            "inner_dim_joins",
            "unflatten_tables",
            "use_llm_fallback",
            "validate_against_pbi",
            "translation_mode",
            "llm_model",
            "llm_workspace_url",
            "llm_token",
            "workspace_id",
            "dataset_id",
            "tenant_id",
            "client_id",
            "client_secret",
            "username",
            "password",
            "auth_method",
            "access_token",
            "pbi_api_base_url",
            "admin_client_id",
            "admin_client_secret",
            "allow_best_effort",
            "fact_source_map",
            "what_if_mode",
            "static_ranks",
            "selection_measures",
            "calendar_rows",
            "approximations",
            "approximation_scope",
        )
        default_config = {}
        for key in config_keys:
            val = kwargs.pop(key, None)
            if val is not None:
                default_config[key] = val
        super().__init__(**kwargs)
        self._default_config = default_config

    # ------------------------------------------------------------------
    # Delegating helpers. The logic lives in uc_metric_view_generator_utils;
    # these names stay on the class because callers and tests use them.
    # ------------------------------------------------------------------

    @staticmethod
    def _build_raw_dax_extract(measures: object) -> list:
        """Collect the full, untruncated original DAX expression per measure."""
        return build_raw_dax_extract(measures)

    @staticmethod
    def _build_fallback_extract(measures: object, mquery_entries: object) -> list:
        """Per-table tabular extract of M-Query source + associated measures/DAX."""
        return build_fallback_extract(measures, mquery_entries)

    @staticmethod
    def _import_generate_config() -> ModuleType:
        """Load the shared Power BI library through its canonical package."""
        return import_generate_config()

    @staticmethod
    def _tmdl_tables_to_measures(admin_tables: object) -> list:
        """Convert generate_config TMDL/admin table dict → UCMV measure shape."""
        return tmdl_tables_to_measures(admin_tables)

    @staticmethod
    def _tmdl_tables_to_mquery(admin_tables: object) -> list:
        """Convert generate_config TMDL table dict → UCMV mquery entry shape."""
        return tmdl_tables_to_mquery(admin_tables)

    def _extract_mquery_fallback(self, source: PbiSource) -> list:
        """Recover MQuery/table-source when the Admin Scanner fails for a Service Account."""
        return extract_mquery_fallback(
            load_generate_config=self._import_generate_config,
            run_async=_run_async,
            workspace_id=source.workspace_id,
            dataset_id=source.dataset_id,
            tenant_id=source.tenant_id,
            client_id=source.client_id,
            client_secret=source.client_secret,
            username=source.username,
            password=source.password,
            admin_client_id=source.admin_client_id,
            admin_client_secret=source.admin_client_secret,
        )

    def _extract_measures_fallback(self, source: PbiSource) -> list:
        """Recover measure DAX when Execute Queries/XMLA fails for a Service Account."""
        return extract_measures_fallback(
            load_generate_config=self._import_generate_config,
            workspace_id=source.workspace_id,
            dataset_id=source.dataset_id,
            tenant_id=source.tenant_id,
            client_id=source.client_id,
            client_secret=source.client_secret,
            username=source.username,
            password=source.password,
        )

    def _extract_from_pbi_api(self, source: PbiSource) -> dict:
        """Extract measures, MQuery, relationships, and scan data from PBI API.

        Returns dict with keys: measures, mquery, relationships, scan_data
        """
        return extract_from_pbi_api(
            workspace_id=source.workspace_id,
            dataset_id=source.dataset_id,
            tenant_id=source.tenant_id,
            client_id=source.client_id,
            client_secret=source.client_secret,
            username=source.username,
            password=source.password,
            auth_method=source.auth_method,
            access_token=source.access_token,
            load_generate_config=self._import_generate_config,
            run_async=_run_async,
            pbi_api_base_url=source.pbi_api_base_url,
            admin_client_id=source.admin_client_id,
            admin_client_secret=source.admin_client_secret,
        )

    def _validate_pbi_inputs(
        self, workspace_id: str, dataset_id: str, pbi_api_base_url: str
    ) -> tuple[bool, str]:
        """Validate PBI API inputs to prevent SSRF."""
        return validate_pbi_inputs(workspace_id, dataset_id, pbi_api_base_url)

    async def _save_dax_to_conversion_history(self, record: DaxHistoryRecord) -> None:
        """Persist the full raw DAX extract to conversion_history (fail-open)."""
        await save_dax_to_conversion_history(self, record)

    # ------------------------------------------------------------------
    # Generation
    # ------------------------------------------------------------------

    def _run(self, **kwargs: Any) -> str:
        def _get(key: str) -> Any:
            return kwargs.get(key) or self._default_config.get(key)

        # Iterative reconciliation: when requested (and not already inside the
        # loop), delegate to the generate→deploy→reconcile→refine orchestrator.
        # Falls through to single-pass, naming the reason, when it cannot run.
        loop_report, recon_skipped = run_reconciliation_gate(self, kwargs, _get)
        if loop_report is not None:
            return loop_report

        def _parse_json_input(raw_value: Any, default: Any) -> Any:
            return parse_json_input(raw_value, default)  # blank -> default, no error

        # JSON inputs (measures/mquery/config/relationships/scan) are injected into
        # _default_config by the flow handoff. A capable agent, told to "call the
        # tool with ALL inputs", often passes its OWN placeholder for these (e.g.
        # a description string or "<measures_json>") which is truthy and overrides
        # the good injected value via _get's `or` — then json.loads() fails at
        # char 0. Guard: for JSON-shaped fields, if the kwarg isn't valid JSON but
        # the injected default IS present, use the injected default.
        def _get_json(key: str) -> Any:
            return _json_arg(kwargs, self._default_config, key)

        raw = _raw_inputs(_get_json)
        diag = preinject_diagnostics(raw, getattr(self, "trace_context", None))

        # DB fallback: rebuild empty inputs from Crew 1's persisted extraction. It
        # runs BEFORE API-mode extraction, which is the true last resort.
        apply_db_fallback(tool=self, raw=raw, diag=diag, run_async=_run_async)
        error = self._api_extraction_error(raw, _get)
        if error:
            return error

        # LLM fallback config (opt-in). Domain context and the in-loop time-
        # intelligence flag ride along inside it.
        use_llm = _get("use_llm_fallback") or False
        llm_config = build_llm_config(
            use_llm=use_llm,
            llm_workspace_url=_get("llm_workspace_url"),
            llm_token=_get("llm_token"),
            llm_model=_get("llm_model"),
            translation_mode=_get("translation_mode"),
            domain_context=_get("domain_context"),
            in_recon_loop=bool(kwargs.get("_in_recon_loop")),
        )

        _attach_refinement_feedback(llm_config, _get_json("refinement_feedback"))
        try:
            measures = _parse_json_input(raw.measures, [])
            mquery_entries = _parse_json_input(raw.mquery, [])
            config = _parse_json_input(raw.config, {})
            overrides = manual_overrides_of(kwargs, self._default_config)
        except ValueError as e:  # a JSONDecodeError, or a malformed manual_overrides
            return json.dumps({"error": f"Invalid JSON input: {e}"})

        run = SinglePass(
            settings=CallSettings(
                catalog=_get("catalog") or "main",
                schema=_get("schema_name") or "default",
                inner_dim_joins=_get("inner_dim_joins") or False,
                unflatten_tables=_get("unflatten_tables") or False,
                use_llm=use_llm,
                llm_model=_get("llm_model"),
                prune_non_visual_measures=_get("prune_non_visual_measures"),
                allow_best_effort=_get("allow_best_effort"),
                fact_source_map=_get("fact_source_map"),
                validate_against_pbi=_get("validate_against_pbi"),
                access_token=_get("access_token"),
                workspace_id=_get("workspace_id"),
                dataset_id=_get("dataset_id"),
                pbi_api_base_url=_get("pbi_api_base_url"),
            ),
            kwargs=kwargs,
            get=_get,
            get_json=_get_json,
            raw=raw,
            diag=diag,
            recon_skipped=recon_skipped,
            llm_config=llm_config,
            measures=measures,
            mquery_entries=mquery_entries,
            config=config,
            overrides=overrides,
        )
        build = build_pipeline(run, _run_async)
        emitted = emit_views(run, build)
        output = answer_of(run, build, emitted)
        settings = run.settings
        add_config_target_notes(
            output, build.retargeted, config, settings.catalog, settings.schema
        )
        output_json = json.dumps(output, indent=2)
        self._store_history(run, emitted)
        return output_json

    def _api_extraction_error(
        self, raw: RawInputs, get: Callable[[str], Any]
    ) -> Optional[str]:
        """API extraction mode (PBI credentials provided): fill ``raw`` from the PBI API.

        Skipped entirely when the DB fallback already filled both measures and mquery:
        API-mode's live Admin Scanner trigger+poll (up to 5 minutes) would only redo that
        work. Returns the error answer when the inputs are refused or the extraction fails.
        """
        workspace_id = get("workspace_id")
        dataset_id = get("dataset_id")
        if not (
            workspace_id and dataset_id and (raw.measures == "[]" or raw.mquery == "[]")
        ):
            return None
        pbi_api_base_url = get("pbi_api_base_url") or ""
        valid, err_msg = self._validate_pbi_inputs(
            workspace_id, dataset_id, pbi_api_base_url
        )
        if not valid:
            return json.dumps({"error": f"PBI input validation failed: {err_msg}"})
        logger.info(
            "[UCMV] API extraction mode: workspace=%s, dataset=%s, token_provided=%s",
            workspace_id,
            dataset_id,
            bool(get("access_token")),
        )
        try:
            extracted = self._extract_from_pbi_api(
                PbiSource(
                    workspace_id=workspace_id,
                    dataset_id=dataset_id,
                    tenant_id=get("tenant_id") or "",
                    client_id=get("client_id") or "",
                    client_secret=get("client_secret") or "",
                    username=get("username") or "",
                    password=get("password") or "",
                    auth_method=get("auth_method"),
                    access_token=get("access_token") or "",
                    pbi_api_base_url=get("pbi_api_base_url") or "",
                    admin_client_id=get("admin_client_id") or "",
                    admin_client_secret=get("admin_client_secret") or "",
                )
            )
            # Use extracted data (override only when manually provided JSON is empty/default)
            merge_extracted(raw, extracted)
        except Exception as e:
            logger.exception("[UCMV] API extraction failed: %s", e)
            return json.dumps({"error": f"PBI API extraction failed: {e}"})
        return None

    def _store_history(self, run: SinglePass, emitted: EmittedViews) -> None:
        """Durable raw DAX persistence (Lakebase / conversion_history), fail-open."""
        try:
            _run_async(
                self._save_dax_to_conversion_history(history_record(run, emitted))
            )
        except Exception as hist_err:
            logger.warning(
                "[UCMVGenerator] conversion_history persistence skipped: %s",
                hist_err,
                exc_info=True,
            )
