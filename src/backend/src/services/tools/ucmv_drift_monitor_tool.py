"""UCMV Drift Monitor Tool — keep deployed UC metric views in sync with Power BI.

WHY: a metric view generated from a Power BI model and verified by a human starts
drifting the moment the PBI model changes — a measure's DAX is edited, a new KPI is
added, an old one removed. Re-running the full generator would re-translate (and
possibly change) every verified measure. This tool instead:

  1. extracts today's model with the Pipeline Config Generator (same PBI APIs and
     credentials as the conversion pipeline — visuals are not compared),
  2. reads each monitored metric view's DEPLOYED YAML from Unity Catalog (the
     verified baseline),
  3. classifies every measure (unchanged / changed / new / removed / unassigned),
  4. translates ONLY new and changed measures (UC Metric View Generator on that
     subset), and
  5. patches them into the baseline YAML — appending, never rewriting — with a
     structural check that nothing else in the verified view moved.

PROPOSE ONLY. Nothing is deployed; the output's ``yaml`` key feeds the Metric View
Deployer (tool 88) after review.

Logic lives in ``metric_view_utils/drift/``; this class only wires real I/O into it.
"""

import json
import logging
from collections.abc import Callable, Mapping
from typing import TYPE_CHECKING, ClassVar, Optional, Tuple, Type

from pydantic import BaseModel, Field, PrivateAttr

from src.services.tools.base import BaseTool
from src.services.tools.metric_view_utils.raw_fields import (
    as_map,
    opt_str,
    write_confirmed,
)

if TYPE_CHECKING:
    from src.services.tools.metric_view_utils.drift.semantic_step import SyncReport

logger = logging.getLogger(__name__)

# Reads one setting: the task-form value, or the configured default.
Getter = Callable[[str], object]

# Forwarded verbatim to the Pipeline Config Generator.
_PBI_KEYS = (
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
    "tracked_tables",
)
_OWN_KEYS = (
    "ucmv_names",
    "warehouse_id",
    "databricks_host",
    "catalog",
    "schema_name",
    "llm_compare_legacy",
    "apply_suspected_changes",
    "llm_model",
    "domain_context",
    "naming_config",
    "max_semantic_measures",
    "semantic_baseline",
    "semantic_snapshot_table",
    "report_scope",
    "semantic_ignore",
    "semantic_proposals",
    "scope_review_choices",
)
_DEFAULT_LLM = "databricks-claude-sonnet-4-5"


class UCMVDriftMonitorSchema(BaseModel):
    """Input schema for UCMVDriftMonitorTool. Normally all values come from the task form.

    Every option defaults to ``None`` here, never to its effective value:
    ``BaseTool.run`` passes the schema's defaults on as arguments, and an
    argument beats the configured value. The defaults live where ``_run``
    reads the options.
    """

    ucmv_names: Optional[str] = Field(
        None,
        description=(
            "Deployed metric views to monitor: catalog.schema.view names (or Catalog "
            "Explorer URLs), as a JSON list or one per line / comma-separated."
        ),
    )
    warehouse_id: Optional[str] = Field(
        None, description="SQL warehouse used to read the deployed views."
    )
    databricks_host: Optional[str] = Field(
        None, description="Workspace URL override (optional)."
    )
    workspace_id: Optional[str] = Field(None, description="Power BI workspace GUID.")
    dataset_id: Optional[str] = Field(
        None, description="Power BI dataset / semantic model GUID."
    )
    report_id: Optional[str] = Field(
        None, description="Power BI report GUID (optional)."
    )
    llm_compare_legacy: Optional[bool] = Field(
        None,
        description=(
            "For views deployed before DAX fingerprinting, ask an LLM whether today's DAX "
            "still matches the deployed SQL (costs tokens; batched). Default: true."
        ),
    )
    apply_suspected_changes: Optional[bool] = Field(
        None,
        description=(
            "Also patch measures the LLM only SUSPECTS changed (default: show, don't "
            "apply). A tool configured with apply_suspected_changes=false stays show-"
            "only whatever is passed here; false here always shows only."
        ),
    )
    semantic_snapshot_table: Optional[str] = Field(
        None,
        description=(
            "catalog.schema.table that keeps Power BI semantic snapshots between runs "
            "(created on first use; the first run stores the baseline). Enables the "
            "semantic sync: table / column / relationship / Power Query / RLS / page changes."
        ),
    )
    semantic_baseline: Optional[str] = Field(
        None,
        description="JSON semantic snapshot of a previous run (instead of semantic_snapshot_table).",
    )
    report_scope: Optional[str] = Field(
        None,
        description=(
            "The report's signed-off scope table (CSV text, or JSON rows) — routes each "
            "semantic change to the Databricks object it affects (mirrored_as)."
        ),
    )
    semantic_ignore: Optional[str] = Field(
        None,
        description=(
            'JSON list of {"object_type", "pbi_table", "name", "reason"}: objects that '
            "change without a change in meaning (e.g. a load-date parameter)."
        ),
    )
    scope_review_choices: Optional[str] = Field(
        None,
        description=(
            'JSON {bucket: "accept" | decision | "link"} for the scope review buckets; the '
            "updated scope table comes back as semantic_sync.scope_csv."
        ),
    )
    semantic_proposals: Optional[bool] = Field(
        None,
        description=(
            "Ask the LLM for a proposal per semantic change that needs action (max 40; "
            "never applied). Default: true."
        ),
    )


def _as_count(value: object, default: int) -> int:
    """An integer setting; unset/falsy values fall back to ``default``."""
    if not value:
        return default
    if isinstance(value, (int, float, str)):
        return int(value)
    return default


class UCMVDriftMonitorTool(BaseTool):
    """Detect drift between deployed UC metric views and their Power BI model."""

    name: str = "UCMV Drift Monitor"
    description: str = (
        "Compares deployed Unity Catalog metric views against the CURRENT Power BI "
        "semantic model they were generated from. Reads each view's deployed YAML as "
        "the verified baseline, extracts today's measures from Power BI, and reports "
        "per measure: unchanged, changed in PBI, new in PBI, removed from PBI, or "
        "unassigned. New and changed measures are translated (DAX→SQL, LLM fallback) "
        "and appended to the baseline YAML without touching anything else; a "
        "structural check rejects any patch that alters the verified view. Read-only: "
        "produces a proposal for the Metric View Deployer, never deploys."
    )
    args_schema: Type[BaseModel] = UCMVDriftMonitorSchema
    _default_config: dict = PrivateAttr(default_factory=dict)
    #: Parameters a skill attached to the agent may fill (Configuration → Skills,
    #: tagged ``kasal-tool-param``) — see execution/kernel/skill_tool_context.py.
    skill_context_params: ClassVar[Tuple[str, ...]] = ("domain_context",)

    model_config = {"arbitrary_types_allowed": True, "extra": "allow"}

    def __init__(self, **kwargs: object) -> None:
        default_config: dict[str, object] = {}
        for key in _PBI_KEYS + _OWN_KEYS:
            val = kwargs.pop(key, None)
            if val is not None:
                default_config[key] = val
        super().__init__(**kwargs)
        self._default_config = default_config

    # ------------------------------------------------------------------
    # I/O wiring
    # ------------------------------------------------------------------
    def _extract(self, get: Getter, catalog: str, schema: str) -> dict[str, object]:
        from src.services.tools.pipeline_config_generator_tool import (
            PipelineConfigGeneratorTool,
        )

        cfg = {k: get(k) for k in _PBI_KEYS if get(k) not in (None, "")}
        # No warehouse_id: extraction stays the deterministic, LLM-free P1 path.
        tool = PipelineConfigGeneratorTool(catalog=catalog, schema_name=schema, **cfg)
        extraction: dict[str, object] = json.loads(tool._run())
        return extraction

    def _sql_fn(self, get: Getter, warehouse_id: str) -> Callable[[str], dict]:
        from src.services.tools.metric_view_deployer_tool import MetricViewDeployerTool
        from src.utils.telemetry import KasalProduct, get_user_agent_header
        from src.utils.url_security import is_trusted_databricks_host

        deployer = MetricViewDeployerTool()
        auth = deployer._authenticate(
            host_override=opt_str(get("databricks_host")) or None
        )
        if not auth:
            raise RuntimeError("Databricks authentication failed")
        url = (auth.workspace_url or "").rstrip("/")
        if not url or not is_trusted_databricks_host(url):
            raise RuntimeError(
                "workspace URL is not configured or not a trusted Databricks host"
            )
        headers = auth.get_headers()
        headers.update(get_user_agent_header(KasalProduct.POWERBI))

        def _run(statement: str) -> dict:
            return MetricViewDeployerTool._execute_sql_sync(
                statement, url, warehouse_id, headers
            )

        return _run

    def _generate_fn(
        self, get: Getter, extraction: dict[str, object], catalog: str, schema: str
    ) -> Callable[[list[dict], Mapping[str, object]], dict]:
        from src.services.tools.uc_metric_view_generator_tool import (
            UCMetricViewGeneratorTool,
        )

        def _gen(measures: list[dict], overrides: Mapping[str, object]) -> dict:
            # The deployed views' binding (read mode, its namespace and columns)
            # wins over the extraction's, so new SQL names the views' columns.
            config = {
                **as_map(extraction.get("proposed_config")),
                **as_map(overrides.get("config")),
            }
            cfg: dict[str, object] = {
                "measures_json": json.dumps(measures),
                "mquery_json": json.dumps(extraction.get("mquery_json") or []),
                "relationships_json": json.dumps(
                    extraction.get("relationships_json") or []
                ),
                "config_json": json.dumps(config),
                "visual_usage_index": json.dumps(
                    extraction.get("visual_usage_index") or {}
                ),
                "use_llm_fallback": True,
                "llm_model": get("llm_model") or _DEFAULT_LLM,
                "catalog": str(overrides.get("catalog") or catalog),
                "schema_name": str(overrides.get("schema_name") or schema),
            }
            if overrides.get("source_columns_json"):
                cfg["source_columns_json"] = overrides["source_columns_json"]
            for k in ("domain_context", "naming_config"):
                if get(k):
                    cfg[k] = get(k)
            # No warehouse_id → the generator stays single-pass (no reconciliation).
            out = UCMetricViewGeneratorTool(**cfg)._run()
            if isinstance(out, str):
                parsed: dict = json.loads(out)
                return parsed
            return dict(as_map(out))

        return _gen

    def _complete_fn(self, model: str) -> Callable[[str, str], Optional[str]]:
        from src.services.tools.async_bridge import run_async_with_context
        from src.services.tools.metric_view_utils.dax_llm_fallback import _call_llm

        def _complete(system_prompt: str, user_prompt: str) -> Optional[str]:
            res = run_async_with_context(
                _call_llm(user_prompt, system_prompt, model, max_tokens=4000),
                timeout=300,
            )
            content = as_map(res).get("content")
            return content if isinstance(content, str) else None

        return _complete

    # ------------------------------------------------------------------
    # Run
    # ------------------------------------------------------------------
    def _run(self, **kwargs: object) -> str:
        from src.services.tools.metric_view_utils.drift import run_drift_check
        from src.services.tools.metric_view_utils.drift.baseline import (
            parse_view_names,
            split_full_name,
        )

        def get(key: str) -> object:
            # Agents often pass their own empty placeholders; never let "" shadow
            # the value configured in the task form.
            val = kwargs.get(key)
            if val is None or val == "" or val == [] or val == {}:
                return self._default_config.get(key)
            return val

        def _fail(msg: str) -> str:
            logger.error("[UCMVDrift] %s", msg)
            return json.dumps(
                {
                    "drift_monitor": True,
                    "error": msg,
                    "views": [],
                    "summary": {"views_checked": 0},
                }
            )

        views = parse_view_names(get("ucmv_names"))
        if not views:
            return _fail(
                "ucmv_names is required: one or more catalog.schema.view metric views to monitor."
            )
        bad = [v for v in views if not split_full_name(v)]
        if bad:
            return _fail(f"not catalog.schema.view names: {bad}")
        warehouse_id = str(get("warehouse_id") or "")
        if not warehouse_id:
            return _fail("warehouse_id is required to read the deployed metric views.")

        first = split_full_name(views[0]) or ("main", "default", "")
        catalog = str(get("catalog") or first[0])
        schema = str(get("schema_name") or first[1])

        try:
            extraction = self._extract(get, catalog, schema)
        except Exception as exc:  # noqa: BLE001 — returned as error
            return _fail(f"Power BI extraction failed: {exc}")
        if extraction.get("error"):
            return _fail(f"Power BI extraction failed: {extraction['error']}")

        try:
            sql_fn = self._sql_fn(get, warehouse_id)
        except Exception as exc:  # noqa: BLE001 — returned as error
            return _fail(f"cannot connect to Databricks: {exc}")

        model = str(get("llm_model") or _DEFAULT_LLM)
        compare_legacy = get("llm_compare_legacy")
        complete_fn = (
            self._complete_fn(model)
            if compare_legacy in (None, True, "true", "True")
            else None
        )
        # A lock, not a preference: a configured "show, don't apply" holds.
        apply_suspected = write_confirmed(
            kwargs.get("apply_suspected_changes"),
            self._default_config.get("apply_suspected_changes"),
        )

        report = run_drift_check(
            views,
            extraction,
            sql_fn=sql_fn,
            generate_fn=self._generate_fn(get, extraction, catalog, schema),
            complete_fn=complete_fn,
            apply_suspected_changes=apply_suspected,
            max_semantic_measures=_as_count(get("max_semantic_measures"), 300),
        )
        summary = as_map(extraction.get("summary"))
        report["pbi"] = {
            "workspace_id": get("workspace_id"),
            "dataset_id": get("dataset_id"),
            "report_id": get("report_id"),
            "measures_extracted": summary.get("measures_extracted"),
            "dax_degraded": summary.get("dax_degraded"),
        }
        if summary.get("dax_degraded"):
            report["warnings"].insert(
                0,
                "Power BI returned bare DAX for most measures — fingerprints of today's "
                "DAX are unreliable, so 'changed' results may be false positives.",
            )
        report["warnings"].extend(extraction.get("warnings") or [])
        report["semantic_sync"] = self._semantic_sync(
            get, extraction, report, sql_fn, model
        )
        return json.dumps(report, indent=2, default=str)

    def _semantic_sync(
        self,
        get: Getter,
        extraction: dict[str, object],
        report: dict,
        sql_fn: Callable[[str], dict],
        model: str,
    ) -> "SyncReport":
        from src.services.tools.metric_view_utils.drift.semantic_step import (
            run_semantic_sync,
        )

        wants_proposals = get("semantic_proposals") not in (False, "false", "False")
        return run_semantic_sync(
            as_map(extraction.get("semantic_snapshot")),
            baseline=get("semantic_baseline"),
            scope=get("report_scope"),
            draft_scope=extraction.get("report_scope"),
            ignore=get("semantic_ignore"),
            drift_report=report,
            complete_fn=self._complete_fn(model) if wants_proposals else None,
            sql_fn=sql_fn,
            snapshot_table=str(get("semantic_snapshot_table") or ""),
            dataset_id=str(get("dataset_id") or ""),
            report_id=str(get("report_id") or ""),
            review_choices=get("scope_review_choices"),
        )
