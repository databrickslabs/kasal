"""PBI Visual-UCMV Mapper Tool for CrewAI.

Takes Power BI report visuals (from tool 78 output) and deployed UCMV definitions
(flow-injected ucmv_output) and uses an LLM to map each visual to a UC Metric View
metric view with correct measures, dimensions, and generates executable SQL using
MEASURE() syntax.

Output JSON feeds directly into the Databricks Dashboard Creator (tool 95).
"""

import json
import logging
import re
from typing import TYPE_CHECKING, Any, Optional, Type

from pydantic import BaseModel, Field, PrivateAttr

from src.services.tools.base import BaseTool
from src.services.tools.dashboard_creator_utils.report_items import (
    resolve_slicers,
    split_report_items,
)

# SEC #3: dashboard SQL becomes a stored Lakeview dataset query that runs when
# the dashboard opens — one read-only SELECT only (shared with the M-Query
# pipeline, which executes model-derived SQL the same way).
from src.services.tools.metric_view_utils.sql_guard import (
    is_read_only_select as _is_safe_select_sql,
)

if TYPE_CHECKING:
    from src.utils.databricks_auth import AuthContext

logger = logging.getLogger(__name__)


def _q(name: str, dotted: bool = False) -> str:
    """Back-quote an identifier for Spark SQL, escaping embedded backticks, so a
    model-supplied name cannot leave it. ``dotted`` quotes ``a.b.c`` part by part."""
    parts = str(name).split(".") if dotted else [str(name)]
    return ".".join("`" + p.replace("`", "``") + "`" for p in parts)


def _with_visual_facts(mappings: list, visuals: list, view_formats: dict) -> list:
    """Title and measure formats from the report, applied over what the model returned.

    The title is the one the author set on the visual (or Power BI's automatic one, see
    ``services/powerbi/visual_titles``); a hidden title leaves the widget without one. The model's
    ``chart_title`` is kept only when the report gives no title. Each mapping gets the ``format``
    of its measures from the deployed metric view (``measure_formats``).
    """
    titles = {str(v.get("visual_id")): v for v in visuals if isinstance(v, dict)}
    out: list = []
    for m in mappings:
        if not isinstance(m, dict):
            continue
        visual = titles.get(str(m.get("visual_id")))
        if visual is not None:
            shown = visual.get("title_shown") is not False
            text = str(visual.get("title") or "")
            m["title_shown"] = shown
            if not shown:
                m["chart_title"] = ""
            elif text:
                m["chart_title"] = text
        formats = view_formats.get(str(m.get("ucmv_view") or ""), {})
        m["measure_formats"] = {
            name: formats[name] for name in (m.get("measures") or []) if name in formats
        }
        out.append(m)
    return out


class PBIVisualUCMVMapperSchema(BaseModel):
    """Input schema for PBIVisualUCMVMapperTool."""

    report_references_override: Optional[str] = Field(
        None,
        description="Manually uploaded tool 78 JSON output — skips live PBI extraction when provided",
    )
    report_references_json: Optional[str] = Field(
        None,
        description="Tool 78 JSON output with reports/pages/visuals (auto-injected by flow)",
    )
    ucmv_output: Optional[str] = Field(
        None,
        description="Deployed UCMV definitions with yaml + deployment_results (auto-injected by flow)",
    )
    measures_json: Optional[str] = Field(
        None, description="DAX measures with translations from tool 73 (optional)"
    )
    catalog: Optional[str] = Field(
        None, description="UC catalog where metric views are deployed"
    )
    schema_name: Optional[str] = Field(None, description="UC schema")
    dashboard_title: Optional[str] = Field(
        None, description="Title for the resulting dashboard"
    )
    # NOTE: connection / LLM plumbing (databricks_host, llm_model) is
    # deliberately NOT part of this schema. Those values are injected at
    # tool-construction time from tool_configs (see __init__) — exposing them
    # as LLM-fillable parameters bloats every LLM call.


class PBIVisualUCMVMapperTool(BaseTool):
    """Map Power BI report visuals to deployed UC Metric View metric views using LLM."""

    name: str = "PBI Visual-UCMV Mapper"
    description: str = (
        "Maps Power BI report visuals to deployed UC Metric View metric views. "
        "Takes Power BI Report References (tool 78) output and ucmv_output (from flow injection) "
        "and uses an LLM to match each visual's PBI measures to UCMV SQL measures, identify the "
        "correct metric view, determine grouping dimensions, and generate executable Databricks SQL "
        "with MEASURE() syntax. Output feeds directly into the Dashboard Creator (tool 95). "
        "Part of the CI/CD dashboard pipeline: Report References → UCMV Mapper → Dashboard Creator."
    )
    args_schema: Type[BaseModel] = PBIVisualUCMVMapperSchema
    _default_config: dict = PrivateAttr(default_factory=dict)

    model_config = {"arbitrary_types_allowed": True, "extra": "allow"}

    def __init__(self, **kwargs: Any) -> None:
        config_keys = (
            "report_references_override",
            "report_references_json",
            "ucmv_output",
            "measures_json",
            "catalog",
            "schema_name",
            "dashboard_title",
            "databricks_host",
            "llm_model",
        )
        # Seed ucmv_output so flow_methods.py injection check fires
        default_config: dict = {"ucmv_output": None}
        for key in config_keys:
            val = kwargs.pop(key, None)
            if val is not None:
                default_config[key] = val
        super().__init__(**kwargs)
        self._default_config = default_config

    def _authenticate(
        self, host_override: Optional[str] = None
    ) -> Optional["AuthContext"]:
        """Obtain an AuthContext synchronously (OBO → PAT → SPN).

        ``host_override`` (the ``databricks_host`` input) may only re-spell the
        credential's own workspace; any other host is refused (audit N1/F3a).
        Kept as a method so tests can patch it.
        """
        from src.services.tools.databricks_tool_utils import resolve_tool_auth

        return resolve_tool_auth(host_override)

    # ──────────────────────────────────────────────────────────────────────────
    # Parsing helpers
    # ──────────────────────────────────────────────────────────────────────────

    @staticmethod
    def _parse_report_references(raw: str) -> dict:
        """Parse tool 78 JSON output."""
        try:
            data = json.loads(raw) if isinstance(raw, str) else raw
            return data if isinstance(data, dict) else {}
        except Exception:
            return {}

    @staticmethod
    def _parse_ucmv_output(raw: str) -> dict:
        """Parse ucmv_output to extract yaml specs and deployment results."""
        try:
            data = json.loads(raw) if isinstance(raw, str) else raw
            return data if isinstance(data, dict) else {}
        except Exception:
            return {}

    @staticmethod
    def _parse_yaml_spec(yaml_str: str) -> dict:
        """Parse a single YAML spec string."""
        try:
            import yaml as _yaml

            return _yaml.safe_load(yaml_str) or {}
        except Exception:
            return {}

    def _build_ucmv_summaries(self, ucmv_data: dict, catalog: str, schema: str) -> list:
        """Build concise metric view summaries for the LLM prompt."""
        summaries = []
        yaml_specs = ucmv_data.get("yaml", {})
        deployment_results = ucmv_data.get("deployment_results", {})

        for key, yaml_str in yaml_specs.items():
            if not yaml_str or not yaml_str.strip():
                continue
            spec = self._parse_yaml_spec(yaml_str)
            safe_key = re.sub(r"[^a-zA-Z0-9_]", "_", key.lower())

            # Prefer actual deployed view name from deployment_results
            view_name = f"{catalog}.{schema}.{safe_key}"
            dep_result = deployment_results.get(key, {})
            if dep_result.get("view_name"):
                view_name = dep_result["view_name"]

            dims = [
                d.get("name", "")
                for d in (spec.get("dimensions") or [])[:20]
                if d.get("name")
            ]
            meas = [
                m.get("name", "")
                for m in (spec.get("measures") or [])[:20]
                if m.get("name")
            ]
            comment = (spec.get("comment") or "").split("\n")[0]
            summaries.append(
                {
                    "view_name": view_name,
                    "key": key,
                    "comment": comment,
                    "dimensions": dims,
                    "measures": meas,
                }
            )
        return summaries

    def _view_dimensions(self, ucmv_data: dict, summaries: list) -> dict:
        """Every dimension name of each deployed metric view, by view name.

        The summaries for the prompt are cut to the first 20 dimensions; tool 95 needs
        them all, to resolve a bookmark filter or a drill-through field on a column no
        visual shows.
        """
        yaml_specs = ucmv_data.get("yaml", {})
        found: dict = {}
        for summary in summaries:
            spec = self._parse_yaml_spec(yaml_specs.get(summary["key"]) or "")
            dims = spec.get("dimensions") if isinstance(spec, dict) else None
            names = [
                str(d["name"])
                for d in (dims if isinstance(dims, list) else [])
                if isinstance(d, dict) and d.get("name")
            ]
            if names:
                found[summary["view_name"]] = names
        return found

    def _view_facts(self, ucmv_data: dict, summaries: list) -> tuple[dict, dict]:
        """``(dimensions, measure formats)`` of the deployed views, by view name."""
        return (
            self._view_dimensions(ucmv_data, summaries),
            self._view_measure_formats(ucmv_data, summaries),
        )

    def _view_measure_formats(self, ucmv_data: dict, summaries: list) -> dict:
        """The ``format`` of each measure of each deployed metric view, by view name."""
        yaml_specs = ucmv_data.get("yaml", {})
        found: dict = {}
        for summary in summaries:
            spec = self._parse_yaml_spec(yaml_specs.get(summary["key"]) or "")
            measures = spec.get("measures") if isinstance(spec, dict) else None
            formats = {
                str(m["name"]): m["format"]
                for m in (measures if isinstance(measures, list) else [])
                if isinstance(m, dict)
                and m.get("name")
                and isinstance(m.get("format"), dict)
            }
            if formats:
                found[summary["view_name"]] = formats
        return found

    def _extract_visuals(self, report_data: dict) -> list:
        """Visuals to map from tool 78 output (flat or reports > pages format).

        Slicers, decorative / AI visuals and visuals without fields are not mapped; see
        ``_extract_report_items`` for the full split used by ``_run``.
        """
        visuals, _, _ = split_report_items(report_data)
        return visuals

    @staticmethod
    def _extract_report_items(report_data: dict) -> tuple[list, list, list]:
        """``(visuals, slicers, skipped)`` from tool 78 output."""
        return split_report_items(report_data)

    # ──────────────────────────────────────────────────────────────────────────
    # LLM call
    # ──────────────────────────────────────────────────────────────────────────

    def _call_llm(self, prompt: str, model: str) -> str:
        """Call the LLM and return the response text."""
        from src.services.llm.manager import LLMManager
        from src.services.tools.async_bridge import run_async_with_context
        from src.utils.telemetry import KasalProduct, get_user_agent_header

        async def _run() -> str:
            return await LLMManager.completion(
                messages=[
                    {
                        "role": "system",
                        "content": (
                            "You are a data engineering expert who maps Power BI report visuals "
                            "to Databricks UC Metric Views. You match PBI measure names to UCMV "
                            "SQL measure names and generate SQL using the MEASURE() syntax. "
                            "You output only valid JSON arrays."
                        ),
                    },
                    {"role": "user", "content": prompt},
                ],
                model=model,
                temperature=0.1,
                max_tokens=8000,
                extra_headers=get_user_agent_header(KasalProduct.POWERBI),
            )

        # ContextVars (UserContext group/token) must survive the sync→async
        # bridge — LLMManager.completion requires group_id from context.
        return run_async_with_context(_run(), timeout=300)

    def _build_prompt(
        self,
        visuals: list,
        ucmv_summaries: list,
        measures_data: Optional[dict],
        dashboard_title: str,
    ) -> str:
        """Build the LLM mapping prompt."""
        # Format UCMV summaries
        ucmv_text = ""
        for s in ucmv_summaries[:15]:
            ucmv_text += f"\n### Metric View: {s['view_name']}\n"
            if s["comment"]:
                ucmv_text += f"Description: {s['comment']}\n"
            if s["dimensions"]:
                ucmv_text += f"Dimensions: {', '.join(s['dimensions'][:15])}\n"
            if s["measures"]:
                ucmv_text += f"Measures: {', '.join(s['measures'][:15])}\n"

        # Format PBI visuals
        visual_text = ""
        for v in visuals[:50]:
            visual_text += (
                f"\n- visual_id: {v['visual_id']}, page: {v['page_name']}, "
                f"type: {v['visual_type']}, "
                f"pbi_measures: {v['measures']}, "
                f"pbi_columns: {v.get('columns', [])}, "
                f"pbi_tables: {v['tables']}\n"
            )

        # Optional DAX → SQL translations for measure name hints
        measure_hints = ""
        if measures_data:
            try:
                measures_list = measures_data if isinstance(measures_data, list) else []
                if isinstance(measures_data, dict):
                    measures_list = measures_data.get("measures", [])
                for m in measures_list[:30]:
                    pbi_name = m.get("measure_name") or m.get("name", "")
                    proposed_table = m.get("proposed_allocation") or m.get(
                        "fact_table", ""
                    )
                    if pbi_name:
                        measure_hints += (
                            f"  - PBI '{pbi_name}' → table '{proposed_table}'\n"
                        )
            except Exception:
                pass

        hint_section = ""
        if measure_hints:
            hint_section = (
                f"\n## PBI Measure Allocations (hints for matching):\n{measure_hints}"
            )

        return f"""I need to map Power BI report visuals to Databricks UC Metric View metric views.

## Deployed UC Metric Views:
{ucmv_text}
{hint_section}
## Power BI Visuals to Map:
{visual_text}

## Task:
For each PBI visual, find the best matching UC Metric View and generate a SQL query.

Rules:
1. Match PBI measure names to UCMV measure names using fuzzy/semantic matching
   (e.g. "Revenue" → "total_revenue", "Qty" → "production_quantity")
2. Pick the UCMV metric view whose measures best match the visual's PBI measures
3. For dimensions: use the UCMV dimensions that match the visual's pbi_columns first
   (axis / legend / rows), otherwise pick suitable ones based on visual type
   - barChart/lineChart: pick 1-2 categorical/temporal dimensions
   - tableEx/matrix: list up to 3 relevant dimensions
   - card/kpiVisual: no GROUP BY needed (aggregate only)
4. Generate SQL: SELECT [dims,] MEASURE(m1), MEASURE(m2) FROM view GROUP BY [dims]
5. For each visual generate a descriptive chart_title
6. If no good match exists, set ucmv_view to null and sql to null

Output a JSON array ONLY, no markdown, no extra text:
[
  {{
    "visual_id": "<from input>",
    "page_name": "<from input>",
    "visual_type": "<from input>",
    "chart_title": "<descriptive title>",
    "ucmv_view": "<catalog.schema.view_name or null>",
    "dimensions": ["dim1", "dim2"],
    "measures": ["measure_name1", "measure_name2"],
    "sql": "<SELECT ... FROM ... GROUP BY ... or null>"
  }}
]

Dashboard title: "{dashboard_title}"
Map ALL {len(visuals)} visuals. Return the complete JSON array.
"""

    def _parse_llm_response(self, response_text: str) -> list:
        """Extract JSON array from LLM response."""
        text = response_text.strip()
        # Strip markdown code blocks
        text = re.sub(r"^```(?:json)?\s*", "", text, flags=re.MULTILINE)
        text = re.sub(r"\s*```$", "", text, flags=re.MULTILINE)
        text = text.strip()
        result = None
        try:
            parsed = json.loads(text)
            if isinstance(parsed, list):
                result = parsed
        except json.JSONDecodeError:
            pass
        if result is None:
            # Try to extract JSON array
            match = re.search(r"\[[\s\S]+\]", text)
            if match:
                try:
                    parsed = json.loads(match.group())
                    if isinstance(parsed, list):
                        result = parsed
                except Exception:
                    pass
        if result is None:
            return []
        # SEC #3: gate every LLM-produced `sql` to a safe read-only SELECT before it
        # can become a stored Lakeview dataset query. Unsafe SQL is dropped (set to
        # None) rather than silently deployed.
        for m in result:
            if (
                isinstance(m, dict)
                and m.get("sql")
                and not _is_safe_select_sql(m["sql"])
            ):
                logger.warning(
                    "Dropping unsafe LLM-generated dashboard SQL for visual %s "
                    "(not a plain read-only SELECT).",
                    m.get("visual_id", "?"),
                )
                m["sql"] = None
        return result

    def _fallback_mapping(self, visuals: list, ucmv_summaries: list) -> list:
        """Simple structural fallback when LLM is unavailable."""
        mappings = []
        # Use the first UCMV view as a blanket fallback
        default_view = ucmv_summaries[0]["view_name"] if ucmv_summaries else None
        default_measures = ucmv_summaries[0]["measures"][:2] if ucmv_summaries else []
        default_dims = ucmv_summaries[0]["dimensions"][:1] if ucmv_summaries else []

        for v in visuals:
            view = default_view
            measures = default_measures
            dims = default_dims
            sql = None
            # Names come from metric-view YAML and tool arguments, and the SQL
            # is stored as a dashboard query: quote them, and gate it exactly
            # like the LLM path above.
            if view and measures:
                from_view = _q(view, dotted=True)
                if v["visual_type"] in ("card", "kpiVisual"):
                    measure_expr = ", ".join(f"MEASURE({_q(m)})" for m in measures[:1])
                    sql = f"SELECT {measure_expr} FROM {from_view}"  # names back-quoted; gated read-only below — nosemgrep: tmp.databricks.sql-injection.fstring-select
                elif dims:
                    dim_expr = ", ".join(_q(d) for d in dims)
                    measure_expr = ", ".join(f"MEASURE({_q(m)})" for m in measures)
                    sql = f"SELECT {dim_expr}, {measure_expr} FROM {from_view} GROUP BY {dim_expr}"  # names back-quoted; gated read-only below — nosemgrep: tmp.databricks.sql-injection.fstring-select
            if sql and not _is_safe_select_sql(sql):
                logger.warning(
                    "Dropping unsafe fallback dashboard SQL for %s", v["visual_id"]
                )
                sql = None
            mappings.append(
                {
                    "visual_id": v["visual_id"],
                    "page_name": v["page_name"],
                    "visual_type": v["visual_type"],
                    "chart_title": f"{v['page_name']} - {v['visual_type']}",
                    "ucmv_view": view,
                    "dimensions": dims,
                    "measures": measures,
                    "sql": sql,
                }
            )
        return mappings

    # ──────────────────────────────────────────────────────────────────────────
    # Main _run
    # ──────────────────────────────────────────────────────────────────────────

    def _report_source(
        self, override: object, report_json: object, ucmv_candidate: object
    ) -> str | None:
        """The tool 78 output to map: the manual override, then ``report_references_json``,
        then tool 78 output the flow injected as ``ucmv_output``."""
        if isinstance(override, str) and override.strip() not in ("{}", ""):
            logger.info(
                "[PBIVisualMapper] Using report_references_override (manual upload)"
            )
            return override
        if isinstance(report_json, str) and report_json:
            return report_json
        return self._report_from_ucmv_output(ucmv_candidate)

    @staticmethod
    def _report_from_ucmv_output(candidate: object) -> str | None:
        """``candidate`` when it is tool 78 output (flow injection may deliver it as ``ucmv_output``)."""
        if not isinstance(candidate, str) or not candidate:
            return None
        try:
            parsed = json.loads(candidate)
        except Exception:
            return None
        if not (isinstance(parsed, dict) and "reports" in parsed):
            return None
        logger.info(
            "[PBIVisualMapper] Using ucmv_output as report_references_json (tool 78 output detected)"
        )
        return candidate

    def _latest_ucmv_json(self) -> str | None:
        """``ucmv_output`` from the database when the flow did not inject it.

        This run's own UCMV Generator output first, for a flow whose multi-hop injection did not
        deliver it; one read, as a flow's crews share its job id. Only a run with none of its own
        (a standalone run) takes the latest in the teamspace.
        """
        try:
            from src.services.tools.metric_view_validator_tool import (
                MetricViewValidatorTool,
            )

            job_id = (getattr(self, "trace_context", None) or {}).get("job_id")
            latest = (
                MetricViewValidatorTool._fetch_latest_ucmv_from_db(job_id, attempts=1)
                if job_id
                else {}
            )
            if isinstance(latest, dict) and latest.get("yaml"):
                logger.info(
                    "[PBIVisualMapper] ucmv_output not injected — using this run's UCMV Generator output from DB"
                )
            else:
                latest = MetricViewValidatorTool._fetch_latest_ucmv_from_db()
                if isinstance(latest, dict) and latest.get("yaml"):
                    logger.info(
                        "[PBIVisualMapper] ucmv_output not injected and run %s has no UCMV output of its own — using the latest UCMV Generator output in this teamspace",
                        job_id,
                    )
        except Exception as e:
            logger.warning(f"[PBIVisualMapper] DB fallback for ucmv_output failed: {e}")
            return None
        if isinstance(latest, dict) and latest.get("yaml"):
            return json.dumps(latest)
        return None

    @staticmethod
    def _parse_measures(measures_raw: object) -> Optional[dict]:
        """The optional ``measures_json`` as a dict, or ``None``."""
        if not measures_raw:
            return None
        try:
            parsed = (
                json.loads(measures_raw)
                if isinstance(measures_raw, str)
                else measures_raw
            )
        except Exception as e:
            logger.warning(f"[PBIVisualMapper] Could not parse measures_json: {e}")
            return None
        return parsed if isinstance(parsed, dict) else None

    @staticmethod
    def _scan_prompt(prompt: str) -> None:
        """SEC #4: the prompt embeds attacker-influenceable PBI visual/measure metadata. Scan for
        prompt-injection before the LLM call (fail-open + log, consistent with the engine's
        callback scanners)."""
        try:
            from src.services.security.scanner_pipeline import security_scanner

            _inj = security_scanner.scan_injection(prompt)
            if getattr(_inj, "detected", False):
                logger.warning(
                    "[PBIVisualMapper] Possible prompt-injection in PBI-sourced "
                    "mapping input (severity=%s) — proceeding, output SQL is still "
                    "SELECT-gated. Patterns: %s",
                    getattr(_inj, "severity", "?"),
                    getattr(_inj, "patterns_matched", None),
                )
        except Exception as e:  # noqa: BLE001 — scan is advisory, never blocks
            logger.debug(f"[PBIVisualMapper] injection scan skipped: {e}")

    def _llm_mappings(
        self,
        visuals: list,
        ucmv_summaries: list,
        measures_data: Optional[dict],
        dashboard_title: str,
        llm_model: str,
    ) -> list:
        """Mappings from the LLM; the structural fallback when it returns none."""
        if not llm_model.startswith("databricks/"):
            llm_model = f"databricks/{llm_model}"
        prompt = self._build_prompt(
            visuals, ucmv_summaries, measures_data, dashboard_title
        )
        self._scan_prompt(prompt)
        logger.info(
            f"[PBIVisualMapper] Calling LLM ({llm_model}) for {len(visuals)} visuals"
        )
        visual_mappings = self._parse_llm_response(self._call_llm(prompt, llm_model))
        logger.info(f"[PBIVisualMapper] LLM returned {len(visual_mappings)} mappings")
        if not visual_mappings:
            logger.warning(
                "[PBIVisualMapper] LLM returned no mappings — using structural fallback"
            )
            return self._fallback_mapping(visuals, ucmv_summaries)
        return visual_mappings

    def _map_visuals(
        self,
        visuals: list,
        ucmv_summaries: list,
        measures_data: Optional[dict],
        dashboard_title: str,
        llm_model: str,
        host_override: Optional[str],
    ) -> list:
        """Authenticate, then map with the LLM; the structural fallback when auth or the call fails."""
        try:
            auth = self._authenticate(host_override=host_override)
            if not auth:
                logger.warning(
                    "[PBIVisualMapper] Authentication failed — using structural fallback"
                )
                return self._fallback_mapping(visuals, ucmv_summaries)
        except Exception as e:
            logger.warning(
                f"[PBIVisualMapper] Auth error — using structural fallback: {e}"
            )
            return self._fallback_mapping(visuals, ucmv_summaries)
        try:
            return self._llm_mappings(
                visuals, ucmv_summaries, measures_data, dashboard_title, llm_model
            )
        except Exception as e:
            logger.error(
                f"[PBIVisualMapper] LLM call failed: {e} — using structural fallback"
            )
            return self._fallback_mapping(visuals, ucmv_summaries)

    def _run(self, **kwargs: Any) -> str:
        def _get(key: str) -> Any:
            val = kwargs.get(key)
            if val is not None:
                return val
            return self._default_config.get(key)

        catalog = _get("catalog") or "main"
        schema = _get("schema_name") or "default"
        dashboard_title = _get("dashboard_title") or "PBI Dashboard"
        host_override = _get("databricks_host") or None
        llm_model = _get("llm_model") or "databricks-claude-sonnet-4-5"

        # ── 1. Parse report_references (override > report_references_json > ucmv_output)
        report_raw = self._report_source(
            _get("report_references_override"),
            _get("report_references_json"),
            _get("ucmv_output"),
        )
        if not report_raw:
            return json.dumps(
                {
                    "error": "No report_references_json available — required for visual mapping"
                }
            )
        report_data = self._parse_report_references(report_raw)
        visuals, slicers, skipped = self._extract_report_items(report_data)
        if not visuals:
            return json.dumps({"error": "No visuals found in report_references_json"})
        logger.info(f"[PBIVisualMapper] Found {len(visuals)} visuals to map")

        # ── 2. Parse ucmv_output (the database when the flow did not inject it)
        ucmv_raw = _get("ucmv_output") or self._latest_ucmv_json()
        if not ucmv_raw:
            return json.dumps(
                {
                    "error": "No ucmv_output available — run the UC Metric View Generator first (flow injection or a prior run in this workspace)"
                }
            )
        ucmv_data = self._parse_ucmv_output(ucmv_raw)
        ucmv_summaries = self._build_ucmv_summaries(ucmv_data, catalog, schema)
        if not ucmv_summaries:
            return json.dumps(
                {"error": "No deployed metric views found in ucmv_output"}
            )
        logger.info(
            f"[PBIVisualMapper] Found {len(ucmv_summaries)} deployed metric views"
        )
        resolved_slicers = resolve_slicers(slicers, ucmv_summaries)
        dims, view_formats = self._view_facts(ucmv_data, ucmv_summaries)

        # ── 3. Optional measures_json, 4-5. authenticate and map
        measures_data = self._parse_measures(_get("measures_json"))
        visual_mappings = self._map_visuals(
            visuals,
            ucmv_summaries,
            measures_data,
            dashboard_title,
            llm_model,
            host_override,
        )
        return self._build_output(
            visual_mappings,
            dashboard_title,
            catalog,
            schema,
            resolved_slicers,
            skipped,
            dims,
            visuals,
            view_formats,
        )

    def _build_output(
        self,
        visual_mappings: list,
        dashboard_title: str,
        catalog: str,
        schema: str,
        slicers: Optional[list] = None,
        skipped: Optional[list] = None,
        view_dimensions: Optional[dict] = None,
        visuals: Optional[list] = None,
        view_formats: Optional[dict] = None,
    ) -> str:
        """Assemble the final output JSON (titles and measure formats applied first)."""
        visual_mappings = _with_visual_facts(
            visual_mappings, visuals or [], view_formats or {}
        )
        mapped = sum(1 for m in visual_mappings if m.get("ucmv_view"))
        unmapped = len(visual_mappings) - mapped

        output = {
            "visual_mappings": visual_mappings,
            # Also include as JSON string so flow injection matches tool 95's
            # visual_mappings_json key in _default_config (key must match exactly)
            "visual_mappings_json": json.dumps(visual_mappings),
            "dashboard_title": dashboard_title,
            "catalog": catalog,
            "schema_name": schema,
            # Slicers with their columns resolved to metric view dimensions (tool 95
            # builds filter widgets from them) and visuals that were not mapped.
            "slicers": slicers or [],
            "skipped_visuals": skipped or [],
            # Every dimension of each metric view a visual is mapped to: tool 95 resolves
            # bookmark filters and drill-through fields on columns no visual shows.
            "view_dimensions": {
                view: dims
                for view, dims in (view_dimensions or {}).items()
                if any(m.get("ucmv_view") == view for m in visual_mappings)
            },
            "summary": {
                "total_visuals": len(visual_mappings),
                "mapped": mapped,
                "unmapped": unmapped,
                "slicers": len(slicers or []),
                "skipped": len(skipped or []),
            },
        }
        logger.info(
            f"[PBIVisualMapper] Complete: {mapped} mapped, {unmapped} unmapped "
            f"out of {len(visual_mappings)} visuals"
        )
        return json.dumps(output, indent=2)
