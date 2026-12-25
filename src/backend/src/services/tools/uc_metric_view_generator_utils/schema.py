"""The input schema of the UC Metric View Generator tool (``UCMetricViewGeneratorSchema``)."""

from typing import Dict, Optional, Union

from pydantic import BaseModel, Field


class UCMetricViewGeneratorSchema(BaseModel):
    """Input schema for UCMetricViewGeneratorTool.

    Every option defaults to ``None`` here, never to its effective value:
    ``BaseTool.run`` passes the schema's defaults on as arguments, and an
    argument beats the configured value. The defaults live where the options
    are read.
    """

    measures_json: Optional[str] = Field(
        None,
        description="JSON string of measure_table_mapping (from Measure Conversion Pipeline)",
    )
    mquery_json: Optional[str] = Field(
        None,
        description="JSON string of mquery_transpilation (from MQuery Conversion Pipeline)",
    )
    relationships_json: Optional[str] = Field(
        None, description="JSON string of PBI relationships (from Relationships Tool)"
    )
    scan_data_json: Optional[str] = Field(
        None, description="JSON string of PBI scan data (optional, for enrichment)"
    )
    visual_usage_index: Optional[str] = Field(
        None,
        description=(
            "JSON string of {original_measure_name: [{page, visual_type, role}, ...]} "
            "(from Pipeline Config Generator's report-definition parse) — tags each "
            "translated measure with where it's actually used in the report."
        ),
    )
    config_json: Optional[str] = Field(
        None,
        description="JSON pipeline config overrides (join_key_map, fact_join_map, etc.)",
    )
    refinement_feedback: Optional[str] = Field(
        None,
        description=(
            "Iterative-reconciliation feedback from a prior cycle (JSON): the "
            "build_refinement_feedback list [{measure, pct_aligned, "
            "sample_mismatches}] or a {measure: hint} dict. When present with LLM "
            "fallback on, the DAX translator is told which measures mismatched "
            "Power BI last cycle so it fixes them. Set by the reconciliation loop; "
            "not usually supplied by hand."
        ),
    )
    previous_output: Optional[str] = Field(
        None,
        description=(
            "OPTIONAL: the JSON this tool returned in a previous run (a rerun). A measure "
            "that in that run sat in a deployed view, reached the lock threshold "
            "(rerun_lock_pct, default 99) on enough cells (rerun_min_cells, default 10) "
            "and whose DAX is unchanged keeps its previous SQL and window without being "
            "sent to the LLM. Everything else is translated as usual. Output lists the "
            "reused measures in reused_from_previous_run."
        ),
    )
    source_columns_json: Optional[str] = Field(
        None,
        description=(
            "JSON {table key: [{name, type}]}: the real columns of each source-layer view "
            "(read mode). Set by the reconciliation loop after it deploys the source layer; "
            "it lets the generator know which columns a metric view may reference. Not "
            "usually supplied by hand; without it the columns are taken from the Power Query."
        ),
    )
    naming_config: Optional[str] = Field(
        None,
        description=(
            "JSON of per-model naming/period vocabulary for the metadata lint and "
            "calendar period-folding — the reference model values are the defaults, so this "
            'is only needed for other models. Shape: {"lint": {"scenario_suffixes": '
            '[...], "unit_suffixes": [...], "dimension_alias_groups": [[...]], '
            '"min_description_len": int}, "period": {"column_overrides": '
            '{"latest_month_label": "IsCurrentMonth", ...}}}.'
        ),
    )
    domain_context: Optional[str] = Field(
        None,
        description=(
            "OPTIONAL free text (not JSON): the model's domain knowledge — "
            "business/metric vocabulary, naming conventions, fiscal-calendar "
            "quirks (e.g. 4-4-5), cost-accounting terms — fed verbatim into the "
            "DAX→SQL translation prompt so the LLM translates with the model's "
            "business semantics. Normally filled from a Skill attached to the "
            "agent (Configuration → Skills, tagged kasal-tool-param: "
            "domain_context); a value here is kept after the skill text. Only "
            "used when LLM fallback is on."
        ),
    )
    implicit_column_measures: Optional[str] = Field(
        None,
        description=(
            "JSON string of {table: [{name, original_name, raw_expr, comment, "
            "used_in_visuals, ...}, ...]} (from Pipeline Config Generator) — raw "
            "columns with PBI's own implicit aggregation that are drawn/filtered "
            "directly in a report visual with no named DAX measure behind them."
        ),
    )
    report_scope: Optional[str] = Field(
        None,
        description=(
            "JSON {rows, summary, pages} (from Pipeline Config Generator): the "
            "report's reachability-based scope draft. Returned completed with "
            "what this run translated (in_kasal) and where it went (mirrored_as)."
        ),
    )
    enable_reconciliation: Optional[bool] = Field(
        None,
        description=(
            "When true (and warehouse_id + reference_years + Power BI credentials "
            "are provided), run the iterative loop: after each generation cycle, "
            "deploy the metric view and reconcile it cell-by-cell against the live "
            "Power BI model, feeding mismatches back to refine failing measures. "
            "Deploys once per cycle. Without the prerequisites, generation is "
            "single-pass as usual."
        ),
    )
    max_reconciliation_cycles: Optional[int] = Field(
        None,
        description="Max iterative reconciliation cycles (when enabled). Default: 5.",
    )
    reconciliation_target_pct: Optional[float] = Field(
        None,
        description=(
            "Stop early once overall cell alignment reaches this percentage. "
            "Default: 100."
        ),
    )
    reference_years: Optional[str] = Field(
        None,
        description="Fiscal years to reconcile, as a JSON array or comma list "
        '(e.g. "[2025, 2026]" or "2025,2026"). OPTIONAL — if omitted, '
        "reconciliation compares across all years.",
    )
    warehouse_id: Optional[str] = Field(
        None,
        description="Databricks SQL warehouse ID — required for reconciliation "
        "(deploys + queries the metric view).",
    )
    prune_non_visual_measures: Optional[bool] = Field(
        None,
        description=(
            "Triage: when true AND a visual-usage index is available, skip "
            "measures that are not shown or filtered in any report visual, "
            "directly or through a dependency chain (legacy/unused measures). "
            "Base/implicit column measures are always kept. No-op without visual "
            "usage data (nothing would be considered used)."
        ),
    )
    catalog: Optional[str] = Field(None, description="Target UC catalog name")
    schema_name: Optional[str] = Field(None, description="Target UC schema name")
    manual_overrides: Optional[str] = Field(
        None,
        description=(
            "JSON {table key: [{name, expr, original_name, comment, window}]}: "
            "hand-written SQL for measures the translation gets wrong or cannot do. "
            "name and expr are required; expr is emitted as the measure's SQL as it "
            "stands. Added to config_json's manual_overrides and to the overrides "
            "configured on the tool; an entry passed here replaces the configured "
            "entry of the same measure."
        ),
    )
    what_if_values: Optional[Union[str, Dict[str, object]]] = Field(
        None, description="JSON {table or table[column]: number}: fixed what-if values"
    )
    static_ranks: Optional[bool] = Field(
        None,
        description=(
            "Compute a rank over a dimension (RANKX(ALL(Dim), [Measure])) in the view's source over "
            "all data, not in the view (default: false). The rank is exact at the dimension's grain and "
            "does not react to the query's filters."
        ),
    )
    selection_measures: Optional[str] = Field(
        None,
        description=(
            "Measures that depend on the report's selection (SELECTEDVALUE of a slicer table, a "
            "measure picked by a slicer, SWITCH on ISFILTERED/HASONEVALUE/ISINSCOPE): 'parameter' "
            "(default) makes them metric view parameters defaulting to 'nothing selected' / the "
            "grand total, each with a stated difference; 'off' leaves them gaps."
        ),
    )
    calendar_rows: Optional[str] = Field(
        None,
        description=(
            "off (default) | calendar: give each view whose window measures order by the calendar "
            "a row for every calendar key without facts, as Power BI evaluates every calendar "
            "period (a to-date total carries on, a prior-year value shows after the last order). "
            "Base measures stay blank on those rows."
        ),
    )
    approximations: Optional[str] = Field(
        None,
        description=(
            "label (default) | off: a measure with no exact translation is placed with its "
            "closest form, labelled APPROXIMATION in its comment and counted apart from the exact "
            "measures and those with a stated difference; off leaves such measures gaps."
        ),
    )
    approximation_scope: Optional[str] = Field(
        None,
        description=(
            "all (default) | refused: which measures the LLM approximation round offers; all is "
            "every measure still without a translation (not text, a slicer value or a what-if "
            "value), refused only those the LLM declined or a guard rejected. Same guards."
        ),
    )
    inner_dim_joins: Optional[bool] = Field(
        None, description="Use INNER JOIN for dimensions (default: false)"
    )
    unflatten_tables: Optional[bool] = Field(
        None, description="Unflatten __-separated table names (default: false)"
    )
    use_llm_fallback: Optional[bool] = Field(
        None, description="Enable LLM fallback for unmatched DAX patterns (opt-in)"
    )
    validate_against_pbi: Optional[bool] = Field(
        None,
        description=(
            "Opt-in: run the rec#4 validation loop against Power BI. Requires "
            "access_token + workspace_id + dataset_id; compares each measure/view "
            "against PBI EVALUATE. Off by default so a normal generation run makes "
            "no live network calls."
        ),
    )
    translation_mode: Optional[str] = Field(
        None,
        description="'llm_first' (default when LLM enabled — skill-corpus-driven) or 'regex_first' (regex patterns primary)",
    )
    llm_model: Optional[str] = Field(
        None,
        description="LLM model for fallback (default: databricks-claude-sonnet-4-5)",
    )
    llm_workspace_url: Optional[str] = Field(
        None, description="Databricks workspace URL for LLM endpoint"
    )
    llm_token: Optional[str] = Field(
        None, description="Databricks token for LLM endpoint"
    )

    # ===== PBI API EXTRACTION (optional — alternative to providing pre-extracted JSON) =====
    workspace_id: Optional[str] = Field(
        None,
        description="Power BI workspace/group ID. When provided with credentials, extracts data from PBI API instead of requiring pre-extracted JSON.",
    )
    dataset_id: Optional[str] = Field(
        None, description="Power BI dataset/semantic model ID"
    )
    tenant_id: Optional[str] = Field(
        None, description="Azure AD tenant ID for Service Principal auth"
    )
    client_id: Optional[str] = Field(None, description="Azure AD application/client ID")
    client_secret: Optional[str] = Field(
        None, description="Client secret for Service Principal auth", repr=False
    )
    username: Optional[str] = Field(
        None, description="Service account username (alternative to SP)"
    )
    password: Optional[str] = Field(
        None, description="Service account password", repr=False
    )
    auth_method: Optional[str] = Field(
        None,
        description="Auth method: 'service_principal', 'service_account', or auto-detect",
    )
    access_token: Optional[str] = Field(
        None,
        description="Pre-obtained OAuth access token (alternative to SP/SA)",
        repr=False,
    )
    pbi_api_base_url: Optional[str] = Field(
        None,
        description="Power BI API base URL. Defaults to commercial cloud. Use 'https://api.powerbigov.us/v1.0/myorg' for GCC, 'https://api.powerbi.cn/v1.0/myorg' for China cloud.",
    )
    admin_client_id: Optional[str] = Field(
        None,
        description="[Auth - Admin SP] Service Principal client ID with tenant-admin API access, for the MQuery Admin Scanner retry when client_id lacks admin rights. Distinct from client_id.",
    )
    admin_client_secret: Optional[str] = Field(
        None,
        description="[Auth - Admin SP] Service Principal client secret with tenant-admin API access",
        repr=False,
    )
