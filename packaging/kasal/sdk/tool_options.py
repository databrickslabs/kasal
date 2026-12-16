"""The Power BI / metric-view tools this package knows: their titles and options.

``kasal.yml`` addresses a tool's settings by the tool's **title**, and
``kasal validate`` rejects an option the tool does not have. Both need the
tools' names and option names without the backend being importable, so they
are kept here as a copy. Tests in the backend's suite rebuild both tables from
the seeds and the tool classes and fail when the copy drifts.

Import the two names from ``kasal.sdk.definitions``; this module only holds
the tables.
"""

#: Tool id -> title for the Power BI / metric-view tools, as seeded by the
#: backend (``src/backend/src/seeds/tools.py``). A test keeps the two equal.
TOOL_TITLES: dict[str, str] = {
    "78": "Power BI Report References Tool",
    "86": "UC Metric View Generator",
    "88": "Metric View Deployer",
    "90": "Pipeline Config Generator",
    "91": "Metric View Validator",
    "92": "Genie Space Generator",
    "93": "UCMV Genie Space Config Generator",
    "94": "PBI Visual-UCMV Mapper",
    "95": "Databricks Dashboard Creator",
    "97": "UCMV Re-evaluation",
    "98": "UCMV Drift Monitor",
    "99": "Genie Space Sync",
    "100": "UCMV Source Layer Manager",
    "101": "UCMV Workbench",
}

#: The model endpoint the UC Metric View Generator translates DAX with when
#: ``use_llm_fallback`` is on and no ``llm_model`` is set. A copy, kept equal to
#: the tool by the same test as the option names; a benchmark record names the
#: endpoint of its run with it.
GENERATOR_DEFAULT_LLM_MODEL = "databricks-claude-sonnet-4-5"

#: Tool title -> the options a configuration can set on the tool: the keys its
#: constructor takes into its stored configuration (or, for a tool that reads
#: its configuration directly, the fields of its argument schema and the names
#: it reads), the keys of its seeded default configuration, and
#: ``result_as_answer`` (read for every tool). An argument the agent passes
#: per call (``action`` of the Genie Space Sync) is not an option: set in a
#: configuration it is never read. A copy, because ``kasal.sdk`` imports
#: without the backend; ``tests/unit/services/tools/test_sdk_tool_options.py``
#: rebuilds the list from the tools and fails when a tool gains, loses or
#: renames an option.
#: With it, ``dryrun: true`` is an error instead of a deploy for real.
TOOL_OPTIONS: dict[str, frozenset[str]] = {
    "Power BI Report References Tool": frozenset(
        {
            "access_token",
            "auth_method",
            "client_id",
            "client_secret",
            "dataset_id",
            "group_by",
            "include_visual_details",
            "mode",
            "output_format",
            "password",
            "report_id",
            "result_as_answer",
            "tenant_id",
            "username",
            "workspace_id",
        }
    ),
    "UC Metric View Generator": frozenset(
        {
            "access_token",
            "admin_client_id",
            "admin_client_secret",
            "allow_best_effort",
            "approximation_scope",
            "approximations",
            "auth_method",
            "calendar_rows",
            "catalog",
            "client_id",
            "client_secret",
            "config_json",
            "dataset_id",
            "domain_context",
            "enable_reconciliation",
            "fact_source_map",
            "implicit_column_measures",
            "inner_dim_joins",
            "llm_model",
            "llm_token",
            "llm_workspace_url",
            "manual_overrides",
            "max_reconciliation_cycles",
            "measures_json",
            "mquery_json",
            "naming_config",
            "password",
            "pbi_api_base_url",
            "previous_output",
            "prune_non_visual_measures",
            "reconciliation_target_pct",
            "reference_years",
            "refinement_feedback",
            "relationships_json",
            "report_scope",
            "result_as_answer",
            "scan_data_json",
            "schema_name",
            "selection_measures",
            "source_columns_json",
            "static_ranks",
            "tenant_id",
            "translation_mode",
            "unflatten_tables",
            "what_if_mode",
            "what_if_values",
            "use_llm_fallback",
            "username",
            "validate_against_pbi",
            "visual_usage_index",
            "warehouse_id",
            "workspace_id",
        }
    ),
    "Metric View Deployer": frozenset(
        {
            "catalog",
            "catalog_remap",
            "source_layer_ddl_json",
            "databricks_host",
            "dry_run",
            "external_dimensions",
            "flag_unreconciled_measures",
            "group_by",
            "min_reconciled_pct",
            "mode",
            "preserve_grants",
            "publish_handoff",
            "result_as_answer",
            "schema_name",
            "slow_threshold_s",
            "timing",
            "ucmv_output",
            "warehouse_id",
            "yaml_specs_json",
        }
    ),
    "Pipeline Config Generator": frozenset(
        {
            "access_token",
            "admin_client_id",
            "admin_client_secret",
            "admin_password",
            "admin_username",
            "auth_method",
            "catalog",
            "client_id",
            "client_secret",
            "databricks_host",
            "dataset_id",
            "password",
            "report_id",
            "result_as_answer",
            "schema_name",
            "tenant_id",
            "tracked_tables",
            "username",
            "warehouse_id",
            "workspace_id",
        }
    ),
    "Metric View Validator": frozenset(
        {
            "measures_json",
            "result_as_answer",
            "ucmv_output",
            "yaml_content",
        }
    ),
    "Genie Space Generator": frozenset(
        {
            "additional_tables",
            "catalog",
            "databricks_host",
            "example_sqls_json",
            "join_specs_json",
            "result_as_answer",
            "sample_questions",
            "schema_name",
            "space_title",
            "sql_expressions_json",
            "sql_filters_json",
            "sql_measures_json",
            "text_instructions",
            "ucmv_output",
            "warehouse_id",
        }
    ),
    "UCMV Genie Space Config Generator": frozenset(
        {
            "catalog",
            "databricks_host",
            "genie_config_override",
            "llm_model",
            "result_as_answer",
            "schema_name",
            "space_title",
            "ucmv_output",
            "warehouse_id",
        }
    ),
    "PBI Visual-UCMV Mapper": frozenset(
        {
            "catalog",
            "dashboard_title",
            "databricks_host",
            "llm_model",
            "measures_json",
            "model_matching",
            "report_references_json",
            "report_references_override",
            "result_as_answer",
            "schema_name",
            "ucmv_output",
        }
    ),
    "Databricks Dashboard Creator": frozenset(
        {
            "access_token",
            "auth_method",
            "bookmark_mode",
            "bookmark_pages",
            "catalog",
            "client_id",
            "client_secret",
            "dashboard_title",
            "databricks_host",
            "dataset_mode",
            "drillthrough_pages",
            "lakeview_page_images_json",
            "parent_path",
            "password",
            "publish_dashboard",
            "report_definition_json",
            "report_id",
            "result_as_answer",
            "schema_name",
            "screenshot_comparison",
            "tenant_id",
            "username",
            "vision_model",
            "visual_mappings_json",
            "warehouse_id",
            "workspace_id",
        }
    ),
    "UCMV Re-evaluation": frozenset(
        {
            "dataset_ids",
            "force",
            "group_id",
            "include_impossible",
            "max_datasets",
            "max_measures_per_dataset",
            "result_as_answer",
            "use_llm",
        }
    ),
    "UCMV Drift Monitor": frozenset(
        {
            "access_token",
            "admin_client_id",
            "admin_client_secret",
            "admin_password",
            "admin_username",
            "apply_suspected_changes",
            "auth_method",
            "catalog",
            "client_id",
            "client_secret",
            "confidential_values",
            "databricks_host",
            "dataset_id",
            "domain_context",
            "llm_compare_legacy",
            "llm_model",
            "max_semantic_measures",
            "naming_config",
            "password",
            "report_id",
            "report_scope",
            "result_as_answer",
            "schema_name",
            "scope_review_choices",
            "semantic_baseline",
            "semantic_ignore",
            "semantic_proposals",
            "semantic_snapshot_table",
            "tenant_id",
            "tracked_tables",
            "ucmv_names",
            "username",
            "warehouse_id",
            "workspace_id",
        }
    ),
    "Genie Space Sync": frozenset(
        {
            "check_sql",
            "confidential_values",
            "databricks_host",
            "eval_questions",
            "fabric_agent_url",
            "llm_judge",
            "llm_model",
            "max_questions",
            "price_per_1k_tokens",
            "reconciliation_mappings",
            "result_as_answer",
            "results_table",
            "statistics_only",
            "use_benchmarks",
            "warehouse_id",
        }
    ),
    "UCMV Source Layer Manager": frozenset(
        {
            "access_rows",
            "access_schema",
            "access_token",
            "action",
            "auth_method",
            "by",
            "catalog",
            "client_id",
            "client_secret",
            "column_map_json",
            "confidential_values",
            "confirm",
            "cutoff_column",
            "databricks_host",
            "dataset_id",
            "materialized",
            "members",
            "password",
            "pbi_table",
            "reader_groups",
            "relationships_json",
            "report_scope",
            "result_as_answer",
            "rls_dax_json",
            "row_filters",
            "schema_name",
            "skip_if_unchanged",
            "snapshot_tables_json",
            "source_layer_ddl",
            "sums",
            "tenant_id",
            "uc_by",
            "uc_object",
            "username",
            "view_prefix",
            "view_specs_json",
            "views",
            "warehouse_id",
            "workspace_id",
        }
    ),
    "UCMV Workbench": frozenset(
        {
            "access_token",
            "auth_method",
            "catalog",
            "client_id",
            "client_secret",
            "confidential_values",
            "databricks_host",
            "dataset_id",
            "password",
            "reference_years",
            "result_as_answer",
            "schema_name",
            "statistics_only",
            "tenant_id",
            "ucmv_output",
            "username",
            "warehouse_id",
            "workspace_id",
        }
    ),
}
