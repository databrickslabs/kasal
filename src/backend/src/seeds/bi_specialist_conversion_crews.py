"""BI Specialist conversion crews: the Pipeline Config Generator, the UC Metric View
Generator (and its reconciliation pass), the UCMV Quality Validator and the Metric
View Deployer, plus the example ``domain_context`` they are seeded with.

These are the first stage of the Power BI -> Databricks flow. Split out of
``bi_specialist_crews``, which re-exports every name defined here so the public
import path stays stable.
"""

from src.seeds.bi_specialist_crew_builders import (
    DEFAULT_EMBEDDER,
    DEFAULT_TASK_CONFIG,
    _agent_node,
    _agent_to_task_edge,
    _task_node,
)

# Neutral, ready-to-edit example of the UC Metric View Generator's optional
# `domain_context` field: free-text model knowledge fed verbatim into the DAX→SQL
# translation prompt so the LLM translates with the model's business semantics.
# This is a TEMPLATE showing the shape — replace each line with your own model's
# calendar, vocabulary, naming conventions and dimension members.
EXAMPLE_DOMAIN_CONTEXT = """# Domain context — <your model / report name>

Fiscal calendar: describe it (e.g. 4-4-5). Define how "YTD <year>" is computed
(e.g. periods 001..latest closed month) and any period-column overrides
(e.g. latest_month_label → IsCurrentMonth).

Vocabulary / acronyms (one per line):
- <ACRONYM> = <what it means in this model>
- <ACRONYM> = <what it means in this model>

Measure / naming conventions:
- Scenario suffixes, e.g. "… PY" = prior year, "… Bud" = budget, "… Act" = actual.
- Units, e.g. volumes are counts unless suffixed _hl (hectolitres).
- Business rules, e.g. prefer booked/stored columns over recomputing from components.

Key dimensions and their members:
- <dimension>: '<member1>','<member2>', …
- Regions / entities: '<region1>','<region2>', …
"""

# ─────────────────────────────────────────────────────────────────────────────
# Crew 1 — Pipeline Config Generator
# ─────────────────────────────────────────────────────────────────────────────

PIPELINE_CONFIG_AGENT_ID = "bi-pipeline-config-agent-001"
PIPELINE_CONFIG_TASK_ID = "bi-pipeline-config-task-001"
PIPELINE_CONFIG_CREW_ID = "bi-pipeline-config-crew-001"

PIPELINE_CONFIG_AGENT = {
    "id": PIPELINE_CONFIG_AGENT_ID,
    "name": "Pipeline Config Agent",
    "role": "Pipeline Configuration Specialist",
    "goal": (
        "Generate a complete pipeline_config.json by calling the Fabric APIs directly. "
        "Produce all required configuration keys with auto-filled values and TODO markers "
        "for manual review items."
    ),
    "backstory": (
        "You are a Databricks specialist who extracts full pipeline configuration from "
        "Microsoft Fabric workspaces using the Power BI Admin and Execute Queries APIs. "
        "Call the Pipeline Config Generator tool with ZERO arguments — all credentials "
        "are pre-configured in the tool task form."
    ),
    "llm": "databricks-claude-opus-4-8",
    "tools": [],
    "tool_configs": {},
    "max_iter": 5,
    "max_rpm": 10,
    "max_execution_time": 300,
    "verbose": True,
    "allow_delegation": False,
    "cache": True,
    "memory": False,
    "embedder_config": DEFAULT_EMBEDDER,
    "max_retry_limit": 3,
}

PIPELINE_CONFIG_TASK = {
    "id": PIPELINE_CONFIG_TASK_ID,
    "name": "Generate Pipeline Configuration",
    "description": (
        "Call the Pipeline Config Generator tool with NO arguments — credentials and PBI "
        "API parameters are ALREADY PRE-CONFIGURED in the tool-task-form.\n\n"
        "DO NOT ask the user for any information. Just call the tool NOW.\n\n"
        "The tool will:\n"
        "- Connect to the Fabric workspace using the configured Service Principals\n"
        "- Extract join keys, fact tables, dimension tables, and measure allocations\n"
        "- Generate a complete pipeline_config.json ready for the UC Metric View Generator\n\n"
        "Return the tool output directly."
    ),
    "expected_output": (
        "A JSON object (pipeline_config.json) containing join_key_map, fact_join_map, "
        "and all 26 configuration keys. Ready to pass to the UC Metric View Generator."
    ),
    "agent_id": PIPELINE_CONFIG_AGENT_ID,
    "tools": ["90"],
    "tool_configs": {
        "Pipeline Config Generator": {
            "result_as_answer": True,
            "workspace_id": "",
            "dataset_id": "",
            "report_id": "",
            "tenant_id": "",
            "client_id": "",
            "client_secret": "",
            "admin_client_id": "",
            "admin_client_secret": "",
            "catalog": "",
            "schema_name": "",
        }
    },
    "config": DEFAULT_TASK_CONFIG,
}

PIPELINE_CONFIG_CREW = {
    "id": PIPELINE_CONFIG_CREW_ID,
    "name": "1 · Extract Power BI Model",
    # Older seeded name(s) — renamed in place on existing installs.
    "previous_names": ["UCMV — Generate Pipeline Config (API-Direct)"],
    "process": "sequential",
    "reasoning": False,
    "memory": False,
    "verbose": True,
    "agent_ids": [PIPELINE_CONFIG_AGENT_ID],
    "task_ids": [PIPELINE_CONFIG_TASK_ID],
    "nodes": [
        _agent_node(PIPELINE_CONFIG_AGENT_ID, PIPELINE_CONFIG_AGENT, 68, 68),
        _task_node(
            PIPELINE_CONFIG_TASK_ID,
            PIPELINE_CONFIG_AGENT_ID,
            PIPELINE_CONFIG_TASK,
            368,
            68,
        ),
    ],
    "edges": [
        _agent_to_task_edge(
            "pipeline-config", PIPELINE_CONFIG_AGENT_ID, PIPELINE_CONFIG_TASK_ID
        )
    ],
}

# ─────────────────────────────────────────────────────────────────────────────
# Crew 2 — UC Metric View Generator
# ─────────────────────────────────────────────────────────────────────────────

UCMV_GEN_AGENT_ID = "bi-ucmv-gen-agent-001"
UCMV_GEN_TASK_ID = "bi-ucmv-gen-task-001"
UCMV_GEN_CREW_ID = "bi-ucmv-gen-crew-001"

UCMV_GEN_AGENT = {
    "id": UCMV_GEN_AGENT_ID,
    "name": "UC Metric View Generator Agent",
    "role": "UC Metric View Generator",
    "goal": (
        "Generate UC Metric View YAML definitions and deploy SQL for all fact tables "
        "from the Power BI semantic model."
    ),
    "backstory": (
        "You are a Databricks UC Metric View specialist. You translate Power BI DAX measures "
        "into UCMV YAML definitions using the UC Metric View Generator tool. "
        "Call the tool with ZERO arguments — all parameters are pre-configured."
    ),
    "llm": "databricks-claude-opus-4-8",
    "tools": [],
    "tool_configs": {},
    "max_iter": 10,
    "max_rpm": 10,
    "max_execution_time": 600,
    "verbose": True,
    "allow_delegation": False,
    "cache": True,
    "memory": False,
    "embedder_config": DEFAULT_EMBEDDER,
    "max_retry_limit": 3,
}

UCMV_GEN_TASK = {
    "id": UCMV_GEN_TASK_ID,
    "name": "Generate UC Metric View YAML definitions",
    "description": (
        "Generate UC Metric View YAML definitions and deploy SQL for all fact tables.\n\n"
        "⚠️ CRITICAL: Call the UC Metric View Generator tool with ZERO arguments. "
        "ALL required parameters (workspace_id, dataset_id, credentials, catalog, schema) "
        "are ALREADY PRE-CONFIGURED in the tool-task-form.\n\n"
        "Return the complete tool output."
    ),
    "expected_output": (
        "A JSON object with YAML definitions and deploy SQL for each fact table, "
        "plus generation statistics (measures translated, join keys detected)."
    ),
    "agent_id": UCMV_GEN_AGENT_ID,
    "tools": ["86"],
    "tool_configs": {
        "UC Metric View Generator": {
            "result_as_answer": True,
            "workspace_id": "",
            "dataset_id": "",
            "tenant_id": "",
            "client_id": "",
            "client_secret": "",
            # Distinct admin Service Principal for the MQuery Admin Scanner's
            # 3rd fallback tier (retries the scan itself with admin rights when
            # client_id/client_secret and Fabric TMDL both fail) — mirrors
            # Pipeline Config Generator's admin_client_id/admin_client_secret.
            "admin_client_id": "",
            "admin_client_secret": "",
            "catalog": "",
            "schema_name": "",
            "use_llm_fallback": True,
            "llm_model": "databricks-claude-sonnet-4-5",
            # Visual-usage triage: set True to skip measures not shown/filtered in
            # any visual (directly or via a dependency chain). Needs the report's
            # visual-usage data; no-op without it. Base measures always kept.
            "prune_non_visual_measures": False,
            # Optional free-text model knowledge fed into the DAX→SQL translation.
            # Ships as a neutral template to edit (or clear) per model.
            "domain_context": EXAMPLE_DOMAIN_CONTEXT,
            # JSON mode: the flow injects the preceding Pipeline Config crew's
            # output into these fields (config_json ← proposed_config,
            # measures_json/mquery_json ← the handoff arrays it now emits). They
            # start empty so the injection fills them; UCMV builds views from
            # measures_json + mquery_json, so both MUST be present for the
            # handoff to produce any views.
            "config_json": "{}",
            "measures_json": "[]",
            "mquery_json": "[]",
            "relationships_json": "[]",
        }
    },
    "config": DEFAULT_TASK_CONFIG,
}

UCMV_GEN_CREW = {
    "id": UCMV_GEN_CREW_ID,
    "name": "2 · Convert to Metric Views",
    # Older seeded name(s) — renamed in place on existing installs.
    "previous_names": ["UC Metric View Generator — JSON Mode"],
    "process": "sequential",
    "reasoning": False,
    "memory": False,
    "verbose": True,
    "agent_ids": [UCMV_GEN_AGENT_ID],
    "task_ids": [UCMV_GEN_TASK_ID],
    "nodes": [
        _agent_node(UCMV_GEN_AGENT_ID, UCMV_GEN_AGENT, 68, 68),
        _task_node(UCMV_GEN_TASK_ID, UCMV_GEN_AGENT_ID, UCMV_GEN_TASK, 368, 68),
    ],
    "edges": [_agent_to_task_edge("ucmv-gen", UCMV_GEN_AGENT_ID, UCMV_GEN_TASK_ID)],
}

# ─────────────────────────────────────────────────────────────────────────────
# Crew 2b — UC Metric View Generator (Reconciled)
# Same generator, but with the iterative reconciliation loop turned ON: after each
# generation cycle it deploys the metric view and reconciles it cell-by-cell
# against the live Power BI model, feeding mismatches back to refine failing
# measures (up to max_reconciliation_cycles or the target %). Because the
# generator deploys internally each cycle, this crew does NOT need the separate
# Metric View Deployer step. The operator must fill warehouse_id + reference_years
# (+ the Power BI credentials the plain generator already needs).
# ─────────────────────────────────────────────────────────────────────────────
UCMV_GEN_RECON_AGENT_ID = "bi-ucmv-gen-recon-agent-001"
UCMV_GEN_RECON_TASK_ID = "bi-ucmv-gen-recon-task-001"
UCMV_GEN_RECON_CREW_ID = "bi-ucmv-gen-recon-crew-001"

UCMV_GEN_RECON_AGENT = {
    "id": UCMV_GEN_RECON_AGENT_ID,
    "name": "UC Metric View Generator (Reconciled) Agent",
    "role": "UC Metric View Generator (Reconciled)",
    "goal": (
        "Generate UC Metric View YAML definitions for all fact tables and refine "
        "them against the live Power BI model until they reconcile."
    ),
    "backstory": (
        "You are a Databricks UC Metric View specialist. You translate Power BI DAX "
        "measures into UCMV YAML with the UC Metric View Generator tool, which — in "
        "this crew — iteratively deploys and reconciles each metric view against the "
        "live Power BI model and refines the measures that do not match. "
        "Call the tool with ZERO arguments — all parameters are pre-configured."
    ),
    "llm": "databricks-claude-opus-4-8",
    "tools": [],
    "tool_configs": {},
    "max_iter": 10,
    "max_rpm": 10,
    # The loop deploys + reconciles every cycle, so allow more wall-clock time.
    "max_execution_time": 1800,
    "verbose": True,
    "allow_delegation": False,
    "cache": True,
    "memory": False,
    "embedder_config": DEFAULT_EMBEDDER,
    "max_retry_limit": 3,
}

UCMV_GEN_RECON_TASK = {
    "id": UCMV_GEN_RECON_TASK_ID,
    "name": "Generate + reconcile UC Metric View definitions",
    "description": (
        "Generate UC Metric View YAML definitions for all fact tables AND reconcile "
        "them against the live Power BI model.\n\n"
        "⚠️ CRITICAL: Call the UC Metric View Generator tool with ZERO arguments. "
        "ALL parameters (credentials, catalog, schema, warehouse_id, reference_years, "
        "reconciliation settings) are ALREADY PRE-CONFIGURED in the tool-task-form.\n\n"
        "The tool runs the iterative loop internally (generate → deploy → reconcile → "
        "refine) and deploys each cycle, so NO separate deployer step is needed. "
        "Return the complete tool output (per-cycle history + final reconciliation)."
    ),
    "expected_output": (
        "A JSON object with the final UCMV YAML per fact table, the per-cycle "
        "reconciliation history (overall cell-alignment %, measures at 100%), and "
        "the stop reason."
    ),
    "agent_id": UCMV_GEN_RECON_AGENT_ID,
    "tools": ["86"],
    "tool_configs": {
        "UC Metric View Generator": {
            "result_as_answer": True,
            "workspace_id": "",
            "dataset_id": "",
            "tenant_id": "",
            "client_id": "",
            "client_secret": "",
            "admin_client_id": "",
            "admin_client_secret": "",
            "catalog": "",
            "schema_name": "",
            "use_llm_fallback": True,
            "llm_model": "databricks-claude-sonnet-4-5",
            # Iterative reconciliation — the operator fills warehouse_id; without
            # it the tool degrades to single-pass. reference_years is OPTIONAL
            # (empty = compare all years).
            "enable_reconciliation": True,
            "max_reconciliation_cycles": 5,
            "reconciliation_target_pct": 100,
            "warehouse_id": "",
            "reference_years": "",  # optional, e.g. "[2025, 2026]" (empty = all years)
            # Visual-usage triage: set True to skip measures not shown/filtered in
            # any visual (directly or via a dependency chain) — needs the report's
            # visual-usage data; no-op without it. Base measures always kept.
            "prune_non_visual_measures": False,
            # Optional free-text model knowledge fed into the DAX→SQL translation.
            # Ships as a neutral template to edit (or clear) per model.
            "domain_context": EXAMPLE_DOMAIN_CONTEXT,
            # JSON-mode handoff fields (filled by the preceding Pipeline Config crew).
            "config_json": "{}",
            "measures_json": "[]",
            "mquery_json": "[]",
            "relationships_json": "[]",
        }
    },
    "config": DEFAULT_TASK_CONFIG,
}

UCMV_GEN_RECON_CREW = {
    "id": UCMV_GEN_RECON_CREW_ID,
    "name": "2 · Convert to Metric Views + Verify Numbers",
    # Older seeded name(s) — renamed in place on existing installs.
    "previous_names": ["UC Metric View Generator — Reconciled (iterative PBI check)"],
    "process": "sequential",
    "reasoning": False,
    "memory": False,
    "verbose": True,
    "agent_ids": [UCMV_GEN_RECON_AGENT_ID],
    "task_ids": [UCMV_GEN_RECON_TASK_ID],
    "nodes": [
        _agent_node(UCMV_GEN_RECON_AGENT_ID, UCMV_GEN_RECON_AGENT, 68, 68),
        _task_node(
            UCMV_GEN_RECON_TASK_ID,
            UCMV_GEN_RECON_AGENT_ID,
            UCMV_GEN_RECON_TASK,
            368,
            68,
        ),
    ],
    "edges": [
        _agent_to_task_edge(
            "ucmv-gen-recon", UCMV_GEN_RECON_AGENT_ID, UCMV_GEN_RECON_TASK_ID
        )
    ],
}

# ─────────────────────────────────────────────────────────────────────────────
# Crew 3 — UCMV Quality Validator
# ─────────────────────────────────────────────────────────────────────────────

UCMV_VAL_AGENT_ID = "bi-ucmv-val-agent-001"
UCMV_VAL_TASK_ID = "bi-ucmv-val-task-001"
UCMV_VAL_CREW_ID = "bi-ucmv-val-crew-001"

UCMV_VAL_AGENT = {
    "id": UCMV_VAL_AGENT_ID,
    "name": "UCMV Validator Agent",
    "role": "Metric View Quality Validator",
    "goal": (
        "Validate the generated UC Metric View YAML definitions against the original "
        "DAX expressions to detect semantic mismatches."
    ),
    "backstory": (
        "You are a quality assurance specialist for UC Metric Views. "
        "You validate each measure's SQL against the source DAX and flag mismatches. "
        "Call the Metric View Validator tool with ZERO arguments."
    ),
    "llm": "databricks-claude-opus-4-8",
    "tools": [],
    "tool_configs": {},
    "max_iter": 5,
    "max_rpm": 10,
    "max_execution_time": 300,
    "verbose": True,
    "allow_delegation": False,
    "cache": True,
    "memory": False,
    "embedder_config": DEFAULT_EMBEDDER,
    "max_retry_limit": 3,
}

UCMV_VAL_TASK = {
    "id": UCMV_VAL_TASK_ID,
    "name": "Validate UC Metric View YAML definitions",
    "description": (
        "Validate the generated UC Metric View YAML definitions against the original "
        "DAX expressions from the Power BI report.\n\n"
        "⚠️ CRITICAL: Call the Metric View Validator tool with ZERO arguments — "
        "yaml_content and measures_json are auto-injected from the flow.\n\n"
        "Return the validation summary with VALID/EQUIVALENT/REVIEW/INVALID per measure."
    ),
    "expected_output": (
        "A JSON validation report with per-table and per-measure results "
        "(valid, equivalent, review, invalid counts) and recommendations."
    ),
    "agent_id": UCMV_VAL_AGENT_ID,
    "tools": ["91"],
    "tool_configs": {
        "Metric View Validator": {
            "result_as_answer": True,
            "yaml_content": None,
            "measures_json": None,
        }
    },
    "config": DEFAULT_TASK_CONFIG,
}

UCMV_VAL_CREW = {
    "id": UCMV_VAL_CREW_ID,
    "name": "3 · Review Metric View Quality",
    # Older seeded name(s) — renamed in place on existing installs.
    "previous_names": ["UCMV Quality Validator"],
    "process": "sequential",
    "reasoning": False,
    "memory": False,
    "verbose": True,
    "agent_ids": [UCMV_VAL_AGENT_ID],
    "task_ids": [UCMV_VAL_TASK_ID],
    "nodes": [
        _agent_node(UCMV_VAL_AGENT_ID, UCMV_VAL_AGENT, 68, 68),
        _task_node(UCMV_VAL_TASK_ID, UCMV_VAL_AGENT_ID, UCMV_VAL_TASK, 368, 68),
    ],
    "edges": [_agent_to_task_edge("ucmv-val", UCMV_VAL_AGENT_ID, UCMV_VAL_TASK_ID)],
}

# ─────────────────────────────────────────────────────────────────────────────
# Crew 4 — Metric View Deployer
# ─────────────────────────────────────────────────────────────────────────────

DEPLOYER_AGENT_ID = "bi-deployer-agent-001"
DEPLOYER_TASK_ID = "bi-deployer-task-001"
DEPLOYER_CREW_ID = "bi-deployer-crew-001"

DEPLOYER_AGENT = {
    "id": DEPLOYER_AGENT_ID,
    "name": "Metric View Deployer Agent",
    "role": "Databricks Platform Engineer",
    "goal": "Deploy the UC Metric View definitions to the Databricks workspace.",
    "backstory": (
        "You are a Databricks platform engineer who deploys UC Metric View definitions. "
        "Call the Metric View Deployer tool with ZERO arguments — "
        "ucmv_output is auto-injected from the flow."
    ),
    "llm": "databricks-claude-opus-4-8",
    "tools": [],
    "tool_configs": {},
    "max_iter": 5,
    "max_rpm": 10,
    "max_execution_time": 300,
    "verbose": True,
    "allow_delegation": False,
    "cache": True,
    "memory": False,
    "embedder_config": DEFAULT_EMBEDDER,
    "max_retry_limit": 3,
}

DEPLOYER_TASK = {
    "id": DEPLOYER_TASK_ID,
    "name": "Deploy UC Metric View definitions",
    "description": (
        "Deploy the UC Metric View definitions from the previous step to Databricks.\n\n"
        "⚠️ CRITICAL: Call the Metric View Deployer tool with ZERO arguments — "
        "ucmv_output is auto-injected from the flow.\n\n"
        "Return the deployment status for each metric view."
    ),
    "expected_output": (
        "A JSON deployment report showing the status of each metric view "
        "(deployed/failed) with the full view names."
    ),
    "agent_id": DEPLOYER_AGENT_ID,
    "tools": ["88"],
    "tool_configs": {
        "Metric View Deployer": {
            "result_as_answer": True,
            "ucmv_output": None,
            "catalog": "",
            "schema_name": "",
            "warehouse_id": "",  # required for a real deploy (no fallback)
            "dry_run": False,
        }
    },
    "config": DEFAULT_TASK_CONFIG,
}

DEPLOYER_CREW = {
    "id": DEPLOYER_CREW_ID,
    "name": "5 · Deploy Metric Views",
    # Older seeded name(s) — renamed in place on existing installs.
    "previous_names": ["Metric View Deployer", "4 · Deploy Metric Views"],
    "process": "sequential",
    "reasoning": False,
    "memory": False,
    "verbose": True,
    "agent_ids": [DEPLOYER_AGENT_ID],
    "task_ids": [DEPLOYER_TASK_ID],
    "nodes": [
        _agent_node(DEPLOYER_AGENT_ID, DEPLOYER_AGENT, 68, 68),
        _task_node(DEPLOYER_TASK_ID, DEPLOYER_AGENT_ID, DEPLOYER_TASK, 368, 68),
    ],
    "edges": [_agent_to_task_edge("deployer", DEPLOYER_AGENT_ID, DEPLOYER_TASK_ID)],
}
