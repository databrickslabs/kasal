"""BI Specialist report crews: Report References (Power BI) and the PBI visual ->
UC Metric View mapper.

They read the Power BI report itself, after the metric views are deployed. Split
out of ``bi_specialist_crews``, which re-exports every name defined here so the
public import path stays stable.
"""

from src.seeds.bi_specialist_crew_builders import (
    DEFAULT_EMBEDDER,
    DEFAULT_TASK_CONFIG,
    _agent_node,
    _agent_to_task_edge,
    _task_node,
)

# ─────────────────────────────────────────────────────────────────────────────
# Crew 5 — Report References (Power BI)
# ─────────────────────────────────────────────────────────────────────────────

REFERENCES_AGENT_ID = "bi-references-agent-001"
REFERENCES_TASK_ID = "bi-references-task-001"
REFERENCES_CREW_ID = "bi-references-crew-001"

REFERENCES_AGENT = {
    "id": REFERENCES_AGENT_ID,
    "name": "Report References Agent",
    "role": "Report Conversion Manager",
    "goal": "Extract visual-to-measure references from the Power BI Fabric report.",
    "backstory": (
        "You extract measure and table references from Microsoft Fabric reports "
        "using the Power BI Report References Tool. "
        "IMMEDIATELY call the tool with ZERO arguments — all parameters are pre-configured."
    ),
    "llm": "databricks-claude-opus-4-8",
    "tools": [],
    "tool_configs": {},
    "max_iter": 3,
    "max_rpm": 10,
    "max_execution_time": 300,
    "verbose": True,
    "allow_delegation": False,
    "cache": True,
    "memory": False,
    "embedder_config": DEFAULT_EMBEDDER,
    "max_retry_limit": 3,
}

REFERENCES_TASK = {
    "id": REFERENCES_TASK_ID,
    "name": "Extract Power BI Report References",
    "description": (
        'IMMEDIATELY call the "Power BI Report References Tool" with parameters defined '
        "in the input task form.\n"
        "ALL required parameters (workspace_id, dataset_id, authentication credentials) "
        "are ALREADY PRE-CONFIGURED in the tool-task-form. "
        "You do NOT need to ask for them or provide them.\n\n"
        "DO NOT ask the user for any information. Just call the tool NOW.\n\n"
        "Return the tool's output directly."
    ),
    "expected_output": (
        "A structured report of visual-to-measure and visual-to-table references "
        "per report page, ready to pass to the PBI Visual-UCMV Mapper."
    ),
    "agent_id": REFERENCES_AGENT_ID,
    "tools": ["78"],
    "tool_configs": {
        "Power BI Report References Tool": {
            "result_as_answer": True,
            "workspace_id": "",
            "dataset_id": "",
            "report_id": "",
            "tenant_id": "",
            "client_id": "",
            "client_secret": "",
            "output_format": "json",
        }
    },
    "config": DEFAULT_TASK_CONFIG,
}

REFERENCES_CREW = {
    "id": REFERENCES_CREW_ID,
    "name": "6 · Find Report Fields & Visuals",
    # Older seeded name(s) — renamed in place on existing installs.
    "previous_names": ["references", "Find Report Fields & Visuals"],
    "process": "sequential",
    "reasoning": False,
    "memory": False,
    "verbose": True,
    "agent_ids": [REFERENCES_AGENT_ID],
    "task_ids": [REFERENCES_TASK_ID],
    "nodes": [
        _agent_node(REFERENCES_AGENT_ID, REFERENCES_AGENT, 68, 68),
        _task_node(REFERENCES_TASK_ID, REFERENCES_AGENT_ID, REFERENCES_TASK, 368, 68),
    ],
    "edges": [
        _agent_to_task_edge("references", REFERENCES_AGENT_ID, REFERENCES_TASK_ID)
    ],
}

# ─────────────────────────────────────────────────────────────────────────────
# Crew 6 — PBI Visual-UCMV Mapper
# ─────────────────────────────────────────────────────────────────────────────

MAPPER_AGENT_ID = "bi-mapper-agent-001"
MAPPER_TASK_ID = "bi-mapper-task-001"
MAPPER_CREW_ID = "bi-mapper-crew-001"

MAPPER_AGENT = {
    "id": MAPPER_AGENT_ID,
    "name": "PBI Visual-UCMV Mapper Agent",
    "role": "Databricks Analytics Engineer",
    "goal": "Map Power BI report visuals to deployed UC Metric View metric views.",
    "backstory": (
        "You map Power BI visuals to UC Metric Views using the PBI Visual-UCMV Mapper tool. "
        "report_references_json and ucmv_output are pre-configured or auto-injected. "
        "Call the tool with ZERO arguments."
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

MAPPER_TASK = {
    "id": MAPPER_TASK_ID,
    "name": "Map PBI visuals to UC Metric Views",
    "description": (
        "Map the pre-configured visual definitions to the deployed UC Metric View.\n\n"
        "⚠️ CRITICAL: Call the PBI Visual-UCMV Mapper tool with ZERO arguments. "
        "report_references_json and ucmv_output are pre-configured in the tool-task-form "
        "or auto-injected from the flow.\n\n"
        "Return the visual_mappings JSON array."
    ),
    "expected_output": (
        "A JSON object with visual_mappings array: each entry maps a PBI visual to its "
        "UCMV view, dimensions, measures, and executable Databricks SQL."
    ),
    "agent_id": MAPPER_AGENT_ID,
    "tools": ["94"],
    "tool_configs": {
        "PBI Visual-UCMV Mapper": {
            "result_as_answer": True,
            "report_references_json": None,
            "ucmv_output": None,
            "measures_json": None,
            "catalog": "",
            "schema_name": "",
            "dashboard_title": "",
            "databricks_host": "",
            "llm_model": "databricks-claude-sonnet-4-5",
        }
    },
    "config": DEFAULT_TASK_CONFIG,
}

MAPPER_CREW = {
    "id": MAPPER_CREW_ID,
    "name": "7 · Map Report Visuals to Metric Views",
    # Older seeded name(s) — renamed in place on existing installs.
    "previous_names": ["PBI Visual-UCMV Mapper", "Map Report Visuals to Metric Views"],
    "process": "sequential",
    "reasoning": False,
    "memory": False,
    "verbose": True,
    "agent_ids": [MAPPER_AGENT_ID],
    "task_ids": [MAPPER_TASK_ID],
    "nodes": [
        _agent_node(MAPPER_AGENT_ID, MAPPER_AGENT, 68, 68),
        _task_node(MAPPER_TASK_ID, MAPPER_AGENT_ID, MAPPER_TASK, 368, 68),
    ],
    "edges": [_agent_to_task_edge("mapper", MAPPER_AGENT_ID, MAPPER_TASK_ID)],
}
