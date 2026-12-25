"""The pure rules that turn a ``CrewConfig`` into the engine's crew payload.

``KasalExecutionService.prepare_and_run_crew`` (``kasal_service.py``) reads the
stored agent and task rows and hands the engine one dictionary to run. What a
row may contribute to a YAML entry, and how the run's settings become that
dictionary, lives here: no database, no session, nothing to patch.

Logs go to the crew logger, as they did before this split.
"""

from collections.abc import Mapping

from src.core.logger import LoggerManager
from src.models.agent import Agent
from src.models.task import Task
from src.schemas.execution import CrewConfig
from src.utils.sensitive_data_utils import mask_sensitive_fields

crew_logger = LoggerManager.get_instance().crew

#: Per-agent LLM overrides stored on the agent row. NULL = inherit the model.
AGENT_LLM_OVERRIDE_FIELDS = (
    "execution_effort",
    "temperature",
    "thinking_budget_tokens",
    "reasoning_effort",
    "max_tokens",
)


def with_yaml_ids(
    entries: Mapping[str, dict[str, object]],
) -> list[dict[str, object]]:
    """The YAML entries as they are, each carrying its key as ``id`` if it has none."""
    for entry_id, entry in entries.items():
        if "id" not in entry:
            entry["id"] = entry_id
    return list(entries.values())


def fill_tool_configs(
    kind: str, entry_id: str, entry: dict[str, object], row: Agent | Task
) -> None:
    """Take the row's tool_configs when the payload does not carry the key.

    The payload wins when it CARRIES tool_configs, {} included: the canvas sends
    {} for a node whose MCP servers were removed, and reading the row instead
    resurrected its stale MCP_SERVERS. No key -> the row.
    """
    label = kind.capitalize()
    has_column = hasattr(row, "tool_configs")
    crew_logger.info("%s has tool_configs attribute: %s", label, has_column)
    if not has_column:
        crew_logger.warning(
            "%s %s does not have tool_configs attribute", label, entry_id
        )
        if "tool_configs" not in entry:
            entry["tool_configs"] = {}
        return
    crew_logger.info(
        "%s tool_configs value from DB: %s",
        label,
        mask_sensitive_fields(row.tool_configs),
    )
    if entry.get("tool_configs") is None:
        entry["tool_configs"] = row.tool_configs or {}
        source = "Using tool_configs from database"
    else:
        source = "Keeping tool_configs from YAML"
    tool_configs = entry["tool_configs"]
    crew_logger.info(
        "%s for %s %s: %s",
        source,
        kind,
        entry_id,
        sorted(tool_configs) if isinstance(tool_configs, dict) else [],
    )


def apply_llm_overrides(agent_config: dict[str, object], db_agent: Agent) -> None:
    """Fill in the per-agent LLM overrides the payload left out.

    They are form fields stored on the row, and reach a run only through the
    payload, which the canvas never filled: the temperature and thinking
    overrides were saved, shown, and ignored at run time. Same rule as
    tool_configs — the payload wins when it carries the key.
    """
    if agent_config.get("agent_settings_snapshot"):
        return
    for field in AGENT_LLM_OVERRIDE_FIELDS:
        if agent_config.get(field) is None:
            value = getattr(db_agent, field, None)
            if value is not None:
                agent_config[field] = value


def crew_section(
    execution_id: str,
    config: CrewConfig,
    inputs: Mapping[str, object],
    run_name: object,
) -> dict[str, object]:
    """The ``crew`` block: name, model, process type and reasoning settings."""
    process_type = inputs.get("process", "sequential")
    manager_llm = inputs.get("manager_llm")
    crew_logger.info("Execution %s using process type: %s", execution_id, process_type)

    # IMPORTANT: Use static "Default Crew" when run_name is None to ensure consistent crew_id
    # The crew_id hash includes agent_roles, task_names, model, group_id - so uniqueness is preserved
    crew: dict[str, object] = {
        "name": run_name or "Default Crew",
        "model": config.model,
        "process": process_type,
        # NOTE: `planning` / `planning_llm` are deliberately NOT forwarded. The
        # CrewAI-style prose planner was removed; the engine has no planner, so
        # those request/DB fields are legacy compatibility only and are ignored.
        "reasoning": (config.reasoning if hasattr(config, "reasoning") else False),
    }
    if process_type == "hierarchical" and manager_llm:
        crew["manager_llm"] = manager_llm
        crew_logger.info(
            "Configuring hierarchical process with manager_llm: %s", manager_llm
        )
    if inputs.get("reasoning_llm"):
        crew["reasoning_llm"] = inputs["reasoning_llm"]
    # Reasoning budget from the sidebar Reasoning section
    # ({"reasoning_effort": "low"|"medium"|"high"}). Carried to each agent in
    # CrewPreparation and applied to the agent's own LLM as the model's native
    # reasoning budget by the shared agent builder.
    if inputs.get("reasoning_config"):
        crew["reasoning_config"] = inputs["reasoning_config"]
    return crew


def copy_run_fields(
    execution_config: dict[str, object], config: CrewConfig, execution_id: str
) -> None:
    """Copy the per-run fields the engine needs onto its config.

    Built fresh here, not via adapt_config: each run field must be copied
    (memory scoping; the run's own time limit, else the 3600 s default).
    """
    if getattr(config, "run_timeout_seconds", None) is not None:
        execution_config["run_timeout_seconds"] = config.run_timeout_seconds
    session_id = getattr(config, "session_id", None)
    if session_id:
        execution_config["session_id"] = session_id
    workspace_scope = getattr(config, "memory_workspace_scope", None)
    if workspace_scope is not None:
        execution_config["memory_workspace_scope"] = workspace_scope

    # Crash-resume: thread the completed-task checkpoint through to the
    # subprocess (crew_config → Crew.kickoff(from_checkpoint=...)).
    resume_checkpoint = getattr(config, "resume_checkpoint", None)
    if resume_checkpoint:
        execution_config["resume_checkpoint"] = resume_checkpoint
        crew_logger.info(
            "Execution %s resuming from checkpoint with %s completed task(s)",
            execution_id,
            len(resume_checkpoint.get("completed") or []),
        )
