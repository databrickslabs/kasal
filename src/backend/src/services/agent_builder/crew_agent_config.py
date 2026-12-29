"""Agent config normalisation done before a crew's agents are built.

Pure edits to the crew config the run was handed: no DB access, so they are safe
on either side of the subprocess boundary. ``CrewPreparation`` calls them before
it builds anything (``dedupe_agent_task_tools``) and once per agent while
building (``apply_task_mcp_servers``, ``apply_crew_reasoning``).
"""

from __future__ import annotations

from typing import Mapping, Sequence

from src.core.logger import LoggerManager

logger = LoggerManager.get_instance().crew

_AGENT_REFERENCE_KEYS = ("id", "name", "role")


def _dict_entries(value: object) -> list[dict[str, object]]:
    """The mapping entries of a config section; a section is a list of dicts."""
    if not isinstance(value, list):
        return []
    return [entry for entry in value if isinstance(entry, dict)]


def _agent_refs(agent_config: Mapping[str, object]) -> set[str]:
    """Every form a task may use to name this agent, as strings."""
    return {
        str(agent_config[key]) for key in _AGENT_REFERENCE_KEYS if agent_config.get(key)
    }


def _tool_ids(tools: object) -> set[str]:
    """A tools list as string ids (the config mixes ints and strings)."""
    if not isinstance(tools, (list, tuple)):
        return set()
    return {str(tool) for tool in tools if tool is not None}


def _task_tools_by_agent(
    tasks: Sequence[Mapping[str, object]],
) -> tuple[dict[str, set[str]], set[str]]:
    """Tool ids per agent reference, and the agents with a tool-less task.

    A task with no tools inherits its agent's tools at runtime, so an agent that
    runs one must keep every tool it has.
    """
    tools_by_agent: dict[str, set[str]] = {}
    inheriting: set[str] = set()
    for task_config in tasks:
        agent_ref = task_config.get("agent")
        if not agent_ref:
            continue
        tool_ids = _tool_ids(task_config.get("tools"))
        if not tool_ids:
            inheriting.add(str(agent_ref))
            continue
        tools_by_agent.setdefault(str(agent_ref), set()).update(tool_ids)
    return tools_by_agent, inheriting


def _strip_shared_tools(
    agent_config: dict[str, object],
    tools_by_agent: Mapping[str, set[str]],
    inheriting: set[str],
) -> None:
    """Drop the agent's tools that one of its own tasks also lists."""
    agent_tools = agent_config.get("tools")
    if not isinstance(agent_tools, list) or not agent_tools:
        return
    refs = _agent_refs(agent_config)
    if refs & inheriting:
        return
    task_tool_ids: set[str] = set()
    for ref in refs:
        task_tool_ids |= tools_by_agent.get(ref, set())
    removed = [tool for tool in agent_tools if str(tool) in task_tool_ids]
    if not removed:
        return
    agent_name = agent_config.get(
        "name", agent_config.get("role", agent_config.get("id", "unknown"))
    )
    logger.info(
        "[CrewPreparation] Agent '%s': removed tool(s) %s also present on its "
        "task(s) — they are built at task level with the task's configuration "
        "(avoids an empty-config duplicate tool instance).",
        agent_name,
        removed,
    )
    agent_config["tools"] = [
        tool for tool in agent_tools if str(tool) not in task_tool_ids
    ]


def dedupe_agent_task_tools(config: Mapping[str, object]) -> None:
    """Strip an agent's tool when the SAME tool is also on a task it runs.

    A tool defined at BOTH agent and task level is built twice — once with the
    AGENT's ``tool_configs`` and once with the TASK's. The engine then exposes
    two same-named tools to the LLM during that task, and it may pick the
    agent-level instance — which typically carries an EMPTY config (the UI
    stores tool configuration on the task node), so a config-driven tool like
    the Pipeline Config Generator fails with "workspace_id ... required" even
    though the task is configured correctly.

    The task-level instance is the configured, authoritative one, so the
    duplicate is dropped from the agent. An agent-only tool (no task overrides
    it) is left untouched — this only removes genuine agent∩task duplicates.

    BEHAVIOR-PRESERVING GUARD: a task with an EMPTY tools list inherits its
    agent's tools. So an agent that also runs a task listing NO tools is skipped
    entirely, and an agent only loses tools it shares with its OWN tasks. The
    tool set the LLM sees is identical to before for every crew except the exact
    duplicate case this fixes.
    """
    agents = _dict_entries(config.get("agents"))
    tasks = _dict_entries(config.get("tasks"))
    if not agents or not tasks:
        return
    tools_by_agent, inheriting = _task_tools_by_agent(tasks)
    if not tools_by_agent:
        return
    for agent_config in agents:
        _strip_shared_tools(agent_config, tools_by_agent, inheriting)


def apply_task_mcp_servers(
    agent_config: dict[str, object],
    requirements: Mapping[str, list[str]],
    refs: Sequence[object],
    agent_name: str,
) -> None:
    """Give the agent the MCP servers its assigned tasks need.

    ``refs`` are tried in order — the resolved Kasal UUID, the config id, the
    name — because ``collect_agent_mcp_requirements`` keys by the config-level
    reference while the caller may already hold the Kasal UUID.
    """
    servers = next(
        (
            requirements[ref]
            for ref in refs
            if isinstance(ref, str) and requirements.get(ref)
        ),
        [],
    )
    if not servers:
        return
    logger.info("Agent %s will have MCP servers from tasks: %s", agent_name, servers)
    tool_configs = agent_config.setdefault("tool_configs", {})
    if not isinstance(tool_configs, dict):
        raise TypeError(f"Agent {agent_name!r}: tool_configs is not a mapping")
    tool_configs["MCP_SERVERS"] = {"servers": servers}


def apply_crew_reasoning(
    agent_config: dict[str, object],
    crew_config: Mapping[str, object],
    agent_name: str,
) -> None:
    """Propagate the crew-level reasoning budget to an agent that sets none.

    Reasoning is the MODEL's native reasoning budget (there is no plan/replan
    loop); the shared agent builder applies it to the agent's own LLM
    (``kernel/agent_builder._apply_reasoning_effort``). The effort level
    (``{"reasoning_effort": "low"|"medium"|"high"}``) comes from the sidebar
    Reasoning section.
    """
    if crew_config.get("reasoning") and "reasoning" not in agent_config:
        agent_config["reasoning"] = True
        logger.info("Agent %s: Enabling reasoning from crew-level config", agent_name)
    reasoning_config = crew_config.get("reasoning_config")
    if reasoning_config and "reasoning_config" not in agent_config:
        agent_config["reasoning_config"] = reasoning_config
        # Only the effort level: the config is logged by key, never whole.
        effort = (
            reasoning_config.get("reasoning_effort")
            if isinstance(reasoning_config, dict)
            else None
        )
        logger.info(
            "Agent %s: Applying crew-level reasoning_config (reasoning_effort=%s)",
            agent_name,
            effort,
        )
