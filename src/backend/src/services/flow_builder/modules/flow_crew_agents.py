"""The agents of a flow crew: which agents run its tasks, and with which tools.

Flow crews are assembled from tasks that are already built, so a crew's agent
list comes from its tasks, and a tool an agent shares with one of its tasks is
de-duplicated here (the crew path does that in crew preparation, which flow
crews bypass).
"""

from collections.abc import Sequence
from typing import Protocol, runtime_checkable

from src.core.logger import LoggerManager

logger = LoggerManager.get_instance().flow


@runtime_checkable
class _ToolOwner(Protocol):
    """An agent (or task) carrying the tools it was built with."""

    tools: list[object]


def collect_task_agents(task_list: Sequence[object]) -> list[object]:
    """Unique agents assigned to ``task_list``, in first-seen task order.

    Deliberately not ``list(set(t.agent for t in task_list))``: the engine's
    ``Agent`` is a non-frozen Pydantic model, so Pydantic sets ``__hash__ = None``
    and ``set()`` raises ``TypeError: unhashable type: 'Agent'`` — every flow with
    a listener or router died there. Identity de-dupe via ``id()`` matches
    ``dedupe_agent_task_tools`` below, and preserving task order makes the
    derived crew name (``agents[0].role``) deterministic rather than dependent on
    set iteration order. Tasks with no agent are skipped instead of contributing a
    ``None`` to the crew's agent list.
    """
    agents: list[object] = []
    seen: set[int] = set()
    for task in task_list:
        agent = getattr(task, "agent", None)
        if agent is None or id(agent) in seen:
            continue
        seen.add(id(agent))
        agents.append(agent)
    return agents


def dedupe_agent_task_tools(
    agents: Sequence[object], task_list: Sequence[object]
) -> None:
    """Strip an agent's tool when the SAME tool (by name) is on a task it runs.

    Flow crews are assembled from already-built CrewAI ``Agent``/``Task`` objects,
    so we de-dupe on the instantiated tools' ``.name`` rather than config ids.
    For each task with an assigned agent, any agent tool whose name also appears
    among the task's tools is removed from the agent — the task-level instance is
    the configured, authoritative one. Best-effort: never raises (a flow must run
    even if this normalization can't be applied). ``agents`` is the crew's agent
    list; the tasks name their own agents, so it is not read.

    BEHAVIOR-PRESERVING GUARD: CrewAI lets a tool-less task inherit its agent's
    tools. So an agent that also runs a task with NO tools is skipped entirely —
    stripping its tools would strand that inheriting task. Identical tool set to
    before for every crew except the exact duplicate case being fixed.
    """
    try:
        inheriting = _agents_with_toolless_task(task_list)
        for task in task_list:
            agent = getattr(task, "agent", None)
            if isinstance(agent, _ToolOwner) and id(agent) not in inheriting:
                _strip_task_tools(agent, _tools_of(task))
    except (TypeError, ValueError) as exc:
        # An unhashable tool name, or an agent model refusing the new tool list.
        logger.debug("[FLOW] agent∩task tool de-dupe skipped: %s", exc)


def _tools_of(owner: object) -> list[object]:
    """The owner's tools, or ``[]`` when it carries none."""
    return list(owner.tools or []) if isinstance(owner, _ToolOwner) else []


def _agents_with_toolless_task(task_list: Sequence[object]) -> set[int]:
    """Agents (by identity) that run a task with no tools: it inherits theirs."""
    inheriting: set[int] = set()
    for task in task_list:
        agent = getattr(task, "agent", None)
        if agent is not None and not _tools_of(task):
            inheriting.add(id(agent))
    return inheriting


def _strip_task_tools(agent: _ToolOwner, task_tools: list[object]) -> None:
    """Remove from ``agent`` every tool whose name is also on ``task_tools``."""
    agent_tools = list(agent.tools or [])
    task_tool_names = {
        getattr(tool, "name", None)
        for tool in task_tools
        if getattr(tool, "name", None)
    }
    if not agent_tools or not task_tool_names:
        return
    kept = [t for t in agent_tools if getattr(t, "name", None) not in task_tool_names]
    if len(kept) == len(agent_tools):
        return
    removed = [
        getattr(t, "name", "?")
        for t in agent_tools
        if getattr(t, "name", None) in task_tool_names
    ]
    agent.tools = kept
    logger.info(
        "[FLOW] Agent '%s': removed tool(s) %s also present on its task — built "
        "at task level with the task's config (avoids an empty-config duplicate "
        "tool instance).",
        getattr(agent, "role", "Unknown"),
        removed,
    )
