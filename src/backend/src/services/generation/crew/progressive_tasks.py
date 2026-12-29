"""Pure helpers for planned tasks and agents: briefs, tool ids, and record payloads.

Nothing here touches the database, the LLM or the event stream. The persistence
steps in ``progressive_entities`` call these and then write the result.
"""

import logging
from typing import Dict, List, Mapping, Optional, Sequence, Set, Tuple, Union

from src.schemas.genie import GenieSpace
from src.schemas.task_generation import Agent as TaskGenAgent
from src.schemas.task_generation import TaskGenerationResponse
from src.services.generation.crew.progressive_state import (
    IndexedTask,
    PlanItem,
    Record,
    as_text,
    name_list,
    str_list,
    text_field,
)
from src.services.generation.mcp_assignment import task_mcp_configs

logger = logging.getLogger(__name__)

#: Advanced-config keys copied from the agent generator onto the agent row.
ADVANCED_AGENT_KEYS = (
    "function_calling_llm",
    "max_iter",
    "max_rpm",
    "verbose",
    "allow_delegation",
    "cache",
    "code_execution_mode",
    "max_retry_limit",
    "use_system_prompt",
    "respect_context_window",
)


def _as_id(value: object) -> Optional[str]:
    return value if isinstance(value, str) else None


def find_agent_context(
    task_plan: PlanItem, agent_results: Sequence[Record]
) -> Optional[TaskGenAgent]:
    """The saved agent a task is assigned to, as the task generator's context."""
    assigned = text_field(task_plan, "assigned_agent")
    if not assigned:
        return None
    for agent in agent_results:
        if as_text(agent.get("name")).lower() == assigned.lower():
            return TaskGenAgent(
                name=as_text(agent["name"]),
                role=as_text(agent.get("role")),
                goal=as_text(agent.get("goal")),
                backstory=as_text(agent.get("backstory")),
            )
    return None


def task_brief(task_plan: PlanItem, task_name: str, crew_prompt: str) -> str:
    """What to tell the LLM that writes ONE task's description.

    The brief leads with this task's SCOPE, names what it RECEIVES from earlier
    tasks and what it must PRODUCE, and carries the user's request only as
    background. Leading with the whole request is what made every task restate
    the whole job. Only data goes in here; the instructions live in the
    DB-backed ``generate_task`` template. With no plan scope the wording falls
    back to the original form.
    """
    scope = " ".join(text_field(task_plan, "scope").split())
    produces = " ".join(text_field(task_plan, "produces").split())
    context_names = name_list(task_plan, "context")
    mcp_servers = str_list(task_plan, "mcp_servers")
    if not scope and not produces and not context_names and not mcp_servers:
        return (
            f"Create a task named '{task_name}' for a crew that: "
            f"{crew_prompt}. THIS SPECIFIC TASK is '{task_name}'."
        )

    lines = [f"Create a task named '{task_name}'."]
    if scope:
        lines.append(f"THIS TASK'S SCOPE — its only responsibility: {scope}")
    if context_names:
        lines.append(
            "It RECEIVES the output of these earlier tasks, already done: "
            + ", ".join(context_names)
        )
    if produces:
        lines.append(f"It PRODUCES: {produces}")
    if mcp_servers:
        lines.append("MCP servers assigned to THIS task: " + ", ".join(mcp_servers))
    # Last, and labelled as background: leading with it is what made every
    # task restate the whole job.
    lines.append(f"For background, the crew as a whole: {crew_prompt}")
    return "\n".join(lines)


def ancestor_tool_ids(
    task_plan: PlanItem,
    plan_tasks: Sequence[PlanItem],
    tools_by_task: Mapping[str, Sequence[str]],
) -> Set[str]:
    """Tool ids already held by the tasks this one depends on, transitively.

    A dependency is the crew stating "this task receives that task's output", so
    re-taking the same capability along that chain repeats the upstream task's
    work. This is keyed on the TOOL, not the kind of work, and it follows only
    dependencies: independent tasks in a fan-out may still share a tool.
    """
    by_name = {str(task.get("name") or ""): task for task in plan_tasks}
    seen: Set[str] = set()
    frontier = name_list(task_plan, "context")
    held: Set[str] = set()
    while frontier:
        name = frontier.pop()
        if not name or name in seen:
            continue
        seen.add(name)
        held.update(tools_by_task.get(name, []))
        ancestor = by_name.get(name)
        if ancestor is not None:
            frontier.extend(name_list(ancestor, "context"))
    return held


def task_tool_ids(
    tools: Optional[Sequence[Union[str, Mapping[str, object]]]],
    name_to_id: Mapping[str, str],
    exclude: Optional[Set[str]] = None,
) -> List[str]:
    """Map generated tool NAMES onto workspace tool ids.

    ``exclude`` carries the tools this task's dependencies already hold (see
    ``ancestor_tool_ids``): a prompt rule is a preference and a model can name a
    tool it was never offered, so the structural rule is applied here. An
    unknown name is dropped rather than failing the whole generation.
    """
    already_held = exclude or set()
    resolved: List[str] = []
    for entry in tools or []:
        name = entry.get("name") if isinstance(entry, dict) else str(entry)
        if not isinstance(name, str) or not name or name not in name_to_id:
            continue
        tool_id = name_to_id[name]
        if tool_id in already_held:
            logger.info(
                "Dropping %s: a task this one depends on already holds it", name
            )
            continue
        resolved.append(tool_id)
    return resolved


def resolve_agent_id(
    task_plan: PlanItem, agent_results: Sequence[Record]
) -> Optional[str]:
    """The database id of the agent a task is assigned to.

    Falls back to the first saved agent when the plan names none, or names one
    that was not saved.
    """
    if not agent_results:
        return None
    assigned = text_field(task_plan, "assigned_agent")
    if assigned:
        for agent in agent_results:
            if as_text(agent.get("name")).lower() == assigned.lower():
                return _as_id(agent["id"])
    return _as_id(agent_results[0]["id"])


def build_agent_data(
    agent_config: Mapping[str, object],
    agent_name: str,
    agent_role: str,
    model: str,
    has_memory: bool,
) -> Dict[str, object]:
    """The row written for one generated agent.

    With no persistent memory backend, memory is disabled: otherwise memory
    silently writes to ephemeral local storage that does not survive in a
    deployed app.
    """
    agent_data: Dict[str, object] = {
        "name": agent_config.get("name", agent_name),
        "role": agent_config.get("role", agent_role),
        "goal": agent_config.get("goal", ""),
        "backstory": agent_config.get("backstory", ""),
        "llm": model,
        # Tools are assigned at the task level, not agent level.
        "tools": [],
    }
    if not has_memory:
        agent_data["memory"] = False
    advanced = agent_config.get("advanced_config", {})
    if isinstance(advanced, Mapping):
        for key in ADVANCED_AGENT_KEYS:
            if key in advanced:
                agent_data[key] = advanced[key]
    return agent_data


def build_task_data(
    response: TaskGenerationResponse,
    task_plan: PlanItem,
    tool_ids: List[str],
) -> Dict[str, object]:
    """The row written for one generated task."""
    return {
        "name": response.name,
        "description": response.description,
        "expected_output": response.expected_output,
        "tools": tool_ids,
        "tool_configs": task_mcp_configs(str_list(task_plan, "mcp_servers")),
        "async_execution": False,
        "human_input": False,
        "llm_guardrail": (
            response.llm_guardrail.model_dump() if response.llm_guardrail else None
        ),
    }


def build_fallback_task_data(
    task_name: str, crew_prompt: str, task_plan: PlanItem
) -> Dict[str, object]:
    """A minimal task synthesized from the plan when generation produced none."""
    return {
        "name": task_name,
        "description": (
            f"{task_name} — complete this task for a crew that: {crew_prompt}"
        ),
        "expected_output": "A complete, well-structured result for this task.",
        "tools": [],
        "tool_configs": task_mcp_configs(str_list(task_plan, "mcp_servers")),
        "async_execution": False,
        "human_input": False,
        "llm_guardrail": None,
    }


def group_tasks(
    plan_tasks: List[PlanItem],
) -> Tuple[Dict[str, List[IndexedTask]], List[IndexedTask]]:
    """Split the plan's tasks by assigned agent (lower-cased), plus the unassigned ones.

    Each task keeps its position in the plan.
    """
    tasks_by_agent: Dict[str, List[IndexedTask]] = {}
    unassigned: List[IndexedTask] = []
    for index, task_plan in enumerate(plan_tasks):
        assigned = text_field(task_plan, "assigned_agent")
        if assigned:
            tasks_by_agent.setdefault(assigned.lower(), []).append((index, task_plan))
        else:
            unassigned.append((index, task_plan))
    return tasks_by_agent, unassigned


def llm_tool_entries(
    tools_with_details: Sequence[Mapping[str, str]],
) -> List[Dict[str, str]]:
    """The workspace tools as the plan's tasks are offered them: name + description."""
    return [
        {
            "name": t.get("title") or t.get("name", ""),
            "description": t.get("description", ""),
        }
        for t in tools_with_details
        if t.get("title") or t.get("name")
    ]


def _plan_of(task_result: Record) -> Dict[str, object]:
    """The plan entry a saved task was generated from (empty when absent)."""
    plan = task_result.get("_plan")
    return plan if isinstance(plan, dict) else {}


def dependency_updates(task_results: List[Record]) -> List[Tuple[Record, List[str]]]:
    """Each saved task whose plan names context tasks, with those tasks' saved ids.

    A context reference is a plan-task NAME and resolves to the id that name was
    saved under; a reference to the task itself, or to a name nothing was saved
    as, is dropped.
    """
    task_name_to_id: Dict[str, str] = {}
    for t in task_results:
        name = as_text(t.get("name"))
        tid = as_text(t.get("id"))
        if name and tid:
            task_name_to_id[name] = tid

    updates: List[Tuple[Record, List[str]]] = []
    for t in task_results:
        resolved_ids: List[str] = []
        for ref in str_list(_plan_of(t), "context"):
            dep_id = task_name_to_id.get(ref)
            if dep_id and dep_id != t.get("id"):
                resolved_ids.append(dep_id)
        if resolved_ids:
            updates.append((t, resolved_ids))
    return updates


def genie_space_suggestion(space: GenieSpace) -> Dict[str, object]:
    """The fields of a Genie space the frontend needs to suggest it for a task."""
    return {
        "id": space.id,
        "name": space.name,
        "description": space.description or "",
    }
