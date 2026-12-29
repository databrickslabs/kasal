"""Build one flow task: load its row and agent, then the runtime agent and task.

Starting points, listeners and routers all build their tasks the same way; what
differs is how the canvas is searched and how the log names the task, which a
``TaskRole`` carries. Each step falls back to the crew canvas for a task or agent
that never reached the database.
"""

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Optional, Protocol, runtime_checkable
from uuid import UUID

from src.core.logger import LoggerManager
from src.services.flow_builder.mcp_assignments import (
    apply_flow_mcp_assignments,
    flow_task_tool_ids,
)
from src.services.flow_builder.modules.canvas_fallback import canvas_task_data
from src.services.flow_builder.modules.flow_processing.canvas import (
    CanvasTask,
    Node,
    agent_from_node,
    agent_id_of,
    canvas_items,
    locate_task,
    node_data,
    sole_node,
    text_id,
)
from src.services.flow_builder.modules.stale_task_config import (
    merge_task_tool_configs,
    resync_stale_task_configs,
)
from src.utils.sensitive_data_utils import safe_log_tool_configs
from src.utils.user_context import GroupContext

logger = LoggerManager.get_instance().flow


def to_uuid(value: object) -> UUID:
    """Convert a string or UUID to UUID object."""
    if isinstance(value, UUID):
        return value
    if isinstance(value, str):
        return UUID(value)
    raise ValueError(f"Cannot convert {type(value)} to UUID")


@runtime_checkable
class EntityReader(Protocol):
    """The ``get`` each repository in the flow's data-access bundle offers."""

    async def get(self, entity_id: object) -> object: ...


class RuntimeTask(Protocol):
    """What the processors read and set on a built task."""

    description: str
    agent: object
    context: Optional[list["RuntimeTask"]]


def reader(
    repositories: Optional[Mapping[str, object]], key: str
) -> Optional[EntityReader]:
    """The repository under ``key``, or ``None`` when the bundle has none."""
    candidate = repositories.get(key) if repositories else None
    return candidate if isinstance(candidate, EntityReader) else None


@dataclass(frozen=True)
class FlowBuild:
    """Everything building a flow task needs, fixed for one processing pass."""

    flow_config: dict[str, object]
    repositories: dict[str, object]
    task_repo: EntityReader
    group_context: Optional[GroupContext]
    task_callback: object

    @property
    def crew_repo(self) -> Optional[EntityReader]:
        return reader(self.repositories, "crew")

    @property
    def agent_repo(self) -> Optional[EntityReader]:
        return reader(self.repositories, "agent")


def flow_build(
    flow_config: dict[str, object],
    repositories: Optional[dict[str, object]],
    group_context: Optional[GroupContext],
    callbacks: Optional[Mapping[str, object]],
) -> Optional[FlowBuild]:
    """The build context, or ``None`` when the bundle has no task repository."""
    task_repo = reader(repositories, "task")
    if task_repo is None or repositories is None:
        return None
    task_callback = callbacks.get("task_callback") if callbacks else None
    return FlowBuild(flow_config, repositories, task_repo, group_context, task_callback)


async def load_crew(build: FlowBuild, crew_id: str) -> object:
    """The crew row for ``crew_id`` (crew ids are UUIDs on the model)."""
    crew_uuid = to_uuid(crew_id)
    crew_repo = build.crew_repo
    return await crew_repo.get(crew_uuid) if crew_repo else None


@dataclass(frozen=True)
class TaskRole:
    """How one kind of flow element finds its tasks and names them in the log."""

    #: How the log names the task: "task", "listener task" or "router task".
    label: str
    #: The stale-config re-sync tag; ``None`` for elements that do not re-sync.
    resync_kind: Optional[str]
    #: Use the crew's only task node when no node matches the task id.
    sole_task_fallback: bool = False
    #: Use the crew's only agent node when no agent was found for the task.
    sole_agent_fallback: bool = False
    #: How the log names the crew a task is added to.
    crew_label: str = "crew"

    @property
    def title(self) -> str:
        return self.label.capitalize()

    @property
    def agent_title(self) -> str:
        return self.label.replace("task", "agent").capitalize()


STARTING_POINT = TaskRole("task", "flow", sole_agent_fallback=True)
LISTENER = TaskRole(
    "listener task", "listener", sole_task_fallback=True, crew_label="listener crew"
)
ROUTER = TaskRole("router task", None)


@dataclass(frozen=True)
class CrewRef:
    """The crew a task is built for."""

    crew_id: str
    crew_data: object


@dataclass(frozen=True)
class _Resolved:
    task_id: str
    task_data: object
    task_node_data: Optional[Node]
    agent_id: str
    agent_node_data: Optional[Node]


@dataclass(frozen=True)
class BuiltTask:
    """A built task, the agent that runs it, and whether it runs async (parallel)."""

    task: RuntimeTask
    agent_id: str
    is_async: bool


async def build_flow_task(
    build: FlowBuild, role: TaskRole, crew: CrewRef, task_id: str, where: str
) -> Optional[BuiltTask]:
    """Build ``task_id`` for ``crew``, or ``None`` when its task or agent is missing.

    ``where`` ends the not-found warning (", skipping" or " for route <name>").
    """
    found = await _resolve(build, role, crew, task_id, where)
    if found is None:
        return None
    agent_data = await _agent_data(build, role, found)
    if not agent_data:
        logger.warning(
            "Agent %s not found in database or crew nodes for %s %s",
            found.agent_id,
            role.label,
            task_id,
        )
        return None
    task = await _configure(build, role, crew, found, agent_data)
    is_async = bool(getattr(found.task_data, "async_execution", False))
    return BuiltTask(task, found.agent_id, is_async)


async def build_crew_tasks(
    build: FlowBuild,
    role: TaskRole,
    crew: CrewRef,
    task_ids: Sequence[str],
    all_tasks: dict[str, object],
) -> list[RuntimeTask]:
    """Build a crew's tasks in order, registering each in ``all_tasks``.

    A task not marked async waits on the one before it (``task.context``), so the
    crew runs them sequentially; async tasks run in parallel.
    """
    tasks: list[RuntimeTask] = []
    for index, task_id in enumerate(task_ids):
        built = await build_flow_task(build, role, crew, task_id, ", skipping")
        if built is None:
            continue
        if built.is_async:
            logger.info("  Task %s marked for async execution (parallel)", task_id)
        elif index > 0 and tasks:
            built.task.context = [tasks[-1]]
            logger.info(
                "  Task %s will wait for previous task %s (sequential)",
                task_id,
                task_ids[index - 1],
            )
        all_tasks[str(task_id)] = built.task
        tasks.append(built.task)
        logger.info(
            "  Added task %s (index %d) to %s %s, agent %s",
            task_id,
            index,
            role.crew_label,
            crew.crew_id,
            built.agent_id,
        )
    return tasks


async def _resolve(
    build: FlowBuild, role: TaskRole, crew: CrewRef, task_id: str, where: str
) -> Optional[_Resolved]:
    """The task row (or its canvas stand-in) and the id of the agent that runs it."""
    task_data = await build.task_repo.get(task_id)
    canvas = locate_task(crew.crew_data, task_id, role.label, role.sole_task_fallback)
    if canvas.replaces_row:
        # Rebuild from the node so tool_configs come from the current crew node,
        # not from a stale row for the mismatched task id.
        task_data = None
    if not task_data:
        if not canvas.task_node_data:
            logger.warning(
                "%s %s not found in database or crew nodes%s",
                role.title,
                task_id,
                where,
            )
            return None
        logger.info(
            "%s %s not in database, using embedded node data from crew",
            role.title,
            task_id,
        )
        # Policy (guardrails, human input) comes from the node too.
        task_data = canvas_task_data(task_id, canvas.task_node_data, canvas.agent_id)
    agent_id, agent_node_data = _agent_for(role, crew, task_data, task_id, canvas)
    if not agent_id:
        logger.warning("Could not resolve agent for %s %s", role.label, task_id)
        return None
    return _Resolved(
        task_id, task_data, canvas.task_node_data, agent_id, agent_node_data
    )


def _agent_for(
    role: TaskRole, crew: CrewRef, task_data: object, task_id: str, canvas: CanvasTask
) -> tuple[Optional[str], Optional[Node]]:
    """The agent from the canvas, else the row's ``agent_id``, else the sole agent node."""
    agent_id, agent_node_data = canvas.agent_id, canvas.agent_node_data
    if not agent_id:
        agent_id = text_id(getattr(task_data, "agent_id", None))
        if agent_id:
            logger.info(
                "  Using agent %s from task.agent_id for %s %s",
                agent_id,
                role.label,
                task_id,
            )
    if agent_id or not role.sole_agent_fallback:
        return agent_id, agent_node_data
    # The flow's task id may not match the crew's canvas task node (ids diverge
    # after re-creation): a crew with exactly one agent node uses it.
    sole_agent = sole_node(canvas_items(crew.crew_data, "nodes"), "agentNode")
    if sole_agent is None:
        return agent_id, agent_node_data
    agent_id = agent_id_of(sole_agent)
    if agent_id:
        logger.info(
            "  Using sole agentNode %s from crew as fallback for task %s",
            agent_id,
            task_id,
        )
    return agent_id, node_data(sole_agent)


async def _agent_data(build: FlowBuild, role: TaskRole, found: _Resolved) -> object:
    """The agent row, or its canvas stand-in when the database has none."""
    agent_repo = build.agent_repo
    agent_data = await agent_repo.get(found.agent_id) if agent_repo else None
    if not agent_data and found.agent_node_data:
        logger.info(
            "%s %s not in database, using embedded node data from crew",
            role.agent_title,
            found.agent_id,
        )
        agent_data = agent_from_node(found.agent_id, found.agent_node_data)
    return agent_data


async def _tool_configs(
    build: FlowBuild, role: TaskRole, crew: CrewRef, found: _Resolved
) -> dict[str, object]:
    """The task's effective tool_configs: crew, canvas node, then DB task, plus MCP."""
    configs = merge_task_tool_configs(
        crew.crew_data, found.task_node_data, found.task_data
    )
    if role.resync_kind:
        # Crew edits mint new task rows, so the flow may point at a stale task:
        # re-sync its live config (see stale_task_config).
        name = getattr(found.task_data, "name", None)
        configs = await resync_stale_task_configs(
            configs,
            crew_data=crew.crew_data,
            task_repo=build.task_repo,
            task_id=found.task_id,
            flow_task_name=name if isinstance(name, str) else None,
            crew_id=crew.crew_id,
            kind=role.resync_kind,
        )
    logger.info(
        "%s %s %s",
        role.title,
        found.task_id,
        safe_log_tool_configs(configs, "effective "),
    )
    return apply_flow_mcp_assignments(
        configs, found.task_id, crew.crew_id, build.flow_config
    )


async def _configure(
    build: FlowBuild,
    role: TaskRole,
    crew: CrewRef,
    found: _Resolved,
    agent_data: object,
) -> RuntimeTask:
    """The runtime agent (with its tools) and the runtime task it runs."""
    # Looked up at call time, so a patch of either adapter's class applies here.
    from src.services.flow_builder.modules.agent_adapter import AgentConfig
    from src.services.flow_builder.modules.task_adapter import TaskConfig

    configs = await _tool_configs(build, role, crew, found)
    agent = await AgentConfig.configure_agent_and_tools(
        agent_data=agent_data,
        additional_tool_ids=flow_task_tool_ids(
            found.task_id, crew.crew_id, build.flow_config
        ),
        flow_data=build.flow_config,
        repositories=build.repositories,
        group_context=build.group_context,
        crew_tool_configs=configs or None,
    )
    task: RuntimeTask = await TaskConfig.configure_task(
        task_data=found.task_data,
        agent=agent,
        task_output_callback=build.task_callback,
        flow_data=build.flow_config,
        repositories=build.repositories,
        group_context=build.group_context,
    )
    return task
