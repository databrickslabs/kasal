"""Find a flow task's canvas node, and the agent drawn into it, in the crew canvas.

A flow points at tasks by id. The crew that owns them keeps its canvas (``nodes``
and ``edges``) on the crew row, so a task or agent that never reached the
database can still be built from the node it was drawn as.
"""

from dataclasses import dataclass
from types import SimpleNamespace
from typing import Optional

from src.core.logger import LoggerManager

#: One canvas node or edge, as the crew row stores it.
Node = dict[str, object]

logger = LoggerManager.get_instance().flow


def text_id(value: object) -> Optional[str]:
    """An id from flow or canvas JSON as text; ``None`` when absent or empty."""
    if value is None or value == "":
        return None
    return value if isinstance(value, str) else str(value)


def node_uuid(node_id: str) -> str:
    """The id after the node-type prefix: ``taskNode-<uuid>`` gives ``<uuid>``."""
    return node_id.split("-", 1)[1] if "-" in node_id else node_id


def node_data(node: Node) -> Node:
    """A node's ``data`` payload, ``{}`` when it has none."""
    data = node.get("data")
    return data if isinstance(data, dict) else {}


def canvas_items(crew_data: object, attribute: str) -> list[Node]:
    """The crew's canvas ``nodes`` or ``edges`` (dict entries only)."""
    items = getattr(crew_data, attribute, None)
    if not isinstance(items, list):
        return []
    return [item for item in items if isinstance(item, dict)]


def _node_id(node: Node) -> str:
    value = node.get("id", "")
    return value if isinstance(value, str) else ""


def agent_id_of(agent_node: Node) -> Optional[str]:
    """An agent node's id: the node id's uuid, else the id its data carries."""
    agent_id = node_uuid(_node_id(agent_node))
    if agent_id:
        return agent_id
    data = node_data(agent_node)
    return text_id(data.get("id")) or text_id(data.get("agentId"))


def sole_node(nodes: list[Node], node_type: str) -> Optional[Node]:
    """The one node of ``node_type``, or ``None`` when there are none or several."""
    matches = [node for node in nodes if node.get("type") == node_type]
    return matches[0] if len(matches) == 1 else None


def _task_node(nodes: list[Node], task_id: str) -> Optional[Node]:
    for node in nodes:
        if node.get("type") == "taskNode" and node_uuid(_node_id(node)) == task_id:
            return node
    return None


def _agent_node(nodes: list[Node], node_id: object) -> Optional[Node]:
    for node in nodes:
        if node.get("id") == node_id and node.get("type") == "agentNode":
            return node
    return None


@dataclass(frozen=True)
class CanvasTask:
    """What the crew canvas knows about one flow task."""

    #: The task node's data; ``None`` when the canvas has no node for the task.
    task_node_data: Optional[Node] = None
    agent_id: Optional[str] = None
    agent_node_data: Optional[Node] = None
    #: The node was matched as the crew's only task, not by id, so the task is
    #: rebuilt from it rather than from a database row for a different id.
    replaces_row: bool = False


def locate_task(
    crew_data: object, task_id: str, label: str, sole_task_fallback: bool
) -> CanvasTask:
    """The canvas node for ``task_id`` and the agent connected to it.

    With ``sole_task_fallback`` a crew with exactly one task node uses it when no
    node matches the id (the flow's task id and the crew's diverged).
    """
    nodes = canvas_items(crew_data, "nodes")
    task_node = _task_node(nodes, task_id)
    replaces_row = False
    if task_node is None and sole_task_fallback:
        task_node = sole_node(nodes, "taskNode")
        if task_node is not None:
            logger.info(
                "  ID mismatch fallback: using sole task node (flow task_id=%s, crew node=%s)",
                task_id,
                task_node.get("id", ""),
            )
            replaces_row = True
    if task_node is None:
        return CanvasTask()
    agent_id, agent_node_data = _connected_agent(
        nodes, canvas_items(crew_data, "edges"), task_node
    )
    if agent_node_data is not None:
        logger.info(
            "  Resolved agent %s from crew structure for %s %s",
            agent_id,
            label,
            task_id,
        )
    return CanvasTask(node_data(task_node), agent_id, agent_node_data, replaces_row)


def _connected_agent(
    nodes: list[Node], edges: list[Node], task_node: Node
) -> tuple[Optional[str], Optional[Node]]:
    """The agent of the first edge into ``task_node`` that comes from an agent node.

    An agent node with no usable id does not end the search: a later edge may
    still name one.
    """
    found: tuple[Optional[str], Optional[Node]] = (None, None)
    for edge in edges:
        if edge.get("target") != task_node.get("id"):
            continue
        agent_node = _agent_node(nodes, edge.get("source"))
        if agent_node is None:
            continue
        found = (agent_id_of(agent_node), node_data(agent_node))
        if found[0]:
            break
    return found


def _value_or(data: Node, key: str, default: object) -> object:
    """``data[key]``, or ``default`` when it is missing or ``None``."""
    value = data.get(key)
    return default if value is None else value


def agent_from_node(agent_id: str, data: Node) -> SimpleNamespace:
    """The agent-row stand-in for ``agent_id`` from its canvas node ``data``."""
    return SimpleNamespace(
        id=agent_id,
        name=data.get("label", f"Agent {agent_id}"),
        role=data.get("role", ""),
        goal=data.get("goal", ""),
        backstory=data.get("backstory", ""),
        llm=data.get("llm"),
        function_calling_llm=data.get("function_calling_llm"),
        tools=data.get("tools") or [],
        tool_configs=data.get("tool_configs") or {},
        max_iter=data.get("max_iter"),
        max_rpm=data.get("max_rpm"),
        max_execution_time=data.get("max_execution_time"),
        verbose=_value_or(data, "verbose", True),
        allow_delegation=_value_or(data, "allow_delegation", False),
        cache=_value_or(data, "cache", True),
        memory=_value_or(data, "memory", False),
        embedder_config=data.get("embedder_config"),
        system_template=data.get("system_template"),
        prompt_template=data.get("prompt_template"),
        response_template=data.get("response_template"),
        allow_code_execution=_value_or(data, "allow_code_execution", False),
        code_execution_mode=data.get("code_execution_mode"),
        max_retry_limit=_value_or(data, "max_retry_limit", 2),
        use_system_prompt=_value_or(data, "use_system_prompt", True),
        respect_context_window=_value_or(data, "respect_context_window", True),
        knowledge_sources=data.get("knowledge_sources"),
        reasoning_mode=data.get("reasoning_mode"),
        reasoning_config=data.get("reasoning_config"),
    )
