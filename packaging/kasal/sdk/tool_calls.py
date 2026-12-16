"""Whether a run whose crews have tools called any of them.

``tool_errors`` reads the tools' answers, so a run in which no tool was called
leaves it nothing to read and the run counted as a success. That is how a
standalone ``crew_ucmv_quality_validator`` run ended ``COMPLETED`` with the
agent's request for inputs as its answer: the tool was configured, the agent
never called it.

Two verdicts, read from the run's trace (a tool call is a ``tool*`` event):

- **warning**: the crews list tools and the trace holds no call of any. A crew
  may legitimately answer without its tools, so this only says so.
- **failure**: the run is one crew with one task, that task (or its agent)
  lists a tool, and that tool is set to answer for the task
  (``result_as_answer``). Such a task exists to call its tool; without the call
  its answer is the agent's own text, not the tool's.

No verdict without evidence: a run is judged only when its trace shows the
agents at work (an ``agent_execution`` or ``llm_*`` event). A trace that could
not be read, or holds only the crew's start and end, says nothing about tools.
"""

from __future__ import annotations

from typing import Any, Mapping, Sequence

from kasal.sdk.definitions import (AGENT_NODE, TASK_NODE, Definition,
                                   required_tool_ids)

__all__ = ["NO_TOOL_CALLED", "no_tool_call"]

#: The start of both verdicts, so a reader can search for it.
NO_TOOL_CALLED = "no tool was called"

_TRUE = ("true", "1", "yes", "on")


def _event_types(traces: Sequence[Mapping[str, Any]]) -> set[str]:
    return {str(trace.get("event_type") or "") for trace in traces}


def _agents_ran(events: set[str]) -> bool:
    return any(kind == "agent_execution" or kind.startswith("llm_") for kind in events)


def _called_a_tool(events: set[str]) -> bool:
    return any(kind.startswith("tool") for kind in events)


def _nodes(defn: Definition, node_type: str) -> list[Mapping[str, Any]]:
    return [
        node
        for node in defn.raw.get("nodes") or []
        if isinstance(node, Mapping) and node.get("type") == node_type
    ]


def _data(node: Mapping[str, Any]) -> Mapping[str, Any]:
    data = node.get("data")
    return data if isinstance(data, Mapping) else {}


def _truthy(value: Any) -> bool:
    if isinstance(value, str):
        return value.strip().lower() in _TRUE
    return value is True


def _answers_with_its_tool(defn: Definition) -> bool:
    """One task, with a tool, whose tool is set to be the task's answer."""
    tasks = _nodes(defn, TASK_NODE)
    if len(tasks) != 1:
        return False
    nodes = [tasks[0], *_nodes(defn, AGENT_NODE)]
    if not any(_data(node).get("tools") for node in nodes):
        return False
    if _truthy(_data(tasks[0]).get("result_as_answer")):
        return True
    for node in nodes:
        configs = _data(node).get("tool_configs")
        if isinstance(configs, Mapping) and any(
            isinstance(config, Mapping) and _truthy(config.get("result_as_answer"))
            for config in configs.values()
        ):
            return True
    return False


def no_tool_call(
    definition: Definition,
    crews: Sequence[Definition],
    traces: Sequence[Mapping[str, Any]],
) -> tuple[list[str], str | None]:
    """``(warnings, failure)`` for a run that called no tool; empty when it did.

    Args:
        definition: The run's crew or flow.
        crews: Its crews, with the run's tool settings merged in.
        traces: The run's trace rows.
    """
    events = _event_types(traces)
    if not _agents_ran(events) or _called_a_tool(events):
        return [], None
    tools = [tool for crew in crews for tool in required_tool_ids(crew)]
    if not tools:
        return [], None
    if definition.kind == "crew" and len(crews) == 1:
        if _answers_with_its_tool(crews[0]):
            return [], (
                f"{NO_TOOL_CALLED}: the crew's only task answers with its tool's "
                "result (result_as_answer), but the agent called no tool, so the "
                "answer is the agent's own text — read it in result.json"
            )
    return [
        f"{NO_TOOL_CALLED}: the crew(s) list tools, but no agent called one — the "
        "answer is the agents' own text"
    ], None
