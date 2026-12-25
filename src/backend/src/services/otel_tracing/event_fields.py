"""Readers for the fields a run event carries, and the facts a span is written from.

Events come from several emitters (crew, flow, chat, memory, tools) and do not
share one shape, so each reader tries the places a value can live and falls
back cleanly. ``OTelEventBridge`` reads an event through these, then writes the
span from a :class:`SpanFacts`.
"""

from dataclasses import dataclass
from typing import Dict, Optional

# The two halves of a tool call, by event type. The frontend reads this to
# label a row "(input)" / "(output)"; see the operation block in
# span_attributes.set_outcome_attributes for what its absence looked like.
_TOOL_OPERATIONS: Dict[Optional[str], str] = {
    "tool_usage_started": "tool_started",
    "tool_usage_finished": "tool_finished",
}


#: Ceiling for the one untruncated task description recorded per task span.
#: Generous enough for real task prompts, bounded so a runaway description
#: cannot bloat the trace row.
_FULL_TASK_DESCRIPTION_MAX = 20000


def _safe_str(val: object, max_len: int = 500) -> str:
    """Safely convert a value to a truncated string."""
    if val is None:
        return ""
    s = str(val)
    return s[:max_len] if len(s) > max_len else s


def _elide_middle(val: object, max_len: int) -> str:
    """Truncate from the MIDDLE, keeping both ends.

    Head truncation is the wrong shape for a system prompt: everything appended
    to one lands at the END — the date-awareness block, and any later addition —
    so ``s[:max_len]`` would drop exactly the part someone opens the trace to
    check. The first question asked of this field was "is the date in there?",
    which a head-truncated copy cannot answer.
    """
    if val is None:
        return ""
    s = str(val)
    if len(s) <= max_len:
        return s
    keep = (max_len - 5) // 2
    return f"{s[:keep]}\n…\n{s[-keep:]}"


def _get_agent_name(event: object) -> str:
    """Extract agent name from an event object.

    Checks BaseEvent.agent_role, then event.agent.role, then
    event.from_agent.role (MemoryBaseEvent / ToolUsageEvent), then
    event.task.agent.role as final fallback.
    """
    agent_role = getattr(event, "agent_role", None)
    if agent_role:
        return str(agent_role)

    for attr in ("agent", "from_agent"):
        obj = getattr(event, attr, None)
        if obj and hasattr(obj, "role") and obj.role:
            return str(obj.role)

    task = getattr(event, "task", None)
    if task:
        task_agent = getattr(task, "agent", None)
        if task_agent and hasattr(task_agent, "role") and task_agent.role:
            return str(task_agent.role)

    return ""


def _get_task_name(event: object) -> str:
    """Extract task description from an event object.

    Checks BaseEvent.task_name first, then event.task.description/name.
    """
    # BaseEvent sets task_name directly via _set_task_params
    task_name = getattr(event, "task_name", None)
    if task_name:
        return _safe_str(task_name)

    task = getattr(event, "task", None)
    if task:
        desc = getattr(task, "description", None)
        if desc:
            return _safe_str(desc)
        name = getattr(task, "name", None)
        if name:
            return _safe_str(name)
    return ""


def _get_full_task_description(event: object) -> str:
    """The task's description with no display cap applied.

    ``_get_task_name`` truncates to 500 chars and it is stamped on EVERY event
    of the task, so the cap keeps the trace table small. That copy is also the
    only text the timeline has, which left long descriptions unreadable in the
    UI. This returns the whole thing so it can be recorded ONCE, on the task's
    own span — one row per task rather than one per event.
    """
    task = getattr(event, "task", None)
    desc = getattr(task, "description", None) if task else None
    if not desc:
        desc = getattr(event, "task_name", None)
    return _safe_str(desc, _FULL_TASK_DESCRIPTION_MAX)


def _get_tool_name(event: object) -> str:
    """Extract tool name from an event object."""
    tool_name = getattr(event, "tool_name", None) or getattr(event, "tool", None)
    if tool_name:
        return _safe_str(tool_name, 200)
    return ""


#: Where a structured output object keeps the text a human is meant to read.
#: A TaskOutput/CrewOutput is a pydantic model, so ``str()`` on it yields its
#: REPR — ``description='...' name='...' raw='...' agent='...'`` — and that repr
#: was what landed in the trace, in the chat's task summary, and in anything else
#: that treats a trace as text. The answer was inside it the whole time, quoted
#: and escaped, one field along.
_OUTPUT_TEXT_ATTRS = ("raw", "output", "result")


def _output_text(val: object) -> str:
    """The readable text of an output value.

    Unwraps a structured output to its ``raw`` before falling back to ``str()``,
    so a trace carries the answer rather than a description of the object that
    held it.
    """
    if isinstance(val, str):
        return val
    for attr in _OUTPUT_TEXT_ATTRS:
        inner = getattr(val, attr, None)
        if isinstance(inner, str) and inner:
            return inner
    return str(val)


def _get_output(event: object) -> str:
    """Extract output/result content from an event object."""
    for attr in (
        "output",
        "result",
        "results",
        "response",
        "content",
        "message",
        "reason",
        "value",
        "memory_content",
    ):
        val = getattr(event, attr, None)
        if val is not None:
            return _output_text(val)
    return ""


@dataclass
class Attribution:
    """Who an event is filed under: its agent, task and task id.

    Starts as what the event itself carries; the bridge then fills gaps from the
    running task (memory events), re-files a guardrail's own LLM calls under the
    task it validates, and clears it for run-level events.
    """

    agent_name: Optional[str]
    task_name: Optional[str]
    task_id: object
    guardrail_child: bool = False

    def clear(self) -> None:
        """Drop the inherited identity (run-level crew/flow events)."""
        self.agent_name = ""
        self.task_name = ""
        self.task_id = None


@dataclass
class SpanFacts:
    """Everything one span is written from, once attribution is settled."""

    span_name: str
    event_type: str
    who: Attribution
    tool_name: str
    output: str
    saved_content: Optional[str] = None
    is_memory_labelling: bool = False
    is_run_level: bool = False
