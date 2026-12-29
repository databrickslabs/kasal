"""Pairing the trace bridge's instant spans into MLflow duration spans.

The event bridge emits one instant span (start == end) per engine event, and
events come in start/end pairs (``crew_started``/``crew_completed``,
``task_started``/``task_completed``). This module holds the pairing model: which
events pair, how a start finds its end, what each span is named and typed, and
:func:`pair_events`, which turns a run's spans into duration spans plus the
instants that had no partner. Pure data and lookups: no MLflow calls, and
nothing imports mlflow at load time.
"""

from collections import defaultdict
from dataclasses import dataclass, field
from typing import Dict, List, Mapping, Optional, Tuple

from opentelemetry.sdk.trace import ReadableSpan

from src.services.otel_tracing.mlflow_trace_tree import _SpanSpec, _TraceItem

# Pairing map: start_event_type -> end_event_type
_EVENT_PAIRS: Dict[str, str] = {
    "crew_started": "crew_completed",
    "agent_execution": "llm_response",
    "task_started": "task_completed",
    "tool_usage": "tool_usage",  # start and end both map to "tool_usage"
    "llm_call": "llm_response",
    "memory_write_started": "memory_write",
    "memory_retrieval_started": "memory_retrieval",
    "knowledge_retrieval_started": "knowledge_operation",
    "reasoning_started": "agent_reasoning",
    "guardrail_started": "llm_guardrail",
    "flow_started": "flow_completed",
    "mcp_connection_started": "mcp_connection_completed",
    "mcp_tool_started": "mcp_tool_completed",
}

# Reverse: end_event_type -> set of possible start_event_types
# (handles cases where multiple starts map to the same end, e.g. llm_response)
_END_TO_STARTS: Dict[str, List[str]] = defaultdict(list)
for _start, _end in _EVENT_PAIRS.items():
    _END_TO_STARTS[_end].append(_start)


# kasal event_type -> MLflow SpanType string (values of mlflow.entities.SpanType).
# Plain strings so this module never imports mlflow at load time (the ~1.1s import
# is paid lazily inside _build_mlflow_trace). Setting the span type is what makes the
# MLflow UI render each span correctly — in particular CHAT_MODEL/LLM spans render as
# a chat conversation when their inputs/outputs are messages-shaped.
_SPAN_TYPE_BY_EVENT: Dict[str, str] = {
    "crew_started": "CHAIN",
    "flow_started": "CHAIN",
    "flow_created": "CHAIN",
    "agent_execution": "AGENT",
    "task_started": "CHAIN",
    "llm_call": "CHAT_MODEL",
    "llm_response": "CHAT_MODEL",
    "tool_usage": "TOOL",
    "mcp_tool_started": "TOOL",
    "mcp_connection_started": "TOOL",
    "memory_write_started": "MEMORY",
    "memory_retrieval_started": "RETRIEVER",
    "knowledge_retrieval_started": "RETRIEVER",
    "reasoning_started": "AGENT",
    "guardrail_started": "CHAIN",
}


def _span_type_for(event_type: str) -> str:
    """Map a kasal event type to an MLflow SpanType string (default UNKNOWN)."""
    return _SPAN_TYPE_BY_EVENT.get(event_type, "UNKNOWN")


def _as_chat_outputs(content: object) -> Optional[Dict[str, object]]:
    """Wrap an LLM/chat span's text output in the OpenAI-style chat shape so the
    MLflow trace UI renders it as an assistant chat message."""
    if not content:
        return None
    return {"choices": [{"message": {"role": "assistant", "content": str(content)}}]}


@dataclass
class _PairedSpan:
    """A duration span constructed from a start/end event pair."""

    name: str
    start_time: int
    end_time: int
    event_type: str = ""
    agent_name: str = ""
    task_name: str = ""
    inputs: Dict[str, object] = field(default_factory=dict)
    outputs: Dict[str, object] = field(default_factory=dict)
    attributes: Dict[str, object] = field(default_factory=dict)
    status: str = "OK"


@dataclass
class _InstantSpan:
    """An unpaired event that becomes a point-in-time span."""

    name: str
    timestamp: int
    event_type: str = ""
    agent_name: str = ""
    task_name: str = ""
    outputs: Dict[str, object] = field(default_factory=dict)
    attributes: Dict[str, object] = field(default_factory=dict)
    status: str = "OK"


# Event types that belong to each hierarchy level
_CREW_EVENTS = {
    "crew_started",
    "crew_completed",
    "flow_started",
    "flow_completed",
    "flow_created",
}
_AGENT_EVENTS = {
    "agent_execution",
    "llm_response",
}  # agent_execution start, llm_response is its end
_TASK_EVENTS = {"task_started", "task_completed", "task_failed"}


def _build_span_name(event_type: str, attrs: Mapping[str, object]) -> str:
    """Build a descriptive span name from event type and attributes."""
    agent = attrs.get("kasal.agent_name") or attrs.get("kasal.extra.agent_role", "")
    task = attrs.get("kasal.task_name") or attrs.get("kasal.extra.task_name", "")
    tool = attrs.get("kasal.tool_name") or attrs.get("kasal.extra.tool_name", "")

    if agent and "agent" in event_type:
        return f"agent:{agent}"
    if task and "task" in event_type:
        return f"task:{str(task)[:80]}"
    if tool and "tool" in event_type:
        return f"tool:{tool}"
    return event_type


def _build_pairing_key(event_type: str, attrs: Mapping[str, object]) -> str:
    """Build a key to match start/end events.

    Uses event_type + agent/task/tool name so that concurrent agents
    or tasks don't collide.
    """
    agent = attrs.get("kasal.agent_name") or attrs.get("kasal.extra.agent_role", "")
    task = attrs.get("kasal.task_name") or attrs.get("kasal.extra.task_name", "")
    tool = attrs.get("kasal.tool_name") or attrs.get("kasal.extra.tool_name", "")

    # Use the most specific identifier available
    suffix = task or agent or tool or ""
    return f"{event_type}:{suffix}"


def _extract_agent_name(attrs: Mapping[str, object]) -> str:
    """Extract agent name from span attributes."""
    return str(
        attrs.get("kasal.agent_name") or attrs.get("kasal.extra.agent_role") or ""
    )


def _extract_task_name(attrs: Mapping[str, object]) -> str:
    """Extract task name from span attributes."""
    return str(attrs.get("kasal.task_name") or attrs.get("kasal.extra.task_name") or "")


def _extract_span_outputs(span: ReadableSpan) -> Dict[str, object]:
    """Extract output data from a span for MLflow outputs field."""
    attrs = dict(span.attributes) if span.attributes else {}
    outputs: Dict[str, object] = {}

    content = attrs.get("kasal.output_content")
    if content:
        outputs["content"] = str(content)[:4000]

    # Extra data
    for key, val in attrs.items():
        if key.startswith("kasal.extra.") and val is not None:
            outputs[key[len("kasal.extra.") :]] = val

    return outputs


def _extract_span_attrs(span: ReadableSpan) -> Dict[str, object]:
    """Extract all kasal.* attributes from a span."""
    attrs = dict(span.attributes) if span.attributes else {}
    return {
        key: val
        for key, val in attrs.items()
        if key.startswith("kasal.") and val is not None
    }


def _trace_items(
    paired: List[_PairedSpan], instants: List[_InstantSpan]
) -> List[_TraceItem]:
    """Paired then instant spans, sorted by start time (stable, so ties keep order)."""
    items = [
        _TraceItem(
            p.event_type,
            p.agent_name,
            p.task_name,
            _SpanSpec(
                p.name, p.start_time, p.end_time, p.outputs, p.attributes, p.status
            ),
        )
        for p in paired
    ]
    items += [
        _TraceItem(
            i.event_type,
            i.agent_name,
            i.task_name,
            _SpanSpec(
                i.name, i.timestamp, i.timestamp, i.outputs, i.attributes, i.status
            ),
        )
        for i in instants
    ]
    # Sort by start_time to process in chronological order
    items.sort(key=lambda x: x.span.start_time)
    return items


@dataclass
class _PendingStart:
    """A start event waiting for its end, keyed by its pairing key."""

    start_time: int
    name: str
    event_type: str
    agent_name: str
    task_name: str
    attributes: Dict[str, object]
    outputs: Dict[str, object]

    def as_instant(self) -> _InstantSpan:
        """The span this start becomes when no end event ever arrives."""
        return _InstantSpan(
            name=self.name,
            timestamp=self.start_time,
            event_type=self.event_type,
            agent_name=self.agent_name,
            task_name=self.task_name,
            outputs=self.outputs,
            attributes=self.attributes,
        )


def _pop_matching_start(
    pending: Dict[str, _PendingStart], event_type: str, attrs: Mapping[str, object]
) -> Optional[_PendingStart]:
    """Remove and return the pending start this end event closes, if any."""
    for possible_start in _END_TO_STARTS.get(event_type, []):
        pairing_key = f"{possible_start}:{_build_pairing_key(possible_start, attrs)}"
        if pairing_key in pending:
            return pending.pop(pairing_key)
    return None


def _span_status(span: ReadableSpan) -> str:
    """``ERROR`` when the span ended in error, else ``OK``."""
    return (
        "ERROR" if (span.status and span.status.status_code.name == "ERROR") else "OK"
    )


def pair_events(
    spans: List[ReadableSpan],
) -> Tuple[List[_PairedSpan], List[_InstantSpan]]:
    """Match *_started/*_completed events into duration pairs.

    Returns:
        Tuple of (paired_spans, instant_spans).
    """
    pending: Dict[str, _PendingStart] = {}
    paired: List[_PairedSpan] = []
    instants: List[_InstantSpan] = []

    for span in spans:
        attrs = dict(span.attributes) if span.attributes else {}
        event_type = str(attrs.get("kasal.event_type", ""))
        span_name = _build_span_name(event_type, attrs)
        agent_name = _extract_agent_name(attrs)
        task_name = _extract_task_name(attrs)
        outputs = _extract_span_outputs(span)
        span_attrs = _extract_span_attrs(span)
        status = _span_status(span)

        # Try to PAIR first (check if a pending start matches this end).
        # This must come before the start-buffer check because some event
        # types (e.g. tool_usage) appear in both _EVENT_PAIRS and
        # _END_TO_STARTS — the second occurrence should pair, not buffer.
        start = _pop_matching_start(pending, event_type, attrs)
        if start is not None:
            paired.append(
                _PairedSpan(
                    name=start.name or span_name,
                    start_time=start.start_time,
                    end_time=span.end_time or span.start_time or 0,
                    event_type=start.event_type,
                    agent_name=agent_name or start.agent_name,
                    task_name=task_name or start.task_name,
                    inputs={},
                    outputs={**start.outputs, **outputs},
                    attributes={**start.attributes, **span_attrs},
                    status=status,
                )
            )
        elif event_type in _EVENT_PAIRS:
            # No pending match — buffer as a new start event
            pairing_key = f"{event_type}:{_build_pairing_key(event_type, attrs)}"
            pending[pairing_key] = _PendingStart(
                span.start_time or 0,
                span_name,
                event_type,
                agent_name,
                task_name,
                span_attrs,
                outputs,
            )
        else:
            # Standalone event — instant span
            instants.append(
                _InstantSpan(
                    name=span_name,
                    timestamp=span.start_time or 0,
                    event_type=event_type,
                    agent_name=agent_name,
                    task_name=task_name,
                    outputs=outputs,
                    attributes=span_attrs,
                    status=status,
                )
            )

    # Any unmatched start events become instants
    instants.extend(start.as_instant() for start in pending.values())
    return paired, instants
