"""The span tree the MLflow exporter builds for one trace.

``KasalMLflowSpanExporter._build_mlflow_trace`` turns a run's paired and
instant spans into MLflow spans in three passes (agents, then tasks, then
leaves). These are the pass-independent pieces: what one MLflow span needs
(``_SpanSpec``), a span normalized for ordering (``_TraceItem``), the spans
created so far (``_TraceTree``), and where a leaf span attaches. Pure data and
lookups — no MLflow calls and nothing at import time.
"""

from dataclasses import dataclass, field
from typing import Dict, Optional, Tuple


@dataclass
class _SpanSpec:
    """One MLflow span to create under a parent: its name, times and payload."""

    name: str
    start_time: int
    end_time: int
    outputs: Dict[str, object]
    attributes: Dict[str, object]
    status: str = "OK"
    span_type: str = "UNKNOWN"
    inputs: Optional[Dict[str, object]] = None


@dataclass
class _TraceItem:
    """A paired or instant span, normalized so the passes can order and place it."""

    event_type: str
    agent_name: str
    task_name: str
    span: _SpanSpec


@dataclass
class _TraceTree:
    """The MLflow spans created so far for one trace, by what they stand for."""

    trace_id: str
    root_span_id: str
    # agent_name → mlflow_span_id
    agent_spans: Dict[str, str] = field(default_factory=dict)
    # (agent_name, task_name) → mlflow_span_id
    task_spans: Dict[Tuple[str, str], str] = field(default_factory=dict)
    # task_key → (start_time, end_time), for leaf→task resolution
    task_time_ranges: Dict[Tuple[str, str], Tuple[int, int]] = field(
        default_factory=dict
    )


def _task_span_at(tree: _TraceTree, agent: str, ts: int) -> Optional[str]:
    """The task span active for ``agent`` at ``ts``.

    Strategy: first try strict containment, then fall back to the most
    recently started task for this agent (handles post-task events like
    memory writes and final LLM calls that occur after task_completed).
    """
    best_fallback_id = None
    best_fallback_start = -1
    for (tk_agent, tk_task), (t_start, t_end) in tree.task_time_ranges.items():
        if tk_agent != agent:
            continue
        if t_start <= ts <= t_end:
            return tree.task_spans.get((tk_agent, tk_task)) or best_fallback_id
        # Track most recently started task as fallback
        if t_start <= ts and t_start > best_fallback_start:
            best_fallback_start = t_start
            best_fallback_id = tree.task_spans.get((tk_agent, tk_task))
    return best_fallback_id


def _leaf_parent_id(tree: _TraceTree, item: _TraceItem) -> str:
    """Parent of a leaf span: task (by name) > task (by time) > agent > root."""
    agent = item.agent_name
    task_key = (agent, item.task_name)
    if item.task_name and task_key in tree.task_spans:
        return tree.task_spans[task_key]
    if not agent:
        return tree.root_span_id
    # No task_name on this event — find the task that was active for this
    # agent at this timestamp (a post-task event attaches to the most recent).
    task_span_id = _task_span_at(tree, agent, item.span.start_time)
    if task_span_id:
        return task_span_id
    if agent in tree.agent_spans:
        return tree.agent_spans[agent]
    return tree.root_span_id
