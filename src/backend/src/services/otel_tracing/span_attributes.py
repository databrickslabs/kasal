"""Writers for the ``kasal.*`` attributes of a bridge span.

``OTelEventBridge`` resolves who an event belongs to, opens its span, and calls
these to record the event's fields. Each writer owns one group of fields; the
bridge calls them in a fixed order, and that order is part of the contract —
several groups write the same key (``kasal.extra.query``, ``total_tokens``,
``task_id``) and the later write wins.

The db_exporter captures every ``kasal.extra.*`` key, so a field written here
reaches ``execution_trace.extra_data`` without a schema change.
"""

import json
import logging
from typing import List, Optional

from opentelemetry.trace import Span

from src.services.otel_tracing.event_fields import (
    _TOOL_OPERATIONS,
    SpanFacts,
    _elide_middle,
    _get_full_task_description,
    _safe_str,
)
from src.services.trace.tool_args import observable_tool_args

# The bridge's logger, on purpose: these lines have always been written there,
# and tests read them from it.
logger = logging.getLogger("src.services.otel_tracing.event_bridge")


# ── Core attributes, from the resolved facts ────────────────────────────────


def set_identity_attributes(span: Span, event: object, facts: SpanFacts) -> None:
    """Agent, task and task id, as the bridge resolved them for this event."""
    who = facts.who
    if who.agent_name:
        span.set_attribute("kasal.agent_name", who.agent_name)
    if who.task_name:
        span.set_attribute("kasal.task_name", who.task_name[:500])
    # Record the description in full ONCE, on the task's own span:
    # every other copy is capped for size, and the timeline's task
    # dialog has nothing else to show.
    if facts.event_type == "task_started":
        full_description = _get_full_task_description(event)
        if len(full_description) > len(who.task_name or ""):
            span.set_attribute("kasal.extra.task_description_full", full_description)
    # Stamp the resolved task_id so the frontend groups this span
    # under the running task instead of "Unassigned" (getTaskId reads
    # task_id from the span's metadata before falling back to parent).
    if (facts.event_type.startswith("memory_") or who.guardrail_child) and who.task_id:
        span.set_attribute("kasal.extra.task_id", str(who.task_id))


def set_content_attributes(span: Span, facts: SpanFacts) -> None:
    """What the event is about: guardrail/labelling marks, tool and output."""
    # Mark a re-attributed guardrail LLM call so it's still
    # identifiable as guardrail validation within the task.
    if facts.who.guardrail_child:
        span.set_attribute("kasal.extra.guardrail_validation", True)
    if facts.is_memory_labelling:
        span.set_attribute("kasal.extra.llm_purpose", "memory_labelling")
    if facts.tool_name:
        span.set_attribute("kasal.tool_name", facts.tool_name)
    if facts.output:
        span.set_attribute("kasal.output_content", facts.output)
    if facts.saved_content:
        # Mirror into extra_data so consumers that don't render
        # kasal.output_content (e.g. raw JSON viewers) still see
        # exactly what the agent asked to persist.
        span.set_attribute("kasal.extra.saved_content", facts.saved_content)


# ── Task + agent identification (skipped for run-level events) ──────────────


def set_task_identity(span: Span, event: object) -> None:
    """The task's id and name, from the event or the task it references."""
    # CrewAI events set task_id/task_name via _set_task_params from from_task
    task_id = getattr(event, "task_id", None)
    if task_id:
        span.set_attribute("kasal.extra.task_id", str(task_id))
    task_name = getattr(event, "task_name", None)
    if task_name:
        span.set_attribute("kasal.extra.task_name", _safe_str(task_name, 200))

    # Also check task object directly (some events carry task reference)
    task = getattr(event, "task", None)
    if task:
        _set_task_reference(span, task, task_id, task_name)


def _set_task_reference(
    span: Span, task: object, task_id: object, task_name: object
) -> None:
    if not task_id:
        tid = getattr(task, "id", None)
        if tid:
            span.set_attribute("kasal.extra.task_id", str(tid))
    if not task_name:
        resolved = getattr(task, "description", None) or getattr(task, "name", None)
        if resolved:
            span.set_attribute("kasal.extra.task_name", _safe_str(resolved, 200))
    kasal_task_id = getattr(task, "_kasal_task_id", None)
    if kasal_task_id:
        span.set_attribute("kasal.extra.frontend_task_id", str(kasal_task_id))


def set_agent_identity(span: Span, event: object) -> None:
    """The agent's role and id (BaseEvent fields, else its agent reference)."""
    agent_role = getattr(event, "agent_role", None)
    if agent_role:
        span.set_attribute("kasal.extra.agent_role", str(agent_role))
    agent_id = getattr(event, "agent_id", None)
    if agent_id:
        span.set_attribute("kasal.extra.agent_id", str(agent_id))

    # ``MemoryBaseEvent`` and ``ToolUsageEvent`` carry ``from_agent`` /
    # ``agent`` object references — pull role/id off those when the
    # flat ``agent_role`` field wasn't set by the emitter.
    if not agent_role:
        _set_agent_from_reference(span, event, agent_id)


def _set_agent_from_reference(span: Span, event: object, agent_id: object) -> None:
    for agent_attr in ("agent", "from_agent"):
        agent_obj = getattr(event, agent_attr, None)
        if not agent_obj:
            continue
        role = getattr(agent_obj, "role", None)
        aid = getattr(agent_obj, "id", None)
        if role:
            span.set_attribute("kasal.extra.agent_role", str(role))
        if aid and not agent_id:
            span.set_attribute("kasal.extra.agent_id", str(aid))
            agent_id = aid
        if role:
            break


# ── Memory, compaction and A2UI fields ──────────────────────────────────────


def set_memory_query_attributes(span: Span, event: object) -> None:
    """Memory source and query/save fields."""
    # ── Memory type from source_type (BaseEvent field) ──
    # There is no memory_type to derive any more. This used to map a
    # source_type onto short_term / long_term / entity for the trace UI;
    # that split was removed and every memory event now reports
    # ``unified_memory``, so no branch could fire.
    source_type = getattr(event, "source_type", None)
    if source_type:
        span.set_attribute("kasal.extra.source_type", str(source_type))

    # ── Memory query/save fields ──
    query = getattr(event, "query", None)
    if query:
        span.set_attribute("kasal.extra.query", _safe_str(query, 500))
    distilled = getattr(event, "distilled_query", None)
    if distilled:
        span.set_attribute("kasal.extra.distilled_query", _safe_str(distilled, 500))
    rounds = getattr(event, "exploration_rounds", None)
    if rounds:
        span.set_attribute("kasal.extra.exploration_rounds", int(rounds))
    value = getattr(event, "value", None)
    if value:
        span.set_attribute("kasal.extra.value", _safe_str(value, 4000))


def set_memory_timing_attributes(span: Span, event: object) -> None:
    """Memory timings and the recalled content (or an explicit "no matches")."""
    query_time = getattr(event, "query_time_ms", None)
    if query_time is not None:
        span.set_attribute("kasal.extra.query_time_ms", float(query_time))
    save_time = getattr(event, "save_time_ms", None)
    if save_time is not None:
        span.set_attribute("kasal.extra.save_time_ms", float(save_time))
    retrieval_time = getattr(event, "retrieval_time_ms", None)
    if retrieval_time is not None:
        span.set_attribute("kasal.extra.retrieval_time_ms", float(retrieval_time))
    memory_content = getattr(event, "memory_content", None)
    if memory_content and str(memory_content).strip():
        span.set_attribute(
            "kasal.extra.memory_content", _safe_str(memory_content, 8000)
        )
    elif any(hasattr(event, f) for f in ("retrieval_time_ms", "memory_content")):
        # MemoryRetrievalCompletedEvent always fires, even when recall
        # matched nothing. Surface that explicitly so the trace UI doesn't
        # just render a blank body.
        span.set_attribute(
            "kasal.extra.memory_content",
            "(no memories matched the query)",
        )


def set_compaction_attributes(span: Span, event: object) -> None:
    """Context compaction: how close to the budget, how much dropped, of what.

    The numbers are the point of this event: how close to the budget the
    conversation got, how much was dropped to get under it, and against which
    window — a threshold far below the model's real window is what turns
    compaction into a re-query loop.
    """
    for compaction_field in (
        "tokens_before",
        "tokens_after",
        "window",
        "messages_compacted",
    ):
        compaction_value = getattr(event, compaction_field, None)
        if compaction_value is not None:
            span.set_attribute(f"kasal.extra.{compaction_field}", int(compaction_value))
    strategy = getattr(event, "strategy", None)
    if strategy:
        span.set_attribute("kasal.extra.strategy", str(strategy))


def set_surface_attributes(span: Span, event: object) -> None:
    """A2UI surface fields, then the recall limit and score threshold.

    ``outcome`` is stamped by the HITL block (both events use the name); these
    are what say WHICH surface, how big, and how long it took.
    """
    surface_kind = getattr(event, "surface_kind", None)
    if surface_kind:
        span.set_attribute("kasal.extra.surface_kind", str(surface_kind))
    component_count = getattr(event, "component_count", None)
    if component_count is not None:
        span.set_attribute("kasal.extra.component_count", int(component_count))
    a2ui_duration = getattr(event, "duration_ms", None)
    if a2ui_duration is not None:
        span.set_attribute("kasal.extra.duration_ms", float(a2ui_duration))
    a2ui_query = getattr(event, "query", None)
    if a2ui_query and not getattr(event, "memory_content", None):
        span.set_attribute("kasal.extra.query", _safe_str(a2ui_query, 200))
    purpose = getattr(event, "purpose", None)
    if purpose:
        span.set_attribute("kasal.extra.purpose", _safe_str(purpose, 200))

    limit = getattr(event, "limit", None)
    if limit is not None:
        span.set_attribute("kasal.extra.limit", int(limit))
    score_threshold = getattr(event, "score_threshold", None)
    if score_threshold is not None:
        span.set_attribute("kasal.extra.score_threshold", float(score_threshold))


def set_recall_record_attributes(span: Span, event: object) -> None:
    """Which records a recall returned, or which record a save wrote."""
    # ── Memory results (query completed) ──
    results = getattr(event, "results", None)
    if isinstance(results, (list, tuple)):
        span.set_attribute("kasal.extra.results_count", len(results))
        # The ids of the records recall returned, structured. The
        # rendered content is capped, which can cut the tail results'
        # ids off it — so "what did this run READ" must not be parsed
        # back out of prose. Same key the chat path stamps itself.
        record_ids = [
            str(rid) for rid in (getattr(r, "id", None) for r in results) if rid
        ]
        if record_ids:
            span.set_attribute("kasal.extra.record_ids", record_ids)

    # ── Memory record identity (save completed) ──
    # Storage assigns the id before the event fires and the engine carries
    # it on MemorySaveCompletedEvent. Stamping it here is what lets a
    # run's memory view resolve EXACTLY which records the run wrote — on
    # the crew and flow paths, whose only trace writer is this bridge —
    # instead of guessing by time window. The chat path writes the same
    # key from its save hook (chat/service.py), so all three paths agree.
    record_id = getattr(event, "record_id", None)
    if record_id:
        span.set_attribute("kasal.extra.record_id", str(record_id))


# ── Tool and crew fields ────────────────────────────────────────────────────


def set_tool_attributes(span: Span, event: object) -> None:
    """The tool, its (masked) arguments, class, cache hit and attempts."""
    tool_name = getattr(event, "tool_name", None) or getattr(event, "tool", None)
    if tool_name:
        span.set_attribute("kasal.extra.tool_name", str(tool_name))
    tool_args = observable_tool_args(getattr(event, "tool_args", None))
    if tool_args:
        span.set_attribute("kasal.extra.tool_args", str(tool_args))
    tool_class = getattr(event, "tool_class", None)
    if tool_class:
        cls_name = getattr(tool_class, "__name__", str(tool_class))
        span.set_attribute("kasal.extra.tool_class", cls_name)
    from_cache = getattr(event, "from_cache", None)
    if from_cache is not None:
        span.set_attribute("kasal.extra.from_cache", bool(from_cache))
    run_attempts = getattr(event, "run_attempts", None)
    if run_attempts is not None:
        span.set_attribute("kasal.extra.run_attempts", int(run_attempts))
    delegations = getattr(event, "delegations", None)
    if delegations is not None:
        span.set_attribute("kasal.extra.delegations", int(delegations))


def set_crew_attributes(
    span: Span, event: object, current_crew_name: Optional[str]
) -> None:
    """The crew (the event's own, else the one resolved from its parent)."""
    crew_name = getattr(event, "crew_name", None) or current_crew_name
    if crew_name:
        span.set_attribute("kasal.extra.crew_name", str(crew_name))
    inputs = getattr(event, "inputs", None)
    if inputs:
        span.set_attribute("kasal.extra.inputs", str(inputs))
    total_tokens = getattr(event, "total_tokens", None)
    if total_tokens is not None:
        span.set_attribute("kasal.extra.total_tokens", int(total_tokens))


# ── The model's answer: usage, finish reason, reasoning ─────────────────────


def set_answer_attributes(span: Span, event: object) -> None:
    """Per-call token usage, why the model stopped, and its reasoning."""
    # LLMCallCompletedEvent carries a usage dict (prompt/completion/total
    # tokens). Persisting it on llm_response spans is what makes token
    # spend attributable per call/model/agent/task — without this, only
    # the crew-level aggregate survives to the database.
    usage = getattr(event, "usage", None)
    if isinstance(usage, dict):
        for key in (
            "prompt_tokens",
            "completion_tokens",
            "total_tokens",
            "cached_prompt_tokens",
            "cache_creation_tokens",
        ):
            value = usage.get(key)
            if value is not None:
                try:
                    span.set_attribute(f"kasal.extra.{key}", int(value))
                except (TypeError, ValueError):
                    pass
    _set_finish_reason(span, event, usage)

    # ── The model's reasoning/thinking ──
    # Recorded once per CALL (LLMCallCompletedEvent.reasoning), not per
    # streamed delta — LLMReasoningChunkEvent is on _SKIP_EVENTS because a
    # span per delta is unreadable. Kept as its own attribute rather than
    # folded into the response so the UI can show it collapsed and separate:
    # it is the model's private deliberation, not the answer.
    for key in ("reasoning", "served_model"):  # served_model: a router's pick
        if value := getattr(event, key, None):
            span.set_attribute(f"kasal.extra.{key}", str(value))


def _set_finish_reason(span: Span, event: object, usage: object) -> None:
    """Why the model stopped, and a WARNING when it ran out of room.

    The transport reports `finish_reason` on LLMCallCompletedEvent and
    deliberately judges nothing (see
    `tests/unit/core/llm/transport/test_finish_reason.py`: no repetition
    detector, no truncation exception — neither is what any other framework
    does). Reporting it is THIS layer's job, and until now nobody did it: the
    field reached the event and stopped there, so "length" — the endpoint
    stating the output allowance ran out mid-generation — was visible nowhere.
    Execution 74be1413 stored an answer cut off mid-URL and was marked
    COMPLETED.

    Persisted as a span attribute (the exporter captures every kasal.extra.*
    key) so the trace can show a truncated answer as truncated, and logged at
    WARNING because a fragment silently becoming the answer is the failure mode
    worth a line in the run's own log. Still not raised: a truncated answer is
    sometimes exactly what the caller wanted, and that decision is not this
    layer's to make.
    """
    finish_reason = getattr(event, "finish_reason", None)
    if not finish_reason:
        return
    span.set_attribute("kasal.extra.finish_reason", str(finish_reason))
    if str(finish_reason) == "length":
        completion_tokens = (
            usage.get("completion_tokens") if isinstance(usage, dict) else None
        )
        logger.warning(
            "[llm] answer TRUNCATED — the model hit its output limit "
            "(finish_reason=length, completion_tokens=%s, model=%s). "
            "What was stored is a fragment, not a finished answer. "
            "Raise max_output_tokens for this model, or damp the output "
            "with frequency_penalty if it is repeating.",
            completion_tokens,
            getattr(event, "model", None),
        )


# ── Agent, reasoning, guardrail, flow, MCP and HITL fields ──────────────────


def set_agent_run_attributes(span: Span, event: object) -> None:
    """Agent execution fields, task context and retrieved knowledge."""
    task_prompt = getattr(event, "task_prompt", None)
    if task_prompt:
        span.set_attribute("kasal.extra.task_prompt", str(task_prompt))
    tools = getattr(event, "tools", None)
    if tools and isinstance(tools, (list, tuple)):
        tool_names = [getattr(t, "name", str(t)) for t in tools[:20]]
        span.set_attribute("kasal.extra.tools", _safe_str(tool_names, 500))

    # ── Task context ──
    context = getattr(event, "context", None)
    if context and isinstance(context, str):
        span.set_attribute("kasal.extra.context", str(context))

    # ── Knowledge fields ──
    retrieved_knowledge = getattr(event, "retrieved_knowledge", None)
    if retrieved_knowledge:
        span.set_attribute("kasal.extra.retrieved_knowledge", str(retrieved_knowledge))


def set_reasoning_and_guardrail_attributes(span: Span, event: object) -> None:
    """Reasoning plan/readiness, then guardrail verdict fields."""
    plan = getattr(event, "plan", None)
    if plan:
        span.set_attribute("kasal.extra.plan", str(plan))
    ready = getattr(event, "ready", None)
    if ready is not None:
        span.set_attribute("kasal.extra.ready", bool(ready))
    attempt = getattr(event, "attempt", None)
    if attempt is not None:
        span.set_attribute("kasal.extra.attempt", int(attempt))

    # ── Guardrail fields ──
    guardrail = getattr(event, "guardrail", None)
    if guardrail:
        span.set_attribute("kasal.extra.guardrail", _safe_str(guardrail, 500))
    success = getattr(event, "success", None)
    if success is not None:
        span.set_attribute("kasal.extra.success", bool(success))
    result = getattr(event, "result", None)
    if result is not None:
        span.set_attribute("kasal.extra.result", str(result))
    retry_count = getattr(event, "retry_count", None)
    if retry_count is not None:
        span.set_attribute("kasal.extra.retry_count", int(retry_count))


def set_flow_and_mcp_attributes(span: Span, event: object) -> None:
    """Flow name/method, then MCP server, transport and durations."""
    flow_name = getattr(event, "flow_name", None)
    if flow_name:
        span.set_attribute("kasal.extra.flow_name", str(flow_name))
    method_name = getattr(event, "method_name", None)
    if method_name:
        span.set_attribute("kasal.extra.method_name", str(method_name))

    # ── MCP fields ──
    server_name = getattr(event, "server_name", None)
    if server_name:
        span.set_attribute("kasal.extra.server_name", str(server_name))
    server_url = getattr(event, "server_url", None)
    if server_url:
        span.set_attribute("kasal.extra.server_url", str(server_url))
    transport_type = getattr(event, "transport_type", None)
    if transport_type:
        span.set_attribute("kasal.extra.transport_type", str(transport_type))
    conn_duration = getattr(event, "connection_duration_ms", None)
    if conn_duration is not None:
        span.set_attribute("kasal.extra.connection_duration_ms", float(conn_duration))
    exec_duration = getattr(event, "execution_duration_ms", None)
    if exec_duration is not None:
        span.set_attribute("kasal.extra.execution_duration_ms", float(exec_duration))


def set_hitl_attributes(span: Span, event: object) -> None:
    """Human-in-the-loop message, feedback and outcome."""
    message = getattr(event, "message", None)
    if message and isinstance(message, str):
        span.set_attribute("kasal.extra.message", str(message))
    feedback = getattr(event, "feedback", None)
    if feedback:
        span.set_attribute("kasal.extra.feedback", str(feedback))
    outcome = getattr(event, "outcome", None)
    if outcome:
        span.set_attribute("kasal.extra.outcome", str(outcome))


# ── LLM call fields ─────────────────────────────────────────────────────────


def set_llm_call_attributes(span: Span, event: object) -> None:
    """The model, its prompt (user and system), call type and tool list."""
    model = getattr(event, "model", None)
    if model:
        span.set_attribute("kasal.extra.model", str(model))
    messages = getattr(event, "messages", None)
    if messages:
        # messages can be str or list[dict] — serialize for storage
        if isinstance(messages, list):
            _set_message_attributes(span, messages)
        else:
            span.set_attribute("kasal.extra.prompt", str(messages))
    call_type = getattr(event, "call_type", None)
    if call_type is not None:
        span.set_attribute("kasal.extra.call_type", str(call_type))
    # tools available to the LLM (tool definitions, not tool usage)
    available_functions = getattr(event, "available_functions", None)
    if available_functions and isinstance(available_functions, dict):
        span.set_attribute(
            "kasal.extra.available_tools",
            _safe_str(list(available_functions.keys()), 500),
        )


def _set_message_attributes(span: Span, messages: List[object]) -> None:
    # Extract last user message as prompt summary
    user_msgs = [m for m in messages if isinstance(m, dict) and m.get("role") == "user"]
    if user_msgs:
        last_user = user_msgs[-1].get("content", "")
        span.set_attribute("kasal.extra.prompt", str(last_user))
    # The SYSTEM message, which was dropped entirely. It carries the
    # role, the security preamble and the date-awareness block, so a
    # trace without it cannot answer "what was this agent actually
    # told?" — and `message_count: 2` alongside a single captured
    # message read as though only one had been sent, which is how
    # this looked like a missing-system-prompt bug rather than a
    # missing-system-prompt LOG.
    system_msgs = [
        m for m in messages if isinstance(m, dict) and m.get("role") == "system"
    ]
    if system_msgs:
        span.set_attribute(
            "kasal.extra.system_prompt",
            _elide_middle(system_msgs[0].get("content", ""), 4000),
        )
    span.set_attribute("kasal.extra.message_count", len(messages))


# ── Error and operation ─────────────────────────────────────────────────────


def set_outcome_attributes(span: Span, event: object) -> None:
    """The error of a failed event, and which half of a tool call this is."""
    # ── Error field (all failed events) ──
    error = getattr(event, "error", None)
    if error:
        span.set_attribute("kasal.extra.error", str(error))

    # ── Generic operation type ──
    operation = getattr(event, "operation", None)
    if not operation:
        # Which HALF of a tool call this row is. Both halves map to the
        # event_type "tool_usage", and the timeline labels them "(input)"
        # and "(output)" from this attribute — which nothing had ever set,
        # so every tool call rendered as two identical rows with the same
        # name and no way to tell the call from its result. It also decided
        # where "[cached]" could appear: the badge rides on `from_cache`,
        # which only the finished event carries.
        operation = _TOOL_OPERATIONS.get(getattr(event, "type", None))
    if operation:
        span.set_attribute("kasal.extra.operation", str(operation))


# ── Plan and memory-save payloads ───────────────────────────────────────────


def set_plan_attributes(span: Span, event: object) -> None:
    """The agent's plan for this task, on ``plan_updated`` spans.

    Written explicitly because ``_set_extra_attributes`` carries a FIXED set of
    fields rather than copying the event: without this the plan_updated span
    reached the trace with only the generic agent/task identity and none of the
    plan, which reads to a user as "the plan feature does nothing".
    """
    if getattr(event, "type", None) != "plan_updated":
        return
    span.set_attribute(
        "kasal.extra.plan_rendered",
        _safe_str(getattr(event, "rendered", ""), 4000),
    )
    for field in (
        "total",
        "pending",
        "in_progress",
        "completed",
        "cancelled",
    ):
        span.set_attribute(
            f"kasal.extra.plan_{field}", int(getattr(event, field, 0) or 0)
        )
    try:
        items = json.dumps(getattr(event, "items", []) or [])
    except (TypeError, ValueError) as exc:  # unserialisable or circular items
        logger.debug("Could not record plan items on span: %s", exc)
        return
    span.set_attribute("kasal.extra.plan_items", _safe_str(items, 8000))


def set_memory_metadata(span: Span, event: object) -> None:
    """The metadata a memory save carries (crew / task / scope).

    CrewAI 1.14+ unified Memory emits ``MemorySaveCompletedEvent`` with
    ``value="N memories saved"`` and a ``metadata`` dict carrying crew / task /
    scope info. Surface the metadata so the trace isn't just a count.
    """
    metadata = getattr(event, "metadata", None)
    if isinstance(metadata, dict) and metadata:
        try:
            rendered = json.dumps(metadata, default=str)
        except (TypeError, ValueError):  # non-string keys or a circular value
            rendered = str(metadata)
        span.set_attribute("kasal.extra.memory_metadata", _safe_str(rendered, 2000))
