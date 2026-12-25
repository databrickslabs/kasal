"""OTel Event Bridge — subscribes to the engine event bus and emits OTel spans.

Bridges the run event bus (``src.core.events``) to the OTel pipeline so each
event becomes a span that flows through SimpleSpanProcessor ->
KasalDBSpanExporter -> DB. That is where the trace timeline's 35+ event types
come from.

Spans are named ``kasal.<subject>.<verb>``. They were once named ``CrewAI.*``,
from the vendored library the engine grew out of; the names were renamed with
the rows that carried them (see the migration that rewrites
``execution_trace.span_name``), so nothing in this codebase speaks CrewAI now.
"""

import logging
import threading
from collections import OrderedDict, deque
from typing import Any, Callable, List, Mapping, Optional, Tuple

from opentelemetry.context import Context
from opentelemetry.trace import (
    NonRecordingSpan,
    Span,
    StatusCode,
    Tracer,
    set_span_in_context,
)

from src.services.otel_tracing.auto_decision import LLM_EVENT_TYPES, AutoDecision
from src.services.otel_tracing.crew_attribution import CrewAttribution
from src.services.otel_tracing.event_fields import (
    _FULL_TASK_DESCRIPTION_MAX as _FULL_TASK_DESCRIPTION_MAX,
)
from src.services.otel_tracing.event_fields import _TOOL_OPERATIONS as _TOOL_OPERATIONS
from src.services.otel_tracing.event_fields import (
    Attribution,
    SpanFacts,
)
from src.services.otel_tracing.event_fields import _elide_middle as _elide_middle
from src.services.otel_tracing.event_fields import (
    _get_agent_name,
)
from src.services.otel_tracing.event_fields import (
    _get_full_task_description as _get_full_task_description,
)
from src.services.otel_tracing.event_fields import (
    _get_output,
    _get_task_name,
    _get_tool_name,
    _safe_str,
)
from src.services.otel_tracing.event_subscriptions import _EVENT_CLASSES
from src.services.otel_tracing.span_attributes import (
    set_agent_identity,
    set_agent_run_attributes,
    set_answer_attributes,
    set_compaction_attributes,
    set_content_attributes,
    set_crew_attributes,
    set_flow_and_mcp_attributes,
    set_hitl_attributes,
    set_identity_attributes,
    set_llm_call_attributes,
    set_memory_query_attributes,
    set_memory_timing_attributes,
    set_outcome_attributes,
    set_reasoning_and_guardrail_attributes,
    set_recall_record_attributes,
    set_surface_attributes,
    set_task_identity,
    set_tool_attributes,
)
from src.services.trace.tool_args import observable_tool_args

logger = logging.getLogger(__name__)

# Max event_id -> SpanContext entries retained for DAG parenting (see
# KasalEventBridge._event_span_ctx). Generous enough that a parent is still
# resolvable long after it opened, small enough to bound memory on a long run.
_MAX_TRACKED_SPAN_CTX = 4096

# RUN-level lifecycle events: they describe the run/crew as a whole, never a
# single agent or task. They must carry NO agent/task attribution.
#
# The bridge publishes agent/task provenance into the engine's ambient event
# context (so background memory saves get attributed), and the bus stamps that
# context onto every later event — including these. That made
# ``crew_completed`` arrive carrying the last agent's role and task_id, so the
# DB exporter recorded event_source=<agent role> and the timeline rendered
# "Crew Completed" as a row INSIDE that agent's task instead of as the crew's
# own boundary. Clearing the inherited values keeps these events run-level.
_RUN_LEVEL_EVENTS = frozenset(
    {"crew_started", "crew_completed", "flow_started", "flow_completed"}
)


# Event type -> (span_name, event_type_string)
# span_name maps to SPAN_NAME_MAP in db_exporter.py
#: The span for what recall SELECTED (see _EVENT_SPAN_MAP's query_completed).
_SELECTED_RECALL_SPAN = ("kasal.memory.recall_selected", "memory_retrieval")

_EVENT_SPAN_MAP = {
    "DecisionEvaluatedEvent": ("kasal.decision.evaluate", "decision_evaluated"),
    # Crew lifecycle
    "CrewKickoffStartedEvent": ("kasal.crew.kickoff", "crew_started"),
    "CrewKickoffCompletedEvent": ("kasal.crew.complete", "crew_completed"),
    # A crew restored from a checkpoint rather than executed. Its own
    # event_type so the timeline can show it as restored instead of passing it
    # off as a run that happened.
    # A flow's state being WRITTEN. The restore side was already on the trace;
    # without this the write it depends on was invisible.
    "FlowCheckpointSavedEvent": (
        "kasal.flow.checkpoint_saved",
        "flow_checkpoint_saved",
    ),
    # The agent's INNER plan for the task it is executing — how this task gets
    # done, as opposed to the task graph, which is fixed before the run. On the
    # trace so progress is legible while a long task is still running.
    "PlanUpdatedEvent": ("kasal.task.plan_updated", "plan_updated"),
    # One completed UNIT written to the run's checkpoint — a task for a crew, a
    # crew for a flow. Emitted from the shared recorder, so a crew run finally
    # shows its checkpoint writes; previously only the flow path showed any.
    "CheckpointUnitSavedEvent": (
        "kasal.checkpoint.unit_saved",
        "checkpoint_unit_saved",
    ),
    "CrewCheckpointRestoredEvent": (
        "kasal.crew.checkpoint_restored",
        "crew_checkpoint_restored",
    ),
    # Task lifecycle
    "TaskStartedEvent": ("kasal.task.execute", "task_started"),
    "TaskCompletedEvent": ("kasal.task.complete", "task_completed"),
    # A task restored from a checkpoint rather than executed.
    "TaskCheckpointRestoredEvent": (
        "kasal.task.checkpoint_restored",
        "task_checkpoint_restored",
    ),
    "TaskFailedEvent": ("kasal.task.fail", "task_failed"),
    # Agent execution
    "AgentExecutionStartedEvent": ("kasal.agent.execute", "agent_execution"),
    "AgentExecutionCompletedEvent": ("kasal.agent.complete", "llm_response"),
    # Tool usage
    "ToolUsageStartedEvent": ("kasal.tool.execute", "tool_usage"),
    "ToolUsageFinishedEvent": ("kasal.tool.complete", "tool_usage"),
    "ToolUsageErrorEvent": ("kasal.tool.error", "tool_error"),
    # Memory events — map to frontend-expected event_type names
    "MemorySaveStartedEvent": ("kasal.memory.save_started", "memory_write_started"),
    "MemorySaveCompletedEvent": ("kasal.memory.save_completed", "memory_write"),
    "MemorySaveFailedEvent": ("kasal.memory.save_failed", "memory_write_failed"),
    "MemoryQueryStartedEvent": (
        "kasal.memory.query_started",
        "memory_retrieval_started",
    ),
    # The search pool. A stage="selected" event of the same class — what the
    # run's selection kept for the prompt — is routed to memory_retrieval by
    # _register_handler; that is the row "what this run recalled" is read from.
    "MemoryQueryCompletedEvent": ("kasal.memory.query_completed", "memory_search"),
    "MemoryQueryFailedEvent": ("kasal.memory.query_failed", "memory_retrieval_failed"),
    "MemoryRetrievalCompletedEvent": (
        "kasal.memory.retrieval_completed",
        "memory_retrieval_completed",
    ),
    "MemoryRetrievalFailedEvent": (
        "kasal.memory.retrieval_failed",
        "memory_retrieval_failed",
    ),
    # Knowledge events — map completed to frontend's knowledge_operation
    "KnowledgeRetrievalStartedEvent": (
        "kasal.knowledge.retrieval_started",
        "knowledge_retrieval_started",
    ),
    "KnowledgeRetrievalCompletedEvent": (
        "kasal.knowledge.retrieval_completed",
        "knowledge_operation",
    ),
    # Reasoning events — map to frontend's agent_reasoning/agent_reasoning_error
    "AgentReasoningStartedEvent": ("kasal.reasoning.started", "reasoning_started"),
    "AgentReasoningCompletedEvent": ("kasal.reasoning.completed", "agent_reasoning"),
    "AgentReasoningFailedEvent": ("kasal.reasoning.failed", "agent_reasoning_error"),
    # Guardrail events — map completed/failed to frontend's llm_guardrail
    "LLMGuardrailStartedEvent": ("kasal.guardrail.started", "guardrail_started"),
    "LLMGuardrailCompletedEvent": ("kasal.guardrail.completed", "llm_guardrail"),
    "LLMGuardrailFailedEvent": ("kasal.guardrail.failed", "llm_guardrail"),
    # Flow events — map finished to frontend's flow_completed
    "FlowStartedEvent": ("kasal.flow.started", "flow_started"),
    "FlowFinishedEvent": ("kasal.flow.finished", "flow_completed"),
    "FlowCreatedEvent": ("kasal.flow.created", "flow_created"),
    # MCP events
    "MCPConnectionStartedEvent": (
        "kasal.mcp.connection_started",
        "mcp_connection_started",
    ),
    "MCPConnectionCompletedEvent": (
        "kasal.mcp.connection_completed",
        "mcp_connection_completed",
    ),
    "MCPToolExecutionStartedEvent": ("kasal.mcp.tool_started", "mcp_tool_started"),
    "MCPToolExecutionCompletedEvent": (
        "kasal.mcp.tool_completed",
        "mcp_tool_completed",
    ),
    # HITL events
    "HumanFeedbackRequestedEvent": (
        "kasal.hitl.feedback_requested",
        "hitl_feedback_requested",
    ),
    "HumanFeedbackReceivedEvent": (
        "kasal.hitl.feedback_received",
        "hitl_feedback_received",
    ),
    # LLM call events
    "LLMCallStartedEvent": ("kasal.llm.call_started", "llm_call"),
    "LLMCallCompletedEvent": ("kasal.llm.call_completed", "llm_response"),
    "LLMCallFailedEvent": ("kasal.llm.call_failed", "llm_call_failed"),
    # Context compaction — lossy, so it must be visible: a silently amputated
    # conversation makes an agent re-query what it already knew and loop.
    "ContextCompactionEvent": ("kasal.llm.context_compaction", "context_compaction"),
    # A2UI surface composition — recorded for EVERY outcome (composed, or the
    # gate that declined), because a skipped surface is the case people ask
    # about and it used to leave no trace at all.
    "A2UISurfaceEvent": ("kasal.a2ui.compose", "a2ui_surface"),
}

# Events to skip. LLMStreamChunkEvent: too noisy (one per token).
# LLMReasoningChunkEvent: same reason — it arrives per delta on the streaming
# path. It is still SUBSCRIBED (see _EVENT_CLASSES) because the event pipe
# forwards it to the live UI; it just gets no span of its own.
# AgentExecutionCompletedEvent: pure duplicate — under the kasal engine it
# fires alongside LLMCallCompletedEvent with the same answer text and no
# usage data, and mapping both to "llm_response" rendered every response
# twice in the trace timeline.
_SKIP_EVENTS = {
    "LLMStreamChunkEvent",
    "LLMReasoningChunkEvent",
    "AgentExecutionCompletedEvent",
}

# Tool-call span names (by _EVENT_SPAN_MAP span_name) that we ALSO mirror into
# the active MLflow trace so tool/MCP calls show up in the UC trace
# (kasal_otel_spans). Native mlflow.crewai.autolog captures crew/task/agent/LLM
# spans but NOT tool calls. We bridge the generic CrewAI ToolUsage events, which
# fire for every tool — built-in, custom, and MCP (Genie) — so coverage is
# uniform. The MCP-specific events stay in the Kasal UI trace only (bridging
# them too would double-count, since MCP tools also fire ToolUsage events).
_MLFLOW_TOOL_START_SPANS = {"kasal.tool.execute"}
_MLFLOW_TOOL_END_SPANS = {"kasal.tool.complete", "kasal.tool.error"}

# Tools whose spans are redundant with the richer ``Memory*`` events emitted
# by CrewAI's unified Memory class. We absorb them to show one span per
# logical memory operation, not three.
_MEMORY_WRAPPER_TOOLS = {"search_memory", "save_to_memory"}

# The plan tool, absorbed for the same reason. Every write it makes emits
# ``PlanUpdatedEvent``, which carries the plan as structured JSON plus its
# counts — so one plan change was reaching the trace as THREE rows: the tool
# start, the plan, and the tool finish. Both tool rows are labelled "todo" and
# neither says anything the plan row does not (the tool's arguments ARE the
# plan, as a Python repr; its return value is an acknowledgement string).
#
# Absorbed for ``tool_usage`` only. A FAILING todo call still gets its
# ``tool_error`` row, because that is the one case ``PlanUpdatedEvent`` never
# fires for — absorbing it would make the failure invisible.
_PLAN_TOOL = "todo"


def _set_plan_attributes(span: Span, event: object) -> None:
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
        import json as _json

        span.set_attribute(
            "kasal.extra.plan_items",
            _safe_str(_json.dumps(getattr(event, "items", []) or []), 8000),
        )
    except Exception as exc:  # noqa: BLE001
        logger.debug("Could not record plan items on span: %s", exc)


def _set_memory_metadata(span: Span, event: object) -> None:
    """The metadata a memory save carries (crew / task / scope).

    CrewAI 1.14+ unified Memory emits ``MemorySaveCompletedEvent`` with
    ``value="N memories saved"`` and a ``metadata`` dict carrying crew / task /
    scope info. Surface the metadata so the trace isn't just a count.
    """
    metadata = getattr(event, "metadata", None)
    if isinstance(metadata, dict) and metadata:
        try:
            import json as _json

            span.set_attribute(
                "kasal.extra.memory_metadata",
                _safe_str(_json.dumps(metadata, default=str), 2000),
            )
        except Exception:
            span.set_attribute(
                "kasal.extra.memory_metadata",
                _safe_str(str(metadata), 2000),
            )


class OTelEventBridge:
    """Subscribes to CrewAI event bus and creates OTel spans per event.

    Each span flows through the existing OTel pipeline:
    SimpleSpanProcessor -> KasalDBSpanExporter -> execution_trace DB.

    Args:
        tracer: An OTel Tracer from the execution's TracerProvider.
        job_id: The execution/job ID for logging.
        group_context: Optional group context for tenant isolation.
    """

    def __init__(
        self,
        tracer: Tracer,
        job_id: str,
        group_context: Optional[Any] = None,
        run_config: Optional[Mapping[str, object]] = None,
        *,
        scoped: bool = False,
    ):
        self._tracer = tracer
        # The run's Auto decision, from its payload: the run's trace starts
        # there (see otel_tracing/auto_decision.py).
        self._auto = AutoDecision.from_payload(run_config)
        self._job_id = job_id
        self._group_context = group_context
        self._registered_count = 0
        self._scoped = scoped
        self._subscriptions: List[Tuple[Any, Any, Callable[..., None]]] = []
        # The crew of the event being emitted, resolved through its causal
        # parent (see crew_attribution.py) and stamped on its span so task-level
        # traces carry the crew name for flow monitoring.
        self._current_crew_name: Optional[str] = None
        self._crew_attribution = CrewAttribution()
        # Most-recent agent/task seen on an agent/task event. Used to attribute
        # memory events that don't carry their own agent/task — CrewAI's recall
        # runs in a RecallFlow whose worker thread doesn't inherit the
        # agent/task ContextVar, so those memory spans would otherwise land
        # under "System / Unassigned" instead of the running task.
        self._current_agent_name: Optional[str] = None
        self._current_task_name: Optional[str] = None
        # Most-recent task_id seen on any task/agent event. Memory events
        # (recall/save) frequently arrive WITHOUT a task_id — CrewAI's recall
        # runs in a RecallFlow worker thread, and some tasks emit no
        # TaskStartedEvent at all — so they would land under the frontend's
        # "Unassigned" task bucket. We stamp them with this id so the frontend's
        # ``getTaskId`` resolves them to the running task.
        self._current_task_id: Optional[str] = None
        # Memory saves run on a background thread and complete tens of seconds
        # later — often after the *next* task has started. Attributing the
        # completion to the "current" task would misfile it (and hide the
        # originating task's write). We FIFO-correlate each ``save_completed``
        # back to the task that was active at its ``save_started``.
        self._pending_save_task_ids: deque = deque()
        # When the agent invokes the ``save_to_memory`` wrapper tool, we
        # capture the args in-flight and hand them to the next
        # ``MemorySaveCompletedEvent`` so the trace shows *what* was written
        # instead of just "N memories saved". This is request-local
        # correlation between two events on the same thread, not a
        # time-based fallback cache.
        self._pending_save_content: Optional[str] = None
        # Threads currently inside a memory save. ``Memory._analyze_for_save``
        # asks the LLM to label the record being written, on the same
        # background thread and between that save's started/completed events —
        # so an LLM call from one of these threads is memory bookkeeping, not
        # the agent's own reasoning. Keyed by thread so a save running
        # concurrently with the agent's next LLM call cannot mislabel it.
        self._memory_save_threads: set = set()
        # An LLM guardrail validates a task's output by making its OWN LLM
        # call(s) through CrewAI's internal "Guardrail Agent", which carries no
        # task. Those child spans would otherwise land in a separate
        # "Guardrail Agent / Unassigned" lane instead of under the task being
        # validated. We track the guardrail window (between its started and
        # completed/failed events) and the task that owns it, then re-attribute
        # the guardrail's task-less child spans to that task. The guardrail
        # LIFECYCLE events already carry the task; only its inner LLM calls don't.
        self._guardrail_active: bool = False
        self._guardrail_owner_agent: Optional[str] = None
        self._guardrail_owner_task: Optional[str] = None
        self._guardrail_owner_task_id: Optional[str] = None
        # Open MLflow tool spans (LIFO), bridged into the active autolog trace so
        # tool/MCP calls land in the UC trace. CrewAI tool usage is synchronous
        # and properly bracketed (Started -> tool runs -> Finished/Error), so a
        # stack correctly pairs each finish with its start.
        self._mlflow_tool_spans: list = []
        # ── Execution DAG ──────────────────────────────────────────────────
        # The engine's event bus stamps a true causality DAG onto every event
        # (parent_event_id, from its scope stack). Each bridge span is opened and
        # closed immediately, so the ambient OTel context alone would make every
        # span a sibling leaf — the DAG would be computed and then thrown away.
        # We map engine event_id -> that event's SpanContext and use
        # parent_event_id to parent the span explicitly, which lands the DAG in
        # the already-persisted execution_trace.parent_span_id column (no schema
        # change, and the frontend already reads span_id/parent_span_id).
        #
        # Bounded: a long run emits tens of thousands of events, and only
        # scope-opening events are ever looked up as parents. We cap the map and
        # drop oldest-first rather than grow without limit.
        self._event_span_ctx: "OrderedDict[str, Any]" = OrderedDict()

    def register(self, event_bus: Any) -> int:
        """Subscribe to Kasal event classes; each mapped event emits one span."""
        registered = 0

        import importlib

        missing: list = []
        for module_path, class_name in _EVENT_CLASSES:
            try:
                module = importlib.import_module(module_path)
                event_cls = getattr(module, class_name)
                self._register_handler(event_bus, event_cls)
                registered += 1
            except (ImportError, AttributeError):
                # WARNING, not debug: an entry here that no longer resolves means
                # a whole event type is silently missing from every trace. That
                # was invisible for the flow events until someone asked why the
                # timeline had no flow row.
                missing.append(class_name)

        self._registered_count = registered
        if self._auto is not None:
            self._auto.emit(self._tracer)
        logger.info(
            f"[OTel-Bridge][{self._job_id}] Registered {registered} event types on event bus"
        )
        if missing:
            logger.warning(
                "[OTel-Bridge][%s] %d event class(es) in _EVENT_CLASSES do not "
                "resolve and will be ABSENT from every trace: %s",
                self._job_id,
                len(missing),
                ", ".join(missing),
            )
        return registered

    def _register_handler(self, event_bus: Any, event_cls: type) -> None:
        """Register a single event handler on the bus."""
        event_name = event_cls.__name__

        if event_name in _SKIP_EVENTS:
            return

        mapping = _EVENT_SPAN_MAP.get(event_name)
        if not mapping:
            logger.debug(
                f"[OTel-Bridge][{self._job_id}] No mapping for {event_name}, skipping"
            )
            return

        span_name, event_type = mapping
        bridge = self  # capture for closure

        @event_bus.on(event_cls)
        def _handler(source: Any, event: Any) -> None:
            if (
                bridge._scoped
                and event.execution_context.get("generation_job_id") != bridge._job_id
            ):
                return
            if (
                event_name == "MemoryQueryCompletedEvent"
                and getattr(event, "stage", "search") == "selected"
            ):
                bridge._emit_span(*_SELECTED_RECALL_SPAN, event)
                return
            bridge._emit_span(span_name, event_type, event)

        self._subscriptions.append((event_bus, event_cls, _handler))

    def unregister(self) -> None:
        """Remove only this bridge's handlers; concurrent runs keep theirs."""
        for bus, event_cls, handler in self._subscriptions:
            bus.off(event_cls, handler)
        self._subscriptions.clear()

    def _emit_span(self, span_name: str, event_type: str, event: Any) -> None:
        """Create and immediately end an OTel span for a point-in-time event."""
        logger.info(
            "[OTel-Bridge][%s] _emit_span called: %s / %s",
            self._job_id,
            span_name,
            event_type,
        )
        try:
            # The crew this event belongs to: its own crew_name, else its causal
            # parent's. Never "whichever crew event came last" (crew 1's
            # completion lands after crew 2's start in a flow).
            self._current_crew_name = self._crew_attribution.observe(event, event_type)
            agent_name: Optional[str] = _get_agent_name(event)
            task_name: Optional[str] = _get_task_name(event)
            tool_name = _get_tool_name(event)
            output = _get_output(event)
            who = Attribution(agent_name, task_name, getattr(event, "task_id", None))
            self._apply_guardrail_window(event_type, who)
            self._track_and_fill(event_type, who)
            facts = SpanFacts(
                span_name,
                event_type,
                who,
                tool_name,
                output,
                is_memory_labelling=self._is_memory_labelling(event_type),
                # A run-level event inherited whatever agent/task was last
                # active (see _RUN_LEVEL_EVENTS). Drop it: these are crew/flow
                # boundaries, not work done by an agent. Done AFTER the
                # _current_* bookkeeping above so memory attribution still has
                # its fallbacks.
                is_run_level=event_type in _RUN_LEVEL_EVENTS,
            )
            if facts.is_run_level:
                who.clear()
            else:
                # Skipped for run-level events: they carry no attribution to
                # publish, and writing None here would ERASE the provenance a
                # pending background memory save still needs.
                self._publish_event_context(event, who)

            if self._absorbs_tool_event(tool_name, event_type, event):
                return

            facts.output, facts.saved_content = self._memory_output(
                event_type, event, output
            )

            # Mirror tool calls into the active MLflow trace (UC tables). Done
            # outside the OTel span block so MLflow nests under autolog's span,
            # not our OTel span. Never breaks the existing OTel path on failure.
            self._bridge_tool_to_mlflow(span_name, tool_name, facts.output, event)

            # Parent this span to the span of the event that caused it, so the
            # bus's causality DAG survives into parent_span_id (see
            # _parent_context for a span with no known parent).
            parent_context = self._parent_context(event)

            with self._tracer.start_as_current_span(
                span_name, context=parent_context
            ) as span:
                self._track_span_for_dag(event, span)
                self._write_span(span, event, facts)

        except Exception as e:
            logger.error(
                f"[OTel-Bridge][{self._job_id}] Error emitting span "
                f"{span_name}/{event_type}: {e}",
                exc_info=True,
            )

    def _apply_guardrail_window(self, event_type: str, who: Attribution) -> None:
        """Keep the guardrail's own LLM calls under the task they validate.

        On guardrail_started, remember the task that owns the guardrail (the
        currently-running task). While the guardrail is active, its internal
        LLM-call spans arrive with agent="Guardrail Agent" and no task —
        re-attribute those to the owner task so they nest under it instead of a
        separate "Guardrail Agent / Unassigned" lane. Done BEFORE the _current_*
        updates so "Guardrail Agent" never pollutes the running-agent tracker.
        """
        if event_type == "guardrail_started":
            self._guardrail_active = True
            self._guardrail_owner_agent = self._current_agent_name
            self._guardrail_owner_task = self._current_task_name
            self._guardrail_owner_task_id = self._current_task_id
        elif event_type == "llm_guardrail":  # guardrail completed / failed
            self._guardrail_active = False
        who.guardrail_child = (
            self._guardrail_active
            and event_type not in ("guardrail_started", "llm_guardrail")
            and not who.task_id
        )
        if who.guardrail_child:
            if self._guardrail_owner_agent:
                who.agent_name = self._guardrail_owner_agent
            if self._guardrail_owner_task:
                who.task_name = self._guardrail_owner_task
            if self._guardrail_owner_task_id:
                who.task_id = self._guardrail_owner_task_id

    def _track_and_fill(self, event_type: str, who: Attribution) -> None:
        """Track the running agent/task, and file memory events under it.

        Track the most-recent agent / task / task_id from events that carry
        them, then use them to attribute memory events that don't. CrewAI's
        recall runs in a RecallFlow worker thread (no agent/task ContextVar)
        and some tasks emit no TaskStartedEvent, so memory spans otherwise
        land under "System" / "Unassigned". ``task_id`` is the frontend's
        primary grouping key (getTaskId), so stamping it is what actually
        keeps memory read/write spans under the running task.
        """
        if who.agent_name:
            self._current_agent_name = who.agent_name
        if who.task_name:
            self._current_task_name = who.task_name
        if who.task_id:
            self._current_task_id = str(who.task_id)
        if not event_type.startswith("memory_"):
            return
        if not who.agent_name:
            who.agent_name = self._current_agent_name
        if not who.task_name:
            who.task_name = self._current_task_name
        if not who.task_id:
            who.task_id = self._current_task_id
        self._correlate_memory_save(event_type, who)

    def _correlate_memory_save(self, event_type: str, who: Attribution) -> None:
        """File a save's completion under the task that started it.

        The background save can finish during a later task.
        """
        if event_type == "memory_write_started":
            self._pending_save_task_ids.append(self._current_task_id)
            self._memory_save_threads.add(threading.get_ident())
        elif event_type in ("memory_write", "memory_write_failed"):
            self._memory_save_threads.discard(threading.get_ident())
            if self._pending_save_task_ids:
                started_task_id = self._pending_save_task_ids.popleft()
                if started_task_id:
                    who.task_id = started_task_id

    def _is_memory_labelling(self, event_type: str) -> bool:
        """An LLM call raised from inside a save is the record-labelling call.

        See _memory_save_threads — marked so the timeline does not read it as
        the agent thinking after its task already finished.
        """
        return (
            event_type in ("llm_call", "llm_response", "llm_call_failed")
            and threading.get_ident() in self._memory_save_threads
        )

    def _publish_event_context(self, event: object, who: Attribution) -> None:
        """Publish agent/task provenance to the engine's ambient event context.

        Upcoming ``Memory.remember_many()`` saves (which snapshot the caller's
        contextvars when submitting to their bg thread pool) then emit
        ``MemorySaveCompletedEvent`` with proper attribution. Explicit event
        values always win.
        """
        try:
            from src.core.events import set_event_context

            set_event_context(
                agent_role=who.agent_name or None,
                agent_id=getattr(event, "agent_id", None)
                or getattr(getattr(event, "agent", None), "id", None)
                or getattr(getattr(event, "from_agent", None), "id", None),
                task_id=getattr(event, "task_id", None)
                or (str(getattr(getattr(event, "task", None), "id", "")) or None),
                task_name=who.task_name or None,
            )
        except Exception as exc:  # pragma: no cover - defensive
            logger.debug("Could not set agent/task span attributes: %s", exc)

    def _absorbs_tool_event(
        self, tool_name: str, event_type: str, event: object
    ) -> bool:
        """Whether a tool event is absorbed into a richer event's span.

        Deduplicate memory-wrapper tool spans. ``search_memory`` and
        ``save_to_memory`` are thin agent-facing wrappers around the unified
        Memory API; CrewAI already emits ``MemoryQuery*`` / ``MemorySave*``
        events for the underlying operation, so the tool spans are pure noise.
        Before skipping ``save_to_memory`` we cache the tool args so the
        upcoming ``MemorySaveCompleted`` span can surface *what was written* —
        CrewAI's batch event only carries "N memories saved", the tool_args
        carry the actual payload the agent asked to persist. The two events
        fire back-to-back on the same thread so this correlation is
        deterministic, not a stale-cache fallback.
        """
        if tool_name in _MEMORY_WRAPPER_TOOLS and event_type.startswith("tool"):
            if tool_name == "save_to_memory":
                tool_args = getattr(event, "tool_args", None)
                if tool_args:
                    self._pending_save_content = _safe_str(tool_args, 4000)
            return True

        # Same absorption for the plan tool — ``PlanUpdatedEvent`` is the
        # row (see _PLAN_TOOL). Errors keep theirs.
        return tool_name == _PLAN_TOOL and event_type == "tool_usage"

    def _memory_output(
        self, event_type: str, event: object, output: str
    ) -> Tuple[str, Optional[str]]:
        """The span body for a memory event, and what a save wrote.

        Memory events need special content handling: write events replace "13
        memories saved" with the agent-supplied payload, retrieval events
        surface the recall block (or an explicit "no matches" message instead
        of a blank span body).
        """
        saved_content: Optional[str] = None
        if event_type == "memory_write":
            saved_content = self._saved_content(event)
            if saved_content:
                output = saved_content
        elif event_type == "memory_retrieval_completed":
            memory_content = getattr(event, "memory_content", None)
            if memory_content and str(memory_content).strip():
                output = _safe_str(memory_content, 8000)
            else:
                output = "(no memories matched the query)"
        return output, saved_content

    def _saved_content(self, event: object) -> Optional[str]:
        if self._pending_save_content:
            # Primary path: agent used the ``save_to_memory`` tool
            # and we captured the tool args earlier.
            saved_content = self._pending_save_content
            self._pending_save_content = None
            return saved_content
        # Fallback path: auto-save at task end pulls the records
        # out of ``event.metadata['_kasal_saved_contents']``
        # (injected by the ``Memory.remember_many`` patch).
        metadata = getattr(event, "metadata", None)
        saved = (
            metadata.get("_kasal_saved_contents")
            if isinstance(metadata, dict)
            else None
        )
        if not saved:
            return None
        try:
            import json as _json

            return _safe_str(_json.dumps(saved, default=str, indent=2), 4000)
        except Exception:
            return _safe_str(str(saved), 4000)

    def _write_span(self, span: Span, event: object, facts: SpanFacts) -> None:
        """Every attribute of the span, then its status."""
        if not span.is_recording():
            logger.warning(
                "[OTel-Bridge][%s] Span not recording for %s (NoOp tracer or not sampled)",
                self._job_id,
                facts.span_name,
            )
        # Core attributes picked up by db_exporter extractors
        span.set_attribute("kasal.event_type", facts.event_type)
        set_identity_attributes(span, event, facts)
        set_content_attributes(span, facts)

        # Extra metadata
        self._set_extra_attributes(span, event, skip_attribution=facts.is_run_level)
        self._set_auto_attributes(span, facts.event_type, event)

        # Mark failed events with error status
        if "failed" in facts.event_type or "error" in facts.event_type:
            error_msg = getattr(event, "error", None) or getattr(event, "message", None)
            span.set_status(StatusCode.ERROR, _safe_str(error_msg, 500))

    def _bridge_tool_to_mlflow(
        self, span_name: str, tool_name: str, output: str, event: Any
    ) -> None:
        """Mirror a CrewAI tool call into the active MLflow trace.

        Native ``mlflow.crewai.autolog`` records crew/task/agent/LLM spans but
        not tool calls, so MCP/Genie tool usage was missing from the UC trace.
        We open an MLflow span on tool start and close it on finish/error,
        nesting under the currently-active autolog span. We only ever start a
        span when there IS an active span — otherwise the tool call would become
        a separate root trace instead of nesting. All failures are swallowed so
        tracing never affects crew execution.
        """
        is_start = span_name in _MLFLOW_TOOL_START_SPANS
        is_end = span_name in _MLFLOW_TOOL_END_SPANS
        if not (is_start or is_end):
            return
        try:
            import mlflow
            from mlflow.tracking import MlflowClient
        except Exception:
            return
        try:
            if is_start:
                # Only nest under an active autolog span; never orphan a root.
                parent = mlflow.get_current_active_span()
                if parent is None:
                    return
                # IMPERATIVE API (start_span/end_span with explicit parent_id) —
                # NOT the fluent context manager. The start and finish events run
                # in DIFFERENT OTel contexts, so the fluent manager's
                # attach/detach(token) raises "Token was created in a different
                # Context" on exit (which both errors the span AND corrupts the
                # context stack for sibling autolog spans). The imperative API
                # never touches contextvars.
                tool_args = getattr(event, "tool_args", None)
                inputs = (
                    {
                        "tool": tool_name,
                        "args": _safe_str(observable_tool_args(tool_args), 4000),
                    }
                    if tool_args is not None
                    else {"tool": tool_name}
                )
                span = MlflowClient().start_span(
                    name=tool_name or "tool",
                    trace_id=parent.trace_id,
                    parent_id=parent.span_id,
                    span_type="TOOL",
                    inputs=inputs,
                )
                self._mlflow_tool_spans.append(span)
            else:  # finish / error
                if not self._mlflow_tool_spans:
                    return
                span = self._mlflow_tool_spans.pop()
                end_kwargs = {
                    "trace_id": span.trace_id,
                    "span_id": span.span_id,
                    "status": "ERROR" if span_name == "kasal.tool.error" else "OK",
                }
                if output:
                    end_kwargs["outputs"] = {"result": _safe_str(output, 8000)}
                MlflowClient().end_span(**end_kwargs)
        except Exception as e:  # pragma: no cover - defensive
            logger.debug(
                "[OTel-Bridge][%s] MLflow tool-span bridge failed for %s: %s",
                self._job_id,
                span_name,
                e,
            )

    def _dag_parent_context(self, event: Any) -> Optional[Any]:
        """OTel context naming this event's causal parent, or None for ambient.

        ``None`` means "use the ambient context", which is the pre-DAG behavior
        and the correct fallback for a root event. The parent span has already
        ENDED by the time we get here — that's fine, OTel parenting needs only
        the parent's SpanContext (trace_id + span_id), not a live span, which is
        why a NonRecordingSpan wrapper is enough.
        """
        try:
            parent_event_id = getattr(event, "parent_event_id", None)
            if not parent_event_id:
                # The OUTERMOST closing event (e.g. flow_finished) has no parent:
                # the bus only sets one when the matched scope is nested
                # (``match > 0``). Falling through to ambient context would make
                # it a second ROOT with its own trace_id, splitting one flow run
                # across two traces. Anchor it to the scope it closes instead, so
                # the whole run stays a single trace rooted at flow_started.
                parent_event_id = getattr(event, "started_event_id", None)
            if not parent_event_id:
                return None
            parent_ctx = self._event_span_ctx.get(parent_event_id)
            if parent_ctx is None:
                return None
            return set_span_in_context(NonRecordingSpan(parent_ctx))
        except Exception as e:  # pragma: no cover - defensive
            logger.debug(
                "[OTel-Bridge][%s] DAG parent resolution failed: %s", self._job_id, e
            )
            return None

    def _parent_context(self, event: object) -> Optional[Context]:
        """The causal parent's context; else the run's Auto decision, else ambient.

        Ambient (None) is the previous behavior for a span with no known parent:
        the root event, or a parent emitted before this bridge registered. A run
        that used Auto continues the decision's trace there instead.
        """
        parent_context: Optional[Context] = self._dag_parent_context(event)
        if parent_context is None and self._auto is not None:
            return self._auto.parent_context()
        return parent_context

    def _set_auto_attributes(self, span: Span, event_type: str, event: object) -> None:
        """Link a call to the model Auto chose back to the decision span."""
        if self._auto is not None and event_type in LLM_EVENT_TYPES:
            span.set_attributes(
                self._auto.llm_attributes(getattr(event, "model", None))
            )

    def _track_span_for_dag(self, event: Any, span: Any) -> None:
        """Remember this event's SpanContext so its children can parent to it."""
        try:
            event_id = getattr(event, "event_id", None)
            if not event_id:
                return
            span_ctx = span.get_span_context()
            if span_ctx is None or not span_ctx.is_valid:
                return
            self._event_span_ctx[event_id] = span_ctx
            while len(self._event_span_ctx) > _MAX_TRACKED_SPAN_CTX:
                self._event_span_ctx.popitem(last=False)
        except Exception as e:  # pragma: no cover - defensive
            logger.debug(
                "[OTel-Bridge][%s] DAG span tracking failed: %s", self._job_id, e
            )

    def _set_extra_attributes(
        self, span: Any, event: Any, skip_attribution: bool = False
    ) -> None:
        """Set extra kasal.extra.* attributes from CrewAI event fields.

        CrewAI BaseEvent provides: task_id, task_name, agent_role, agent_id,
        source_type. Memory events add: query, value, query_time_ms,
        save_time_ms, results, limit, score_threshold, memory_content.

        ``skip_attribution`` omits the agent/task identity attributes. Set for
        run-level crew/flow events, whose agent_role/task_id were inherited from
        the ambient event context rather than being their own — writing them
        would file the crew's boundary under an agent's task in the timeline.
        """
        # ── Task + agent identification ──
        # Skipped wholesale for run-level events; everything BELOW this block
        # (crew_name, inputs, total_tokens, ...) still applies to them and is
        # what the timeline and MLflow read off a crew boundary.
        if not skip_attribution:
            set_task_identity(span, event)
            _set_plan_attributes(span, event)
            set_agent_identity(span, event)

        # The groups below write in a fixed order: a later group may set the
        # same key as an earlier one (``query``, ``total_tokens``) and wins.
        set_memory_query_attributes(span, event)
        set_memory_timing_attributes(span, event)
        set_compaction_attributes(span, event)
        set_surface_attributes(span, event)
        set_recall_record_attributes(span, event)
        _set_memory_metadata(span, event)
        set_tool_attributes(span, event)
        # Use event.crew_name if present, otherwise the crew _emit_span resolved
        # for this event from its causal parent.
        set_crew_attributes(span, event, self._current_crew_name)
        set_answer_attributes(span, event)
        set_agent_run_attributes(span, event)
        set_reasoning_and_guardrail_attributes(span, event)
        set_flow_and_mcp_attributes(span, event)
        set_hitl_attributes(span, event)
        set_llm_call_attributes(span, event)
        set_outcome_attributes(span, event)
