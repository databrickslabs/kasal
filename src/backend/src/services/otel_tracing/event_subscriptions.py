"""What the trace bridge listens to, and what each event becomes.

Shared by the trace bridge and the subprocess pipe: the event classes the
bridge SUBSCRIBES to, the span each one maps to, and the events and tools it
absorbs. They live together because a mapping without a subscription writes
nothing, silently.
"""

# Every event class the bridge subscribes to, as (module_path, class_name).
#
# Module-level, not a local inside register(): it is a constant, and as a local
# it could only be checked by duplicating it in the test file — which is exactly
# what happened, and the copy drifted out of sync with this one.
#
# Every entry here must actually resolve. Twelve did not: Knowledge*, AgentReasoning*,
# MCP* and HumanFeedback* were crewAI event names the kasal engine never
# implemented — nothing defines them, nothing emits them. They made register()
# log a "missing" WARNING twelve times on every single run, which is how a
# warning that means "a whole event type is invisible in every trace" stops
# being read at all.
_EVENT_CLASSES = [
    ("src.core.events.types", "DecisionEvaluatedEvent"),
    # Crew lifecycle
    ("src.core.events", "CrewKickoffStartedEvent"),
    ("src.core.events", "CrewKickoffCompletedEvent"),
    ("src.core.events", "CrewCheckpointRestoredEvent"),
    ("src.core.events", "FlowCheckpointSavedEvent"),
    ("src.core.events", "CheckpointUnitSavedEvent"),
    ("src.core.events", "PlanUpdatedEvent"),
    # Agent execution
    ("src.core.events", "AgentExecutionStartedEvent"),
    ("src.core.events", "AgentExecutionCompletedEvent"),
    # Task lifecycle
    ("src.core.events", "TaskStartedEvent"),
    ("src.core.events", "TaskCompletedEvent"),
    ("src.core.events", "TaskCheckpointRestoredEvent"),
    ("src.core.events", "TaskFailedEvent"),
    # Tool usage
    ("src.core.events", "ToolUsageStartedEvent"),
    ("src.core.events", "ToolUsageFinishedEvent"),
    ("src.core.events", "ToolUsageErrorEvent"),
    # LLM calls
    ("src.core.events", "LLMCallStartedEvent"),
    ("src.core.events", "LLMCallCompletedEvent"),
    ("src.core.events", "LLMCallFailedEvent"),
    ("src.core.events", "LLMStreamChunkEvent"),
    # Subscribed so the event pipe can forward it to the live UI; the bridge
    # itself skips writing a span (see _SKIP_EVENTS) — one per delta is noise,
    # and LLMCallCompletedEvent.reasoning already records it once per call.
    ("src.core.events", "LLMReasoningChunkEvent"),
    # Memory
    ("src.core.events", "MemorySaveStartedEvent"),
    ("src.core.events", "MemorySaveCompletedEvent"),
    ("src.core.events", "MemorySaveFailedEvent"),
    ("src.core.events", "MemoryQueryStartedEvent"),
    ("src.core.events", "MemoryQueryCompletedEvent"),
    ("src.core.events", "MemoryQueryFailedEvent"),
    ("src.core.events", "MemoryRetrievalCompletedEvent"),
    # Knowledge
    # Reasoning
    # Guardrails
    ("src.core.events", "LLMGuardrailStartedEvent"),
    ("src.core.events", "LLMGuardrailCompletedEvent"),
    ("src.core.events", "LLMGuardrailFailedEvent"),
    # Flow. No FlowCreatedEvent: the engine's Flow has no "created"
    # lifecycle point (only kickoff start/finish), so subscribing to one
    # would be permanently dead wiring — which is exactly how flow spans
    # went missing in the first place.
    ("src.core.events", "FlowStartedEvent"),
    ("src.core.events", "FlowFinishedEvent"),
    # MCP
    # HITL
    # A2UI surface composition. Emitted for every outcome, including the
    # gates that decline — a chat turn that produced no surface is the
    # case people ask about, and it left no trace at all.
    ("src.core.events", "A2UISurfaceEvent"),
    # Context compaction. Lossy, and its absence from this list is how
    # a whole event type stays invisible: the map below is not enough,
    # the bridge only ever sees what it SUBSCRIBES to here.
    ("src.core.events", "ContextCompactionEvent"),
]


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
