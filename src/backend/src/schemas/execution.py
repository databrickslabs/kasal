"""
Pydantic schemas for execution-related operations.

This module defines schemas used for validating and structuring data
in execution-related API requests and responses.
"""

import json
import time
import uuid
from datetime import datetime
from enum import Enum
from typing import Any, Dict, List, Literal, Optional, Union

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from src.core.llm.effort import apply_effort_to_config
from src.models.execution_status import ExecutionStatus as ExecutionStatus
from src.schemas.run_timeout import RunTimeoutSeconds


class ExecutionNameGenerationRequest(BaseModel):
    """Request schema for generating an execution name."""

    agents_yaml: Dict[str, Dict[str, Any]] = Field(
        ..., description="Agent configuration in YAML format"
    )
    tasks_yaml: Dict[str, Dict[str, Any]] = Field(
        ..., description="Task configuration in YAML format"
    )
    model: Optional[str] = Field(
        None, description="LLM model to use for name generation"
    )


class ExecutionNameGenerationResponse(BaseModel):
    """Response schema for execution name generation."""

    name: str = Field(..., description="Generated execution name")


#: The wire values of the three execution paths (frozen: persisted in
#: ``execution_history``). See ``services/execution/CLAUDE.md``.
EXECUTION_TYPES = ("crew", "flow", "agent")


def known_execution_type(value: Optional[str]) -> Optional[str]:
    """One of the three paths, lower-cased (the hub compares lower-case).

    An unknown type used to fall through to a stub that marked the run
    COMPLETED with a made-up result. ``None`` keeps meaning "crew".
    """
    if value is None:
        return None
    normalized = value.strip().lower()
    if normalized not in EXECUTION_TYPES:
        raise ValueError(f"execution_type must be one of {', '.join(EXECUTION_TYPES)}")
    return normalized


class CrewConfig(BaseModel):
    """Pydantic schema for CrewAI crew execution configuration.

    This schema defines the complete configuration structure for executing
    a CrewAI crew, including agents, tasks, inputs, and execution settings.
    It handles validation and normalization of YAML-based configurations.

    Attributes:
        agents_yaml: Dictionary of agent configurations in YAML format.
            Each agent defines role, goal, backstory, and tools.
        tasks_yaml: Dictionary of task configurations in YAML format.
            Each task defines description, expected output, and agent assignment.
        inputs: Input values to be passed to the crew execution.
        reasoning: Enable the model's native reasoning budget for the crew's agents.
        model: LLM model identifier (e.g., "gpt-4", "claude-3").
        llm_provider: Provider name (openai, anthropic, etc.).
        execution_type: Type of execution ("crew" or "flow").
        schema_detection_enabled: Enable automatic schema detection for outputs.

    Properties:
        tasks: Returns normalized task configurations as dictionaries.
        agents: Returns normalized agent configurations as dictionaries.

    Example:
        >>> config = CrewConfig(
        ...     agents_yaml={"researcher": {"role": "Research Agent"}},
        ...     tasks_yaml={"research": {"description": "Research topic"}},
        ...     inputs={"topic": "AI"},
        ...     model="gpt-4"
        ... )

    Note:
        The schema automatically converts JSON strings to dictionaries
        in the tasks and agents properties for flexibility.
    """

    agents_yaml: Dict[str, Dict[str, Any]] = Field(
        default_factory=dict,
        description="Agent configuration in YAML format (optional for flows)",
    )
    tasks_yaml: Dict[str, Dict[str, Any]] = Field(
        default_factory=dict,
        description="Task configuration in YAML format (optional for flows)",
    )
    inputs: Dict[str, Any] = Field(
        default_factory=dict, description="Input values for the execution"
    )
    output_contract: Optional[Literal["slide"]] = None

    reasoning: bool = Field(
        False, description="Whether to enable the model's native reasoning budget"
    )
    model: Optional[str] = Field(None, description="LLM model to use")
    run_timeout_seconds: RunTimeoutSeconds = None
    harness: Optional[str] = Field(
        None,
        description=(
            "Which agent runtime runs this job: 'kasal' or 'crewai'. Chosen "
            "per run, beside the model, because that is the other thing you "
            "pick when starting one. Omitted means the configured default "
            "(Configuration -> Engines), which is what scheduled and "
            "API-triggered runs use since they have no picker."
        ),
    )
    llm_provider: Optional[str] = Field(
        None, description="LLM provider to use (openai, anthropic, etc)"
    )
    execution_type: Optional[str] = Field(
        "crew",
        description=(
            "Which path runs it: 'crew' (Agent Builder), 'flow' (Flow Builder) "
            "or 'agent' (Chat). Anything else is a 422."
        ),
    )
    schema_detection_enabled: Optional[bool] = Field(
        True, description="Whether schema detection is enabled"
    )
    chat_mode_type: Optional[str] = Field(
        None,
        description=(
            "ChatMode answer mode (chat | research | deep). Selects the "
            "execution budget profile and, for research/deep, the per-task "
            "verification the mode implies. Absent for canvas crews."
        ),
    )
    # A string on the wire; the executions router normalises it to a UUID.
    flow_id: Optional[Union[str, uuid.UUID]] = Field(
        None, description="ID of the saved flow (for checkpoint tracking)"
    )
    crew_id: Optional[str] = Field(
        None,
        description=(
            "ID of the saved crew this run was built from. The crew half of "
            "flow_id: it is what lets a resume rebuild from the current "
            "definition rather than the stored inputs snapshot. Absent for a "
            "run started from an unsaved canvas."
        ),
    )
    # Only "chat": a client may say a run came from the chat, never claim to
    # be a schedule or a trigger.
    trigger_type: Optional[Literal["chat"]] = Field(
        None,
        description=(
            "How the run was started, recorded on the run. 'chat' for a chat "
            "run of a saved crew: the chat applies run-only changes to the "
            "crew's definition, so its resume uses the stored snapshot rather "
            "than rebuilding from crew_id. Absent means 'api'."
        ),
    )
    # Flow configuration fields (for flow scheduling)
    nodes: Optional[List[Dict[str, Any]]] = Field(
        None, description="Flow nodes configuration"
    )
    edges: Optional[List[Dict[str, Any]]] = Field(
        None, description="Flow edges configuration"
    )
    flow_config: Optional[Dict[str, Any]] = Field(
        None, description="Flow-specific configuration"
    )
    # Checkpoint resume parameters
    resume_checkpoint: Optional[Dict[str, Any]] = Field(
        None,
        description="Crew task checkpoint (completed task outputs) to resume a crashed crew execution from",
    )
    resume_from_flow_uuid: Optional[str] = Field(
        None, description="CrewAI state.id to resume flow from checkpoint"
    )
    resume_from_execution_id: Optional[Union[int, str]] = Field(
        None,
        description=(
            "Execution to resume from — either the integer row id or the "
            "job_id. Both are accepted because both are sent: the flow resume "
            "dialog has always passed the row id, while the backend resolves "
            "it by job_id. Typing this as int alone made a job_id fail "
            "validation, and an int silently match no execution."
        ),
    )
    resume_from_crew_sequence: Optional[int] = Field(
        None,
        description="Crew sequence to resume from (skip crews up to this sequence)",
    )
    # Memory scoping (chat). crew_id stays the deterministic tracing id; these
    # two control memory RECALL only.
    session_id: Optional[str] = Field(
        None,
        description="Chat session id — scopes session-only memory recall (stable across messages in a conversation)",
    )
    user_message: Optional[str] = Field(
        None,
        description=(
            "This turn's user line, for a conversational flow. Written into "
            "the flow's `messages` channel at kickoff, where the append reducer "
            "adds it to the history restored from the thread's checkpoint."
        ),
    )
    memory_workspace_scope: Optional[bool] = Field(
        None,
        description="Memory read scope: True/None = workspace-wide recall, False = restrict recall to this chat session",
    )

    @property
    def tasks(self) -> Dict:
        """Ensure tasks are properly structured dictionaries"""
        if not isinstance(self.tasks_yaml, dict):
            raise ValueError("Tasks configuration must be a dictionary")

        tasks = {}
        for key, value in self.tasks_yaml.items():
            if isinstance(value, str):
                try:
                    tasks[key] = json.loads(value)
                except json.JSONDecodeError as e:
                    raise ValueError(
                        f"Task configuration for {key} is not a valid JSON string"
                    ) from e
            else:
                tasks[key] = value
        return tasks

    @property
    def agents(self) -> Dict:
        """Ensure agents are properly structured dictionaries"""
        if not isinstance(self.agents_yaml, dict):
            raise ValueError("Agents configuration must be a dictionary")

        agents = {}
        for key, value in self.agents_yaml.items():
            if isinstance(value, str):
                try:
                    agents[key] = json.loads(value)
                except json.JSONDecodeError as e:
                    raise ValueError(
                        f"Agent configuration for {key} is not a valid JSON string"
                    ) from e
            else:
                agents[key] = value
        return agents

    _check_execution_type = field_validator("execution_type")(known_execution_type)

    @model_validator(mode="after")
    def _resolve_execution_effort(self) -> "CrewConfig":
        resolved: "CrewConfig" = apply_effort_to_config(self)
        return resolved

    model_config = ConfigDict(arbitrary_types_allowed=True, extra="allow")


class ExecutionResponse(BaseModel):
    """Complete execution response model with all fields"""

    execution_id: str = Field(..., description="Unique identifier for the execution")
    status: str = Field(..., description="Current status of the execution")
    created_at: datetime = Field(..., description="When the execution was created")
    result: Optional[Dict[str, Any]] = Field(
        None, description="Result data from execution"
    )
    error: Optional[str] = Field(None, description="Error message if execution failed")
    model: Optional[str] = Field(None, description="Model the run was started with")
    result_preview: Optional[str] = Field(
        None,
        description=(
            "First characters of the serialized result. Set on LIST rows, which "
            "omit `result` and `inputs` unless `include_payload=true`; fetch "
            "GET /executions/{execution_id} for the full result."
        ),
    )
    run_name: Optional[str] = Field(
        None, description="Descriptive name for the execution"
    )
    # Additional fields
    id: Optional[int] = Field(None, description="Database ID of the execution")
    flow_id: Optional[str] = Field(
        None, description="UUID of the flow used (if execution_type is flow)"
    )
    crew_id: Optional[str] = Field(
        None,
        description=(
            "UUID of the saved crew used (if execution_type is crew). Typed int "
            "until the backing column existed, which no value could ever have "
            "satisfied — crews are keyed by UUID, like flow_id above."
        ),
    )
    execution_type: Optional[str] = Field(
        None, description="Type of execution (crew or flow)"
    )
    harness: Optional[str] = Field(
        None,
        description=(
            "Which agent runtime ran this execution ('kasal' or 'crewai'), read "
            "back from the row it was stamped on at creation. Recorded since the "
            "harness landed and surfaced nowhere: a finished run knew what ran it "
            "and could not say so."
        ),
    )
    execution_key: Optional[str] = Field(
        None, description="Optional external key for the execution"
    )
    trigger_type: Optional[str] = Field(
        None,
        description=(
            "How the run was started: 'api' (the default), 'chat', 'scheduled', "
            "'trigger'. Recorded on every run and returned nowhere until now."
        ),
    )
    started_at: Optional[datetime] = Field(
        None, description="When the execution started"
    )
    completed_at: Optional[datetime] = Field(
        None, description="When the execution completed"
    )
    updated_at: Optional[datetime] = Field(
        None, description="When the execution was last updated"
    )
    execution_inputs: Optional[Dict[str, Any]] = Field(
        None, description="Input data for the execution"
    )
    execution_outputs: Optional[Dict[str, Any]] = Field(
        None, description="Output data from the execution"
    )
    execution_config: Optional[Dict[str, Any]] = Field(
        None, description="Configuration used for the execution"
    )
    group_email: Optional[str] = Field(
        None, description="Email of the user who submitted the execution"
    )
    group_id: Optional[str] = Field(
        None, description="Group ID the execution belongs to"
    )
    inputs: Optional[Dict[str, Any]] = Field(
        None, description="Complete inputs including agents_yaml and tasks_yaml"
    )
    agents_yaml: Optional[str] = Field(
        None, description="Agents configuration as JSON string"
    )
    tasks_yaml: Optional[str] = Field(
        None, description="Tasks configuration as JSON string"
    )

    # MLflow integration fields
    mlflow_trace_id: Optional[str] = Field(
        None, description="MLflow trace ID for evaluation linking"
    )
    mlflow_experiment_name: Optional[str] = Field(
        None, description="MLflow experiment name for reference"
    )
    mlflow_evaluation_run_id: Optional[str] = Field(
        None, description="MLflow evaluation run ID"
    )

    model_config = ConfigDict(from_attributes=True)


class ModelSelectionInfo(BaseModel):
    """Auto's pick: ``selected`` by the decision model, or the ``fallback`` default."""

    requested: str = "auto"
    model: Optional[str] = None
    status: str
    #: Why it fell back (``model_selection.FALLBACK_REASONS``); None when selected.
    reason: Optional[str] = None


class ExecutionCreateResponse(BaseModel):
    """Simple response for execution creation."""

    execution_id: str = Field(
        ..., description="Unique identifier for the created execution"
    )
    status: str = Field(..., description="Initial status of the execution")
    run_name: Optional[str] = Field(
        None, description="Descriptive name for the execution"
    )
    model_selection: Optional[ModelSelectionInfo] = Field(
        None,
        description="What Auto resolved to, when the run asked for model 'auto'",
    )


class FlowConfig(BaseModel):
    """Pydantic schema for CrewAI flow orchestration configuration.

    This schema defines the configuration for complex multi-crew flows,
    enabling orchestration of multiple crews with event-driven execution,
    conditional logic, and sophisticated control flow patterns.

    A flow represents a higher-level abstraction over crews, allowing:
    - Event-driven execution with listeners
    - Conditional branching and decision points
    - Multi-crew coordination
    - State management across crews

    Attributes:
        id: Optional unique identifier for the flow configuration.
        name: Human-readable name for the flow.
        listeners: Event listeners that trigger flow actions.
        actions: Sequence of actions to execute in the flow.
        startingPoints: Entry points for flow execution.
        type: Classification of flow type (e.g., "sequential", "parallel").
        crewName: Name of the primary crew associated with the flow.
        crewRef: Reference identifier for crew lookup.
        model: LLM model to use for flow orchestration.
        llm_provider: Provider for the LLM (openai, anthropic, etc.).
        execution_type: Must be "flow" for flow executions.
        tools: List of tools available to all crews in the flow.
        max_rpm: Rate limiting for API calls (requests per minute).
        output_dir: Directory for storing flow outputs and artifacts.
        reasoning: Enable reasoning for decision-making.
        reasoning_llm: Specific LLM for reasoning operations.

    Methods:
        normalize: Convert to normalized dictionary format for execution.

    Example:
        >>> flow = FlowConfig(
        ...     name="Research and Analysis Flow",
        ...     listeners=[{"type": "start", "action": "begin_research"}],
        ...     actions=[{"type": "crew", "name": "research_crew"}],
        ...     startingPoints=[{"id": "start"}]
        ... )
    """

    id: Optional[str] = Field(None, description="Flow configuration ID")
    name: str = Field(..., description="Name of the flow")
    listeners: List[Dict[str, Any]] = Field(
        default_factory=list, description="List of flow listeners"
    )
    actions: List[Dict[str, Any]] = Field(
        default_factory=list, description="List of flow actions"
    )
    startingPoints: List[Dict[str, Any]] = Field(
        default_factory=list, description="List of flow starting points"
    )
    type: Optional[str] = Field(None, description="Type of flow")
    crewName: Optional[str] = Field(None, description="Name of the associated crew")
    crewRef: Optional[str] = Field(None, description="Reference to the associated crew")
    model: Optional[str] = Field(None, description="LLM model to use")
    harness: Optional[str] = Field(
        None,
        description=(
            "Which agent runtime runs this job: 'kasal' or 'crewai'. Chosen "
            "per run, beside the model, because that is the other thing you "
            "pick when starting one. Omitted means the configured default "
            "(Configuration -> Engines), which is what scheduled and "
            "API-triggered runs use since they have no picker."
        ),
    )
    llm_provider: Optional[str] = Field(
        None, description="LLM provider to use (openai, anthropic, etc)"
    )
    execution_type: str = Field(
        "flow", description="Type of execution (must be 'flow')"
    )
    tools: Optional[List[Dict[str, Any]]] = Field(
        default_factory=list, description="List of tools to make available"
    )
    max_rpm: Optional[int] = Field(10, description="Maximum requests per minute")
    output_dir: Optional[str] = Field(
        None, description="Directory for flow execution outputs"
    )
    reasoning: Optional[bool] = Field(False, description="Whether to enable reasoning")
    reasoning_llm: Optional[str] = Field(
        None, description="LLM to use for reasoning if different from main model"
    )

    model_config = ConfigDict(arbitrary_types_allowed=True)

    def normalize(self) -> Dict[str, Any]:
        """
        Convert the flow configuration to normalized dictionary format.

        Returns:
            Dict[str, Any]: Normalized flow configuration
        """
        return {
            "id": self.id or f"flow-{int(time.time() * 1000)}",
            "name": self.name,
            "listeners": self.listeners,
            "actions": self.actions,
            "startingPoints": self.startingPoints,
            "type": self.type,
            "crewName": self.crewName,
            "crewRef": self.crewRef,
            "model": self.model,
            "llm_provider": self.llm_provider,
            "tools": self.tools,
            "max_rpm": self.max_rpm,
            "output_dir": self.output_dir,
            "reasoning": self.reasoning,
            "reasoning_llm": self.reasoning_llm,
        }


class StopType(str, Enum):
    """Enumeration of execution stop operation types.

    This enum defines the different modes for stopping an in-progress execution,
    allowing for both graceful termination with cleanup and forced immediate
    termination for unresponsive executions.

    Values:
        GRACEFUL: Attempt clean shutdown, allowing tasks to complete current work
            and save partial results. This is the recommended approach.
        FORCE: Immediate termination without cleanup. Use only when graceful
            stop fails or execution is completely unresponsive.

    Example:
        >>> request = StopExecutionRequest(
        ...     stop_type=StopType.GRACEFUL,
        ...     reason="User requested cancellation"
        ... )
    """

    GRACEFUL = "graceful"
    FORCE = "force"


class StopExecutionRequest(BaseModel):
    """Request schema for stopping an in-progress execution.

    This schema defines the parameters for requesting the termination of a
    running execution, supporting both graceful and forced stop operations
    with options for preserving partial results.

    The stop execution feature enables users to:
    - Cancel long-running operations that are no longer needed
    - Terminate stuck or unresponsive executions
    - Save partial progress before termination
    - Provide audit trail through stop reasons

    Attributes:
        stop_type: Method of stopping (GRACEFUL or FORCE). Defaults to GRACEFUL
            for clean shutdown with resource cleanup.
        reason: Optional human-readable explanation for the stop request.
            Useful for audit trails and debugging.
        preserve_partial_results: Whether to save any completed work before
            stopping. Defaults to True to prevent data loss.

    Example:
        >>> # Graceful stop with partial results
        >>> request = StopExecutionRequest(
        ...     stop_type=StopType.GRACEFUL,
        ...     reason="Requirements changed - no longer needed",
        ...     preserve_partial_results=True
        ... )

        >>> # Force stop for unresponsive execution
        >>> emergency_stop = StopExecutionRequest(
        ...     stop_type=StopType.FORCE,
        ...     reason="Execution unresponsive for 30 minutes",
        ...     preserve_partial_results=False
        ... )

    Note:
        Graceful stops may take time to complete as they allow current
        tasks to finish. Force stops are immediate but may leave resources
        in an inconsistent state.
    """

    stop_type: StopType = Field(
        StopType.GRACEFUL, description="Type of stop operation (graceful or force)"
    )
    reason: Optional[str] = Field(None, description="Reason for stopping the execution")
    preserve_partial_results: bool = Field(
        True, description="Whether to preserve partial results"
    )


class StopExecutionResponse(BaseModel):
    """Response schema for stop execution request.

    This schema defines the response returned when an execution stop request
    is processed, providing confirmation of the stop operation and any
    preserved partial results.

    The response includes:
    - Confirmation that the stop request was received and processed
    - Current execution status after stop request
    - Any partial results that were preserved
    - Human-readable status message

    Attributes:
        execution_id: Unique identifier of the execution that was stopped.
            Used for tracking and correlation with the original execution.
        status: Current status after stop request (e.g., "stopping", "stopped",
            "failed_to_stop"). Indicates success of stop operation.
        message: Human-readable message describing the stop operation result.
            May include details about cleanup or errors encountered.
        partial_results: Dictionary containing any results completed before
            the stop. None if preserve_partial_results was False or no
            results were available.

    Example:
        >>> response = StopExecutionResponse(
        ...     execution_id="exec_123",
        ...     status="stopped",
        ...     message="Execution stopped gracefully. 3 of 5 tasks completed.",
        ...     partial_results={
        ...         "completed_tasks": ["research", "analysis", "summary"],
        ...         "data": {"research_findings": [...]}
        ...     }
        ... )

    Note:
        The partial_results field structure depends on the execution type
        and what work was completed before stopping.
    """

    execution_id: str = Field(..., description="ID of the execution being stopped")
    status: str = Field(..., description="Current status of the execution")
    message: str = Field(..., description="Status message")

    @field_validator("partial_results", mode="before")
    @classmethod
    def _wrap_non_dict_results(cls, value: Any) -> Any:
        """Accept whatever the run actually produced.

        ``partial_results`` is filled from ``ExecutionHistory.result``, a JSON
        column that in practice holds a STRING — the run's final text. Typing it
        as a dict alone meant stopping any run that had produced output failed
        validation, so the stop reached the engine and then returned a 500. It
        only looked healthy when the run was stopped before producing anything.

        Non-dict values are wrapped rather than widened, so the shape stays
        consistent with ``result`` elsewhere in this API, which the executions
        route already coerces the same way.
        """
        if value is None or isinstance(value, dict):
            return value
        if isinstance(value, list):
            return {"items": value}
        if isinstance(value, bool):
            return {"success": value}
        return {"value": value}

    partial_results: Optional[Dict[str, Any]] = Field(
        None, description="Partial results if available"
    )


class ExecutionStatusResponse(BaseModel):
    """Response schema for execution status query.

    This schema provides comprehensive status information about an execution,
    including details about any ongoing or completed stop operations. It's
    used for monitoring execution progress and understanding the current
    state of potentially stopped executions.

    The response enables clients to:
    - Monitor execution lifecycle and current state
    - Track stop operation progress
    - Access stop operation metadata for debugging
    - Monitor task-level progress within the execution

    Attributes:
        execution_id: Unique identifier of the execution being queried.
        status: Current execution status (pending, running, completed, failed,
            stopping, stopped). Reflects the overall execution state.
        is_stopping: Flag indicating if a stop operation is currently in progress.
            True during graceful shutdown, False otherwise.
        stopped_at: Timestamp when the execution was stopped. None if execution
            completed normally or is still running.
        stop_reason: Human-readable reason provided when stop was requested.
            Useful for audit trails and debugging stopped executions.
        progress: Dictionary containing detailed progress information such as
            completed tasks, current task, completion percentage, etc.

    Example:
        >>> # Running execution
        >>> response = ExecutionStatusResponse(
        ...     execution_id="exec_123",
        ...     status="running",
        ...     is_stopping=False,
        ...     progress={
        ...         "total_tasks": 5,
        ...         "completed_tasks": 2,
        ...         "current_task": "data_analysis",
        ...         "percentage": 40
        ...     }
        ... )

        >>> # Stopped execution
        >>> stopped_response = ExecutionStatusResponse(
        ...     execution_id="exec_456",
        ...     status="stopped",
        ...     is_stopping=False,
        ...     stopped_at=datetime.utcnow(),
        ...     stop_reason="User requested cancellation",
        ...     progress={"completed_tasks": 3, "total_tasks": 7}
        ... )

    Note:
        The progress field structure may vary based on execution type
        (crew vs flow) and implementation details.
    """

    execution_id: str = Field(..., description="ID of the execution")
    status: str = Field(..., description="Current status of the execution")
    is_stopping: bool = Field(
        False, description="Whether execution is currently being stopped"
    )
    stopped_at: Optional[datetime] = Field(
        None, description="When the execution was stopped"
    )
    stop_reason: Optional[str] = Field(None, description="Reason for stopping")
    progress: Optional[Dict[str, Any]] = Field(
        None, description="Current progress information"
    )
