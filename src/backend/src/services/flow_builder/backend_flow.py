"""
Base BackendFlow class for handling flow execution.

Handles the creation and execution of CrewAI flows.
"""

import os
import uuid
from typing import (
    Any,
    Dict,
    Optional,
    Union,
    cast,
)

from src.core.logger import (
    LoggerManager,
)
from src.repositories.flow_repository import (
    FlowRepository,
)
from src.services.flow_builder.backend_flow_steps import (
    flow_result_value,
    log_method_outputs,
    merge_config_parts,
    merge_flow_config,
    start_method_names,
    unsaved_flow_data,
    with_cicd_artifacts,
)
from src.services.flow_builder.conversation.turn import (
    close_turn_async,
    is_conversational,
)
from src.services.flow_builder.exceptions import (
    FlowPausedForApprovalException,
)
from src.services.flow_builder.flow_run_inputs import (
    RUN_METADATA_INPUTS,
    kickoff_inputs,
    state_config,
    state_config_source,
)

# Import the refactored modules
from src.services.flow_builder.modules.flow_builder import (
    FlowBuilder,
)
from src.services.flow_builder.modules.skip_placeholder import (
    fail_on_skip_placeholder,
)
from src.services.flow_builder.runtime import Flow as CrewAIFlow
from src.utils.sensitive_data_utils import mask_sensitive_fields

# Initialize logger manager - use flow logger for flow execution
logger = LoggerManager.get_instance().flow

#: Re-exported: ``RUN_METADATA_INPUTS`` now lives in ``flow_run_inputs``.
__all__ = ["RUN_METADATA_INPUTS", "BackendFlow"]


def _extract_flow_uuid(engine_flow: Any) -> Optional[str]:
    """Extract CrewAI's flow state id — used as the checkpoint/resume ``flow_uuid``.

    CrewAI wraps flow state in a ``StateProxy`` whose ``id`` is NOT exposed as an
    attribute (``hasattr(state, 'id')`` is False) and which is not a ``dict``, so the
    naive ``getattr``/``isinstance`` checks miss it and ``flow_uuid`` comes back None —
    which means ``set_checkpoint_active`` never fires and no resumable checkpoint is
    recorded. Try ``model_dump()['id']``, subscript, then attribute access to cover
    StateProxy, dict, and plain pydantic states.
    """
    try:
        state = getattr(engine_flow, "state", None)
    except Exception:
        return None
    if state is None:
        return None

    sid = None
    # 1) Direct attribute — plain pydantic states / objects exposing .id.
    #    StateProxy raises AttributeError for 'id' (handled), so we fall through.
    try:
        sid = getattr(state, "id", None)
    except Exception:
        sid = None
    # 2) model_dump() — CrewAI StateProxy surfaces 'id' here, not as an attribute.
    if sid is None and hasattr(state, "model_dump"):
        try:
            sid = state.model_dump().get("id")
        except Exception:
            sid = None
    # 3) Subscript — dict-like / StateProxy.__getitem__.
    if sid is None:
        try:
            sid = state["id"]
        except Exception:
            sid = None
    return str(sid) if sid is not None else None


def _clear_request_session() -> None:
    """Clear the request-scoped session ContextVar before concurrent execution.

    CRITICAL: CrewAI's kickoff_async() runs all @start() methods via
    asyncio.gather(), meaning multiple starting-point coroutines execute
    concurrently. If they inherit the parent's _request_session, every call to
    routed_scoped_session() returns the SAME AsyncSession — which is NOT safe for
    concurrent coroutine use with PostgreSQL (Lakebase). By clearing the
    ContextVar, each @start()/@listen() method that needs DB access will create
    its own independent session via routed_scoped_session() → the router (which
    in this subprocess resolves to Lakebase, already activated by
    activate_lakebase_in_subprocess()).
    """
    try:
        from src.db.session import _request_session
    except ImportError as ctx_err:
        logger.warning("Could not clear _request_session ContextVar: %s", ctx_err)
        return
    _request_session.set(None)
    logger.info("Cleared _request_session ContextVar before concurrent kickoff")


class BackendFlow:
    """Base BackendFlow class for handling flow execution"""

    def __init__(
        self,
        job_id: Optional[str] = None,
        flow_id: Optional[Union[uuid.UUID, str]] = None,
        tracing: bool = False,
    ):
        """
        Initialize a new BackendFlow instance.

        Args:
            job_id: Optional job ID for tracking
            flow_id: Optional flow ID to load from database
            tracing: Enable MLflow tracing for this flow execution
        """
        self._job_id = job_id
        self._tracing_enabled = tracing

        # Handle flow_id conversion more safely
        if flow_id is None:
            self._flow_id = None
        elif isinstance(flow_id, uuid.UUID):
            self._flow_id = flow_id
        else:
            try:
                self._flow_id = uuid.UUID(flow_id)
            except (ValueError, AttributeError, TypeError) as exc:
                logger.error(f"Invalid flow_id format: {flow_id}")
                raise ValueError(f"Invalid flow_id format: {flow_id}") from exc

        self._flow_data: Optional[Dict[str, Any]] = None
        # Set when a turn was answered from state and no crew ran.
        self._state_answer: Optional[str] = None
        #: The outcome this turn selected, if narrowing chose one.
        self._turn_outcome: Optional[str] = None
        # Don't store API keys directly, just other configuration
        self._config: Dict[str, Any] = {}
        # Repository container
        self._repositories: Dict[str, Any] = {}
        logger.info(f"Initializing BackendFlow{' for job ' + job_id if job_id else ''}")

    @property
    def config(self) -> Dict[str, Any]:
        return self._config

    @config.setter
    def config(self, value: Dict[str, Any]) -> None:
        self._config = value

    @property
    def repositories(self) -> Dict[str, Any]:
        return self._repositories

    @repositories.setter
    def repositories(self, value: Dict[str, Any]) -> None:
        self._repositories = value

    async def load_flow(self, repository: Optional[FlowRepository] = None) -> Dict:
        """
        Load flow data from the database using repository if provided,
        otherwise get one from the factory.

        Args:
            repository: Optional FlowRepository instance

        Returns:
            Dictionary containing flow data
        """
        logger.info(f"Loading flow with ID: {self._flow_id}")

        if not self._flow_id:
            logger.error("No flow_id provided")
            raise ValueError("No flow_id provided")

        try:
            # Use provided repository or get one from the factory
            if repository:
                flow = await repository.get(self._flow_id)
            else:
                # Log error if no repository provided
                logger.error(f"No flow repository provided for flow_id {self._flow_id}")
                raise ValueError(
                    f"No flow repository provided for flow_id {self._flow_id}"
                )

            if not flow:
                logger.error(f"Flow with ID {self._flow_id} not found")
                raise ValueError(f"Flow with ID {self._flow_id} not found")

            self._flow_data = {
                "id": flow.id,
                "name": flow.name,
                "crew_id": flow.crew_id,
                "nodes": flow.nodes,
                "edges": flow.edges,
                "flow_config": flow.flow_config,
            }
            logger.info(f"Successfully loaded flow: {flow.name}")
            logger.info(
                f"Flow configuration: {mask_sensitive_fields(flow.flow_config)}"
            )
            return self._flow_data
        except Exception as e:
            logger.error(f"Error loading flow data: {e}", exc_info=True)
            raise

    async def flow(self) -> CrewAIFlow:
        """Creates and returns a CrewAI Flow instance based on the loaded flow configuration"""
        logger.info("Creating the flow")

        # CRITICAL: Set group context for multi-tenant isolation before ANY LLM calls
        # CRITICAL: Set group context for multi-tenant isolation before ANY LLM calls
        group_context = self._config.get("group_context")
        if group_context:
            try:
                from src.utils.user_context import UserContext

                UserContext.set_group_context(group_context)
                logger.info(
                    "Set group context for flow execution: %s",
                    getattr(group_context, "primary_group_id", "unknown"),
                )
            except Exception as e:
                logger.warning("Could not set group context: %s", e)

        if not self._flow_data:
            # An unsaved flow runs from its config; a saved one loads from the database.
            self._flow_data = unsaved_flow_data(self._flow_id, self._config, "[flow] ")
            if self._flow_data is None:
                await self.load_flow(repository=self._repositories.get("flow"))

        if not self._flow_data:
            logger.error("Flow data could not be loaded")
            raise ValueError("Flow data could not be loaded")

        try:
            # Initialize callbacks for this flow execution
            self._init_callbacks()

            # Extract checkpoint resume parameters from config
            resume_from_flow_uuid = self._config.get("resume_from_flow_uuid")
            resume_from_crew_sequence = self._config.get("resume_from_crew_sequence")
            resume_from_execution_id = self._config.get("resume_from_execution_id")
            if resume_from_flow_uuid:
                logger.info(f"Resuming flow from checkpoint: {resume_from_flow_uuid}")
                if resume_from_crew_sequence is not None:
                    logger.info(
                        f"Resuming from crew sequence: {resume_from_crew_sequence} (will skip crews up to this sequence)"
                    )
                if resume_from_execution_id is not None:
                    logger.info(
                        f"Resume from execution ID: {resume_from_execution_id} (will query traces for checkpoint data)"
                    )

            # Build the flow using the FlowBuilder module
            dynamic_flow: CrewAIFlow = await FlowBuilder.build_flow(
                flow_data=self._flow_data,
                repositories=self._repositories,
                callbacks=self._config.get("callbacks", {}),
                group_context=self._config.get("group_context"),
                restore_uuid=resume_from_flow_uuid,
                resume_from_crew_sequence=resume_from_crew_sequence,
                resume_from_execution_id=resume_from_execution_id,
                user_token=self._config.get("user_token"),
                group_id=self._config.get("group_id"),
            )

            logger.info("Flow created successfully")
            return dynamic_flow

        except Exception as e:
            logger.error(f"Error creating flow: {e}", exc_info=True)
            raise ValueError(f"Failed to create flow: {str(e)}") from e

    def _init_callbacks(self) -> None:
        """
        Initialize callbacks for flow execution.

        Note: For flows, we don't use JobOutputCallback (async) like regular crews.
        Instead, we rely on:
        1. The OTel event bridge for execution traces (registered in the subprocess)
        2. Synchronous step_callback and task_callback set on each Crew instance
        """
        # Set group context in UserContext for multi-tenant isolation
        # Set group context in UserContext for multi-tenant isolation
        group_context = self._config.get("group_context")
        if group_context:
            try:
                from src.utils.user_context import UserContext

                UserContext.set_group_context(group_context)
                logger.info("Set group context for flow execution callbacks")
            except Exception as e:
                logger.warning("Could not set group context in _init_callbacks: %s", e)

        # For flows, we only need minimal callback setup with job_id and flow_id
        # The actual logging/tracing is handled by:
        # 1. LogWriterTask + the OTel event bridge (initialized in subprocess)
        # 2. Synchronous callbacks set on each Crew instance in flow methods
        flow_id_for_callbacks = str(self._flow_id) if self._flow_id else None
        self._config["callbacks"] = {
            "review_feedback": self._config.get("review_feedback"),
            "handlers": [],  # No async handlers for flows
            "job_id": self._job_id,  # Pass job_id directly for sync callbacks
            "flow_id": flow_id_for_callbacks,  # Pass flow_id for HITL webhooks
            "start_trace_writer": True,  # Signal to start trace writer in subprocess
        }
        logger.info(
            f"Initialized flow callbacks with job_id={self._job_id}, flow_id={self._flow_id} (type: {type(self._flow_id).__name__})"
        )
        logger.info(
            f"Callbacks dict flow_id: {flow_id_for_callbacks} (type: {type(flow_id_for_callbacks).__name__ if flow_id_for_callbacks else 'None'})"
        )

    def _state_config_source(self) -> Dict[str, object]:
        """The flow's whole config, from wherever this run carries it."""
        return state_config_source(getattr(self, "_flow_data", None), self._config)

    def _state_config(self) -> Dict[str, object]:
        """The flow's declared state block (see ``flow_run_inputs.state_config``).

        `getattr` rather than direct access: this runs on the config path,
        which is reachable before `load_flow` has populated `_flow_data`.
        """
        return state_config(getattr(self, "_flow_data", None), self._config)

    def _kickoff_inputs(self) -> Dict[str, object]:
        """What this run passes into flow state (see ``flow_run_inputs``)."""
        return kickoff_inputs(self._config, getattr(self, "_flow_data", None))

    async def _plan_turn(self, engine_flow: Any) -> Optional[str]:
        """Decide what this turn does. Returns an answer when nothing needs to run.

        Three outcomes, and the third is the point: a turn asking ABOUT work
        already done is answered from state and no crew executes. The material
        is in memory, put there by crews already paid for, and re-running one to
        retell it is both slower and worse — a fresh run gathers again and may
        not find the same things.
        """
        await self._narrow_to_outcome(engine_flow)
        return getattr(self, "_state_answer", None)

    async def _narrow_to_outcome(self, engine_flow: Any) -> None:
        """Run only what produces what THIS turn asked for.

        A conversational flow is asked for different things on different turns.
        Running the whole graph every time re-does work the conversation already
        has — and produces artefacts nobody asked for. So the turn picks an OUTCOME
        (what to produce) and the runtime narrows to the methods that produce it;
        the reuse layer then covers the material upstream.

        Distinct from a ROUTER, which is unchanged: a router decides which branch
        the DATA implies, during execution. This decides what the TURN wants,
        before it. Silent on every failure — no outcome, no model, an unreachable
        target — and the flow runs exactly as it does today.
        """
        if not is_conversational(self._state_config()):
            return
        question = self._config.get("user_message")
        if not question:
            return
        try:
            from src.services.flow_builder.conversation.outcomes import (
                build_registry,
                select_outcome,
                trigger_for,
            )

            flow_config = self._state_config_source()
            state = getattr(engine_flow, "state", None)
            choice = await select_outcome(
                str(question),
                flow_config,
                self._config.get("group_context"),
                self._config.get("model"),
                # The conversation, so a fragment can be matched. "and for
                # Germany?" names no outcome on its own and would otherwise
                # decline into running the whole flow.
                getattr(state, "messages", None),
            )

            # Nothing to run: the turn is about work already done.
            if choice.answer_from_state:
                from src.services.flow_builder.conversation.retrieval import (
                    answer_from_state,
                )

                answer = await answer_from_state(
                    str(question), state, self._config.get("model")
                )
                if answer:
                    self._state_answer = answer
                    logger.info(f"[flow-outcome] no crew needed: {choice.reason}")
                    return
                # Could not answer from what is there after all — run the flow
                # rather than return nothing.
                logger.info(
                    "[flow-outcome] state could not answer the turn; running the flow"
                )
                return

            outcome, confidence, reason = (
                choice.outcome,
                choice.confidence,
                choice.reason,
            )
            if not outcome:
                logger.info(f"[flow-outcome] running the whole flow: {reason}")
                return

            registry = build_registry(
                getattr(engine_flow, "_kasal_method_crews", {}) or {},
                getattr(engine_flow, "_kasal_crew_identities", {}) or {},
            )
            method = trigger_for(registry, outcome)
            targets = {method} if method else set()
            # On the flow OBJECT, not in state. `_plan_turn` runs before
            # `kickoff_async`, and kickoff restores the checkpoint over the
            # state — `_restore_state` writes back every stored channel, which
            # is what makes a crew's output survive and also means anything
            # written here is replaced by the PREVIOUS turn's value. Reuse asks
            # which crew this turn selected; reading it from state gave it the
            # last turn's answer, so it protected the wrong crew and re-ran the
            # material it should have reused.
            engine_flow._kasal_selected_outcome = outcome
            # And into state through the INPUTS, which kickoff merges AFTER the
            # restore — so the `last_outcome` channel a condition or the next
            # turn reads is finally this turn's choice rather than the last
            # one's. It has been wrong since the channel was added.
            self._turn_outcome = outcome

            if engine_flow.narrow_to(targets):
                logger.info(
                    f"[flow-outcome] this turn produces '{outcome}' "
                    f"(confidence {confidence:.2f}): {reason}"
                )
            else:
                logger.info(
                    f"[flow-outcome] '{outcome}' is not reachable in this graph; "
                    "running the whole flow"
                )
        except Exception as exc:  # noqa: BLE001 — narrowing is an optimisation
            logger.warning(f"[flow-outcome] narrowing skipped: {exc}")

    async def _close_turn(self, engine_flow: Any, result: Any) -> None:
        """End a conversational turn on the state the next one will restore.

        A turn does not end at its last method: the answer has to be recorded
        and the history bounded, and both happen AFTER the graph finishes — so
        the checkpoint written during the run does not have them. Hence the
        explicit save.

        Silent for a non-conversational flow, which is every flow today.
        """
        if not is_conversational(self._state_config()):
            return
        state = getattr(engine_flow, "state", None)
        if state is None or not hasattr(state, "merge"):
            return
        try:
            await close_turn_async(state, result, self._config.get("model"))
            engine_flow.save_checkpoint("turn_end")
        except Exception as exc:  # noqa: BLE001 — a bookkeeping failure must
            # not fail a turn the user already got an answer from.
            logger.warning(f"[flow-thread] could not close turn: {exc}")

    async def _start_trace_writer(self) -> None:
        """Start the trace writer when tracing is on; a failure does not stop the run."""
        callbacks = self._config.get("callbacks", {})
        if not (self._tracing_enabled or callbacks.get("start_trace_writer", False)):
            return
        try:
            from src.services.execution.logs.writer_task import LogWriterTask

            await LogWriterTask.ensure_writer_started()
            logger.info("Successfully started trace writer for event processing")
        except Exception as e:
            logger.warning("Error starting trace writer: %s", e, exc_info=True)

    def _failure(self, error: str) -> dict[str, object]:
        return {"success": False, "error": error, "flow_id": self._flow_id}

    async def _ensure_flow_data(
        self, where: str, log_prefix: str
    ) -> Optional[dict[str, object]]:
        """Load the flow's data if needed: ``None`` when ready, else the failure."""
        if self._flow_data:
            return None
        unsaved = unsaved_flow_data(self._flow_id, self._config, log_prefix)
        if unsaved is not None:
            self._flow_data = unsaved
            return None
        try:
            await self.load_flow(repository=self._repositories.get("flow"))
            logger.info("Successfully loaded flow data during %s", where)
        except Exception as e:
            logger.error(
                "Error loading flow data during %s: %s", where, e, exc_info=True
            )
            return self._failure(f"Failed to load flow data: {str(e)}")
        return None

    async def _engine_flow(self, created: str) -> Union[CrewAIFlow, dict[str, object]]:
        """The engine flow instance, or the failure outcome that stopped it being built."""
        try:
            engine_flow = await self.flow()
        except Exception as e:
            logger.error("Error creating CrewAI flow: %s", e, exc_info=True)
            return self._failure(f"Failed to create CrewAI flow: {str(e)}")
        logger.info(created)
        return engine_flow

    async def _run_turn(
        self,
        engine_flow: CrewAIFlow,
        kickoff_inputs: dict[str, object],
        state_answer: Optional[str],
    ) -> object:
        """Kick the flow off with its inputs, unless state already answered the turn."""
        if state_answer is not None:
            await self._close_turn(engine_flow, state_answer)
            return state_answer
        if kickoff_inputs:
            logger.info("Passing %s to kickoff_async", sorted(kickoff_inputs))
            return await engine_flow.kickoff_async(inputs=kickoff_inputs)
        return await engine_flow.kickoff_async()

    def _checkpoint_uuid(self, engine_flow: CrewAIFlow) -> Optional[str]:
        """The flow state id (CrewAI's ``@persist`` identifier) for checkpoint resume."""
        flow_uuid = _extract_flow_uuid(engine_flow)
        if flow_uuid:
            logger.info("Extracted flow_uuid (state.id) for checkpoint: %s", flow_uuid)
        else:
            logger.warning("Could not extract flow_uuid from flow state for checkpoint")
        return flow_uuid

    async def kickoff_async(self) -> Dict[str, Any]:
        """
        Async version of kickoff for better performance.
        Uses CrewAI's native kickoff_async() when available.
        """
        logger.info("Kicking off async flow execution for job %s", self._job_id)
        # CRITICAL: Set group context for multi-tenant isolation before ANY operations
        group_context = self._config.get("group_context")
        if group_context:
            try:
                from src.utils.user_context import UserContext

                UserContext.set_group_context(group_context)
                logger.info(
                    "Set group context for kickoff_async: %s",
                    getattr(group_context, "primary_group_id", "unknown"),
                )
            except Exception as e:
                logger.warning("Could not set group context in kickoff_async: %s", e)
        try:
            await self._start_trace_writer()
            failure = await self._ensure_flow_data("kickoff_async", "[kickoff_async] ")
            if failure is not None:
                return failure
            # Config data wins over the stored flow (the frontend has the latest).
            merge_config_parts(cast(Dict[str, Any], self._flow_data), self._config)
            engine_flow = await self._engine_flow(
                "Successfully created the flow instance for async execution"
            )
            if isinstance(engine_flow, dict):
                return engine_flow
            try:
                return await self._execute_async(engine_flow)
            except FlowPausedForApprovalException:
                # Re-raise HITL pause exception so it's handled by flow_runner_service
                logger.info(
                    "Re-raising FlowPausedForApprovalException from inner handler"
                )
                raise
            except Exception as exec_error:
                logger.error(
                    "Error during async flow execution: %s", exec_error, exc_info=True
                )
                return self._failure(str(exec_error))
        except FlowPausedForApprovalException:
            # Re-raise HITL pause exception so it's handled by flow_runner_service
            logger.info("Re-raising FlowPausedForApprovalException from outer handler")
            raise
        except Exception as e:
            logger.error("Error during flow kickoff_async: %s", e, exc_info=True)
            return self._failure(str(e))

    async def _execute_async(self, engine_flow: CrewAIFlow) -> dict[str, object]:
        """Run the built flow for ``kickoff_async`` and shape its outcome."""
        logger.info("Starting async flow execution")
        logger.info("Flow instance type: %s", type(engine_flow))
        logger.info("Flow has kickoff_async: %s", hasattr(engine_flow, "kickoff_async"))
        if hasattr(engine_flow, "kickoff_async"):
            logger.info("Using CrewAI's native kickoff_async method")
            logger.info("About to call kickoff_async() on flow instance")
            # The run's inputs, plus the checkpoint id when resuming.
            # The engine loads persisted state when 'id' is present.
            kickoff_inputs = self._kickoff_inputs()
            state_answer = await self._plan_turn(engine_flow)
            # Planning decides the outcome; the inputs path is what puts
            # it into state, because that merge happens after the
            # checkpoint restore (see _narrow_to_outcome).
            if getattr(self, "_turn_outcome", None):
                kickoff_inputs["last_outcome"] = self._turn_outcome
            result = await self._run_turn(engine_flow, kickoff_inputs, state_answer)
            logger.info("kickoff_async() returned: %s", type(result))
            await self._close_turn(engine_flow, result)
            log_method_outputs(engine_flow)
        else:
            result = self._kickoff_sync(engine_flow)

        logger.info("Flow executed successfully via kickoff_async")
        logger.info("Processing flow result, type: %s", type(result))
        result_value = flow_result_value(result)
        logger.info("Flow result processed, type: %s", type(result_value))
        result_value = with_cicd_artifacts(engine_flow, result_value)
        return {
            "success": True,
            "result": result_value,
            "flow_id": self._flow_id,
            # CrewAI state.id for checkpoint resume
            "flow_uuid": self._checkpoint_uuid(engine_flow),
        }

    def _kickoff_sync(self, engine_flow: CrewAIFlow) -> object:
        """The synchronous ``kickoff()``, for an engine flow without kickoff_async."""
        logger.info("kickoff_async not available, using synchronous kickoff")
        logger.info("About to call kickoff() on flow instance")
        # CRITICAL: Pass restore_uuid as 'id' in inputs for checkpoint resume
        resume_from_flow_uuid = self._config.get("resume_from_flow_uuid")
        if resume_from_flow_uuid:
            logger.info(
                "Passing id=%s to kickoff for checkpoint resume", resume_from_flow_uuid
            )
            result = engine_flow.kickoff(inputs={"id": resume_from_flow_uuid})
        else:
            result = engine_flow.kickoff()
        logger.info("kickoff() returned: %s", type(result))
        return result

    async def kickoff(self) -> Dict[str, Any]:
        """Execute the flow and return the result"""
        logger.info("Kicking off flow execution for job %s", self._job_id)
        # CRITICAL: Set group context for multi-tenant isolation before ANY operations
        group_context = self._config.get("group_context")
        if group_context:
            try:
                from src.utils.user_context import UserContext

                UserContext.set_group_context(group_context)
                logger.info(
                    "Set group context for kickoff: %s",
                    getattr(group_context, "primary_group_id", "unknown"),
                )
            except Exception as e:
                logger.warning("Could not set group context in kickoff: %s", e)
        try:
            # Continue execution even if trace writer fails
            await self._start_trace_writer()
            # Make sure we have flow data loaded
            failure = await self._ensure_flow_data("kickoff", "")
            if failure is not None:
                return failure
            # CRITICAL: If config has an updated flow_config (with startingPoints), use it
            merge_flow_config(cast(Dict[str, Any], self._flow_data), self._config)
            engine_flow = await self._engine_flow(
                "Successfully created the flow instance"
            )
            if isinstance(engine_flow, dict):
                return engine_flow
            return await self._execute(engine_flow)
        except FlowPausedForApprovalException:
            # Re-raise HITL pause exception so it's handled by flow_runner_service
            logger.info("Re-raising FlowPausedForApprovalException for proper handling")
            raise
        except Exception as e:
            logger.error("Error during flow kickoff: %s", e, exc_info=True)
            return self._failure(str(e))

    async def _execute(self, engine_flow: CrewAIFlow) -> dict[str, object]:
        """Run the built flow for ``kickoff`` and shape its outcome."""
        # Execute the flow asynchronously - find start methods
        logger.info("=" * 100)
        logger.info("STARTING FLOW EXECUTION - Looking for start methods")
        logger.info("=" * 100)
        if not start_method_names(engine_flow):
            logger.error("❌ NO START METHODS FOUND! Flow cannot execute.")
            logger.error(
                "This usually means FlowBuilder._create_dynamic_flow() didn't create start methods properly"
            )
            return self._failure(
                "No start methods found in flow. Check flow configuration and startingPoints."
            )

        # Execute the flow using CrewAI's kickoff mechanism
        # Use kickoff_async() for async flow execution
        # Do NOT call start methods directly - this bypasses the event system!
        logger.info(
            "Calling flow.kickoff_async() to execute the flow with proper event handling"
        )
        _clear_request_session()
        try:
            # THE SECOND call site. Both branches are live — which one runs
            # depends on how the flow was loaded — so a fix applied to one
            # ships and appears not to work.
            kickoff_inputs = self._kickoff_inputs()
            state_answer = await self._plan_turn(engine_flow)
            flow_result = await self._run_turn(
                engine_flow, kickoff_inputs, state_answer
            )
            logger.info(
                "Flow kickoff_async completed, result type: %s", type(flow_result)
            )
            await self._close_turn(engine_flow, flow_result)
            log_method_outputs(engine_flow)
        except Exception as flow_error:
            logger.error(
                "Error during flow kickoff_async: %s", flow_error, exc_info=True
            )
            raise

        # Process flow result the same way as crew results
        # Extract raw content directly without wrapping in flow_output
        if flow_result is None:
            logger.warning("Flow kickoff_async returned None")
        try:
            processed_result = flow_result_value(flow_result)
        except Exception as conv_error:
            logger.error("Error processing flow result: %s", conv_error, exc_info=True)
            # Use string representation as fallback
            processed_result = str(flow_result) if flow_result else None

        outcome = {
            "success": True,
            "result": processed_result,
            "flow_id": self._flow_id,
            # CrewAI state.id for checkpoint resume
            "flow_uuid": self._checkpoint_uuid(engine_flow),
        }
        return fail_on_skip_placeholder(outcome)

    async def plot(self, filename: str = "flow_diagram") -> Optional[str]:
        """
        Generate flow visualization using CrewAI's plot functionality.

        Args:
            filename: Name of the output file (without extension)

        Returns:
            Path to the generated visualization file, or None if plot is not available
        """
        logger.info(f"Generating flow visualization: {filename}")

        try:
            # Create the CrewAI flow instance
            engine_flow = await self.flow()

            # Check if plot method is available
            if hasattr(engine_flow, "plot"):
                logger.info("Using CrewAI's native plot method")
                output_path = os.path.join(".", filename)
                engine_flow.plot(filename=output_path)
                logger.info(f"Flow visualization saved to: {output_path}")
                return output_path
            else:
                logger.warning("CrewAI flow does not support plot() method")
                return None

        except Exception as e:
            logger.error(f"Error generating flow visualization: {e}", exc_info=True)
            return None
