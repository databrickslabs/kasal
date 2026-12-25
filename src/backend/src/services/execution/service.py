"""Execution service for managing AI agent workflow executions.

This module provides the core service layer for managing execution operations
in the AI agent system. It handles flow execution, status tracking, and
coordination between different execution engines.

Key Features:
    - Asynchronous flow execution with job tracking
    - Integration with CrewAI execution engine
    - Automatic execution name generation
    - Status monitoring and error handling

The service acts as the main orchestrator for all execution-related operations,
delegating specific tasks to specialized services while maintaining a unified
interface for the API layer.

Example:
    >>> service = ExecutionService()
    >>> result = await service.execute_flow(
    ...     flow_id=flow_uuid,
    ...     job_id="job_123",
    ...     config={"timeout": 300}
    ... )
"""

import asyncio
import logging
import uuid
from datetime import datetime
from typing import Any, Dict, List, Optional, cast

from sqlalchemy.ext.asyncio import AsyncSession

from src.core.exceptions import KasalError
from src.core.logger import LoggerManager
from src.models.execution_history import ExecutionHistory
from src.schemas.execution import (
    CrewConfig,
    ExecutionNameGenerationRequest,
    ExecutionStatus,
)
from src.services.execution import (
    run_dispatch,
    run_launch,
    run_reads,
    run_resume,
    run_stop,
)
from src.services.execution.config import run_freeze
from src.services.execution.flow_name_inputs import extract_flow_name_inputs
from src.services.execution.kasal_service import KasalExecutionService
from src.services.execution.naming import ExecutionNameService
from src.services.execution.run_launch import derive_placeholder_run_name
from src.services.execution.run_records import RunRecordService
from src.services.execution.serialization import sanitize_for_database
from src.services.execution.status import ExecutionStatusService
from src.services.execution.stored_inputs import mask_run_inputs
from src.utils.user_context import GroupContext

logger = logging.getLogger(__name__)
crew_logger = LoggerManager.get_instance().crew
exec_logger = LoggerManager.get_instance().crew


class ExecutionService(RunRecordService):
    """High-level service for orchestrating AI agent workflow executions.

    This service provides the main interface for executing flows, managing
    execution lifecycles, and coordinating between different execution engines.
    It tracks active executions across the system.

    Attributes:
        executions: Class-level dictionary tracking all active executions
        execution_name_service: Service for generating descriptive execution names
        kasal_execution_service: Service for CrewAI-specific execution logic

    Note:
        The service uses class-level attributes for shared state across instances,
        enabling centralized execution tracking in a multi-threaded environment.
    """

    def __init__(self, session: Optional[AsyncSession] = None) -> None:
        """Initialize the ExecutionService with required dependencies.

        Args:
            session: Optional database session for repository operations.
                     If provided, repositories will use this session instead
                     of creating their own.

        Sets up the execution name service for generating descriptive names
        and the CrewAI execution service for handling CrewAI-specific operations.

        Note:
            Uses factory methods to ensure proper configuration of dependent services.
        """
        # Record accessors, the run registry and the session live on the base.
        super().__init__(session)

        # Use factory method to create properly configured ExecutionNameService
        self.execution_name_service = ExecutionNameService.create(session)
        # Create a KasalExecutionService instance for all execution operations
        self.kasal_execution_service = KasalExecutionService()

    def _mask_inputs_sensitive_data(self, inputs: Dict[str, Any]) -> Dict[str, Any]:
        """Execution inputs as the API returns them and the run row stores them.

        One rule for every launch path: see ``stored_inputs.mask_run_inputs``.
        """
        return mask_run_inputs(inputs)

    async def execute_flow(
        self,
        flow_id: Optional[uuid.UUID] = None,
        nodes: Optional[List[Dict[str, Any]]] = None,
        edges: Optional[List[Dict[str, Any]]] = None,
        job_id: Optional[str] = None,
        config: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        """Execute a flow asynchronously with job tracking.

        Orchestrates the execution of either a saved flow (by ID) or a dynamic
        flow (by nodes/edges). Generates a job ID if not provided and delegates
        to the CrewAI execution service for actual processing.

        Args:
            flow_id: Optional UUID of a saved flow to execute. If provided,
                the flow definition will be loaded from storage.
            nodes: Optional list of node definitions for dynamic flow execution.
                Each node represents an agent or task in the workflow.
            edges: Optional list of edge definitions connecting nodes.
                Defines the execution order and dependencies.
            job_id: Optional unique identifier for tracking this execution.
                Auto-generated if not provided.
            config: Optional configuration dictionary with execution parameters
                such as timeout, retry settings, or environment variables.

        Returns:
            Dictionary containing execution result with keys:
                - job_id: The execution job identifier
                - status: Current execution status
                - result: Execution output (when completed)
                - error: Error details (if failed)

        Raises:
            HTTPException: Re-raised from underlying services for HTTP errors
            HTTPException(500): For unexpected errors during execution

        Example:
            >>> result = await service.execute_flow(
            ...     flow_id=uuid.UUID("123e4567-e89b-12d3-a456-426614174000"),
            ...     config={"timeout": 300, "max_retries": 3}
            ... )
        """
        logger.info(f"Executing flow with ID: {flow_id}, job_id: {job_id}")

        try:
            # If no job_id is provided, generate a random UUID
            if not job_id:
                job_id = str(uuid.uuid4())
                logger.info(f"Generated random job_id: {job_id}")

            # Prepare the execution config
            execution_config = config or {}

            # Delegate to KasalExecutionService for flow execution
            logger.info("Delegating flow execution to KasalExecutionService")
            result = await self.kasal_execution_service.run_flow_execution(
                flow_id=str(flow_id) if flow_id else None,
                nodes=nodes,
                edges=edges,
                job_id=job_id,
                config=execution_config,
            )
            logger.info(f"Flow execution started successfully: {result}")
            return result
        except KasalError:
            # Re-raise Kasal exceptions
            raise
        except Exception as e:
            # Logged with its trace; the client gets the job id to quote.
            logger.exception("Unexpected error in execute_flow (job %s)", job_id)
            raise KasalError(f"Unexpected error in execute_flow (job {job_id})") from e

    async def get_executions_by_flow(self, flow_id: uuid.UUID) -> Dict[str, Any]:
        """
        Get all executions for a specific flow

        Args:
            flow_id: ID of the flow to get executions for

        Returns:
            Dictionary with execution details
        """
        try:
            return await self.kasal_execution_service.get_flow_executions_by_flow(
                str(flow_id)
            )
        except Exception as e:
            logger.exception("Error getting executions of flow %s", flow_id)
            raise KasalError(detail="Error getting executions") from e

    @staticmethod
    async def create_run_record(
        session: AsyncSession,
        *,
        job_id: str,
        run_name: str,
        inputs: Dict[str, Any],
        execution_type: str,
        group_id: Optional[str] = None,
        group_email: Optional[str] = None,
        flow_id: Optional[Any] = None,
        crew_id: Optional[Any] = None,
        status: Optional[str] = None,
        trigger_type: Optional[str] = None,
        created_at: Optional[datetime] = None,
        commit: bool = True,
    ) -> ExecutionHistory:
        """Create the ``executionhistory`` row for a run that is about to start.

        The harness decision is a launch-time decision, so it is made HERE, on the
        caller's session, and then handed to ``RunRecordService.insert_run_record``
        which only writes. Same arguments and behaviour as before the split; see
        that method for the session and commit rules.
        """
        from src.services.execution.harness_choice import resolve_run_harness

        harness = (await resolve_run_harness(session)).value
        return await RunRecordService.insert_run_record(
            session,
            job_id=job_id,
            run_name=run_name,
            inputs=inputs,
            execution_type=execution_type,
            group_id=group_id,
            group_email=group_email,
            flow_id=flow_id,
            crew_id=crew_id,
            status=status,
            trigger_type=trigger_type,
            created_at=created_at,
            commit=commit,
            harness=harness,
        )

    @staticmethod
    def _derive_placeholder_run_name(
        agents_yaml: Dict[str, Any], tasks_yaml: Dict[str, Any]
    ) -> str:
        """Instant, deterministic run name used until the LLM rename lands.

        The rule itself lives in ``run_launch.derive_placeholder_run_name``.
        """
        return derive_placeholder_run_name(agents_yaml, tasks_yaml)

    @staticmethod
    async def _generate_run_name_async(
        execution_id: str,
        agents_yaml: Dict[str, Any],
        tasks_yaml: Dict[str, Any],
        model: Optional[str],
        group_context: Optional[GroupContext] = None,
    ) -> None:
        """Generate the descriptive run name OFF the critical path and apply it.

        The naming completion used to be awaited inline in create_execution,
        adding a full LLM roundtrip (1-10+s on reasoning models) before every
        run could start. The run starts under a placeholder instead; this task
        renames it in the DB and the in-memory registry when the LLM returns.
        Failures are non-fatal — the placeholder simply remains.
        """
        try:
            name_service = ExecutionNameService.create(None)
            request = ExecutionNameGenerationRequest(
                agents_yaml=agents_yaml, tasks_yaml=tasks_yaml, model=model
            )
            response = await name_service.generate_execution_name(
                request, group_context
            )
            new_name = (response.name or "").strip()
            if not new_name:
                return

            from src.services.execution.status import ExecutionStatusService

            await ExecutionStatusService.update_run_name(execution_id, new_name)

            # Keep the in-memory fallback (used when the DB row is missing)
            # consistent with the renamed record.
            mem_entry = ExecutionService.executions.get(execution_id)
            if mem_entry is not None:
                mem_entry["run_name"] = new_name
        except Exception as e:
            crew_logger.warning(
                "[ExecutionService] Deferred run-name generation failed for %s "
                "(placeholder name kept): %s",
                execution_id,
                e,
                exc_info=True,
            )

    @staticmethod
    def sanitize_for_database(data: Dict[str, Any]) -> Dict[str, Any]:
        """Compatibility facade for execution payload serialization."""
        return sanitize_for_database(data)

    @staticmethod
    async def run_crew_execution(
        execution_id: str,
        config: CrewConfig,
        execution_type: str = "crew",
        group_context: Optional[GroupContext] = None,
        session: Optional[AsyncSession] = None,
    ) -> Dict[str, Any]:
        """
        Run a crew execution with the provided configuration.

        Args:
            execution_id: Unique identifier for the execution
            config: Configuration for the execution
            execution_type: Type of execution (crew, flow)

        Returns:
            Dictionary with execution result
        """
        # Create a dedicated logger for execution-specific logging
        # Use flow logger for flow executions, crew logger for crew executions
        if execution_type and execution_type.lower() == "flow":
            exec_logger = LoggerManager.get_instance().flow
        else:
            exec_logger = LoggerManager.get_instance().crew

        exec_logger.info(
            "[run_crew_execution] Starting %s execution for execution_id: %s",
            execution_type,
            execution_id,
        )

        try:
            # Execution is already created with RUNNING status, no need to update to PREPARING
            exec_logger.info(
                "[run_crew_execution] Execution %s already has RUNNING status from creation",
                execution_id,
            )

            # Create an instance of KasalExecutionService
            crew_execution_service = KasalExecutionService()
            # The engine is chosen by execution_type (see run_dispatch).
            return await run_dispatch.dispatch_run(
                crew_execution_service,
                execution_id,
                config,
                execution_type,
                group_context,
                session,
                exec_logger,
            )

        except Exception as e:
            exec_logger.exception(
                "[run_crew_execution] Error during initiation of %s execution %s: %s",
                execution_type,
                execution_id,
                str(e),
            )
            # Attempt to update status to FAILED using ExecutionStatusService
            try:
                exec_logger.error(
                    "[run_crew_execution] Attempting to update status to FAILED for "
                    "execution_id: %s due to error.",
                    execution_id,
                )
                await ExecutionStatusService.update_status(
                    job_id=execution_id,
                    status="failed",
                    message=f"Failed during initiation: {str(e)}",
                )
                exec_logger.info(
                    "[run_crew_execution] Successfully updated status to FAILED for "
                    "execution_id: %s.",
                    execution_id,
                )
            except Exception as update_err:
                exec_logger.critical(
                    "[run_crew_execution] CRITICAL: Failed to update status to FAILED "
                    "for execution_id: %s after initiation error: %s",
                    execution_id,
                    update_err,
                    exc_info=True,
                )

            raise  # Re-raise the original exception

    @staticmethod
    async def _update_execution_status(
        execution_id: str, status: str, result: Optional[Dict[str, Any]] = None
    ) -> None:
        """
        Update execution status in the database.

        Args:
            execution_id: String ID of the execution
            status: New status for the execution
            result: Optional result data
        """
        try:
            # Use ExecutionStatusService to update status
            from src.services.execution.status import ExecutionStatusService

            # Sanitize result for database storage if needed
            update_data: Dict[str, Any] = {"status": status}
            if result:
                update_data["result"] = ExecutionService.sanitize_for_database(result)

            # Update execution status using the service
            # No need to use create_and_run_loop here since execute_db_operation_smart
            # already handles event loop isolation
            success = await ExecutionStatusService.update_status(
                job_id=execution_id,
                status=status,
                message=f"Status updated to {status}",
                result=result,
            )

            if not success:
                exec_logger.error(
                    f"Failed to update execution {execution_id} status to {status}"
                )
            else:
                exec_logger.info(f"Updated execution {execution_id} status to {status}")
                # Clean up in-memory entry once terminal status is persisted to DB
                terminal_statuses = {
                    ExecutionStatus.COMPLETED.value,
                    ExecutionStatus.FAILED.value,
                    ExecutionStatus.STOPPED.value,
                    ExecutionStatus.CANCELLED.value,
                    ExecutionStatus.REJECTED.value,
                }
                if status in terminal_statuses:
                    ExecutionService.executions.pop(execution_id, None)
                    exec_logger.debug(
                        f"Cleaned up in-memory execution entry for {execution_id}"
                    )

        except Exception as e:
            exec_logger.exception("Error updating execution status: %s", e)

    async def list_executions(
        self,
        group_ids: Optional[List[str]] = None,
        user_email: Optional[str] = None,
        limit: int = 50,
        offset: int = 0,
        include_payload: bool = False,
    ) -> List[Dict[str, Any]]:
        """
        List executions from both database and in-memory storage with group and user filtering.

        Args:
            group_ids: List of group IDs for filtering
            user_email: User email for user-level filtering
            limit: Maximum number of executions to return
            offset: Number of executions to skip
            include_payload: Also return each run's full ``result``, masked
                ``inputs`` and ``agents_yaml``/``tasks_yaml``. Off by default:
                list rows are summaries with a ``result_preview`` (see
                ``services/execution/listing.py``).

        Returns:
            List of execution data dictionaries
        """
        return await run_reads.list_runs(
            self.session,
            self.executions,
            group_ids,
            user_email,
            limit,
            offset,
            include_payload,
        )

    async def get_execution_status(
        self, execution_id: str, group_ids: Optional[List[str]] = None
    ) -> Optional[Dict[str, Any]]:
        """
        Get the current status of an execution from the database with group filtering.

        Args:
            execution_id: String ID of the execution
            group_ids: List of group IDs for filtering

        Returns:
            Dictionary with execution status information or None if not found
        """
        return await run_reads.read_status(
            self.session, self.executions, execution_id, group_ids
        )

    async def get_execution_status_detail(
        self, execution_id: str, group_ids: Optional[List[str]] = None
    ) -> Optional[Dict[str, Any]]:
        """
        Get detailed execution status including task progress for the status endpoint.

        Args:
            execution_id: String ID of the execution
            group_ids: List of group IDs for filtering

        Returns:
            Dictionary with execution status, stop info, and task progress, or None
        """
        return await run_reads.read_status_detail(self.session, execution_id, group_ids)

    async def create_execution(
        self,
        config: CrewConfig,
        background_tasks: Optional[Any] = None,  # fastapi.BackgroundTasks
        group_context: Optional[GroupContext] = None,
    ) -> Dict[str, Any]:
        """
        Create a new execution and start it in the background.

        Args:
            config: Configuration for the execution
            background_tasks: Optional FastAPI background tasks object
            group_context: Group context for multi-tenant execution

        Returns:
            Dictionary with execution details
        """
        # Choose the logger by execution type: flow runs log to the flow logger.
        execution_type = (
            config.execution_type
            if hasattr(config, "execution_type") and config.execution_type
            else "crew"
        )
        logger = run_launch.launch_logger(execution_type)

        logger.debug(
            "[ExecutionService.create_execution] Received request to create execution."
        )

        # Before the try: the error answer quotes it.
        execution_id = ExecutionService.create_execution_id()
        try:
            # The run's live events reach only its own workspace (audit F04).
            from src.core.sse_manager import sse_manager

            sse_manager.register_job_owner(
                execution_id, getattr(group_context, "primary_group_id", None)
            )

            plan = await run_launch.prepare_run(
                config,
                execution_type=execution_type,
                execution_id=execution_id,
                # Typed for the flow authorization; the request session may be None
                # in a non-request caller, and prepare_run handles that the same way.
                session=cast(AsyncSession, self.session),
                group_context=group_context,
            )

            # Create database entry. The stored inputs are masked before they are
            # written: a secret must never reach the database in plaintext.
            created_at = datetime.utcnow()  # naive UTC, like the column default
            sanitized_inputs = run_launch.stored_inputs(
                run_launch.build_run_inputs(
                    config, execution_type, plan.flow_id, execution_id, logger
                ),
                logger,
            )
            execution_data = await run_launch.build_execution_record(
                config,
                run_launch.NewRun(
                    execution_id=execution_id,
                    execution_type=execution_type,
                    run_name=plan.run_name,
                    sanitized_inputs=sanitized_inputs,
                    flow_id=plan.flow_id,
                    created_at=created_at,
                ),
                self.session,
                group_context,
            )

            logger.debug(
                "[ExecutionService.create_execution] Attempting to create DB record for "
                "execution_id: %s with status RUNNING, execution_type: %s",
                execution_id,
                execution_type,
            )
            # Looked up here, at call time, as it always was for this write.
            from src.services.execution.status import ExecutionStatusService

            success = await ExecutionStatusService.create_execution(
                execution_data, group_context=group_context
            )
            if not success:
                raise ValueError(
                    f"Failed to create execution record for {execution_id}"
                )

            logger.info(
                "[ExecutionService.create_execution] Successfully created DB record for "
                "execution_id: %s with status RUNNING",
                execution_id,
            )
            run_freeze.record(plan.auto, execution_id, group_context)

            # Add to in-memory storage with RUNNING status. Carry the group so a status
            # lookup that falls back to this entry (see get_execution_status) can enforce
            # the same tenant scoping the DB query would.
            ExecutionService.add_execution_to_memory(
                execution_id=execution_id,
                status=ExecutionStatus.RUNNING.value,
                run_name=plan.run_name,
                created_at=created_at,
                group_id=group_context.primary_group_id if group_context else None,
                group_email=group_context.group_email if group_context else None,
            )
            logger.debug(
                "[ExecutionService.create_execution] Added execution_id: %s to in-memory "
                "store with status RUNNING",
                execution_id,
            )

            # Fire-and-forget the LLM rename now that the record exists. The task
            # keeps the request's contextvars (group id / OBO token). It does NOT reuse
            # the request's DB session: routed_scoped_session only reuses the request
            # session for the task that OWNS it, and a create_task child has a different
            # current_task(), so the rename's model-config read routes its own fresh
            # session — no explicit detach needed.
            asyncio.create_task(
                ExecutionService._generate_run_name_async(
                    execution_id,
                    plan.agents_yaml,
                    plan.tasks_yaml,
                    plan.model,
                    group_context,
                )
            )

            self._schedule_run(
                background_tasks, execution_id, config, execution_type, group_context
            )
            logger.info(
                "[ExecutionService.create_execution] Execution %s launch initiated. "
                "Returning initial response.",
                execution_id,
            )

            # Return execution details immediately after DB creation and task launch
            from src.schemas.execution import ExecutionCreateResponse

            return ExecutionCreateResponse(  # Use Pydantic model for response
                execution_id=execution_id,
                status=ExecutionStatus.RUNNING.value,  # RUNNING for immediate visibility
                run_name=plan.run_name,
                model_selection=plan.auto.to_response() if plan.auto else None,
            ).model_dump()  # Return as dict

        except KasalError:
            raise
        except Exception as e:
            # The exception's text (SQL, hosts, a model-resolution error) stays
            # in the log; the client gets a fixed message and the id to quote.
            logger.exception("create_execution failed for %s", execution_id)
            raise KasalError(
                f"Failed to create execution {execution_id}; see the server log."
            ) from e

    def _schedule_run(
        self,
        background_tasks: Optional[Any],
        execution_id: str,
        config: CrewConfig,
        execution_type: str,
        group_context: Optional[GroupContext],
    ) -> None:
        """Start the run's worker: a FastAPI background task, else an asyncio task."""
        logger = run_launch.launch_logger(execution_type)
        if background_tasks:

            async def run_execution_task() -> None:
                # Use context-aware logger based on execution type
                task_logger = (
                    LoggerManager.get_instance().flow
                    if execution_type.lower() == "flow"
                    else LoggerManager.get_instance().crew
                )
                task_logger.info(
                    "[run_execution_task] Background task started for execution_id: %s",
                    execution_id,
                )
                try:
                    task_logger.debug(
                        "[run_execution_task] Calling ExecutionService.run_crew_execution "
                        "for execution_id: %s",
                        execution_id,
                    )
                    await ExecutionService.run_crew_execution(
                        execution_id=execution_id,
                        config=config,
                        execution_type=execution_type,
                        group_context=group_context,
                        # A BackgroundTask runs in the request's task, with the
                        # request session still OPEN: None goes through
                        # routed_scoped_session, which reuses it, and the router
                        # commits the run's writes when the request ends.
                        session=None,
                    )
                    task_logger.info(
                        "[run_execution_task] ExecutionService.run_crew_execution completed "
                        "for execution_id: %s",
                        execution_id,
                    )
                except Exception as task_error:
                    # This catches errors that escape run_crew_execution (e.g., if it re-raises)
                    task_logger.exception(
                        "[run_execution_task] Error escaped from "
                        "ExecutionService.run_crew_execution for execution_id: %s: %s",
                        execution_id,
                        str(task_error),
                    )
                    # Fallback: Attempt to update status if the status update in run_crew_execution failed
                    task_logger.error(
                        "[run_execution_task] Fallback: Attempting to update status to FAILED "
                        "for execution_id: %s due to escaped task error.",
                        execution_id,
                    )
                    try:
                        await ExecutionStatusService.update_status(
                            job_id=execution_id,
                            status="failed",
                            message=f"Execution failed due to error: {str(task_error)}",
                        )
                        task_logger.info(
                            "[run_execution_task] Fallback: Successfully committed FAILED status "
                            "for %s due to escaped task error.",
                            execution_id,
                        )
                    except Exception as status_ex:
                        task_logger.exception(
                            "[run_execution_task] Fallback: Failed to update status for %s: %s",
                            execution_id,
                            status_ex,
                        )
                task_logger.info(
                    "[run_execution_task] Background task finished for execution_id: %s",
                    execution_id,
                )

            background_tasks.add_task(run_execution_task)
            logger.info(
                "[ExecutionService.create_execution] Added run_execution_task to FastAPI "
                "BackgroundTasks for execution_id: %s",
                execution_id,
            )
            return

        # Fallback using asyncio.create_task
        logger.warning(
            "[ExecutionService.create_execution] FastAPI BackgroundTasks not available "
            "for %s, using asyncio.create_task.",
            execution_id,
        )
        task = asyncio.create_task(
            ExecutionService._run_in_background(
                execution_id=execution_id,
                config=config,
                execution_type=execution_type,
                group_context=group_context,
                # None, not self.session: a spawned task must route its
                # own session, never reuse the request's connection.
                session=None,
            )
        )
        # Store the task reference so we can cancel it later
        if execution_id in ExecutionService.executions:
            ExecutionService.executions[execution_id]["task"] = task
            logger.debug(
                "[ExecutionService.create_execution] Stored asyncio task reference for %s",
                execution_id,
            )
        logger.info(
            "[ExecutionService.create_execution] Launched _run_in_background task via "
            "asyncio for execution_id: %s",
            execution_id,
        )

    @staticmethod
    async def _run_in_background(
        execution_id: str,
        config: CrewConfig,
        execution_type: str = "crew",
        group_context: Optional[GroupContext] = None,
        session: Optional[AsyncSession] = None,
    ) -> None:
        """
        Run an execution in the background using a new database session.
        This is used when FastAPI's background_tasks is not available.

        Args:
            execution_id: ID of the execution
            config: Configuration for the execution
            execution_type: Type of execution (crew or flow)
        """
        # Use a separate logger instance potentially if needed, or reuse exec_logger
        task_logger = LoggerManager.get_instance().crew
        task_logger.info(
            f"[_run_in_background] Asyncio background task started for execution_id: {execution_id}"
        )
        try:
            task_logger.debug(
                f"[_run_in_background] Calling ExecutionService.run_crew_execution for execution_id: {execution_id}"
            )
            await ExecutionService.run_crew_execution(
                execution_id=execution_id,
                config=config,
                execution_type=execution_type,
                group_context=group_context,
                session=session,
            )
            task_logger.info(
                f"[_run_in_background] ExecutionService.run_crew_execution completed for execution_id: {execution_id}"
            )
        except Exception as e:
            task_logger.error(
                f"[_run_in_background] Error during ExecutionService.run_crew_execution for execution_id: {execution_id}: {str(e)}",
                exc_info=True,
            )
            # Note: No explicit FAILED status update here, assuming run_crew_execution handles its internal errors
            # and updates status before raising, or the session rollback handles cleanup.
        task_logger.info(
            f"[_run_in_background] Asyncio background task finished for execution_id: {execution_id}"
        )

    # Which terminal states are resumable now lives in
    # services/execution/checkpointing/lifecycle.py, so the endpoint, the UI's
    # "why is resume disabled" message and this method cannot disagree.

    async def resume_execution(
        self,
        execution_id: str,
        group_context: Optional[GroupContext] = None,
        from_unit: Optional[str] = None,
    ) -> Dict[str, Any]:
        """
        Resume a crashed/terminated execution from its checkpoint.

        Creates a NEW execution linked to the source by
        ``resumed_from_execution_id``, seeded with the source's completed units
        so a second crash resumes from the full prefix. The source record is
        left FAILED and its checkpoint moves to 'resumed'.

        This replaced re-running the same job_id in place. Three reasons, in
        order of how much they hurt: ``execution_trace`` and ``execution_logs``
        are both keyed by job_id, so a resumed run's rows interleaved with the
        crashed attempt's under one id and the timeline showed two attempts as
        one; a terminal FAILED record that mutates back to RUNNING is not an
        audit trail; and token cost could not be attributed per attempt, which
        makes budgets unenforceable across a resume.

        The rebuild, the checks and the writes are in ``run_resume.prepare_resume``.

        Args:
            execution_id: job_id of the execution to resume
            group_context: Group context for tenant isolation
            from_unit: Optional unit key to resume AT — everything before it is
                restored, it and everything after re-runs. Omit to continue
                from the first incomplete unit.

        Returns:
            Dict with the NEW execution_id, status, run_name and restored count

        Raises:
            ValueError: If the execution is missing, not resumable, or has no
                stored configuration to resume from
        """
        plan = await run_resume.prepare_resume(
            self.session, execution_id, group_context, from_unit
        )

        # In-memory entry: prepare_and_run_crew reads run_name from here, and
        # status fallbacks enforce group scoping on it.
        ExecutionService.add_execution_to_memory(
            execution_id=plan.new_execution_id,
            status=ExecutionStatus.RUNNING.value,
            run_name=plan.run_name,
            created_at=datetime.utcnow(),
            group_id=(
                plan.group_context.primary_group_id if plan.group_context else None
            ),
            group_email=plan.group_context.group_email if plan.group_context else None,
        )

        task = asyncio.create_task(
            ExecutionService._run_in_background(
                execution_id=plan.new_execution_id,
                config=plan.config,
                execution_type=plan.execution_type,
                group_context=plan.group_context,
                # None, not self.session: a spawned task must route its own
                # session, never reuse the request's connection.
                session=None,
            )
        )
        if plan.new_execution_id in ExecutionService.executions:
            ExecutionService.executions[plan.new_execution_id]["task"] = task

        return {
            "execution_id": plan.new_execution_id,
            "resumed_from": execution_id,
            "status": ExecutionStatus.RUNNING.value,
            "run_name": plan.run_name,
            "restored_tasks": plan.restored_units,
        }

    async def generate_execution_name(
        self,
        request: ExecutionNameGenerationRequest,
        group_context: Optional[GroupContext] = None,
    ) -> Dict[str, str]:
        """``{"name": ...}`` for a run, from the workspace's naming template."""
        response = await self.execution_name_service.generate_execution_name(
            request, group_context
        )
        return {"name": response.name}

    def _extract_agents_tasks_from_flow_config(self, config: CrewConfig) -> tuple:
        """Derive agent/task naming inputs from a saved or inline flow."""
        return extract_flow_name_inputs(config)

    async def stop_execution(
        self,
        execution_id: str,
        stop_type: str,
        reason: Optional[str] = None,
        requested_by: Optional[str] = None,
        preserve_partial_results: bool = True,
        db: Optional[Any] = None,
    ) -> Dict[str, Any]:
        """
        Stop a running execution.

        Args:
            execution_id: ID of the execution to stop
            stop_type: Type of stop (graceful or force)
            reason: Optional reason for stopping
            requested_by: User who requested the stop
            preserve_partial_results: Whether to save partial results
            db: Database session

        Returns:
            Dict with stop status and partial results if available
        """
        return await run_stop.stop_run(
            self.executions,
            execution_id,
            stop_type,
            reason,
            requested_by,
            preserve_partial_results,
            db,
        )


# Flush the in-memory execution registry whenever the active database is swapped
# (Lakebase activate/deactivate). Entries are keyed to the previous DB, so a
# status lookup after a swap would otherwise 404 on rows that only existed in
# the old database. Best-effort registration at import time — the API process
# imports ExecutionService before any runtime swap, so the hook is in place.
try:  # pragma: no cover - import-time wiring
    from src.db.session import async_session_factory as _async_session_factory

    _async_session_factory.register_on_swap(ExecutionService.clear_in_memory_cache)
except Exception as _reg_err:  # noqa: BLE001
    logger.warning(
        f"[ExecutionService] Could not register DB-swap cache hook: {_reg_err}"
    )
