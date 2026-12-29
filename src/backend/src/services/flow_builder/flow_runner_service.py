"""
Service for running Flow executions with CrewAI Flow.

This file contains the FlowRunnerService which handles running flow executions in the system.
It uses the BackendFlow class (from backend_flow.py) to interact with the CrewAI Flow engine.
"""

import uuid
from contextlib import asynccontextmanager
from typing import Any, AsyncIterator, Dict, List, Optional, Union

from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession

from src.core.exceptions import KasalError
from src.core.logger import LoggerManager
from src.db.database_router import get_smart_db_session
from src.repositories.flow_repository import FlowRepository
from src.schemas.flow_execution import (
    FlowExecutionStatus,
)
from src.services.flow_builder.backend_flow import BackendFlow
from src.services.flow_builder.data_access import build_flow_data_access
from src.services.flow_builder.exceptions import FlowPausedForApprovalException
from src.services.flow_builder.execution_service import FlowExecutionService
from src.services.flow_builder.flow_execution_queries import (
    get_flow_execution,
    get_flow_executions_by_flow,
)
from src.services.flow_builder.flow_run_config import (
    RunOutcome,
    completed_outcome,
    config_flow_id,
    dynamic_flow_data,
    error_text,
    log_run_config,
    parse_flow_id,
    result_as_dict,
    run_response,
)
from src.services.flow_builder.flow_run_records import (
    RunRequest,
    authorize_and_hydrate,
    execution_record,
    prepare_saved_flow,
)

# Initialize flow-specific logger
logger = LoggerManager.get_instance().flow


@asynccontextmanager
async def _smart_db_session(
    soft_complete_on_closed: bool = False,
) -> AsyncIterator[AsyncSession]:
    """Wrap get_smart_db_session as an async context manager for 'async with' usage.

    get_smart_db_session is an async generator (for FastAPI DI). This wrapper
    lets flow_runner_service use it with 'async with' while preserving proper
    commit-on-success / rollback-on-error semantics.

    ``soft_complete_on_closed``: for a session HELD across a long, DB-idle run
    (the flow kickoff), the Lakebase server can close the connection mid-run —
    and with ``pool_pre_ping=False`` (required for the do_connect token pattern)
    the commit-on-exit then raises ``cannot call Transaction.commit(): the
    underlying connection is closed``. The transaction is already lost with the
    connection, so re-raising would mark a SUCCESSFUL run FAILED even though its
    result/terminal-status were persisted on fresh post-execution sessions. When
    set, that SPECIFIC closed-connection commit error is swallowed (and the dead
    factory disposed so the next acquisition reconnects); every other error still
    propagates unchanged.
    """
    gen: Any = get_smart_db_session().__aiter__()  # an async generator
    session = await gen.__anext__()
    try:
        yield session
    except BaseException:
        await gen.aclose()
        raise
    else:
        try:
            await gen.__anext__()
        except StopAsyncIteration:
            pass
        except Exception as e:
            from src.db.lakebase_session import _is_disposed_connection_error

            if not (soft_complete_on_closed and _is_disposed_connection_error(e)):
                await gen.aclose()
                raise
            logger.warning(
                "Held flow session's connection was closed by the server during the "
                "long run; result/status are persisted on fresh sessions, so treating "
                "the run as complete and disposing the dead Lakebase factory."
            )
            try:
                from src.db.lakebase_session import dispose_current_lakebase_factory

                await dispose_current_lakebase_factory()
            except Exception as disp_err:  # noqa: BLE001 — best-effort cleanup
                logger.debug("Lakebase factory dispose skipped: %s", disp_err)
            try:
                await gen.aclose()
            except Exception:  # noqa: BLE001 — teardown of a dead connection
                logger.debug("Closing the dead session generator failed", exc_info=True)


class FlowRunnerService:
    """Service for running Flow executions"""

    def __init__(self, db: AsyncSession):
        """Initialize with async database session"""
        self.db = db
        self.flow_execution_service = FlowExecutionService(db)
        self.flow_repo = FlowRepository(db)
        # No task/agent/tool/crew repositories here: they were constructed and NEVER
        # read. The dynamic-flow path below builds its own bundle for BackendFlow.

    async def _emit_error_span(
        self,
        job_id: str,
        error_msg: str,
        group_id: Optional[str] = None,
        group_email: Optional[str] = None,
    ) -> None:
        """Emit an error span via OTel so it appears in the trace timeline.

        Routes through the same OTel pipeline (TracerProvider → KasalDBSpanExporter)
        as engine-level spans, so the error gets proper span_id / trace_id columns
        and a consistent representation in the trace timeline.
        """
        try:
            from types import SimpleNamespace

            from opentelemetry.sdk.trace.export import SimpleSpanProcessor
            from opentelemetry.trace import StatusCode

            from src.services.otel_tracing.db_exporter import KasalDBSpanExporter
            from src.services.otel_tracing.otel_config import (
                create_kasal_tracer_provider,
            )

            group_context = None
            if group_id or group_email:
                group_context = SimpleNamespace(
                    primary_group_id=group_id, group_email=group_email
                )

            provider = create_kasal_tracer_provider(
                job_id=job_id,
                service_name="kasal-flow-runner",
            )
            provider.add_span_processor(
                SimpleSpanProcessor(KasalDBSpanExporter(job_id, group_context))
            )

            tracer = provider.get_tracer("kasal.flow_runner")
            with tracer.start_as_current_span("kasal.flow.execution_failed") as span:
                span.set_attribute("kasal.event_type", "flow_execution_failed")
                span.set_attribute("kasal.job_id", job_id)
                span.set_attribute("kasal.task_name", "Flow execution error")
                span.set_attribute("kasal.output_content", error_msg)
                span.set_attribute("kasal.extra.error", error_msg)
                if group_id:
                    span.set_attribute("kasal.group_id", group_id)
                if group_email:
                    span.set_attribute("kasal.group_email", group_email)
                span.set_status(StatusCode.ERROR, error_msg)

            provider.shutdown()
            logger.info(
                "Emitted OTel error span for job %s: %s", job_id, error_msg[:200]
            )
        except Exception as span_err:
            logger.warning(
                "Failed to emit OTel error span for job %s: %s", job_id, span_err
            )

    @staticmethod
    @asynccontextmanager
    async def _safe_session() -> AsyncIterator[AsyncSession]:
        """Create a smart-routed session with safe cleanup.

        Routes through get_smart_db_session (Lakebase when enabled, local DB otherwise).
        After long-running operations (like CrewAI kickoff), sessions can lose their
        greenlet context, causing MissingGreenlet errors during cleanup. The
        connection can also be closed server-side during the long DB-idle run, so
        this uses ``soft_complete_on_closed`` — a successful kickoff whose held
        session can no longer commit (the result/status are written on fresh
        post-execution sessions) completes rather than being reported as failed.
        """
        async with _smart_db_session(soft_complete_on_closed=True) as session:
            yield session

    async def run_flow(
        self,
        flow_id: Optional[Union[uuid.UUID, str]],
        job_id: str,
        run_name: Optional[str] = None,
        config: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        """
        Run a flow execution.

        Args:
            flow_id: ID of the flow to run, or None for a dynamic flow
            job_id: Job ID for tracking execution
            run_name: Optional descriptive name for the execution
            config: Additional configuration

        Returns:
            Execution result
        """
        log_run_config(config)
        try:
            logger.info(
                "run_flow called with flow_id=%s, job_id=%s, run_name=%s",
                flow_id,
                job_id,
                run_name,
            )
            flow_uuid = parse_flow_id(flow_id)
            logger.info("Running flow execution for flow %s, job %s", flow_uuid, job_id)
            if config is None:
                config = {}
            logger.info("Flow execution config keys: %s", config.keys())
            if "flow_id" in config:
                logger.info("Found flow_id in config: %s", config["flow_id"])
                # The parameter is None but the config carries the flow.
                if flow_uuid is None:
                    flow_uuid = config_flow_id(config)
            group_context = config.get("group_context")
            await authorize_and_hydrate(self, flow_uuid, config, group_context)
            # group_id from config for multi-tenant isolation
            request = RunRequest(
                flow_uuid,
                job_id,
                run_name,
                config,
                config.get("group_id"),
                group_context,
            )
            execution = await execution_record(self, request)

            # Start the appropriate execution method based on flow_id
            # IMPORTANT: Use await instead of create_task to ensure subprocess waits for completion
            # This allows stdout capture in the finally block to get the actual CrewAI output
            if flow_uuid is not None:
                logger.info("Starting execution for existing flow %s", flow_uuid)
                flow_result = await self._run_flow_execution(
                    execution.id, flow_uuid, job_id, config
                )
            else:
                logger.info("Starting execution for dynamic flow")
                flow_result = await self._run_dynamic_flow(execution.id, job_id, config)
            # Return the actual flow result instead of just a status message
            return run_response(job_id, execution.id, flow_result)
        except KasalError:
            # Preserve application errors for the API exception handler.
            raise
        except Exception as e:
            logger.error("Error running flow execution: %s", e, exc_info=True)
            raise KasalError(
                detail=f"Error running flow execution: {str(e)}",
            ) from e

    async def _run_dynamic_flow(
        self, execution_id: int, job_id: str, config: Dict[str, Any]
    ) -> Dict[str, Any]:
        """
        Run a dynamic flow execution created from the configuration.

        Args:
            execution_id: ID of the flow execution record
            job_id: Job ID for tracking
            config: Configuration containing nodes, edges, and flow configuration

        Returns:
            Dict containing the flow execution result with 'success', 'result' or 'error' keys
        """
        # Create a session with safe cleanup to prevent stale-connection errors
        # from corrupting successful results after long-running kickoff()
        async with self._safe_session() as session:
            # Create fresh service instance with the new session
            flow_execution_service = FlowExecutionService(session)

            try:
                logger.info(
                    "Starting dynamic flow execution %s for job %s",
                    execution_id,
                    job_id,
                )

                # Update status to indicate we're preparing the flow
                await flow_execution_service.update_execution_status(
                    execution_id=execution_id, status=FlowExecutionStatus.PREPARING
                )

                # Provider API keys are NOT exported into os.environ: the
                # process env is shared by every workspace. Each LLM and tool
                # receives this workspace's key explicitly (LLMManager and
                # ToolFactory read ApiKeysService for the run's group).

                # Execute the flow directly using BackendFlow (do NOT call engine_service.run_flow() - that creates another subprocess)
                # Imported here (not the module name): tests patch the class
                # on backend_flow for this path.
                from src.services.flow_builder.backend_flow import BackendFlow

                # Initialize BackendFlow with the job_id (no flow_id for dynamic flows)
                backend_flow = BackendFlow(job_id=job_id, flow_id=None)
                # Owning SERVICES bound to the run's workspace — see data_access.
                backend_flow.repositories = build_flow_data_access(
                    session, (config or {}).get("group_context")
                )

                # CRITICAL: For dynamic flows, we need to populate _flow_data from config
                # (not load from database since there's no flow_id)
                if config:
                    logger.info("Updating flow config with provided configuration")
                    backend_flow.config.update(config)
                    backend_flow._flow_data = dynamic_flow_data(job_id, config)

                # Update status to RUNNING
                await flow_execution_service.update_execution_status(
                    execution_id=execution_id, status=FlowExecutionStatus.RUNNING
                )

                logger.info("=" * 100)
                logger.info(
                    "ABOUT TO EXECUTE DYNAMIC FLOW - execution_id: %s, job_id: %s",
                    execution_id,
                    job_id,
                )
                logger.info("=" * 100)

                try:
                    result = await self._kickoff(backend_flow)
                    return await self._record_dynamic_result(
                        execution_id, job_id, config.get("group_id"), result
                    )
                except FlowPausedForApprovalException as pause_exc:
                    return await self._record_pause(
                        execution_id, pause_exc, "run_flow_internal", hitl_flag=True
                    )
                except Exception as kickoff_error:
                    logger.error(
                        "Error during backend_flow.kickoff() for dynamic flow %s: %s",
                        execution_id,
                        kickoff_error,
                        exc_info=True,
                    )
                    return await self._record_failure(
                        execution_id, job_id, config.get("group_id"), kickoff_error
                    )

            except FlowPausedForApprovalException:
                # Re-raise to handle at top level (shouldn't happen but just in case)
                raise

            except Exception as e:
                logger.error(
                    "Error running dynamic flow execution %s: %s",
                    execution_id,
                    e,
                    exc_info=True,
                )
                return await self._record_outer_failure(
                    execution_id, job_id, config.get("group_id"), e
                )

    async def _record_dynamic_result(
        self,
        execution_id: int,
        job_id: str,
        group_id: Optional[str],
        result: RunOutcome,
    ) -> RunOutcome:
        """Record a dynamic flow's kickoff result on a fresh session."""
        # CRITICAL: Create a fresh session for post-execution DB updates.
        # The original session may have a stale/dead SQLite connection after
        # the long-running kickoff() (minutes to hours). This prevents
        # "(sqlite3.OperationalError) no active connection" errors.
        async with _smart_db_session() as post_session:
            post_flow_service = FlowExecutionService(post_session)
            if result.get("success", False):
                result_data, flow_uuid = await self._record_completed(
                    post_flow_service, post_session, execution_id, result
                )
                logger.info(
                    "Successfully completed dynamic flow execution %s", execution_id
                )
                return completed_outcome(result_data, execution_id, flow_uuid)
            # Flow returned with success=False
            error_msg = error_text(result, "Flow execution failed")
            await self._record_failed(
                post_flow_service, execution_id, job_id, group_id, error_msg
            )
            logger.error(
                "Dynamic flow execution %s failed: %s", execution_id, error_msg
            )
            return {"success": False, "error": error_msg, "execution_id": execution_id}

    async def _kickoff(self, backend_flow: BackendFlow) -> RunOutcome:
        """Execute the flow and get the result."""
        logger.info("Calling backend_flow.kickoff() - THIS IS THE MAIN EXECUTION POINT")
        result = await backend_flow.kickoff()
        logger.info("=" * 100)
        logger.info("FLOW EXECUTION COMPLETED - result: %s", result)
        logger.info("=" * 100)
        return result

    async def _record_completed(
        self,
        post_flow_service: FlowExecutionService,
        post_session: AsyncSession,
        execution_id: int,
        result: RunOutcome,
    ) -> tuple[RunOutcome, object]:
        """Mark the run COMPLETED with its result, and save its checkpoint if any."""
        result_data = result_as_dict(result.get("result", {}))
        await post_flow_service.update_execution_status(
            execution_id=execution_id,
            status=FlowExecutionStatus.COMPLETED,
            result=result_data,
        )

        # Save checkpoint info if flow_uuid is available (from @persist)
        flow_uuid = result.get("flow_uuid")
        if flow_uuid:
            try:
                from src.services.execution.history import ExecutionHistoryService

                history_service = ExecutionHistoryService(post_session)
                await history_service.set_checkpoint_active(
                    execution_id=execution_id,
                    flow_uuid=str(flow_uuid),
                    checkpoint_method="flow_complete",
                )
                logger.info(
                    "Saved checkpoint info for execution %s with flow_uuid %s",
                    execution_id,
                    flow_uuid,
                )
            except SQLAlchemyError as checkpoint_err:
                # The run already completed; a checkpoint that failed to save only
                # means it cannot be resumed, so it must not fail the run.
                logger.warning("Could not save checkpoint info: %s", checkpoint_err)
        return result_data, flow_uuid

    async def _record_failed(
        self,
        post_flow_service: FlowExecutionService,
        execution_id: int,
        job_id: str,
        group_id: Optional[str],
        error_msg: str,
    ) -> None:
        """Mark the run FAILED and put the error on its trace."""
        await post_flow_service.update_execution_status(
            execution_id=execution_id,
            status=FlowExecutionStatus.FAILED,
            error=error_msg,
        )
        await self._emit_error_span(job_id, error_msg, group_id=group_id)

    async def _record_pause(
        self,
        execution_id: int,
        pause_exc: FlowPausedForApprovalException,
        where: str,
        *,
        hitl_flag: bool,
    ) -> RunOutcome:
        """A HITL pause: WAITING_FOR_APPROVAL, the checkpoint saved for the resume.

        The flow paused at a HITL gate: not an error, a controlled pause.
        """
        logger.info("🚦 Flow paused for approval at gate %s", pause_exc.gate_node_id)
        logger.info("   Approval ID: %s", pause_exc.approval_id)
        logger.info("   Execution ID: %s", pause_exc.execution_id)
        logger.info("   Crew sequence: %s", pause_exc.crew_sequence)

        # Fresh session for HITL status update
        async with _smart_db_session() as hitl_session:
            hitl_flow_service = FlowExecutionService(hitl_session)

            # Update execution status to WAITING_FOR_APPROVAL
            await hitl_flow_service.update_execution_status(
                execution_id=execution_id,
                status=FlowExecutionStatus.WAITING_FOR_APPROVAL,  # HITL pause
                result={
                    "hitl_paused": True,
                    "approval_id": pause_exc.approval_id,
                    "gate_node_id": pause_exc.gate_node_id,
                    "message": pause_exc.message,
                    "crew_sequence": pause_exc.crew_sequence,
                },
            )
            await self._save_pause_checkpoint(
                hitl_session, execution_id, pause_exc, where
            )

        paused: RunOutcome = {
            "success": True,  # Not a failure - controlled pause
            "paused_for_approval": True,
        }
        if hitl_flag:
            # Critical: process_flow_executor.py checks this key
            paused["hitl_paused"] = True
        paused.update(
            {
                "approval_id": pause_exc.approval_id,
                "gate_node_id": pause_exc.gate_node_id,
                "message": pause_exc.message,
                "execution_id": execution_id,
                "flow_uuid": pause_exc.flow_uuid,
                "crew_sequence": pause_exc.crew_sequence,
            }
        )
        return paused

    async def _save_pause_checkpoint(
        self,
        hitl_session: AsyncSession,
        execution_id: int,
        pause_exc: FlowPausedForApprovalException,
        where: str,
    ) -> None:
        """Save checkpoint info for resume (resume data is in result field)."""
        logger.info(
            "🔍 HITL checkpoint save check for execution %s [%s]", execution_id, where
        )
        logger.info("   pause_exc.flow_uuid: %s", pause_exc.flow_uuid)
        if not pause_exc.flow_uuid:
            logger.warning(
                "⚠️ No flow_uuid available - checkpoint NOT saved! Resume dialog will not work."
            )
            return
        try:
            from src.services.execution.history import ExecutionHistoryService

            history_service = ExecutionHistoryService(hitl_session)
            await history_service.set_checkpoint_active(
                execution_id=execution_id,
                flow_uuid=pause_exc.flow_uuid,
                checkpoint_method="hitl_gate_pause",
            )
            logger.info(
                "✅ Saved HITL checkpoint for execution %s with flow_uuid=%s",
                execution_id,
                pause_exc.flow_uuid,
            )
        except Exception as checkpoint_err:
            logger.error(
                "❌ Could not save HITL checkpoint info: %s",
                checkpoint_err,
                exc_info=True,
            )

    async def _record_failure(
        self,
        execution_id: int,
        job_id: str,
        group_id: Optional[str],
        error: Exception,
    ) -> RunOutcome:
        """The kickoff raised: FAILED on a fresh session, and the error span."""
        # Fresh session for error status update
        async with _smart_db_session() as err_session:
            err_flow_service = FlowExecutionService(err_session)
            await err_flow_service.update_execution_status(
                execution_id=execution_id,
                status=FlowExecutionStatus.FAILED,
                error=str(error),
            )
        await self._emit_error_span(job_id, str(error), group_id=group_id)
        return {"success": False, "error": str(error), "execution_id": execution_id}

    async def _record_outer_failure(
        self,
        execution_id: int,
        job_id: str,
        group_id: Optional[str],
        error: Exception,
    ) -> RunOutcome:
        """Preparing the run failed: FAILED if the status can still be written."""
        try:
            # Fresh session for outer error status update
            async with _smart_db_session() as outer_err_session:
                outer_err_service = FlowExecutionService(outer_err_session)
                await outer_err_service.update_execution_status(
                    execution_id=execution_id,
                    status=FlowExecutionStatus.FAILED,
                    error=str(error),
                )
        except Exception as update_error:
            logger.error(
                "Error updating flow execution %s status: %s",
                execution_id,
                update_error,
                exc_info=True,
            )
        await self._emit_error_span(job_id, str(error), group_id=group_id)
        return {"success": False, "error": str(error), "execution_id": execution_id}

    async def _run_flow_execution(
        self,
        execution_id: int,
        flow_id: Union[uuid.UUID, str],
        job_id: str,
        config: Dict[str, Any],
    ) -> Dict[str, Any]:
        """
        Run a flow execution for an existing flow.

        Args:
            execution_id: ID of the flow execution record
            flow_id: ID of the flow to execute
            job_id: Job ID for tracking
            config: Additional configuration

        Returns:
            Dict containing the flow execution result with 'success', 'result' or 'error' keys
        """
        # Create a session with safe cleanup to prevent stale-connection errors
        # from corrupting successful results after long-running kickoff()
        async with self._safe_session() as session:
            # Create fresh service instances with the new session
            flow_execution_service = FlowExecutionService(session)

            # Convert string to UUID if needed
            if isinstance(flow_id, str):
                try:
                    flow_id = uuid.UUID(flow_id)
                except ValueError as e:
                    logger.error("Invalid UUID format for flow_id: %s", flow_id)
                    # Update status to FAILED via service layer
                    await flow_execution_service.update_execution_status(
                        execution_id=execution_id,
                        status=FlowExecutionStatus.FAILED,
                        error=f"Invalid UUID format: {str(e)}",
                    )
                    return {"success": False, "error": f"Invalid UUID format: {str(e)}"}

            try:
                logger.info(
                    "Starting flow execution %s for flow %s, job %s",
                    execution_id,
                    flow_id,
                    job_id,
                )

                # Update status to indicate we're preparing the flow
                await flow_execution_service.update_execution_status(
                    execution_id=execution_id, status=FlowExecutionStatus.PREPARING
                )

                # Provider API keys are NOT exported into os.environ: the
                # process env is shared by every workspace. Each LLM and tool
                # receives this workspace's key explicitly (LLMManager and
                # ToolFactory read ApiKeysService for the run's group).

                # Initialize BackendFlow with the flow_id and job_id
                backend_flow = BackendFlow(job_id=job_id, flow_id=flow_id)
                # Owning SERVICES bound to the run's workspace — see data_access.
                backend_flow.repositories = build_flow_data_access(
                    session, (config or {}).get("group_context")
                )
                await prepare_saved_flow(backend_flow, config)

                # Update status to RUNNING
                await flow_execution_service.update_execution_status(
                    execution_id=execution_id, status=FlowExecutionStatus.RUNNING
                )

                logger.info("=" * 100)
                logger.info(
                    "ABOUT TO EXECUTE FLOW - execution_id: %s, flow_id: %s, job_id: %s",
                    execution_id,
                    flow_id,
                    job_id,
                )
                logger.info("=" * 100)

                try:
                    result = await self._kickoff(backend_flow)
                    return await self._record_saved_result(
                        execution_id, job_id, config.get("group_id"), result
                    )
                except FlowPausedForApprovalException as pause_exc:
                    return await self._record_pause(
                        execution_id, pause_exc, "run_flow", hitl_flag=False
                    )
                except Exception as kickoff_error:
                    logger.error(
                        "Error executing flow %s: %s",
                        flow_id,
                        kickoff_error,
                        exc_info=True,
                    )
                    return await self._record_failure(
                        execution_id, job_id, config.get("group_id"), kickoff_error
                    )

            except FlowPausedForApprovalException:
                # Re-raise to handle at caller level
                raise

            except Exception as e:
                logger.error(
                    "Error in flow execution %s: %s", execution_id, e, exc_info=True
                )
                return await self._record_outer_failure(
                    execution_id, job_id, config.get("group_id"), e
                )

    async def _record_saved_result(
        self,
        execution_id: int,
        job_id: str,
        group_id: Optional[str],
        result: RunOutcome,
    ) -> RunOutcome:
        """Record a saved flow's kickoff result on a fresh session."""
        # CRITICAL: Create a fresh session for post-execution DB updates.
        # The original session may have a stale/dead SQLite connection after
        # the long-running kickoff() (minutes to hours). This prevents
        # "(sqlite3.OperationalError) no active connection" errors.
        async with _smart_db_session() as post_session:
            post_flow_service = FlowExecutionService(post_session)
            if result.get("success", False):
                result_data, flow_uuid = await self._record_completed(
                    post_flow_service, post_session, execution_id, result
                )
                logger.info(
                    "Updated flow execution %s with final status: COMPLETED",
                    execution_id,
                )
                return completed_outcome(result_data, execution_id, flow_uuid)
            error_msg = error_text(result, "Unknown error")
            await self._record_failed(
                post_flow_service, execution_id, job_id, group_id, error_msg
            )
            logger.info(
                "Updated flow execution %s with final status: FAILED", execution_id
            )
            return {"success": False, "error": error_msg, "execution_id": execution_id}

    async def get_flow_execution(
        self, execution_id: int, group_ids: Optional[List[str]] = None
    ) -> RunOutcome:
        """
        Get flow execution details.

        Args:
            execution_id: ID of the flow execution
            group_ids: Caller's group IDs for multi-tenant isolation. When
                provided, an execution that belongs to a different group is
                reported as not found (prevents cross-tenant IDOR).

        Returns:
            Dictionary with execution details
        """
        return await get_flow_execution(
            self.flow_execution_service, execution_id, group_ids
        )

    async def get_flow_executions_by_flow(
        self, flow_id: Union[uuid.UUID, str], group_ids: Optional[List[str]] = None
    ) -> RunOutcome:
        """
        Get all executions for a specific flow.

        Args:
            flow_id: ID of the flow
            group_ids: Caller's group IDs for multi-tenant isolation. When
                provided, executions belonging to other groups are excluded.

        Returns:
            Dictionary with list of executions
        """
        return await get_flow_executions_by_flow(
            self.flow_execution_service, flow_id, group_ids
        )
