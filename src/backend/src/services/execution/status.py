"""
Execution Status Service.

This service manages execution status operations:
- Updating execution status in the database
- Retrieving execution status
"""

import logging
from collections.abc import Awaitable, Callable
from typing import TYPE_CHECKING, Any, Dict, Optional, TypeVar

from sqlalchemy.ext.asyncio import AsyncSession

from src.core.process_role import in_run_subprocess
from src.core.sse_manager import SSEEvent, sse_manager
from src.models.execution_status import ExecutionStatus
from src.repositories.execution_repository import ExecutionRepository
from src.utils.asyncio_utils import execute_db_operation_smart

if TYPE_CHECKING:
    from src.utils.user_context import GroupContext

logger = logging.getLogger(__name__)
_T = TypeVar("_T")


async def _on_private_connection(
    operation: Callable[[AsyncSession], Awaitable[_T]],
) -> _T:
    """Run ``operation`` on a session whose connection no other session shares.

    The deferred run name is written by a background task, after an LLM call, while the run
    itself starts and is polled. On SQLite every other session shares one connection
    (StaticPool); a write there runs with RETURNING, and the adapter reads its rows in a
    second step after executing it. A commit that lands between the two fails with "cannot
    commit transaction - SQL statements in progress" (seen in a live run).
    ``get_isolated_db_session`` gives this write its own connection there (it waits for the
    other write's lock instead), and the same database as the reads on Lakebase.
    """
    from src.db.session import get_isolated_db_session

    async with get_isolated_db_session() as session:
        return await operation(session)


#: Statuses a finalization write must not replace (``update_status`` with
#: ``preserve_terminal``). Shared with ``finalization.settled_status`` so the
#: write and the "what did the run actually end as" read agree.
PRESERVED_STATUSES = frozenset(
    {
        "COMPLETED",
        "FAILED",
        "CANCELLED",
        "STOPPED",
        "REJECTED",
        "STOPPING",
        "WAITING_FOR_APPROVAL",
    }
)


class ExecutionStatusService:
    """
    Service for managing execution status operations.
    """

    @staticmethod
    async def update_status(
        job_id: str,
        status: str,
        message: str,
        result: Any = None,
        session: AsyncSession | None = None,
        only_if_changed: bool = False,
        preserve_terminal: bool = False,
    ) -> bool:
        """
        Update the status of an execution in the database.

        Args:
            job_id: Execution ID (string UUID, maps to job_id field)
            status: New status string value
            message: Status message
            result: Optional result data
            only_if_changed: Skip the UPDATE/commit/SSE broadcast when the
                record already has this status (and no result payload was
                given). Used for idempotent transitions like the RUNNING
                write at execution start, where API-created records are
                already RUNNING but scheduler-created records start pending.
            preserve_terminal: Finalization retries must not replace another
                terminal outcome, a stop request, or a pending approval.

        Returns:
            True if successful, False otherwise
        """
        # Validate job_id
        if not job_id or not isinstance(job_id, str):
            logger.error(f"[ExecutionStatusService] Invalid job_id: {job_id}")
            return False

        try:
            # Define the database operation
            async def _update_operation(session: AsyncSession) -> bool:
                repo = ExecutionRepository(session)

                # Find the execution record by job_id (string UUID)
                logger.debug(
                    f"[ExecutionStatusService] Finding execution by job_id: {job_id} to update status."
                )
                execution_record = await repo.get_execution_by_job_id(job_id=job_id)

                if not execution_record:
                    logger.error(
                        f"[ExecutionStatusService] Execution record not found for job_id: {job_id}. Cannot update status."
                    )
                    return False

                # Get the integer primary key (id) from the record
                record_id = execution_record.id
                # Capture the status BEFORE the update so emit-on-completion fires
                # only on the TRANSITION into COMPLETED. A run's terminal status is
                # written more than once (the subprocess, then a parent-side
                # reconciliation), and emitting on each write duplicates the
                # downstream trigger — the "pending twice" symptom.
                prior_status = (getattr(execution_record, "status", None) or "").upper()
                if (
                    preserve_terminal
                    and prior_status != status.upper()
                    and prior_status in PRESERVED_STATUSES
                ):
                    # Nothing was written. Reporting False keeps callers from
                    # logging a success they did not achieve; finalization reads
                    # the stored status to tell "superseded" from "failed".
                    logger.info(
                        "Execution %s already settled or paused at %s; ignoring finalization to %s",
                        job_id,
                        prior_status,
                        status,
                    )
                    return False
                logger.debug(
                    f"[ExecutionStatusService] Found record_id: {record_id} for job_id: {job_id}. Preparing update data."
                )

                if (
                    only_if_changed
                    and result is None
                    and execution_record.status
                    and execution_record.status.upper() == status.upper()
                ):
                    logger.debug(
                        f"[ExecutionStatusService] Status for job_id {job_id} already {status}; skipping no-op update."
                    )
                    return True

                # Prepare complete update data with all fields
                update_data: Dict[str, Any] = {
                    "status": status,
                    "error": message,  # Changed from "message" to "error" to match the database column
                }

                # Add result if provided - properly handle JSON serialization
                if result is not None:
                    logger.info(
                        f"[ExecutionStatusService] Processing result of type {type(result)} for job_id: {job_id}"
                    )

                    # The result field is defined as JSON in the model
                    try:
                        # Check if we need to serialize to JSON
                        if isinstance(result, (dict, list)):
                            # For dict or list, store as is (SQLAlchemy handles JSON conversion)
                            stored_result: Any = result
                        else:
                            # For other types, convert to string representation
                            stored_result = str(result)

                        # Predefined-UI runs end with an A2UI "UI document" as their
                        # final output, but weaker models wrap it in a prose preamble /
                        # a ```json fence / double-encoding, or emit mismatched or
                        # truncated brackets. Normalize it ONCE here — the single
                        # chokepoint every execution channel funnels result-writes
                        # through — so the persisted result is clean, canonical A2UI
                        # JSON instead of being salvaged per-render on every client.
                        # Content-gated: a non-A2UI result returns None and is stored
                        # verbatim, and any error leaves the result untouched.
                        try:
                            from src.services.export.ui_document import (
                                normalize_ui_document,
                            )

                            canonical = normalize_ui_document(stored_result)
                            if canonical is not None:
                                stored_result = canonical
                        except Exception as norm_err:  # never affect persistence
                            logger.warning(
                                f"[ExecutionStatusService] UI-document normalization "
                                f"skipped for job_id {job_id}: {norm_err}"
                            )

                        update_data["result"] = stored_result
                        logger.info(
                            f"[ExecutionStatusService] Successfully processed result for job_id: {job_id}"
                        )
                    except Exception as json_err:
                        logger.error(
                            f"[ExecutionStatusService] Error processing result for job_id: {job_id}: {str(json_err)}"
                        )
                        # Still add the result as a string if JSON serialization fails
                        update_data["result"] = str(result)

                # Set completed_at if status is a terminal status
                if status in [
                    ExecutionStatus.COMPLETED.value,
                    ExecutionStatus.FAILED.value,
                    ExecutionStatus.CANCELLED.value,
                ]:
                    from datetime import datetime

                    # Always set completed_at to current UTC time for terminal statuses
                    # Must use utcnow() to match created_at which also uses utcnow()
                    update_data["completed_at"] = datetime.utcnow()
                    logger.info(
                        f"[ExecutionStatusService] Setting completed_at for terminal status {status} on job {job_id}"
                    )

                logger.info(
                    f"[ExecutionStatusService] Update data keys: {', '.join(update_data.keys())}"
                )

                # Call the repository update method using the integer record_id
                logger.debug(
                    f"[ExecutionStatusService] Calling repo.update_execution for record_id: {record_id} with status: {status}"
                )
                updated_execution = await repo.update_execution(
                    execution_id=record_id, data=update_data  # Use the integer ID here
                )

                # Explicitly flush and commit the session to catch potential DB errors early
                if updated_execution:
                    logger.debug(
                        f"[ExecutionStatusService] Flushing session after updating record_id: {record_id} for job_id: {job_id}"
                    )
                    await session.flush()  # Send the UPDATE to the DB
                    logger.debug(
                        f"[ExecutionStatusService] Committing transaction after flushing update for record_id: {record_id}"
                    )
                    await session.commit()  # Attempt to COMMIT the transaction
                    logger.info(
                        f"[ExecutionStatusService] Successfully committed status update for job_id: {job_id} (record_id: {record_id}) to {status}."
                    )

                    # Announce the new status for real-time updates.

                    is_subprocess = in_run_subprocess()
                    try:
                        from datetime import datetime as dt

                        event_data = {
                            "job_id": job_id,
                            "status": status,
                            "message": message,
                            "updated_at": dt.now().isoformat(),  # Use current timestamp since model has no updated_at
                            "group_id": updated_execution.group_id,  # Include group_id for filtering
                        }
                        if status in [
                            ExecutionStatus.COMPLETED.value,
                            ExecutionStatus.FAILED.value,
                            ExecutionStatus.CANCELLED.value,
                        ]:
                            event_data["completed_at"] = (
                                updated_execution.completed_at.isoformat()
                                if updated_execution.completed_at
                                else None
                            )

                        if is_subprocess:
                            # The subprocess has its own SSE manager with no clients
                            # attached, so broadcasting here reaches nobody. Relay the
                            # frame to the parent instead — the SAME transport
                            # hitl_request already uses — and let it broadcast.
                            #
                            # Without this, a status change made inside the crew
                            # subprocess never reached the UI. The visible case: a
                            # tool-approval gate sets WAITING_FOR_APPROVAL (announced
                            # via the hitl_request frame), the human approves, and the
                            # gate flips the run back to RUNNING — but that transition
                            # was announced to nobody, so the badge sat on "Awaiting
                            # Approval" forever even though the run had continued.
                            # Surfaces only where the client is not separately polling
                            # this job (a run it did not launch itself, e.g. a crew
                            # started by prompt optimization); a canvas run masked it
                            # because its own status poll refreshed the badge anyway.
                            #
                            # `result` is deliberately NOT forwarded: terminal payloads
                            # can be large and the pipe drops frames when full. Clients
                            # fetch the result over REST once the status is terminal.
                            try:
                                from src.services.execution import event_pipe

                                writer = event_pipe._active_writer
                                if writer is not None:
                                    writer._put(
                                        {
                                            "kind": "execution_update",
                                            "_event_id": f"{job_id}_{status}_{record_id}",
                                            **event_data,
                                        }
                                    )
                                    logger.debug(
                                        f"[ExecutionStatusService] Relayed status {status} for job_id: {job_id} over the event pipe"
                                    )
                                else:
                                    logger.debug(
                                        f"[ExecutionStatusService] No event-pipe writer in subprocess; "
                                        f"status {status} for job_id {job_id} not announced live"
                                    )
                            except Exception as pipe_err:  # noqa: BLE001
                                logger.warning(
                                    f"[ExecutionStatusService] Failed to relay status over the event pipe: {pipe_err}"
                                )
                        else:
                            if result is not None:
                                event_data["result"] = result
                            event = SSEEvent(
                                data=event_data,
                                event="execution_update",
                                id=f"{job_id}_{status}_{record_id}",
                            )
                            await sse_manager.broadcast_to_job(
                                job_id,
                                event,
                                group_id=getattr(execution_record, "group_id", None),
                            )
                            logger.debug(
                                f"[ExecutionStatusService] Broadcasted SSE event for job_id: {job_id}"
                            )
                    except Exception as sse_error:
                        # Don't fail the update if the announcement fails
                        logger.warning(
                            f"[ExecutionStatusService] Failed to broadcast SSE event: {sse_error}"
                        )

                    # Tell external subscribers, the same way and in the same
                    # place the SSE announcement above tells the browser. Goes
                    # through the EIL rather than a protocol adapter, so this
                    # layer never learns that A2A or webhooks exist — and it is
                    # scheduled, not awaited: an unreachable webhook retried
                    # three times must not sit in the way of a crew's progress.
                    try:
                        from src.services.external.notify import notify_state_change

                        notify_state_change(job_id, status, result)
                    except Exception as notify_error:  # noqa: BLE001
                        logger.debug(
                            f"[ExecutionStatusService] external notify skipped: {notify_error}"
                        )

                    # Event choreography: a run reaching a terminal lifecycle state
                    # may emit a standard event ("completed"/"failed") that triggers
                    # other crews/flows. Fire only on the TRANSITION into that state.
                    # Awaited (so it is reliable even in the crew subprocess, which
                    # exits soon after) but strictly non-fatal — a queue write must
                    # never fail the run's status update. See
                    # services/triggers/emit_service.py.
                    _emit_type = {
                        ExecutionStatus.COMPLETED.value: "completed",
                        ExecutionStatus.FAILED.value: "failed",
                    }.get(status)
                    if _emit_type and prior_status != status.upper():
                        try:
                            from src.services.triggers import emit_for_completed_run

                            # The chain envelope rides in the run's stored inputs
                            # (the trigger consumer stamps correlation_id and
                            # trigger_hops there): threading it through is what
                            # lets emit cap runaway chains and keep one
                            # correlation id across hand-offs.
                            _run_inputs = getattr(updated_execution, "inputs", None)
                            if not isinstance(_run_inputs, dict):
                                _run_inputs = {}
                            try:
                                _hops = int(_run_inputs.get("trigger_hops") or 0)
                            except (TypeError, ValueError):
                                _hops = 0

                            await emit_for_completed_run(
                                execution_type=updated_execution.execution_type,
                                flow_id=updated_execution.flow_id,
                                crew_id=updated_execution.crew_id,
                                group_id=updated_execution.group_id,
                                job_id=job_id,
                                result=result,
                                event_type=_emit_type,
                                correlation_id=_run_inputs.get("correlation_id"),
                                hops=_hops,
                            )
                        except Exception as emit_err:  # noqa: BLE001
                            logger.warning(
                                f"[ExecutionStatusService] emit-on-completion "
                                f"skipped for job_id {job_id}: {emit_err}"
                            )

                    return True
                else:
                    logger.error(
                        f"[ExecutionStatusService] Failed to update execution for job_id: {job_id} (record_id: {record_id}). Update method returned None."
                    )
                    # Rollback might be appropriate here if update returned None unexpectedly
                    await session.rollback()
                    return False

            # Execute the operation with a provided session if available; otherwise fall back.
            # Use execute_db_operation_smart so that when Lakebase is active the
            # execution_history record (which lives in Lakebase) can be found.
            if session is not None:
                return await _update_operation(session)
            return await execute_db_operation_smart(_update_operation)

        except Exception as e:
            logger.error(
                f"[ExecutionStatusService] Error during update/flush/commit for job_id {job_id}: {str(e)}",
                exc_info=True,
            )
            return False

    @staticmethod
    async def update_mlflow_trace_id(
        job_id: str,
        trace_id: str,
        experiment_name: Optional[str] = None,
        session: AsyncSession | None = None,
    ) -> bool:
        """
        Update the MLflow trace ID for an execution.

        Args:
            job_id: Execution ID (string UUID, maps to job_id field)
            trace_id: MLflow trace ID to store
            experiment_name: Optional MLflow experiment name

        Returns:
            True if successful, False otherwise
        """
        # Validate job_id and trace_id
        if not job_id or not isinstance(job_id, str):
            logger.error(f"[ExecutionStatusService] Invalid job_id: {job_id}")
            return False

        if not trace_id or not isinstance(trace_id, str):
            logger.error(f"[ExecutionStatusService] Invalid trace_id: {trace_id}")
            return False

        try:
            # Define the database operation
            async def _update_trace_operation(session: AsyncSession) -> bool:
                repo = ExecutionRepository(session)

                # Find the execution record by job_id
                logger.debug(
                    f"[ExecutionStatusService] Finding execution by job_id: {job_id} to update MLflow trace ID."
                )
                execution_record = await repo.get_execution_by_job_id(job_id=job_id)

                if not execution_record:
                    logger.error(
                        f"[ExecutionStatusService] Execution record not found for job_id: {job_id}. Cannot update MLflow trace ID."
                    )
                    return False

                # Get the integer primary key (id) from the record
                record_id = execution_record.id
                logger.debug(
                    f"[ExecutionStatusService] Found record_id: {record_id} for job_id: {job_id}. Updating MLflow trace ID."
                )

                # Prepare update data
                update_data = {"mlflow_trace_id": trace_id}

                if experiment_name:
                    update_data["mlflow_experiment_name"] = experiment_name

                logger.info(
                    f"[ExecutionStatusService] Updating MLflow trace ID {trace_id} for job_id: {job_id}"
                )

                # Call the repository update method
                updated_execution = await repo.update_execution(
                    execution_id=record_id, data=update_data
                )

                # Flush and commit
                if updated_execution:
                    await session.flush()
                    await session.commit()
                    logger.info(
                        f"[ExecutionStatusService] Successfully updated MLflow trace ID for job_id: {job_id}"
                    )
                    return True
                else:
                    logger.error(
                        f"[ExecutionStatusService] Failed to update MLflow trace ID for job_id: {job_id}"
                    )
                    await session.rollback()
                    return False

            # Execute the operation with a provided session if available; otherwise fall back
            if session is not None:
                return await _update_trace_operation(session)
            return await execute_db_operation_smart(_update_trace_operation)

        except Exception as e:
            logger.error(
                f"[ExecutionStatusService] Error updating MLflow trace ID for job_id {job_id}: {str(e)}",
                exc_info=True,
            )
            return False

    @staticmethod
    async def update_run_name(
        job_id: str, run_name: str, session: AsyncSession | None = None
    ) -> bool:
        """
        Update the run name for an execution.

        Used by the deferred (off-critical-path) run-name generation: executions
        start with an instant placeholder name and are renamed once the LLM
        naming call returns, so starting a run never waits on a model roundtrip.

        Args:
            job_id: Execution ID (string UUID, maps to job_id field)
            run_name: The generated descriptive run name

        Returns:
            True if successful, False otherwise
        """
        if not job_id or not isinstance(job_id, str):
            logger.error(f"[ExecutionStatusService] Invalid job_id: {job_id}")
            return False

        if not run_name or not isinstance(run_name, str):
            logger.error(f"[ExecutionStatusService] Invalid run_name: {run_name}")
            return False

        try:

            async def _update_name_operation(session: AsyncSession) -> bool:
                repo = ExecutionRepository(session)

                execution_record = await repo.get_execution_by_job_id(job_id=job_id)
                if not execution_record:
                    logger.error(
                        f"[ExecutionStatusService] Execution record not found for job_id: {job_id}. Cannot update run name."
                    )
                    return False

                updated_execution = await repo.update_execution(
                    execution_id=execution_record.id, data={"run_name": run_name}
                )

                if updated_execution:
                    await session.flush()
                    await session.commit()
                    logger.info(
                        f"[ExecutionStatusService] Updated run name for job_id {job_id} to '{run_name}'"
                    )
                    return True
                else:
                    logger.error(
                        f"[ExecutionStatusService] Failed to update run name for job_id: {job_id}"
                    )
                    await session.rollback()
                    return False

            if session is not None:
                return await _update_name_operation(session)
            return await _on_private_connection(_update_name_operation)

        except Exception as e:
            logger.error(
                f"[ExecutionStatusService] Error updating run name for job_id {job_id}: {str(e)}",
                exc_info=True,
            )
            return False

    @staticmethod
    async def update_mlflow_evaluation_run_id(
        session: AsyncSession, job_id: str, evaluation_run_id: str
    ) -> bool:
        """
        Update the MLflow evaluation run ID for an execution.

        Args:
            session: Async SQLAlchemy session (from router dependency)
            job_id: Execution ID (string UUID, maps to job_id field)
            evaluation_run_id: MLflow evaluation run ID to store

        Returns:
            True if successful, False otherwise
        """
        logger.info(
            f"[ExecutionStatusService] Updating MLflow evaluation run ID for job_id: {job_id}, evaluation_run_id: {evaluation_run_id}"
        )

        try:
            # Use repository to find and update the execution by job_id
            repo = ExecutionRepository(session)
            execution_record = await repo.get_execution_by_job_id(job_id=job_id)

            if not execution_record:
                logger.warning(
                    f"[ExecutionStatusService] No execution found with job_id: {job_id}"
                )
                return False

            # Update the MLflow evaluation run ID using repository update
            record_id = execution_record.id
            await repo.update_execution(
                execution_id=record_id,
                data={"mlflow_evaluation_run_id": evaluation_run_id},
            )

            # Commit the changes
            await session.commit()
            logger.info(
                f"[ExecutionStatusService] Successfully updated MLflow evaluation run ID for job_id: {job_id}"
            )
            return True

        except Exception as e:
            logger.error(
                f"[ExecutionStatusService] Error updating MLflow evaluation run ID for job_id {job_id}: {str(e)}",
                exc_info=True,
            )
            return False

    @staticmethod
    async def get_status(
        execution_id: str, session: AsyncSession | None = None
    ) -> Optional[Any]:
        """
        Get the status of an execution from the database.

        Args:
            execution_id: Execution ID

        Returns:
            Execution object or None if not found
        """
        # Validate execution_id
        if not execution_id or not isinstance(execution_id, str):
            logger.error(
                f"[ExecutionStatusService] Invalid execution_id: {execution_id}"
            )
            return None

        try:
            # Define the database operation
            async def _get_operation(session: AsyncSession) -> Any:
                repo = ExecutionRepository(session)
                return await repo.get_execution_by_job_id(job_id=execution_id)

            # Execute the operation with a provided session if available; otherwise fall back
            if session is not None:
                return await _get_operation(session)
            return await execute_db_operation_smart(_get_operation)

        except Exception as e:
            logger.error(f"Error getting execution status: {str(e)}")
            return None

    @staticmethod
    async def _fill_harness(
        session: AsyncSession, execution_data: Dict[str, Any]
    ) -> None:
        """Record which agent runtime this run uses, if the caller did not say.

        Decided ONCE, here, and read back from the row forever after — a run
        that started before an engine switch has to finish on the engine it
        started on, and its resume has to continue there. See
        ``services/execution/harness_choice.py``.

        Takes the session it is given rather than opening one. The no-session
        branch below writes this row on a PRIVATE connection on purpose; asking
        the router for a second session here would quietly reintroduce the
        shared connection that branch exists to avoid.

        Never raises: a run must not fail because the engine setting could not
        be read. A NULL column reads as "kasal", which is what every run before
        this column existed actually used.
        """
        if execution_data.get("harness"):
            return
        try:
            from src.services.settings.engine import EngineConfigService

            execution_data["harness"] = await EngineConfigService(session).get_harness()
        except Exception as e:  # noqa: BLE001 — never fail a run over this
            logger.warning(
                f"[ExecutionStatusService] Could not resolve the execution "
                f"engine ({e}); leaving it unrecorded"
            )

    @staticmethod
    async def create_execution(
        execution_data: Dict[str, Any],
        group_context: Optional["GroupContext"] = None,
        session: AsyncSession | None = None,
    ) -> bool:
        """
        Create a new execution record in the database with group context.

        Args:
            execution_data: Dictionary with execution data
            group_context: Group context for multi-group data isolation

        Returns:
            True if successful, False otherwise
        """
        from src.db.session import get_isolated_db_session
        from src.repositories.execution_repository import ExecutionRepository
        from src.services.execution.stored_inputs import strip_run_credentials

        # Validate job_id
        job_id = execution_data.get("job_id")
        if not job_id or not isinstance(job_id, str):
            logger.error(
                f"[ExecutionStatusService] Invalid job_id in execution data: {job_id}"
            )
            return False

        # The row records the run; the caller's credentials are not part of it.
        if "inputs" in execution_data:
            execution_data["inputs"] = strip_run_credentials(execution_data["inputs"])

        try:
            # Add group information to execution data if group context is provided
            if group_context:
                execution_data["group_id"] = group_context.primary_group_id
                execution_data["group_email"] = group_context.group_email
                logger.info(
                    f"[ExecutionStatusService] Adding group context to execution: group_id={group_context.primary_group_id}, groups={group_context.group_ids}, email={group_context.group_email}"
                )

            # Prefer using a provided session (router-injected). Fallback to internal factory for backward compatibility.
            if session is not None:
                repo = ExecutionRepository(session)

                # Check if record already exists (with group filtering if available)
                group_ids = group_context.group_ids if group_context else None
                existing = await repo.get_execution_by_job_id(
                    job_id=job_id, group_ids=group_ids
                )
                if existing:
                    logger.info(
                        f"[ExecutionStatusService] Execution record with job_id: {job_id} already exists, skipping creation"
                    )
                    return True

                # Create execution record
                logger.debug(
                    f"[ExecutionStatusService] Creating execution record with job_id: {job_id}"
                )
                await ExecutionStatusService._fill_harness(session, execution_data)
                await repo.create_execution(data=execution_data)

                # Explicitly commit transaction
                await session.commit()

                logger.info(
                    f"[ExecutionStatusService] Successfully created execution record with job_id: {job_id}"
                )

                # Broadcast SSE event so frontend shows the new job immediately
                await ExecutionStatusService._broadcast_execution_created(
                    execution_data
                )

                return True
            else:
                # No caller-supplied session: write the parent row on a PRIVATE
                # connection (get_isolated_db_session = a dedicated NullPool engine
                # on SQLite). The helper used here before rode the shared
                # StaticPool connection, so a concurrent run's commit/rollback — or
                # the request session being closed when the response returned, while
                # this still ran in a background task ("sqlite3.ProgrammingError:
                # Cannot operate on a closed database") — could silently discard the
                # INSERT. The crew subprocess then kept writing execution_logs on its
                # own connection, leaving an orphaned run (logs, no executionhistory
                # row) that every status poll 404s on forever. A private connection
                # commits this row independently and durably.
                async with get_isolated_db_session() as session:
                    # Create repository instance
                    repo = ExecutionRepository(session)

                    # Check if record already exists (with group filtering if available)
                    group_ids = group_context.group_ids if group_context else None
                    existing = await repo.get_execution_by_job_id(
                        job_id=job_id, group_ids=group_ids
                    )
                    if existing:
                        logger.info(
                            f"[ExecutionStatusService] Execution record with job_id: {job_id} already exists, skipping creation"
                        )
                        return True

                    # Create execution record
                    logger.debug(
                        f"[ExecutionStatusService] Creating execution record with job_id: {job_id}"
                    )
                    await ExecutionStatusService._fill_harness(session, execution_data)
                    await repo.create_execution(data=execution_data)

                    # Explicitly commit transaction
                    await session.commit()

                    logger.info(
                        f"[ExecutionStatusService] Successfully created execution record with job_id: {job_id}"
                    )

                    # Broadcast SSE event so frontend shows the new job immediately
                    await ExecutionStatusService._broadcast_execution_created(
                        execution_data
                    )

                    return True
        except Exception as e:
            logger.error(
                f"[ExecutionStatusService] Error creating execution record: {e}",
                exc_info=True,
            )
            return False

    @staticmethod
    async def broadcast_execution_created(execution_data: Dict[str, Any]) -> None:
        """Announce a new run over SSE — public entry for callers that create
        rows through ``ExecutionService.create_run_record`` instead of
        ``create_execution`` (trigger consumer, scheduler). Without it the UI
        first learns of the run from a status event that has no ``run_name``
        and invents a placeholder ("Run <id>")."""
        await ExecutionStatusService._broadcast_execution_created(execution_data)

    @staticmethod
    async def _broadcast_execution_created(execution_data: Dict[str, Any]) -> None:
        """Broadcast an SSE event when a new execution is created."""
        try:
            from datetime import datetime as dt

            job_id = execution_data.get("job_id", "")
            created_at: Any = execution_data.get("created_at")
            if hasattr(created_at, "isoformat"):
                created_at = created_at.isoformat()
            elif not isinstance(created_at, str):
                created_at = dt.utcnow().isoformat()

            event_data = {
                "job_id": job_id,
                "status": execution_data.get("status", "RUNNING"),
                "run_name": execution_data.get("run_name", ""),
                "execution_type": execution_data.get("execution_type", "crew"),
                "created_at": created_at,
                "updated_at": dt.now().isoformat(),
                "group_id": execution_data.get("group_id"),
            }

            event = SSEEvent(
                data=event_data,
                event="execution_update",
                id=f"{job_id}_created",
            )
            sent_count = await sse_manager.broadcast_to_job(job_id, event)
            logger.info(
                f"[ExecutionStatusService] Broadcasted execution_created SSE for job_id={job_id} to {sent_count} clients"
            )
        except Exception as sse_error:
            logger.warning(
                f"[ExecutionStatusService] Failed to broadcast execution_created SSE: {sse_error}"
            )
