import asyncio
import logging
import uuid
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from typing import Dict, Optional, Set

from sqlalchemy.ext.asyncio import AsyncSession

from src.config.settings import settings
from src.core.exceptions import BadRequestError, KasalError, NotFoundError
from src.core.logger import LoggerManager
from src.db.database_router import get_smart_db_session
from src.models.schedule import Schedule
from src.repositories.schedule_repository import ScheduleRepository
from src.schemas.execution import (
    EXECUTION_TYPES,
    CrewConfig,
    ExecutionNameGenerationRequest,
)
from src.schemas.schedule import (
    ScheduleCreate,
    ScheduleCreateFromExecution,
    ScheduleListResponse,
    ScheduleResponse,
    ScheduleUpdate,
    ToggleResponse,
)
from src.services.execution.kasal_service import JobStatus, KasalExecutionService
from src.services.execution.service import ExecutionService
from src.services.execution.stored_inputs import mask_run_inputs
from src.services.scheduling.jobs import SchedulerJobsMixin, first_agent_llm
from src.services.scheduling.retire import retire_schedule
from src.services.scheduling.saved_targets import (
    SavedTargetGone,
    schedule_crew_id,
    schedule_target_from_run,
    schedule_timezone,
    use_saved_target,
)
from src.utils.cron_utils import calculate_next_run_from_last
from src.utils.model_config import DEFAULT_ENGINE_MODEL
from src.utils.user_context import GroupContext, UserContext

logger = logging.getLogger(__name__)
logger_manager = LoggerManager.get_instance()

# Define DB_PATH from settings
DB_PATH = str(settings.DATABASE_URI).replace("sqlite:///", "")


class SchedulerService(SchedulerJobsMixin):
    """
    Service for scheduler operations.
    Acts as an intermediary between the API router and the repository.
    """

    def __init__(self, session: AsyncSession):
        """
        Initialize service with database session.

        Args:
            session: SQLAlchemy async session
        """
        self.repository = ScheduleRepository(session)
        # Runs are ANOTHER domain: read them through ExecutionService rather than
        # reaching into its repository. `get_execution_record` exists precisely so
        # this caller does not have to — it returns the ORM row AND takes group_ids.
        self.execution_service = ExecutionService(session)
        self.session = session
        self._running_tasks: Set[asyncio.Task] = set()

    async def create_schedule(
        self,
        schedule_data: ScheduleCreate,
        group_context: Optional[GroupContext] = None,
    ) -> ScheduleResponse:
        """
        Create a new schedule.

        Args:
            schedule_data: Schedule data for creation

        Returns:
            ScheduleResponse of created schedule

        Raises:
            HTTPException: If schedule creation fails
        """
        try:
            # Calculate next run time, on the schedule's own clock
            next_run = calculate_next_run_from_last(
                schedule_data.cron_expression, None, schedule_data.timezone
            )

            # Create schedule with tenant context
            schedule_dict = schedule_data.model_dump()
            schedule_dict["next_run_at"] = next_run

            # Add group context if provided
            if group_context:
                schedule_dict["group_id"] = group_context.primary_group_id
                schedule_dict["created_by_email"] = group_context.group_email

            schedule = await self.repository.create(schedule_dict)

            return ScheduleResponse.model_validate(schedule)
        except ValueError as e:
            logger.error(f"Invalid cron expression: {str(e)}")
            raise BadRequestError(detail=f"Invalid cron expression: {str(e)}") from e
        except Exception as e:
            logger.error(f"Failed to create schedule: {str(e)}")
            raise KasalError(detail=f"Failed to create schedule: {str(e)}") from e

    async def create_schedule_from_execution(
        self,
        schedule_data: ScheduleCreateFromExecution,
        group_context: Optional[GroupContext] = None,
    ) -> ScheduleResponse:
        """
        Create a new schedule based on an existing execution.
        Supports both crew and flow executions.

        Args:
            schedule_data: Schedule data for creation including execution_id
            group_context: Group context for group isolation

        Returns:
            ScheduleResponse of created schedule

        Raises:
            HTTPException: If execution not found or schedule creation fails
        """
        try:
            # Get the execution history to extract the configuration.
            # SECURITY: scope the lookup to the caller's groups so a schedule
            # can only be created from an execution the caller's group owns
            # (prevents cross-tenant config/prompt exfiltration via arbitrary
            # execution_id). Falls back to unscoped lookup only when no group
            # context is available (e.g. local/non-multitenant mode).
            group_ids = group_context.group_ids if group_context else None
            execution = await self.execution_service.get_execution_record(
                schedule_data.execution_id, group_ids=group_ids
            )
            if not execution:
                raise NotFoundError(
                    detail=f"Execution with ID {schedule_data.execution_id} not found"
                )

            inputs = execution.inputs if execution.inputs else {}
            execution_type = _schedulable_type(execution, inputs)

            # Create base schedule dictionary
            schedule_dict = {
                "name": schedule_data.name,
                "cron_expression": schedule_data.cron_expression,
                "execution_type": execution_type,
                "inputs": inputs.get("inputs", {}),
                "is_active": schedule_data.is_active,
                "timezone": schedule_data.timezone,
                "next_run_at": calculate_next_run_from_last(
                    schedule_data.cron_expression, None, schedule_data.timezone
                ),
            }
            # The saved crew or flow the run came from, not the run's masked
            # copy of it (see saved_targets).
            target = await schedule_target_from_run(
                self.session, execution, execution_type, group_context
            )
            schedule_dict.update(target)
            agents_yaml = target.get("agents_yaml") or {}

            # The run's model, else (for a crew) its first agent's llm.
            model = inputs.get("model")
            if not model and execution_type != "flow":
                model = first_agent_llm(agents_yaml)

            logger_manager.scheduler.info(
                "Creating %s schedule from execution %s: crew_id=%s, flow_id=%s, "
                "%d agents",
                execution_type,
                schedule_data.execution_id,
                target.get("crew_id"),
                target.get("flow_id"),
                len(agents_yaml),
            )

            schedule_dict["model"] = model or DEFAULT_ENGINE_MODEL

            # Add group context if provided
            if group_context:
                schedule_dict["group_id"] = group_context.primary_group_id
                schedule_dict["created_by_email"] = group_context.group_email

            schedule = await self.repository.create(schedule_dict)

            return ScheduleResponse.model_validate(schedule)
        except KasalError:
            raise
        except ValueError as e:
            logger.error(f"Invalid cron expression: {str(e)}")
            raise BadRequestError(detail=f"Invalid cron expression: {str(e)}") from e
        except Exception as e:
            logger.error(f"Failed to create schedule from execution: {str(e)}")
            raise KasalError(
                detail=f"Failed to create schedule from execution: {str(e)}"
            ) from e

    async def get_all_schedules(
        self, group_context: Optional[GroupContext] = None
    ) -> ScheduleListResponse:
        """
        Get all schedules.

        Returns:
            ScheduleListResponse with list of schedules
        """
        logger.debug(
            "get_all_schedules called for group %s",
            getattr(group_context, "primary_group_id", None),
        )
        if group_context and group_context.primary_group_id:
            logger.debug(f"Filtering by group_id: {group_context.primary_group_id}")
            schedules = await self.repository.find_by_group(
                group_context.primary_group_id
            )
        else:
            # SECURITY: fail closed — an API caller with no resolvable group must
            # NOT receive every tenant's schedules. Internal scheduler loops use
            # repository.find_all() directly, not this group-aware method.
            logger.warning(
                "get_all_schedules called without a valid group context — returning empty list"
            )
            schedules = []

        logger.debug(f"Found {len(schedules)} schedules")
        for schedule in schedules:
            logger.debug(
                f"  Schedule ID: {schedule.id}, Name: {schedule.name}, Group: {schedule.group_id}"
            )

        return ScheduleListResponse(
            schedules=[
                ScheduleResponse.model_validate(schedule) for schedule in schedules
            ],
            count=len(schedules),
        )

    async def get_schedule_by_id_with_group_check(
        self, schedule_id: int, group_context: Optional[GroupContext] = None
    ) -> ScheduleResponse:
        """
        Get a schedule by ID with group isolation.

        Args:
            schedule_id: ID of the schedule to retrieve
            group_context: Group context for isolation

        Returns:
            ScheduleResponse if schedule found and belongs to group

        Raises:
            HTTPException: If schedule not found or doesn't belong to group
        """
        schedule = await self.repository.find_by_id(schedule_id)
        if not schedule:
            raise NotFoundError(detail=f"Schedule with ID {schedule_id} not found")

        # Check group access
        if group_context and group_context.primary_group_id:
            if schedule.group_id != group_context.primary_group_id:
                raise NotFoundError(detail=f"Schedule with ID {schedule_id} not found")

        return ScheduleResponse.model_validate(schedule)

    async def update_schedule(
        self, schedule_id: int, schedule_data: ScheduleUpdate
    ) -> ScheduleResponse:
        """
        Update a schedule.

        Args:
            schedule_id: ID of the schedule to update
            schedule_data: New schedule data

        Returns:
            ScheduleResponse of updated schedule

        Raises:
            HTTPException: If schedule not found or update fails
        """
        try:
            # Only the fields the caller sent: an omitted timezone or flow_id
            # keeps its stored value instead of being reset to the default.
            schedule = await self.repository.update(
                schedule_id, schedule_data.model_dump(exclude_unset=True)
            )
            if not schedule:
                raise NotFoundError(detail=f"Schedule with ID {schedule_id} not found")

            return ScheduleResponse.model_validate(schedule)
        except KasalError:
            raise
        except ValueError as e:
            logger.error(f"Invalid cron expression: {str(e)}")
            raise BadRequestError(detail=f"Invalid cron expression: {str(e)}") from e
        except Exception as e:
            logger.error(f"Failed to update schedule: {str(e)}")
            raise KasalError(detail=f"Failed to update schedule: {str(e)}") from e

    async def update_schedule_with_group_check(
        self,
        schedule_id: int,
        schedule_data: ScheduleUpdate,
        group_context: Optional[GroupContext] = None,
    ) -> ScheduleResponse:
        """
        Update a schedule with group isolation.

        Args:
            schedule_id: ID of the schedule to update
            schedule_data: New schedule data
            group_context: Group context for isolation

        Returns:
            ScheduleResponse of updated schedule

        Raises:
            HTTPException: If schedule not found, doesn't belong to group, or update fails
        """
        try:
            # First check if schedule exists and belongs to group
            schedule = await self.repository.find_by_id(schedule_id)
            if not schedule:
                raise NotFoundError(detail=f"Schedule with ID {schedule_id} not found")

            # Check group access
            if group_context and group_context.primary_group_id:
                if schedule.group_id != group_context.primary_group_id:
                    raise NotFoundError(
                        detail=f"Schedule with ID {schedule_id} not found"
                    )

            # Only the fields the caller sent (see update_schedule).
            schedule = await self.repository.update(
                schedule_id, schedule_data.model_dump(exclude_unset=True)
            )
            return ScheduleResponse.model_validate(schedule)
        except KasalError:
            raise
        except ValueError as e:
            logger.error(f"Invalid cron expression: {str(e)}")
            raise BadRequestError(detail=f"Invalid cron expression: {str(e)}") from e
        except Exception as e:
            logger.error(f"Failed to update schedule: {str(e)}")
            raise KasalError(detail=f"Failed to update schedule: {str(e)}") from e

    async def delete_schedule(self, schedule_id: int) -> Dict[str, str]:
        """
        Delete a schedule.

        Args:
            schedule_id: ID of the schedule to delete

        Returns:
            Success message

        Raises:
            HTTPException: If schedule not found or deletion fails
        """
        try:
            # Delete schedule
            deleted = await self.repository.delete(schedule_id)
            if not deleted:
                raise NotFoundError(detail=f"Schedule with ID {schedule_id} not found")

            return {"message": "Schedule deleted successfully"}
        except KasalError:
            raise
        except Exception as e:
            logger.error(f"Failed to delete schedule: {str(e)}")
            raise KasalError(detail=f"Failed to delete schedule: {str(e)}") from e

    async def delete_schedule_with_group_check(
        self, schedule_id: int, group_context: Optional[GroupContext] = None
    ) -> Dict[str, str]:
        """
        Delete a schedule with group isolation.

        Args:
            schedule_id: ID of the schedule to delete
            group_context: Group context for isolation

        Returns:
            Success message

        Raises:
            HTTPException: If schedule not found, doesn't belong to group, or deletion fails
        """
        try:
            # First check if schedule exists and belongs to group
            schedule = await self.repository.find_by_id(schedule_id)
            if not schedule:
                raise NotFoundError(detail=f"Schedule with ID {schedule_id} not found")

            # Check group access
            if group_context and group_context.primary_group_id:
                if schedule.group_id != group_context.primary_group_id:
                    raise NotFoundError(
                        detail=f"Schedule with ID {schedule_id} not found"
                    )

            # Delete schedule
            await self.repository.delete(schedule_id)
            return {"message": "Schedule deleted successfully"}
        except KasalError:
            raise
        except Exception as e:
            logger.error(f"Failed to delete schedule: {str(e)}")
            raise KasalError(detail=f"Failed to delete schedule: {str(e)}") from e

    async def toggle_schedule(self, schedule_id: int) -> ToggleResponse:
        """
        Toggle a schedule's active state.

        Args:
            schedule_id: ID of the schedule to toggle

        Returns:
            ToggleResponse of updated schedule

        Raises:
            HTTPException: If schedule not found or toggle fails
        """
        try:
            # Toggle schedule
            schedule = await self.repository.toggle_active(schedule_id)
            if not schedule:
                raise NotFoundError(detail=f"Schedule with ID {schedule_id} not found")

            return ToggleResponse.model_validate(schedule)
        except KasalError:
            raise
        except Exception as e:
            logger.error(f"Failed to toggle schedule: {str(e)}")
            raise KasalError(detail=f"Failed to toggle schedule: {str(e)}") from e

    async def toggle_schedule_with_group_check(
        self, schedule_id: int, group_context: Optional[GroupContext] = None
    ) -> ToggleResponse:
        """
        Toggle a schedule's active state with group isolation.

        Args:
            schedule_id: ID of the schedule to toggle
            group_context: Group context for isolation

        Returns:
            ToggleResponse of updated schedule

        Raises:
            HTTPException: If schedule not found, doesn't belong to group, or toggle fails
        """
        try:
            # First check if schedule exists and belongs to group
            schedule = await self.repository.find_by_id(schedule_id)
            if not schedule:
                raise NotFoundError(detail=f"Schedule with ID {schedule_id} not found")

            # Check group access
            if group_context and group_context.primary_group_id:
                if schedule.group_id != group_context.primary_group_id:
                    raise NotFoundError(
                        detail=f"Schedule with ID {schedule_id} not found"
                    )

            # Toggle schedule
            schedule = await self.repository.toggle_active(schedule_id)
            return ToggleResponse.model_validate(schedule)
        except KasalError:
            raise
        except Exception as e:
            logger.error(f"Failed to toggle schedule: {str(e)}")
            raise KasalError(detail=f"Failed to toggle schedule: {str(e)}") from e

    async def run_schedule_job(
        self, schedule_id: int, config: CrewConfig, execution_time: datetime
    ) -> None:
        """
        Run a scheduled job. Supports both crew and flow executions.

        Args:
            schedule_id: ID of the schedule to run
            config: Job configuration (supports both crew and flow)
            execution_time: Time when the job was triggered
        """
        try:
            # Generate job ID and determine execution type
            job_id = str(uuid.uuid4())
            model = config.model or DEFAULT_ENGINE_MODEL
            execution_type = getattr(config, "execution_type", "crew") or "crew"

            # Router-aware, not the raw factory: `schedules` lives in Lakebase
            # when it is enabled, and the raw async_session_factory is a snapshot
            # that only points there if activate_lakebase() ran in this process
            # (boot or subprocess — never a runtime /lakebase/enable). Reading the
            # wrong database here means the schedule is "not found" and the run is
            # skipped silently. A context manager, not `async for`: a break OR a
            # return in the loop abandons the generator before it commits/closes.
            async with asynccontextmanager(get_smart_db_session)() as session:
                # Get the schedule to retrieve group information
                repo = ScheduleRepository(session)
                schedule = await repo.find_by_id(schedule_id)
                if not schedule:
                    logger_manager.scheduler.error(f"Schedule {schedule_id} not found")
                    return

                from src.services.execution.config import run_freeze

                group_context = GroupContext(
                    group_ids=[schedule.group_id] if schedule.group_id else [],
                    group_email=schedule.created_by_email,
                )
                # This job is its own asyncio task, so the context is this run's
                # alone. Without it every LLM call made before the run starts
                # (the run name) fails "group_id is required for API key
                # operations" and the run is named by timestamp.
                UserContext.set_group_context(group_context)
                # A schedule of a saved crew or flow runs it as it is now; one
                # whose crew or flow is gone is turned off, with a failed run
                # that says why.
                try:
                    await use_saved_target(session, config, group_context)
                except SavedTargetGone as gone:
                    await retire_schedule(session, schedule, str(gone), execution_time)
                    return
                # A schedule may ask for "auto": it is resolved per run, here,
                # before the run is named, recorded or started.
                auto = await run_freeze.resolve(config, session, group_context)
                model = config.model or DEFAULT_ENGINE_MODEL

                run_name = await _run_name(
                    config, execution_type, model, job_id, group_context
                )
                logger_manager.scheduler.info(
                    "Running scheduled %s job %s for schedule %s",
                    execution_type,
                    job_id,
                    schedule_id,
                )
                # Naive UTC, like every other executionhistory timestamp
                execution_time_naive = _naive_utc(execution_time)

                # Runs belong to ExecutionService, so it builds the row — this used
                # to construct the model and call its repository directly.
                # ExecutionHistory.planning is a historical column kept for old rows;
                # Kasal no longer models planning, so it keeps its column default.
                # commit=True: this session is the scheduler's own and the row must
                # be visible to the run we are about to spawn.
                await ExecutionService.create_run_record(
                    session,
                    job_id=job_id,
                    run_name=run_name,
                    # The run's record, masked by the rule every launch path
                    # shares; the run itself is handed ``config``.
                    inputs=mask_run_inputs(_run_record_config(config, execution_type)),
                    execution_type=execution_type,
                    group_id=schedule.group_id,
                    group_email=schedule.created_by_email,
                    flow_id=config.flow_id if execution_type == "flow" else None,
                    # The schedule's saved crew (schedule.crew_id, set when it
                    # was made from a run of a saved crew). Without it the run
                    # records no crew_id and emit-on-completion can never match
                    # it to an emit rule.
                    crew_id=getattr(config, "crew_id", None),
                    trigger_type="scheduled",
                    created_at=execution_time_naive,
                )
                run_freeze.record(auto, job_id, group_context)

                # No Databricks credentials are exported into os.environ here:
                # the process env is shared by every workspace, and the run
                # resolves its own auth (get_auth_context) for its group.

                # Add execution to memory
                KasalExecutionService.add_execution_to_memory(
                    execution_id=job_id,
                    status=JobStatus.PENDING.value,
                    run_name=run_name,
                    created_at=execution_time_naive,
                )

                # Run the job using ExecutionService which handles both crew and flow
                await ExecutionService.run_crew_execution(
                    execution_id=job_id,
                    config=config,
                    execution_type=execution_type,
                    group_context=group_context,
                    session=session,
                )

                # Update schedule after execution
                repo = ScheduleRepository(session)
                await repo.update_after_execution(schedule_id, execution_time)
                await session.commit()

                logger_manager.scheduler.info(
                    f"Successfully ran {execution_type} schedule {schedule_id}."
                )

        except Exception as job_error:
            logger_manager.scheduler.error(
                "Error running job for schedule %s: %s", schedule_id, job_error
            )
            await self._record_failed_attempt(schedule_id, execution_time)

    async def _record_failed_attempt(
        self, schedule_id: int, execution_time: datetime
    ) -> None:
        """Mark the schedule as run even though its job failed, so it moves on."""
        try:
            async with asynccontextmanager(get_smart_db_session)() as session:
                repo = ScheduleRepository(session)
                await repo.update_after_execution(schedule_id, execution_time)
                await session.commit()
        except Exception as update_error:
            logger_manager.scheduler.error(
                "Error updating schedule %s after job failure: %s",
                schedule_id,
                update_error,
            )

    async def _retire_quietly(
        self, schedule: Schedule, reason: str, when: datetime
    ) -> None:
        """``retire_schedule`` on its own session, logging rather than raising.

        The loop's session and the rest of this tick's due schedules are left
        alone if it fails; the schedule stays due and is tried next tick.
        """
        try:
            async with asynccontextmanager(get_smart_db_session)() as session:
                await retire_schedule(session, schedule, reason, when)
        except Exception:  # noqa: BLE001 — one schedule must not stop the rest
            logger_manager.scheduler.exception(
                "Could not turn off schedule %s; trying again next tick", schedule.id
            )

    async def check_and_run_schedules(self) -> None:
        """
        Check for due schedules and run them.
        This is the main scheduler loop that runs continuously.
        """
        logger_manager.scheduler.info("Schedule checker started and running")

        while True:
            try:
                self._running_tasks = {
                    task for task in self._running_tasks if not task.done()
                }
                now_utc = datetime.now(timezone.utc)
                logger_manager.scheduler.debug(
                    "Checking for due schedules at %s (UTC); %d running",
                    now_utc,
                    len(self._running_tasks),
                )
                # Find due schedules. Same router as the write above, or the
                # poller reads a table nothing is updating and no schedule ever
                # appears due. Only the DUE ones: this runs every minute, and
                # listing every tenant's schedules into the log each tick was a
                # full-table read for a debug line.
                async for session in get_smart_db_session():
                    repo = ScheduleRepository(session)
                    # Timezone-naive for the database comparison
                    due_schedules = await repo.find_due_schedules(
                        now_utc.replace(tzinfo=None)
                    )
                    if due_schedules:
                        logger_manager.scheduler.info(
                            "Found %d schedules due to run", len(due_schedules)
                        )
                    for schedule in due_schedules:
                        await self._start_due_schedule(session, schedule, now_utc)

                await self._reap_finished_tasks()
                await asyncio.sleep(60)
            except Exception as e:
                logger_manager.scheduler.error("Error in schedule checker: %s", e)
                await asyncio.sleep(60)

    async def _start_due_schedule(
        self, session: AsyncSession, schedule: Schedule, now_utc: datetime
    ) -> None:
        """Start one due schedule's run and move it to its next run time.

        A schedule that cannot run (an unreadable cron line or timezone, an
        execution type Kasal does not run) is turned off, saying why, rather
        than left due to fail again every tick.
        """
        execution_type = getattr(schedule, "execution_type", "crew") or "crew"
        # Keys only: the specs can carry decrypted tool_configs.
        logger_manager.scheduler.info(
            "Starting schedule %s - %s: execution_type=%s, agents=%s, tasks=%s, "
            "input keys=%s, model=%s",
            schedule.id,
            schedule.name,
            execution_type,
            sorted(schedule.agents_yaml or {}),
            sorted(schedule.tasks_yaml or {}),
            sorted(schedule.inputs or {}),
            schedule.model,
        )
        try:
            next_run = calculate_next_run_from_last(
                schedule.cron_expression, now_utc, schedule_timezone(schedule)
            )
        except ValueError as unreadable:
            await self._retire_quietly(
                schedule,
                f"Its cron line or timezone cannot be read "
                f"({unreadable}), so the schedule was turned off.",
                now_utc,
            )
            return
        if str(execution_type).lower() not in EXECUTION_TYPES:
            # Saved before the type was validated: it would fail CrewConfig
            # every tick.
            await self._retire_quietly(
                schedule,
                f"Its execution type {execution_type!r} is not "
                "one Kasal runs, so the schedule was turned off.",
                now_utc,
            )
            return
        task = asyncio.create_task(
            self.run_schedule_job(
                schedule.id, _schedule_config(schedule, execution_type), now_utc
            ),
            name=f"schedule_{schedule.id}_{now_utc.isoformat()}",
        )
        self._running_tasks.add(task)
        schedule.next_run_at = next_run
        await session.commit()

    async def _reap_finished_tasks(self) -> None:
        """Log the error of every finished run task that failed."""
        for task in list(self._running_tasks):
            if not task.done():
                continue
            try:
                await task
            except Exception as e:
                logger_manager.scheduler.error(
                    "Task %s failed with error: %s", task.get_name(), e
                )

    async def start_scheduler(self, interval_seconds: int = 60) -> None:
        """
        Start the scheduler with a background task.

        Args:
            interval_seconds: Interval in seconds between schedule checks
        """
        logger.info("Starting scheduler background task...")

        async def scheduler_loop() -> None:
            while True:
                try:
                    await self.check_and_run_schedules()
                except Exception as e:
                    logger.error(f"Error in scheduler loop: {e}")
                await asyncio.sleep(interval_seconds)

        # Create and store the task
        task = asyncio.create_task(scheduler_loop())
        self._running_tasks.add(task)

        # Add done callback to remove task from set when done
        def task_done_callback(task: asyncio.Task[None]) -> None:
            self._running_tasks.discard(task)
            if task.done() and not task.cancelled():
                exc = task.exception()
                if exc:
                    logger.error(f"Scheduler task failed: {exc}")

        task.add_done_callback(task_done_callback)
        logger.info("Scheduler background task started successfully.")

    async def shutdown(self) -> None:
        """
        Shutdown the scheduler and cancel all running tasks.
        """
        logger.info("Shutting down scheduler...")
        if not self._running_tasks:
            logger.info("No running tasks to cancel.")
            return

        logger.info(f"Cancelling {len(self._running_tasks)} running tasks...")
        # Create a copy of the set to avoid "Set changed size during iteration" error
        tasks_to_cancel = self._running_tasks.copy()

        # Cancel all tasks
        for task in tasks_to_cancel:
            task.cancel()

        # Wait for all tasks to complete
        for task in tasks_to_cancel:
            try:
                await task
            except asyncio.CancelledError:
                pass
            except Exception as e:
                logger.error(f"Error cancelling task: {e}")

        self._running_tasks.clear()
        logger.info("Scheduler shutdown complete.")


def _naive_utc(moment: datetime) -> datetime:
    """``moment`` in UTC without a timezone; a naive one is taken as UTC already."""
    if moment.tzinfo is None:
        return moment
    return moment.astimezone(timezone.utc).replace(tzinfo=None)


async def _run_name(
    config: CrewConfig,
    execution_type: str,
    model: str,
    job_id: str,
    group_context: GroupContext,
) -> str:
    """A scheduled run's name: generated from a crew's agents and tasks; a flow's
    (and a crew's the generator could not name) carries its job id."""
    if execution_type == "flow":
        return f"Scheduled Flow {job_id[:8]}"
    request = ExecutionNameGenerationRequest(
        agents_yaml=config.agents_yaml or {},
        tasks_yaml=config.tasks_yaml or {},
        model=model,
    )
    response = await ExecutionService().generate_execution_name(request, group_context)
    return str(response.get("name", f"Scheduled Run {job_id[:8]}"))


def _run_record_config(config: CrewConfig, execution_type: str) -> Dict[str, object]:
    """What a scheduled run's history row records of its configuration."""
    record: Dict[str, object] = {
        "agents_yaml": config.agents_yaml or {},
        "tasks_yaml": config.tasks_yaml or {},
        "inputs": config.inputs or {},
        "model": config.model,
        "execution_type": execution_type,
    }
    if execution_type != "flow":
        return record
    if config.flow_id:
        record["flow_id"] = str(config.flow_id)
    flow_fields = {
        "nodes": config.nodes,
        "edges": config.edges,
        "flow_config": config.flow_config,
    }
    record.update({name: value for name, value in flow_fields.items() if value})
    return record


def _schedule_config(schedule: Schedule, execution_type: str) -> CrewConfig:
    """The run configuration a schedule row describes; None columns read as empty
    (flow schedules leave the crew specs unset)."""
    return CrewConfig(
        agents_yaml=schedule.agents_yaml or {},
        tasks_yaml=schedule.tasks_yaml or {},
        inputs=schedule.inputs or {},
        model=schedule.model,
        # A saved crew's own setting replaces this, and its inputs' engine keys,
        # in use_saved_target.
        reasoning=False,
        execution_type=execution_type,
        schema_detection_enabled=True,
        flow_id=str(schedule.flow_id) if getattr(schedule, "flow_id", None) else None,
        nodes=getattr(schedule, "nodes", None),
        edges=getattr(schedule, "edges", None),
        flow_config=getattr(schedule, "flow_config", None),
        crew_id=schedule_crew_id(schedule),
    )


def _schedulable_type(execution: object, inputs: Dict[str, object]) -> str:
    """How a schedule made from ``execution`` runs: its type, with a chat turn
    ("agent") scheduled as the crew it re-runs as. Its stored inputs are
    crew-shaped (agents_yaml + tasks_yaml for the one assistant), and the
    schedule trigger dispatches crew or flow."""
    execution_type = getattr(execution, "execution_type", None) or inputs.get(
        "execution_type", "crew"
    )
    return "crew" if execution_type == "agent" else str(execution_type)
