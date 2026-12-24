"""Run records: the ``execution_history`` accessors and the in-memory run registry.

``RunRecordService`` owns reads and writes of ``execution_history`` rows and the
class-level registry of runs started in this process. It is the LEAF that the rest
of the execution package and the path packages reach for when they need a run
record. It never launches anything: it does not import the engine, the Kasal
service, the status service, the harness decision module or any path package.

``ExecutionService`` (``services/execution/service.py``) subclasses it, so every
accessor here stays reachable as ``ExecutionService.<name>``. The launcher methods
(create, run, resume, stop) stay on ``ExecutionService``.
"""

import asyncio
import logging
import uuid
from datetime import datetime
from typing import Dict, List, Mapping, Optional, Tuple, TypedDict, Union

from sqlalchemy import Row
from sqlalchemy.ext.asyncio import AsyncSession

from src.core.logger import LoggerManager
from src.models.execution_history import ExecutionHistory
from src.schemas.execution import ExecutionStatus
from src.services.execution.stored_inputs import strip_run_credentials

logger = logging.getLogger(__name__)
exec_logger = LoggerManager.get_instance().crew


class RunRegistryEntry(TypedDict, total=False):
    """One run in the in-memory registry. Keys are set as the run moves on."""

    execution_id: str
    status: str
    created_at: datetime
    run_name: Optional[str]
    output: str
    group_id: Optional[str]
    group_email: Optional[str]
    task: asyncio.Task[None]
    stop_requested: bool


class RunRecordService:
    """Read and write ``execution_history`` rows, and the in-memory run registry.

    Attributes:
        executions: Class-level registry of runs started in this process, keyed by
            job id. ``ExecutionService.executions`` is this same dict object.
    """

    executions: Dict[str, RunRegistryEntry] = {}

    def __init__(self, session: Optional[AsyncSession] = None) -> None:
        """Bind the accessors to a session.

        Args:
            session: Session the record reads and writes run on. Methods that
                need one raise a clear error when it is None.
        """
        self.session = session

    async def get_run_by_job_id(
        self, job_id: str, group_ids: Optional[List[str]] = None
    ) -> Optional[ExecutionHistory]:
        """The ``ExecutionHistory`` row for a job id, scoped to ``group_ids``.

        The most-wanted read in the codebase: flow_builder, agent_builder, mlflow
        and hitl all needed it and each built ``ExecutionHistoryRepository`` itself.
        Runs are this service's domain, so the accessor belongs here — and having one
        means the group filter is applied in one place instead of five.
        """
        from src.repositories.execution_history_repository import (
            ExecutionHistoryRepository,
        )

        session = self._require_session("get_run_by_job_id")
        return await ExecutionHistoryRepository(session).get_execution_by_job_id(
            job_id, group_ids=group_ids
        )

    async def get_run_by_id(
        self, execution_id: int, group_ids: Optional[List[str]] = None
    ) -> Optional[ExecutionHistory]:
        """The ``ExecutionHistory`` row for an integer id, scoped when asked.

        ``group_ids`` is optional because two kinds of caller share this: internal
        resume paths that already hold a group-checked row, and the trace service,
        which authorizes by passing the caller's groups. PASS IT whenever the id
        came from outside — omitting it returns any tenant's run.
        """
        from src.repositories.execution_history_repository import (
            ExecutionHistoryRepository,
        )

        session = self._require_session("get_run_by_id")
        repository = ExecutionHistoryRepository(session)
        if group_ids is None:
            return await repository.find_by_id(execution_id)
        return await repository.get_execution_by_id(execution_id, group_ids=group_ids)

    async def get_run_summary_by_job_id(
        self, job_id: str, group_ids: Optional[List[str]] = None
    ) -> Optional[Row[Tuple[object, ...]]]:
        """Scalar-only run lookup for HOT paths (SSE polling, trace authorization).

        The full-row variant drags result/inputs/checkpoint JSON through the driver
        on every poll just to authorize access.
        """
        from src.repositories.execution_history_repository import (
            ExecutionHistoryRepository,
        )

        session = self._require_session("get_run_summary_by_job_id")
        return await ExecutionHistoryRepository(
            session
        ).get_execution_summary_by_job_id(job_id, group_ids=group_ids)

    async def get_job_ids_for_groups(self, group_ids: List[str]) -> List[str]:
        """Job ids belonging to any of these groups.

        Used by bulk cleanup — deleting every trace a workspace owns needs the run
        ids first. The trace service called a NON-EXISTENT
        ``get_all_executions_for_groups`` on the repository for this, so
        ``delete_all_traces_for_group`` raised AttributeError and deleted nothing;
        its router test mocked the whole method, so nothing caught it.
        """
        from src.repositories.execution_history_repository import (
            ExecutionHistoryRepository,
        )

        session = self._require_session("get_job_ids_for_groups")
        return await ExecutionHistoryRepository(session).get_job_ids_for_groups(
            group_ids
        )

    async def get_job_ids_with_statuses(self, statuses: List[str]) -> List[str]:
        """Job ids currently in any of ``statuses`` — for the SSE poller."""
        from src.repositories.execution_history_repository import (
            ExecutionHistoryRepository,
        )

        session = self._require_session("get_job_ids_with_statuses")
        return await ExecutionHistoryRepository(session).get_job_ids_by_statuses(
            statuses
        )

    async def get_recent_runs(
        self, limit: int, status: Optional[str] = None
    ) -> List[ExecutionHistory]:
        """The most recent runs, newest first, optionally filtered to one status."""
        from src.repositories.execution_history_repository import (
            ExecutionHistoryRepository,
        )

        session = self._require_session("get_recent_runs")
        return await ExecutionHistoryRepository(session).get_recent(
            limit=limit, status=status
        )

    async def get_run_of_type(
        self, execution_id: int, execution_type: str
    ) -> Optional[ExecutionHistory]:
        """A run by id, only if it is of ``execution_type`` ("flow"/"crew"/"agent")."""
        from src.repositories.execution_history_repository import (
            ExecutionHistoryRepository,
        )

        session = self._require_session("get_run_of_type")
        return await ExecutionHistoryRepository(session).get_by_id_and_type(
            execution_id, execution_type
        )

    async def get_run_of_type_by_job_id(
        self, job_id: str, execution_type: str
    ) -> Optional[ExecutionHistory]:
        """A run by job id, only if it is of ``execution_type``."""
        from src.repositories.execution_history_repository import (
            ExecutionHistoryRepository,
        )

        session = self._require_session("get_run_of_type_by_job_id")
        return await ExecutionHistoryRepository(session).get_by_job_id_and_type(
            job_id, execution_type
        )

    async def get_runs_of_type_for_flow(
        self, flow_id: Union[uuid.UUID, str], execution_type: str
    ) -> List[ExecutionHistory]:
        """Every run of ``execution_type`` belonging to one flow."""
        from src.repositories.execution_history_repository import (
            ExecutionHistoryRepository,
        )

        session = self._require_session("get_runs_of_type_for_flow")
        return await ExecutionHistoryRepository(session).get_by_flow_id_and_type(
            flow_id, execution_type
        )

    async def reload_run(self, run: ExecutionHistory) -> ExecutionHistory:
        """Re-read a run after commit so server-side defaults are populated."""
        from src.repositories.execution_history_repository import (
            ExecutionHistoryRepository,
        )

        session = self._require_session("reload_run")
        return await ExecutionHistoryRepository(session).reload(run)

    async def delete_run(self, run: ExecutionHistory, commit: bool = True) -> None:
        """Delete one run row."""
        from src.repositories.execution_history_repository import (
            ExecutionHistoryRepository,
        )

        session = self._require_session("delete_run")
        await ExecutionHistoryRepository(session).remove(run, commit=commit)

    def _require_session(self, method: str) -> AsyncSession:
        """The session this service was constructed with, or a clear error."""
        if self.session is None:
            raise ValueError(
                f"{method} requires a session; construct ExecutionService(session)."
            )
        return self.session

    @staticmethod
    async def insert_run_record(
        session: AsyncSession,
        *,
        job_id: str,
        run_name: str,
        inputs: Mapping[str, object],
        execution_type: str,
        group_id: Optional[str] = None,
        group_email: Optional[str] = None,
        flow_id: Optional[object] = None,
        crew_id: Optional[object] = None,
        status: Optional[str] = None,
        trigger_type: Optional[str] = None,
        created_at: Optional[datetime] = None,
        commit: bool = True,
        harness: str,
    ) -> ExecutionHistory:
        """Create the ``executionhistory`` row for a run that is about to start.

        The scheduler and the flow builder both need this and both used to build the
        model and call ``ExecutionHistoryRepository.insert`` themselves — the two
        cross-domain WRITES into this table. Runs are this service's domain, so the
        construction belongs here: the status a new run starts in, and the fact that
        ``flow_id`` is only meaningful for a flow, are decisions about runs.

        ``session`` is passed IN rather than acquired: both callers already hold one
        chosen for a reason — the flow builder a PRIVATE connection (a shared SQLite
        one can have a concurrent rollback discard this committed row), the scheduler
        its own routed session.

        ``commit`` defaults True because both callers then hand the job to a
        subprocess, which must be able to see the row.

        Args:
            session: the caller's session — see above.
            job_id: the run's external identifier.
            run_name: human-readable name, already generated by the caller.
            inputs: the stored config for the run, minus its credentials.
            execution_type: ``"crew"``, ``"flow"`` or ``"agent"``.
            group_id / group_email: tenant stamps.
            flow_id: set only for a flow with a saved definition.
            crew_id: set only for a crew with a saved definition — the crew
                equivalent of ``flow_id``; lets a completed run be matched back to
                its saved crew (e.g. by emit-on-completion rules).
            status: defaults to PENDING; pass one only to override.
            trigger_type: e.g. ``"scheduled"`` — how the run was started.
            created_at: defaults to now; the scheduler passes the (naive) time the
                schedule was DUE, so a delayed sweep records when it should have run.
            commit: commit before returning (default) or leave it to the caller.

        Returns:
            The persisted ``ExecutionHistory`` row.
        """
        from src.models.execution_history import ExecutionHistory
        from src.repositories.execution_history_repository import (
            ExecutionHistoryRepository,
        )

        run = ExecutionHistory(
            job_id=job_id,
            status=status or ExecutionStatus.PENDING.value,
            inputs=strip_run_credentials(dict(inputs or {})),
            run_name=run_name,
            execution_type=execution_type,
            group_id=group_id,
            group_email=group_email,
            created_at=created_at or datetime.utcnow(),
            # Decided once, here, and read back from the row forever after.
            harness=harness,
        )
        if trigger_type:
            run.trigger_type = trigger_type
        # Only for a flow with a saved definition — an ad-hoc flow run (nodes passed
        # inline) has no row to point at.
        # ``flow_id``/``crew_id`` are UUID columns; a string id (what the trigger
        # queue and MCP/A2A pass) must be coerced or the SQLite UUID bind raises
        # "'str' object has no attribute 'hex'". An unparseable id is left unset —
        # the run just isn't linked back to a saved definition.
        import uuid

        def _as_uuid(value: object) -> Optional[uuid.UUID]:
            if isinstance(value, uuid.UUID):
                return value
            try:
                return uuid.UUID(str(value))
            except (ValueError, TypeError, AttributeError):
                return None

        if execution_type == "flow" and flow_id:
            run.flow_id = _as_uuid(flow_id)
        # The crew equivalent: only for a crew built from a saved definition.
        if execution_type == "crew" and crew_id:
            run.crew_id = _as_uuid(crew_id)

        return await ExecutionHistoryRepository(session).insert(run, commit=commit)

    async def get_execution_record(
        self, execution_id: "int | str", group_ids: Optional[List[str]] = None
    ) -> Optional[ExecutionHistory]:
        """The raw ``ExecutionHistory`` row for one run, scoped to ``group_ids``.

        Distinct from :meth:`get_execution`, which returns a flow-shaped DICT via
        ``KasalFlowService`` and applies NO tenant filter. Callers that need the
        stored config off the row — the scheduler, building a schedule from a past
        run — need both the ORM object and the scoping, and previously had to reach
        into ``ExecutionHistoryRepository`` themselves to get them.

        ``group_ids`` is what stops a caller creating a schedule from ANOTHER
        tenant's execution and reading its config and prompts. Pass it whenever a
        group context exists; None is for local/non-multitenant use only.

        Args:
            execution_id: integer primary key of the run, or its job id (UUID
                string) — chat anchors messages by job id, so "schedule this
                run" arrives with one; both resolve to the same row
            group_ids: groups the caller may see, or None to skip filtering

        Returns:
            The ``ExecutionHistory`` row, or None when absent or not visible.
        """
        from src.repositories.execution_history_repository import (
            ExecutionHistoryRepository,
        )

        session = self._require_session("get_execution_record")
        repository = ExecutionHistoryRepository(session)
        if isinstance(execution_id, str) and not execution_id.isdigit():
            return await repository.get_execution_by_job_id(
                execution_id, group_ids=group_ids
            )
        return await repository.get_execution_by_id(
            int(execution_id), group_ids=group_ids
        )

    # Methods from ExecutionRunnerService
    @staticmethod
    def create_execution_id() -> str:
        """
        Generate a unique execution ID.

        Returns:
            A unique execution ID
        """
        return str(uuid.uuid4())

    @staticmethod
    def get_execution(execution_id: str) -> Optional[RunRegistryEntry]:
        """
        Get execution data from in-memory storage.

        Args:
            execution_id: ID of the execution to retrieve

        Returns:
            Execution data dictionary or None if not found
        """
        return RunRecordService.executions.get(execution_id)

    @staticmethod
    def add_execution_to_memory(
        execution_id: str,
        status: str,
        run_name: Optional[str],
        created_at: Optional[datetime] = None,
        group_id: Optional[str] = None,
        group_email: Optional[str] = None,
    ) -> None:
        """
        Add an execution to in-memory storage.

        Args:
            execution_id: ID of the execution
            status: Status of the execution
            run_name: Name of the execution run
            created_at: Creation timestamp (defaults to now)
            group_id: ID of the group that owns this execution
            group_email: Email of the group that owns this execution
        """
        RunRecordService.executions[execution_id] = {
            "execution_id": execution_id,
            "status": status,
            "created_at": created_at or datetime.utcnow(),  # naive UTC, like the row
            "run_name": run_name,
            "output": "",
            "group_id": group_id,
            "group_email": group_email,
        }

    @classmethod
    def clear_in_memory_cache(cls) -> int:
        """Drop the in-memory execution registry. Invoked when the underlying DB
        is swapped (Lakebase activate/deactivate). Entries are keyed to the
        PREVIOUS database, so without this a status lookup after a swap serves /
        polls executions that don't exist in the new DB — the recurring
        "Execution <id> not found in database" 404 storm. Registered as an
        on-swap hook on async_session_factory (see bottom of module)."""
        n = len(cls.executions)
        cls.executions.clear()
        if n:
            logger.info(
                "[ExecutionService] Cleared %d in-memory execution(s) after DB swap", n
            )
        return n
