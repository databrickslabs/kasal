"""Schedules in the shape of the ``/scheduler/jobs`` API.

A job is a schedule seen through the older job shape: ``schedule`` is the cron
line, ``enabled`` is ``is_active`` and ``job_data`` carries the crew specs.

Every read and update is scoped to the caller's teamspace. A context without
one lists nothing and changes nothing: falling back to every row (as this API
once did) hands one tenant another's schedules.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Dict, List, Mapping, Optional

from src.core.exceptions import NotFoundError
from src.models.schedule import Schedule
from src.schemas.scheduler import (
    SchedulerJobCreate,
    SchedulerJobResponse,
    SchedulerJobUpdate,
)
from src.utils.cron_utils import calculate_next_run_from_last
from src.utils.model_config import DEFAULT_ENGINE_MODEL
from src.utils.user_context import GroupContext

if TYPE_CHECKING:
    from src.repositories.schedule_repository import ScheduleRepository

#: ``job_data`` key -> schedule column, for the fields an update may set.
_JOB_DATA_COLUMNS = {
    "agents": "agents_yaml",
    "tasks": "tasks_yaml",
    "inputs": "inputs",
    "model": "model",
}


def job_response(
    schedule: Schedule, description: Optional[str]
) -> SchedulerJobResponse:
    """A schedule row in the shape of the jobs API."""
    return SchedulerJobResponse(
        id=schedule.id,
        name=schedule.name,
        description=description,
        schedule=schedule.cron_expression,
        enabled=schedule.is_active,
        job_data={
            "agents": schedule.agents_yaml,
            "tasks": schedule.tasks_yaml,
            "inputs": schedule.inputs,
            "model": schedule.model,
        },
        created_at=schedule.created_at,
        updated_at=schedule.updated_at,
        last_run_at=schedule.last_run_at,
        next_run_at=schedule.next_run_at,
    )


def first_agent_llm(agents: object) -> Optional[str]:
    """The ``llm`` of the first agent spec that names one."""
    for agent in agents.values() if isinstance(agents, dict) else ():
        llm = agent.get("llm") if isinstance(agent, dict) else None
        if isinstance(llm, str) and llm:
            return llm
    return None


def job_model(job_data: Mapping[str, object]) -> str:
    """The model a job runs: its own, else the first agent's ``llm``, else the
    installed default."""
    model = job_data.get("model")
    if isinstance(model, str) and model:
        return model
    return first_agent_llm(job_data.get("agents")) or DEFAULT_ENGINE_MODEL


def job_update_fields(job_update: SchedulerJobUpdate) -> Dict[str, object]:
    """The schedule columns an update sets: only the fields it carries."""
    fields: Dict[str, object] = {}
    if job_update.name is not None:
        fields["name"] = job_update.name
    if job_update.schedule is not None:
        fields["cron_expression"] = job_update.schedule
    if job_update.enabled is not None:
        fields["is_active"] = job_update.enabled
    data = job_update.job_data or {}
    fields.update(
        {col: data[key] for key, col in _JOB_DATA_COLUMNS.items() if key in data}
    )
    return fields


def _group_of(group_context: Optional[GroupContext]) -> Optional[str]:
    return group_context.primary_group_id if group_context else None


class SchedulerJobsMixin:
    """The jobs API of ``SchedulerService``, over its schedule repository."""

    repository: "ScheduleRepository"

    async def get_all_jobs_for_group(
        self, group_context: Optional[GroupContext] = None
    ) -> List[SchedulerJobResponse]:
        """The teamspace's schedules as jobs; none without a teamspace."""
        group_id = _group_of(group_context)
        if not group_id:
            return []
        schedules = await self.repository.find_by_group(group_id)
        return [job_response(s, f"Scheduled job from {s.name}") for s in schedules]

    async def create_job_with_group(
        self,
        job_create: SchedulerJobCreate,
        group_context: Optional[GroupContext] = None,
    ) -> SchedulerJobResponse:
        """Create a schedule from a job, owned by the caller's teamspace."""
        job_data = job_create.job_data
        schedule_dict: Dict[str, object] = {
            "name": job_create.name,
            "cron_expression": job_create.schedule,
            "agents_yaml": job_data.get("agents", {}),
            "tasks_yaml": job_data.get("tasks", {}),
            "inputs": job_data.get("inputs", {}),
            "is_active": job_create.enabled,
            "model": job_model(job_data),
            "next_run_at": calculate_next_run_from_last(job_create.schedule),
        }
        if group_context:
            schedule_dict["group_id"] = group_context.primary_group_id
            schedule_dict["created_by_email"] = group_context.group_email
        schedule = await self.repository.create(schedule_dict)
        return job_response(schedule, job_create.description)

    async def update_job_with_group_check(
        self,
        job_id: int,
        job_update: SchedulerJobUpdate,
        group_context: Optional[GroupContext] = None,
    ) -> SchedulerJobResponse:
        """Update one of the teamspace's jobs.

        Raises:
            NotFoundError: the job does not exist, is another teamspace's, or the
                caller has no teamspace — the three read the same, so the answer
                does not reveal which jobs exist elsewhere.
        """
        group_id = _group_of(group_context)
        existing = await self.repository.find_by_id(job_id)
        if not existing or not group_id or existing.group_id != group_id:
            raise NotFoundError(detail=f"Job with ID {job_id} not found")
        updated = await self.repository.update(job_id, job_update_fields(job_update))
        if updated is None:
            raise NotFoundError(detail=f"Job with ID {job_id} not found")
        return job_response(
            updated, job_update.description or f"Scheduled job from {updated.name}"
        )
