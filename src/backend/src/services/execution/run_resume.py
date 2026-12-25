"""Prepare a resume: the new run that continues a crashed or stopped one.

``ExecutionService.resume_execution`` creates a NEW execution linked to the source by
``resumed_from_execution_id``, seeded with the source's completed units. The source
stays FAILED and its checkpoint is marked resumed. This module does the reads, the
checks, the rebuilt config and the database writes. The facade in ``service.py``
then registers the run in memory and starts it, so its task and registry shape are
unchanged.

Nothing here starts a process. Refusals are ``ValueError``, as they always were.
"""

import uuid
from dataclasses import dataclass
from datetime import datetime
from typing import Dict, Optional

from sqlalchemy.ext.asyncio import AsyncSession

from src.core.logger import LoggerManager
from src.models.execution_history import ExecutionHistory
from src.schemas.execution import CrewConfig, ExecutionStatus
from src.services.execution.serialization import sanitize_for_database
from src.services.execution.status import ExecutionStatusService
from src.services.execution.stored_inputs import mask_run_inputs
from src.utils.user_context import GroupContext

crew_logger = LoggerManager.get_instance().crew


@dataclass
class ResumePlan:
    """The rebuilt run, written and committed, ready to be registered and started."""

    new_execution_id: str
    run_name: Optional[str]
    config: CrewConfig
    execution_type: str
    group_context: Optional[GroupContext]
    restored_units: int


async def prepare_resume(
    session: Optional[AsyncSession],
    execution_id: str,
    group_context: Optional[GroupContext],
    from_unit: Optional[str],
) -> ResumePlan:
    """Write the resumed run's row and checkpoint seed; return what to launch.

    Raises:
        ValueError: the execution is missing, not resumable, or has no stored
            configuration to resume from.
    """
    from src.repositories.execution_history_repository import (
        ExecutionHistoryRepository,
    )
    from src.services.catalog.run_lookup import scope_to_run
    from src.services.execution.checkpointing import (
        lifecycle,
        normalize,
        ordered_units,
        store,
    )
    from src.services.execution.checkpointing.resume_config import (
        build_crew_resume_config,
        build_flow_resume_config,
    )

    if session is None:
        raise ValueError("resume_execution requires a database session")

    group_ids = group_context.group_ids if group_context else None
    source = await ExecutionHistoryRepository(session).get_execution_by_job_id(
        execution_id, group_ids=group_ids
    )
    if not source:
        raise ValueError(f"Execution {execution_id} not found")
    # Rebuilt and filed in the source run's own workspace from here on.
    group_context = scope_to_run(group_context, source)

    execution_type = _resumable_type(source, execution_id)
    _refuse_if_not_resumable(source, execution_id)

    record = normalize(source.checkpoint_data)
    # The two paths restart in completely different ways — a flow rebuilds from
    # nodes/edges/flow_config and replays completed CREWS, a crew from
    # agents_yaml/tasks_yaml and replays completed TASKS — which is why each has its
    # own builder. Both prefer the SAVED definition over the stored snapshot, so a
    # resume picks up edits made since the original run; see
    # checkpointing/resume_config.py.
    if execution_type == "flow":
        config, restored_units, resume_inputs = await build_flow_resume_config(
            session, source, source.inputs or {}, record, from_unit, group_context
        )
    else:
        config, restored_units, resume_inputs = await build_crew_resume_config(
            session, source, source.inputs or {}, record, from_unit, group_context
        )

    new_execution_id = str(uuid.uuid4())
    run_name = source.run_name
    crew_logger.info(
        "[resume_execution] Resuming %s as %s (source status: %s, restored units: %s)",
        execution_id,
        new_execution_id,
        source.status,
        restored_units,
    )

    created_row = _resumed_row(source, new_execution_id, resume_inputs, execution_type)
    created = await ExecutionStatusService.create_execution(
        created_row, group_context=group_context
    )
    if not created:
        raise ValueError(
            f"Failed to create resumed execution record for {execution_id}"
        )

    # Seed the new run's checkpoint from the restored prefix, so a SECOND crash
    # resumes from everything already done rather than only from what this attempt
    # manages to redo.
    if record and restored_units:
        seeded_units = ordered_units(record)[:restored_units]
        await store.write_record(
            session,
            new_execution_id,
            {
                **record,
                "units": {unit["key"]: unit for unit in seeded_units},
                # The SOURCE's unit count does not describe this run — the definition
                # may have gained or lost tasks since, and the engine appends synthetic
                # ones in some configurations. Cleared so the recorder's own count wins
                # on first write rather than the seed advertising a number that was
                # never true here (it is what made the log read "6 -> 7").
                "unit_count": None,
            },
            checkpoint_status=lifecycle.CheckpointStatus.ACTIVE,
        )

    # The source is now spent: it stays FAILED, but its checkpoint must stop
    # offering itself so the same crash cannot be resumed twice in parallel.
    await lifecycle.mark_resumed(session, execution_id, group_ids=group_ids)
    await session.commit()

    return ResumePlan(
        new_execution_id=new_execution_id,
        run_name=run_name,
        config=config,
        execution_type=execution_type,
        group_context=group_context,
        restored_units=restored_units,
    )


def _resumable_type(source: ExecutionHistory, execution_id: str) -> str:
    execution_type = (source.execution_type or "crew").lower()
    if execution_type not in ("crew", "flow"):
        # The chat path is a single in-process agent turn with nothing to resume;
        # see services/execution/checkpointing/__init__.py.
        raise ValueError(
            f"Execution {execution_id} is type '{execution_type}', which has no "
            f"checkpointing"
        )
    return execution_type


def _refuse_if_not_resumable(source: ExecutionHistory, execution_id: str) -> None:
    from src.services.execution.checkpointing import lifecycle

    blocker = lifecycle.resumable_blocker(source.status, source.checkpoint_status)
    if blocker and not lifecycle.is_resumable_execution(source.status):
        # A missing checkpoint is not fatal — the run simply starts over — but a
        # non-terminal execution is: resuming one would race the process still
        # writing to it.
        raise ValueError(f"Execution {execution_id} cannot be resumed: {blocker}")


def _resumed_row(
    source: ExecutionHistory,
    new_execution_id: str,
    resume_inputs: Dict[str, object],
    execution_type: str,
) -> Dict[str, object]:
    """The ``executionhistory`` payload for the resumed run.

    The stored definition is the one that will actually RUN (the rebuilt one when
    there was a saved crew or flow). The old snapshot would describe work the run
    did not do, and send a second resume back to stale text.
    """
    execution_data: Dict[str, object] = {
        "job_id": new_execution_id,
        "status": ExecutionStatus.RUNNING.value,
        "inputs": sanitize_for_database(mask_run_inputs(resume_inputs)),
        "run_name": source.run_name,
        "created_at": datetime.utcnow(),
        "execution_type": execution_type,
        "resumed_from_execution_id": source.id,
    }
    if source.flow_id:
        execution_data["flow_id"] = source.flow_id
    if source.flow_uuid:
        execution_data["flow_uuid"] = source.flow_uuid
    # Carry the crew link down the resume chain, so a SECOND resume still rebuilds
    # from the saved crew instead of freezing at the first one.
    if getattr(source, "crew_id", None):
        execution_data["crew_id"] = source.crew_id
    # A chat run, and each resume of it, resumes from its snapshot.
    if getattr(source, "trigger_type", None) == "chat":
        execution_data["trigger_type"] = "chat"
    return execution_data
