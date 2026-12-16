"""A scheduled run is named inside its schedule's workspace.

Regression: the scheduler called ``generate_execution_name`` with no group
context and none in ``UserContext``, so the name's LLM call failed with
"group_id is required for API key operations" (ERROR + traceback) on every
scheduled run, and each run was named by timestamp.
"""

import asyncio
from datetime import datetime, timezone
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.schemas.execution import CrewConfig
from src.services.scheduling.scheduler import SchedulerService
from src.utils.user_context import UserContext

MODULE = "src.services.scheduling.scheduler"


@pytest.mark.asyncio
async def test_run_name_is_generated_in_the_schedules_group():
    schedule = MagicMock(id=7, group_id="g-sched", created_by_email="u@example.com")
    session = MagicMock(commit=AsyncMock())
    repo = MagicMock(
        find_by_id=AsyncMock(return_value=schedule),
        update_after_execution=AsyncMock(),
    )
    seen = {}

    async def fake_name(request, group_context=None):
        seen["arg"] = group_context
        seen["ambient"] = UserContext.get_group_context()
        return {"name": "Spring Haiku"}

    async def smart_session():
        yield session

    config = CrewConfig(
        agents_yaml={"a": {"role": "Poet"}},
        tasks_yaml={"t": {"description": "Write", "agent": "a"}},
        model="databricks-llama",
        execution_type="crew",
    )
    with (
        patch(f"{MODULE}.ScheduleRepository", return_value=repo),
        patch(f"{MODULE}.get_smart_db_session", side_effect=lambda: smart_session()),
        patch(f"{MODULE}.ExecutionService") as executions,
        patch(f"{MODULE}.KasalExecutionService"),
        patch(
            "src.services.execution.config.run_freeze.resolve",
            AsyncMock(return_value=None),
        ),
        patch("src.services.execution.config.run_freeze.record"),
    ):
        executions.return_value.generate_execution_name = AsyncMock(
            side_effect=fake_name
        )
        executions.create_run_record = AsyncMock()
        executions.run_crew_execution = AsyncMock()
        # The scheduler runs each job as its own task; so does this test, so
        # the context it sets stays inside the job.
        await asyncio.create_task(
            SchedulerService(MagicMock()).run_schedule_job(
                7, config, datetime.now(timezone.utc)
            )
        )

    assert seen["arg"].primary_group_id == "g-sched"
    assert seen["ambient"].primary_group_id == "g-sched"
    record = executions.create_run_record.await_args.kwargs
    assert record["run_name"] == "Spring Haiku"
    assert record["trigger_type"] == "scheduled"
