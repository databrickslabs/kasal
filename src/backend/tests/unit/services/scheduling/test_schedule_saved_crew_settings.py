"""A schedule runs its saved crew with the settings saved on the crew.

Each scheduled run is rebuilt through ``catalog.crew_run_config``, the
projection every launcher of a saved crew shares. So a hierarchical crew with a
manager model and reasoning on runs that way on a schedule; the engine settings
a schedule copied from the run it was made from are replaced by the crew's; and
a crew that can no longer run whole turns the schedule off with one failed run
that says why, rather than failing unrecorded on every due time.

Real catalog services and a real scheduler over a real SQLite database; only
the launch is mocked.
"""

from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest
import pytest_asyncio

from src.models.execution_history import ExecutionHistory
from src.models.schedule import Schedule
from src.schemas.execution import CrewConfig
from src.services.scheduling.scheduler import SchedulerService
from tests.unit.services.catalog.crew_workspaces import (
    A_CREW,
    A_WRITE,
    HIERARCHICAL_WITH_REASONING,
    HIERARCHICAL_WITH_REASONING_INPUTS,
    A,
    delete_task,
    save_on_crew,
    seeded_database,
)

MODULE = "src.services.scheduling.scheduler"
#: What a schedule made from a canvas run stored: that run's engine settings,
#: beside the one value that fills a placeholder.
CANVAS_RUN_INPUTS = {
    "topic": "sales",
    "process": "sequential",
    "manager_llm": "old-manager",
    "reasoning_llm": "old-reasoning",
    "reasoning_config": {"reasoning_effort": "low"},
    "execution_effort": {"tier": "high"},
    "tools": ["1"],
}


@pytest_asyncio.fixture
async def db():
    async with seeded_database() as maker:
        async with maker() as session:
            connection = await session.connection()
            for model in (Schedule, ExecutionHistory):
                await connection.run_sync(model.__table__.create, checkfirst=True)
            await session.commit()
        yield maker


async def _fire(maker, inputs=None):
    """A schedule of the saved crew, fired once as the loop fires it.

    Returns ``(launch mock, schedule row after, runs recorded)``.
    """
    async with maker() as session:
        schedule = Schedule(
            name="Nightly report",
            cron_expression="0 9 * * *",
            execution_type="crew",
            agents_yaml={"stale": {"role": "stale"}},
            tasks_yaml={"stale": {"description": "stale"}},
            inputs=inputs or {},
            crew_id=A_CREW,
            group_id=A,
            created_by_email="a@example.com",
        )
        session.add(schedule)
        await session.commit()
        # As check_and_run_schedules builds it, from the schedule's columns.
        config = CrewConfig(
            agents_yaml=schedule.agents_yaml,
            tasks_yaml=schedule.tasks_yaml,
            inputs=schedule.inputs or {},
            model=schedule.model,
            reasoning=False,
            execution_type="crew",
            crew_id=str(schedule.crew_id),
        )

        async def smart_session():
            yield session

        with (
            patch(f"{MODULE}.get_smart_db_session", side_effect=smart_session),
            patch(f"{MODULE}.ExecutionService.generate_execution_name") as name,
            patch(
                f"{MODULE}.ExecutionService.run_crew_execution", new=AsyncMock()
            ) as launch,
            patch(f"{MODULE}.KasalExecutionService"),
            patch(
                "src.services.execution.harness_choice.resolve_run_harness",
                new=AsyncMock(return_value=SimpleNamespace(value="kasal")),
            ),
            patch(
                "src.utils.databricks_auth.get_auth_context",
                AsyncMock(return_value=None),
            ),
        ):
            name.return_value = {"name": "Nightly report"}
            await SchedulerService(session).run_schedule_job(
                schedule.id, config, datetime.now(timezone.utc)
            )
        await session.refresh(schedule)
        runs = (await session.execute(ExecutionHistory.__table__.select())).all()
    return launch, schedule, runs


@pytest.mark.asyncio
async def test_a_hierarchical_crew_with_reasoning_runs_that_way(db):
    await save_on_crew(db, **HIERARCHICAL_WITH_REASONING)

    launch, schedule, runs = await _fire(db, inputs={"topic": "sales"})

    config = launch.await_args.kwargs["config"]
    assert config.inputs == {"topic": "sales", **HIERARCHICAL_WITH_REASONING_INPUTS}
    assert config.reasoning is True
    # The crew's rows, not the copy the schedule stored for display.
    assert list(config.agents_yaml) == ["Researcher", "Writer"]
    assert schedule.is_active is True
    assert len(runs) == 1
    assert runs[0].inputs["inputs"]["process"] == "hierarchical"
    assert runs[0].inputs["inputs"]["manager_llm"] == "manager-model"


@pytest.mark.asyncio
async def test_reasoning_off_sends_no_reasoning_settings(db):
    await save_on_crew(db, **{**HIERARCHICAL_WITH_REASONING, "reasoning": False})

    launch, _, _ = await _fire(db)

    config = launch.await_args.kwargs["config"]
    assert config.reasoning is False
    assert config.inputs == {"process": "hierarchical", "manager_llm": "manager-model"}


@pytest.mark.asyncio
async def test_engine_settings_copied_from_the_original_run_are_replaced(db):
    """Dropped, not refused: a schedule made from a canvas run always has them."""
    await save_on_crew(db, **HIERARCHICAL_WITH_REASONING)

    launch, schedule, _ = await _fire(db, inputs=CANVAS_RUN_INPUTS)

    config = launch.await_args.kwargs["config"]
    assert config.inputs == {"topic": "sales", **HIERARCHICAL_WITH_REASONING_INPUTS}
    # The stored effort override set no caps on the crew's agents either.
    assert "execution_effort_override" not in config.agents_yaml["Researcher"]
    assert schedule.is_active is True
    # The schedule's own stored inputs are left as they were.
    assert schedule.inputs == CANVAS_RUN_INPUTS


@pytest.mark.asyncio
async def test_stored_reasoning_settings_do_not_outlive_reasoning_being_off(db):
    launch, _, _ = await _fire(db, inputs=CANVAS_RUN_INPUTS)

    assert launch.await_args.kwargs["config"].inputs == {
        "topic": "sales",
        "process": "sequential",
    }


@pytest.mark.asyncio
async def test_a_crew_that_lost_a_task_turns_the_schedule_off_and_says_why(db):
    await delete_task(db, A_WRITE)

    launch, schedule, runs = await _fire(db)

    launch.assert_not_awaited()
    assert schedule.is_active is False
    assert len(runs) == 1
    assert runs[0].status == "FAILED"
    assert runs[0].trigger_type == "scheduled"
    assert f"task {A_WRITE} no longer exists" in runs[0].error
    assert "turned off" in runs[0].error
