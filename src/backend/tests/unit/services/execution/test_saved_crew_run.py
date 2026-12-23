"""``SavedCrewRunService``: a saved crew id -> a started, crew-linked run.

Most of this runs against real rows in a SQLite file, through the real crew,
agent and task services and the real projection: what is under test is what a
saved crew turns into, and a mocked projection cannot show that. Only the last
step, ``ExecutionService.create_execution``, is replaced, because it spawns
the run.
"""

import uuid
from contextlib import asynccontextmanager
from unittest.mock import AsyncMock, patch

import pytest
from sqlalchemy import create_engine
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from sqlalchemy.orm import Session
from sqlalchemy.pool import NullPool

from src.core.exceptions import BadRequestError, NotFoundError
from src.models.agent import Agent
from src.models.base import Base
from src.models.crew import Crew
from src.models.task import Task
from src.services.execution.saved_crew_run import (
    CREW_SETTING_INPUTS,
    ENGINE_INPUT_KEYS,
    ENGINE_ONLY_INPUTS,
    RUN_BOOKKEEPING_INPUTS,
    SavedCrewRunService,
)
from src.utils.user_context import GroupContext

MODULE = "src.services.execution.saved_crew_run"
OURS, THEIRS = "ws_ours", "ws_theirs"
SECRET = "s3cr3t-value-for-the-tool"


def _context(group: str = OURS, role: str | None = "editor") -> GroupContext:
    return GroupContext(
        group_ids=[group],
        group_email="u@example.com",
        email_domain="example.com",
        user_role=role,
        access_token="caller-token",
    )


def _agent(agent_id: str, name: str, group: str = OURS) -> Agent:
    return Agent(
        id=agent_id,
        name=name,
        role=f"{name} role",
        goal="a goal",
        backstory="a backstory",
        llm="agent-model",
        tools=[],
        group_id=group,
    )


def _task(task_id: str, name: str, agent_id: str, group: str = OURS, **more) -> Task:
    return Task(
        id=task_id,
        name=name,
        description=f"do {name} about {{topic}}",
        expected_output="a result",
        agent_id=agent_id,
        tools=["90"],
        group_id=group,
        **more,
    )


def _crew(group: str = OURS, **fields: object) -> Crew:
    values: dict = {
        "id": uuid.uuid4(),
        "name": "Saved",
        "agent_ids": ["a1"],
        "task_ids": ["t1"],
        "nodes": [],
        "edges": [],
        "group_id": group,
    }
    values.update(fields)
    return Crew(**values)


@pytest.fixture
def database(tmp_path):
    """A SQLite file with the three tables; ``add(*rows)`` writes rows to it."""
    path = tmp_path / "saved_crew.db"
    sync = create_engine(f"sqlite:///{path}")
    Base.metadata.create_all(
        sync, tables=[Agent.__table__, Task.__table__, Crew.__table__]
    )

    def add(*rows: object) -> None:
        with Session(sync) as session:
            session.add_all(rows)
            session.commit()

    add.url = f"sqlite+aiosqlite:///{path}"  # type: ignore[attr-defined]
    yield add
    sync.dispose()


@asynccontextmanager
async def _service(database):
    engine = create_async_engine(database.url, poolclass=NullPool)
    try:
        async with async_sessionmaker(engine, expire_on_commit=False)() as session:
            yield SavedCrewRunService(session)
    finally:
        await engine.dispose()


def _one_agent_one_task(database, **crew_fields: object) -> Crew:
    crew = _crew(**crew_fields)
    crew_id = crew.id
    database(
        _agent("a1", "Analyst"),
        _task(
            "t1",
            "Extract",
            "a1",
            tool_configs={"Pipeline Config Generator": {"client_secret": SECRET}},
        ),
        crew,
    )
    return _crew(id=crew_id)  # a detached copy of the id; rows are read back


# --- the saved definition, through the real projection ----------------------


@pytest.mark.asyncio
async def test_the_config_is_the_saved_crew_linked_to_it(database):
    crew = _one_agent_one_task(database)
    async with _service(database) as service:
        config = await service.build_config(
            crew.id, _context(), inputs={"topic": "sales"}, model="run-model"
        )

    assert list(config.agents_yaml) == ["Analyst"]
    assert config.agents_yaml["Analyst"]["llm"] == "agent-model"
    assert list(config.tasks_yaml) == ["Extract"]
    assert config.tasks_yaml["Extract"]["agent"] == "Analyst"
    assert config.tasks_yaml["Extract"]["tools"] == ["90"]
    assert config.execution_type == "crew"
    assert config.crew_id == str(crew.id)
    # Recorded as sent. It does not replace the agent's own model (asserted
    # above): see the module docstring for where each is read.
    assert config.model == "run-model"
    assert config.inputs == {"topic": "sales", "process": "sequential"}
    assert config.reasoning is False


@pytest.mark.asyncio
async def test_a_tool_secret_saved_on_the_task_reaches_the_run_in_clear(database):
    """Encrypted at rest (SensitiveJSON), decrypted on load, sent to the run."""
    crew = _one_agent_one_task(database)
    async with _service(database) as service:
        config = await service.build_config(crew.id, _context())

    saved = config.tasks_yaml["Extract"]["tool_configs"]
    assert saved == {"Pipeline Config Generator": {"client_secret": SECRET}}


@pytest.mark.asyncio
async def test_a_crew_of_another_workspace_is_not_found(database):
    """Through the real lookup: the crew exists, in a workspace that is not ours."""
    crew = _one_agent_one_task(database, group=THEIRS)
    async with _service(database) as service:
        with pytest.raises(NotFoundError) as refused:
            await service.build_config(crew.id, _context(OURS))
        # The same crew is found from its own workspace... but its agent and
        # task rows belong to OURS, so nothing of them is read from THEIRS.
        with pytest.raises(BadRequestError):
            await service.build_config(crew.id, _context(THEIRS))

    assert refused.value.detail == "Crew not found"


@pytest.mark.asyncio
async def test_an_unknown_crew_is_not_found_with_the_same_answer(database):
    _one_agent_one_task(database)
    async with _service(database) as service:
        with pytest.raises(NotFoundError) as refused:
            await service.build_config(uuid.uuid4(), _context())

    assert refused.value.detail == "Crew not found"


@pytest.mark.asyncio
async def test_a_caller_without_a_workspace_reads_nothing(database):
    crew = _one_agent_one_task(database)
    nobody = GroupContext(group_ids=[], group_email="u@example.com")
    async with _service(database) as service:
        with pytest.raises(NotFoundError):
            await service.build_config(crew.id, nobody)


# --- the crew's own settings -------------------------------------------------


@pytest.mark.asyncio
async def test_a_hierarchical_crew_runs_hierarchical_with_its_manager(database):
    crew = _one_agent_one_task(
        database, process="hierarchical", manager_llm="manager-model"
    )
    async with _service(database) as service:
        config = await service.build_config(crew.id, _context())

    assert config.inputs == {"process": "hierarchical", "manager_llm": "manager-model"}


@pytest.mark.asyncio
async def test_a_manager_model_is_not_sent_for_a_sequential_crew(database):
    crew = _one_agent_one_task(database, manager_llm="manager-model")
    async with _service(database) as service:
        config = await service.build_config(crew.id, _context())

    assert config.inputs == {"process": "sequential"}


@pytest.mark.asyncio
async def test_reasoning_on_sends_the_saved_model_and_budget(database):
    budget = {"reasoning_effort": "high"}
    crew = _one_agent_one_task(
        database,
        reasoning=True,
        reasoning_llm="reasoning-model",
        reasoning_config=budget,
    )
    async with _service(database) as service:
        config = await service.build_config(crew.id, _context())

    assert config.reasoning is True
    assert config.inputs == {
        "process": "sequential",
        "reasoning_llm": "reasoning-model",
        "reasoning_config": budget,
    }


@pytest.mark.asyncio
async def test_reasoning_off_ignores_a_budget_that_is_still_saved(database):
    """Turning reasoning off leaves the old budget on the row; it must not apply."""
    crew = _one_agent_one_task(
        database,
        reasoning=False,
        reasoning_llm="reasoning-model",
        reasoning_config={"reasoning_effort": "high"},
    )
    async with _service(database) as service:
        config = await service.build_config(crew.id, _context())

    assert config.reasoning is False
    assert config.inputs == {"process": "sequential"}


@pytest.mark.asyncio
@pytest.mark.parametrize("key", sorted(ENGINE_INPUT_KEYS))
async def test_a_caller_may_not_send_an_engine_setting_as_an_input(database, key):
    crew = _one_agent_one_task(database)
    async with _service(database) as service:
        with pytest.raises(BadRequestError) as refused:
            await service.build_config(crew.id, _context(), inputs={key: "x"})

    assert key in refused.value.detail
    assert "saved crew" in refused.value.detail


def test_the_refused_keys_are_the_three_groups_and_nothing_else():
    assert ENGINE_INPUT_KEYS == set(
        CREW_SETTING_INPUTS + ENGINE_ONLY_INPUTS + RUN_BOOKKEEPING_INPUTS
    )
    assert len(ENGINE_INPUT_KEYS) == (
        len(CREW_SETTING_INPUTS) + len(ENGINE_ONLY_INPUTS) + len(RUN_BOOKKEEPING_INPUTS)
    )


def test_every_setting_the_engine_reads_from_inputs_is_refused():
    """The keys ``adapt_config`` and the runner take from ``inputs`` as settings.

    Listed here from the code that reads them, so a key the engine starts
    reading has to be added to the refused set (or argued out of it) here.
    """
    read_by_the_engine = {
        # config_adapter.adapt_config
        "tools",
        "process",
        "max_rpm",
        "reasoning_llm",
        "memory_backend_config",
        "manager_llm",
        "manager_agent",
        "resolved_effort",
        "execution_effort",
        # kasal_service.run_crew_execution
        "reasoning_config",
        # agent_builder/execution_runner: stripped before kickoff
        "planning_llm",
        "planning",
        "reasoning",
    }
    assert read_by_the_engine <= ENGINE_INPUT_KEYS


@pytest.mark.asyncio
async def test_every_refused_key_sent_at_once_is_named(database):
    crew = _one_agent_one_task(database)
    sent = {key: "x" for key in ENGINE_INPUT_KEYS} | {"topic": "sales"}
    async with _service(database) as service:
        with pytest.raises(BadRequestError) as refused:
            await service.build_config(crew.id, _context(), inputs=sent)

    named = refused.value.detail.split(": ", 2)[1].split(". ")[0].split(", ")
    assert named == sorted(ENGINE_INPUT_KEYS)
    assert "topic" not in named


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "inputs",
    [
        {"topic": "sales"},
        {"user_request": "summarise the quarter", "instruction": "be brief"},
        {"model": "the 2024 model year", "tool": "hammer", "year": 2024},
        {"nested": {"process": "a word inside a value is not a setting"}},
    ],
)
async def test_ordinary_placeholder_values_pass(database, inputs):
    crew = _one_agent_one_task(database)
    async with _service(database) as service:
        config = await service.build_config(crew.id, _context(), inputs=inputs)

    assert config.inputs == {**inputs, "process": "sequential"}


@pytest.mark.asyncio
async def test_the_callers_inputs_are_not_changed(database):
    crew = _one_agent_one_task(database)
    sent = {"topic": "sales"}
    async with _service(database) as service:
        config = await service.build_config(crew.id, _context(), inputs=sent)

    assert sent == {"topic": "sales"}
    assert config.inputs is not sent


# --- the whole crew or nothing ------------------------------------------------


@pytest.mark.asyncio
async def test_a_crew_with_a_deleted_task_is_refused_naming_it(database):
    crew = _crew(task_ids=["t1", "t-gone"])
    crew_id = crew.id
    database(_agent("a1", "Analyst"), _task("t1", "Extract", "a1"), crew)
    async with _service(database) as service:
        with pytest.raises(BadRequestError) as refused:
            await service.build_config(crew_id, _context())

    assert "task t-gone no longer exists" in refused.value.detail
    assert "'Saved'" in refused.value.detail


@pytest.mark.asyncio
async def test_a_crew_with_a_deleted_agent_is_refused_naming_it(database):
    crew = _crew(agent_ids=["a1", "a-gone"])
    crew_id = crew.id
    database(_agent("a1", "Analyst"), _task("t1", "Extract", "a1"), crew)
    async with _service(database) as service:
        with pytest.raises(BadRequestError) as refused:
            await service.build_config(crew_id, _context())

    assert "agent a-gone no longer exists" in refused.value.detail


@pytest.mark.asyncio
async def test_a_row_of_another_workspace_reads_as_gone(database):
    crew = _crew(task_ids=["t1", "t-theirs"])
    crew_id = crew.id
    database(
        _agent("a1", "Analyst"),
        _task("t1", "Extract", "a1"),
        _task("t-theirs", "Other", "a1", group=THEIRS),
        crew,
    )
    async with _service(database) as service:
        with pytest.raises(BadRequestError) as refused:
            await service.build_config(crew_id, _context())

    assert "task t-theirs no longer exists" in refused.value.detail


@pytest.mark.asyncio
async def test_two_tasks_with_one_name_are_refused_not_merged(database):
    """The projection keys tasks by name: the second would replace the first."""
    crew = _crew(task_ids=["t1", "t2"])
    crew_id = crew.id
    database(
        _agent("a1", "Analyst"),
        _task("t1", "Extract", "a1"),
        _task("t2", "Extract", "a1"),
        crew,
    )
    async with _service(database) as service:
        with pytest.raises(BadRequestError) as refused:
            await service.build_config(crew_id, _context())

    assert "has the same name as another task" in refused.value.detail
    assert "'Extract'" in refused.value.detail


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "agent_ids, task_ids, missing",
    [([], ["t1"], "agents"), (["a1"], [], "tasks"), ([], [], "agents")],
)
async def test_a_crew_with_nothing_to_run_is_refused(
    database, agent_ids, task_ids, missing
):
    crew = _crew(agent_ids=agent_ids, task_ids=task_ids)
    crew_id = crew.id
    database(_agent("a1", "Analyst"), _task("t1", "Extract", "a1"), crew)
    async with _service(database) as service:
        with pytest.raises(BadRequestError) as refused:
            await service.build_config(crew_id, _context())

    assert f"no {missing}" in refused.value.detail
    assert "'Saved'" in refused.value.detail


# --- starting the run ----------------------------------------------------------


@pytest.mark.asyncio
async def test_start_hands_the_config_and_the_callers_context_to_the_run(database):
    crew = _one_agent_one_task(database)
    context = _context(role="operator")
    execution = AsyncMock()
    execution.create_execution = AsyncMock(
        return_value={"execution_id": "run-1", "status": "RUNNING"}
    )
    background = object()
    async with _service(database) as service:
        with patch(f"{MODULE}.ExecutionService", return_value=execution) as cls:
            created = await service.start(
                crew.id,
                context,
                inputs={"topic": "sales"},
                model="run-model",
                background_tasks=background,  # type: ignore[arg-type]
            )

    assert created == {"execution_id": "run-1", "status": "RUNNING"}
    cls.assert_called_once_with(session=service.session)
    kwargs = execution.create_execution.await_args.kwargs
    assert kwargs["config"].crew_id == str(crew.id)
    assert kwargs["config"].inputs["topic"] == "sales"
    # The caller's context (and with it the access token) goes to the run.
    assert kwargs["group_context"] is context
    assert kwargs["background_tasks"] is background


@pytest.mark.asyncio
async def test_nothing_starts_when_the_crew_cannot_be_run(database):
    _one_agent_one_task(database)
    async with _service(database) as service:
        with patch(f"{MODULE}.ExecutionService") as cls:
            with pytest.raises(NotFoundError):
                await service.start(uuid.uuid4(), _context())

    cls.assert_not_called()


@pytest.mark.asyncio
async def test_an_error_from_the_run_start_is_not_swallowed(database):
    crew = _one_agent_one_task(database)
    execution = AsyncMock()
    execution.create_execution = AsyncMock(side_effect=RuntimeError("no slot"))
    async with _service(database) as service:
        with patch(f"{MODULE}.ExecutionService", return_value=execution):
            with pytest.raises(RuntimeError):
                await service.start(crew.id, _context())
