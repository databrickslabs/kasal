"""A task or crew that names an agent/task that is not there is a 422.

Regression: ``POST /tasks`` with an unknown ``agent_id`` came back as a 500
(the router mapped every exception to 500), and ``POST /crews`` with unknown
``agent_ids`` / ``task_ids`` was saved and only failed when run. An id from
another workspace reads as missing.

Runs against a real SQLite database through the services, so the lookups are
the ones the API makes.
"""

import pytest
import pytest_asyncio
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

import src.models.all_models  # noqa: F401  registers every table on Base
from src.core.exceptions import UnprocessableEntityError
from src.models.base import Base
from src.schemas.agent import AgentCreate
from src.schemas.crew import CrewCreate
from src.schemas.task import TaskCreate
from src.services.catalog.agents import AgentService
from src.services.catalog.crews import CrewService
from src.services.catalog.tasks import TaskService
from src.utils.user_context import GroupContext

MINE = GroupContext(group_ids=["mine"], group_email="me@example.com")
THEIRS = GroupContext(group_ids=["theirs"], group_email="them@example.com")


@pytest_asyncio.fixture
async def session():
    engine = create_async_engine(
        "sqlite+aiosqlite://",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    maker = sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)
    async with maker() as s:
        yield s
    await engine.dispose()


def _agent(name="writer"):
    return AgentCreate(name=name, role="r", goal="g", backstory="b")


def _task(agent_id=None):
    return TaskCreate(
        name="draft", description="d", expected_output="o", agent_id=agent_id
    )


@pytest.mark.asyncio
async def test_task_with_unknown_agent_is_422(session):
    with pytest.raises(UnprocessableEntityError, match="no-such-agent"):
        await TaskService(session).create_with_group(_task("no-such-agent"), MINE)


@pytest.mark.asyncio
async def test_task_with_another_workspaces_agent_is_422(session):
    theirs = await AgentService(session).create_with_group(_agent(), THEIRS)
    with pytest.raises(UnprocessableEntityError):
        await TaskService(session).create_with_group(_task(theirs.id), MINE)


@pytest.mark.asyncio
async def test_task_with_own_or_no_agent_is_created(session):
    agent = await AgentService(session).create_with_group(_agent(), MINE)
    assert (await TaskService(session).create_with_group(_task(agent.id), MINE)).id
    assert (await TaskService(session).create_with_group(_task(""), MINE)).id
    assert (await TaskService(session).create_with_group(_task(None), MINE)).id


@pytest.mark.asyncio
async def test_crew_with_unknown_agents_or_tasks_is_422(session):
    agent = await AgentService(session).create_with_group(_agent(), MINE)
    task = await TaskService(session).create_with_group(_task(agent.id), MINE)
    crews = CrewService(session)

    with pytest.raises(UnprocessableEntityError, match="ghost-agent"):
        await crews.create_with_group(
            CrewCreate(name="c1", agent_ids=[agent.id, "ghost-agent"], task_ids=[]),
            MINE,
        )
    with pytest.raises(UnprocessableEntityError, match="ghost-task"):
        await crews.create_with_group(
            CrewCreate(name="c2", agent_ids=[agent.id], task_ids=["ghost-task"]),
            MINE,
        )
    crew = await crews.create_with_group(
        CrewCreate(name="c3", agent_ids=[agent.id], task_ids=[str(task.id)]), MINE
    )
    assert crew.id
