"""Regression tests for force-deleting flows against a real SQLite database.

Reproduces the bug where ``the flow delete`` passed a
``uuid.UUID`` object straight into a raw ``text()`` query:

    sqlite3.ProgrammingError: Error binding parameter 1: type 'UUID' is not supported

and the follow-on bug where ``str(uuid)`` (dashed form) failed to match the
dashless hex that SQLAlchemy's ``postgresql.UUID`` type stores on SQLite,
yielding a spurious 404 "Flow not found".

These use a real in-memory SQLite engine (StaticPool so every session shares
one connection) rather than mocks, because the bug only manifests when SQLAlchemy
actually binds the value to the SQLite driver — a mocked session cannot catch it.
"""

import uuid

import pytest
import pytest_asyncio
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

import src.models  # noqa: F401  registers all ORM models on Base.metadata
from src.models.base import Base
from src.models.execution_history import ExecutionHistory
from src.models.flow import Flow
from src.services.flow_builder.flow_service import FlowService


@pytest_asyncio.fixture
async def session_factory():
    engine = create_async_engine(
        "sqlite+aiosqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    factory = sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)
    yield factory
    await engine.dispose()


class _Ctx:
    def __init__(self, group_ids):
        self.group_ids = group_ids


@pytest.mark.asyncio
@pytest.mark.parametrize("with_runs, runs_left", [(False, 1), (True, 0)])
async def test_the_runs_go_only_when_asked(session_factory, with_runs, runs_left):
    """Deleting a flow used to delete its whole run history with it."""
    flow_id = uuid.uuid4()
    async with session_factory() as s:
        s.add(Flow(id=flow_id, name="todelete", group_id="g1"))
        s.add(
            ExecutionHistory(
                job_id="job-1",
                flow_id=flow_id,
                execution_type="flow",
                status="COMPLETED",
                run_name="r1",
            )
        )
        await s.commit()

    async with session_factory() as s:
        svc = FlowService(session=s)
        assert await svc.delete_flow_with_group_check(
            flow_id, _Ctx(group_ids=["g1"]), with_runs=with_runs
        )
        await s.commit()

    async with session_factory() as s:
        flows = (await s.execute(text("SELECT COUNT(*) FROM flows"))).scalar()
        execs = (
            await s.execute(text("SELECT COUNT(*) FROM executionhistory"))
        ).scalar()
        assert flows == 0
        assert execs == runs_left


@pytest.mark.asyncio
async def test_force_delete_flow_with_group_check_uuid_object(session_factory):
    """The group-check variant also binds the UUID correctly and deletes the flow."""
    flow_id = uuid.uuid4()
    async with session_factory() as s:
        s.add(Flow(id=flow_id, name="todelete2", group_id="g1"))
        await s.commit()

    async with session_factory() as s:
        svc = FlowService(session=s)
        assert (
            await svc.delete_flow_with_group_check(flow_id, _Ctx(group_ids=["g1"]))
            is True
        )
        await s.commit()

    async with session_factory() as s:
        flows = (await s.execute(text("SELECT COUNT(*) FROM flows"))).scalar()
        assert flows == 0


@pytest.mark.asyncio
async def test_deleting_a_flow_withdraws_its_publication(session_factory):
    """A publication outlives the flow it names unless the delete removes it.

    The registry is what MCP's tool list, the A2A card and the chat route
    catalogue all read, so a surviving row leaves every surface advertising a
    capability that resolves to nothing.
    """
    from src.models.crew_publication import CrewPublication

    flow_id = uuid.uuid4()
    async with session_factory() as s:
        s.add(Flow(id=flow_id, name="published", group_id="g1"))
        s.add(
            CrewPublication(
                entity_type="flow",
                entity_id=str(flow_id),
                external_name="swiss_news",
                description="Swiss news, daily.",
                protocols=["mcp", "chat"],
                group_id="g1",
            )
        )
        await s.commit()

    async with session_factory() as s:
        svc = FlowService(session=s)
        assert (
            await svc.delete_flow_with_group_check(flow_id, _Ctx(group_ids=["g1"]))
            is True
        )
        await s.commit()

    async with session_factory() as s:
        remaining = (
            await s.execute(text("SELECT COUNT(*) FROM publications"))
        ).scalar()
        assert remaining == 0


@pytest.mark.asyncio
async def test_deleting_all_flows_withdraws_them_and_keeps_the_runs(session_factory):
    from src.models.crew_publication import CrewPublication

    async with session_factory() as s:
        for name in ("one", "two"):
            flow_id = uuid.uuid4()
            s.add(Flow(id=flow_id, name=name, group_id="g1"))
            s.add(
                CrewPublication(
                    entity_type="flow",
                    entity_id=str(flow_id),
                    external_name=name,
                    description="d",
                    protocols=["mcp"],
                    group_id="g1",
                )
            )
            s.add(
                ExecutionHistory(
                    job_id=f"job-{name}",
                    flow_id=flow_id,
                    execution_type="flow",
                    status="COMPLETED",
                    run_name=name,
                )
            )
        s.add(Flow(id=uuid.uuid4(), name="of another workspace", group_id="g2"))
        await s.commit()

    async with session_factory() as s:
        await FlowService(session=s).delete_all_flows_for_group(_Ctx(["g1"]))
        await s.commit()

    async with session_factory() as s:
        counts = [
            (await s.execute(text(f"SELECT COUNT(*) FROM {table}"))).scalar()
            for table in ("flows", "publications", "executionhistory")
        ]
        assert counts == [1, 0, 2]


@pytest.mark.asyncio
async def test_delete_accepts_string_flow_id(session_factory):
    """A string flow_id is coerced and matched against the stored hex form."""
    flow_id = uuid.uuid4()
    async with session_factory() as s:
        s.add(Flow(id=flow_id, name="todelete3", group_id="g1"))
        await s.commit()

    async with session_factory() as s:
        svc = FlowService(session=s)
        assert await svc.delete_flow_with_group_check(
            str(flow_id), _Ctx(group_ids=["g1"])
        )
        await s.commit()

    async with session_factory() as s:
        flows = (await s.execute(text("SELECT COUNT(*) FROM flows"))).scalar()
        assert flows == 0
