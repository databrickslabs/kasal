"""Id lookups that used to query 500 ids at a time are one query, on real SQLite."""

from contextlib import asynccontextmanager

import pytest
from sqlalchemy import create_engine, event
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from sqlalchemy.orm import Session
from sqlalchemy.pool import NullPool

from src.models.base import Base
from src.models.execution_history import ExecutionHistory
from src.models.tool import Tool
from src.repositories.execution_history_repository import ExecutionHistoryRepository
from src.repositories.tool_repository import ToolRepository

ROWS = 1_200  # more than two of the old 500-id chunks


@pytest.fixture
def db_url(tmp_path):
    path = tmp_path / "lookups.db"
    sync = create_engine(f"sqlite:///{path}")
    Base.metadata.create_all(sync, tables=[Tool.__table__, ExecutionHistory.__table__])
    with Session(sync) as session:
        session.add_all(
            Tool(id=i, title=f"tool {i}", description="d", icon="i")
            for i in range(1, ROWS + 1)
        )
        session.add_all(
            ExecutionHistory(job_id=f"job-{i}", status="RUNNING")
            for i in range(1, ROWS + 1)
        )
        session.commit()
    sync.dispose()
    return f"sqlite+aiosqlite:///{path}"


@asynccontextmanager
async def _session(db_url):
    engine = create_async_engine(db_url, poolclass=NullPool)
    selects = []
    event.listen(
        engine.sync_engine,
        "before_cursor_execute",
        lambda *args: (
            selects.append(args[2])
            if args[2].lstrip().upper().startswith("SELECT")
            else None
        ),
    )
    try:
        async with async_sessionmaker(engine, expire_on_commit=False)() as session:
            yield session, selects
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_tools_by_id_are_one_query(db_url):
    async with _session(db_url) as (session, selects):
        tools = await ToolRepository(session).find_by_ids(
            list(range(1, ROWS + 1)) + [1, 2]
        )
    assert sorted(tool.id for tool in tools) == list(range(1, ROWS + 1))
    assert len(selects) == 1


@pytest.mark.asyncio
async def test_statuses_by_job_id_are_one_query(db_url):
    async with _session(db_url) as (session, selects):
        rows = await ExecutionHistoryRepository(
            session
        ).get_execution_statuses_by_job_ids([f"job-{i}" for i in range(1, ROWS + 1)])
    assert sorted(row.job_id for row in rows) == sorted(
        f"job-{i}" for i in range(1, ROWS + 1)
    )
    assert {row.status for row in rows} == {"RUNNING"}
    assert len(selects) == 1
