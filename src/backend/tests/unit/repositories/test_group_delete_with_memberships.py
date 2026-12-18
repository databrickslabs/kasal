"""Deleting a group with members removes the memberships with it.

Regression: ``DELETE /groups/{id}`` went through ``BaseRepository.delete``, a
bulk ``DELETE`` that skips the ORM ``delete-orphan`` cascade, and
``group_users.group_id`` has no ``ON DELETE``. With SQLite's foreign keys on (as
the app runs them) a group with members failed with ``FOREIGN KEY constraint
failed`` and the router turned that into a 404 carrying the SQL.

Run against a real SQLite database with ``PRAGMA foreign_keys=ON``: a mocked
session cannot see a constraint.
"""

import pytest
import pytest_asyncio
from sqlalchemy import event, func, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine
from sqlalchemy.orm import sessionmaker

from src.models.group import Group, GroupUser
from src.models.user import User
from src.repositories.group_repository import GroupRepository


@pytest_asyncio.fixture
async def session():
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")

    @event.listens_for(engine.sync_engine, "connect")
    def _fk_on(dbapi_connection, _record):
        dbapi_connection.execute("PRAGMA foreign_keys=ON")

    async with engine.begin() as conn:
        for table in (User.__table__, Group.__table__, GroupUser.__table__):
            await conn.run_sync(table.create)
    maker = sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)
    async with maker() as s:
        s.add(User(id="u1", username="u1", email="u1@example.com"))
        s.add(Group(id="team", name="Team"))
        s.add(Group(id="other", name="Other"))
        await s.flush()
        s.add(GroupUser(id="m1", group_id="team", user_id="u1"))
        s.add(GroupUser(id="m2", group_id="other", user_id="u1"))
        await s.commit()
        yield s
    await engine.dispose()


async def _count(session, model, **where):
    query = select(func.count()).select_from(model)
    for column, value in where.items():
        query = query.where(getattr(model, column) == value)
    return (await session.execute(query)).scalar_one()


@pytest.mark.asyncio
async def test_the_bulk_delete_fails_on_a_group_with_members(session):
    """The bug, pinned: the generic delete cannot remove this group."""
    with pytest.raises(IntegrityError):
        await GroupRepository(session).delete("team")
    await session.rollback()


@pytest.mark.asyncio
async def test_group_and_its_memberships_are_deleted(session):
    assert await GroupRepository(session).delete_with_memberships("team") is True
    await session.commit()

    assert await _count(session, Group, id="team") == 0
    assert await _count(session, GroupUser, group_id="team") == 0
    # Another group's membership of the same user is untouched.
    assert await _count(session, GroupUser, group_id="other") == 1
    assert await _count(session, User, id="u1") == 1


@pytest.mark.asyncio
async def test_unknown_group_deletes_nothing(session):
    assert await GroupRepository(session).delete_with_memberships("nope") is False
