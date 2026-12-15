"""The development fallback identity is never created in a shared database.

A request without an identity header runs as ``dev@localhost`` when
LOCAL_DEV_AUTH is on. That identity is a convenience of a local SQLite file. A
local backend pointed at a shared Lakebase schema must not add it to the apps'
user list, and as the first user it must not become the system admin.
"""

from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest

from src.services.groups.users import UserService

DEV = "dev@localhost"


def _service(dialect: str) -> UserService:
    session = MagicMock()
    session.bind = SimpleNamespace(dialect=SimpleNamespace(name=dialect))
    service = UserService(session)
    service.user_repo = AsyncMock()
    service.user_repo.get_by_email.return_value = None
    # The username is free; an unset AsyncMock would look taken and loop forever.
    service.user_repo.get_by_username.return_value = None
    service.user_repo.create.return_value = MagicMock(id="u1", email=DEV)
    service.ensure_personal_workspace_id = AsyncMock()
    service._handle_first_user_admin_setup = AsyncMock()
    return service


@pytest.mark.asyncio
@pytest.mark.parametrize("dialect", ["postgresql", "asyncpg"])
async def test_a_shared_database_never_gets_the_dev_identity(dialect):
    service = _service(dialect)

    assert await service.get_or_create_user_by_email(DEV) is None

    service.user_repo.create.assert_not_awaited()
    service.user_repo.get_by_email.assert_not_awaited()
    service._handle_first_user_admin_setup.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_dev_row_already_in_a_shared_database_is_not_used_either():
    """An identity made before this rule must not authenticate on a shared schema."""
    service = _service("postgresql")
    service.user_repo.get_by_email.return_value = MagicMock(id="u0", email=DEV)

    assert await service.get_or_create_user_by_email(DEV) is None

    service.user_repo.get_by_email.assert_not_awaited()


@pytest.mark.asyncio
async def test_the_dev_identity_is_created_in_a_local_sqlite_database():
    service = _service("sqlite")

    user = await service.get_or_create_user_by_email(DEV)

    assert user is not None
    service.user_repo.create.assert_awaited_once()


@pytest.mark.asyncio
async def test_a_real_identity_is_unaffected_by_the_shared_database_rule():
    service = _service("postgresql")
    service.user_repo.create.return_value = MagicMock(id="u2", email="a@example.com")

    user = await service.get_or_create_user_by_email("a@example.com")

    assert user is not None
    service.user_repo.create.assert_awaited_once()
