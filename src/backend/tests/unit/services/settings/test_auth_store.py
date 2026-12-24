"""ServiceAuthStore: the auth reads answered by the services, through an auth-scoped session."""

from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.services.settings import auth_store as service_store
from src.utils import auth_store as port
from src.utils.auth_store import WorkspaceSettings


@pytest.fixture
def session():
    return MagicMock(name="session")


@pytest.fixture
def scoped(session):
    """Replace the auth-scoped session with one that yields a fake session."""
    entered = []

    @asynccontextmanager
    async def fake_scope():
        entered.append(True)
        yield session

    with patch("src.db.auth_session.auth_scoped_session", fake_scope):
        yield entered


def test_register_service_auth_store_installs_the_service_implementation(no_auth_store):
    service_store.register_service_auth_store()
    assert isinstance(port.auth_store(), service_store.ServiceAuthStore)


def test_registering_twice_is_harmless(no_auth_store):
    service_store.register_service_auth_store()
    service_store.register_service_auth_store()
    assert isinstance(port.auth_store(), service_store.ServiceAuthStore)


@pytest.mark.asyncio
async def test_workspace_settings_reads_the_configuration_row(scoped, session):
    config = SimpleNamespace(
        workspace_url="https://w.example.com", ai_gateway_enabled=True
    )
    service = MagicMock()
    service.get_databricks_config = AsyncMock(return_value=config)
    with patch(
        "src.services.databricks.workspace.service.DatabricksService",
        return_value=service,
    ) as service_cls:
        result = await service_store.ServiceAuthStore().workspace_settings()

    service_cls.assert_called_once_with(session)
    assert result == WorkspaceSettings(
        workspace_url="https://w.example.com", ai_gateway_enabled=True
    )
    assert scoped == [True]


@pytest.mark.asyncio
async def test_workspace_settings_is_none_when_nothing_is_saved(scoped):
    service = MagicMock()
    service.get_databricks_config = AsyncMock(return_value=None)
    with patch(
        "src.services.databricks.workspace.service.DatabricksService",
        return_value=service,
    ):
        assert await service_store.ServiceAuthStore().workspace_settings() is None


@pytest.mark.asyncio
async def test_pat_is_looked_up_for_the_one_group_and_decrypted(scoped):
    api_service = MagicMock()
    api_service.find_by_name = AsyncMock(
        side_effect=[None, SimpleNamespace(encrypted_value="cipher")]
    )
    with (
        patch(
            "src.services.settings.api_keys.ApiKeysService", return_value=api_service
        ) as cls,
        patch(
            "src.utils.encryption_utils.EncryptionUtils.decrypt_value",
            return_value="dapi-secret",
        ),
    ):
        pat = await service_store.ServiceAuthStore().pat_for_group("group-7")

    cls.assert_called_once()
    assert cls.call_args.kwargs == {"group_id": "group-7"}
    assert [c.args[0] for c in api_service.find_by_name.await_args_list] == [
        "DATABRICKS_TOKEN",
        "DATABRICKS_API_KEY",
    ]
    assert pat == "dapi-secret"


@pytest.mark.asyncio
async def test_a_failing_key_lookup_reads_as_no_pat(scoped):
    api_service = MagicMock()
    api_service.find_by_name = AsyncMock(side_effect=RuntimeError("db down"))
    with patch(
        "src.services.settings.api_keys.ApiKeysService", return_value=api_service
    ):
        assert await service_store.ServiceAuthStore().pat_for_group("group-7") is None


@pytest.mark.asyncio
async def test_memberships_resolve_through_the_user_and_group_services():
    user = SimpleNamespace(id="u1", email="a@example.com", is_system_admin=False)
    groups = [(SimpleNamespace(id="g1"), "admin")]
    user_service = MagicMock()
    user_service.get_or_create_user_by_email = AsyncMock(return_value=user)
    group_service = MagicMock()
    group_service.get_user_groups_with_roles = AsyncMock(return_value=groups)

    async def run_it(work):
        session = MagicMock()
        session.commit = AsyncMock()
        return await work(session)

    with (
        patch("src.db.loop_operations.execute_db_operation_smart", side_effect=run_it),
        patch("src.services.groups.users.UserService", return_value=user_service),
        patch("src.services.groups.groups.GroupService", return_value=group_service),
    ):
        result = await service_store.ServiceAuthStore().memberships("a@example.com")

    assert result == (user, groups)
    user_service.get_or_create_user_by_email.assert_awaited_once_with(
        "a@example.com", update_login=False
    )
