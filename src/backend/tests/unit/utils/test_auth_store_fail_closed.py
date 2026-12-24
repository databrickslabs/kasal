"""Fail-closed: an unregistered auth store must RAISE through the auth chain.

Before the port, a read that failed degraded quietly (no PAT, so the chain fell
through to environment variables). With the store unregistered, every path that
reads the database must surface AuthStoreNotRegistered instead.
"""

from unittest.mock import patch

import pytest

from src.utils import databricks_auth
from src.utils.auth_store import AuthStoreNotRegistered
from src.utils.user_context import GroupContext, clear_membership_cache


@pytest.fixture
def workspace_configured(monkeypatch):
    """The workspace host is already loaded, so the chain reaches the PAT step."""
    monkeypatch.setattr(databricks_auth._databricks_auth, "_config_loaded", True)
    monkeypatch.setattr(
        databricks_auth._databricks_auth,
        "_workspace_host",
        "https://workspace.example.com",
    )
    monkeypatch.setattr(databricks_auth._databricks_auth, "_client_id", None)
    monkeypatch.setattr(databricks_auth._databricks_auth, "_client_secret", None)


@pytest.mark.asyncio
async def test_the_pat_step_raises_instead_of_falling_back_to_env(
    no_auth_store, workspace_configured, monkeypatch
):
    """The PAT read is not swallowed, so the environment PAT is never reached."""
    monkeypatch.setenv("DATABRICKS_TOKEN", "env-pat-must-not-be-used")

    with pytest.raises(AuthStoreNotRegistered):
        await databricks_auth.get_auth_context(group_id="group-1")


@pytest.mark.asyncio
async def test_the_workspace_host_load_raises(no_auth_store, monkeypatch):
    """The first read of the chain (the workspace host) propagates too."""
    monkeypatch.setattr(databricks_auth._databricks_auth, "_config_loaded", False)

    with pytest.raises(AuthStoreNotRegistered):
        await databricks_auth.get_auth_context(group_id="group-1")


@pytest.mark.asyncio
async def test_load_config_itself_raises(no_auth_store, monkeypatch):
    monkeypatch.setattr(databricks_auth._databricks_auth, "_config_loaded", False)

    with pytest.raises(AuthStoreNotRegistered):
        await databricks_auth._databricks_auth._load_config()


@pytest.mark.asyncio
async def test_the_workspace_client_wrapper_raises_rather_than_returning_none(
    no_auth_store, monkeypatch
):
    monkeypatch.setattr(databricks_auth._databricks_auth, "_config_loaded", False)

    with pytest.raises(AuthStoreNotRegistered):
        await databricks_auth.get_workspace_client(group_id="group-1")


@pytest.mark.asyncio
async def test_database_pat_raises(no_auth_store):
    with pytest.raises(AuthStoreNotRegistered):
        await databricks_auth._database_pat("group-1")


@pytest.mark.asyncio
async def test_group_membership_read_raises(no_auth_store):
    clear_membership_cache()
    with pytest.raises(AuthStoreNotRegistered):
        await GroupContext._get_user_group_memberships_with_roles("someone@example.com")


@pytest.mark.asyncio
async def test_from_email_raises_the_store_error_not_an_access_denial(no_auth_store):
    """A ValueError here would read as 403 'access denied'; this is a 503 fault."""
    clear_membership_cache()
    with pytest.raises(AuthStoreNotRegistered):
        await GroupContext.from_email("someone@example.com")


@pytest.mark.asyncio
async def test_the_api_gate_maps_a_missing_registration_to_503(no_auth_store):
    """get_group_context turns resolver failures into 503 (not 403, not an empty context)."""
    from src.core.exceptions import KasalError
    from src.dependencies.providers import get_group_context

    request = type("Req", (), {})()
    request.url = type("U", (), {"path": "/api/v1/x"})()
    request.client = None
    request.query_params = {}
    request.state = type("State", (), {})()

    with (
        patch(
            "src.dependencies.providers.running_in_databricks_apps", return_value=False
        ),
        patch("src.dependencies.providers.is_production", return_value=False),
        pytest.raises(KasalError) as exc_info,
    ):
        await get_group_context(
            request=request,  # type: ignore[arg-type]
            x_forwarded_email="someone@example.com",
            x_forwarded_access_token=None,
            x_auth_request_email=None,
            x_auth_request_user=None,
            x_auth_request_access_token=None,
            x_group_id=None,
            x_group_domain=None,
        )
    assert exc_info.value.status_code == 503
