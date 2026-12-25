"""Which credential a Genie-space export sends, and where the workspace URL comes from.

The order is the auth chain's: the caller's OBO token, then the app's service
principal, then a PAT exported in a local shell, and only then the workspace's
stored PAT — a stored PAT is one person's privileges.
"""

from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.services.databricks.analytics import export
from src.services.databricks.analytics.export import AnalyticsExportService

_AUTH = "src.utils.databricks_auth"


def _chain(spn=None, env_pat=None, stored=None):
    return (
        patch(f"{_AUTH}.service_principal_token", AsyncMock(return_value=spn)),
        patch(f"{_AUTH}.local_dev_pat", MagicMock(return_value=env_pat)),
        patch.object(export, "_workspace_stored_pat", AsyncMock(return_value=stored)),
    )


async def _token(user_token=None, **chain):
    spn, env, stored = _chain(**chain)
    with spn as spn_mock, env, stored as stored_mock:
        token = await AnalyticsExportService(user_token=user_token)._export_token()
    return token, spn_mock, stored_mock


@pytest.mark.asyncio
async def test_the_callers_token_wins_and_nothing_else_is_asked():
    token, spn, stored = await _token("obo", spn="spn", env_pat="env", stored="pat")
    assert token == "obo"
    spn.assert_not_awaited()
    stored.assert_not_awaited()


@pytest.mark.asyncio
async def test_the_app_service_principal_comes_before_any_pat():
    token, _, stored = await _token(spn="spn", env_pat="env", stored="pat")
    assert token == "spn"
    stored.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_local_shell_pat_comes_before_the_stored_one():
    token, _, stored = await _token(env_pat="env", stored="pat")
    assert token == "env"
    stored.assert_not_awaited()


@pytest.mark.asyncio
async def test_the_stored_pat_is_the_last_resort():
    token, _, _ = await _token(stored="pat")
    assert token == "pat"


@pytest.mark.asyncio
async def test_a_failed_stored_pat_lookup_sends_no_token():
    spn, env, _ = _chain()
    failing = patch.object(
        export, "_workspace_stored_pat", AsyncMock(side_effect=RuntimeError("db down"))
    )
    with spn, env, failing:
        assert await AnalyticsExportService()._export_token() is None


def test_the_workspace_url_loses_its_trailing_slash():
    auth = SimpleNamespace(_workspace_host="https://example.com/")
    with patch(f"{_AUTH}._databricks_auth", auth):
        assert export._workspace_url() == "https://example.com"


def test_no_workspace_url_is_an_error():
    with patch(f"{_AUTH}._databricks_auth", SimpleNamespace(_workspace_host=None)):
        with pytest.raises(RuntimeError, match="No Databricks workspace URL"):
            export._workspace_url()


def _stored_keys(values):
    keys = {name: SimpleNamespace(encrypted_value=v) for name, v in values.items()}
    service = MagicMock()
    service.find_by_name = AsyncMock(side_effect=lambda name: keys.get(name))

    @asynccontextmanager
    async def session():
        yield object()

    return (
        patch("src.db.session.routed_scoped_session", session),
        patch("src.services.settings.api_keys.ApiKeysService", return_value=service),
        patch(
            "src.utils.encryption_utils.EncryptionUtils.decrypt_value",
            side_effect=lambda v: f"plain-{v}",
        ),
    )


def _in_group(group_id):
    ctx = SimpleNamespace(primary_group_id=group_id)
    return patch(
        "src.utils.user_context.UserContext.get_group_context", return_value=ctx
    )


@pytest.mark.asyncio
async def test_the_stored_pat_is_read_for_the_current_workspace_only():
    session, service_cls, decrypt = _stored_keys({"DATABRICKS_TOKEN": "enc"})
    with _in_group("g1"), session, service_cls as built, decrypt:
        assert await export._workspace_stored_pat() == "plain-enc"
    assert built.call_args.kwargs["group_id"] == "g1"


@pytest.mark.asyncio
async def test_the_api_key_name_is_the_fallback_name():
    session, service_cls, decrypt = _stored_keys({"DATABRICKS_API_KEY": "enc2"})
    with _in_group("g1"), session, service_cls, decrypt:
        assert await export._workspace_stored_pat() == "plain-enc2"


@pytest.mark.asyncio
async def test_without_a_workspace_no_stored_pat_is_read():
    session, service_cls, decrypt = _stored_keys({"DATABRICKS_TOKEN": "enc"})
    with _in_group(None), session, service_cls as built, decrypt:
        assert await export._workspace_stored_pat() is None
    built.assert_not_called()
