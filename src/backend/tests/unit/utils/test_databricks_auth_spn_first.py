"""The chain is OBO → SPN → PAT: the app's service principal before a stored PAT.

A stored PAT is one teamspace member's privileges. With no user token and an app
identity configured, the chain must use the service principal and never read the
PAT. Without an app identity the stored PAT (then local dev) still applies.
"""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.utils import databricks_auth as m
from src.utils import obo_validation
from src.utils.databricks_auth import (
    DatabricksAuth,
    _databricks_auth,
    get_auth_context,
    prime_run_credential,
)
from src.utils.run_credential import primed_credential, reset_run_credential

HOST = "https://workspace.example.com"


@pytest.fixture(autouse=True)
def _isolated_auth_state():
    """Save and restore the process-wide auth singleton and the caches."""
    fields = [
        "workspace_host",
        "client_id",
        "client_secret",
        "service_token",
        "service_token_fetched_at",
        "config_loaded",
    ]
    saved = {f: getattr(_databricks_auth, f"_{f}") for f in fields}
    m._OBO_VALIDATION_CACHE.clear()
    m._PAT_TOKEN_CACHE.clear()
    reset_run_credential()
    yield
    for f, v in saved.items():
        setattr(_databricks_auth, f"_{f}", v)
    m._OBO_VALIDATION_CACHE.clear()
    m._PAT_TOKEN_CACHE.clear()
    reset_run_credential()


def _configure_spn(token="spn-token"):
    _databricks_auth._workspace_host = HOST
    _databricks_auth._config_loaded = True
    _databricks_auth._client_id = "app-client-id"
    _databricks_auth._client_secret = "app-client-secret"
    _databricks_auth._service_token = token
    _databricks_auth._service_token_fetched_at = 1e12  # far from expiry


def _configure_no_spn():
    _databricks_auth._workspace_host = HOST
    _databricks_auth._config_loaded = True
    _databricks_auth._client_id = None
    _databricks_auth._client_secret = None


def _patched_load_config():
    return patch.object(
        _databricks_auth, "_load_config", new_callable=AsyncMock, return_value=True
    )


def _mock_user_client():
    user = MagicMock()
    user.user_name = "someone@example.com"
    user.application_id = None
    client = MagicMock()
    client.current_user.me.return_value = user
    return client


class TestSpnBeforePat:
    @pytest.mark.asyncio
    async def test_spn_configured_and_stored_pat_uses_spn_and_never_reads_pat(self):
        """(a) no OBO + SPN + stored PAT: the SPN is used, the PAT is not read."""
        _configure_spn()
        database_pat = AsyncMock(return_value="member-pat")
        with (
            _patched_load_config(),
            patch.object(m, "_database_pat", database_pat),
            patch.object(
                _databricks_auth, "_is_service_token_expired", return_value=False
            ),
        ):
            ctx = await get_auth_context(group_id="grp-1")

        assert ctx is not None
        assert ctx.auth_method == "service_principal"
        assert ctx.token == "spn-token"
        database_pat.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_spn_configured_and_token_mint_fails_does_not_fall_back_to_pat(self):
        """SPN configured but no token: fail closed, the stored PAT is never used."""
        _configure_spn()
        database_pat = AsyncMock(return_value="member-pat")
        with (
            _patched_load_config(),
            patch.object(m, "_database_pat", database_pat),
            patch.object(
                _databricks_auth, "_is_service_token_expired", return_value=True
            ),
            patch.object(
                _databricks_auth,
                "_refresh_service_token",
                new_callable=AsyncMock,
                return_value=None,
            ),
        ):
            ctx = await get_auth_context(group_id="grp-1")

        assert ctx is None
        database_pat.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_no_user_token_and_no_spn_uses_stored_pat(self):
        """(b) no OBO + no SPN + stored PAT: the group's PAT applies."""
        _configure_no_spn()
        database_pat = AsyncMock(return_value="group-pat")
        with (
            _patched_load_config(),
            patch.object(m, "_database_pat", database_pat),
        ):
            ctx = await get_auth_context(group_id="grp-1")

        assert ctx is not None
        assert ctx.auth_method == "pat"
        assert ctx.token == "group-pat"
        database_pat.assert_awaited_once_with("grp-1")

    @pytest.mark.asyncio
    async def test_obo_token_wins_over_spn_and_stored_pat(self):
        """(c) OBO present: the user's token is used, unchanged by the reorder."""
        _configure_spn()
        database_pat = AsyncMock(return_value="member-pat")
        service_token = AsyncMock(return_value="spn-token")
        with (
            _patched_load_config(),
            patch.object(m, "_database_pat", database_pat),
            patch.object(m, "service_principal_token", service_token),
            patch.object(obo_validation, "WorkspaceClient", return_value=_mock_user_client()),
        ):
            ctx = await get_auth_context(user_token="user-obo-token", group_id="grp-1")

        assert ctx is not None
        assert ctx.auth_method == "obo"
        assert ctx.token == "user-obo-token"
        database_pat.assert_not_awaited()
        service_token.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_skip_db_auth_still_uses_spn(self):
        """skip_db_auth skips the PAT read; the SPN needs no database and still applies."""
        _configure_spn()
        database_pat = AsyncMock(return_value="member-pat")
        with (
            _patched_load_config(),
            patch.object(m, "_database_pat", database_pat),
            patch.object(
                _databricks_auth, "_is_service_token_expired", return_value=False
            ),
        ):
            ctx = await get_auth_context(skip_db_auth=True)

        assert ctx is not None
        assert ctx.auth_method == "service_principal"
        database_pat.assert_not_awaited()


class TestPrimingFollowsTheOrder:
    @pytest.mark.asyncio
    async def test_subprocess_priming_primes_the_spn_and_not_the_pat(self):
        """(d) a child primes its run credential through the same chain: SPN, no PAT read."""
        _configure_spn()
        database_pat = AsyncMock(return_value="member-pat")
        user_context = MagicMock()
        user_context.get_group_context.return_value = None
        with (
            _patched_load_config(),
            patch.object(m, "_database_pat", database_pat),
            patch("src.utils.user_context.UserContext", user_context),
            patch.object(
                _databricks_auth, "_is_service_token_expired", return_value=False
            ),
        ):
            primed = await prime_run_credential()

        assert primed is True
        database_pat.assert_not_awaited()
        is_primed, credential = primed_credential(None)
        assert is_primed is True
        assert credential is not None
        assert credential.auth_method == "service_principal"
        assert credential.token == "spn-token"


class TestLegacyHeaderChainOrder:
    @pytest.mark.asyncio
    async def test_legacy_headers_use_spn_before_pat(self):
        """The DatabricksAuth header path also goes SPN before PAT."""
        auth = DatabricksAuth()
        auth._workspace_host = HOST
        auth._client_id = "app-client-id"
        auth._client_secret = "app-client-secret"
        auth._api_token = "member-pat"
        auth._service_token = "spn-token"
        auth._service_token_fetched_at = 1e12
        with (
            patch.object(
                auth, "_load_config", new_callable=AsyncMock, return_value=True
            ),
            patch.object(auth, "_validate_token", new_callable=AsyncMock) as validate,
        ):
            headers, error = await auth.get_auth_headers()

        assert error is None
        assert headers["Authorization"] == "Bearer spn-token"
        validate.assert_not_awaited()
