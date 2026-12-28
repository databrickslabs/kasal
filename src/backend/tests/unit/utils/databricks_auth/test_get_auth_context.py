"""get_auth_context: entry checks, OBO, the service principal and the local-dev environment PAT."""

import os
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.utils.databricks_auth import _databricks_auth, get_auth_context

from .support import AuthContextCase


class TestGetAuthContextObo(AuthContextCase):
    """get_auth_context: its entry checks and the OBO step."""

    @pytest.mark.asyncio
    async def test_config_load_fails(self):
        with patch.object(
            _databricks_auth, "_load_config", new_callable=AsyncMock, return_value=False
        ):
            assert await get_auth_context() is None

    @pytest.mark.asyncio
    @pytest.mark.parametrize("in_app", [False, True])
    async def test_no_workspace_host(self, in_app):
        s = self._save()
        _databricks_auth._workspace_host = None
        try:
            with (
                patch.object(
                    _databricks_auth,
                    "_load_config",
                    new_callable=AsyncMock,
                    return_value=True,
                ),
                patch(
                    "src.utils.databricks_app.is_databricks_app", return_value=in_app
                ),
                patch("src.utils.databricks_auth.logger") as log,
            ):
                assert await get_auth_context() is None
                if in_app:
                    log.error.assert_called_once_with(
                        "No workspace host available after config load"
                    )
                else:
                    log.error.assert_not_called()
                    log.debug.assert_any_call(
                        "Databricks authentication unavailable: no workspace configured"
                    )
        finally:
            self._restore(s)

    @pytest.mark.asyncio
    async def test_obo_success(self):
        s = self._save()
        _databricks_auth._workspace_host = "https://h.com"
        mock_user = MagicMock()
        mock_user.user_name = "u@example.com"
        mock_user.application_id = None
        mock_client = MagicMock()
        mock_client.current_user.me.return_value = mock_user
        try:
            with (
                patch.object(
                    _databricks_auth,
                    "_load_config",
                    new_callable=AsyncMock,
                    return_value=True,
                ),
                patch(
                    "src.utils.databricks_auth.WorkspaceClient",
                    return_value=mock_client,
                ),
            ):
                ctx = await get_auth_context(user_token="user_tok")
            assert ctx.auth_method == "obo" and ctx.user_identity == "u@example.com"
        finally:
            self._restore(s)

    @pytest.mark.asyncio
    async def test_obo_uses_application_id(self):
        s = self._save()
        _databricks_auth._workspace_host = "https://h.com"
        mock_user = MagicMock()
        mock_user.user_name = None
        mock_user.application_id = "app-123"
        mock_client = MagicMock()
        mock_client.current_user.me.return_value = mock_user
        try:
            with (
                patch.object(
                    _databricks_auth,
                    "_load_config",
                    new_callable=AsyncMock,
                    return_value=True,
                ),
                patch(
                    "src.utils.databricks_auth.WorkspaceClient",
                    return_value=mock_client,
                ),
            ):
                result = await get_auth_context(user_token="tok")
            assert result.user_identity == "app-123"
        finally:
            self._restore(s)

    @pytest.mark.asyncio
    async def test_obo_fails_falls_through(self):
        """Lines 988-990: OBO WorkspaceClient raises."""
        s = self._save()
        _databricks_auth._workspace_host = "https://h.com"
        _databricks_auth._client_id = None
        _databricks_auth._client_secret = None
        mock_session = AsyncMock()
        mock_session.__aenter__ = AsyncMock(return_value=mock_session)
        mock_session.__aexit__ = AsyncMock(return_value=False)
        try:
            with (
                patch.object(
                    _databricks_auth,
                    "_load_config",
                    new_callable=AsyncMock,
                    return_value=True,
                ),
                patch(
                    "src.utils.databricks_auth.WorkspaceClient",
                    side_effect=Exception("obo fail"),
                ),
                patch("src.services.settings.api_keys.ApiKeysService"),
                patch(
                    "src.db.session.routed_scoped_session", return_value=mock_session
                ),
                patch("src.utils.user_context.UserContext") as mock_uc,
            ):
                mock_uc.get_group_context.return_value = None
                result = await get_auth_context(user_token="tok")
            # Falls through to PAT (no group_id) then SPN (no creds) -> None
            assert result is None
        finally:
            self._restore(s)

    @pytest.mark.asyncio
    async def test_outer_exception(self):
        with patch.object(
            _databricks_auth,
            "_load_config",
            new_callable=AsyncMock,
            side_effect=Exception("total"),
        ):
            assert await get_auth_context() is None


class TestGetAuthContextSpnAndEnv(AuthContextCase):
    """get_auth_context: the service principal, and the local-dev environment PAT."""

    @pytest.mark.asyncio
    async def test_spn_expired_refresh(self):
        s = self._save()
        _databricks_auth._workspace_host = "https://h.com"
        _databricks_auth._client_id = "c"
        _databricks_auth._client_secret = "s"
        mock_session = AsyncMock()
        mock_session.__aenter__ = AsyncMock(return_value=mock_session)
        mock_session.__aexit__ = AsyncMock(return_value=False)
        try:
            with (
                patch.object(
                    _databricks_auth,
                    "_load_config",
                    new_callable=AsyncMock,
                    return_value=True,
                ),
                patch.object(
                    _databricks_auth, "_is_service_token_expired", return_value=True
                ),
                patch.object(
                    _databricks_auth,
                    "_refresh_service_token",
                    new_callable=AsyncMock,
                    return_value="spn",
                ),
                patch("src.services.settings.api_keys.ApiKeysService"),
                patch(
                    "src.db.session.routed_scoped_session", return_value=mock_session
                ),
                patch("src.utils.user_context.UserContext") as uc,
            ):
                uc.get_group_context.return_value = None
                result = await get_auth_context()
            assert result.auth_method == "service_principal" and result.token == "spn"
        finally:
            self._restore(s)

    @pytest.mark.asyncio
    async def test_spn_cached(self):
        s = self._save()
        _databricks_auth._workspace_host = "https://h.com"
        _databricks_auth._client_id = "c"
        _databricks_auth._client_secret = "s"
        _databricks_auth._service_token = "cached"
        mock_session = AsyncMock()
        mock_session.__aenter__ = AsyncMock(return_value=mock_session)
        mock_session.__aexit__ = AsyncMock(return_value=False)
        try:
            with (
                patch.object(
                    _databricks_auth,
                    "_load_config",
                    new_callable=AsyncMock,
                    return_value=True,
                ),
                patch.object(
                    _databricks_auth, "_is_service_token_expired", return_value=False
                ),
                patch("src.services.settings.api_keys.ApiKeysService"),
                patch(
                    "src.db.session.routed_scoped_session", return_value=mock_session
                ),
                patch("src.utils.user_context.UserContext") as uc,
            ):
                uc.get_group_context.return_value = None
                result = await get_auth_context()
            assert result.token == "cached"
        finally:
            self._restore(s)

    @pytest.mark.asyncio
    async def test_spn_refresh_fails(self):
        s = self._save()
        _databricks_auth._workspace_host = "https://h.com"
        _databricks_auth._client_id = "c"
        _databricks_auth._client_secret = "s"
        mock_session = AsyncMock()
        mock_session.__aenter__ = AsyncMock(return_value=mock_session)
        mock_session.__aexit__ = AsyncMock(return_value=False)
        try:
            with (
                patch.object(
                    _databricks_auth,
                    "_load_config",
                    new_callable=AsyncMock,
                    return_value=True,
                ),
                patch.object(
                    _databricks_auth, "_is_service_token_expired", return_value=True
                ),
                patch.object(
                    _databricks_auth,
                    "_refresh_service_token",
                    new_callable=AsyncMock,
                    return_value=None,
                ),
                patch("src.services.settings.api_keys.ApiKeysService"),
                patch(
                    "src.db.session.routed_scoped_session", return_value=mock_session
                ),
                patch("src.utils.user_context.UserContext") as uc,
            ):
                uc.get_group_context.return_value = None
                assert await get_auth_context() is None
        finally:
            self._restore(s)

    @pytest.mark.asyncio
    async def test_priority_2b_databricks_token_from_env(self):
        """Priority 2b: DATABRICKS_TOKEN env var used when DB PAT not found."""
        s = self._save()
        _databricks_auth._workspace_host = "https://example.com"
        _databricks_auth._client_id = None
        _databricks_auth._client_secret = None
        try:
            with (
                patch.object(
                    _databricks_auth,
                    "_load_config",
                    new_callable=AsyncMock,
                    return_value=True,
                ),
                patch("src.db.database_router.get_smart_db_session") as mock_sf,
                patch("src.utils.user_context.UserContext") as mock_uc,
                patch.dict(
                    os.environ, {"DATABRICKS_TOKEN": "env_pat_token"}, clear=False
                ),
            ):
                mock_session = AsyncMock()
                mock_sf.return_value.__aenter__ = AsyncMock(return_value=mock_session)
                mock_sf.return_value.__aexit__ = AsyncMock(return_value=False)
                mock_svc = AsyncMock()
                mock_svc.find_by_name = AsyncMock(return_value=None)
                with patch(
                    "src.services.settings.api_keys.ApiKeysService",
                    return_value=mock_svc,
                ):
                    mock_uc.get_group_context.return_value = MagicMock(group_id="g1")
                    result = await get_auth_context()
            assert result is not None
            assert result.token == "env_pat_token"
            assert result.auth_method == "pat"
        finally:
            self._restore(s)

    @pytest.mark.asyncio
    async def test_priority_2b_databricks_api_key_from_env(self):
        """Priority 2b: DATABRICKS_API_KEY used when DATABRICKS_TOKEN not set."""
        s = self._save()
        _databricks_auth._workspace_host = "https://example.com"
        _databricks_auth._client_id = None
        _databricks_auth._client_secret = None
        try:
            env = {"DATABRICKS_API_KEY": "api_key_tok"}
            # Ensure DATABRICKS_TOKEN is NOT set
            env_clean = {k: v for k, v in os.environ.items() if k != "DATABRICKS_TOKEN"}
            env_clean.update(env)
            with (
                patch.object(
                    _databricks_auth,
                    "_load_config",
                    new_callable=AsyncMock,
                    return_value=True,
                ),
                patch("src.db.database_router.get_smart_db_session") as mock_sf,
                patch("src.utils.user_context.UserContext") as mock_uc,
                patch.dict(os.environ, env_clean, clear=True),
            ):
                mock_session = AsyncMock()
                mock_sf.return_value.__aenter__ = AsyncMock(return_value=mock_session)
                mock_sf.return_value.__aexit__ = AsyncMock(return_value=False)
                mock_svc = AsyncMock()
                mock_svc.find_by_name = AsyncMock(return_value=None)
                with patch(
                    "src.services.settings.api_keys.ApiKeysService",
                    return_value=mock_svc,
                ):
                    mock_uc.get_group_context.return_value = MagicMock(group_id="g1")
                    result = await get_auth_context()
            assert result is not None
            assert result.token == "api_key_tok"
            assert result.auth_method == "pat"
        finally:
            self._restore(s)

    @pytest.mark.asyncio
    async def test_priority_2b_databricks_token_preferred_over_api_key(self):
        """Priority 2b: DATABRICKS_TOKEN takes precedence over DATABRICKS_API_KEY."""
        s = self._save()
        _databricks_auth._workspace_host = "https://example.com"
        _databricks_auth._client_id = None
        _databricks_auth._client_secret = None
        try:
            with (
                patch.object(
                    _databricks_auth,
                    "_load_config",
                    new_callable=AsyncMock,
                    return_value=True,
                ),
                patch("src.db.database_router.get_smart_db_session") as mock_sf,
                patch("src.utils.user_context.UserContext") as mock_uc,
                patch.dict(
                    os.environ,
                    {"DATABRICKS_TOKEN": "tok_val", "DATABRICKS_API_KEY": "key_val"},
                    clear=False,
                ),
            ):
                mock_session = AsyncMock()
                mock_sf.return_value.__aenter__ = AsyncMock(return_value=mock_session)
                mock_sf.return_value.__aexit__ = AsyncMock(return_value=False)
                mock_svc = AsyncMock()
                mock_svc.find_by_name = AsyncMock(return_value=None)
                with patch(
                    "src.services.settings.api_keys.ApiKeysService",
                    return_value=mock_svc,
                ):
                    mock_uc.get_group_context.return_value = MagicMock(group_id="g1")
                    result = await get_auth_context()
            assert result.token == "tok_val"
        finally:
            self._restore(s)

    @pytest.mark.asyncio
    async def test_priority_2b_no_env_vars_falls_to_spn(self):
        """Priority 2b: No env vars -> continues to Priority 3 SPN."""
        s = self._save()
        _databricks_auth._workspace_host = "https://example.com"
        _databricks_auth._client_id = "c"
        _databricks_auth._client_secret = "s"
        _databricks_auth._service_token = "spn_tok"
        _databricks_auth._service_token_fetched_at = None
        try:
            env_clean = {
                k: v
                for k, v in os.environ.items()
                if k not in ("DATABRICKS_TOKEN", "DATABRICKS_API_KEY")
            }
            with (
                patch.object(
                    _databricks_auth,
                    "_load_config",
                    new_callable=AsyncMock,
                    return_value=True,
                ),
                patch("src.db.database_router.get_smart_db_session") as mock_sf,
                patch("src.utils.user_context.UserContext") as mock_uc,
                patch.dict(os.environ, env_clean, clear=True),
                patch.object(
                    _databricks_auth, "_is_service_token_expired", return_value=False
                ),
            ):
                mock_session = AsyncMock()
                mock_sf.return_value.__aenter__ = AsyncMock(return_value=mock_session)
                mock_sf.return_value.__aexit__ = AsyncMock(return_value=False)
                mock_svc = AsyncMock()
                mock_svc.find_by_name = AsyncMock(return_value=None)
                with patch(
                    "src.services.settings.api_keys.ApiKeysService",
                    return_value=mock_svc,
                ):
                    mock_uc.get_group_context.return_value = MagicMock(group_id="g1")
                    result = await get_auth_context()
            assert result is not None
            assert result.auth_method == "service_principal"
            assert result.token == "spn_tok"
        finally:
            self._restore(s)

    @pytest.mark.asyncio
    async def test_priority_2b_empty_env_var_skipped(self):
        """Priority 2b: Empty env var string is treated as not set."""
        s = self._save()
        _databricks_auth._workspace_host = "https://example.com"
        _databricks_auth._client_id = None
        _databricks_auth._client_secret = None
        try:
            with (
                patch.object(
                    _databricks_auth,
                    "_load_config",
                    new_callable=AsyncMock,
                    return_value=True,
                ),
                patch("src.db.database_router.get_smart_db_session") as mock_sf,
                patch("src.utils.user_context.UserContext") as mock_uc,
                patch.dict(
                    os.environ,
                    {"DATABRICKS_TOKEN": "", "DATABRICKS_API_KEY": ""},
                    clear=False,
                ),
            ):
                mock_session = AsyncMock()
                mock_sf.return_value.__aenter__ = AsyncMock(return_value=mock_session)
                mock_sf.return_value.__aexit__ = AsyncMock(return_value=False)
                mock_svc = AsyncMock()
                mock_svc.find_by_name = AsyncMock(return_value=None)
                with patch(
                    "src.services.settings.api_keys.ApiKeysService",
                    return_value=mock_svc,
                ):
                    mock_uc.get_group_context.return_value = MagicMock(group_id="g1")
                    result = await get_auth_context()
            # Empty strings are falsy, so no PAT -> no SPN creds -> None
            assert result is None
        finally:
            self._restore(s)
