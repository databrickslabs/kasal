"""DatabricksAuth: loading its configuration, the environment it leaves alone, and its service token."""

import os
import time
from unittest.mock import AsyncMock, MagicMock, patch

import httpx
import pytest

from src.utils.databricks_auth import AuthContext, DatabricksAuth

from .support import make_auth


class TestAuthContext:
    def test_init_basic(self):
        ctx = AuthContext(
            token="t", workspace_url="https://host.com", auth_method="pat"
        )
        assert ctx.token == "t"
        assert ctx.workspace_url == "https://host.com"
        assert ctx.auth_method == "pat"
        assert ctx.user_identity is None

    def test_init_with_user_identity(self):
        ctx = AuthContext(
            token="t",
            workspace_url="https://h.com",
            auth_method="obo",
            user_identity="u@example.com",
        )
        assert ctx.user_identity == "u@example.com"

    def test_url_normalization_no_https(self):
        ctx = AuthContext(token="t", workspace_url="host.com/", auth_method="pat")
        assert ctx.workspace_url == "https://host.com"

    def test_url_strips_trailing_slash(self):
        ctx = AuthContext(
            token="t", workspace_url="https://host.com/", auth_method="pat"
        )
        assert ctx.workspace_url == "https://host.com"

    def test_get_headers(self):
        ctx = AuthContext(token="tok", workspace_url="https://h.com", auth_method="pat")
        h = ctx.get_headers()
        assert h["Authorization"] == "Bearer tok"
        assert h["Content-Type"] == "application/json"

    def test_get_mcp_headers_no_sse(self):
        ctx = AuthContext(token="tok", workspace_url="https://h.com", auth_method="pat")
        h = ctx.get_mcp_headers()
        assert "Accept" not in h

    def test_get_mcp_headers_with_sse(self):
        ctx = AuthContext(token="tok", workspace_url="https://h.com", auth_method="pat")
        h = ctx.get_mcp_headers(include_sse=True)
        assert h["Accept"] == "text/event-stream"
        assert h["Cache-Control"] == "no-cache"
        assert h["Connection"] == "keep-alive"

    def test_get_litellm_params(self):
        ctx = AuthContext(token="tok", workspace_url="https://h.com", auth_method="pat")
        p = ctx.get_litellm_params()
        assert p["api_key"] == "tok"
        assert p["api_base"] == "https://h.com/serving-endpoints"

    @patch("src.utils.auth_context.WorkspaceClient")
    def test_get_workspace_client_creates_client(self, mock_wc):
        mock_wc.return_value = MagicMock()
        ctx = AuthContext(token="tok", workspace_url="https://h.com", auth_method="pat")
        client = ctx.get_workspace_client()
        mock_wc.assert_called_once_with(
            host="https://h.com", token="tok", auth_type="pat"
        )
        assert client is mock_wc.return_value

    def test_repr_with_identity(self):
        ctx = AuthContext(
            token="t",
            workspace_url="https://h.com",
            auth_method="obo",
            user_identity="u@example.com",
        )
        r = repr(ctx)
        assert "obo" in r and "u@example.com" in r

    def test_repr_service(self):
        ctx = AuthContext(
            token="t", workspace_url="https://h.com", auth_method="service_principal"
        )
        assert "service" in repr(ctx)


# ── explicit auth_type instead of stripping the env (issue #8) ───────
class TestNoEnvironmentStripping:
    @patch("src.utils.auth_context.WorkspaceClient")
    def test_get_workspace_client_pins_pat_and_leaves_env_alone(
        self, mock_wc, monkeypatch
    ):
        monkeypatch.setenv("DATABRICKS_CLIENT_ID", "cid")
        monkeypatch.setenv("DATABRICKS_CLIENT_SECRET", "sec")
        seen = {}

        def build(**kw):
            seen.update(kw, client_id_env=os.environ.get("DATABRICKS_CLIENT_ID"))
            return MagicMock()

        mock_wc.side_effect = build
        AuthContext(
            token="t", workspace_url="https://h.com", auth_method="pat"
        ).get_workspace_client()
        assert seen["auth_type"] == "pat" and seen["token"] == "t"
        # The SPN variables stay visible to every other thread while the
        # client is built — nothing is popped from the process env.
        assert seen["client_id_env"] == "cid"

    @pytest.mark.asyncio
    @patch("src.utils.service_principal_oauth.WorkspaceClient")
    async def test_sp_token_exchange_pins_oauth_and_keeps_the_pat_in_env(
        self, mock_wc, monkeypatch
    ):
        monkeypatch.setenv("DATABRICKS_TOKEN", "user-pat")
        seen = {}

        def build(**kw):
            seen.update(kw, token_env=os.environ.get("DATABRICKS_TOKEN"))
            client = MagicMock()
            client.config.authenticate.return_value = {
                "Authorization": "Bearer sp-bearer"
            }
            return client

        mock_wc.side_effect = build
        auth = DatabricksAuth()
        auth._workspace_host = "https://h.com"
        auth._client_id = "cid"
        auth._client_secret = "sec"
        token = await auth._get_service_principal_token()
        assert token == "sp-bearer"
        assert seen["auth_type"] == "oauth-m2m" and seen["client_id"] == "cid"
        assert seen["token_env"] == "user-pat"  # not stripped during the exchange


class TestLoadConfig:
    @pytest.mark.asyncio
    async def test_already_loaded(self):
        auth = DatabricksAuth()
        auth._config_loaded = True
        assert await auth._load_config() is True

    @pytest.mark.asyncio
    async def test_db_config_sets_host_with_https_prefix(self):
        auth = DatabricksAuth()
        mock_config = MagicMock()
        mock_config.workspace_url = "myhost.databricks.com"
        mock_service = AsyncMock()
        mock_service.get_databricks_config = AsyncMock(return_value=mock_config)
        mock_session = AsyncMock()
        mock_session.__aenter__ = AsyncMock(return_value=mock_session)
        mock_session.__aexit__ = AsyncMock(return_value=False)
        with (
            patch.object(auth, "_check_oauth_environment"),
            patch(
                "src.services.databricks.workspace.service.DatabricksService",
                return_value=mock_service,
            ),
            patch("src.db.session.routed_scoped_session", return_value=mock_session),
        ):
            result = await auth._load_config()
        assert result is True
        assert auth._workspace_host == "https://myhost.databricks.com"

    @pytest.mark.asyncio
    async def test_db_config_get_raises(self):
        auth = DatabricksAuth()
        mock_service = AsyncMock()
        mock_service.get_databricks_config = AsyncMock(side_effect=Exception("db err"))
        mock_session = AsyncMock()
        mock_session.__aenter__ = AsyncMock(return_value=mock_session)
        mock_session.__aexit__ = AsyncMock(return_value=False)
        with (
            patch.object(auth, "_check_oauth_environment"),
            patch(
                "src.services.databricks.workspace.service.DatabricksService",
                return_value=mock_service,
            ),
            patch("src.db.session.routed_scoped_session", return_value=mock_session),
        ):
            result = await auth._load_config()
        assert result is True

    @pytest.mark.asyncio
    async def test_db_import_raises(self):
        auth = DatabricksAuth()
        with patch.object(auth, "_check_oauth_environment"):
            original_import = (
                __builtins__.__import__
                if hasattr(__builtins__, "__import__")
                else __import__
            )

            def fail_import(name, *args, **kwargs):
                if name == "src.services.databricks.workspace.service":
                    raise ImportError("no module")
                return original_import(name, *args, **kwargs)

            with patch("builtins.__import__", side_effect=fail_import):
                result = await auth._load_config()
        assert result is True

    @pytest.mark.asyncio
    async def test_sdk_autodetect_sets_host(self):
        auth = DatabricksAuth()
        mock_sdk_config = MagicMock()
        mock_sdk_config.host = "https://sdk-detected.databricks.com"
        with (
            patch.object(auth, "_check_oauth_environment"),
            patch("src.utils.databricks_auth.Config", return_value=mock_sdk_config),
        ):

            def fail_import(name, *args, **kwargs):
                if "databricks_service" in name or "session" in name:
                    raise ImportError("no module")
                return __import__(name, *args, **kwargs)

            with patch("builtins.__import__", side_effect=fail_import):
                result = await auth._load_config()
        assert result is True
        assert auth._workspace_host == "https://sdk-detected.databricks.com"

    @pytest.mark.asyncio
    async def test_sdk_autodetect_fails(self):
        auth = DatabricksAuth()
        with (
            patch.object(auth, "_check_oauth_environment"),
            patch(
                "src.utils.databricks_auth.Config", side_effect=Exception("sdk fail")
            ),
        ):

            def fail_import(name, *args, **kwargs):
                if "databricks_service" in name or "session" in name:
                    raise ImportError("no module")
                return __import__(name, *args, **kwargs)

            with patch("builtins.__import__", side_effect=fail_import):
                result = await auth._load_config()
        assert result is True

    @pytest.mark.asyncio
    async def test_load_config_outer_exception(self):
        auth = DatabricksAuth()
        with patch.object(
            auth, "_check_oauth_environment", side_effect=Exception("boom")
        ):
            result = await auth._load_config()
        assert result is False


class TestCheckOauthEnvironment:
    def test_sets_client_credentials(self):
        auth = DatabricksAuth()
        with patch.dict(
            os.environ,
            {"DATABRICKS_CLIENT_ID": "cid", "DATABRICKS_CLIENT_SECRET": "csec"},
            clear=False,
        ):
            auth._check_oauth_environment()
        assert auth._client_id == "cid"
        assert auth._client_secret == "csec"

    def test_sets_host_from_env_without_https(self):
        auth = DatabricksAuth()
        with patch.dict(os.environ, {"DATABRICKS_HOST": "myhost.com/"}, clear=False):
            auth._check_oauth_environment()
        assert auth._workspace_host == "https://myhost.com"

    def test_sets_host_from_env_with_https(self):
        auth = DatabricksAuth()
        with patch.dict(
            os.environ, {"DATABRICKS_HOST": "https://myhost.com/"}, clear=False
        ):
            auth._check_oauth_environment()
        assert auth._workspace_host == "https://myhost.com"

    def test_exception_in_check(self):
        auth = DatabricksAuth()
        with patch("os.environ.get", side_effect=Exception("env error")):
            auth._check_oauth_environment()


class TestIsServiceTokenExpired:
    def test_no_token(self):
        assert (
            make_auth(
                service_token=None, service_token_fetched_at=None
            )._is_service_token_expired()
            is True
        )

    def test_no_fetched_at(self):
        assert (
            make_auth(
                service_token="t", service_token_fetched_at=None
            )._is_service_token_expired()
            is True
        )

    def test_not_expired(self):
        auth = make_auth(
            service_token="t",
            service_token_fetched_at=time.time(),
            service_token_expires_in=3600,
            token_refresh_buffer=300,
        )
        assert auth._is_service_token_expired() is False

    def test_expired(self):
        auth = make_auth(
            service_token="t",
            service_token_fetched_at=time.time() - 4000,
            service_token_expires_in=3600,
            token_refresh_buffer=300,
        )
        assert auth._is_service_token_expired() is True


class TestRefreshServiceToken:
    @pytest.mark.asyncio
    async def test_success(self):
        auth = make_auth(
            client_id="c", client_secret="s", workspace_host="https://h.com"
        )
        with patch.object(
            auth,
            "_get_service_principal_token",
            new_callable=AsyncMock,
            return_value="new_tok",
        ):
            result = await auth._refresh_service_token()
        assert result == "new_tok"
        assert auth._service_token == "new_tok"

    @pytest.mark.asyncio
    async def test_returns_none(self):
        auth = make_auth(client_id="c", client_secret="s")
        with patch.object(
            auth,
            "_get_service_principal_token",
            new_callable=AsyncMock,
            return_value=None,
        ):
            assert await auth._refresh_service_token() is None

    @pytest.mark.asyncio
    async def test_a_failed_mint_refreshes_nothing(self):
        """The SDK cannot configure and the OIDC endpoint is down: no token, no raise."""
        auth = make_auth(
            client_id="c", client_secret="s", workspace_host="https://example.com"
        )
        client = AsyncMock()
        client.post.side_effect = httpx.ConnectError("endpoint down")
        with (
            patch(
                "src.utils.service_principal_oauth.WorkspaceClient",
                side_effect=ValueError("cannot configure default credentials"),
            ),
            patch("src.utils.service_principal_oauth.httpx.AsyncClient") as http,
        ):
            http.return_value.__aenter__ = AsyncMock(return_value=client)
            http.return_value.__aexit__ = AsyncMock(return_value=False)
            assert await auth._refresh_service_token() is None
        assert auth._service_token is None


class TestSimpleAccessors:
    def test_get_workspace_host(self):
        assert (
            make_auth(workspace_host="https://h.com").get_workspace_host()
            == "https://h.com"
        )

    def test_get_workspace_host_none(self):
        assert make_auth(workspace_host=None).get_workspace_host() is None

    @pytest.mark.asyncio
    async def test_get_workspace_url_loads_config(self):
        auth = make_auth(config_loaded=False, workspace_host="https://h.com")
        with patch.object(
            auth, "_load_config", new_callable=AsyncMock, return_value=True
        ):
            assert await auth.get_workspace_url() == "https://h.com"

    @pytest.mark.asyncio
    async def test_get_workspace_url_already_loaded(self):
        assert (
            await make_auth(
                config_loaded=True, workspace_host="https://h.com"
            ).get_workspace_url()
            == "https://h.com"
        )
