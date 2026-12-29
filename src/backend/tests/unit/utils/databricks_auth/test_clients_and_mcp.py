"""Workspace clients, the current user, connection validation and MCP auth."""

import json
import subprocess
from unittest.mock import AsyncMock, MagicMock, Mock, patch

import pytest
from databricks.sdk.errors import DatabricksError

from src.utils.auth_store import AuthStoreNotRegistered
from src.utils.databricks_auth import (
    _databricks_auth,
    extract_user_token_from_request,
    get_current_databricks_user,
    get_mcp_access_token,
    get_mcp_auth_headers,
    get_workspace_client,
    get_workspace_client_with_fallback,
    is_scope_error,
    validate_databricks_connection,
)


class TestValidateDatabricksConnection:
    @pytest.mark.asyncio
    async def test_config_load_fails(self):
        with patch.object(
            _databricks_auth, "_load_config", new_callable=AsyncMock, return_value=False
        ):
            ok, err = await validate_databricks_connection()
        assert ok is False and "Failed to load" in err

    @pytest.mark.asyncio
    async def test_token_valid(self):
        with (
            patch.object(
                _databricks_auth,
                "_load_config",
                new_callable=AsyncMock,
                return_value=True,
            ),
            patch.object(
                _databricks_auth,
                "_validate_token",
                new_callable=AsyncMock,
                return_value=True,
            ),
        ):
            ok, err = await validate_databricks_connection()
        assert ok is True and err is None

    @pytest.mark.asyncio
    async def test_token_invalid(self):
        with (
            patch.object(
                _databricks_auth,
                "_load_config",
                new_callable=AsyncMock,
                return_value=True,
            ),
            patch.object(
                _databricks_auth,
                "_validate_token",
                new_callable=AsyncMock,
                return_value=False,
            ),
        ):
            ok, err = await validate_databricks_connection()
        assert ok is False and "validation failed" in err

    @pytest.mark.asyncio
    async def test_exception(self):
        with patch.object(
            _databricks_auth,
            "_load_config",
            new_callable=AsyncMock,
            side_effect=Exception("conn err"),
        ):
            ok, err = await validate_databricks_connection()
        assert ok is False and "conn err" in err


class TestExtractUserToken:
    def test_forwarded_header(self):
        req = Mock()
        req.headers = {"X-Forwarded-Access-Token": "fwd"}
        assert extract_user_token_from_request(req) == "fwd"

    def test_bearer_header(self):
        req = Mock()
        req.headers = {"Authorization": "Bearer xyz"}
        assert extract_user_token_from_request(req) == "xyz"

    def test_no_headers_attr(self):
        assert extract_user_token_from_request(Mock(spec=[])) is None

    def test_exception(self):
        req = Mock()
        req.headers = Mock()
        req.headers.get = Mock(side_effect=Exception("hdr err"))
        assert extract_user_token_from_request(req) is None


class TestGetWorkspaceClient:
    @pytest.mark.asyncio
    async def test_auth_context_none(self):
        with patch(
            "src.utils.databricks_auth.get_auth_context",
            new_callable=AsyncMock,
            return_value=None,
        ):
            assert await get_workspace_client() is None

    @pytest.mark.asyncio
    async def test_success(self):
        ctx = MagicMock()
        ctx.get_workspace_client.return_value = MagicMock()
        with patch(
            "src.utils.databricks_auth.get_auth_context",
            new_callable=AsyncMock,
            return_value=ctx,
        ):
            assert (
                await get_workspace_client(user_token="t")
                is ctx.get_workspace_client.return_value
            )

    @pytest.mark.asyncio
    async def test_exception(self):
        with patch(
            "src.utils.databricks_auth.get_auth_context",
            new_callable=AsyncMock,
            side_effect=Exception("e"),
        ):
            assert await get_workspace_client() is None


class TestGetWorkspaceClientWithFallback:
    @pytest.mark.asyncio
    async def test_auth_none(self):
        with patch(
            "src.utils.databricks_auth.get_auth_context",
            new_callable=AsyncMock,
            return_value=None,
        ):
            c, t = await get_workspace_client_with_fallback(operation_name="op")
        assert c is None and t is None

    @pytest.mark.asyncio
    async def test_obo_returns_user_token(self):
        ctx = MagicMock()
        ctx.auth_method = "obo"
        ctx.get_workspace_client.return_value = MagicMock()
        with patch(
            "src.utils.databricks_auth.get_auth_context",
            new_callable=AsyncMock,
            return_value=ctx,
        ):
            c, t = await get_workspace_client_with_fallback(user_token="ut")
        assert c is not None and t == "ut"

    @pytest.mark.asyncio
    async def test_pat_returns_none_token(self):
        ctx = MagicMock()
        ctx.auth_method = "pat"
        ctx.get_workspace_client.return_value = MagicMock()
        with patch(
            "src.utils.databricks_auth.get_auth_context",
            new_callable=AsyncMock,
            return_value=ctx,
        ):
            c, t = await get_workspace_client_with_fallback(user_token="t")
        assert c is not None and t is None

    @pytest.mark.asyncio
    async def test_exception(self):
        with patch(
            "src.utils.databricks_auth.get_auth_context",
            new_callable=AsyncMock,
            side_effect=Exception("e"),
        ):
            c, t = await get_workspace_client_with_fallback()
        assert c is None and t is None


class TestGetCurrentDatabricksUser:
    @pytest.mark.asyncio
    async def test_no_client(self):
        with patch(
            "src.utils.databricks_auth.get_workspace_client",
            new_callable=AsyncMock,
            return_value=None,
        ):
            u, e = await get_current_databricks_user()
        assert u is None and "Failed to create" in e

    @pytest.mark.asyncio
    async def test_user_name(self):
        mu = MagicMock()
        mu.user_name = "u@example.com"
        mc = MagicMock()
        mc.current_user.me.return_value = mu
        with patch(
            "src.utils.databricks_auth.get_workspace_client",
            new_callable=AsyncMock,
            return_value=mc,
        ):
            u, e = await get_current_databricks_user(user_token="t")
        assert u == "u@example.com" and e is None

    @pytest.mark.asyncio
    async def test_application_id(self):
        mu = MagicMock()
        mu.user_name = None
        mu.applicationId = "app-id"
        mu.display_name = None
        mc = MagicMock()
        mc.current_user.me.return_value = mu
        with patch(
            "src.utils.databricks_auth.get_workspace_client",
            new_callable=AsyncMock,
            return_value=mc,
        ):
            u, e = await get_current_databricks_user()
        assert u == "app-id"

    @pytest.mark.asyncio
    async def test_display_name(self):
        mu = MagicMock()
        mu.user_name = None
        del mu.applicationId
        mu.display_name = "DN"
        mc = MagicMock()
        mc.current_user.me.return_value = mu
        with patch(
            "src.utils.databricks_auth.get_workspace_client",
            new_callable=AsyncMock,
            return_value=mc,
        ):
            u, e = await get_current_databricks_user()
        assert u == "DN"

    @pytest.mark.asyncio
    async def test_no_identity(self):
        mu = MagicMock()
        mu.user_name = None
        del mu.applicationId
        mu.display_name = None
        mc = MagicMock()
        mc.current_user.me.return_value = mu
        with patch(
            "src.utils.databricks_auth.get_workspace_client",
            new_callable=AsyncMock,
            return_value=mc,
        ):
            u, e = await get_current_databricks_user()
        assert u is None and "Could not determine" in e

    @pytest.mark.asyncio
    async def test_me_returns_none(self):
        mc = MagicMock()
        mc.current_user.me.return_value = None
        with patch(
            "src.utils.databricks_auth.get_workspace_client",
            new_callable=AsyncMock,
            return_value=mc,
        ):
            u, e = await get_current_databricks_user()
        assert u is None and "returned None" in e

    @pytest.mark.asyncio
    async def test_me_raises(self):
        mc = MagicMock()
        mc.current_user.me.side_effect = DatabricksError("api err")
        with patch(
            "src.utils.databricks_auth.get_workspace_client",
            new_callable=AsyncMock,
            return_value=mc,
        ):
            u, e = await get_current_databricks_user()
        assert u is None and "Failed to get current user" in e

    @pytest.mark.asyncio
    async def test_an_unregistered_auth_store_is_not_swallowed(self):
        """get_workspace_client handles every other failure; this one fails closed."""
        with (
            patch(
                "src.utils.databricks_auth.get_workspace_client",
                new_callable=AsyncMock,
                side_effect=AuthStoreNotRegistered("no store"),
            ),
            pytest.raises(AuthStoreNotRegistered),
        ):
            await get_current_databricks_user()


class TestIsScopeError:
    def test_required_scopes(self):
        assert is_scope_error(Exception("does not have required scopes")) is True

    def test_insufficient(self):
        assert is_scope_error(Exception("insufficient scopes")) is True

    def test_missing(self):
        assert is_scope_error(Exception("missing scopes")) is True

    def test_not_scope(self):
        assert is_scope_error(Exception("timeout")) is False

    def test_none(self):
        assert is_scope_error(None) is False


class TestGetMcpAccessToken:
    @pytest.mark.asyncio
    async def test_jwt_token(self):
        m = MagicMock()
        m.stdout = json.dumps({"access_token": "eyJabc123"})
        with patch("subprocess.run", return_value=m):
            tok, err = await get_mcp_access_token()
        assert tok == "eyJabc123" and err is None

    @pytest.mark.asyncio
    async def test_non_jwt_token(self):
        m = MagicMock()
        m.stdout = json.dumps({"access_token": "pat-token"})
        with patch("subprocess.run", return_value=m):
            tok, err = await get_mcp_access_token()
        assert tok == "pat-token" and err is None

    @pytest.mark.asyncio
    async def test_no_access_token(self):
        m = MagicMock()
        m.stdout = json.dumps({})
        with patch("subprocess.run", return_value=m):
            tok, err = await get_mcp_access_token()
        assert tok is None and "No access token" in err

    @pytest.mark.asyncio
    async def test_called_process_error(self):
        with patch(
            "subprocess.run",
            side_effect=subprocess.CalledProcessError(1, "cmd", stderr="cli err"),
        ):
            tok, err = await get_mcp_access_token()
        assert tok is None and "CLI command failed" in err

    @pytest.mark.asyncio
    async def test_json_decode_error(self):
        m = MagicMock()
        m.stdout = "not json"
        with patch("subprocess.run", return_value=m):
            tok, err = await get_mcp_access_token()
        assert tok is None and "Failed to parse" in err

    @pytest.mark.asyncio
    async def test_general_exception(self):
        with patch("subprocess.run", side_effect=FileNotFoundError("no file")):
            tok, err = await get_mcp_access_token()
        assert tok is None and "no file" in err


class TestGetMcpAuthHeaders:
    @pytest.mark.asyncio
    async def test_obo_success_with_sse(self):
        ma = MagicMock()
        ma.set_user_access_token = Mock()
        ma.get_auth_headers = AsyncMock(
            return_value=({"Authorization": "Bearer tok"}, None)
        )
        with patch("src.utils.databricks_auth.DatabricksAuth", return_value=ma):
            h, e = await get_mcp_auth_headers(
                "https://mcp.example.com", user_token="tok", include_sse_headers=True
            )
        assert e is None and h["Accept"] == "text/event-stream"

    @pytest.mark.asyncio
    async def test_obo_fails_falls_to_api_key(self):
        ma = MagicMock()
        ma.set_user_access_token = Mock()
        ma.get_auth_headers = AsyncMock(return_value=(None, "obo failed"))
        with patch("src.utils.databricks_auth.DatabricksAuth", return_value=ma):
            h, e = await get_mcp_auth_headers(
                "https://mcp.example.com", user_token="tok", api_key="k"
            )
        assert e is None and h["Authorization"] == "Bearer k"

    @pytest.mark.asyncio
    async def test_obo_exception_falls_to_api_key(self):
        ma = MagicMock()
        ma.set_user_access_token = Mock()
        ma.get_auth_headers = AsyncMock(side_effect=Exception("boom"))
        with patch("src.utils.databricks_auth.DatabricksAuth", return_value=ma):
            h, e = await get_mcp_auth_headers(
                "https://mcp.example.com", user_token="tok", api_key="k"
            )
        assert e is None and h["Authorization"] == "Bearer k"

    @pytest.mark.asyncio
    async def test_api_key_with_sse(self):
        h, e = await get_mcp_auth_headers(
            "https://mcp.example.com", api_key="k", include_sse_headers=True
        )
        assert e is None and h["Accept"] == "text/event-stream"

    @pytest.mark.asyncio
    async def test_api_key_without_sse(self):
        h, e = await get_mcp_auth_headers("https://mcp.example.com", api_key="k")
        assert e is None and "Accept" not in h

    @pytest.mark.asyncio
    async def test_cli_fallback_with_sse(self):
        with patch(
            "src.utils.databricks_auth.get_mcp_access_token",
            new_callable=AsyncMock,
            return_value=("ct", None),
        ):
            h, e = await get_mcp_auth_headers(
                "https://mcp.example.com", include_sse_headers=True
            )
        assert e is None and h["Authorization"] == "Bearer ct"

    @pytest.mark.asyncio
    async def test_cli_fallback_without_sse(self):
        with patch(
            "src.utils.databricks_auth.get_mcp_access_token",
            new_callable=AsyncMock,
            return_value=("ct", None),
        ):
            h, e = await get_mcp_auth_headers("https://mcp.example.com")
        assert e is None and "Accept" not in h

    @pytest.mark.asyncio
    async def test_cli_fallback_error(self):
        with patch(
            "src.utils.databricks_auth.get_mcp_access_token",
            new_callable=AsyncMock,
            return_value=(None, "cli err"),
        ):
            h, e = await get_mcp_auth_headers("https://mcp.example.com")
        assert h is None and e == "cli err"

    @pytest.mark.asyncio
    async def test_outer_exception(self):
        """Lines 1383-1385."""
        with (
            patch(
                "src.utils.databricks_auth.DatabricksAuth",
                side_effect=Exception("total"),
            ),
            patch(
                "src.utils.databricks_auth.get_mcp_access_token",
                new_callable=AsyncMock,
                side_effect=Exception("also"),
            ),
        ):
            h, e = await get_mcp_auth_headers(
                "https://mcp.example.com", user_token="tok"
            )
        assert h is None
