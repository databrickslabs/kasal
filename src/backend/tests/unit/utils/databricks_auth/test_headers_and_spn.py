"""Auth headers, the service-principal token and the httpx auth flow."""

import time
from unittest.mock import AsyncMock, MagicMock, patch

import httpx
import pytest

from src.utils.databricks_auth import DatabricksAuth

from .support import make_auth


class TestGetAuthHeaders:
    @pytest.mark.asyncio
    async def test_load_config_fails(self):
        auth = make_auth(config_loaded=False)
        with patch.object(
            auth, "_load_config", new_callable=AsyncMock, return_value=False
        ):
            headers, err = await auth.get_auth_headers()
        assert headers is None and "Failed to load" in err

    @pytest.mark.asyncio
    async def test_exception(self):
        auth = make_auth(config_loaded=False)
        with patch.object(
            auth, "_load_config", new_callable=AsyncMock, side_effect=Exception("boom")
        ):
            headers, err = await auth.get_auth_headers()
        assert headers is None and "boom" in err

    @pytest.mark.asyncio
    async def test_user_token_is_used_for_the_call(self):
        """The user_token param is sent as OBO for this call (never stored)."""
        auth = make_auth(
            config_loaded=True,
            user_access_token=None,
            api_token=None,
            client_id=None,
            client_secret=None,
        )
        with patch.object(
            auth, "_load_config", new_callable=AsyncMock, return_value=True
        ):
            headers, err = await auth.get_auth_headers(user_token="ut")
        # The OBO path returns bearer headers carrying the caller's token
        assert headers is not None
        assert headers["Authorization"] == "Bearer ut"

    @pytest.mark.asyncio
    async def test_pat_valid(self):
        auth = make_auth(
            config_loaded=True,
            api_token="pat_tok",
            workspace_host="https://h.com",
            user_access_token=None,
            client_id=None,
            client_secret=None,
        )
        with (
            patch.object(
                auth, "_load_config", new_callable=AsyncMock, return_value=True
            ),
            patch.object(
                auth, "_validate_token", new_callable=AsyncMock, return_value=True
            ),
        ):
            headers, err = await auth.get_auth_headers()
        assert err is None and headers["Authorization"] == "Bearer pat_tok"

    @pytest.mark.asyncio
    async def test_pat_invalid(self):
        auth = make_auth(
            config_loaded=True,
            api_token="bad",
            workspace_host="https://h.com",
            user_access_token=None,
            client_id=None,
            client_secret=None,
        )
        with (
            patch.object(
                auth, "_load_config", new_callable=AsyncMock, return_value=True
            ),
            patch.object(
                auth, "_validate_token", new_callable=AsyncMock, return_value=False
            ),
        ):
            headers, err = await auth.get_auth_headers()
        assert headers is None

    @pytest.mark.asyncio
    async def test_spn_expired_refresh_success(self):
        auth = make_auth(
            config_loaded=True,
            api_token=None,
            user_access_token=None,
            client_id="c",
            client_secret="s",
            service_token=None,
            service_token_fetched_at=None,
        )
        with (
            patch.object(
                auth, "_load_config", new_callable=AsyncMock, return_value=True
            ),
            patch.object(auth, "_is_service_token_expired", return_value=True),
            patch.object(
                auth,
                "_refresh_service_token",
                new_callable=AsyncMock,
                return_value="new",
            ),
        ):
            headers, err = await auth.get_auth_headers()
        assert err is None and headers["Authorization"] == "Bearer new"

    @pytest.mark.asyncio
    async def test_spn_expired_refresh_fails(self):
        auth = make_auth(
            config_loaded=True,
            api_token=None,
            user_access_token=None,
            client_id="c",
            client_secret="s",
        )
        with (
            patch.object(
                auth, "_load_config", new_callable=AsyncMock, return_value=True
            ),
            patch.object(auth, "_is_service_token_expired", return_value=True),
            patch.object(
                auth,
                "_refresh_service_token",
                new_callable=AsyncMock,
                return_value=None,
            ),
        ):
            headers, err = await auth.get_auth_headers()
        assert headers is None

    @pytest.mark.asyncio
    async def test_spn_cached(self):
        auth = make_auth(
            config_loaded=True,
            api_token=None,
            user_access_token=None,
            client_id="c",
            client_secret="s",
            service_token="cached",
            service_token_fetched_at=time.time(),
            service_token_expires_in=3600,
            token_refresh_buffer=300,
        )
        with (
            patch.object(
                auth, "_load_config", new_callable=AsyncMock, return_value=True
            ),
            patch.object(auth, "_is_service_token_expired", return_value=False),
        ):
            headers, err = await auth.get_auth_headers()
        assert err is None and headers["Authorization"] == "Bearer cached"

    @pytest.mark.asyncio
    async def test_unified_exception(self):
        auth = make_auth(
            config_loaded=True,
            user_access_token="tok",
            api_token=None,
            client_id=None,
            client_secret=None,
        )
        with (
            patch.object(
                auth, "_load_config", new_callable=AsyncMock, return_value=True
            ),
            patch.object(
                auth, "_create_bearer_headers", side_effect=Exception("unexp")
            ),
        ):
            headers, err = await auth.get_auth_headers()
        assert headers is None and "unexp" in err


class TestGetServicePrincipalToken:
    @pytest.mark.asyncio
    async def test_no_credentials(self):
        assert (
            await make_auth(
                client_id=None, client_secret=None
            )._get_service_principal_token()
            is None
        )

    @pytest.mark.asyncio
    async def test_sdk_returns_bearer_token(self):
        """SDK returns headers dict with valid Bearer token."""
        auth = make_auth(
            client_id="c", client_secret="s", workspace_host="https://example.com"
        )

        mock_client = MagicMock()
        mock_client.config.authenticate.return_value = {
            "Authorization": "Bearer sdk_token_value"
        }

        with patch(
            "src.utils.service_principal_oauth.WorkspaceClient",
            return_value=mock_client,
        ):
            result = await auth._get_service_principal_token()

        assert result == "sdk_token_value"
        assert auth._service_token == "sdk_token_value"
        assert auth._service_token_fetched_at is not None

    @pytest.mark.asyncio
    async def test_sdk_unexpected_header_format(self):
        """SDK returns non-Bearer header -> falls through to manual flow."""
        auth = make_auth(
            client_id="c", client_secret="s", workspace_host="https://example.com"
        )

        mock_client = MagicMock()
        mock_client.config.authenticate.return_value = {"Authorization": "Basic xyz123"}

        with (
            patch(
                "src.utils.service_principal_oauth.WorkspaceClient",
                return_value=mock_client,
            ),
            patch.object(
                auth,
                "_manual_oauth_flow",
                new_callable=AsyncMock,
                return_value="manual_tok",
            ),
        ):
            result = await auth._get_service_principal_token()

        assert result == "manual_tok"

    @pytest.mark.asyncio
    async def test_sdk_empty_authorization_header(self):
        """SDK returns empty Authorization header -> falls through to manual flow."""
        auth = make_auth(
            client_id="c", client_secret="s", workspace_host="https://example.com"
        )

        mock_client = MagicMock()
        mock_client.config.authenticate.return_value = {"Authorization": ""}

        with (
            patch(
                "src.utils.service_principal_oauth.WorkspaceClient",
                return_value=mock_client,
            ),
            patch.object(
                auth,
                "_manual_oauth_flow",
                new_callable=AsyncMock,
                return_value="fallback",
            ),
        ):
            result = await auth._get_service_principal_token()

        assert result == "fallback"

    @pytest.mark.asyncio
    async def test_sdk_returns_non_dict(self):
        """SDK returns non-dict (callable) -> falls through to manual flow."""
        auth = make_auth(
            client_id="c", client_secret="s", workspace_host="https://example.com"
        )

        mock_client = MagicMock()
        mock_client.config.authenticate.return_value = lambda: {
            "Authorization": "Bearer x"
        }

        with (
            patch(
                "src.utils.service_principal_oauth.WorkspaceClient",
                return_value=mock_client,
            ),
            patch.object(
                auth,
                "_manual_oauth_flow",
                new_callable=AsyncMock,
                return_value="manual_result",
            ),
        ):
            result = await auth._get_service_principal_token()

        assert result == "manual_result"

    @pytest.mark.asyncio
    async def test_sdk_fails_manual_fallback(self):
        auth = make_auth(
            client_id="c", client_secret="s", workspace_host="https://h.com"
        )
        with (
            patch(
                "src.utils.service_principal_oauth.WorkspaceClient",
                side_effect=ValueError("sdk fail"),
            ),
            patch.object(
                auth,
                "_manual_oauth_flow",
                new_callable=AsyncMock,
                return_value="manual",
            ),
        ):
            assert await auth._get_service_principal_token() == "manual"

    @pytest.mark.asyncio
    async def test_both_flows_failing_mints_nothing(self):
        """The SDK cannot configure and the manual flow gets no token: None, no raise."""
        auth = make_auth(
            client_id="c", client_secret="s", workspace_host="https://h.com"
        )
        with (
            patch(
                "src.utils.service_principal_oauth.WorkspaceClient",
                side_effect=ValueError("sdk"),
            ),
            patch.object(
                auth,
                "_manual_oauth_flow",
                new_callable=AsyncMock,
                return_value=None,
            ),
        ):
            assert await auth._get_service_principal_token() is None


class TestDatabricksAuthHttpxMethods:
    def _mk(self, **kw):
        auth = DatabricksAuth()
        for k, v in kw.items():
            setattr(auth, f"_{k}", v)
        return auth

    @pytest.mark.asyncio
    async def test_manual_oauth_success(self):
        auth = self._mk(
            workspace_host="https://h.com", client_id="c", client_secret="s"
        )
        mr = MagicMock()
        mr.status_code = 200
        mr.json.return_value = {"access_token": "tok", "expires_in": 7200}
        mc = AsyncMock()
        mc.post.return_value = mr
        with patch("src.utils.service_principal_oauth.httpx.AsyncClient") as M:
            M.return_value.__aenter__ = AsyncMock(return_value=mc)
            M.return_value.__aexit__ = AsyncMock(return_value=False)
            assert await auth._manual_oauth_flow() == "tok"

    @pytest.mark.asyncio
    async def test_manual_oauth_no_host(self):
        assert (
            await self._mk(
                workspace_host=None, client_id="c", client_secret="s"
            )._manual_oauth_flow()
            is None
        )

    @pytest.mark.asyncio
    async def test_manual_oauth_no_token_in_resp(self):
        auth = self._mk(
            workspace_host="https://h.com", client_id="c", client_secret="s"
        )
        mr = MagicMock()
        mr.status_code = 200
        mr.json.return_value = {}
        mc = AsyncMock()
        mc.post.return_value = mr
        with patch("src.utils.service_principal_oauth.httpx.AsyncClient") as M:
            M.return_value.__aenter__ = AsyncMock(return_value=mc)
            M.return_value.__aexit__ = AsyncMock(return_value=False)
            assert await auth._manual_oauth_flow() is None

    @pytest.mark.asyncio
    async def test_manual_oauth_non_200(self):
        auth = self._mk(
            workspace_host="https://h.com", client_id="c", client_secret="s"
        )
        mr = MagicMock()
        mr.status_code = 400
        mr.text = "Bad"
        mc = AsyncMock()
        mc.post.return_value = mr
        with patch("src.utils.service_principal_oauth.httpx.AsyncClient") as M:
            M.return_value.__aenter__ = AsyncMock(return_value=mc)
            M.return_value.__aexit__ = AsyncMock(return_value=False)
            assert await auth._manual_oauth_flow() is None

    @pytest.mark.asyncio
    async def test_manual_oauth_exception(self):
        auth = self._mk(
            workspace_host="https://h.com", client_id="c", client_secret="s"
        )
        mc = AsyncMock()
        mc.post.side_effect = httpx.ConnectError("err")
        with patch("src.utils.service_principal_oauth.httpx.AsyncClient") as M:
            M.return_value.__aenter__ = AsyncMock(return_value=mc)
            M.return_value.__aexit__ = AsyncMock(return_value=False)
            assert await auth._manual_oauth_flow() is None

    @pytest.mark.asyncio
    async def test_validate_success(self):
        auth = self._mk(api_token="t", workspace_host="https://h.com")
        mr = MagicMock()
        mr.status_code = 200
        mr.json.return_value = {"userName": "u@example.com"}
        mc = AsyncMock()
        mc.get.return_value = mr
        with patch("src.utils.bearer_auth_headers.httpx.AsyncClient") as M:
            M.return_value.__aenter__ = AsyncMock(return_value=mc)
            M.return_value.__aexit__ = AsyncMock(return_value=False)
            assert await auth._validate_token() is True

    @pytest.mark.asyncio
    async def test_validate_no_token(self):
        assert (
            await self._mk(
                api_token=None, workspace_host="https://h.com"
            )._validate_token()
            is False
        )

    @pytest.mark.asyncio
    async def test_validate_no_host(self):
        assert (
            await self._mk(api_token="t", workspace_host=None)._validate_token()
            is False
        )

    @pytest.mark.asyncio
    async def test_validate_non_200(self):
        auth = self._mk(api_token="t", workspace_host="https://h.com")
        mr = MagicMock()
        mr.status_code = 401
        mc = AsyncMock()
        mc.get.return_value = mr
        with patch("src.utils.bearer_auth_headers.httpx.AsyncClient") as M:
            M.return_value.__aenter__ = AsyncMock(return_value=mc)
            M.return_value.__aexit__ = AsyncMock(return_value=False)
            assert await auth._validate_token() is False

    @pytest.mark.asyncio
    async def test_validate_exception(self):
        auth = self._mk(api_token="t", workspace_host="https://h.com")
        mc = AsyncMock()
        mc.get.side_effect = httpx.ConnectError("err")
        with patch("src.utils.bearer_auth_headers.httpx.AsyncClient") as M:
            M.return_value.__aenter__ = AsyncMock(return_value=mc)
            M.return_value.__aexit__ = AsyncMock(return_value=False)
            assert await auth._validate_token() is False
