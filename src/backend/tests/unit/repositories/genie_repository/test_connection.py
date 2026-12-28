"""GenieRepository: host and auth resolution, URLs, and cleanup."""

from unittest.mock import AsyncMock, MagicMock, Mock, patch

import pytest

from src.repositories.genie_repository import GenieRepository
from src.schemas.genie import GenieAuthConfig

from .support import AUTH_PATCH, make_auth_mock


class TestGetHost:
    """Tests for _get_host() covering all fallback paths."""

    @pytest.fixture
    def repo_with_host_config(self):
        """Repository with host in config."""
        config = GenieAuthConfig(host="configured-host.databricks.com")
        return GenieRepository(config)

    @pytest.fixture
    def repo_no_host_config(self):
        """Repository with config but no host."""
        config = GenieAuthConfig(host=None)
        return GenieRepository(config)

    @pytest.mark.asyncio
    async def test_get_host_returns_cached(self, repo_with_host_config):
        """Test _get_host returns cached host (covers line 94)."""
        repo_with_host_config._host = "cached-host.databricks.com"
        result = await repo_with_host_config._get_host()
        assert result == "cached-host.databricks.com"

    @pytest.mark.asyncio
    async def test_get_host_from_config(self, repo_with_host_config):
        """Test _get_host uses config host when available."""
        result = await repo_with_host_config._get_host()
        assert result == "configured-host.databricks.com"
        assert repo_with_host_config._host == "configured-host.databricks.com"

    @patch(AUTH_PATCH)
    @pytest.mark.asyncio
    async def test_get_host_from_auth_context(self, mock_get_auth, repo_no_host_config):
        """Test _get_host falls back to auth context (covers lines 103-105)."""
        mock_auth = Mock()
        mock_auth.workspace_url = "https://auth-host.databricks.com/"
        mock_get_auth.return_value = mock_auth

        result = await repo_no_host_config._get_host()
        assert result == "auth-host.databricks.com"

    @patch(AUTH_PATCH)
    @pytest.mark.asyncio
    async def test_get_host_with_no_auth_config_does_not_raise(self, mock_get_auth):
        """Regression: GenieRepository() with auth_config=None must not raise
        "'NoneType' object has no attribute 'host'" in _get_host — the config
        branch was previously unguarded and crashed Genie space listing."""
        mock_auth = Mock()
        mock_auth.workspace_url = "https://auth-host.databricks.com/"
        mock_get_auth.return_value = mock_auth

        repo = GenieRepository()  # auth_config is None
        result = await repo._get_host()
        assert result == "auth-host.databricks.com"

    @patch(AUTH_PATCH)
    @pytest.mark.asyncio
    async def test_get_host_auth_context_none_falls_to_sdk(
        self, mock_get_auth, repo_no_host_config
    ):
        """Test _get_host falls to SDK Config when auth context has no workspace_url (covers lines 108-116)."""
        mock_auth = Mock()
        mock_auth.workspace_url = None
        mock_get_auth.return_value = mock_auth

        mock_sdk_config = Mock()
        mock_sdk_config.host = "https://sdk-host.databricks.com"

        with patch.dict(
            "sys.modules",
            {
                "databricks": Mock(),
                "databricks.sdk": Mock(),
                "databricks.sdk.config": Mock(),
            },
        ):
            with patch("databricks.sdk.config.Config", return_value=mock_sdk_config):
                result = await repo_no_host_config._get_host()
                assert result == "sdk-host.databricks.com"

    @patch(AUTH_PATCH)
    @pytest.mark.asyncio
    async def test_get_host_sdk_config_fails_falls_to_databricks_auth(
        self, mock_get_auth, repo_no_host_config
    ):
        """Test _get_host falls to databricks_auth when SDK fails (covers lines 115-126)."""
        mock_auth = Mock()
        mock_auth.workspace_url = None
        mock_get_auth.return_value = mock_auth

        # Make SDK Config raise an exception
        with patch.dict(
            "sys.modules",
            {
                "databricks": Mock(),
                "databricks.sdk": Mock(),
                "databricks.sdk.config": Mock(),
            },
        ):
            with patch(
                "databricks.sdk.config.Config",
                side_effect=Exception("SDK not available"),
            ):
                # Mock _databricks_auth
                mock_db_auth = Mock()
                mock_db_auth._load_config = AsyncMock()
                mock_db_auth.get_workspace_host.return_value = (
                    "https://dbauth-host.databricks.com/"
                )

                with patch("src.utils.databricks_auth._databricks_auth", mock_db_auth):
                    result = await repo_no_host_config._get_host()
                    assert result == "dbauth-host.databricks.com"

    @patch(AUTH_PATCH)
    @pytest.mark.asyncio
    async def test_get_host_all_fallbacks_fail_uses_default(
        self, mock_get_auth, repo_no_host_config
    ):
        """Test _get_host uses default when all fallbacks fail (covers lines 128-136)."""
        mock_get_auth.return_value = None

        with patch.dict(
            "sys.modules",
            {
                "databricks": Mock(),
                "databricks.sdk": Mock(),
                "databricks.sdk.config": Mock(),
            },
        ):
            with patch(
                "databricks.sdk.config.Config", side_effect=Exception("SDK fail")
            ):
                with patch(
                    "src.utils.databricks_auth._databricks_auth"
                ) as mock_db_auth:
                    mock_db_auth._load_config = AsyncMock(
                        side_effect=Exception("db auth fail")
                    )

                    result = await repo_no_host_config._get_host()
                    assert result == "your-workspace.cloud.databricks.com"

    @patch(AUTH_PATCH)
    @pytest.mark.asyncio
    async def test_get_host_normalizes_https_prefix(
        self, mock_get_auth, repo_no_host_config
    ):
        """Test _get_host strips https:// prefix (covers lines 133-134)."""
        mock_auth = Mock()
        mock_auth.workspace_url = "https://stripped-host.databricks.com"
        mock_get_auth.return_value = mock_auth

        result = await repo_no_host_config._get_host()
        assert result == "stripped-host.databricks.com"
        assert not result.startswith("https://")

    @patch(AUTH_PATCH)
    @pytest.mark.asyncio
    async def test_get_host_normalizes_trailing_slash(
        self, mock_get_auth, repo_no_host_config
    ):
        """Test _get_host strips trailing slash (covers lines 135-136)."""
        mock_auth = Mock()
        mock_auth.workspace_url = "https://slash-host.databricks.com/"
        mock_get_auth.return_value = mock_auth

        result = await repo_no_host_config._get_host()
        assert result == "slash-host.databricks.com"
        assert not result.endswith("/")


class TestGetAuthHeaders:
    """Tests for _get_auth_headers() covering all paths."""

    @pytest.fixture
    def repo_with_obo(self):
        """Repository configured for OBO."""
        config = GenieAuthConfig(
            host="test.databricks.com", use_obo=True, user_token="user-obo-token"
        )
        return GenieRepository(config)

    @pytest.fixture
    def repo_no_obo(self):
        """Repository without OBO."""
        config = GenieAuthConfig(host="test.databricks.com", use_obo=False)
        return GenieRepository(config)

    @patch(AUTH_PATCH)
    @pytest.mark.asyncio
    async def test_get_auth_headers_with_obo_user_token(
        self, mock_get_auth, repo_with_obo
    ):
        """Test _get_auth_headers passes user token for OBO (covers lines 153-155, 158)."""
        mock_auth_ctx = make_auth_mock()
        mock_get_auth.return_value = mock_auth_ctx

        headers, error = await repo_with_obo._get_auth_headers()

        assert headers["Authorization"] == "Bearer test-token"
        assert "User-Agent" in headers
        assert error is None
        mock_get_auth.assert_called_once_with(user_token="user-obo-token")

    @patch(AUTH_PATCH)
    @pytest.mark.asyncio
    async def test_get_auth_headers_no_auth_available(self, mock_get_auth, repo_no_obo):
        """Test _get_auth_headers returns error when no auth (covers line 161)."""
        mock_get_auth.return_value = None

        headers, error = await repo_no_obo._get_auth_headers()

        assert headers is None
        assert error == "No authentication method available"

    @patch(AUTH_PATCH)
    @pytest.mark.asyncio
    async def test_get_auth_headers_exception(self, mock_get_auth, repo_no_obo):
        """Test _get_auth_headers handles exception (covers lines 166-168)."""
        mock_get_auth.side_effect = Exception("Auth system down")

        headers, error = await repo_no_obo._get_auth_headers()

        assert headers is None
        assert error == "Auth system down"


class TestMakeUrl:
    """Tests for _make_url() covering the https prefix path."""

    @pytest.mark.asyncio
    async def test_make_url_adds_https_when_missing(self):
        """Test _make_url adds https:// when host has no scheme (covers line 174)."""
        config = GenieAuthConfig(host="plain-host.databricks.com")
        repo = GenieRepository(config)
        repo._host = "plain-host.databricks.com"

        url = await repo._make_url("/api/2.0/genie/spaces")
        assert url == "https://plain-host.databricks.com/api/2.0/genie/spaces"

    @pytest.mark.asyncio
    async def test_make_url_preserves_existing_https(self):
        """Test _make_url does not double-add https:// when already present."""
        config = GenieAuthConfig(host="https://secure-host.databricks.com")
        repo = GenieRepository(config)
        repo._host = "https://secure-host.databricks.com"

        url = await repo._make_url("/api/2.0/genie/spaces")
        assert url == "https://secure-host.databricks.com/api/2.0/genie/spaces"


class TestGenieRepositoryCleanup:
    """Tests for GenieRepository cleanup methods (aclose and __del__)."""

    @pytest.mark.asyncio
    async def test_aclose_closes_client(self):
        """Test that aclose properly closes the HTTP client."""
        repo = GenieRepository(auth_config=GenieAuthConfig(host="test.databricks.com"))
        await repo.aclose()
        assert repo._client.is_closed

    @pytest.mark.asyncio
    async def test_aclose_with_no_client(self):
        """Test that aclose handles None client without raising."""
        repo = GenieRepository(auth_config=GenieAuthConfig(host="test.databricks.com"))
        repo._client = None
        await repo.aclose()  # Should not raise

    def test_del_with_running_loop(self):
        """Test __del__ schedules client close when event loop is running."""
        repo = GenieRepository(auth_config=GenieAuthConfig(host="test.databricks.com"))
        mock_loop = MagicMock()
        with patch("asyncio.get_running_loop", return_value=mock_loop):
            repo.__del__()
        mock_loop.create_task.assert_called_once()

    def test_del_without_running_loop(self):
        """Test __del__ catches RuntimeError when no event loop is running."""
        repo = GenieRepository(auth_config=GenieAuthConfig(host="test.databricks.com"))
        with patch("asyncio.get_running_loop", side_effect=RuntimeError):
            repo.__del__()  # Should not raise

    def test_del_with_closed_client(self):
        """Test __del__ does not schedule close when client is already closed."""
        repo = GenieRepository(auth_config=GenieAuthConfig(host="test.databricks.com"))
        repo._client = MagicMock(is_closed=True)
        with patch("asyncio.get_running_loop") as mock_get_loop:
            repo.__del__()
        mock_get_loop.assert_not_called()
