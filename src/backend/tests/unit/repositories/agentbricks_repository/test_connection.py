"""AgentBricksRepository: construction, host and auth resolution, URLs, endpoint detection, cleanup."""

from unittest.mock import AsyncMock, MagicMock, patch

import httpx
import pytest

from src.repositories.agentbricks_repository import AgentBricksRepository
from src.schemas.agentbricks import AgentBricksAuthConfig


class TestAgentBricksRepositoryInit:
    """Tests for AgentBricksRepository initialization."""

    def test_init_without_auth_config(self):
        """Test repository initialization without auth config."""
        repo = AgentBricksRepository()
        assert repo.auth_config is None
        assert repo._host is None
        assert repo._client is not None

    def test_init_with_auth_config(self):
        """Test repository initialization with auth config."""
        auth_config = AgentBricksAuthConfig(
            use_obo=True, host="https://workspace.databricks.com"
        )
        repo = AgentBricksRepository(auth_config=auth_config)
        assert repo.auth_config == auth_config

    def test_client_setup(self):
        """Test that client is properly configured."""
        repo = AgentBricksRepository()
        assert repo._client is not None
        assert isinstance(repo._client, httpx.AsyncClient)


class TestGetHost:
    """Tests for _get_host method."""

    @pytest.fixture
    def repo(self):
        """Create a repository instance."""
        return AgentBricksRepository()

    @pytest.mark.asyncio
    async def test_get_host_from_config(self):
        """Test getting host from auth config."""
        auth_config = AgentBricksAuthConfig(host="https://workspace.databricks.com")
        repo = AgentBricksRepository(auth_config=auth_config)

        host = await repo._get_host()

        assert host == "https://workspace.databricks.com"

    @pytest.mark.asyncio
    async def test_get_host_cached(self, repo):
        """Test that host is cached after first retrieval."""
        repo._host = "https://cached.databricks.com"

        host = await repo._get_host()

        assert host == "https://cached.databricks.com"

    @pytest.mark.asyncio
    async def test_get_host_from_auth_context(self, repo):
        """Test getting host from unified auth context."""
        mock_auth = MagicMock()
        mock_auth.workspace_url = "https://auth-context.databricks.com"

        with patch(
            "src.repositories.agentbricks_repository.get_auth_context",
            new_callable=AsyncMock,
        ) as mock_get_auth:
            mock_get_auth.return_value = mock_auth

            host = await repo._get_host()

            assert host == "auth-context.databricks.com"

    @pytest.mark.asyncio
    async def test_get_host_sdk_config_fallback(self, repo):
        """Test SDK Config fallback when auth context has no workspace_url."""
        mock_auth = MagicMock()
        mock_auth.workspace_url = None

        mock_sdk_config = MagicMock()
        mock_sdk_config.host = "https://sdk-host.databricks.com"

        with patch(
            "src.repositories.agentbricks_repository.get_auth_context",
            new_callable=AsyncMock,
        ) as mock_get_auth:
            mock_get_auth.return_value = mock_auth

            with patch.dict("sys.modules", {"databricks.sdk.config": MagicMock()}):
                with patch(
                    "databricks.sdk.config.Config", return_value=mock_sdk_config
                ):
                    host = await repo._get_host()

                    assert host == "sdk-host.databricks.com"

    @pytest.mark.asyncio
    async def test_get_host_sdk_config_exception(self, repo):
        """Test SDK Config fallback raises an exception, falls through to databricks_auth."""
        mock_auth = MagicMock()
        mock_auth.workspace_url = None

        mock_db_auth = MagicMock()
        mock_db_auth._load_config = AsyncMock()
        mock_db_auth.get_workspace_host.return_value = (
            "https://dbauth-host.databricks.com"
        )

        with patch(
            "src.repositories.agentbricks_repository.get_auth_context",
            new_callable=AsyncMock,
        ) as mock_get_auth:
            mock_get_auth.return_value = mock_auth

            with patch.dict(
                "sys.modules",
                {
                    "databricks": MagicMock(),
                    "databricks.sdk": MagicMock(),
                    "databricks.sdk.config": MagicMock(),
                },
            ):
                import sys

                sdk_config_mod = sys.modules["databricks.sdk.config"]
                sdk_config_mod.Config = MagicMock(
                    side_effect=Exception("SDK not available")
                )

                with patch("src.utils.databricks_auth._databricks_auth", mock_db_auth):
                    host = await repo._get_host()

                    assert host == "dbauth-host.databricks.com"

    @pytest.mark.asyncio
    async def test_get_host_databricks_auth_fallback(self, repo):
        """Test _databricks_auth fallback when SDK Config returns no host."""
        mock_auth = MagicMock()
        mock_auth.workspace_url = None

        mock_sdk_config = MagicMock()
        mock_sdk_config.host = None

        mock_db_auth = MagicMock()
        mock_db_auth._load_config = AsyncMock()
        mock_db_auth.get_workspace_host.return_value = (
            "https://dbauth-host.databricks.com"
        )

        with patch(
            "src.repositories.agentbricks_repository.get_auth_context",
            new_callable=AsyncMock,
        ) as mock_get_auth:
            mock_get_auth.return_value = mock_auth

            with patch.dict(
                "sys.modules",
                {
                    "databricks": MagicMock(),
                    "databricks.sdk": MagicMock(),
                    "databricks.sdk.config": MagicMock(),
                },
            ):
                import sys

                sdk_config_mod = sys.modules["databricks.sdk.config"]
                sdk_config_mod.Config = MagicMock(return_value=mock_sdk_config)

                with patch("src.utils.databricks_auth._databricks_auth", mock_db_auth):
                    host = await repo._get_host()

                    assert host == "dbauth-host.databricks.com"

    @pytest.mark.asyncio
    async def test_get_host_databricks_auth_exception(self, repo):
        """Test _databricks_auth fallback that also raises an exception, falls to default."""
        mock_auth = MagicMock()
        mock_auth.workspace_url = None

        with patch(
            "src.repositories.agentbricks_repository.get_auth_context",
            new_callable=AsyncMock,
        ) as mock_get_auth:
            mock_get_auth.return_value = mock_auth

            with patch.dict(
                "sys.modules",
                {
                    "databricks": MagicMock(),
                    "databricks.sdk": MagicMock(),
                    "databricks.sdk.config": MagicMock(),
                },
            ):
                import sys

                sdk_config_mod = sys.modules["databricks.sdk.config"]
                sdk_config_mod.Config = MagicMock(
                    side_effect=Exception("SDK not available")
                )

                mock_db_auth = MagicMock()
                mock_db_auth._load_config = AsyncMock(
                    side_effect=Exception("databricks_auth not available")
                )

                with patch("src.utils.databricks_auth._databricks_auth", mock_db_auth):
                    host = await repo._get_host()

                    # Falls back to the default host
                    assert host == "your-workspace.cloud.databricks.com"

    @pytest.mark.asyncio
    async def test_get_host_default_fallback(self, repo):
        """Test default host when all detection methods fail."""
        mock_auth = MagicMock()
        mock_auth.workspace_url = None

        mock_sdk_config = MagicMock()
        mock_sdk_config.host = None

        mock_db_auth = MagicMock()
        mock_db_auth._load_config = AsyncMock()
        mock_db_auth.get_workspace_host.return_value = None

        with patch(
            "src.repositories.agentbricks_repository.get_auth_context",
            new_callable=AsyncMock,
        ) as mock_get_auth:
            mock_get_auth.return_value = mock_auth

            with patch.dict(
                "sys.modules",
                {
                    "databricks": MagicMock(),
                    "databricks.sdk": MagicMock(),
                    "databricks.sdk.config": MagicMock(),
                },
            ):
                import sys

                sdk_config_mod = sys.modules["databricks.sdk.config"]
                sdk_config_mod.Config = MagicMock(return_value=mock_sdk_config)

                with patch("src.utils.databricks_auth._databricks_auth", mock_db_auth):
                    host = await repo._get_host()

                    assert host == "your-workspace.cloud.databricks.com"

    @pytest.mark.asyncio
    async def test_get_host_trailing_slash_removed(self, repo):
        """Test that trailing slash is removed from host."""
        mock_auth = MagicMock()
        mock_auth.workspace_url = "https://workspace.databricks.com/"

        with patch(
            "src.repositories.agentbricks_repository.get_auth_context",
            new_callable=AsyncMock,
        ) as mock_get_auth:
            mock_get_auth.return_value = mock_auth

            host = await repo._get_host()

            assert not host.endswith("/")
            assert host == "workspace.databricks.com"


class TestGetAuthHeaders:
    """Tests for _get_auth_headers method."""

    @pytest.fixture
    def repo(self):
        """Create a repository instance."""
        return AgentBricksRepository()

    @pytest.mark.asyncio
    async def test_get_auth_headers_success(self, repo):
        """Test successful auth header retrieval."""
        mock_auth = MagicMock()
        mock_auth.get_headers.return_value = {"Authorization": "Bearer token123"}

        with patch(
            "src.repositories.agentbricks_repository.get_auth_context",
            new_callable=AsyncMock,
        ) as mock_get_auth:
            mock_get_auth.return_value = mock_auth

            headers, error = await repo._get_auth_headers()

            assert headers["Authorization"] == "Bearer token123"
            assert "User-Agent" in headers  # Kasal telemetry UA (required)
            assert error is None

    @pytest.mark.asyncio
    async def test_get_auth_headers_with_user_token(self):
        """Test auth headers with user token for OBO."""
        auth_config = AgentBricksAuthConfig(use_obo=True, user_token="user-token-123")
        repo = AgentBricksRepository(auth_config=auth_config)

        mock_auth = MagicMock()
        mock_auth.get_headers.return_value = {"Authorization": "Bearer obo-token"}

        with patch(
            "src.repositories.agentbricks_repository.get_auth_context",
            new_callable=AsyncMock,
        ) as mock_get_auth:
            mock_get_auth.return_value = mock_auth

            headers, error = await repo._get_auth_headers()

            # Verify user_token was passed to get_auth_context
            mock_get_auth.assert_called_once_with(user_token="user-token-123")

    @pytest.mark.asyncio
    async def test_get_auth_headers_no_auth(self, repo):
        """Test when no authentication is available."""
        with patch(
            "src.repositories.agentbricks_repository.get_auth_context",
            new_callable=AsyncMock,
        ) as mock_get_auth:
            mock_get_auth.return_value = None

            headers, error = await repo._get_auth_headers()

            assert headers is None
            assert "No authentication method available" in error

    @pytest.mark.asyncio
    async def test_get_auth_headers_exception(self, repo):
        """Test handling exceptions in auth header retrieval."""
        with patch(
            "src.repositories.agentbricks_repository.get_auth_context",
            new_callable=AsyncMock,
        ) as mock_get_auth:
            mock_get_auth.side_effect = Exception("Auth error")

            headers, error = await repo._get_auth_headers()

            assert headers is None
            assert "Auth error" in error


class TestMakeUrl:
    """Tests for _make_url method."""

    @pytest.fixture
    def repo(self):
        """Create a repository instance."""
        return AgentBricksRepository()

    @pytest.mark.asyncio
    async def test_make_url(self, repo):
        """Test URL construction."""
        repo._host = "workspace.databricks.com"

        url = await repo._make_url("/api/2.0/serving-endpoints")

        assert url == "https://workspace.databricks.com/api/2.0/serving-endpoints"

    @pytest.mark.asyncio
    async def test_make_url_with_https_host(self, repo):
        """Test URL construction when host already has https."""
        repo._host = "https://workspace.databricks.com"

        url = await repo._make_url("/api/test")

        assert url == "https://workspace.databricks.com/api/test"


class TestIsAgentBricksEndpoint:
    """Tests for _is_agentbricks_endpoint method."""

    @pytest.fixture
    def repo(self):
        """Create a repository instance."""
        return AgentBricksRepository()

    def test_is_agentbricks_endpoint_by_name(self, repo):
        """Test detection by endpoint name."""
        endpoint_data = {"name": "mas-agent-endpoint", "config": {}}
        assert repo._is_agentbricks_endpoint(endpoint_data) is True

    def test_is_agentbricks_endpoint_by_agent_name(self, repo):
        """Test detection by 'agent' in name."""
        endpoint_data = {"name": "my-agent-service", "config": {}}
        assert repo._is_agentbricks_endpoint(endpoint_data) is True

    def test_is_agentbricks_endpoint_by_tag(self, repo):
        """Test detection by tags."""
        endpoint_data = {
            "name": "some-endpoint",
            "tags": [{"key": "type", "value": "agentbricks"}],
            "config": {},
        }
        assert repo._is_agentbricks_endpoint(endpoint_data) is True

    def test_is_agentbricks_endpoint_by_external_model(self, repo):
        """Test detection by external model in config."""
        endpoint_data = {
            "name": "some-endpoint",
            "config": {"served_entities": [{"external_model": {"name": "gpt-4"}}]},
        }
        assert repo._is_agentbricks_endpoint(endpoint_data) is True

    def test_is_not_agentbricks_endpoint(self, repo):
        """Test non-AgentBricks endpoint."""
        endpoint_data = {
            "name": "regular-model-serving",
            "config": {
                "served_entities": [{"model_name": "some-model", "model_version": "1"}]
            },
        }
        assert repo._is_agentbricks_endpoint(endpoint_data) is False

    def test_is_agentbricks_endpoint_by_foundation_model_with_workload_size(self, repo):
        """Test detection by foundation_model_name with workload_size (lines 169-171)."""
        endpoint_data = {
            "name": "some-endpoint",
            "config": {
                "served_entities": [
                    {"foundation_model_name": "llama-2-70b", "workload_size": "Small"}
                ]
            },
        }
        assert repo._is_agentbricks_endpoint(endpoint_data) is True

    def test_is_agentbricks_endpoint_foundation_model_without_workload_size(self, repo):
        """Test that foundation_model_name without workload_size does not match."""
        endpoint_data = {
            "name": "some-endpoint",
            "config": {"served_entities": [{"foundation_model_name": "llama-2-70b"}]},
        }
        # No workload_size, no external_model, name does not match patterns
        assert repo._is_agentbricks_endpoint(endpoint_data) is False

    def test_is_agentbricks_endpoint_by_agent_tag_key(self, repo):
        """Test detection by 'agent' in tag key (line 181)."""
        endpoint_data = {
            "name": "some-endpoint",
            "tags": [{"key": "agent-type", "value": "custom"}],
            "config": {},
        }
        assert repo._is_agentbricks_endpoint(endpoint_data) is True

    def test_is_agentbricks_endpoint_by_mosaic_tag_key(self, repo):
        """Test detection by 'mosaic' in tag key (line 181-182)."""
        endpoint_data = {
            "name": "some-endpoint",
            "tags": [{"key": "mosaic-service", "value": "something"}],
            "config": {},
        }
        assert repo._is_agentbricks_endpoint(endpoint_data) is True


class TestRepositoryCleanup:
    """Tests for repository cleanup."""

    @pytest.mark.asyncio
    async def test_aclose_closes_client(self):
        """Test that client is closed via aclose."""
        repo = AgentBricksRepository(
            auth_config=AgentBricksAuthConfig(host="test.databricks.com")
        )
        await repo.aclose()
        assert repo._client.is_closed

    @pytest.mark.asyncio
    async def test_aclose_with_no_client(self):
        """Test that aclose handles None client without raising."""
        repo = AgentBricksRepository(
            auth_config=AgentBricksAuthConfig(host="test.databricks.com")
        )
        repo._client = None
        await repo.aclose()  # Should not raise

    def test_del_with_running_loop(self):
        """Test __del__ schedules client close when event loop is running."""
        import gc

        gc.collect()  # Finalize any stale repo instances before patching
        repo = AgentBricksRepository(
            auth_config=AgentBricksAuthConfig(host="test.databricks.com")
        )
        mock_loop = MagicMock()
        with patch("asyncio.get_running_loop", return_value=mock_loop):
            repo.__del__()
            repo._client = None  # Prevent second call during GC
        mock_loop.create_task.assert_called_once()

    def test_del_without_running_loop(self):
        """Test __del__ catches RuntimeError when no event loop is running."""
        repo = AgentBricksRepository(
            auth_config=AgentBricksAuthConfig(host="test.databricks.com")
        )
        with patch("asyncio.get_running_loop", side_effect=RuntimeError):
            repo.__del__()  # Should not raise

    def test_del_with_closed_client(self):
        """Test __del__ does not schedule close when client is already closed."""
        repo = AgentBricksRepository(
            auth_config=AgentBricksAuthConfig(host="test.databricks.com")
        )
        repo._client = MagicMock(is_closed=True)
        with patch("asyncio.get_running_loop") as mock_get_loop:
            repo.__del__()
        mock_get_loop.assert_not_called()
