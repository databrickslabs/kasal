"""LLMManager.get_embedding on Databricks, and its circuit breaker."""

import time as _time
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.services.llm import embeddings as _embeddings
from src.services.llm.manager import LLMManager

from .support import make_aiohttp_session_mock


class TestGetEmbeddingCircuitBreaker:
    """Test circuit breaker logic in get_embedding."""

    def setup_method(self):
        _embeddings._embedding_failures.clear()

    def teardown_method(self):
        _embeddings._embedding_failures.clear()

    @pytest.mark.asyncio
    async def test_circuit_breaker_open_returns_none(self):
        """When circuit is open, should return None immediately."""
        _embeddings._embedding_failures["databricks"] = {
            "count": 5,
            "last_failure": _time.time(),
        }

        with patch(
            "src.utils.user_context.UserContext.get_user_token", return_value="tok"
        ):
            result = await LLMManager.get_embedding("test text")

        assert result is None

    @pytest.mark.asyncio
    async def test_circuit_breaker_resets_after_timeout(self):
        """After reset time, circuit should close and allow retry."""
        _embeddings._embedding_failures["databricks"] = {
            "count": 5,
            "last_failure": _time.time() - 400,  # older than reset_time (300s)
        }

        # The circuit should be reset, so it will attempt the call.
        # Mock the auth to make it fail gracefully (return None from auth)
        with (
            patch(
                "src.utils.databricks_auth.get_auth_context",
                new_callable=AsyncMock,
                return_value=None,
            ),
            patch(
                "src.utils.user_context.UserContext.get_user_token", return_value="tok"
            ),
        ):
            result = await LLMManager.get_embedding("test text")
        # Returns None because auth is None, but circuit was reset
        assert result is None
        # Circuit should be reset
        assert (
            _embeddings._embedding_failures.get("databricks", {}).get("count", 0) == 0
        )

    @pytest.mark.asyncio
    async def test_embedding_tracks_failures(self):
        """Exceptions should increment failure count."""
        with (
            patch(
                "src.utils.databricks_auth.get_auth_context",
                new_callable=AsyncMock,
                side_effect=RuntimeError("auth boom"),
            ),
            patch(
                "src.utils.user_context.UserContext.get_user_token", return_value="tok"
            ),
        ):
            result = await LLMManager.get_embedding("test text")
        assert result is None
        assert _embeddings._embedding_failures["databricks"]["count"] == 1

    @pytest.mark.asyncio
    async def test_embedding_with_ollama_provider(self):
        """Test embedder_config with ollama provider routes correctly."""
        embedder_config = {"provider": "ollama", "config": {"model": "nomic-embed"}}

        # Build a mock that works with: async with ClientSession(...) as session: async with session.post(...) as resp:
        mock_response = MagicMock()
        mock_response.status = 200
        mock_response.json = AsyncMock(return_value={"embeddings": [[0.1, 0.2, 0.3]]})

        mock_post_ctx = MagicMock()
        mock_post_ctx.__aenter__ = AsyncMock(return_value=mock_response)
        mock_post_ctx.__aexit__ = AsyncMock(return_value=None)

        mock_http_session = MagicMock()
        mock_http_session.post.return_value = mock_post_ctx

        mock_session_ctx = MagicMock()
        mock_session_ctx.__aenter__ = AsyncMock(return_value=mock_http_session)
        mock_session_ctx.__aexit__ = AsyncMock(return_value=None)

        with patch(
            "src.utils.aiohttp_session.shared_client_session",
            return_value=mock_session_ctx,
        ):
            result = await LLMManager.get_embedding(
                "test text", embedder_config=embedder_config
            )

        assert result == [0.1, 0.2, 0.3]

    @pytest.mark.asyncio
    async def test_embedding_with_google_provider(self):
        """Test embedder_config with google provider routes correctly."""
        embedder_config = {
            "provider": "google",
            "config": {"model": "text-embedding-004"},
        }

        mock_response = MagicMock()
        mock_response.status = 200
        mock_response.json = AsyncMock(
            return_value={"embedding": {"values": [0.4, 0.5]}}
        )

        mock_post_ctx = MagicMock()
        mock_post_ctx.__aenter__ = AsyncMock(return_value=mock_response)
        mock_post_ctx.__aexit__ = AsyncMock(return_value=None)

        mock_http_session = MagicMock()
        mock_http_session.post.return_value = mock_post_ctx

        mock_session_ctx = MagicMock()
        mock_session_ctx.__aenter__ = AsyncMock(return_value=mock_http_session)
        mock_session_ctx.__aexit__ = AsyncMock(return_value=None)

        mock_ctx = MagicMock()
        mock_ctx.primary_group_id = "group-1"

        with (
            patch(
                "src.utils.user_context.UserContext.get_group_context",
                return_value=mock_ctx,
            ),
            patch(
                "src.services.llm.manager.ApiKeysService.get_provider_api_key",
                new_callable=AsyncMock,
                return_value="gem-key",
            ),
            patch(
                "src.utils.aiohttp_session.shared_client_session",
                return_value=mock_session_ctx,
            ),
        ):
            result = await LLMManager.get_embedding(
                "test text", embedder_config=embedder_config
            )

        assert result == [0.4, 0.5]

    @pytest.mark.asyncio
    async def test_embedding_with_openai_provider(self):
        """Test default/openai provider for embeddings."""
        embedder_config = {
            "provider": "openai",
            "config": {"model": "text-embedding-ada-002"},
        }

        mock_response = MagicMock()
        mock_response.status = 200
        mock_response.json = AsyncMock(
            return_value={"data": [{"embedding": [0.6, 0.7]}]}
        )

        mock_post_ctx = MagicMock()
        mock_post_ctx.__aenter__ = AsyncMock(return_value=mock_response)
        mock_post_ctx.__aexit__ = AsyncMock(return_value=None)

        mock_http_session = MagicMock()
        mock_http_session.post.return_value = mock_post_ctx

        mock_session_ctx = MagicMock()
        mock_session_ctx.__aenter__ = AsyncMock(return_value=mock_http_session)
        mock_session_ctx.__aexit__ = AsyncMock(return_value=None)

        mock_ctx = MagicMock()
        mock_ctx.primary_group_id = "group-1"

        with (
            patch(
                "src.utils.user_context.UserContext.get_group_context",
                return_value=mock_ctx,
            ),
            patch(
                "src.services.llm.manager.ApiKeysService.get_provider_api_key",
                new_callable=AsyncMock,
                return_value="oai-key",
            ),
            patch(
                "src.utils.aiohttp_session.shared_client_session",
                return_value=mock_session_ctx,
            ),
        ):
            result = await LLMManager.get_embedding(
                "test text", embedder_config=embedder_config
            )

        assert result == [0.6, 0.7]


class TestGetEmbeddingDatabricksPaths:
    """Additional tests for Databricks embedding paths (lines 466-572)."""

    def setup_method(self):
        _embeddings._embedding_failures.clear()

    def teardown_method(self):
        _embeddings._embedding_failures.clear()

    @pytest.mark.asyncio
    async def test_databricks_obo_auth_uses_headers(self):
        """OBO/OAuth auth uses headers approach (auth_method=OBO)."""
        mock_auth = MagicMock()
        mock_auth.auth_method = "OBO"
        mock_auth.workspace_url = "https://example.databricks.com"
        mock_auth.get_headers.return_value = {"Authorization": "Bearer obo-token"}

        mock_session_ctx, _, _ = make_aiohttp_session_mock(
            200, {"data": [{"embedding": [0.1, 0.2]}]}
        )

        with (
            patch(
                "src.utils.databricks_auth.get_auth_context",
                new_callable=AsyncMock,
                return_value=mock_auth,
            ),
            patch(
                "src.utils.user_context.UserContext.get_user_token", return_value="tok"
            ),
            patch(
                "src.services.llm.manager.LLMManager._get_group_id_from_context",
                return_value=None,
            ),
            patch(
                "src.services.llm.manager.DatabricksURLUtils.construct_serving_endpoints_url",
                return_value="https://example.com/serving-endpoints",
            ),
            patch(
                "src.services.llm.manager.DatabricksURLUtils.extract_workspace_from_endpoint",
                return_value="https://example.com",
            ),
            patch(
                "src.services.llm.manager.DatabricksURLUtils.construct_model_invocation_url",
                return_value="https://example.com/api",
            ),
            patch(
                "src.utils.aiohttp_session.shared_client_session",
                return_value=mock_session_ctx,
            ),
            patch("aiohttp.ClientTimeout", return_value=MagicMock()),
        ):
            result = await LLMManager.get_embedding("test text")

        assert result == [0.1, 0.2]

    @pytest.mark.asyncio
    async def test_databricks_missing_credentials_returns_none(self):
        """When headers AND api_key are None, returns None."""
        mock_auth = MagicMock()
        mock_auth.auth_method = "PAT"
        mock_auth.token = "tok"
        mock_auth.workspace_url = "https://example.databricks.com"
        mock_auth.get_headers.return_value = None

        with (
            patch(
                "src.utils.databricks_auth.get_auth_context",
                new_callable=AsyncMock,
                return_value=mock_auth,
            ),
            patch(
                "src.utils.user_context.UserContext.get_user_token", return_value="tok"
            ),
            patch(
                "src.services.llm.manager.LLMManager._get_group_id_from_context",
                return_value=None,
            ),
            patch(
                "src.services.llm.manager.DatabricksURLUtils.construct_serving_endpoints_url",
                return_value=None,
            ),
        ):
            result = await LLMManager.get_embedding("test text")
        # api_key is set but api_base is None, so should return None
        assert result is None

    @pytest.mark.asyncio
    async def test_databricks_no_data_in_response_returns_none(self):
        """Returns None when Databricks response has no 'data' field."""
        mock_auth = MagicMock()
        mock_auth.auth_method = "PAT"
        mock_auth.token = "db-token"
        mock_auth.workspace_url = "https://example.databricks.com"

        mock_session_ctx, _, _ = make_aiohttp_session_mock(
            200, {"data": []}  # empty data
        )

        with (
            patch(
                "src.utils.databricks_auth.get_auth_context",
                new_callable=AsyncMock,
                return_value=mock_auth,
            ),
            patch(
                "src.utils.user_context.UserContext.get_user_token", return_value="tok"
            ),
            patch(
                "src.services.llm.manager.LLMManager._get_group_id_from_context",
                return_value=None,
            ),
            patch(
                "src.services.llm.manager.DatabricksURLUtils.construct_serving_endpoints_url",
                return_value="https://example.com/serving-endpoints",
            ),
            patch(
                "src.services.llm.manager.DatabricksURLUtils.extract_workspace_from_endpoint",
                return_value="https://example.com",
            ),
            patch(
                "src.services.llm.manager.DatabricksURLUtils.construct_model_invocation_url",
                return_value="https://example.com/api",
            ),
            patch(
                "src.utils.aiohttp_session.shared_client_session",
                return_value=mock_session_ctx,
            ),
            patch("aiohttp.ClientTimeout", return_value=MagicMock()),
        ):
            result = await LLMManager.get_embedding("test text")
        assert result is None

    @pytest.mark.asyncio
    async def test_databricks_non_200_returns_none(self):
        """Returns None when Databricks API returns non-200 status."""
        mock_auth = MagicMock()
        mock_auth.auth_method = "PAT"
        mock_auth.token = "db-token"
        mock_auth.workspace_url = "https://example.databricks.com"

        mock_session_ctx, _, _ = make_aiohttp_session_mock(
            500, text_data="Internal Server Error"
        )

        with (
            patch(
                "src.utils.databricks_auth.get_auth_context",
                new_callable=AsyncMock,
                return_value=mock_auth,
            ),
            patch(
                "src.utils.user_context.UserContext.get_user_token", return_value="tok"
            ),
            patch(
                "src.services.llm.manager.LLMManager._get_group_id_from_context",
                return_value=None,
            ),
            patch(
                "src.services.llm.manager.DatabricksURLUtils.construct_serving_endpoints_url",
                return_value="https://example.com/se",
            ),
            patch(
                "src.services.llm.manager.DatabricksURLUtils.extract_workspace_from_endpoint",
                return_value="https://example.com",
            ),
            patch(
                "src.services.llm.manager.DatabricksURLUtils.construct_model_invocation_url",
                return_value="https://example.com/api",
            ),
            patch(
                "src.utils.aiohttp_session.shared_client_session",
                return_value=mock_session_ctx,
            ),
            patch("aiohttp.ClientTimeout", return_value=MagicMock()),
        ):
            result = await LLMManager.get_embedding("test text")
        assert result is None

    @pytest.mark.asyncio
    async def test_databricks_aiohttp_exception_returns_none(self):
        """Returns None when aiohttp raises an exception."""
        mock_auth = MagicMock()
        mock_auth.auth_method = "PAT"
        mock_auth.token = "db-token"
        mock_auth.workspace_url = "https://example.databricks.com"

        mock_session_ctx = MagicMock()
        mock_session_ctx.__aenter__ = AsyncMock(
            side_effect=Exception("connection refused")
        )
        mock_session_ctx.__aexit__ = AsyncMock(return_value=None)

        with (
            patch(
                "src.utils.databricks_auth.get_auth_context",
                new_callable=AsyncMock,
                return_value=mock_auth,
            ),
            patch(
                "src.utils.user_context.UserContext.get_user_token", return_value="tok"
            ),
            patch(
                "src.services.llm.manager.LLMManager._get_group_id_from_context",
                return_value=None,
            ),
            patch(
                "src.services.llm.manager.DatabricksURLUtils.construct_serving_endpoints_url",
                return_value="https://example.com/se",
            ),
            patch(
                "src.services.llm.manager.DatabricksURLUtils.extract_workspace_from_endpoint",
                return_value="https://example.com",
            ),
            patch(
                "src.services.llm.manager.DatabricksURLUtils.construct_model_invocation_url",
                return_value="https://example.com/api",
            ),
            patch(
                "src.utils.aiohttp_session.shared_client_session",
                return_value=mock_session_ctx,
            ),
            patch("aiohttp.ClientTimeout", return_value=MagicMock()),
        ):
            result = await LLMManager.get_embedding("test text")
        assert result is None

    @pytest.mark.asyncio
    async def test_databricks_adds_prefix_if_missing(self):
        """Model name gets databricks/ prefix if missing."""
        mock_auth = MagicMock()
        mock_auth.auth_method = "PAT"
        mock_auth.token = "db-token"
        mock_auth.workspace_url = "https://example.databricks.com"

        captured_urls = []
        mock_session_ctx, mock_session, _ = make_aiohttp_session_mock(
            200, {"data": [{"embedding": [0.3, 0.4]}]}
        )
        original_post = mock_session.post

        def post_capture(url, **kwargs):
            captured_urls.append(url)
            return original_post(url, **kwargs)

        mock_session.post.side_effect = post_capture

        with (
            patch(
                "src.utils.databricks_auth.get_auth_context",
                new_callable=AsyncMock,
                return_value=mock_auth,
            ),
            patch(
                "src.utils.user_context.UserContext.get_user_token", return_value="tok"
            ),
            patch(
                "src.services.llm.manager.LLMManager._get_group_id_from_context",
                return_value=None,
            ),
            patch(
                "src.services.llm.manager.DatabricksURLUtils.construct_llm_base_url",
                return_value="https://example.com/se",
            ),
            patch(
                "src.services.llm.manager.DatabricksURLUtils.extract_workspace_from_endpoint",
                return_value="https://example.com",
            ),
            patch(
                "src.services.llm.manager.DatabricksURLUtils.construct_embeddings_url",
                return_value=("https://example.com/api", None),
            ) as mock_emb_url,
            patch(
                "src.utils.aiohttp_session.shared_client_session",
                return_value=mock_session_ctx,
            ),
            patch("aiohttp.ClientTimeout", return_value=MagicMock()),
        ):
            # Use a model without databricks/ prefix
            await LLMManager.get_embedding("test text", model="databricks-gte-large-en")

        # Should have called construct_embeddings_url with the prefixed model
        assert mock_emb_url.called
        call_args = mock_emb_url.call_args[0]
        assert "databricks/databricks-gte-large-en" in call_args[1]
