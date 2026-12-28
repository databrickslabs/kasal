"""LLMManager.get_embedding for Ollama, Google and OpenAI."""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.services.llm import embeddings as _embeddings
from src.services.llm.manager import LLMManager

from .support import make_aiohttp_session_mock


class TestGetEmbeddingOllama:
    """Test Ollama embedding path (lines 574-600)."""

    def setup_method(self):
        _embeddings._embedding_failures.clear()

    def teardown_method(self):
        _embeddings._embedding_failures.clear()

    @pytest.mark.asyncio
    async def test_ollama_non_200_returns_none(self):
        """Returns None when Ollama returns non-200 status."""
        embedder_config = {"provider": "ollama", "config": {"model": "nomic-embed"}}
        mock_session_ctx, _, _ = make_aiohttp_session_mock(500, text_data="error")

        with patch(
            "src.utils.aiohttp_session.shared_client_session",
            return_value=mock_session_ctx,
        ):
            result = await LLMManager.get_embedding(
                "test text", embedder_config=embedder_config
            )
        assert result is None

    @pytest.mark.asyncio
    async def test_ollama_empty_embeddings_returns_none(self):
        """Returns None when Ollama returns empty embeddings list."""
        embedder_config = {"provider": "ollama", "config": {"model": "nomic-embed"}}
        mock_session_ctx, _, _ = make_aiohttp_session_mock(200, {"embeddings": []})

        with patch(
            "src.utils.aiohttp_session.shared_client_session",
            return_value=mock_session_ctx,
        ):
            result = await LLMManager.get_embedding(
                "test text", embedder_config=embedder_config
            )
        assert result is None

    @pytest.mark.asyncio
    async def test_ollama_success_resets_circuit_breaker(self):
        """Successful Ollama call resets the circuit breaker."""
        embedder_config = {"provider": "ollama", "config": {"model": "nomic-embed"}}
        _embeddings._embedding_failures["ollama"] = {"count": 2, "last_failure": 0}
        mock_session_ctx, _, _ = make_aiohttp_session_mock(
            200, {"embeddings": [[0.1, 0.2]]}
        )

        with patch(
            "src.utils.aiohttp_session.shared_client_session",
            return_value=mock_session_ctx,
        ):
            result = await LLMManager.get_embedding(
                "test text", embedder_config=embedder_config
            )

        assert result == [0.1, 0.2]
        assert _embeddings._embedding_failures.get("ollama", {}).get("count", 0) == 0


class TestGetEmbeddingGoogle:
    """Test Google embedding path (lines 602-633)."""

    def setup_method(self):
        _embeddings._embedding_failures.clear()

    def teardown_method(self):
        _embeddings._embedding_failures.clear()

    @pytest.mark.asyncio
    async def test_google_no_api_key_returns_none(self):
        """Returns None when Google API key is not available."""
        embedder_config = {
            "provider": "google",
            "config": {"model": "text-embedding-004"},
        }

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
                return_value=None,
            ),
        ):
            result = await LLMManager.get_embedding(
                "test text", embedder_config=embedder_config
            )
        assert result is None

    @pytest.mark.asyncio
    async def test_google_non_200_returns_none(self):
        """Returns None when Google API returns non-200 status."""
        embedder_config = {
            "provider": "google",
            "config": {"model": "text-embedding-004"},
        }
        mock_session_ctx, _, _ = make_aiohttp_session_mock(403, text_data="forbidden")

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
                return_value="key",
            ),
            patch(
                "src.utils.aiohttp_session.shared_client_session",
                return_value=mock_session_ctx,
            ),
        ):
            result = await LLMManager.get_embedding(
                "test text", embedder_config=embedder_config
            )
        assert result is None

    @pytest.mark.asyncio
    async def test_google_empty_embedding_returns_none(self):
        """Returns None when Google response has no embedding values."""
        embedder_config = {
            "provider": "google",
            "config": {"model": "text-embedding-004"},
        }
        mock_session_ctx, _, _ = make_aiohttp_session_mock(
            200, {"embedding": {"values": []}}
        )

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
                return_value="key",
            ),
            patch(
                "src.utils.aiohttp_session.shared_client_session",
                return_value=mock_session_ctx,
            ),
        ):
            result = await LLMManager.get_embedding(
                "test text", embedder_config=embedder_config
            )
        assert result is None

    @pytest.mark.asyncio
    async def test_google_resets_circuit_breaker_on_success(self):
        """Successful Google call resets circuit breaker."""
        embedder_config = {
            "provider": "google",
            "config": {"model": "text-embedding-004"},
        }
        _embeddings._embedding_failures["google"] = {"count": 2, "last_failure": 0}

        mock_session_ctx, _, _ = make_aiohttp_session_mock(
            200, {"embedding": {"values": [0.1, 0.2]}}
        )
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
                return_value="key",
            ),
            patch(
                "src.utils.aiohttp_session.shared_client_session",
                return_value=mock_session_ctx,
            ),
        ):
            result = await LLMManager.get_embedding(
                "test text", embedder_config=embedder_config
            )
        assert result == [0.1, 0.2]
        assert _embeddings._embedding_failures.get("google", {}).get("count", 0) == 0


class TestGetEmbeddingOpenAI:
    """Test OpenAI embedding path (lines 635-665)."""

    def setup_method(self):
        _embeddings._embedding_failures.clear()

    def teardown_method(self):
        _embeddings._embedding_failures.clear()

    @pytest.mark.asyncio
    async def test_openai_no_api_key_returns_none(self):
        """Returns None when OpenAI API key not available."""
        embedder_config = {
            "provider": "openai",
            "config": {"model": "text-embedding-ada-002"},
        }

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
                return_value=None,
            ),
        ):
            result = await LLMManager.get_embedding(
                "test text", embedder_config=embedder_config
            )
        assert result is None

    @pytest.mark.asyncio
    async def test_openai_non_200_returns_none(self):
        """Returns None when OpenAI API returns non-200 status."""
        embedder_config = {
            "provider": "openai",
            "config": {"model": "text-embedding-ada-002"},
        }
        mock_session_ctx, _, _ = make_aiohttp_session_mock(
            429, text_data="rate limited"
        )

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
        assert result is None

    @pytest.mark.asyncio
    async def test_openai_empty_data_returns_none(self):
        """Returns None when OpenAI response has empty data."""
        embedder_config = {
            "provider": "openai",
            "config": {"model": "text-embedding-ada-002"},
        }
        mock_session_ctx, _, _ = make_aiohttp_session_mock(200, {"data": []})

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
        assert result is None

    @pytest.mark.asyncio
    async def test_circuit_breaker_trips_after_failures(self):
        """Circuit breaker trips after _embedding_failure_threshold failures."""
        embedder_config = {
            "provider": "openai",
            "config": {"model": "text-embedding-ada-002"},
        }
        _embeddings._embedding_failures.clear()

        mock_ctx = MagicMock()
        mock_ctx.primary_group_id = "group-1"

        # Force 3 failures (threshold)
        with (
            patch(
                "src.utils.user_context.UserContext.get_group_context",
                return_value=mock_ctx,
            ),
            patch(
                "src.services.llm.manager.ApiKeysService.get_provider_api_key",
                new_callable=AsyncMock,
                side_effect=RuntimeError("API error"),
            ),
        ):
            for _ in range(_embeddings._EMBEDDING_FAILURE_THRESHOLD):
                await LLMManager.get_embedding(
                    "test text", embedder_config=embedder_config
                )

        assert (
            _embeddings._embedding_failures["openai"]["count"]
            >= _embeddings._EMBEDDING_FAILURE_THRESHOLD
        )
