"""AgentBricksRepository: querying an endpoint and executing a query."""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.repositories.agentbricks_repository import AgentBricksRepository
from src.schemas.agentbricks import (
    AgentBricksExecutionRequest,
    AgentBricksMessage,
    AgentBricksQueryRequest,
    AgentBricksQueryResponse,
    AgentBricksQueryStatus,
)


class TestQueryEndpoint:
    """Tests for query_endpoint method."""

    @pytest.fixture
    def repo(self):
        """Create a repository instance."""
        return AgentBricksRepository()

    @pytest.mark.asyncio
    async def test_query_endpoint_success(self, repo):
        """Test successful endpoint query."""
        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_response.json.return_value = {
            "choices": [{"message": {"content": "Hello! How can I help?"}}]
        }
        mock_response.raise_for_status = MagicMock()

        with patch.object(
            repo, "_get_auth_headers", new_callable=AsyncMock
        ) as mock_auth:
            mock_auth.return_value = ({"Authorization": "Bearer token"}, None)

            with patch.object(repo, "_make_url", new_callable=AsyncMock) as mock_url:
                mock_url.return_value = "https://workspace.databricks.com/serving-endpoints/test/invocations"

                with patch.object(
                    repo._client,
                    "post",
                    new_callable=AsyncMock,
                    return_value=mock_response,
                ):
                    messages = [AgentBricksMessage(role="user", content="Hello")]
                    request = AgentBricksQueryRequest(
                        endpoint_name="test-endpoint", messages=messages
                    )
                    result = await repo.query_endpoint(request)

                    assert result.status == "SUCCESS"
                    assert "Hello" in result.response

    @pytest.mark.asyncio
    async def test_query_endpoint_auth_failure(self, repo):
        """Test query when auth fails."""
        with patch.object(
            repo, "_get_auth_headers", new_callable=AsyncMock
        ) as mock_auth:
            mock_auth.return_value = (None, "Auth failed")

            messages = [AgentBricksMessage(role="user", content="Hello")]
            request = AgentBricksQueryRequest(
                endpoint_name="test-endpoint", messages=messages
            )
            result = await repo.query_endpoint(request)

            assert result.status == "FAILED"
            assert "Authentication failed" in result.error

    @pytest.mark.asyncio
    async def test_query_endpoint_http_error(self, repo):
        """Test query with HTTP error response."""
        mock_response = MagicMock()
        mock_response.status_code = 500
        mock_response.text = "Internal Server Error"

        with patch.object(
            repo, "_get_auth_headers", new_callable=AsyncMock
        ) as mock_auth:
            mock_auth.return_value = ({"Authorization": "Bearer token"}, None)

            with patch.object(repo, "_make_url", new_callable=AsyncMock) as mock_url:
                mock_url.return_value = "https://workspace.databricks.com/test"

                with patch.object(
                    repo._client,
                    "post",
                    new_callable=AsyncMock,
                    return_value=mock_response,
                ):
                    messages = [AgentBricksMessage(role="user", content="Hello")]
                    request = AgentBricksQueryRequest(
                        endpoint_name="test-endpoint", messages=messages
                    )
                    result = await repo.query_endpoint(request)

                    assert result.status == "FAILED"
                    assert "500" in result.error

    @pytest.mark.asyncio
    async def test_query_endpoint_predictions_format(self, repo):
        """Test parsing predictions format response."""
        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_response.json.return_value = {"predictions": ["This is the prediction"]}
        mock_response.raise_for_status = MagicMock()

        with patch.object(
            repo, "_get_auth_headers", new_callable=AsyncMock
        ) as mock_auth:
            mock_auth.return_value = ({"Authorization": "Bearer token"}, None)

            with patch.object(repo, "_make_url", new_callable=AsyncMock) as mock_url:
                mock_url.return_value = "https://workspace.databricks.com/test"

                with patch.object(
                    repo._client,
                    "post",
                    new_callable=AsyncMock,
                    return_value=mock_response,
                ):
                    messages = [AgentBricksMessage(role="user", content="Hello")]
                    request = AgentBricksQueryRequest(
                        endpoint_name="test-endpoint", messages=messages
                    )
                    result = await repo.query_endpoint(request)

                    assert result.status == "SUCCESS"
                    assert "prediction" in result.response

    @pytest.mark.asyncio
    async def test_query_endpoint_with_custom_inputs(self, repo):
        """Test query with custom_inputs in payload (line 354)."""
        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_response.json.return_value = {
            "choices": [{"message": {"content": "Custom response"}}]
        }
        mock_response.raise_for_status = MagicMock()

        with patch.object(
            repo, "_get_auth_headers", new_callable=AsyncMock
        ) as mock_auth:
            mock_auth.return_value = ({"Authorization": "Bearer token"}, None)

            with patch.object(repo, "_make_url", new_callable=AsyncMock) as mock_url:
                mock_url.return_value = "https://workspace.databricks.com/test"

                with patch.object(
                    repo._client,
                    "post",
                    new_callable=AsyncMock,
                    return_value=mock_response,
                ) as mock_post:
                    messages = [AgentBricksMessage(role="user", content="Hello")]
                    request = AgentBricksQueryRequest(
                        endpoint_name="test-endpoint",
                        messages=messages,
                        custom_inputs={"temperature": 0.5, "max_tokens": 100},
                    )
                    result = await repo.query_endpoint(request)

                    assert result.status == "SUCCESS"
                    # Verify the payload included custom_inputs
                    call_kwargs = mock_post.call_args
                    payload = call_kwargs.kwargs.get("json") or call_kwargs[1].get(
                        "json"
                    )
                    assert "temperature" in payload
                    assert payload["temperature"] == 0.5

    @pytest.mark.asyncio
    async def test_query_endpoint_with_stream_flag(self, repo):
        """Test query with stream=True adds stream to payload (line 358)."""
        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_response.json.return_value = {
            "choices": [{"message": {"content": "Streamed response"}}]
        }
        mock_response.raise_for_status = MagicMock()

        with patch.object(
            repo, "_get_auth_headers", new_callable=AsyncMock
        ) as mock_auth:
            mock_auth.return_value = ({"Authorization": "Bearer token"}, None)

            with patch.object(repo, "_make_url", new_callable=AsyncMock) as mock_url:
                mock_url.return_value = "https://workspace.databricks.com/test"

                with patch.object(
                    repo._client,
                    "post",
                    new_callable=AsyncMock,
                    return_value=mock_response,
                ) as mock_post:
                    messages = [AgentBricksMessage(role="user", content="Hello")]
                    request = AgentBricksQueryRequest(
                        endpoint_name="test-endpoint", messages=messages, stream=True
                    )
                    result = await repo.query_endpoint(request)

                    assert result.status == "SUCCESS"
                    # Verify the payload included stream flag
                    call_kwargs = mock_post.call_args
                    payload = call_kwargs.kwargs.get("json") or call_kwargs[1].get(
                        "json"
                    )
                    assert payload.get("stream") is True

    @pytest.mark.asyncio
    async def test_query_endpoint_direct_response_format(self, repo):
        """Test parsing direct 'response' field format (line 393)."""
        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_response.json.return_value = {"response": "Direct response content"}
        mock_response.raise_for_status = MagicMock()

        with patch.object(
            repo, "_get_auth_headers", new_callable=AsyncMock
        ) as mock_auth:
            mock_auth.return_value = ({"Authorization": "Bearer token"}, None)

            with patch.object(repo, "_make_url", new_callable=AsyncMock) as mock_url:
                mock_url.return_value = "https://workspace.databricks.com/test"

                with patch.object(
                    repo._client,
                    "post",
                    new_callable=AsyncMock,
                    return_value=mock_response,
                ):
                    messages = [AgentBricksMessage(role="user", content="Hello")]
                    request = AgentBricksQueryRequest(
                        endpoint_name="test-endpoint", messages=messages
                    )
                    result = await repo.query_endpoint(request)

                    assert result.status == "SUCCESS"
                    assert result.response == "Direct response content"

    @pytest.mark.asyncio
    async def test_query_endpoint_string_result(self, repo):
        """Test parsing when result is a plain string (line 405-406)."""
        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_response.json.return_value = "Plain string response"
        mock_response.raise_for_status = MagicMock()

        with patch.object(
            repo, "_get_auth_headers", new_callable=AsyncMock
        ) as mock_auth:
            mock_auth.return_value = ({"Authorization": "Bearer token"}, None)

            with patch.object(repo, "_make_url", new_callable=AsyncMock) as mock_url:
                mock_url.return_value = "https://workspace.databricks.com/test"

                with patch.object(
                    repo._client,
                    "post",
                    new_callable=AsyncMock,
                    return_value=mock_response,
                ):
                    messages = [AgentBricksMessage(role="user", content="Hello")]
                    request = AgentBricksQueryRequest(
                        endpoint_name="test-endpoint", messages=messages
                    )
                    result = await repo.query_endpoint(request)

                    assert result.status == "SUCCESS"
                    assert result.response == "Plain string response"

    @pytest.mark.asyncio
    async def test_query_endpoint_with_usage_info(self, repo):
        """Test extraction of usage information from response (line 403)."""
        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_response.json.return_value = {
            "choices": [{"message": {"content": "Response with usage"}}],
            "usage": {"prompt_tokens": 10, "completion_tokens": 20, "total_tokens": 30},
        }
        mock_response.raise_for_status = MagicMock()

        with patch.object(
            repo, "_get_auth_headers", new_callable=AsyncMock
        ) as mock_auth:
            mock_auth.return_value = ({"Authorization": "Bearer token"}, None)

            with patch.object(repo, "_make_url", new_callable=AsyncMock) as mock_url:
                mock_url.return_value = "https://workspace.databricks.com/test"

                with patch.object(
                    repo._client,
                    "post",
                    new_callable=AsyncMock,
                    return_value=mock_response,
                ):
                    messages = [AgentBricksMessage(role="user", content="Hello")]
                    request = AgentBricksQueryRequest(
                        endpoint_name="test-endpoint", messages=messages
                    )
                    result = await repo.query_endpoint(request)

                    assert result.status == "SUCCESS"
                    assert result.usage is not None
                    assert result.usage["total_tokens"] == 30

    @pytest.mark.asyncio
    async def test_query_endpoint_with_trace_info(self, repo):
        """Test extraction of trace info when return_trace is True (line 411)."""
        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_response.json.return_value = {
            "choices": [{"message": {"content": "Response with trace"}}],
            "trace": {"steps": ["step1", "step2"]},
        }
        mock_response.raise_for_status = MagicMock()

        with patch.object(
            repo, "_get_auth_headers", new_callable=AsyncMock
        ) as mock_auth:
            mock_auth.return_value = ({"Authorization": "Bearer token"}, None)

            with patch.object(repo, "_make_url", new_callable=AsyncMock) as mock_url:
                mock_url.return_value = "https://workspace.databricks.com/test"

                with patch.object(
                    repo._client,
                    "post",
                    new_callable=AsyncMock,
                    return_value=mock_response,
                ):
                    messages = [AgentBricksMessage(role="user", content="Hello")]
                    request = AgentBricksQueryRequest(
                        endpoint_name="test-endpoint",
                        messages=messages,
                        return_trace=True,
                    )
                    result = await repo.query_endpoint(request)

                    assert result.status == "SUCCESS"
                    assert result.trace is not None
                    assert result.trace["steps"] == ["step1", "step2"]

    @pytest.mark.asyncio
    async def test_query_endpoint_with_metadata_as_trace(self, repo):
        """Test extraction of metadata as trace fallback (line 411)."""
        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_response.json.return_value = {
            "choices": [{"message": {"content": "Response with metadata"}}],
            "metadata": {"run_id": "abc123"},
        }
        mock_response.raise_for_status = MagicMock()

        with patch.object(
            repo, "_get_auth_headers", new_callable=AsyncMock
        ) as mock_auth:
            mock_auth.return_value = ({"Authorization": "Bearer token"}, None)

            with patch.object(repo, "_make_url", new_callable=AsyncMock) as mock_url:
                mock_url.return_value = "https://workspace.databricks.com/test"

                with patch.object(
                    repo._client,
                    "post",
                    new_callable=AsyncMock,
                    return_value=mock_response,
                ):
                    messages = [AgentBricksMessage(role="user", content="Hello")]
                    request = AgentBricksQueryRequest(
                        endpoint_name="test-endpoint",
                        messages=messages,
                        return_trace=True,
                    )
                    result = await repo.query_endpoint(request)

                    assert result.status == "SUCCESS"
                    assert result.trace is not None
                    assert result.trace["run_id"] == "abc123"

    @pytest.mark.asyncio
    async def test_query_endpoint_exception_handling(self, repo):
        """Test exception handling in query_endpoint (lines 422-424)."""
        with patch.object(
            repo, "_get_auth_headers", new_callable=AsyncMock
        ) as mock_auth:
            mock_auth.side_effect = Exception("Unexpected connection error")

            messages = [AgentBricksMessage(role="user", content="Hello")]
            request = AgentBricksQueryRequest(
                endpoint_name="test-endpoint", messages=messages
            )
            result = await repo.query_endpoint(request)

            assert result.status == "FAILED"
            assert "Unexpected connection error" in result.error

    @pytest.mark.asyncio
    async def test_query_endpoint_trace_not_returned_when_not_requested(self, repo):
        """Test that trace is None when return_trace is False even if result has trace."""
        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_response.json.return_value = {
            "choices": [{"message": {"content": "Response"}}],
            "trace": {"steps": ["step1"]},
            "usage": {"total_tokens": 5},
        }
        mock_response.raise_for_status = MagicMock()

        with patch.object(
            repo, "_get_auth_headers", new_callable=AsyncMock
        ) as mock_auth:
            mock_auth.return_value = ({"Authorization": "Bearer token"}, None)

            with patch.object(repo, "_make_url", new_callable=AsyncMock) as mock_url:
                mock_url.return_value = "https://workspace.databricks.com/test"

                with patch.object(
                    repo._client,
                    "post",
                    new_callable=AsyncMock,
                    return_value=mock_response,
                ):
                    messages = [AgentBricksMessage(role="user", content="Hello")]
                    request = AgentBricksQueryRequest(
                        endpoint_name="test-endpoint",
                        messages=messages,
                        return_trace=False,
                    )
                    result = await repo.query_endpoint(request)

                    assert result.status == "SUCCESS"
                    # trace should not be populated when return_trace=False
                    assert result.trace is None
                    # but usage should still be there
                    assert result.usage is not None


class TestExecuteQuery:
    """Tests for execute_query method."""

    @pytest.fixture
    def repo(self):
        """Create a repository instance."""
        return AgentBricksRepository()

    @pytest.mark.asyncio
    async def test_execute_query_success(self, repo):
        """Test successful query execution."""
        mock_query_response = AgentBricksQueryResponse(
            response="Answer to your question", status=AgentBricksQueryStatus.SUCCESS
        )

        with patch.object(repo, "query_endpoint", new_callable=AsyncMock) as mock_query:
            mock_query.return_value = mock_query_response

            request = AgentBricksExecutionRequest(
                endpoint_name="test-endpoint", question="What is the answer?"
            )
            result = await repo.execute_query(request)

            assert result.status == "SUCCESS"
            assert result.result == "Answer to your question"

    @pytest.mark.asyncio
    async def test_execute_query_failure(self, repo):
        """Test query execution failure."""
        mock_query_response = AgentBricksQueryResponse(
            response="", status=AgentBricksQueryStatus.FAILED, error="Query failed"
        )

        with patch.object(repo, "query_endpoint", new_callable=AsyncMock) as mock_query:
            mock_query.return_value = mock_query_response

            request = AgentBricksExecutionRequest(
                endpoint_name="test-endpoint", question="Hello"
            )
            result = await repo.execute_query(request)

            assert result.status == "FAILED"
            assert result.error == "Query failed"

    @pytest.mark.asyncio
    async def test_execute_query_exception(self, repo):
        """Test handling exceptions in execute."""
        with patch.object(repo, "query_endpoint", new_callable=AsyncMock) as mock_query:
            mock_query.side_effect = Exception("Network error")

            request = AgentBricksExecutionRequest(
                endpoint_name="test-endpoint", question="Hello"
            )
            result = await repo.execute_query(request)

            assert result.status == "FAILED"
            assert "Network error" in result.error
