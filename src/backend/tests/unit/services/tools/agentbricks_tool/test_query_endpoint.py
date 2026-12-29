"""AgentBricksTool querying its serving endpoint: payloads, responses and errors."""

import asyncio
from unittest.mock import AsyncMock, MagicMock, patch

import aiohttp
import pytest

from src.services.tools.agentbricks_tool import AgentBricksTool


class TestAgentBricksToolQueryEndpoint:
    """Test cases for _query_agentbricks_endpoint method."""

    @pytest.fixture
    def tool_with_endpoint(self):
        """Create a tool with endpoint configured."""
        return AgentBricksTool(
            tool_config={"endpointName": "test-agent"}, user_token="test-token"
        )

    @pytest.mark.asyncio
    async def test_query_endpoint_success(self, tool_with_endpoint):
        """Test successful query to AgentBricks endpoint."""
        mock_response = MagicMock()
        mock_response.status = 200
        mock_response.json = AsyncMock(
            return_value={"choices": [{"message": {"content": "This is the response"}}]}
        )

        with patch.object(
            tool_with_endpoint,
            "_get_workspace_url",
            return_value="https://workspace.databricks.com",
        ):
            with patch.object(
                tool_with_endpoint,
                "_get_auth_headers",
                return_value={"Authorization": "Bearer test"},
            ):
                with patch("aiohttp.ClientSession") as mock_session_class:
                    mock_session = MagicMock()
                    mock_session_class.return_value.__aenter__ = AsyncMock(
                        return_value=mock_session
                    )
                    mock_session_class.return_value.__aexit__ = AsyncMock(
                        return_value=None
                    )

                    mock_post_context = MagicMock()
                    mock_post_context.__aenter__ = AsyncMock(return_value=mock_response)
                    mock_post_context.__aexit__ = AsyncMock(return_value=None)
                    mock_session.post.return_value = mock_post_context

                    result = await tool_with_endpoint._query_agentbricks_endpoint(
                        "Test question"
                    )

        assert result == "This is the response"

    @pytest.mark.asyncio
    async def test_query_endpoint_no_endpoint_configured(self):
        """Test query returns error when endpoint not configured."""
        tool = AgentBricksTool()  # No endpoint

        # The method returns an error string rather than raising an exception
        result = await tool._query_agentbricks_endpoint("Test question")
        assert "Error" in result or "endpoint name is required" in result

    @pytest.mark.asyncio
    async def test_query_endpoint_no_auth_headers(self, tool_with_endpoint):
        """Test query returns error when no auth headers available."""
        with patch.object(
            tool_with_endpoint,
            "_get_workspace_url",
            new_callable=AsyncMock,
            return_value="https://workspace.databricks.com",
        ):
            with patch.object(
                tool_with_endpoint,
                "_get_auth_headers",
                new_callable=AsyncMock,
                return_value=None,
            ):
                # The method returns an error string rather than raising an exception
                result = await tool_with_endpoint._query_agentbricks_endpoint(
                    "Test question"
                )
                assert "Error" in result or "No authentication headers" in result

    @pytest.mark.asyncio
    async def test_query_endpoint_response_format(self, tool_with_endpoint):
        """Test query handles different response formats."""
        # Test direct response field
        mock_response = MagicMock()
        mock_response.status = 200
        mock_response.json = AsyncMock(return_value={"response": "Direct response"})

        with patch.object(
            tool_with_endpoint,
            "_get_workspace_url",
            return_value="https://workspace.databricks.com",
        ):
            with patch.object(
                tool_with_endpoint,
                "_get_auth_headers",
                return_value={"Authorization": "Bearer test"},
            ):
                with patch("aiohttp.ClientSession") as mock_session_class:
                    mock_session = MagicMock()
                    mock_session_class.return_value.__aenter__ = AsyncMock(
                        return_value=mock_session
                    )
                    mock_session_class.return_value.__aexit__ = AsyncMock(
                        return_value=None
                    )

                    mock_post_context = MagicMock()
                    mock_post_context.__aenter__ = AsyncMock(return_value=mock_response)
                    mock_post_context.__aexit__ = AsyncMock(return_value=None)
                    mock_session.post.return_value = mock_post_context

                    result = await tool_with_endpoint._query_agentbricks_endpoint(
                        "Test question"
                    )

        assert result == "Direct response"

    @pytest.mark.asyncio
    async def test_query_endpoint_predictions_format(self, tool_with_endpoint):
        """Test query handles predictions format."""
        mock_response = MagicMock()
        mock_response.status = 200
        mock_response.json = AsyncMock(
            return_value={"predictions": ["Prediction result"]}
        )

        with patch.object(
            tool_with_endpoint,
            "_get_workspace_url",
            return_value="https://workspace.databricks.com",
        ):
            with patch.object(
                tool_with_endpoint,
                "_get_auth_headers",
                return_value={"Authorization": "Bearer test"},
            ):
                with patch("aiohttp.ClientSession") as mock_session_class:
                    mock_session = MagicMock()
                    mock_session_class.return_value.__aenter__ = AsyncMock(
                        return_value=mock_session
                    )
                    mock_session_class.return_value.__aexit__ = AsyncMock(
                        return_value=None
                    )

                    mock_post_context = MagicMock()
                    mock_post_context.__aenter__ = AsyncMock(return_value=mock_response)
                    mock_post_context.__aexit__ = AsyncMock(return_value=None)
                    mock_session.post.return_value = mock_post_context

                    result = await tool_with_endpoint._query_agentbricks_endpoint(
                        "Test question"
                    )

        assert result == "Prediction result"

    @pytest.mark.asyncio
    async def test_query_endpoint_responses_api_format(self, tool_with_endpoint):
        """Mosaic AI Agent Bricks agents reply in the Responses API shape
        ({"object":"response","output":[...]}). The tool must extract the LAST
        assistant message text — NOT str() the whole envelope (which leaked the
        raw {'object': 'response', ...} repr into the chat)."""
        mock_response = MagicMock()
        mock_response.status = 200
        mock_response.json = AsyncMock(
            return_value={
                "object": "response",
                "status": "completed",
                "output": [
                    {
                        "type": "message",
                        "role": "assistant",
                        "content": [
                            {"type": "output_text", "text": "I'll search your inbox."}
                        ],
                    },
                    {
                        "type": "function_call",
                        "call_id": "c1",
                        "name": "gmail_search",
                        "arguments": "{}",
                    },
                    {
                        "type": "function_call_output",
                        "call_id": "c1",
                        "output": "{...}",
                    },
                    {
                        "type": "message",
                        "role": "assistant",
                        "content": [
                            {
                                "type": "output_text",
                                "text": "# Email Digest\n2 emails today.",
                            }
                        ],
                    },
                ],
            }
        )

        with patch.object(
            tool_with_endpoint,
            "_get_workspace_url",
            return_value="https://workspace.databricks.com",
        ):
            with patch.object(
                tool_with_endpoint,
                "_get_auth_headers",
                return_value={"Authorization": "Bearer test"},
            ):
                with patch("aiohttp.ClientSession") as mock_session_class:
                    mock_session = MagicMock()
                    mock_session_class.return_value.__aenter__ = AsyncMock(
                        return_value=mock_session
                    )
                    mock_session_class.return_value.__aexit__ = AsyncMock(
                        return_value=None
                    )

                    mock_post_context = MagicMock()
                    mock_post_context.__aenter__ = AsyncMock(return_value=mock_response)
                    mock_post_context.__aexit__ = AsyncMock(return_value=None)
                    mock_session.post.return_value = mock_post_context

                    result = await tool_with_endpoint._query_agentbricks_endpoint(
                        "Test question"
                    )

        # The final assistant message wins; commentary + tool items are dropped.
        assert result == "# Email Digest\n2 emails today."
        # And the raw envelope never leaks into the answer.
        assert "'object'" not in result
        assert "function_call" not in result

    @pytest.mark.asyncio
    async def test_query_endpoint_responses_api_no_text(self, tool_with_endpoint):
        """A Responses envelope with only tool calls (no assistant text) returns a
        concise note, never the raw repr."""
        mock_response = MagicMock()
        mock_response.status = 200
        mock_response.json = AsyncMock(
            return_value={
                "object": "response",
                "status": "incomplete",
                "output": [
                    {
                        "type": "function_call",
                        "call_id": "c1",
                        "name": "gmail_search",
                        "arguments": "{}",
                    },
                ],
            }
        )

        with patch.object(
            tool_with_endpoint,
            "_get_workspace_url",
            return_value="https://workspace.databricks.com",
        ):
            with patch.object(
                tool_with_endpoint,
                "_get_auth_headers",
                return_value={"Authorization": "Bearer test"},
            ):
                with patch("aiohttp.ClientSession") as mock_session_class:
                    mock_session = MagicMock()
                    mock_session_class.return_value.__aenter__ = AsyncMock(
                        return_value=mock_session
                    )
                    mock_session_class.return_value.__aexit__ = AsyncMock(
                        return_value=None
                    )

                    mock_post_context = MagicMock()
                    mock_post_context.__aenter__ = AsyncMock(return_value=mock_response)
                    mock_post_context.__aexit__ = AsyncMock(return_value=None)
                    mock_session.post.return_value = mock_post_context

                    result = await tool_with_endpoint._query_agentbricks_endpoint(
                        "Test question"
                    )

        assert "no text answer" in result
        assert "incomplete" in result
        assert "'object'" not in result

    @pytest.mark.asyncio
    async def test_query_endpoint_timeout(self, tool_with_endpoint):
        """Test query handles timeout error."""
        with patch.object(
            tool_with_endpoint,
            "_get_workspace_url",
            return_value="https://workspace.databricks.com",
        ):
            with patch.object(
                tool_with_endpoint,
                "_get_auth_headers",
                return_value={"Authorization": "Bearer test"},
            ):
                with patch("aiohttp.ClientSession") as mock_session_class:
                    mock_session = MagicMock()
                    mock_session_class.return_value.__aenter__ = AsyncMock(
                        return_value=mock_session
                    )
                    mock_session_class.return_value.__aexit__ = AsyncMock(
                        return_value=None
                    )

                    mock_post_context = MagicMock()
                    mock_post_context.__aenter__ = AsyncMock(
                        side_effect=asyncio.TimeoutError()
                    )
                    mock_session.post.return_value = mock_post_context

                    result = await tool_with_endpoint._query_agentbricks_endpoint(
                        "Test question"
                    )

        assert "timed out" in result.lower()

    @pytest.mark.asyncio
    async def test_query_endpoint_connection_error(self, tool_with_endpoint):
        """Test query handles connection error."""
        with patch.object(
            tool_with_endpoint,
            "_get_workspace_url",
            return_value="https://workspace.databricks.com",
        ):
            with patch.object(
                tool_with_endpoint,
                "_get_auth_headers",
                return_value={"Authorization": "Bearer test"},
            ):
                with patch("aiohttp.ClientSession") as mock_session_class:
                    mock_session = MagicMock()
                    mock_session_class.return_value.__aenter__ = AsyncMock(
                        return_value=mock_session
                    )
                    mock_session_class.return_value.__aexit__ = AsyncMock(
                        return_value=None
                    )

                    mock_post_context = MagicMock()
                    mock_post_context.__aenter__ = AsyncMock(
                        side_effect=aiohttp.ClientConnectionError("Connection failed")
                    )
                    mock_session.post.return_value = mock_post_context

                    result = await tool_with_endpoint._query_agentbricks_endpoint(
                        "Test question"
                    )

        assert "Error connecting" in result

    @pytest.mark.asyncio
    async def test_query_endpoint_http_error(self, tool_with_endpoint):
        """Test query handles HTTP error."""
        mock_response = MagicMock()
        mock_response.status = 401
        mock_response.text = AsyncMock(return_value="Unauthorized")

        with patch.object(
            tool_with_endpoint,
            "_get_workspace_url",
            return_value="https://workspace.databricks.com",
        ):
            with patch.object(
                tool_with_endpoint,
                "_get_auth_headers",
                return_value={"Authorization": "Bearer test"},
            ):
                with patch("aiohttp.ClientSession") as mock_session_class:
                    mock_session = MagicMock()
                    mock_session_class.return_value.__aenter__ = AsyncMock(
                        return_value=mock_session
                    )
                    mock_session_class.return_value.__aexit__ = AsyncMock(
                        return_value=None
                    )

                    mock_post_context = MagicMock()
                    mock_post_context.__aenter__ = AsyncMock(return_value=mock_response)
                    mock_post_context.__aexit__ = AsyncMock(return_value=None)
                    mock_session.post.return_value = mock_post_context

                    result = await tool_with_endpoint._query_agentbricks_endpoint(
                        "Test question"
                    )

        assert "HTTP 401" in result
