"""AgentBricksTool._run, including trace output and custom inputs."""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.services.tools.agentbricks_tool import AgentBricksTool


class TestAgentBricksToolRun:
    """Test cases for _run and _run_async methods."""

    @pytest.fixture
    def tool_with_endpoint(self):
        """Create a tool with endpoint configured."""
        return AgentBricksTool(
            tool_config={"endpointName": "test-agent"}, user_token="test-token"
        )

    @pytest.mark.asyncio
    async def test_run_async_success(self, tool_with_endpoint):
        """Test successful async run."""
        with patch.object(
            tool_with_endpoint,
            "_query_agentbricks_endpoint",
            return_value="Success response",
        ):
            result = await tool_with_endpoint._run_async("Test question")

        assert result == "Success response"

    @pytest.mark.asyncio
    async def test_run_async_no_endpoint(self):
        """Test async run without endpoint configured."""
        tool = AgentBricksTool()  # No endpoint

        result = await tool._run_async("Test question")

        assert "ERROR" in result
        assert "endpoint name is not configured" in result

    @pytest.mark.asyncio
    async def test_run_async_empty_question(self, tool_with_endpoint):
        """Test async run with empty question."""
        result = await tool_with_endpoint._run_async("")

        assert "provide a specific question" in result.lower()

    @pytest.mark.asyncio
    async def test_run_async_none_question(self, tool_with_endpoint):
        """Test async run with 'None' as question."""
        result = await tool_with_endpoint._run_async("None")

        assert "provide a specific question" in result.lower()

    @pytest.mark.asyncio
    async def test_run_async_exception_handling(self, tool_with_endpoint):
        """Test async run handles exceptions."""
        with patch.object(
            tool_with_endpoint,
            "_query_agentbricks_endpoint",
            side_effect=Exception("Unexpected error"),
        ):
            result = await tool_with_endpoint._run_async("Test question")

        assert "Error using AgentBricks" in result
        assert "Unexpected error" in result

    def test_run_sync_wrapper(self, tool_with_endpoint):
        """Test synchronous _run wrapper."""
        with patch.object(
            tool_with_endpoint, "_run_async", new_callable=AsyncMock
        ) as mock_async:
            mock_async.return_value = "Sync result"

            result = tool_with_endpoint._run("Test question")

        assert result == "Sync result"


class TestAgentBricksToolWithTrace:
    """Test cases for trace functionality."""

    @pytest.mark.asyncio
    async def test_query_with_trace_enabled(self):
        """Test query includes trace when enabled."""
        tool = AgentBricksTool(
            tool_config={"endpointName": "test-agent", "return_trace": True},
            user_token="test-token",
        )

        mock_response = MagicMock()
        mock_response.status = 200
        mock_response.json = AsyncMock(
            return_value={
                "choices": [{"message": {"content": "Response"}}],
                "trace": {"steps": ["step1", "step2"]},
            }
        )

        with patch.object(
            tool, "_get_workspace_url", return_value="https://workspace.databricks.com"
        ):
            with patch.object(
                tool, "_get_auth_headers", return_value={"Authorization": "Bearer test"}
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

                    result = await tool._query_agentbricks_endpoint("Test question")

        assert "Response" in result
        assert "Trace:" in result


class TestAgentBricksToolWithCustomInputs:
    """Test cases for custom inputs functionality."""

    @pytest.mark.asyncio
    async def test_query_with_custom_inputs(self):
        """Test query includes custom inputs in payload."""
        tool = AgentBricksTool(
            tool_config={
                "endpointName": "test-agent",
                "custom_inputs": {"context": "test context", "mode": "fast"},
            },
            user_token="test-token",
        )

        captured_payload = None

        mock_response = MagicMock()
        mock_response.status = 200
        mock_response.json = AsyncMock(
            return_value={"choices": [{"message": {"content": "Response"}}]}
        )

        with patch.object(
            tool, "_get_workspace_url", return_value="https://workspace.databricks.com"
        ):
            with patch.object(
                tool, "_get_auth_headers", return_value={"Authorization": "Bearer test"}
            ):
                with patch("aiohttp.ClientSession") as mock_session_class:
                    mock_session = MagicMock()
                    mock_session_class.return_value.__aenter__ = AsyncMock(
                        return_value=mock_session
                    )
                    mock_session_class.return_value.__aexit__ = AsyncMock(
                        return_value=None
                    )

                    def capture_post(*args, **kwargs):
                        nonlocal captured_payload
                        captured_payload = kwargs.get("json")
                        mock_post_context = MagicMock()
                        mock_post_context.__aenter__ = AsyncMock(
                            return_value=mock_response
                        )
                        mock_post_context.__aexit__ = AsyncMock(return_value=None)
                        return mock_post_context

                    mock_session.post.side_effect = capture_post

                    await tool._query_agentbricks_endpoint("Test question")

        assert captured_payload is not None
        assert captured_payload.get("context") == "test context"
        assert captured_payload.get("mode") == "fast"
