"""GenieTool._run_async (space id, call limit, happy path) and the sync _run wrapper."""

from unittest.mock import AsyncMock, patch

import pytest

from src.services.tools.genie_tool import GenieTool


class TestRunAsyncNoSpaceId:
    @pytest.mark.asyncio
    async def test_returns_error_when_no_space_id(self):
        tool = GenieTool()
        result = await tool._run_async("What is revenue?")
        assert "not configured" in result.lower() or "space id" in result.lower()

    @pytest.mark.asyncio
    async def test_returns_guidance_for_empty_question(self):
        tool = GenieTool(tool_config={"spaceId": "s1"})
        result = await tool._run_async("")
        assert "GenieTool" in result or "question" in result.lower()

    @pytest.mark.asyncio
    async def test_returns_guidance_for_none_question(self):
        tool = GenieTool(tool_config={"spaceId": "s1"})
        result = await tool._run_async("none")
        assert "GenieTool" in result or "question" in result.lower()


class TestRunAsyncCallLimit:
    @pytest.mark.asyncio
    async def test_call_limit_rejection(self):
        tool = GenieTool(tool_config={"spaceId": "s1", "max_calls": 2})
        # Exhaust the limit
        tool._call_count = 2
        result = await tool._run_async("How many orders?")
        assert "maximum" in result.lower() or "limit" in result.lower()


class TestRunAsyncHappyPath:
    @pytest.mark.asyncio
    async def test_completed_with_text_attachment(self):
        tool = GenieTool(tool_config={"spaceId": "s1"}, user_token="t", group_id="g")
        tool._base_polling_delay = 1

        conv_response = {"conversation_id": "conv-1", "message_id": "msg-1"}
        status_completed = {
            "status": "COMPLETED",
            "attachments": [{"text": {"content": "Total revenue is $1M"}}],
        }

        with patch.object(
            tool,
            "_start_or_continue_conversation",
            AsyncMock(return_value=conv_response),
        ):
            with patch.object(
                tool, "_get_message_status", AsyncMock(return_value=status_completed)
            ):
                with patch.object(
                    tool, "_get_query_result", AsyncMock(return_value={})
                ):
                    with patch(
                        "src.services.tools.genie_tool.asyncio.sleep", AsyncMock()
                    ):
                        result = await tool._run_async("What is revenue?")

        assert "Total revenue is $1M" in result

    @pytest.mark.asyncio
    async def test_completed_with_query_results(self):
        tool = GenieTool(tool_config={"spaceId": "s1", "max_result_rows": 100})
        tool._base_polling_delay = 1

        conv_response = {"conversation_id": "conv-2", "message_id": "msg-2"}
        status_completed = {"status": "COMPLETED", "attachments": []}
        query_result = {
            "statement_response": {
                "result": {
                    "data_typed_array": [
                        {"values": [{"str": "row1col1"}, {"str": "row1col2"}]},
                        {"values": [{"str": "row2col1"}, {"str": "row2col2"}]},
                    ]
                }
            }
        }

        with patch.object(
            tool,
            "_start_or_continue_conversation",
            AsyncMock(return_value=conv_response),
        ):
            with patch.object(
                tool, "_get_message_status", AsyncMock(return_value=status_completed)
            ):
                with patch.object(
                    tool, "_get_query_result", AsyncMock(return_value=query_result)
                ):
                    with patch(
                        "src.services.tools.genie_tool.asyncio.sleep", AsyncMock()
                    ):
                        result = await tool._run_async("Show me data")

        assert "row1col1" in result

    @pytest.mark.asyncio
    async def test_status_failed_returns_error_message(self):
        tool = GenieTool(tool_config={"spaceId": "s1"})
        tool._base_polling_delay = 1

        conv_response = {"conversation_id": "c1", "message_id": "m1"}
        status_failed = {"status": "FAILED"}

        with patch.object(
            tool,
            "_start_or_continue_conversation",
            AsyncMock(return_value=conv_response),
        ):
            with patch.object(
                tool, "_get_message_status", AsyncMock(return_value=status_failed)
            ):
                with patch("src.services.tools.genie_tool.asyncio.sleep", AsyncMock()):
                    result = await tool._run_async("Any question")

        assert "failed" in result.lower() or "Genie" in result

    @pytest.mark.asyncio
    async def test_status_cancelled(self):
        tool = GenieTool(tool_config={"spaceId": "s1"})
        tool._base_polling_delay = 1

        conv_response = {"conversation_id": "c1", "message_id": "m1"}
        with patch.object(
            tool,
            "_start_or_continue_conversation",
            AsyncMock(return_value=conv_response),
        ):
            with patch.object(
                tool,
                "_get_message_status",
                AsyncMock(return_value={"status": "CANCELLED"}),
            ):
                with patch("src.services.tools.genie_tool.asyncio.sleep", AsyncMock()):
                    result = await tool._run_async("question")
        assert "cancel" in result.lower()

    @pytest.mark.asyncio
    async def test_timeout_when_never_completes(self):
        tool = GenieTool(tool_config={"spaceId": "s1"})
        tool._base_polling_delay = 1
        tool._max_retries = 2

        conv_response = {"conversation_id": "c1", "message_id": "m1"}
        in_progress = {"status": "IN_PROGRESS"}

        with patch.object(
            tool,
            "_start_or_continue_conversation",
            AsyncMock(return_value=conv_response),
        ):
            with patch.object(
                tool, "_get_message_status", AsyncMock(return_value=in_progress)
            ):
                with patch("src.services.tools.genie_tool.asyncio.sleep", AsyncMock()):
                    result = await tool._run_async("question")

        assert "timed out" in result.lower() or "timeout" in result.lower()

    @pytest.mark.asyncio
    async def test_connection_error_handled(self):
        tool = GenieTool(tool_config={"spaceId": "s1"})

        import aiohttp

        with patch.object(
            tool,
            "_start_or_continue_conversation",
            AsyncMock(side_effect=aiohttp.ClientConnectionError("conn refused")),
        ):
            result = await tool._run_async("question")

        assert "connecting" in result.lower() or "error" in result.lower()

    @pytest.mark.asyncio
    async def test_http_response_error_handled(self):
        tool = GenieTool(tool_config={"spaceId": "s1"})

        import aiohttp

        err = aiohttp.ClientResponseError(None, None, status=403)
        with patch.object(
            tool, "_start_or_continue_conversation", AsyncMock(side_effect=err)
        ):
            result = await tool._run_async("question")

        assert "403" in result or "HTTP" in result or "error" in result.lower()

    @pytest.mark.asyncio
    async def test_generic_exception_caught(self):
        tool = GenieTool(tool_config={"spaceId": "s1"})

        with patch.object(
            tool,
            "_start_or_continue_conversation",
            AsyncMock(side_effect=RuntimeError("unexpected")),
        ):
            result = await tool._run_async("question")

        assert "error" in result.lower()

    @pytest.mark.asyncio
    async def test_conv_returns_no_ids(self):
        tool = GenieTool(tool_config={"spaceId": "s1"})
        conv_response = {"conversation_id": None, "message_id": None}
        with patch.object(
            tool,
            "_start_or_continue_conversation",
            AsyncMock(return_value=conv_response),
        ):
            result = await tool._run_async("question")
        assert "error" in result.lower() or "Failed" in result

    @pytest.mark.asyncio
    async def test_generated_sql_appended(self):
        tool = GenieTool(tool_config={"spaceId": "s1"})
        tool._base_polling_delay = 1

        conv_response = {"conversation_id": "c1", "message_id": "m1"}
        status_completed = {
            "status": "COMPLETED",
            "attachments": [
                {"text": {"content": "Result is X"}},
                {"query": {"statement": "SELECT * FROM t"}},
            ],
        }
        with patch.object(
            tool,
            "_start_or_continue_conversation",
            AsyncMock(return_value=conv_response),
        ):
            with patch.object(
                tool, "_get_message_status", AsyncMock(return_value=status_completed)
            ):
                with patch.object(
                    tool, "_get_query_result", AsyncMock(return_value={})
                ):
                    with patch(
                        "src.services.tools.genie_tool.asyncio.sleep", AsyncMock()
                    ):
                        result = await tool._run_async("question")

        assert "SELECT * FROM t" in result

    @pytest.mark.asyncio
    async def test_last_call_notice_appended(self):
        tool = GenieTool(tool_config={"spaceId": "s1", "max_calls": 3})
        tool._call_count = 2  # This call becomes #3 == max_calls
        tool._base_polling_delay = 1

        conv_response = {"conversation_id": "c1", "message_id": "m1"}
        status_completed = {
            "status": "COMPLETED",
            "attachments": [{"text": {"content": "Answer"}}],
        }
        with patch.object(
            tool,
            "_start_or_continue_conversation",
            AsyncMock(return_value=conv_response),
        ):
            with patch.object(
                tool, "_get_message_status", AsyncMock(return_value=status_completed)
            ):
                with patch.object(
                    tool, "_get_query_result", AsyncMock(return_value={})
                ):
                    with patch(
                        "src.services.tools.genie_tool.asyncio.sleep", AsyncMock()
                    ):
                        result = await tool._run_async("question")

        assert "NOTICE" in result or "last allowed" in result

    @pytest.mark.asyncio
    async def test_exponential_backoff_applied(self):
        """Verify exponential backoff path is hit (backoff_threshold reached)."""
        tool = GenieTool(tool_config={"spaceId": "s1"})
        tool._base_polling_delay = 1
        tool._enable_exponential_backoff = True
        tool._backoff_after_seconds = 1  # Start backoff almost immediately
        tool._max_retries = 3

        conv_response = {"conversation_id": "c1", "message_id": "m1"}
        in_progress = {"status": "IN_PROGRESS"}

        sleep_calls = []

        async def mock_sleep(delay):
            sleep_calls.append(delay)

        with patch.object(
            tool,
            "_start_or_continue_conversation",
            AsyncMock(return_value=conv_response),
        ):
            with patch.object(
                tool, "_get_message_status", AsyncMock(return_value=in_progress)
            ):
                with patch("src.services.tools.genie_tool.asyncio.sleep", mock_sleep):
                    await tool._run_async("question")

        # Some sleep calls should have been made (backoff in effect)
        assert len(sleep_calls) >= 1


class TestRunSync:
    def test_run_calls_run_async(self):
        tool = GenieTool(tool_config={"spaceId": "s1"})

        async def fake_async(question):
            return "sync result"

        with patch.object(tool, "_run_async", fake_async):
            result = tool._run("test question")

        assert result == "sync result"
