"""GenieTool conversation calls: start/continue, message status, query result, response extraction."""

from unittest.mock import AsyncMock, patch

import pytest

from src.services.tools.genie_tool import GenieTool

from .support import make_aiohttp_mock


class TestExtractResponse:
    def _make_tool(self):
        return GenieTool(tool_config={"spaceId": "s1", "max_result_rows": 3})

    def test_extracts_text_from_attachment(self):
        tool = self._make_tool()
        status = {"attachments": [{"text": {"content": "Revenue is $1M"}}]}
        result = tool._extract_response(status)
        assert "Revenue is $1M" in result

    def test_extracts_from_answer_field(self):
        """The 'answer' field is used since 'content' is excluded when it matches message context."""
        tool = self._make_tool()
        # Use 'answer' field — this is NOT the context 'content' field so it passes through
        status = {"answer": "Answer from the answer field"}
        result = tool._extract_response(status)
        assert "Answer from the answer field" in result

    def test_extracts_from_response_field(self):
        tool = self._make_tool()
        status = {"response": "Response field content"}
        result = tool._extract_response(status)
        assert "Response field content" in result

    def test_query_results_formatted(self):
        tool = self._make_tool()
        result_data = {
            "statement_response": {
                "result": {
                    "data_typed_array": [
                        {"values": [{"str": "A"}, {"str": "1"}]},
                        {"values": [{"str": "B"}, {"str": "2"}]},
                    ]
                }
            }
        }
        status = {}
        result = tool._extract_response(status, result_data)
        assert "Query Results" in result
        assert "A" in result

    def test_truncation_notice_when_rows_exceed_max(self):
        tool = self._make_tool()
        tool._max_result_rows = 1
        data_rows = [{"values": [{"str": str(i)}]} for i in range(5)]
        result_data = {
            "statement_response": {"result": {"data_typed_array": data_rows}}
        }
        result = tool._extract_response({}, result_data)
        assert "5" in result  # total rows mentioned
        assert "1" in result  # showing first N

    def test_empty_returns_no_content(self):
        tool = self._make_tool()
        result = tool._extract_response({})
        assert "No response content found" in result

    def test_text_not_echoed_as_response(self):
        """Text matching the 'content' field should not become the response."""
        tool = self._make_tool()
        question = "my question"
        status = {"content": question, "attachments": [{"text": {"content": question}}]}
        result = tool._extract_response(status)
        # The text attachment content equals the question, so it should be excluded
        assert result == "No response content found"

    def test_row_summary_added_when_no_text(self):
        tool = self._make_tool()
        data_rows = [{"values": [{"str": "val"}]}]
        result_data = {
            "statement_response": {"result": {"data_typed_array": data_rows}}
        }
        result = tool._extract_response({}, result_data)
        assert "1 row" in result or "Query returned" in result


class TestGetMessageStatus:
    @pytest.mark.asyncio
    async def test_returns_parsed_json(self):
        tool = GenieTool(tool_config={"spaceId": "space-1"})

        mock_session = make_aiohttp_mock(200, json_data={"status": "COMPLETED"})

        with patch.object(
            tool, "_get_workspace_url", AsyncMock(return_value="https://ws.example.com")
        ):
            with patch.object(
                tool,
                "_get_auth_headers",
                AsyncMock(return_value={"Authorization": "Bearer tok"}),
            ):
                with patch(
                    "src.services.tools.genie_tool.aiohttp.ClientSession",
                    return_value=mock_session,
                ):
                    result = await tool._get_message_status("conv-1", "msg-1")

        assert result == {"status": "COMPLETED"}

    @pytest.mark.asyncio
    async def test_raises_when_no_space_id(self):
        tool = GenieTool()
        with patch.object(
            tool, "_get_workspace_url", AsyncMock(return_value="https://ws.example.com")
        ):
            with pytest.raises(ValueError, match="space ID"):
                await tool._get_message_status("conv-1", "msg-1")

    @pytest.mark.asyncio
    async def test_raises_when_no_auth(self):
        tool = GenieTool(tool_config={"spaceId": "s1"})
        with patch.object(
            tool, "_get_workspace_url", AsyncMock(return_value="https://ws.example.com")
        ):
            with patch.object(tool, "_get_auth_headers", AsyncMock(return_value=None)):
                with pytest.raises(Exception, match="No authentication"):
                    await tool._get_message_status("conv-1", "msg-1")


class TestGetQueryResult:
    @pytest.mark.asyncio
    async def test_raises_when_no_space_id(self):
        tool = GenieTool()
        with patch.object(
            tool, "_get_workspace_url", AsyncMock(return_value="https://ws.example.com")
        ):
            with pytest.raises(ValueError, match="space ID"):
                await tool._get_query_result("conv-1", "msg-1")

    @pytest.mark.asyncio
    async def test_raises_when_no_auth(self):
        tool = GenieTool(tool_config={"spaceId": "s1"})
        with patch.object(
            tool, "_get_workspace_url", AsyncMock(return_value="https://ws.example.com")
        ):
            with patch.object(tool, "_get_auth_headers", AsyncMock(return_value=None)):
                with pytest.raises(Exception, match="No authentication"):
                    await tool._get_query_result("conv-1", "msg-1")


class TestStartOrContinueConversation:
    @pytest.mark.asyncio
    async def test_raises_when_no_space_id(self):
        tool = GenieTool()
        with patch.object(
            tool, "_get_workspace_url", AsyncMock(return_value="https://ws.example.com")
        ):
            with pytest.raises(ValueError, match="space ID"):
                await tool._start_or_continue_conversation("question")

    @pytest.mark.asyncio
    async def test_raises_when_no_auth(self):
        tool = GenieTool(tool_config={"spaceId": "s1"})
        with patch.object(
            tool, "_get_workspace_url", AsyncMock(return_value="https://ws.example.com")
        ):
            with patch.object(tool, "_get_auth_headers", AsyncMock(return_value=None)):
                with pytest.raises(Exception, match="No authentication"):
                    await tool._start_or_continue_conversation("question")

    @pytest.mark.asyncio
    async def test_continues_existing_conversation(self):
        tool = GenieTool(tool_config={"spaceId": "s1"})
        tool._current_conversation_id = "existing-conv"

        mock_session = make_aiohttp_mock(200, json_data={"id": "msg-new"})

        # Suppress permission test
        with patch.object(
            tool, "_get_workspace_url", AsyncMock(return_value="https://ws.example.com")
        ):
            with patch.object(
                tool,
                "_get_auth_headers",
                AsyncMock(return_value={"Authorization": "Bearer tok"}),
            ):
                with patch.object(
                    tool, "_test_token_permissions", AsyncMock(return_value=True)
                ):
                    with patch(
                        "src.services.tools.genie_tool.aiohttp.ClientSession",
                        return_value=mock_session,
                    ):
                        result = await tool._start_or_continue_conversation(
                            "follow-up question"
                        )

        assert result["conversation_id"] == "existing-conv"

    @pytest.mark.asyncio
    async def test_starts_new_conversation(self):
        tool = GenieTool(tool_config={"spaceId": "s1"})

        mock_session = make_aiohttp_mock(
            200,
            json_data={"conversation_id": "new-conv", "message_id": "msg-1"},
        )

        with patch.object(
            tool, "_get_workspace_url", AsyncMock(return_value="https://ws.example.com")
        ):
            with patch.object(
                tool,
                "_get_auth_headers",
                AsyncMock(return_value={"Authorization": "Bearer tok"}),
            ):
                with patch.object(
                    tool, "_test_token_permissions", AsyncMock(return_value=True)
                ):
                    with patch(
                        "src.services.tools.genie_tool.aiohttp.ClientSession",
                        return_value=mock_session,
                    ):
                        result = await tool._start_or_continue_conversation(
                            "new question"
                        )

        assert result["conversation_id"] == "new-conv"
        assert tool._current_conversation_id == "new-conv"

    @pytest.mark.asyncio
    async def test_alternative_response_format_message_object(self):
        """Handle responses where conversation_id is nested under 'conversation'."""
        tool = GenieTool(tool_config={"spaceId": "s1"})

        mock_session = make_aiohttp_mock(
            200,
            json_data={
                "conversation": {"id": "nested-conv"},
                "message": {"id": "nested-msg"},
            },
        )

        with patch.object(
            tool, "_get_workspace_url", AsyncMock(return_value="https://ws.example.com")
        ):
            with patch.object(
                tool,
                "_get_auth_headers",
                AsyncMock(return_value={"Authorization": "Bearer tok"}),
            ):
                with patch.object(
                    tool, "_test_token_permissions", AsyncMock(return_value=True)
                ):
                    with patch(
                        "src.services.tools.genie_tool.aiohttp.ClientSession",
                        return_value=mock_session,
                    ):
                        result = await tool._start_or_continue_conversation("question")

        assert result["conversation_id"] == "nested-conv"
        assert result["message_id"] == "nested-msg"
