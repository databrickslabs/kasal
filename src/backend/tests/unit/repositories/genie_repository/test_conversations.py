"""GenieRepository conversations: start, send, poll, query results, execute, response text."""

from unittest.mock import AsyncMock, Mock, patch

import pytest

from src.repositories.genie_repository import GenieRepository
from src.schemas.genie import (
    GenieAuthConfig,
    GenieExecutionRequest,
    GenieGetMessageStatusRequest,
    GenieGetQueryResultRequest,
    GenieMessageStatus,
    GenieQueryResult,
    GenieQueryStatus,
    GenieSendMessageRequest,
    GenieSendMessageResponse,
    GenieStartConversationRequest,
    GenieStartConversationResponse,
)

from .support import AUTH_PATCH, make_auth_mock, make_http_response


class TestStartConversationAdvanced:
    """Additional tests for start_conversation() covering payload branches."""

    @pytest.fixture
    def repo(self):
        config = GenieAuthConfig(host="https://test.databricks.com", pat_token="tok")
        return GenieRepository(config)

    @patch(AUTH_PATCH)
    @pytest.mark.asyncio
    async def test_start_conversation_auth_error(self, mock_get_auth, repo):
        """Test start_conversation returns None on auth error (covers lines 399-400)."""
        mock_get_auth.return_value = None

        request = GenieStartConversationRequest(
            space_id="space1", initial_message="Hello"
        )

        result = await repo.start_conversation(request)
        assert result is None

    @patch(AUTH_PATCH)
    @pytest.mark.asyncio
    async def test_start_conversation_with_title(self, mock_get_auth, repo):
        """Test start_conversation includes title in payload (covers line 408)."""
        mock_get_auth.return_value = make_auth_mock()

        mock_response = make_http_response(
            json_data={"conversation_id": "conv-999", "message_id": "msg-001"}
        )
        repo._client.post = AsyncMock(return_value=mock_response)

        request = GenieStartConversationRequest(
            space_id="space1", initial_message="Hello", title="My Conversation Title"
        )

        result = await repo.start_conversation(request)

        assert result is not None
        assert result.conversation_id == "conv-999"

        call_kwargs = repo._client.post.call_args[1]
        assert call_kwargs["json"]["title"] == "My Conversation Title"
        assert call_kwargs["json"]["content"] == "Hello"


class TestSendMessageAdvanced:
    """Additional tests for send_message() covering new conversation and attachment paths."""

    @pytest.fixture
    def repo(self):
        config = GenieAuthConfig(host="https://test.databricks.com", pat_token="tok")
        return GenieRepository(config)

    @patch(AUTH_PATCH)
    @pytest.mark.asyncio
    async def test_send_message_auth_error(self, mock_get_auth, repo):
        """Test send_message returns None on auth error (covers lines 441-442)."""
        mock_get_auth.return_value = None

        request = GenieSendMessageRequest(
            space_id="space1", conversation_id="conv-123", message="Hello"
        )

        result = await repo.send_message(request)
        assert result is None

    @patch(AUTH_PATCH)
    @pytest.mark.asyncio
    async def test_send_message_new_conversation(self, mock_get_auth, repo):
        """Test send_message creates new conversation when no conversation_id (covers lines 446-459)."""
        mock_get_auth.return_value = make_auth_mock()

        mock_start_resp = GenieStartConversationResponse(
            conversation_id="new-conv-id", message_id="new-msg-id", space_id="space1"
        )
        repo.start_conversation = AsyncMock(return_value=mock_start_resp)

        request = GenieSendMessageRequest(
            space_id="space1", conversation_id=None, message="Start a new conversation"
        )

        result = await repo.send_message(request)

        assert result is not None
        assert result.conversation_id == "new-conv-id"
        assert result.message_id == "new-msg-id"
        assert result.status == GenieMessageStatus.RUNNING

    @patch(AUTH_PATCH)
    @pytest.mark.asyncio
    async def test_send_message_new_conversation_start_fails(self, mock_get_auth, repo):
        """Test send_message returns None when start_conversation fails."""
        mock_get_auth.return_value = make_auth_mock()

        repo.start_conversation = AsyncMock(return_value=None)

        request = GenieSendMessageRequest(
            space_id="space1", conversation_id=None, message="Hello"
        )

        result = await repo.send_message(request)
        assert result is None

    @patch(AUTH_PATCH)
    @pytest.mark.asyncio
    async def test_send_message_with_attachments(self, mock_get_auth, repo):
        """Test send_message includes attachments in payload (covers line 470)."""
        mock_get_auth.return_value = make_auth_mock()

        mock_response = make_http_response(
            json_data={"id": "msg-attach", "status": "RUNNING", "content": None}
        )
        repo._client.post = AsyncMock(return_value=mock_response)

        attachments = [{"type": "file", "url": "https://example.com/file.csv"}]
        request = GenieSendMessageRequest(
            space_id="space1",
            conversation_id="conv-existing",
            message="Here is data",
            attachments=attachments,
        )

        result = await repo.send_message(request)

        assert result is not None
        assert result.message_id == "msg-attach"
        call_kwargs = repo._client.post.call_args[1]
        assert call_kwargs["json"]["attachments"] == attachments


class TestGetMessageStatusAdvanced:
    """Additional tests for get_message_status()."""

    @pytest.fixture
    def repo(self):
        config = GenieAuthConfig(host="https://test.databricks.com", pat_token="tok")
        return GenieRepository(config)

    @patch(AUTH_PATCH)
    @pytest.mark.asyncio
    async def test_get_message_status_auth_error(self, mock_get_auth, repo):
        """Test get_message_status returns None on auth error (covers lines 503-504)."""
        mock_get_auth.return_value = None

        request = GenieGetMessageStatusRequest(
            space_id="space1", conversation_id="conv-1", message_id="msg-1"
        )

        result = await repo.get_message_status(request)
        assert result is None

    @patch(AUTH_PATCH)
    @pytest.mark.asyncio
    async def test_get_message_status_exception(self, mock_get_auth, repo):
        """Test get_message_status returns None on exception (covers lines 518-520)."""
        mock_get_auth.return_value = make_auth_mock()

        mock_response = Mock()
        mock_response.raise_for_status.side_effect = Exception("Server error")
        repo._client.get = AsyncMock(return_value=mock_response)

        request = GenieGetMessageStatusRequest(
            space_id="space1", conversation_id="conv-1", message_id="msg-1"
        )

        result = await repo.get_message_status(request)
        assert result is None


class TestGetQueryResultAdvanced:
    """Additional tests for get_query_result() covering 404 and various result fields."""

    @pytest.fixture
    def repo(self):
        config = GenieAuthConfig(host="https://test.databricks.com", pat_token="tok")
        return GenieRepository(config)

    @patch(AUTH_PATCH)
    @pytest.mark.asyncio
    async def test_get_query_result_auth_error(self, mock_get_auth, repo):
        """Test get_query_result returns None on auth error (covers lines 538-539)."""
        mock_get_auth.return_value = None

        request = GenieGetQueryResultRequest(
            space_id="space1", conversation_id="conv-1", message_id="msg-1"
        )

        result = await repo.get_query_result(request)
        assert result is None

    @patch(AUTH_PATCH)
    @pytest.mark.asyncio
    async def test_get_query_result_404_not_ready(self, mock_get_auth, repo):
        """Test get_query_result returns PENDING on 404 (covers lines 548-550)."""
        mock_get_auth.return_value = make_auth_mock()

        mock_response = make_http_response(status_code=404)
        repo._client.get = AsyncMock(return_value=mock_response)

        request = GenieGetQueryResultRequest(
            space_id="space1", conversation_id="conv-1", message_id="msg-1"
        )

        result = await repo.get_query_result(request)
        assert result is not None
        assert result.status == GenieQueryStatus.PENDING

    @patch(AUTH_PATCH)
    @pytest.mark.asyncio
    async def test_get_query_result_with_result_field(self, mock_get_auth, repo):
        """Test get_query_result parses result field (covers line 565)."""
        mock_get_auth.return_value = make_auth_mock()

        mock_data = {
            "query_id": "q1",
            "status": "SUCCESS",
            "result": {"summary": "10 rows found"},
        }
        mock_response = make_http_response(json_data=mock_data)
        repo._client.get = AsyncMock(return_value=mock_response)

        request = GenieGetQueryResultRequest(
            space_id="s1", conversation_id="c1", message_id="m1"
        )

        result = await repo.get_query_result(request)
        assert result.result == {"summary": "10 rows found"}

    @patch(AUTH_PATCH)
    @pytest.mark.asyncio
    async def test_get_query_result_with_execution_time(self, mock_get_auth, repo):
        """Test get_query_result parses execution_time (covers lines 574-575)."""
        mock_get_auth.return_value = make_auth_mock()

        mock_data = {"query_id": "q2", "status": "SUCCESS", "execution_time": 3.14}
        mock_response = make_http_response(json_data=mock_data)
        repo._client.get = AsyncMock(return_value=mock_response)

        request = GenieGetQueryResultRequest(
            space_id="s1", conversation_id="c1", message_id="m1"
        )

        result = await repo.get_query_result(request)
        assert result.execution_time == 3.14

    @patch(AUTH_PATCH)
    @pytest.mark.asyncio
    async def test_get_query_result_exception(self, mock_get_auth, repo):
        """Test get_query_result returns None on exception (covers lines 579-581)."""
        mock_get_auth.return_value = make_auth_mock()

        mock_response = Mock()
        mock_response.status_code = 200
        mock_response.raise_for_status.side_effect = Exception("Parse error")
        repo._client.get = AsyncMock(return_value=mock_response)

        request = GenieGetQueryResultRequest(
            space_id="s1", conversation_id="c1", message_id="m1"
        )

        result = await repo.get_query_result(request)
        assert result is None


class TestExecuteQueryAdvanced:
    """Advanced tests for execute_query() covering retry, timeout, and result paths."""

    @pytest.fixture
    def repo(self):
        config = GenieAuthConfig(host="https://test.databricks.com", pat_token="tok")
        return GenieRepository(config)

    @pytest.mark.asyncio
    async def test_execute_query_failed_query_result(self, repo):
        """Test execute_query handles FAILED query result (covers lines 652-658)."""
        mock_send_resp = GenieSendMessageResponse(
            conversation_id="conv-1",
            message_id="msg-1",
            status=GenieMessageStatus.RUNNING,
        )
        repo.send_message = AsyncMock(return_value=mock_send_resp)
        repo.get_message_status = AsyncMock(return_value=GenieMessageStatus.COMPLETED)

        failed_result = GenieQueryResult(
            status=GenieQueryStatus.FAILED, error="SQL syntax error"
        )
        repo.get_query_result = AsyncMock(return_value=failed_result)

        request = GenieExecutionRequest(space_id="space1", question="bad query")

        result = await repo.execute_query(request)

        assert result.status == GenieQueryStatus.FAILED
        assert result.error == "SQL syntax error"
        assert result.conversation_id == "conv-1"
        assert result.message_id == "msg-1"

    @pytest.mark.asyncio
    async def test_execute_query_message_failed_with_retry(self, repo):
        """Test execute_query retries on FAILED message status (covers lines 660-669)."""
        mock_send_resp = GenieSendMessageResponse(
            conversation_id="conv-1",
            message_id="msg-1",
            status=GenieMessageStatus.RUNNING,
        )
        repo.send_message = AsyncMock(return_value=mock_send_resp)

        repo.get_message_status = AsyncMock(return_value=GenieMessageStatus.FAILED)

        request = GenieExecutionRequest(
            space_id="space1", question="Hello", max_retries=3, timeout=10
        )

        with patch("asyncio.sleep", new_callable=AsyncMock):
            result = await repo.execute_query(request)

        assert result.status == GenieQueryStatus.FAILED
        assert result.error == "Message processing failed"

    @pytest.mark.asyncio
    async def test_execute_query_timeout(self, repo):
        """Test execute_query handles timeout (covers lines 674-680)."""
        mock_send_resp = GenieSendMessageResponse(
            conversation_id="conv-1",
            message_id="msg-1",
            status=GenieMessageStatus.RUNNING,
        )
        repo.send_message = AsyncMock(return_value=mock_send_resp)
        repo.get_message_status = AsyncMock(return_value=GenieMessageStatus.RUNNING)

        request = GenieExecutionRequest(
            space_id="space1", question="slow query", timeout=1, max_retries=3
        )

        # Simulate time progression: start=0, first check=0.5 (in loop), second check=2.0 (exceeds timeout)
        time_values = iter([0.0, 0.5, 2.0])
        with patch("time.time", side_effect=time_values):
            with patch("asyncio.sleep", new_callable=AsyncMock):
                result = await repo.execute_query(request)

        assert result.status == GenieQueryStatus.FAILED
        assert "timed out" in result.error

    @pytest.mark.asyncio
    async def test_execute_query_exception(self, repo):
        """Test execute_query handles exception in workflow (covers lines 682-684)."""
        repo.send_message = AsyncMock(side_effect=Exception("Network failure"))

        request = GenieExecutionRequest(
            space_id="space1", question="Hello", conversation_id="conv-existing"
        )

        result = await repo.execute_query(request)

        assert result.status == GenieQueryStatus.FAILED
        assert result.error == "Network failure"
        assert result.conversation_id == "conv-existing"

    @pytest.mark.asyncio
    async def test_execute_query_exception_no_conversation_id(self, repo):
        """Test execute_query exception with no conversation_id defaults to empty string."""
        repo.send_message = AsyncMock(side_effect=Exception("Oops"))

        request = GenieExecutionRequest(space_id="space1", question="Hello")

        result = await repo.execute_query(request)

        assert result.status == GenieQueryStatus.FAILED
        assert result.conversation_id == ""


class TestExtractResponseText:
    """Tests for _extract_response_text() covering all branches (covers lines 701-724)."""

    @pytest.fixture
    def repo(self):
        config = GenieAuthConfig(host="https://test.databricks.com")
        return GenieRepository(config)

    def test_extract_no_content(self, repo):
        """Test _extract_response_text with empty query result returns default message."""
        qr = GenieQueryResult(status=GenieQueryStatus.SUCCESS)
        result = repo._extract_response_text(qr)
        assert result == "No response content found"

    def test_extract_string_result(self, repo):
        """Test _extract_response_text with string result (covers lines 704-706)."""
        qr = GenieQueryResult(
            status=GenieQueryStatus.SUCCESS, result="Here are the results"
        )
        result = repo._extract_response_text(qr)
        assert "Here are the results" in result

    def test_extract_dict_result(self, repo):
        """Test _extract_response_text with dict result (covers lines 707-708)."""
        qr = GenieQueryResult(
            status=GenieQueryStatus.SUCCESS, result={"key": "value", "count": 42}
        )
        result = repo._extract_response_text(qr)
        assert "key" in result
        assert "value" in result

    def test_extract_with_sql(self, repo):
        """Test _extract_response_text includes SQL query (covers lines 711-712)."""
        qr = GenieQueryResult(
            status=GenieQueryStatus.SUCCESS, sql="SELECT * FROM users"
        )
        result = repo._extract_response_text(qr)
        assert "SQL Query:" in result
        assert "SELECT * FROM users" in result

    def test_extract_with_data_and_columns(self, repo):
        """Test _extract_response_text with data and columns (covers lines 715-722)."""
        qr = GenieQueryResult(
            status=GenieQueryStatus.SUCCESS,
            data=[
                {"name": "Alice", "age": 30},
                {"name": "Bob", "age": 25},
                {"name": "Charlie", "age": 35},
            ],
            columns=["name", "age"],
            row_count=3,
        )
        result = repo._extract_response_text(qr)
        assert "Results: 3 rows" in result
        assert "Preview:" in result
        assert "Alice" in result
        assert "Bob" in result

    def test_extract_with_data_columns_and_result(self, repo):
        """Test _extract_response_text with all fields populated."""
        qr = GenieQueryResult(
            status=GenieQueryStatus.SUCCESS,
            result="Summary: 3 users found",
            sql="SELECT * FROM users LIMIT 3",
            data=[{"name": "Alice"}, {"name": "Bob"}, {"name": "Charlie"}],
            columns=["name"],
            row_count=3,
        )
        result = repo._extract_response_text(qr)
        assert "Summary: 3 users found" in result
        assert "SQL Query:" in result
        assert "Results: 3 rows" in result
        assert "Preview:" in result

    def test_extract_with_more_than_5_rows(self, repo):
        """Test _extract_response_text previews only first 5 rows (covers line 719)."""
        rows = [{"id": i} for i in range(10)]
        qr = GenieQueryResult(
            status=GenieQueryStatus.SUCCESS, data=rows, columns=["id"], row_count=10
        )
        result = repo._extract_response_text(qr)
        assert "Results: 10 rows" in result
        assert "{'id': 0}" in result
        assert "{'id': 4}" in result
        assert "{'id': 5}" not in result

    def test_extract_data_without_columns(self, repo):
        """Test _extract_response_text with data but no columns does not show Results section."""
        qr = GenieQueryResult(
            status=GenieQueryStatus.SUCCESS, data=[{"a": 1}], row_count=1
        )
        result = repo._extract_response_text(qr)
        assert "Results:" not in result
        assert result == "No response content found"

    def test_extract_empty_data_with_columns(self, repo):
        """Test _extract_response_text with empty data list and columns."""
        qr = GenieQueryResult(
            status=GenieQueryStatus.SUCCESS, data=[], columns=["col1"], row_count=0
        )
        result = repo._extract_response_text(qr)
        assert result == "No response content found"
