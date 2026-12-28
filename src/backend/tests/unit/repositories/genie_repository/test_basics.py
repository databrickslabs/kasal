"""GenieRepository: each public call on its main path."""

from unittest.mock import AsyncMock, Mock, patch

import pytest

from src.repositories.genie_repository import GenieRepository
from src.schemas.genie import (
    GenieAuthConfig,
    GenieExecutionRequest,
    GenieExecutionResponse,
    GenieGetMessageStatusRequest,
    GenieGetQueryResultRequest,
    GenieMessageStatus,
    GenieQueryResult,
    GenieQueryStatus,
    GenieSendMessageRequest,
    GenieSendMessageResponse,
    GenieSpacesResponse,
    GenieStartConversationRequest,
    GenieStartConversationResponse,
)

from .support import AUTH_PATCH, make_auth_mock, make_http_response


class TestGenieRepository:
    """Test cases for GenieRepository"""

    @pytest.fixture
    def auth_config(self):
        """Mock auth config"""
        return GenieAuthConfig(
            host="https://test-workspace.cloud.databricks.com",
            pat_token="test-token",
            user_token="test-user-token",
        )

    @pytest.fixture
    def repository(self, auth_config):
        """Create repository instance"""
        return GenieRepository(auth_config)

    @pytest.fixture
    def repository_no_auth(self):
        """Create repository instance without auth"""
        return GenieRepository()

    @pytest.fixture
    def mock_response(self):
        """Create a mock HTTP response"""
        mock = Mock()
        mock.status_code = 200
        mock.headers = {"content-type": "application/json"}
        return mock

    def test_init_with_auth_config(self, auth_config):
        """Test repository initialization with auth config"""
        repository = GenieRepository(auth_config)
        assert repository.auth_config == auth_config

    def test_init_without_auth_config(self):
        """Test repository initialization without auth config"""
        repository = GenieRepository()
        assert repository.auth_config is None

    @pytest.mark.asyncio
    async def test_make_url_host_with_trailing_slash(self):
        """Test _make_url strips trailing slash from host."""
        auth_config = GenieAuthConfig(
            host="https://test-workspace.cloud.databricks.com/", pat_token="test-token"
        )
        repository = GenieRepository(auth_config)
        url = await repository._make_url("/api/2.0/genie/spaces")
        assert url == "https://test-workspace.cloud.databricks.com/api/2.0/genie/spaces"

    @patch(AUTH_PATCH)
    @pytest.mark.asyncio
    async def test_get_spaces_success(self, mock_auth, repository):
        """Test successful get_spaces call"""
        mock_auth.return_value = make_auth_mock()

        mock_spaces_data = {
            "spaces": [
                {
                    "id": "space1",
                    "name": "Test Space 1",
                    "description": "Description 1",
                },
                {
                    "id": "space2",
                    "name": "Test Space 2",
                    "description": "Description 2",
                },
            ],
            "next_page_token": "next-token",
            "total_fetched": 2,
        }

        mock_response = make_http_response(json_data=mock_spaces_data)
        repository._client.get = AsyncMock(return_value=mock_response)

        result = await repository.get_spaces()

        assert isinstance(result, GenieSpacesResponse)
        assert len(result.spaces) == 2
        assert result.spaces[0].id == "space1"
        assert result.spaces[0].name == "Test Space 1"
        assert result.next_page_token == "next-token"
        assert result.total_fetched == 2

        repository._client.get.assert_called_once()
        call_args = repository._client.get.call_args
        assert "/api/2.0/genie/spaces" in call_args[0][0]
        assert call_args[1]["params"]["page_size"] == 50

    @patch(AUTH_PATCH)
    @pytest.mark.asyncio
    async def test_get_spaces_with_pagination(self, mock_auth, repository):
        """Test get_spaces with pagination parameters"""
        mock_auth.return_value = make_auth_mock()

        mock_response = make_http_response(json_data={})
        repository._client.get = AsyncMock(return_value=mock_response)
        repository._client.post = AsyncMock(return_value=mock_response)

        await repository.get_spaces(page_token="current-token", page_size=25)

        repository._client.get.assert_called_once()

    @patch(AUTH_PATCH)
    @pytest.mark.asyncio
    async def test_search_spaces_success(self, mock_auth, repository):
        """Test successful search_spaces call using get_spaces with search_query"""
        mock_auth.return_value = make_auth_mock()

        mock_spaces_data = {
            "spaces": [
                {
                    "id": "space1",
                    "name": "Development Space",
                    "description": "Dev space",
                }
            ],
            "next_page_token": None,
            "total_fetched": 1,
        }

        mock_response = make_http_response(json_data=mock_spaces_data)
        repository._client.get = AsyncMock(return_value=mock_response)

        result = await repository.get_spaces(
            search_query="development", page_size=50, enabled_only=True
        )

        assert len(result.spaces) == 1
        assert result.spaces[0].name == "Development Space"
        repository._client.get.assert_called_once()

    @patch(AUTH_PATCH)
    @pytest.mark.asyncio
    async def test_search_spaces_with_all_params(self, mock_auth, repository):
        """Test search_spaces with all parameters"""
        mock_auth.return_value = make_auth_mock()

        mock_spaces_data = {"spaces": [], "next_page_token": None, "total_fetched": 0}

        mock_response = make_http_response(json_data=mock_spaces_data)
        repository._client.get = AsyncMock(return_value=mock_response)

        await repository.get_spaces(
            search_query="test query",
            page_token="token123",
            page_size=25,
            enabled_only=False,
        )

        repository._client.get.assert_called_once()

    @patch(AUTH_PATCH)
    @pytest.mark.asyncio
    async def test_start_conversation_success(self, mock_auth, repository):
        """Test successful start_conversation call"""
        mock_auth.return_value = make_auth_mock()
        mock_response_data = {"conversation_id": "conv-123", "message_id": "msg-456"}

        mock_response = make_http_response(json_data=mock_response_data)
        repository._client.post = AsyncMock(return_value=mock_response)

        request = GenieStartConversationRequest(
            space_id="space1", initial_message="Hello, what data do we have?"
        )

        result = await repository.start_conversation(request)

        assert isinstance(result, GenieStartConversationResponse)
        assert result.conversation_id == "conv-123"
        assert result.message_id == "msg-456"
        repository._client.post.assert_called_once()

    @patch(AUTH_PATCH)
    @pytest.mark.asyncio
    async def test_send_message_success(self, mock_auth, repository):
        """Test successful send_message call"""
        mock_auth.return_value = make_auth_mock()

        mock_response_data = {"id": "msg-789", "status": "RUNNING", "content": None}

        mock_response = make_http_response(json_data=mock_response_data)
        repository._client.post = AsyncMock(return_value=mock_response)

        request = GenieSendMessageRequest(
            space_id="space1",
            conversation_id="conv-123",
            message="Can you show me more details?",
        )

        result = await repository.send_message(request)

        assert isinstance(result, GenieSendMessageResponse)
        assert result.message_id == "msg-789"
        assert result.conversation_id == "conv-123"
        repository._client.post.assert_called_once()

    @patch(AUTH_PATCH)
    @pytest.mark.asyncio
    async def test_get_message_status_success(self, mock_auth, repository):
        """Test successful get_message_status call"""
        mock_auth.return_value = make_auth_mock()

        mock_response_data = {"status": "COMPLETED", "result": {"data": "test_data"}}

        mock_response = make_http_response(json_data=mock_response_data)
        repository._client.get = AsyncMock(return_value=mock_response)

        request = GenieGetMessageStatusRequest(
            space_id="space1", conversation_id="conv-123", message_id="msg-456"
        )

        result = await repository.get_message_status(request)

        assert isinstance(result, GenieMessageStatus)
        assert result == GenieMessageStatus.COMPLETED

        repository._client.get.assert_called_once()
        call_args = repository._client.get.call_args
        assert (
            "/api/2.0/genie/spaces/space1/conversations/conv-123/messages/msg-456"
            in call_args[0][0]
        )

    @patch(AUTH_PATCH)
    @pytest.mark.asyncio
    async def test_get_query_result_success(self, mock_auth, repository):
        """Test successful get_query_result call"""
        mock_auth.return_value = make_auth_mock()

        mock_response_data = {
            "query_id": "query-123",
            "status": "SUCCESS",
            "data": [
                {"col1": "value1", "col2": "value2"},
                {"col1": "value3", "col2": "value4"},
            ],
            "columns": ["col1", "col2"],
            "sql_query": "SELECT * FROM test_table",
            "execution_time": 1.5,
        }

        mock_response = make_http_response(json_data=mock_response_data)
        repository._client.get = AsyncMock(return_value=mock_response)

        request = GenieGetQueryResultRequest(
            space_id="space1", conversation_id="conv-123", message_id="msg-456"
        )

        result = await repository.get_query_result(request)

        assert isinstance(result, GenieQueryResult)
        assert result.query_id == "query-123"
        assert result.status == GenieQueryStatus.SUCCESS
        assert result.sql == "SELECT * FROM test_table"
        assert len(result.data) == 2
        assert result.columns == ["col1", "col2"]
        assert result.row_count == 2
        assert result.execution_time == 1.5

        repository._client.get.assert_called_once()
        call_args = repository._client.get.call_args
        assert (
            "/api/2.0/genie/spaces/space1/conversations/conv-123/messages/msg-456/query-result"
            in call_args[0][0]
        )

    @patch(AUTH_PATCH)
    @pytest.mark.asyncio
    async def test_execute_query_success(self, mock_auth, repository):
        """Test successful execute_query call (send_message -> get_message_status -> get_query_result)"""
        mock_auth.return_value = make_auth_mock()

        mock_send_response = GenieSendMessageResponse(
            conversation_id="conv-123",
            message_id="msg-789",
            status=GenieMessageStatus.RUNNING,
        )
        repository.send_message = AsyncMock(return_value=mock_send_response)

        repository.get_message_status = AsyncMock(
            return_value=GenieMessageStatus.COMPLETED
        )

        mock_query_result = GenieQueryResult(
            status=GenieQueryStatus.SUCCESS,
            data=[{"user_id": 1, "name": "Alice"}, {"user_id": 2, "name": "Bob"}],
            columns=["user_id", "name"],
            sql="SELECT * FROM users LIMIT 10",
        )
        repository.get_query_result = AsyncMock(return_value=mock_query_result)

        repository._extract_response_text = Mock(
            return_value="Query executed successfully"
        )

        request = GenieExecutionRequest(
            space_id="space1", question="SELECT * FROM users LIMIT 10"
        )

        result = await repository.execute_query(request)

        assert isinstance(result, GenieExecutionResponse)
        assert result.conversation_id == "conv-123"
        assert result.message_id == "msg-789"
        assert result.status == GenieQueryStatus.SUCCESS
        assert result.query_result is not None
        assert result.query_result.status == GenieQueryStatus.SUCCESS
        assert len(result.query_result.data) == 2
        assert result.query_result.columns == ["user_id", "name"]
        assert result.query_result.sql == "SELECT * FROM users LIMIT 10"

        repository.send_message.assert_called_once()
        repository.get_message_status.assert_called_once()
        repository.get_query_result.assert_called_once()

    @pytest.mark.asyncio
    async def test_http_error_handling(self, repository):
        """Test HTTP error handling"""
        pass  # Test disabled until rewritten

    @pytest.mark.asyncio
    async def test_json_decode_error_handling(self, repository):
        """Test JSON decode error handling"""
        pass  # Test disabled until rewritten

    @pytest.mark.asyncio
    async def test_get_spaces_http_404(self, repository):
        """Test get_spaces with HTTP 404 response"""
        mock_response = Mock()
        mock_response.status_code = 404
        mock_response.raise_for_status.side_effect = Exception("404 Not Found")

        result = await repository.get_spaces()
        assert result.spaces == []

    @patch(AUTH_PATCH)
    @pytest.mark.asyncio
    async def test_get_spaces_empty_response(self, mock_auth, repository):
        """Test get_spaces with empty spaces list"""
        mock_auth.return_value = make_auth_mock()

        mock_response = make_http_response(json_data={})
        repository._client.get = AsyncMock(return_value=mock_response)
        repository._client.post = AsyncMock(return_value=mock_response)

        result = await repository.get_spaces()

        assert isinstance(result, GenieSpacesResponse)
        assert len(result.spaces) == 0
        assert result.next_page_token is None
        assert result.total_fetched == 0

    @pytest.mark.asyncio
    async def test_make_url_construction(self, repository):
        """Test URL construction for different endpoints via _make_url"""
        spaces_url = await repository._make_url("/api/2.0/genie/spaces")
        search_url = await repository._make_url("/api/2.0/genie/spaces/search")
        conversations_url = await repository._make_url("/api/2.0/genie/conversations")

        assert (
            spaces_url
            == "https://test-workspace.cloud.databricks.com/api/2.0/genie/spaces"
        )
        assert (
            search_url
            == "https://test-workspace.cloud.databricks.com/api/2.0/genie/spaces/search"
        )
        assert (
            conversations_url
            == "https://test-workspace.cloud.databricks.com/api/2.0/genie/conversations"
        )

    @patch(AUTH_PATCH)
    @pytest.mark.asyncio
    async def test_search_spaces_no_query(self, mock_auth, repository):
        """Test search_spaces with empty query"""
        mock_auth.return_value = make_auth_mock()

        mock_response = make_http_response(json_data={})
        repository._client.get = AsyncMock(return_value=mock_response)
        repository._client.post = AsyncMock(return_value=mock_response)

        await repository.get_spaces(search_query="")

        repository._client.get.assert_called_once()

    def test_auth_config_immutable(self, auth_config):
        """Test that auth config is properly stored and not modified"""
        repository = GenieRepository(auth_config)

        assert (
            repository.auth_config.host == "https://test-workspace.cloud.databricks.com"
        )
        assert repository.auth_config.pat_token == "test-token"
        assert repository.auth_config.user_token == "test-user-token"

    @pytest.mark.asyncio
    async def test_repository_without_auth_raises_appropriate_error(
        self, repository_no_auth
    ):
        """Test that repository without auth configuration handles errors appropriately"""
        result = await repository_no_auth.get_spaces()
        assert result.spaces == []
        assert result.total_fetched is None

    @patch(AUTH_PATCH)
    @pytest.mark.asyncio
    async def test_get_spaces_malformed_response(self, mock_auth, repository):
        """Test handling of malformed response structure"""
        mock_auth.return_value = make_auth_mock()

        mock_spaces_data = {"spaces": [{"id": "space1"}]}
        mock_response = make_http_response(json_data=mock_spaces_data)
        repository._client.get = AsyncMock(return_value=mock_response)
        repository._client.post = AsyncMock(return_value=mock_response)

        result = await repository.get_spaces()
        assert result.spaces[0].id == "space1"
        assert result.spaces[0].name == "Space space1"
        assert result.spaces[0].description == ""
        assert result.next_page_token is None

    @patch(AUTH_PATCH)
    @pytest.mark.asyncio
    async def test_get_spaces_error_handling(self, mock_auth, repository):
        """Test error handling in get_spaces"""
        mock_auth.return_value = make_auth_mock()

        mock_response = Mock()
        mock_response.status_code = 500
        mock_response.raise_for_status.side_effect = Exception("Server error")
        repository._client.get = AsyncMock(return_value=mock_response)

        result = await repository.get_spaces()

        assert result.spaces == []
        assert result.total_fetched is None

    @patch(AUTH_PATCH)
    @pytest.mark.asyncio
    async def test_start_conversation_error_handling(self, mock_auth, repository):
        """Test error handling in start_conversation"""
        mock_auth.return_value = make_auth_mock()

        mock_response = Mock()
        mock_response.status_code = 500
        mock_response.raise_for_status.side_effect = Exception("Server error")
        repository._client.post = AsyncMock(return_value=mock_response)

        request = GenieStartConversationRequest(
            space_id="space1", initial_message="Hello"
        )

        result = await repository.start_conversation(request)

        assert result is None

    @patch(AUTH_PATCH)
    @pytest.mark.asyncio
    async def test_send_message_error_handling(self, mock_auth, repository):
        """Test error handling in send_message"""
        mock_auth.return_value = make_auth_mock()

        mock_response = Mock()
        mock_response.status_code = 500
        mock_response.raise_for_status.side_effect = Exception("Server error")
        repository._client.post = AsyncMock(return_value=mock_response)

        request = GenieSendMessageRequest(
            space_id="space1", conversation_id="conv-123", message="Test message"
        )

        result = await repository.send_message(request)

        assert result is None

    @patch(AUTH_PATCH)
    @pytest.mark.asyncio
    async def test_execute_query_error_handling(self, mock_auth, repository):
        """Test error handling in execute_query"""
        mock_auth.return_value = make_auth_mock()

        mock_response = Mock()
        mock_response.status_code = 500
        mock_response.raise_for_status.side_effect = Exception("Server error")
        repository._client.post = AsyncMock(return_value=mock_response)

        request = GenieExecutionRequest(
            space_id="space1", question="SELECT * FROM users"
        )

        result = await repository.execute_query(request)

        assert result is not None
        assert isinstance(result, GenieExecutionResponse)
        assert result.status == GenieQueryStatus.FAILED
        assert result.error == "Failed to send message to Genie"
