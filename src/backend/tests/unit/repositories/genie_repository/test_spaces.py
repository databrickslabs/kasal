"""GenieRepository: listing spaces and reading one space's details."""

from unittest.mock import AsyncMock, Mock, patch

import pytest

from src.repositories.genie_repository import GenieRepository
from src.schemas.genie import GenieAuthConfig, GenieSpace, GenieSpacesResponse

from .support import AUTH_PATCH, make_auth_mock, make_http_response


class TestGetSpacesAdvanced:
    """Advanced tests for get_spaces() covering pagination, filtering, and edge cases."""

    @pytest.fixture
    def repo(self):
        config = GenieAuthConfig(
            host="https://test.databricks.com", pat_token="test-token"
        )
        return GenieRepository(config)

    @patch(AUTH_PATCH)
    @pytest.mark.asyncio
    async def test_get_spaces_403_permission_denied(self, mock_get_auth, repo):
        """Test get_spaces returns empty on 403 (covers lines 232-234)."""
        mock_get_auth.return_value = make_auth_mock()

        mock_response = make_http_response(status_code=403, text="Forbidden")
        repo._client.get = AsyncMock(return_value=mock_response)

        result = await repo.get_spaces()

        assert isinstance(result, GenieSpacesResponse)
        assert result.spaces == []

    @patch(AUTH_PATCH)
    @pytest.mark.asyncio
    async def test_get_spaces_list_response_format(self, mock_get_auth, repo):
        """Test get_spaces handles list response format (covers lines 246-248)."""
        mock_get_auth.return_value = make_auth_mock()

        list_data = [
            {"id": "s1", "name": "Space 1", "description": "Desc 1"},
            {"id": "s2", "name": "Space 2", "description": "Desc 2"},
        ]
        mock_response = make_http_response(json_data=list_data)
        repo._client.get = AsyncMock(return_value=mock_response)

        result = await repo.get_spaces()

        assert len(result.spaces) == 2
        assert result.spaces[0].id == "s1"
        assert result.spaces[1].id == "s2"

    @patch(AUTH_PATCH)
    @pytest.mark.asyncio
    async def test_get_spaces_fetch_all_pagination(self, mock_get_auth, repo):
        """Test get_spaces with fetch_all=True loops through pages (covers line 278)."""
        mock_get_auth.return_value = make_auth_mock()

        page1_data = {
            "spaces": [{"id": "s1", "name": "Space 1"}],
            "next_page_token": "page2-token",
        }
        page2_data = {
            "spaces": [{"id": "s2", "name": "Space 2"}],
            "next_page_token": None,
        }

        mock_resp1 = make_http_response(json_data=page1_data)
        mock_resp2 = make_http_response(json_data=page2_data)
        repo._client.get = AsyncMock(side_effect=[mock_resp1, mock_resp2])

        result = await repo.get_spaces(fetch_all=True)

        assert len(result.spaces) == 2
        assert result.spaces[0].id == "s1"
        assert result.spaces[1].id == "s2"
        assert repo._client.get.call_count == 2
        assert result.next_page_token is None
        assert result.has_more is False

    @patch(AUTH_PATCH)
    @pytest.mark.asyncio
    async def test_get_spaces_filter_by_space_ids(self, mock_get_auth, repo):
        """Test get_spaces filters by specific space_ids (covers lines 305-310)."""
        mock_get_auth.return_value = make_auth_mock()

        mock_data = {
            "spaces": [
                {"id": "s1", "name": "Space 1"},
                {"id": "s2", "name": "Space 2"},
                {"id": "s3", "name": "Space 3"},
            ]
        }
        mock_response = make_http_response(json_data=mock_data)
        repo._client.get = AsyncMock(return_value=mock_response)

        result = await repo.get_spaces(space_ids=["s1", "s3"], enabled_only=False)

        assert len(result.spaces) == 2
        assert result.spaces[0].id == "s1"
        assert result.spaces[1].id == "s3"
        assert result.filtered is True

    @patch(AUTH_PATCH)
    @pytest.mark.asyncio
    async def test_get_spaces_search_with_fetch_all_returns_none_token(
        self, mock_get_auth, repo
    ):
        """Test get_spaces with fetch_all returns None token (covers line 325)."""
        mock_get_auth.return_value = make_auth_mock()

        mock_data = {
            "spaces": [{"id": "s1", "name": "Test Space"}],
            "next_page_token": None,
        }
        mock_response = make_http_response(json_data=mock_data)
        repo._client.get = AsyncMock(return_value=mock_response)

        result = await repo.get_spaces(fetch_all=True, enabled_only=False)

        assert result.next_page_token is None

    @patch(AUTH_PATCH)
    @pytest.mark.asyncio
    async def test_get_spaces_search_fetches_all_pages(self, mock_get_auth, repo):
        """Test get_spaces with search_query fetches all pages for client-side filtering."""
        mock_get_auth.return_value = make_auth_mock()

        # Create 5 pages, last one without next_page_token
        pages = []
        for i in range(5):
            data = {
                "spaces": [{"id": f"s{i}", "name": f"Space {i}"}],
                "next_page_token": f"token-{i+1}" if i < 4 else None,
            }
            pages.append(make_http_response(json_data=data))

        repo._client.get = AsyncMock(side_effect=pages)

        result = await repo.get_spaces(search_query="Space", enabled_only=False)

        # Should fetch all 5 pages (no artificial cap)
        assert repo._client.get.call_count == 5
        # All pages fetched, so no pagination token
        assert result.next_page_token is None
        assert result.has_more is False
        assert len(result.spaces) == 5

    @patch(AUTH_PATCH)
    @pytest.mark.asyncio
    async def test_get_spaces_search_filters_by_description(self, mock_get_auth, repo):
        """Test search_query matches on description too."""
        mock_get_auth.return_value = make_auth_mock()

        mock_data = {
            "spaces": [
                {
                    "id": "s1",
                    "name": "Alpha",
                    "description": "Contains the keyword special",
                },
                {"id": "s2", "name": "Beta", "description": "Nothing here"},
            ]
        }
        mock_response = make_http_response(json_data=mock_data)
        repo._client.get = AsyncMock(return_value=mock_response)

        result = await repo.get_spaces(search_query="special", enabled_only=False)

        assert len(result.spaces) == 1
        assert result.spaces[0].id == "s1"


class TestGetSpaceDetails:
    """Tests for get_space_details() (covers lines 358-381)."""

    @pytest.fixture
    def repo(self):
        config = GenieAuthConfig(host="https://test.databricks.com", pat_token="tok")
        return GenieRepository(config)

    @patch(AUTH_PATCH)
    @pytest.mark.asyncio
    async def test_get_space_details_success(self, mock_get_auth, repo):
        """Test successful get_space_details (covers lines 358-377)."""
        mock_get_auth.return_value = make_auth_mock()

        space_data = {
            "id": "space-abc",
            "name": "My Space",
            "description": "A test space",
            "type": "data",
            "enabled": True,
            "owner": "user@example.com",
            "workspace_id": "ws-123",
        }
        mock_response = make_http_response(json_data=space_data)
        repo._client.get = AsyncMock(return_value=mock_response)

        result = await repo.get_space_details("space-abc")

        assert isinstance(result, GenieSpace)
        assert result.id == "space-abc"
        assert result.name == "My Space"
        assert result.description == "A test space"
        assert result.type == "data"
        assert result.enabled is True
        assert result.owner == "user@example.com"
        assert result.workspace_id == "ws-123"

    @patch(AUTH_PATCH)
    @pytest.mark.asyncio
    async def test_get_space_details_auth_error(self, mock_get_auth, repo):
        """Test get_space_details returns None on auth error (covers lines 360-362)."""
        mock_get_auth.return_value = None

        result = await repo.get_space_details("space-abc")
        assert result is None

    @patch(AUTH_PATCH)
    @pytest.mark.asyncio
    async def test_get_space_details_exception(self, mock_get_auth, repo):
        """Test get_space_details returns None on exception (covers lines 379-381)."""
        mock_get_auth.return_value = make_auth_mock()

        mock_response = Mock()
        mock_response.raise_for_status.side_effect = Exception("Not found")
        repo._client.get = AsyncMock(return_value=mock_response)

        result = await repo.get_space_details("bad-id")
        assert result is None
