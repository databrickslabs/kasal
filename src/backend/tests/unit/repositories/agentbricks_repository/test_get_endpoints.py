"""AgentBricksRepository.get_endpoints: listing and filtering serving endpoints."""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.repositories.agentbricks_repository import AgentBricksRepository
from src.schemas.agentbricks import (
    AgentBricksEndpointsRequest,
    AgentBricksEndpointsResponse,
)

from .support import make_agentbricks_endpoint_data, mock_get_endpoints_response


class TestGetEndpoints:
    """Tests for get_endpoints method."""

    @pytest.fixture
    def repo(self):
        """Create a repository instance."""
        return AgentBricksRepository()

    @pytest.mark.asyncio
    async def test_get_endpoints_success(self, repo):
        """Test successful endpoint retrieval."""
        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_response.json.return_value = {
            "endpoints": [
                {
                    "id": "ep-1",
                    "name": "agent-endpoint",
                    "state": {"ready": "READY"},
                    "config": {},
                }
            ]
        }
        mock_response.raise_for_status = MagicMock()

        with patch.object(
            repo, "_get_auth_headers", new_callable=AsyncMock
        ) as mock_auth:
            mock_auth.return_value = ({"Authorization": "Bearer token"}, None)

            with patch.object(repo, "_get_host", new_callable=AsyncMock) as mock_host:
                mock_host.return_value = "workspace.databricks.com"

                with patch.object(
                    repo._client,
                    "get",
                    new_callable=AsyncMock,
                    return_value=mock_response,
                ):
                    request = AgentBricksEndpointsRequest()
                    result = await repo.get_endpoints(request)

                    # The endpoint won't be returned because _is_agentbricks_endpoint returns False
                    # for a basic endpoint without agent indicators
                    assert isinstance(result, AgentBricksEndpointsResponse)

    @pytest.mark.asyncio
    async def test_get_endpoints_enriches_display_name_from_tiles(self, repo):
        """Regression: the opaque serving-endpoint name (mas-<id>-endpoint) must be
        enriched with the friendly Agent Bricks tile name for display, while name
        stays the execution identifier."""
        serving_resp = MagicMock()
        serving_resp.status_code = 200
        serving_resp.raise_for_status = MagicMock()
        serving_resp.json.return_value = {
            "endpoints": [
                {
                    "id": "e1",
                    "name": "mas-81a3c6bb-endpoint",
                    "state": {"ready": "READY"},
                    "config": {},
                }
            ]
        }
        tiles_resp = MagicMock()
        tiles_resp.status_code = 200
        tiles_resp.json.return_value = {
            "tiles": [
                {
                    "serving_endpoint_name": "mas-81a3c6bb-endpoint",
                    "name": "supervisor-agent-2026-06-21-21-25-55",
                }
            ]
        }

        with (
            patch.object(
                repo,
                "_get_auth_headers",
                new_callable=AsyncMock,
                return_value=({"Authorization": "Bearer t"}, None),
            ),
            patch.object(
                repo,
                "_get_host",
                new_callable=AsyncMock,
                return_value="ws.databricks.com",
            ),
            patch.object(
                repo._client,
                "get",
                new_callable=AsyncMock,
                side_effect=[serving_resp, tiles_resp],
            ),
        ):
            result = await repo.get_endpoints(
                AgentBricksEndpointsRequest(ready_only=False)
            )

        assert len(result.endpoints) == 1
        ep = result.endpoints[0]
        assert ep.name == "mas-81a3c6bb-endpoint"  # execution identifier unchanged
        assert (
            ep.display_name == "supervisor-agent-2026-06-21-21-25-55"
        )  # friendly name for UI

    @pytest.mark.asyncio
    async def test_get_endpoints_display_name_none_when_no_matching_tile(self, repo):
        """No matching tile (or /api/2.0/tiles unavailable) -> display_name stays None."""
        serving_resp = MagicMock()
        serving_resp.status_code = 200
        serving_resp.raise_for_status = MagicMock()
        serving_resp.json.return_value = {
            "endpoints": [
                {
                    "id": "e1",
                    "name": "mas-zzz-endpoint",
                    "state": {"ready": "READY"},
                    "config": {},
                }
            ]
        }
        tiles_resp = MagicMock()
        tiles_resp.status_code = 404  # older workspace without the tiles API
        tiles_resp.json.return_value = {}

        with (
            patch.object(
                repo,
                "_get_auth_headers",
                new_callable=AsyncMock,
                return_value=({"Authorization": "Bearer t"}, None),
            ),
            patch.object(
                repo,
                "_get_host",
                new_callable=AsyncMock,
                return_value="ws.databricks.com",
            ),
            patch.object(
                repo._client,
                "get",
                new_callable=AsyncMock,
                side_effect=[serving_resp, tiles_resp],
            ),
        ):
            result = await repo.get_endpoints(
                AgentBricksEndpointsRequest(ready_only=False)
            )

        assert result.endpoints[0].display_name is None

    @pytest.mark.asyncio
    async def test_get_endpoints_auth_failure(self, repo):
        """Test handling auth failure."""
        with patch.object(
            repo, "_get_auth_headers", new_callable=AsyncMock
        ) as mock_auth:
            mock_auth.return_value = (None, "Authentication failed")

            request = AgentBricksEndpointsRequest()
            result = await repo.get_endpoints(request)

            assert len(result.endpoints) == 0

    @pytest.mark.asyncio
    async def test_get_endpoints_permission_denied(self, repo):
        """Test handling 403 permission denied."""
        mock_response = MagicMock()
        mock_response.status_code = 403
        mock_response.text = "Forbidden"

        with patch.object(
            repo, "_get_auth_headers", new_callable=AsyncMock
        ) as mock_auth:
            mock_auth.return_value = ({"Authorization": "Bearer token"}, None)

            with patch.object(repo, "_get_host", new_callable=AsyncMock) as mock_host:
                mock_host.return_value = "workspace.databricks.com"

                with patch.object(
                    repo._client,
                    "get",
                    new_callable=AsyncMock,
                    return_value=mock_response,
                ):
                    request = AgentBricksEndpointsRequest()
                    result = await repo.get_endpoints(request)

                    assert len(result.endpoints) == 0

    @pytest.mark.asyncio
    async def test_get_endpoints_with_filtering(self, repo):
        """Test endpoint filtering."""
        # This test verifies the filtering logic
        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_response.json.return_value = {
            "endpoints": [
                {
                    "id": "ep-1",
                    "name": "mas-agent-1",
                    "state": {"ready": "READY"},
                    "creator": "user@example.com",
                },
                {
                    "id": "ep-2",
                    "name": "mas-agent-2",
                    "state": {"ready": "NOT_READY"},
                    "creator": "other@example.com",
                },
            ]
        }
        mock_response.raise_for_status = MagicMock()

        with patch.object(
            repo, "_get_auth_headers", new_callable=AsyncMock
        ) as mock_auth:
            mock_auth.return_value = ({"Authorization": "Bearer token"}, None)

            with patch.object(repo, "_get_host", new_callable=AsyncMock) as mock_host:
                mock_host.return_value = "workspace.databricks.com"

                with patch.object(
                    repo._client,
                    "get",
                    new_callable=AsyncMock,
                    return_value=mock_response,
                ):
                    # Test filtering by ready_only
                    request = AgentBricksEndpointsRequest(ready_only=True)
                    result = await repo.get_endpoints(request)

                    # Only ready endpoints should be returned
                    ready_endpoints = [
                        ep for ep in result.endpoints if ep.state == "READY"
                    ]
                    assert len(ready_endpoints) == len(result.endpoints)

    @pytest.mark.asyncio
    async def test_get_endpoints_non_agentbricks_filtered_out(self, repo):
        """Test that non-agentbricks endpoints are skipped (line 230 continue)."""
        endpoints_data = [
            # This one IS an agentbricks endpoint (name starts with "mas-")
            make_agentbricks_endpoint_data("ep-1", "mas-my-agent", state_ready="READY"),
            # This one is NOT an agentbricks endpoint
            {
                "id": "ep-2",
                "name": "regular-serving-endpoint",
                "state": {"ready": "READY"},
                "config": {
                    "served_entities": [
                        {"model_name": "some-model", "model_version": "1"}
                    ]
                },
            },
        ]
        mock_response = mock_get_endpoints_response(endpoints_data)

        with patch.object(
            repo, "_get_auth_headers", new_callable=AsyncMock
        ) as mock_auth:
            mock_auth.return_value = ({"Authorization": "Bearer token"}, None)

            with patch.object(repo, "_get_host", new_callable=AsyncMock) as mock_host:
                mock_host.return_value = "workspace.databricks.com"

                with patch.object(
                    repo._client,
                    "get",
                    new_callable=AsyncMock,
                    return_value=mock_response,
                ):
                    request = AgentBricksEndpointsRequest(ready_only=False)
                    result = await repo.get_endpoints(request)

                    # Only the agentbricks endpoint should be present
                    assert len(result.endpoints) == 1
                    assert result.endpoints[0].id == "ep-1"

    @pytest.mark.asyncio
    async def test_get_endpoints_state_parsing_unknown(self, repo):
        """Test state parsing for non-READY/NOT_READY states (line 244)."""
        endpoints_data = [
            make_agentbricks_endpoint_data(
                "ep-1", "mas-updating-agent", config_update="UPDATING"
            ),
        ]
        mock_response = mock_get_endpoints_response(endpoints_data)

        with patch.object(
            repo, "_get_auth_headers", new_callable=AsyncMock
        ) as mock_auth:
            mock_auth.return_value = ({"Authorization": "Bearer token"}, None)

            with patch.object(repo, "_get_host", new_callable=AsyncMock) as mock_host:
                mock_host.return_value = "workspace.databricks.com"

                with patch.object(
                    repo._client,
                    "get",
                    new_callable=AsyncMock,
                    return_value=mock_response,
                ):
                    request = AgentBricksEndpointsRequest(ready_only=False)
                    result = await repo.get_endpoints(request)

                    assert len(result.endpoints) == 1
                    # state_str falls to else branch: state_data.get("config_update") or "NOT_UPDATING"
                    assert result.endpoints[0].state == "UPDATING"

    @pytest.mark.asyncio
    async def test_get_endpoints_state_parsing_fallback_not_updating(self, repo):
        """Test state parsing defaults to NOT_UPDATING when no config_update present."""
        endpoints_data = [
            make_agentbricks_endpoint_data("ep-1", "mas-agent-unknown"),
        ]
        mock_response = mock_get_endpoints_response(endpoints_data)

        with patch.object(
            repo, "_get_auth_headers", new_callable=AsyncMock
        ) as mock_auth:
            mock_auth.return_value = ({"Authorization": "Bearer token"}, None)

            with patch.object(repo, "_get_host", new_callable=AsyncMock) as mock_host:
                mock_host.return_value = "workspace.databricks.com"

                with patch.object(
                    repo._client,
                    "get",
                    new_callable=AsyncMock,
                    return_value=mock_response,
                ):
                    request = AgentBricksEndpointsRequest(ready_only=False)
                    result = await repo.get_endpoints(request)

                    assert len(result.endpoints) == 1
                    assert result.endpoints[0].state == "NOT_UPDATING"

    @pytest.mark.asyncio
    async def test_get_endpoints_filter_by_endpoint_ids(self, repo):
        """Test filtering by specific endpoint IDs (lines 274-278)."""
        endpoints_data = [
            make_agentbricks_endpoint_data("ep-1", "mas-agent-1", state_ready="READY"),
            make_agentbricks_endpoint_data("ep-2", "mas-agent-2", state_ready="READY"),
            make_agentbricks_endpoint_data("ep-3", "mas-agent-3", state_ready="READY"),
        ]
        mock_response = mock_get_endpoints_response(endpoints_data)

        with patch.object(
            repo, "_get_auth_headers", new_callable=AsyncMock
        ) as mock_auth:
            mock_auth.return_value = ({"Authorization": "Bearer token"}, None)

            with patch.object(repo, "_get_host", new_callable=AsyncMock) as mock_host:
                mock_host.return_value = "workspace.databricks.com"

                with patch.object(
                    repo._client,
                    "get",
                    new_callable=AsyncMock,
                    return_value=mock_response,
                ):
                    request = AgentBricksEndpointsRequest(
                        ready_only=False, endpoint_ids=["ep-1", "ep-3"]
                    )
                    result = await repo.get_endpoints(request)

                    assert len(result.endpoints) == 2
                    ids = {ep.id for ep in result.endpoints}
                    assert ids == {"ep-1", "ep-3"}
                    assert result.filtered is True

    @pytest.mark.asyncio
    async def test_get_endpoints_filter_by_search_query(self, repo):
        """Test filtering by search query matching name or creator (lines 282-288)."""
        endpoints_data = [
            make_agentbricks_endpoint_data(
                "ep-1",
                "mas-agent-alpha",
                state_ready="READY",
                creator="alice@example.com",
            ),
            make_agentbricks_endpoint_data(
                "ep-2", "mas-agent-beta", state_ready="READY", creator="bob@example.com"
            ),
            make_agentbricks_endpoint_data(
                "ep-3",
                "mas-agent-gamma",
                state_ready="READY",
                creator="alice@example.com",
            ),
        ]
        mock_response = mock_get_endpoints_response(endpoints_data)

        with patch.object(
            repo, "_get_auth_headers", new_callable=AsyncMock
        ) as mock_auth:
            mock_auth.return_value = ({"Authorization": "Bearer token"}, None)

            with patch.object(repo, "_get_host", new_callable=AsyncMock) as mock_host:
                mock_host.return_value = "workspace.databricks.com"

                with patch.object(
                    repo._client,
                    "get",
                    new_callable=AsyncMock,
                    return_value=mock_response,
                ):
                    # Search by name
                    request = AgentBricksEndpointsRequest(
                        ready_only=False, search_query="alpha"
                    )
                    result = await repo.get_endpoints(request)

                    assert len(result.endpoints) == 1
                    assert result.endpoints[0].name == "mas-agent-alpha"
                    assert result.filtered is True

    @pytest.mark.asyncio
    async def test_get_endpoints_filter_by_search_query_creator_match(self, repo):
        """Test search query matching on creator field."""
        endpoints_data = [
            make_agentbricks_endpoint_data(
                "ep-1",
                "mas-agent-one",
                state_ready="READY",
                creator="alice@example.com",
            ),
            make_agentbricks_endpoint_data(
                "ep-2", "mas-agent-two", state_ready="READY", creator="bob@example.com"
            ),
        ]
        mock_response = mock_get_endpoints_response(endpoints_data)

        with patch.object(
            repo, "_get_auth_headers", new_callable=AsyncMock
        ) as mock_auth:
            mock_auth.return_value = ({"Authorization": "Bearer token"}, None)

            with patch.object(repo, "_get_host", new_callable=AsyncMock) as mock_host:
                mock_host.return_value = "workspace.databricks.com"

                with patch.object(
                    repo._client,
                    "get",
                    new_callable=AsyncMock,
                    return_value=mock_response,
                ):
                    # Search by creator
                    request = AgentBricksEndpointsRequest(
                        ready_only=False, search_query="bob"
                    )
                    result = await repo.get_endpoints(request)

                    assert len(result.endpoints) == 1
                    assert result.endpoints[0].creator == "bob@example.com"

    @pytest.mark.asyncio
    async def test_get_endpoints_filter_by_creator_filter(self, repo):
        """Test filtering by creator_filter (lines 292-296)."""
        endpoints_data = [
            make_agentbricks_endpoint_data(
                "ep-1", "mas-agent-1", state_ready="READY", creator="alice@example.com"
            ),
            make_agentbricks_endpoint_data(
                "ep-2", "mas-agent-2", state_ready="READY", creator="bob@example.com"
            ),
            make_agentbricks_endpoint_data(
                "ep-3", "mas-agent-3", state_ready="READY", creator="alice@example.com"
            ),
        ]
        mock_response = mock_get_endpoints_response(endpoints_data)

        with patch.object(
            repo, "_get_auth_headers", new_callable=AsyncMock
        ) as mock_auth:
            mock_auth.return_value = ({"Authorization": "Bearer token"}, None)

            with patch.object(repo, "_get_host", new_callable=AsyncMock) as mock_host:
                mock_host.return_value = "workspace.databricks.com"

                with patch.object(
                    repo._client,
                    "get",
                    new_callable=AsyncMock,
                    return_value=mock_response,
                ):
                    request = AgentBricksEndpointsRequest(
                        ready_only=False, creator_filter="alice"
                    )
                    result = await repo.get_endpoints(request)

                    assert len(result.endpoints) == 2
                    for ep in result.endpoints:
                        assert "alice" in ep.creator.lower()
                    assert result.filtered is True

    @pytest.mark.asyncio
    async def test_get_endpoints_exception_handling(self, repo):
        """Test exception handling in get_endpoints (lines 306-308)."""
        with patch.object(
            repo, "_get_auth_headers", new_callable=AsyncMock
        ) as mock_auth:
            mock_auth.side_effect = Exception("Unexpected error")

            request = AgentBricksEndpointsRequest()
            result = await repo.get_endpoints(request)

            assert isinstance(result, AgentBricksEndpointsResponse)
            assert len(result.endpoints) == 0

    @pytest.mark.asyncio
    async def test_get_endpoints_ready_only_filters_not_ready(self, repo):
        """Test that ready_only=True filters out non-READY endpoints (lines 274-278)."""
        endpoints_data = [
            make_agentbricks_endpoint_data(
                "ep-1", "mas-agent-ready", state_ready="READY"
            ),
            make_agentbricks_endpoint_data(
                "ep-2", "mas-agent-not-ready", state_ready="NOT_READY"
            ),
        ]
        mock_response = mock_get_endpoints_response(endpoints_data)

        with patch.object(
            repo, "_get_auth_headers", new_callable=AsyncMock
        ) as mock_auth:
            mock_auth.return_value = ({"Authorization": "Bearer token"}, None)

            with patch.object(repo, "_get_host", new_callable=AsyncMock) as mock_host:
                mock_host.return_value = "workspace.databricks.com"

                with patch.object(
                    repo._client,
                    "get",
                    new_callable=AsyncMock,
                    return_value=mock_response,
                ):
                    request = AgentBricksEndpointsRequest(ready_only=True)
                    result = await repo.get_endpoints(request)

                    assert len(result.endpoints) == 1
                    assert result.endpoints[0].state == "READY"
                    assert result.filtered is True
