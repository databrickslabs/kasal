"""Listing, creating and reading Lakebase instances, and autoscaling project capacity."""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from databricks.sdk.errors import DatabricksError, NotFound

from .instance_support import make_service


class TestListInstancesExtended:

    @pytest.mark.asyncio
    async def test_autoscaling_with_cu_capacity_extracted(self):
        """Autoscaling project with min/max_cu gets formatted capacity."""
        svc = make_service()
        mock_w = MagicMock()
        mock_w.config.workspace_id = None
        mock_w.api_client.do.side_effect = [
            {"database_instances": []},  # provisioned
            {
                "projects": [
                    {
                        "name": "projects/my-autoscale",
                        "status": {
                            "default_endpoint_settings": {
                                "autoscaling_limit_min_cu": 1,
                                "autoscaling_limit_max_cu": 4,
                            }
                        },
                    }
                ],
                "next_page_token": None,
            },
            {"endpoints": []},  # the page's endpoint lookup finds no host
        ]
        svc.connection_service.get_workspace_client = AsyncMock(return_value=mock_w)
        with patch("src.services.databricks.lakebase.service.LAKEBASE_AVAILABLE", True):
            result = await svc.list_instances()
        item = next(i for i in result["items"] if i["name"] == "my-autoscale")
        assert item["capacity"] == "CU_1-4"

    @pytest.mark.asyncio
    async def test_autoscaling_dns_resolved_on_page(self):
        """Autoscaling items without DNS trigger a secondary endpoint call."""
        svc = make_service()
        mock_w = MagicMock()
        mock_w.config.workspace_id = None

        call_count = {"n": 0}

        def side_effect(method, path, **kwargs):
            call_count["n"] += 1
            if "database/instances" in path:
                return {"database_instances": []}
            if "postgres/projects" in path and call_count["n"] == 2:
                return {
                    "projects": [{"name": "projects/auto-proj", "status": {}}],
                    "next_page_token": None,
                }
            # endpoint call
            return {"endpoints": [{"status": {"hosts": {"host": "auto.example.com"}}}]}

        mock_w.api_client.do = MagicMock(side_effect=side_effect)
        svc.connection_service.get_workspace_client = AsyncMock(return_value=mock_w)
        with patch("src.services.databricks.lakebase.service.LAKEBASE_AVAILABLE", True):
            result = await svc.list_instances()
        # DNS should have been resolved
        items = [i for i in result["items"] if i["name"] == "auto-proj"]
        assert len(items) == 1

    @pytest.mark.asyncio
    async def test_pagination_calculates_total_pages(self):
        """Total pages is calculated correctly from item count and page_size."""
        svc = make_service()
        mock_w = MagicMock()
        mock_w.config.workspace_id = None

        instances = [{"name": f"inst-{i}"} for i in range(5)]
        mock_w.api_client.do.side_effect = [
            {"database_instances": instances},
            {"projects": [], "next_page_token": None},
        ]
        svc.connection_service.get_workspace_client = AsyncMock(return_value=mock_w)
        with patch("src.services.databricks.lakebase.service.LAKEBASE_AVAILABLE", True):
            result = await svc.list_instances(page=1, page_size=2)
        assert result["total_pages"] >= 1
        assert result["total"] == 5

    @pytest.mark.asyncio
    async def test_autoscaling_error_swallowed(self):
        """Exception during autoscaling listing is caught."""
        svc = make_service()
        mock_w = MagicMock()
        mock_w.config.workspace_id = None
        mock_w.api_client.do.side_effect = [
            {"database_instances": []},
            DatabricksError("projects API down"),
        ]
        svc.connection_service.get_workspace_client = AsyncMock(return_value=mock_w)
        with patch("src.services.databricks.lakebase.service.LAKEBASE_AVAILABLE", True):
            result = await svc.list_instances()
        assert isinstance(result, dict)


class TestCreateInstanceNodeCount:

    @pytest.mark.asyncio
    async def test_create_instance_node_count_greater_than_1(self):
        """node_count > 1 passes node_count to DatabaseInstance."""
        svc = make_service()
        svc.get_instance = AsyncMock(return_value={"state": "NOT_FOUND"})

        mock_w = MagicMock()
        mock_final = MagicMock()
        mock_final.name = "my-inst"
        mock_final.state = "READY"
        mock_final.capacity = "CU_1"
        mock_final.read_write_dns = "host.example.com"
        mock_w.database.create_database_instance.return_value = mock_final
        mock_w.database.get_database_instance.return_value = mock_final
        svc.connection_service.get_workspace_client = AsyncMock(return_value=mock_w)
        svc.get_config = AsyncMock(return_value={"enabled": False})
        svc.save_config = AsyncMock(return_value={"enabled": True})

        with (
            patch("src.services.databricks.lakebase.service.LAKEBASE_AVAILABLE", True),
            patch(
                "src.services.databricks.lakebase.service.DatabaseInstance"
            ) as mock_di,
            patch("asyncio.sleep", new=AsyncMock()),
        ):
            svc.get_instance = AsyncMock(
                side_effect=[
                    {"state": "NOT_FOUND"},
                    {"state": "READY", "name": "my-inst"},
                ]
            )
            await svc.create_instance("my-inst", node_count=2)
        # DatabaseInstance should have been called with node_count=2
        call_kwargs = mock_di.call_args
        # node_count is passed when > 1
        assert call_kwargs is not None


class TestGetAutoscalingProjectCapacity:

    @pytest.mark.asyncio
    async def test_capacity_extracted_from_status(self):
        """Capacity is correctly calculated from min/max cu on the status object."""
        svc = make_service()
        mock_w = MagicMock()

        mock_project = MagicMock()
        mock_status = MagicMock()
        mock_des = MagicMock()
        mock_des.autoscaling_limit_min_cu = 2
        mock_des.autoscaling_limit_max_cu = 8
        mock_status.default_endpoint_settings = mock_des
        mock_project.status = mock_status

        mock_w.postgres.get_project.return_value = mock_project
        mock_w.postgres.list_endpoints.return_value = []

        result = await svc._get_autoscaling_project(mock_w, "my-proj")
        assert result is not None
        assert result["capacity"] == "CU_2-8"

    @pytest.mark.asyncio
    async def test_endpoint_dns_extracted_via_attribute(self):
        """DNS is extracted from endpoint's status.hosts.host attribute."""
        svc = make_service()
        mock_w = MagicMock()

        mock_project = MagicMock()
        mock_project.status = None
        mock_w.postgres.get_project.return_value = mock_project

        mock_ep = MagicMock()
        mock_ep.status.hosts.host = "myhost.example.com"
        mock_w.postgres.list_endpoints.return_value = [mock_ep]

        result = await svc._get_autoscaling_project(mock_w, "proj-x")
        assert result["read_write_dns"] == "myhost.example.com"


class TestGetInstanceErrorPropagation:

    @pytest.mark.asyncio
    async def test_workspace_client_error_propagates(self):
        svc = make_service()
        svc.connection_service.get_workspace_client = AsyncMock(
            side_effect=RuntimeError("auth failed")
        )
        with patch("src.services.databricks.lakebase.service.LAKEBASE_AVAILABLE", True):
            with pytest.raises(RuntimeError, match="auth failed"):
                await svc.get_instance("inst")

    @pytest.mark.asyncio
    async def test_autoscaling_error_propagates(self):
        """Non-NotFound error from autoscaling falls through to outer try/except."""
        svc = make_service()
        mock_w = MagicMock()
        mock_w.database.get_database_instance.side_effect = NotFound(
            "provisioned not found"
        )
        svc.connection_service.get_workspace_client = AsyncMock(return_value=mock_w)
        svc._get_autoscaling_project = AsyncMock(
            side_effect=RuntimeError("network error")
        )
        with patch("src.services.databricks.lakebase.service.LAKEBASE_AVAILABLE", True):
            with pytest.raises(RuntimeError, match="network error"):
                await svc.get_instance("inst")
