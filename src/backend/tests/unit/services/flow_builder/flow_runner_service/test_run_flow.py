"""FlowRunnerService.run_flow: config nodes, database loading, saved-flow hydration and failures."""

import uuid
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from src.core.exceptions import KasalError
from src.schemas.flow_execution import FlowExecutionStatus
from src.services.flow_builder.flow_runner_service import FlowRunnerService


class TestRunFlow:
    """Tests for run_flow method."""

    @pytest.fixture
    def mock_session(self):
        """Create mock async session."""
        return MagicMock(spec=AsyncSession)

    @pytest.fixture
    def service(self, mock_session):
        """Create FlowRunnerService instance."""
        with patch(
            "src.services.flow_builder.flow_runner_service.FlowExecutionService"
        ) as mock_exec_svc:
            with patch(
                "src.services.flow_builder.flow_runner_service.FlowRepository"
            ) as mock_flow_repo:
                svc = FlowRunnerService(mock_session)
                svc.flow_execution_service = mock_exec_svc.return_value
                svc.flow_repo = mock_flow_repo.return_value
                svc.flow_repo.get = AsyncMock(return_value=None)
                return svc

    @pytest.mark.asyncio
    async def test_run_flow_with_config_nodes(self, service):
        """Test running flow with nodes in config."""
        flow_id = str(uuid.uuid4())
        mock_execution = MagicMock()
        mock_execution.id = 1

        service.flow_execution_service.create_execution = AsyncMock(
            return_value=mock_execution
        )

        config = {
            "nodes": [{"id": "node-1", "type": "crew"}],
            "edges": [],
            "flow_config": {"startingPoints": [{"nodeId": "node-1"}]},
        }

        with patch.object(
            service, "_run_flow_execution", new_callable=AsyncMock
        ) as mock_run:
            mock_run.return_value = {"success": True, "result": {"output": "test"}}

            result = await service.run_flow(
                flow_id=flow_id, job_id="job-123", run_name="test-run", config=config
            )

        assert result["status"] == FlowExecutionStatus.COMPLETED

    @pytest.mark.asyncio
    async def test_run_flow_loads_from_database(self, service):
        """Test that flow data is loaded from database when not in config."""
        flow_id = uuid.uuid4()
        mock_flow = MagicMock()
        mock_flow.nodes = [{"id": "node-1"}]
        mock_flow.edges = []
        mock_flow.flow_config = {"startingPoints": []}
        mock_flow.group_id = "group-1"

        mock_execution = MagicMock()
        mock_execution.id = 1

        service.flow_repo.get = AsyncMock(return_value=mock_flow)
        service.flow_execution_service.create_execution = AsyncMock(
            return_value=mock_execution
        )

        with patch.object(
            service, "_run_flow_execution", new_callable=AsyncMock
        ) as mock_run:
            mock_run.return_value = {"success": True, "result": {}}

            await service.run_flow(
                flow_id=flow_id,
                job_id="job-123",
                config={"group_context": SimpleNamespace(group_ids=["group-1"])},
            )

        service.flow_repo.get.assert_called_once()

    @pytest.mark.asyncio
    async def test_run_flow_not_found(self, service):
        """Test handling when flow not found in database."""
        flow_id = uuid.uuid4()
        service.flow_repo.get = AsyncMock(return_value=None)

        with pytest.raises(KasalError) as exc_info:
            await service.run_flow(flow_id=flow_id, job_id="job-123", config={})

        assert exc_info.value.status_code == 404

    @pytest.mark.asyncio
    async def test_run_flow_invalid_uuid(self, service):
        """Test handling of invalid UUID format."""
        with pytest.raises(KasalError) as exc_info:
            await service.run_flow(
                flow_id="not-a-valid-uuid", job_id="job-123", config={}
            )

        assert exc_info.value.status_code == 400

    @pytest.mark.asyncio
    async def test_run_flow_dynamic_no_nodes(self, service):
        """Test dynamic flow with no nodes raises error."""
        with pytest.raises(KasalError) as exc_info:
            await service.run_flow(flow_id=None, job_id="job-123", config={"nodes": []})

        assert exc_info.value.status_code == 400

    @pytest.mark.asyncio
    async def test_run_flow_failed_execution(self, service):
        """Test handling of failed flow execution."""
        flow_id = str(uuid.uuid4())
        mock_execution = MagicMock()
        mock_execution.id = 1

        service.flow_execution_service.create_execution = AsyncMock(
            return_value=mock_execution
        )

        config = {
            "nodes": [{"id": "node-1"}],
            "edges": [],
            "flow_config": {"startingPoints": []},
        }

        with patch.object(
            service, "_run_flow_execution", new_callable=AsyncMock
        ) as mock_run:
            mock_run.return_value = {"success": False, "error": "Execution failed"}

            result = await service.run_flow(
                flow_id=flow_id, job_id="job-123", config=config
            )

        assert result["status"] == FlowExecutionStatus.FAILED
        assert "failed" in result["message"].lower()

    @pytest.mark.asyncio
    async def test_run_flow_extracts_flow_id_from_config(self, service):
        """Test that flow_id is extracted from config when not provided."""
        flow_id = str(uuid.uuid4())
        mock_flow = MagicMock()
        mock_flow.nodes = [{"id": "node-1"}]
        mock_flow.edges = []
        mock_flow.flow_config = {}
        mock_flow.group_id = "group-1"

        mock_execution = MagicMock()
        mock_execution.id = 1

        service.flow_repo.get = AsyncMock(return_value=mock_flow)
        service.flow_execution_service.create_execution = AsyncMock(
            return_value=mock_execution
        )

        with patch.object(
            service, "_run_flow_execution", new_callable=AsyncMock
        ) as mock_run:
            mock_run.return_value = {"success": True, "result": {}}

            await service.run_flow(
                flow_id=None,
                job_id="job-123",
                config={
                    "flow_id": flow_id,
                    "group_context": SimpleNamespace(group_ids=["group-1"]),
                },
            )


@pytest.mark.asyncio
async def test_saved_flow_hydrates_with_async_repository_and_preserves_selection():
    from src.services.flow_builder.saved_flow_config import hydrate_saved_flow

    repository = object()
    saved = {
        "nodes": [{"id": "crew-1"}],
        "edges": [{"id": "edge-1"}],
        "flow_config": {"startingPoints": ["old"], "listeners": [{"id": "listener"}]},
    }
    flow = SimpleNamespace(
        repositories={"flow": repository}, load_flow=AsyncMock(return_value=saved)
    )
    config = {"flow_config": {"startingPoints": ["selected"], "custom": True}}
    await hydrate_saved_flow(flow, config)
    flow.load_flow.assert_awaited_once_with(repository=repository)
    assert config["nodes"] == saved["nodes"]
    assert config["edges"] == saved["edges"]
    assert config["flow_config"] == {
        "startingPoints": ["selected"],
        "custom": True,
        "listeners": [{"id": "listener"}],
    }
    assert saved["flow_config"]["startingPoints"] == ["old"]


@pytest.mark.asyncio
async def test_saved_flow_missing_nodes_cannot_start_empty_execution():
    from src.services.flow_builder.saved_flow_config import hydrate_saved_flow

    flow = SimpleNamespace(
        repositories={"flow": object()}, load_flow=AsyncMock(return_value={"nodes": []})
    )
    config = {}
    with pytest.raises(ValueError, match="no nodes"):
        await hydrate_saved_flow(flow, config)
    assert config == {}
