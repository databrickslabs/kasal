"""FlowRunnerService dynamic-flow and flow-execution runs: success, kickoff errors and starting points."""

import uuid
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from sqlalchemy.exc import OperationalError
from sqlalchemy.ext.asyncio import AsyncSession

from src.services.flow_builder.flow_runner_service import FlowRunnerService


class TestRunDynamicFlow:
    """Tests for _run_dynamic_flow method."""

    @pytest.fixture
    def mock_session(self):
        """Create mock async session."""
        return MagicMock(spec=AsyncSession)

    @pytest.mark.asyncio
    async def test_run_dynamic_flow_success(self, mock_session):
        """Test successful dynamic flow execution."""
        with patch(
            "src.services.flow_builder.flow_runner_service._smart_db_session"
        ) as mock_factory:
            mock_new_session = MagicMock()
            mock_context = MagicMock()
            mock_context.__aenter__ = AsyncMock(return_value=mock_new_session)
            mock_context.__aexit__ = AsyncMock(return_value=None)
            mock_factory.return_value = mock_context

            with patch(
                "src.services.flow_builder.flow_runner_service.FlowExecutionService"
            ) as mock_exec_svc:
                mock_exec_svc_instance = MagicMock()
                mock_exec_svc_instance.update_execution_status = AsyncMock()
                mock_exec_svc.return_value = mock_exec_svc_instance

                with patch(
                    "src.services.flow_builder.backend_flow.BackendFlow"
                ) as mock_backend:
                    mock_flow = MagicMock()
                    mock_flow.kickoff = AsyncMock(
                        return_value={
                            "success": True,
                            "result": {"output": "test result"},
                        }
                    )
                    mock_backend.return_value = mock_flow

                    with (
                        patch("src.services.settings.api_keys.ApiKeysService"),
                        patch("os.makedirs"),
                    ):
                        service = FlowRunnerService(mock_session)

                        config = {
                            "nodes": [{"id": "node-1", "type": "crew", "data": {}}],
                            "edges": [],
                            "flow_config": {
                                "listeners": [],
                                "actions": [],
                                "startingPoints": [],
                            },
                        }

                        result = await service._run_dynamic_flow(1, "job-123", config)

                        assert result["success"] is True

    @pytest.mark.asyncio
    async def test_run_dynamic_flow_kickoff_error(self, mock_session):
        """Test handling of kickoff error."""
        with patch(
            "src.services.flow_builder.flow_runner_service._smart_db_session"
        ) as mock_factory:
            mock_new_session = MagicMock()
            mock_context = MagicMock()
            mock_context.__aenter__ = AsyncMock(return_value=mock_new_session)
            mock_context.__aexit__ = AsyncMock(return_value=None)
            mock_factory.return_value = mock_context

            with patch(
                "src.services.flow_builder.flow_runner_service.FlowExecutionService"
            ) as mock_exec_svc:
                mock_exec_svc_instance = MagicMock()
                mock_exec_svc_instance.update_execution_status = AsyncMock()
                mock_exec_svc.return_value = mock_exec_svc_instance

                with patch(
                    "src.services.flow_builder.backend_flow.BackendFlow"
                ) as mock_backend:
                    mock_flow = MagicMock()
                    mock_flow.kickoff = AsyncMock(
                        side_effect=Exception("Kickoff failed")
                    )
                    mock_backend.return_value = mock_flow

                    with (
                        patch("src.services.settings.api_keys.ApiKeysService"),
                        patch("os.makedirs"),
                    ):
                        service = FlowRunnerService(mock_session)

                        config = {
                            "nodes": [{"id": "node-1"}],
                            "edges": [],
                            "flow_config": {},
                        }

                        result = await service._run_dynamic_flow(1, "job-123", config)

                        assert result["success"] is False
                        assert "Kickoff failed" in result["error"]

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "save_error",
        [None, OperationalError("UPDATE executionhistory", {}, Exception("locked"))],
        ids=["checkpoint-saved", "checkpoint-save-fails"],
    )
    async def test_run_dynamic_flow_with_flow_uuid(self, mock_session, save_error):
        """A completed run records its checkpoint, and a failed save does not fail it."""
        with patch(
            "src.services.flow_builder.flow_runner_service._smart_db_session"
        ) as mock_factory:
            mock_new_session = MagicMock()
            mock_context = MagicMock()
            mock_context.__aenter__ = AsyncMock(return_value=mock_new_session)
            mock_context.__aexit__ = AsyncMock(return_value=None)
            mock_factory.return_value = mock_context

            with patch(
                "src.services.flow_builder.flow_runner_service.FlowExecutionService"
            ) as mock_exec_svc:
                mock_exec_svc_instance = MagicMock()
                mock_exec_svc_instance.update_execution_status = AsyncMock()
                mock_exec_svc.return_value = mock_exec_svc_instance

                with patch(
                    "src.services.flow_builder.backend_flow.BackendFlow"
                ) as mock_backend:
                    mock_flow = MagicMock()
                    mock_flow.kickoff = AsyncMock(
                        return_value={
                            "success": True,
                            "result": {"output": "test"},
                            "flow_uuid": "flow-uuid-123",
                        }
                    )
                    mock_backend.return_value = mock_flow

                    with (
                        patch("src.services.settings.api_keys.ApiKeysService"),
                        patch("os.makedirs"),
                        patch(
                            "src.services.execution.history.ExecutionHistoryService"
                        ) as mock_history,
                    ):
                        save = AsyncMock(side_effect=save_error)
                        mock_history.return_value.set_checkpoint_active = save
                        service = FlowRunnerService(mock_session)

                        config = {
                            "nodes": [{"id": "node-1"}],
                            "edges": [],
                            "flow_config": {},
                        }

                        result = await service._run_dynamic_flow(1, "job-123", config)

                        assert result["success"] is True
                        assert result.get("flow_uuid") == "flow-uuid-123"
                        save.assert_awaited_once_with(
                            execution_id=1,
                            flow_uuid="flow-uuid-123",
                            checkpoint_method="flow_complete",
                        )


class TestRunFlowExecution:
    """Tests for _run_flow_execution method."""

    @pytest.fixture
    def mock_session(self):
        """Create mock async session."""
        return MagicMock(spec=AsyncSession)

    @pytest.mark.asyncio
    async def test_run_flow_execution_success(self, mock_session):
        """Test successful flow execution."""
        flow_id = uuid.uuid4()

        with patch(
            "src.services.flow_builder.flow_runner_service._smart_db_session"
        ) as mock_factory:
            mock_new_session = MagicMock()
            mock_context = MagicMock()
            mock_context.__aenter__ = AsyncMock(return_value=mock_new_session)
            mock_context.__aexit__ = AsyncMock(return_value=None)
            mock_factory.return_value = mock_context

            with patch(
                "src.services.flow_builder.flow_runner_service.FlowExecutionService"
            ) as mock_exec_svc:
                mock_exec_svc_instance = MagicMock()
                mock_exec_svc_instance.update_execution_status = AsyncMock()
                mock_exec_svc.return_value = mock_exec_svc_instance

                # Patch both at source and usage location for module-level import
                with patch(
                    "src.services.flow_builder.flow_runner_service.BackendFlow"
                ) as mock_backend:
                    mock_flow = MagicMock()
                    mock_flow.load_flow = AsyncMock(
                        return_value={"nodes": [], "edges": [], "flow_config": {}}
                    )
                    mock_flow.kickoff = AsyncMock(
                        return_value={
                            "success": True,
                            "result": {"output": "test"},
                            "flow_uuid": "uuid-123",
                        }
                    )
                    mock_backend.return_value = mock_flow

                    with (
                        patch("src.services.settings.api_keys.ApiKeysService"),
                        patch("os.makedirs"),
                        patch(
                            "src.services.execution.history.ExecutionHistoryService"
                        ) as mock_history,
                    ):
                        save = AsyncMock()
                        mock_history.return_value.set_checkpoint_active = save
                        service = FlowRunnerService(mock_session)

                        config = {
                            "nodes": [{"id": "node-1"}],
                            "flow_config": {"startingPoints": []},
                        }

                        result = await service._run_flow_execution(
                            1, flow_id, "job-123", config
                        )

                        assert result["success"] is True
                        assert result["flow_uuid"] == "uuid-123"
                        save.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_run_flow_execution_invalid_uuid(self, mock_session):
        """Test handling of invalid UUID string."""
        with patch(
            "src.services.flow_builder.flow_runner_service._smart_db_session"
        ) as mock_factory:
            mock_new_session = MagicMock()
            mock_context = MagicMock()
            mock_context.__aenter__ = AsyncMock(return_value=mock_new_session)
            mock_context.__aexit__ = AsyncMock(return_value=None)
            mock_factory.return_value = mock_context

            with patch(
                "src.services.flow_builder.flow_runner_service.FlowExecutionService"
            ) as mock_exec_svc:
                mock_exec_svc_instance = MagicMock()
                mock_exec_svc_instance.update_execution_status = AsyncMock()
                mock_exec_svc.return_value = mock_exec_svc_instance

                service = FlowRunnerService(mock_session)

                result = await service._run_flow_execution(
                    1, "invalid-uuid", "job-123", {}
                )

                assert result["success"] is False
                assert "Invalid UUID" in result["error"]

    @pytest.mark.asyncio
    async def test_run_flow_execution_builds_starting_points(self, mock_session):
        """Test that starting points are built when missing."""
        flow_id = uuid.uuid4()

        with patch(
            "src.services.flow_builder.flow_runner_service._smart_db_session"
        ) as mock_factory:
            mock_new_session = MagicMock()
            mock_context = MagicMock()
            mock_context.__aenter__ = AsyncMock(return_value=mock_new_session)
            mock_context.__aexit__ = AsyncMock(return_value=None)
            mock_factory.return_value = mock_context

            with patch(
                "src.services.flow_builder.flow_runner_service.FlowExecutionService"
            ) as mock_exec_svc:
                mock_exec_svc_instance = MagicMock()
                mock_exec_svc_instance.update_execution_status = AsyncMock()
                mock_exec_svc.return_value = mock_exec_svc_instance

                # Patch at usage location for module-level import
                with patch(
                    "src.services.flow_builder.flow_runner_service.BackendFlow"
                ) as mock_backend:
                    mock_flow = MagicMock()
                    mock_flow.load_flow = AsyncMock(
                        return_value={"nodes": [], "edges": [], "flow_config": {}}
                    )
                    mock_flow.kickoff = AsyncMock(
                        return_value={"success": True, "result": {}}
                    )
                    mock_backend.return_value = mock_flow

                    with (
                        patch("src.services.settings.api_keys.ApiKeysService"),
                        patch("os.makedirs"),
                    ):
                        service = FlowRunnerService(mock_session)

                        # Config with nodes/edges but no startingPoints
                        config = {
                            "nodes": [
                                {"id": "node-1", "type": "crew", "data": {}},
                                {"id": "node-2", "type": "crew", "data": {}},
                            ],
                            "edges": [{"source": "node-1", "target": "node-2"}],
                            "flow_config": {},  # No startingPoints
                        }

                        result = await service._run_flow_execution(
                            1, flow_id, "job-123", config
                        )

                        assert result["success"] is True
