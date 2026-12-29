"""KasalExecutionService flow runs and flow-execution lookups."""

import uuid
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.services.execution.kasal_service import KasalExecutionService
from src.utils.user_context import GroupContext


class TestRunFlowExecution:
    """Tests for run_flow_execution method."""

    @pytest.fixture
    def service(self):
        """Create service instance."""
        return KasalExecutionService()

    @pytest.fixture
    def mock_group_context(self):
        """Create mock GroupContext."""
        context = MagicMock(spec=GroupContext)
        context.group_ids = ["group-1"]
        context.primary_group_id = "group-1"
        context.access_token = "token-123"
        return context

    @pytest.mark.asyncio
    async def test_run_flow_execution_with_flow_id(self, service, mock_group_context):
        """Test running flow execution with flow_id."""
        flow_id = str(uuid.uuid4())
        job_id = "flow-job-1"

        mock_flow = MagicMock()
        mock_flow.nodes = [{"id": "node-1"}]
        mock_flow.edges = []
        mock_flow.flow_config = {}

        with patch(
            "src.services.execution.kasal_flow_runs.routed_scoped_session"
        ) as mock_factory:
            mock_session = MagicMock()
            mock_context = MagicMock()
            mock_context.__aenter__ = AsyncMock(return_value=mock_session)
            mock_context.__aexit__ = AsyncMock(return_value=None)
            mock_factory.return_value = mock_context

            with patch(
                "src.services.flow_builder.flow_service.FlowService"
            ) as mock_flow_repo:
                mock_flow_repo_inst = MagicMock()
                mock_flow_repo_inst.get_flow_for_execution = AsyncMock(
                    return_value=mock_flow
                )
                mock_flow_repo.return_value = mock_flow_repo_inst

                with patch(
                    "src.services.execution.kasal_flow_runs.KasalFlowService"
                ) as mock_flow_svc:
                    mock_flow_svc_inst = MagicMock()
                    mock_flow_svc_inst.run_flow = AsyncMock(
                        return_value={"success": True, "job_id": job_id}
                    )
                    mock_flow_svc.return_value = mock_flow_svc_inst

                    with patch("src.utils.user_context.UserContext"):
                        result = await service.run_flow_execution(
                            flow_id=flow_id,
                            job_id=job_id,
                            group_context=mock_group_context,
                        )

        assert result["success"] is True

    @pytest.mark.asyncio
    async def test_run_flow_execution_with_nodes(self, service, mock_group_context):
        """Test running flow execution with direct nodes."""
        job_id = "flow-job-2"
        nodes = [{"id": "node-1", "type": "crew"}]
        edges = []

        with patch(
            "src.services.execution.kasal_flow_runs.routed_scoped_session"
        ) as mock_factory:
            mock_session = MagicMock()
            mock_context = MagicMock()
            mock_context.__aenter__ = AsyncMock(return_value=mock_session)
            mock_context.__aexit__ = AsyncMock(return_value=None)
            mock_factory.return_value = mock_context

            with patch(
                "src.services.execution.kasal_flow_runs.KasalFlowService"
            ) as mock_flow_svc:
                mock_flow_svc_inst = MagicMock()
                mock_flow_svc_inst.run_flow = AsyncMock(
                    return_value={"success": True, "job_id": job_id}
                )
                mock_flow_svc.return_value = mock_flow_svc_inst

                with patch("src.utils.user_context.UserContext"):
                    result = await service.run_flow_execution(
                        nodes=nodes,
                        edges=edges,
                        job_id=job_id,
                        group_context=mock_group_context,
                    )

        assert result["success"] is True

    @pytest.mark.asyncio
    async def test_run_flow_execution_flow_not_found(self, service, mock_group_context):
        """Test flow execution when flow not found."""
        flow_id = str(uuid.uuid4())
        job_id = "flow-job-3"

        with patch(
            "src.services.execution.kasal_flow_runs.routed_scoped_session"
        ) as mock_factory:
            mock_session = MagicMock()
            mock_context = MagicMock()
            mock_context.__aenter__ = AsyncMock(return_value=mock_session)
            mock_context.__aexit__ = AsyncMock(return_value=None)
            mock_factory.return_value = mock_context

            with patch(
                "src.services.flow_builder.flow_service.FlowService"
            ) as mock_flow_repo:
                mock_flow_repo_inst = MagicMock()
                mock_flow_repo_inst.get_flow_for_execution = AsyncMock(
                    return_value=None
                )
                mock_flow_repo.return_value = mock_flow_repo_inst

                result = await service.run_flow_execution(
                    flow_id=flow_id, job_id=job_id, group_context=mock_group_context
                )

        assert result["success"] is False
        assert "not found" in result["error"]

    @pytest.mark.asyncio
    async def test_run_flow_execution_no_flow_or_nodes(self, service):
        """Test flow execution without flow_id or nodes."""
        result = await service.run_flow_execution()

        assert result["success"] is False
        assert "Either flow_id or nodes must be provided" in result["error"]

    @pytest.mark.asyncio
    async def test_run_flow_execution_with_resume(self, service, mock_group_context):
        """Test flow execution with checkpoint resume."""
        flow_id = str(uuid.uuid4())
        job_id = "flow-job-resume"
        nodes = [{"id": "node-1"}]

        with patch(
            "src.services.execution.kasal_flow_runs.routed_scoped_session"
        ) as mock_factory:
            mock_session = MagicMock()
            mock_context = MagicMock()
            mock_context.__aenter__ = AsyncMock(return_value=mock_session)
            mock_context.__aexit__ = AsyncMock(return_value=None)
            mock_factory.return_value = mock_context

            with patch(
                "src.services.execution.kasal_flow_runs.KasalFlowService"
            ) as mock_flow_svc:
                mock_flow_svc_inst = MagicMock()
                mock_flow_svc_inst.run_flow = AsyncMock(
                    return_value={"success": True, "job_id": job_id}
                )
                mock_flow_svc.return_value = mock_flow_svc_inst

                with patch("src.utils.user_context.UserContext"):
                    result = await service.run_flow_execution(
                        flow_id=flow_id,
                        nodes=nodes,
                        job_id=job_id,
                        config={
                            "resume_from_flow_uuid": "uuid-123",
                            "resume_from_execution_id": 1,
                            "resume_from_crew_sequence": 2,
                        },
                        group_context=mock_group_context,
                    )

        assert result["success"] is True


class TestGetFlowExecution:
    """Tests for get_flow_execution method."""

    @pytest.fixture
    def service(self):
        """Create service instance."""
        return KasalExecutionService()

    @pytest.mark.asyncio
    async def test_get_flow_execution_success(self, service):
        """Test getting flow execution details."""
        execution_id = 1

        with patch(
            "src.services.execution.kasal_flow_runs.routed_scoped_session"
        ) as mock_factory:
            mock_session = MagicMock()
            mock_context = MagicMock()
            mock_context.__aenter__ = AsyncMock(return_value=mock_session)
            mock_context.__aexit__ = AsyncMock(return_value=None)
            mock_factory.return_value = mock_context

            with patch(
                "src.services.execution.kasal_flow_runs.KasalFlowService"
            ) as mock_flow_svc:
                mock_flow_svc_inst = MagicMock()
                mock_flow_svc_inst.get_flow_execution = AsyncMock(
                    return_value={
                        "success": True,
                        "execution": {"id": 1, "status": "COMPLETED"},
                    }
                )
                mock_flow_svc.return_value = mock_flow_svc_inst

                result = await service.get_flow_execution(execution_id)

        assert result["success"] is True

    @pytest.mark.asyncio
    async def test_get_flow_execution_error(self, service):
        """Test error handling in get_flow_execution."""
        execution_id = 1

        with patch(
            "src.services.execution.kasal_flow_runs.routed_scoped_session"
        ) as mock_factory:
            mock_session = MagicMock()
            mock_context = MagicMock()
            mock_context.__aenter__ = AsyncMock(return_value=mock_session)
            mock_context.__aexit__ = AsyncMock(return_value=None)
            mock_factory.return_value = mock_context

            with patch(
                "src.services.execution.kasal_flow_runs.KasalFlowService"
            ) as mock_flow_svc:
                mock_flow_svc_inst = MagicMock()
                mock_flow_svc_inst.get_flow_execution = AsyncMock(
                    side_effect=Exception("Database error")
                )
                mock_flow_svc.return_value = mock_flow_svc_inst

                with pytest.raises(Exception, match="Database error"):
                    await service.get_flow_execution(execution_id)


class TestGetFlowExecutionsByFlow:
    """Tests for get_flow_executions_by_flow method."""

    @pytest.fixture
    def service(self):
        """Create service instance."""
        return KasalExecutionService()

    @pytest.mark.asyncio
    async def test_get_flow_executions_success(self, service):
        """Test getting flow executions by flow."""
        flow_id = str(uuid.uuid4())

        with patch(
            "src.services.execution.kasal_flow_runs.routed_scoped_session"
        ) as mock_factory:
            mock_session = MagicMock()
            mock_context = MagicMock()
            mock_context.__aenter__ = AsyncMock(return_value=mock_session)
            mock_context.__aexit__ = AsyncMock(return_value=None)
            mock_factory.return_value = mock_context

            with patch(
                "src.services.execution.kasal_flow_runs.KasalFlowService"
            ) as mock_flow_svc:
                mock_flow_svc_inst = MagicMock()
                mock_flow_svc_inst.get_flow_executions_by_flow = AsyncMock(
                    return_value={"success": True, "executions": [{"id": 1}, {"id": 2}]}
                )
                mock_flow_svc.return_value = mock_flow_svc_inst

                result = await service.get_flow_executions_by_flow(flow_id)

        assert result["success"] is True
        assert len(result["executions"]) == 2
