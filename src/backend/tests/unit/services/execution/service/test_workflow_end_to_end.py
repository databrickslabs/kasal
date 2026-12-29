"""ExecutionService end to end: a crew run, error recovery, and memory plus database."""

from datetime import datetime
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.core.exceptions import BadRequestError
from src.schemas.execution import CrewConfig, ExecutionStatus
from src.services.execution.service import ExecutionService


class TestExecutionWorkflowIntegration:
    """Integration-style unit tests for execution workflow components."""

    @pytest.mark.asyncio
    async def test_complete_crew_execution_workflow(
        self, execution_service, sample_crew_config, mock_group_context
    ):
        """Test complete crew execution workflow from creation to completion."""
        with (
            patch(
                "src.services.execution.status.ExecutionStatusService"
            ) as mock_status_service,
            patch(
                "src.services.execution.service.ExecutionService.run_crew_execution"
            ) as mock_run_crew,
            patch("asyncio.create_task") as mock_create_task,
        ):

            # Setup mocks
            mock_status_service.create_execution = AsyncMock(return_value=True)
            mock_status_service.update_status = AsyncMock(return_value=True)
            mock_run_crew.return_value = {
                "status": "completed",
                "result": {"output": "workflow success"},
            }
            mock_create_task.return_value = MagicMock()

            # Mock the execution name service response
            mock_name_response = MagicMock()
            mock_name_response.name = "Test Workflow"
            execution_service.execution_name_service.generate_execution_name = (
                AsyncMock(return_value=mock_name_response)
            )

            # Step 1: Create execution
            create_result = await execution_service.create_execution(
                sample_crew_config, group_context=mock_group_context
            )

            assert create_result["status"] == ExecutionStatus.RUNNING.value
            execution_id = create_result["execution_id"]

            # Step 2: Simulate background execution
            await ExecutionService._run_in_background(
                execution_id, sample_crew_config, "crew", mock_group_context
            )

            # Verify all service calls were made
            mock_status_service.create_execution.assert_called_once()
            mock_run_crew.assert_called_once()

    @pytest.mark.asyncio
    async def test_execution_workflow_with_error_recovery(
        self, execution_service, sample_crew_config, mock_group_context
    ):
        """Test execution workflow with error handling and recovery."""
        with (
            patch(
                "src.services.execution.status.ExecutionStatusService"
            ) as mock_status_service,
            patch(
                "src.services.execution.service.ExecutionService.run_crew_execution"
            ) as mock_run_crew,
            patch("asyncio.create_task") as mock_create_task,
        ):

            # Setup mocks
            mock_status_service.create_execution = AsyncMock(return_value=True)
            mock_status_service.update_status = AsyncMock(return_value=True)
            mock_run_crew.side_effect = Exception("Simulated execution error")
            mock_create_task.return_value = MagicMock()

            # Mock the execution name service response
            mock_name_response = MagicMock()
            mock_name_response.name = "Error Workflow"
            execution_service.execution_name_service.generate_execution_name = (
                AsyncMock(return_value=mock_name_response)
            )

            # Create and run execution
            create_result = await execution_service.create_execution(
                sample_crew_config, group_context=mock_group_context
            )
            execution_id = create_result["execution_id"]

            # Run background execution (should handle error gracefully)
            await ExecutionService._run_in_background(
                execution_id, sample_crew_config, "crew", mock_group_context
            )

            # Verify status updates were called
            mock_status_service.create_execution.assert_called_once()

    @pytest.mark.asyncio
    async def test_memory_and_database_integration(self):
        """Test integration between memory and database storage."""
        # Add execution to memory
        execution_id = "memory-db-test"
        ExecutionService.add_execution_to_memory(
            execution_id, "RUNNING", "Memory Test", datetime.now(), group_id="group-1"
        )

        # Verify it's in memory
        memory_exec = ExecutionService.get_execution(execution_id)
        assert memory_exec is not None
        assert memory_exec["execution_id"] == execution_id

        # Test listing executions includes both DB and memory
        mock_session = AsyncMock()

        with (
            patch(
                "src.repositories.execution_repository.ExecutionRepository"
            ) as mock_repo_class,
            patch(
                "src.services.execution.listing.ExecutionHistoryRepository"
            ) as history,
        ):
            history.return_value.get_execution_statuses_by_job_ids = AsyncMock(
                return_value=[]
            )
            mock_repo = MagicMock()
            mock_repo.get_execution_summaries = AsyncMock(return_value=[])  # Empty DB
            mock_repo_class.return_value = mock_repo

            service = ExecutionService(session=mock_session)
            result = await service.list_executions(["group-1"])

            # Should include the memory execution
            memory_executions = [r for r in result if r["execution_id"] == execution_id]
            assert len(memory_executions) == 1

        # Cleanup
        del ExecutionService.executions[execution_id]

    @pytest.mark.asyncio
    async def test_create_execution_flow_requires_an_explicit_definition(
        self, execution_service, mock_group_context
    ):
        """Never choose an unrelated user's most recent flow implicitly."""
        config = CrewConfig(execution_type="flow", inputs={})
        with patch(
            "src.services.execution.status.ExecutionStatusService.create_execution",
            new_callable=AsyncMock,
        ) as create:
            with pytest.raises(BadRequestError, match="flow_id or nodes"):
                await execution_service.create_execution(
                    config, group_context=mock_group_context
                )
            create.assert_not_awaited()
