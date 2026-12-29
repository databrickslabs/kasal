"""ExecutionService creating executions and running crews and flows, and naming runs."""

import uuid
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.core.exceptions import BadRequestError
from src.schemas.execution import CrewConfig, ExecutionStatus
from src.services.execution.service import ExecutionService


class TestExecutionServiceCreate:
    """ExecutionService.create_execution: ids, flow lookups, model defaults and failures."""

    def test_create_execution_id(self):
        """Test execution ID creation."""
        execution_id = ExecutionService.create_execution_id()

        assert isinstance(execution_id, str)
        assert len(execution_id) > 0
        # Should be a valid UUID string
        uuid.UUID(execution_id)  # This will raise ValueError if not valid UUID

    @pytest.mark.asyncio
    async def test_create_execution_success(
        self, execution_service, sample_crew_config, mock_group_context
    ):
        """Test successful execution creation."""
        with (
            patch(
                "src.services.execution.status.ExecutionStatusService"
            ) as mock_status_service,
            patch("asyncio.create_task") as mock_create_task,
        ):

            # Setup mocks
            mock_status_service.create_execution = AsyncMock(return_value=True)
            mock_create_task.return_value = MagicMock()

            # Mock the execution name service response
            mock_name_response = MagicMock()
            mock_name_response.name = "Test Execution Name"
            execution_service.execution_name_service.generate_execution_name = (
                AsyncMock(return_value=mock_name_response)
            )

            # Test execution creation
            result = await execution_service.create_execution(
                sample_crew_config, group_context=mock_group_context
            )

            # Verify result is a dictionary (from model_dump())
            assert isinstance(result, dict)
            assert result["status"] == ExecutionStatus.RUNNING.value
            assert "execution_id" in result

            # The run starts under a deterministic PLACEHOLDER name, not the LLM
            # one: _derive_placeholder_run_name takes the first four words of the
            # first task's description. The LLM name is applied later by
            # _generate_run_name_async, precisely so create_execution does not
            # wait on a model roundtrip (1-10s on reasoning models) before the
            # run can start. asyncio.create_task is patched here, so that
            # rename never runs and the placeholder is what we see.
            assert result["run_name"] == "Research the latest trends"

            # Verify UUID format
            uuid.UUID(result["execution_id"])

            # Verify mocks were called
            mock_status_service.create_execution.assert_called_once()
            # ...and that the rename really was scheduled off the critical path.
            assert mock_create_task.called

    @pytest.mark.asyncio
    @patch(
        "src.services.flow_builder.flow_service.FlowService.get_flow_for_execution",
        AsyncMock(return_value=MagicMock()),
    )
    async def test_create_execution_with_flow_id(
        self, execution_service, sample_flow_config, mock_group_context
    ):
        """Test execution creation with flow ID."""
        with (
            patch(
                "src.services.execution.status.ExecutionStatusService"
            ) as mock_status_service,
            patch("asyncio.create_task") as mock_create_task,
        ):

            mock_status_service.create_execution = AsyncMock(return_value=True)
            mock_create_task.return_value = MagicMock()

            # Mock the execution name service response
            mock_name_response = MagicMock()
            mock_name_response.name = "Flow Execution Name"
            execution_service.execution_name_service.generate_execution_name = (
                AsyncMock(return_value=mock_name_response)
            )

            result = await execution_service.create_execution(
                sample_flow_config, group_context=mock_group_context
            )

            assert isinstance(result, dict)
            assert result["status"] == ExecutionStatus.RUNNING.value
            uuid.UUID(result["execution_id"])

    @pytest.mark.asyncio
    async def test_create_execution_no_flow_id_error(
        self, execution_service, mock_group_context
    ):
        """Test execution creation fails when no flow_id and no flows in DB."""
        flow_config = CrewConfig(
            agents_yaml={},
            tasks_yaml={},
            model="gpt-4o-mini",
            execution_type="flow",
            inputs={},
            schema_detection_enabled=False,
        )

        with (
            patch(
                "src.services.execution.status.ExecutionStatusService"
            ) as mock_status_service,
            patch("src.db.session.async_session_factory") as mock_session_factory,
        ):

            mock_status_service.create_execution.return_value = True

            # Mock the async session and query to return no flows
            mock_db = AsyncMock()
            mock_result = MagicMock()
            mock_result.scalars.return_value.first.return_value = None
            mock_db.execute.return_value = mock_result
            mock_session_factory.return_value.__aenter__.return_value = mock_db

            # Mock the execution name service response
            mock_name_response = MagicMock()
            mock_name_response.name = "Flow Execution Name"
            execution_service.execution_name_service.generate_execution_name = (
                AsyncMock(return_value=mock_name_response)
            )

            from src.core.exceptions import KasalError

            with pytest.raises(KasalError):
                await execution_service.create_execution(
                    flow_config, group_context=mock_group_context
                )

    @pytest.mark.asyncio
    async def test_create_execution_with_model_none(
        self, execution_service, mock_group_context
    ):
        """Test execution creation with None model."""
        config = CrewConfig(
            agents_yaml={"agent": {"role": "test"}},
            tasks_yaml={"task": {"description": "test"}},
            model=None,  # None model
            execution_type="crew",
            inputs={},
            schema_detection_enabled=True,
        )

        with (
            patch(
                "src.services.execution.status.ExecutionStatusService"
            ) as mock_status_service,
            patch("asyncio.create_task") as mock_create_task,
        ):

            mock_status_service.create_execution = AsyncMock(return_value=True)
            mock_create_task.return_value = MagicMock()

            # Mock the execution name service response
            mock_name_response = MagicMock()
            mock_name_response.name = "Test None Model"
            execution_service.execution_name_service.generate_execution_name = (
                AsyncMock(return_value=mock_name_response)
            )

            result = await execution_service.create_execution(
                config, group_context=mock_group_context
            )

            # Should handle None model by using default
            assert isinstance(result, dict)
            assert result["status"] == ExecutionStatus.RUNNING.value

    @pytest.mark.asyncio
    async def test_create_execution_status_service_error(
        self, execution_service, sample_crew_config, mock_group_context
    ):
        """Test create_execution when ExecutionStatusService.create_execution fails."""
        from src.core.exceptions import KasalError

        with (
            patch(
                "src.services.execution.status.ExecutionStatusService"
            ) as mock_status_service,
        ):

            mock_status_service.create_execution = AsyncMock(
                return_value=False
            )  # Fails

            # Mock the execution name service response
            mock_name_response = MagicMock()
            mock_name_response.name = "Test Execution"
            execution_service.execution_name_service.generate_execution_name = (
                AsyncMock(return_value=mock_name_response)
            )

            with pytest.raises(KasalError) as exc_info:
                await execution_service.create_execution(
                    sample_crew_config, group_context=mock_group_context
                )

            assert "Failed to create execution" in str(exc_info.value.detail)

    @pytest.mark.asyncio
    async def test_create_execution_background_tasks_branch(
        self, execution_service, sample_crew_config, mock_group_context
    ):
        """Test create_execution with background_tasks provided."""
        from fastapi import BackgroundTasks

        mock_background_tasks = MagicMock(spec=BackgroundTasks)

        with (
            patch(
                "src.services.execution.status.ExecutionStatusService"
            ) as mock_status_service,
        ):

            mock_status_service.create_execution = AsyncMock(return_value=True)

            # Mock the execution name service response
            mock_name_response = MagicMock()
            mock_name_response.name = "Background Task Test"
            execution_service.execution_name_service.generate_execution_name = (
                AsyncMock(return_value=mock_name_response)
            )

            result = await execution_service.create_execution(
                sample_crew_config,
                background_tasks=mock_background_tasks,
                group_context=mock_group_context,
            )

            assert isinstance(result, dict)
            assert result["status"] == ExecutionStatus.RUNNING.value
            # Verify background task was added
            mock_background_tasks.add_task.assert_called_once()


class TestExecutionServiceRun:
    """ExecutionService.run_crew_execution and run_in_background, per execution type and on failure."""

    @pytest.mark.asyncio
    async def test_run_crew_execution_crew_type(
        self, sample_crew_config, mock_group_context
    ):
        """Test crew execution with crew type."""
        execution_id = "test-crew-exec"

        with patch(
            "src.services.execution.service.KasalExecutionService"
        ) as mock_crew_service_class:
            mock_crew_service = MagicMock()
            mock_crew_service.run_crew_execution = AsyncMock(
                return_value={
                    "status": "completed",
                    "result": {"output": "crew success"},
                }
            )
            mock_crew_service_class.return_value = mock_crew_service

            result = await ExecutionService.run_crew_execution(
                execution_id, sample_crew_config, "crew", mock_group_context
            )

            assert result["status"] == "completed"
            assert result["result"]["output"] == "crew success"
            mock_crew_service.run_crew_execution.assert_called_once()

    @pytest.mark.asyncio
    async def test_run_crew_execution_flow_type(
        self, sample_flow_config, mock_group_context
    ):
        """Test crew execution with flow type."""
        execution_id = "test-flow-exec"

        with patch(
            "src.services.execution.service.KasalExecutionService"
        ) as mock_crew_service_class:
            mock_crew_service = MagicMock()
            mock_crew_service.run_flow_execution = AsyncMock(
                return_value={
                    "status": "completed",
                    "result": {"output": "flow success"},
                }
            )
            mock_crew_service_class.return_value = mock_crew_service

            result = await ExecutionService.run_crew_execution(
                execution_id, sample_flow_config, "flow", mock_group_context
            )

            assert result["status"] == "completed"
            assert result["result"]["output"] == "flow success"
            mock_crew_service.run_flow_execution.assert_called_once()

    @pytest.mark.asyncio
    async def test_run_crew_execution_other_type(
        self, sample_crew_config, mock_group_context
    ):
        """An unknown execution type fails the run instead of a stub 'completing'."""
        with patch(
            "src.services.execution.service.ExecutionStatusService.update_status",
            AsyncMock(return_value=True),
        ):
            with pytest.raises(BadRequestError):
                await ExecutionService.run_crew_execution(
                    "test-other-exec", sample_crew_config, "other", mock_group_context
                )

    @pytest.mark.asyncio
    async def test_run_crew_execution_with_error_handling(
        self, sample_crew_config, mock_group_context
    ):
        """Test crew execution with error handling."""
        execution_id = "test-error-exec"

        with (
            patch(
                "src.services.execution.service.KasalExecutionService"
            ) as mock_crew_service_class,
            patch(
                "src.services.execution.status.ExecutionStatusService.update_status"
            ) as mock_update_status,
        ):

            mock_crew_service = MagicMock()
            mock_crew_service.run_crew_execution = AsyncMock(
                side_effect=Exception("Execution failed")
            )
            mock_crew_service_class.return_value = mock_crew_service
            mock_update_status.return_value = True

            with pytest.raises(Exception) as exc_info:
                await ExecutionService.run_crew_execution(
                    execution_id, sample_crew_config, "crew", mock_group_context
                )

            assert "Execution failed" in str(exc_info.value)
            mock_update_status.assert_called_once()

    @pytest.mark.asyncio
    async def test_run_crew_execution_with_status_update_failure(
        self, sample_crew_config, mock_group_context
    ):
        """Test crew execution when status update fails after error."""
        execution_id = "test-status-fail-exec"

        with (
            patch(
                "src.services.execution.service.KasalExecutionService"
            ) as mock_crew_service_class,
            patch(
                "src.services.execution.status.ExecutionStatusService.update_status",
                new_callable=AsyncMock,
            ) as mock_update_status,
            patch(
                "src.services.execution.service.LoggerManager.get_instance"
            ) as mock_logger_manager,
        ):

            mock_crew_service = MagicMock()
            mock_crew_service.run_crew_execution = AsyncMock(
                side_effect=Exception("Execution failed")
            )
            mock_crew_service_class.return_value = mock_crew_service

            # Create mock logger with critical method
            mock_logger = MagicMock()
            mock_logger_manager.return_value.crew = mock_logger

            # Status update also fails
            mock_update_status.side_effect = Exception("Status update failed")

            with pytest.raises(Exception) as exc_info:
                await ExecutionService.run_crew_execution(
                    execution_id, sample_crew_config, "crew", mock_group_context
                )

            assert "Execution failed" in str(exc_info.value)
            # Verify status update was attempted
            mock_update_status.assert_called_once()

    @pytest.mark.asyncio
    async def test_run_in_background_method(
        self, sample_crew_config, mock_group_context
    ):
        """Test run in background method."""
        execution_id = "test-bg-exec"

        with patch(
            "src.services.execution.service.ExecutionService.run_crew_execution"
        ) as mock_run_crew:
            mock_run_crew.return_value = {"status": "completed"}

            await ExecutionService._run_in_background(
                execution_id, sample_crew_config, "crew", mock_group_context
            )

            mock_run_crew.assert_called_once_with(
                execution_id=execution_id,
                config=sample_crew_config,
                execution_type="crew",
                group_context=mock_group_context,
                session=None,
            )

    @pytest.mark.asyncio
    async def test_run_in_background_with_error(
        self, sample_crew_config, mock_group_context
    ):
        """Test run in background method with error handling."""
        execution_id = "test-bg-error"

        with patch(
            "src.services.execution.service.ExecutionService.run_crew_execution"
        ) as mock_run_crew:
            mock_run_crew.side_effect = Exception("Background execution failed")

            # Should handle error gracefully without raising
            await ExecutionService._run_in_background(
                execution_id, sample_crew_config, "crew", mock_group_context
            )

    @pytest.mark.asyncio
    async def test_run_crew_execution_flow_with_flow_id_in_inputs(
        self, mock_group_context
    ):
        """Test run_crew_execution flow with flow_id in inputs dict."""
        execution_id = "test-flow-id-inputs"
        flow_id = uuid.uuid4()

        mock_config = MagicMock()
        mock_config.model_dump.return_value = {"test": "config"}
        mock_config.inputs = {"flow_id": str(flow_id)}
        mock_config.flow_id = None  # No direct flow_id attribute

        with patch(
            "src.services.execution.service.KasalExecutionService"
        ) as mock_crew_service_class:
            mock_crew_service = MagicMock()
            mock_crew_service.run_flow_execution = AsyncMock(
                return_value={"status": "completed"}
            )
            mock_crew_service_class.return_value = mock_crew_service

            result = await ExecutionService.run_crew_execution(
                execution_id, mock_config, "flow", mock_group_context
            )

            assert result["status"] == "completed"
            # Verify flow_id was extracted from inputs
            call_args = mock_crew_service.run_flow_execution.call_args
            assert call_args[1]["flow_id"] == str(flow_id)


class TestExecutionServiceFlows:
    """ExecutionService flow execution, flow lookups and run naming."""

    @pytest.mark.asyncio
    async def test_execute_flow_kasal_error_passthrough(self, execution_service):
        """Test that KasalErrors are re-raised in execute_flow."""
        from src.core.exceptions import KasalError

        with patch.object(
            execution_service.kasal_execution_service, "run_flow_execution"
        ) as mock_run_flow:
            mock_run_flow.side_effect = KasalError(detail="Bad request")

            with pytest.raises(KasalError):
                await execution_service.execute_flow()

    @pytest.mark.asyncio
    async def test_get_executions_by_flow_error_handling(self, execution_service):
        """Test that errors are wrapped in KasalError in get_executions_by_flow."""
        from src.core.exceptions import KasalError

        flow_id = uuid.uuid4()
        with patch.object(
            execution_service.kasal_execution_service, "get_flow_executions_by_flow"
        ) as mock_get_executions:
            mock_get_executions.side_effect = Exception("Database error")

            with pytest.raises(KasalError) as exc_info:
                await execution_service.get_executions_by_flow(flow_id)

            assert "Error getting executions" in str(exc_info.value.detail)

    @pytest.mark.asyncio
    async def test_execute_flow_method(self, execution_service):
        """Test the execute_flow method."""
        flow_id = uuid.uuid4()
        job_id = "test-job-123"
        config = {"key": "value"}

        with patch.object(
            execution_service.kasal_execution_service, "run_flow_execution"
        ) as mock_run_flow:
            mock_run_flow.return_value = {"status": "started", "execution_id": job_id}

            result = await execution_service.execute_flow(
                flow_id=flow_id, job_id=job_id, config=config
            )

            assert result["status"] == "started"
            assert result["execution_id"] == job_id

            mock_run_flow.assert_called_once_with(
                flow_id=str(flow_id),
                nodes=None,
                edges=None,
                job_id=job_id,
                config=config,
            )

    @pytest.mark.asyncio
    async def test_execute_flow_with_nodes_edges(self, execution_service):
        """Test execute_flow with nodes and edges."""
        nodes = [{"id": "node1", "type": "agent"}]
        edges = [{"source": "node1", "target": "node2"}]

        with patch.object(
            execution_service.kasal_execution_service, "run_flow_execution"
        ) as mock_run_flow:
            mock_run_flow.return_value = {"status": "started"}

            result = await execution_service.execute_flow(nodes=nodes, edges=edges)

            assert result["status"] == "started"

            # Verify that a job_id was generated
            call_args = mock_run_flow.call_args
            assert call_args[1]["job_id"] is not None
            uuid.UUID(call_args[1]["job_id"])  # Should be valid UUID

    @pytest.mark.asyncio
    async def test_execute_flow_exception_handling(self, execution_service):
        """Test execute_flow exception handling."""
        from src.core.exceptions import KasalError

        with patch.object(
            execution_service.kasal_execution_service, "run_flow_execution"
        ) as mock_run_flow:
            mock_run_flow.side_effect = Exception("Flow execution failed")

            with pytest.raises(KasalError) as exc_info:
                await execution_service.execute_flow()

            assert "Unexpected error in execute_flow" in str(exc_info.value.detail)

    @pytest.mark.asyncio
    async def test_get_executions_by_flow(self, execution_service):
        """Test get_executions_by_flow method."""
        flow_id = uuid.uuid4()
        expected_result = {"executions": [{"id": 1}, {"id": 2}]}

        with patch.object(
            execution_service.kasal_execution_service, "get_flow_executions_by_flow"
        ) as mock_get_executions:
            mock_get_executions.return_value = expected_result

            result = await execution_service.get_executions_by_flow(flow_id)

            assert result == expected_result
            mock_get_executions.assert_called_once_with(str(flow_id))

    @pytest.mark.asyncio
    async def test_generate_execution_name_method(self, execution_service):
        """Test the generate_execution_name method."""
        from src.schemas.execution import ExecutionNameGenerationRequest

        request = ExecutionNameGenerationRequest(
            agents_yaml={"agent1": {"role": "test"}},
            tasks_yaml={"task1": {"description": "test"}},
            model="gpt-4",
        )

        mock_response = MagicMock()
        mock_response.name = "Generated Execution Name"
        execution_service.execution_name_service.generate_execution_name = AsyncMock(
            return_value=mock_response
        )

        result = await execution_service.generate_execution_name(request)

        assert result == {"name": "Generated Execution Name"}
        execution_service.execution_name_service.generate_execution_name.assert_called_once_with(
            request, None
        )
