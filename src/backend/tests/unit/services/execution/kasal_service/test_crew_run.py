"""KasalExecutionService: construction, job status values, crew preparation and the crew run."""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.models.execution_status import ExecutionStatus
from src.schemas.execution import CrewConfig
from src.services.execution.kasal_service import (
    JobStatus,
    KasalExecutionService,
    executions,
)
from src.utils.user_context import GroupContext


class TestKasalExecutionServiceInit:
    """Tests for service initialization."""

    def test_init_creates_instance(self):
        """Test basic initialization."""
        service = KasalExecutionService()
        assert service is not None


class TestJobStatus:
    """Tests for JobStatus enum."""

    def test_job_status_values(self):
        """Test all JobStatus values exist."""
        assert JobStatus.PENDING.value == "PENDING"
        assert JobStatus.PREPARING.value == "PREPARING"
        assert JobStatus.RUNNING.value == "RUNNING"
        assert JobStatus.COMPLETED.value == "COMPLETED"
        assert JobStatus.FAILED.value == "FAILED"
        assert JobStatus.CANCELLED.value == "CANCELLED"


class TestPrepareAndRunCrew:
    """Tests for prepare_and_run_crew method."""

    @pytest.fixture
    def service(self):
        """Create service instance."""
        return KasalExecutionService()

    @pytest.fixture
    def mock_config(self):
        """Create mock CrewConfig."""
        config = MagicMock(spec=CrewConfig)
        config.inputs = {"key": "value"}
        config.agents = None
        config.agents_yaml = {"agent_1": {"role": "researcher", "name": "Researcher"}}
        config.tasks = None
        config.tasks_yaml = {
            "task_1": {"description": "Research task", "name": "Research"}
        }
        config.model = "gpt-4"
        config.planning = False
        config.reasoning = False
        return config

    @pytest.fixture
    def mock_group_context(self):
        """Create mock GroupContext."""
        context = MagicMock(spec=GroupContext)
        context.group_ids = ["group-1"]
        context.primary_group_id = "group-1"
        return context

    @pytest.mark.asyncio
    async def test_prepare_and_run_crew_success(
        self, service, mock_config, mock_group_context
    ):
        """Test successful crew preparation and execution."""
        execution_id = "exec-123"

        with patch.object(
            service, "_prepare_engine", new_callable=AsyncMock
        ) as mock_prepare:
            mock_engine = MagicMock()
            mock_engine.run_execution = AsyncMock(return_value={"status": "RUNNING"})
            mock_engine._init_task = MagicMock()
            mock_engine._init_task.done.return_value = True
            mock_prepare.return_value = mock_engine

            with patch(
                "src.services.execution.kasal_service.routed_scoped_session"
            ) as mock_factory:
                mock_session = MagicMock()
                mock_context = MagicMock()
                mock_context.__aenter__ = AsyncMock(return_value=mock_session)
                mock_context.__aexit__ = AsyncMock(return_value=None)
                mock_factory.return_value = mock_context

                with patch(
                    "src.services.execution.kasal_service.AgentService"
                ) as mock_agent_svc:
                    mock_agent_svc_inst = MagicMock()
                    mock_agent_svc_inst.find_by_name = AsyncMock(return_value=None)
                    mock_agent_svc_inst.get = AsyncMock(return_value=None)
                    mock_agent_svc.return_value = mock_agent_svc_inst

                    with patch(
                        "src.services.execution.kasal_service.TaskService"
                    ) as mock_task_svc:
                        mock_task_svc_inst = MagicMock()
                        mock_task_svc_inst.find_by_name = AsyncMock(return_value=None)
                        mock_task_svc_inst.get = AsyncMock(return_value=None)
                        mock_task_svc.return_value = mock_task_svc_inst

                        result = await service.prepare_and_run_crew(
                            execution_id=execution_id,
                            config=mock_config,
                            group_context=mock_group_context,
                        )

        assert result["execution_id"] == execution_id
        assert result["status"] == ExecutionStatus.RUNNING.value

    @pytest.mark.asyncio
    async def test_prepare_and_run_crew_with_db_agent(
        self, service, mock_config, mock_group_context
    ):
        """Test crew preparation with agent from database."""
        execution_id = "exec-123"

        mock_db_agent = MagicMock()
        mock_db_agent.tool_configs = {"tool1": {"param": "value"}}

        with patch.object(
            service, "_prepare_engine", new_callable=AsyncMock
        ) as mock_prepare:
            mock_engine = MagicMock()
            mock_engine.run_execution = AsyncMock(return_value={"status": "RUNNING"})
            mock_engine._init_task = MagicMock()
            mock_engine._init_task.done.return_value = True
            mock_prepare.return_value = mock_engine

            with patch(
                "src.services.execution.kasal_service.routed_scoped_session"
            ) as mock_factory:
                mock_session = MagicMock()
                mock_context = MagicMock()
                mock_context.__aenter__ = AsyncMock(return_value=mock_session)
                mock_context.__aexit__ = AsyncMock(return_value=None)
                mock_factory.return_value = mock_context

                with patch(
                    "src.services.execution.kasal_service.AgentService"
                ) as mock_agent_svc:
                    mock_agent_svc_inst = MagicMock()
                    mock_agent_svc_inst.find_by_name = AsyncMock(
                        return_value=mock_db_agent
                    )
                    mock_agent_svc.return_value = mock_agent_svc_inst

                    with patch(
                        "src.services.execution.kasal_service.TaskService"
                    ) as mock_task_svc:
                        mock_task_svc_inst = MagicMock()
                        mock_task_svc_inst.find_by_name = AsyncMock(return_value=None)
                        mock_task_svc_inst.get = AsyncMock(return_value=None)
                        mock_task_svc.return_value = mock_task_svc_inst

                        result = await service.prepare_and_run_crew(
                            execution_id=execution_id,
                            config=mock_config,
                            group_context=mock_group_context,
                        )

        assert result["status"] == ExecutionStatus.RUNNING.value

    @pytest.mark.asyncio
    async def test_reasoning_config_plumbed_into_crew_config(
        self, service, mock_config, mock_group_context
    ):
        """The sidebar's reasoning_config (the model's reasoning budget) must reach
        the engine on the crew config, so CrewPreparation can hand it to each agent
        and the agent builder can put it on that agent's own LLM."""
        rc = {"reasoning_effort": "low"}
        mock_config.inputs = {"reasoning_config": rc}

        with patch.object(
            service, "_prepare_engine", new_callable=AsyncMock
        ) as mock_prepare:
            mock_engine = MagicMock()
            mock_engine.run_execution = AsyncMock(return_value={"status": "RUNNING"})
            mock_engine._init_task = MagicMock()
            mock_engine._init_task.done.return_value = True
            mock_prepare.return_value = mock_engine

            with patch(
                "src.services.execution.kasal_service.routed_scoped_session"
            ) as mock_factory:
                mock_context = MagicMock()
                mock_context.__aenter__ = AsyncMock(return_value=MagicMock())
                mock_context.__aexit__ = AsyncMock(return_value=None)
                mock_factory.return_value = mock_context

                with patch(
                    "src.services.execution.kasal_service.AgentService"
                ) as mock_agent_svc:
                    mock_agent_svc_inst = MagicMock()
                    mock_agent_svc_inst.get = AsyncMock(return_value=None)
                    mock_agent_svc_inst.find_by_name = AsyncMock(return_value=None)
                    mock_agent_svc.return_value = mock_agent_svc_inst

                    with patch(
                        "src.services.execution.kasal_service.TaskService"
                    ) as mock_task_svc:
                        mock_task_svc_inst = MagicMock()
                        mock_task_svc_inst.find_by_name = AsyncMock(return_value=None)
                        mock_task_svc_inst.get = AsyncMock(return_value=None)
                        mock_task_svc.return_value = mock_task_svc_inst

                        await service.prepare_and_run_crew(
                            execution_id="exec-rc",
                            config=mock_config,
                            group_context=mock_group_context,
                        )

            # engine.run_execution(execution_id, execution_config, group_context, session)
            execution_config = mock_engine.run_execution.call_args.args[1]
            assert execution_config["crew"]["reasoning_config"] == rc

    @pytest.mark.asyncio
    async def test_prepare_and_run_crew_failure(
        self, service, mock_config, mock_group_context
    ):
        """Test handling of execution failure."""
        execution_id = "exec-123"

        with patch.object(
            service, "_prepare_engine", new_callable=AsyncMock
        ) as mock_prepare:
            mock_prepare.side_effect = Exception("Engine initialization failed")

            with patch(
                "src.services.execution.kasal_service.ExecutionStatusService"
            ) as mock_status:
                mock_status.update_status = AsyncMock()

                with pytest.raises(Exception, match="Engine initialization failed"):
                    await service.prepare_and_run_crew(
                        execution_id=execution_id,
                        config=mock_config,
                        group_context=mock_group_context,
                    )

                mock_status.update_status.assert_called_once()

    @pytest.mark.asyncio
    async def test_prepare_and_run_crew_hierarchical_process(
        self, service, mock_group_context
    ):
        """Test crew with hierarchical process type."""
        execution_id = "exec-123"

        mock_config = MagicMock(spec=CrewConfig)
        mock_config.inputs = {"process": "hierarchical", "manager_llm": "gpt-4"}
        mock_config.agents = [{"id": "agent-1", "role": "researcher"}]
        mock_config.agents_yaml = None
        mock_config.tasks = [{"id": "task-1", "description": "task"}]
        mock_config.tasks_yaml = None
        mock_config.model = "gpt-4"
        mock_config.planning = False
        mock_config.reasoning = False

        with patch.object(
            service, "_prepare_engine", new_callable=AsyncMock
        ) as mock_prepare:
            mock_engine = MagicMock()
            mock_engine.run_execution = AsyncMock(return_value={"status": "RUNNING"})
            mock_engine._init_task = MagicMock()
            mock_engine._init_task.done.return_value = True
            mock_prepare.return_value = mock_engine

            result = await service.prepare_and_run_crew(
                execution_id=execution_id,
                config=mock_config,
                group_context=mock_group_context,
            )

        assert result["status"] == ExecutionStatus.RUNNING.value


class TestPrepareEngine:
    """Tests for _prepare_engine method."""

    @pytest.fixture
    def service(self):
        """Create service instance."""
        return KasalExecutionService()

    @pytest.mark.asyncio
    async def test_prepare_engine_success(self, service):
        """Test successful engine preparation."""
        mock_config = MagicMock(spec=CrewConfig)
        mock_config.model = "gpt-4"

        mock_engine = MagicMock()

        with patch(
            "src.services.execution.kasal_service.EngineFactory"
        ) as mock_factory:
            mock_factory.get_engine = AsyncMock(return_value=mock_engine)

            result = await service._prepare_engine(mock_config)

            assert result == mock_engine
            mock_factory.get_engine.assert_called_once_with(
                engine_type="kasal", initialize=True, model="gpt-4"
            )

    @pytest.mark.asyncio
    async def test_prepare_engine_failure(self, service):
        """Test engine preparation failure."""
        mock_config = MagicMock(spec=CrewConfig)
        mock_config.model = "gpt-4"

        with patch(
            "src.services.execution.kasal_service.EngineFactory"
        ) as mock_factory:
            mock_factory.get_engine = AsyncMock(return_value=None)

            with pytest.raises(ValueError, match="Failed to initialize"):
                await service._prepare_engine(mock_config)


class TestRunCrewExecution:
    """Tests for run_crew_execution method."""

    @pytest.fixture
    def service(self):
        """Create service instance."""
        return KasalExecutionService()

    @pytest.mark.asyncio
    async def test_run_crew_execution_creates_task(self, service):
        """Test that execution creates async task."""
        execution_id = "exec-123"
        mock_config = MagicMock(spec=CrewConfig)

        with patch.object(
            service, "prepare_and_run_crew", new_callable=AsyncMock
        ) as mock_prepare:
            mock_prepare.return_value = {"status": "RUNNING"}

            result = await service.run_crew_execution(
                execution_id=execution_id, config=mock_config
            )

        assert result["execution_id"] == execution_id
        assert result["status"] == ExecutionStatus.RUNNING.value
        assert execution_id in executions

        # Clean up
        if execution_id in executions:
            task = executions[execution_id].get("task")
            if task:
                task.cancel()
            del executions[execution_id]
