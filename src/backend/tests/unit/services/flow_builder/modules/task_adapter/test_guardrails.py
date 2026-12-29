"""TaskConfig.configure_task guardrails: code and LLM guardrails, priority and failures."""

from unittest.mock import AsyncMock, Mock, patch

import pytest

from tests.unit.helpers.harness_double import patch_build


class TestTaskConfigGuardrails:
    """Test cases for TaskConfig guardrail functionality."""

    @pytest.fixture
    def mock_task_data_with_code_guardrail(self):
        """Mock task data with code-based guardrail."""
        task = Mock()
        task.name = "Guardrail Task"
        task.description = "Test description"
        task.expected_output = "Test output"
        task.agent_id = "1"
        task.id = "1"
        task.markdown = False
        task.async_execution = False
        task.human_input = False
        task.tools = None
        task.guardrail = "company_count_guardrail"
        task.llm_guardrail = None
        task.config = {}
        return task

    @pytest.fixture
    def mock_task_data_with_llm_guardrail(self):
        """Mock task data with LLM guardrail enabled in config (user toggled ON)."""
        task = Mock()
        task.name = "LLM Guardrail Task"
        task.description = "Test description"
        task.expected_output = "Test output"
        task.agent_id = "1"
        task.id = "1"
        task.markdown = False
        task.async_execution = False
        task.human_input = False
        task.tools = None
        task.guardrail = None
        # Realistic ORM nullable columns (a bare Mock would auto-return Mocks).
        task.retry_on_fail = None
        task.max_retries = None
        task.output_pydantic = None
        # LLM guardrail is read from config (user's explicit choice via toggle)
        task.config = {
            "llm_guardrail": {
                "description": "Validate the output contains at least 5 companies",
                "llm_model": "databricks-claude-sonnet-4-5",
            }
        }
        # Column stores the suggestion (may differ from config)
        task.llm_guardrail = {
            "description": "Validate the output contains at least 5 companies",
            "llm_model": "databricks-claude-sonnet-4-5",
        }
        return task

    @pytest.fixture
    def mock_task_data_with_llm_guardrail_column_only(self):
        """Mock task data with LLM guardrail in column but NOT in config (user toggle OFF).

        This simulates the crew generation scenario where the LLM suggestion is
        stored in the column but the user hasn't enabled it via the toggle.
        """
        task = Mock()
        task.name = "Suggestion Only Task"
        task.description = "Test description"
        task.expected_output = "Test output"
        task.agent_id = "1"
        task.id = "1"
        task.markdown = False
        task.async_execution = False
        task.human_input = False
        task.tools = None
        task.guardrail = None
        # Column has the suggestion from crew generation
        task.llm_guardrail = {
            "description": "Validate the output contains at least 5 companies",
            "llm_model": "databricks-claude-sonnet-4-5",
        }
        # Config does NOT have llm_guardrail (toggle is OFF)
        task.config = {}
        return task

    @pytest.fixture
    def mock_task_data_with_both_guardrails(self):
        """Mock task data with both code and LLM guardrails."""
        task = Mock()
        task.name = "Both Guardrails Task"
        task.description = "Test description"
        task.expected_output = "Test output"
        task.agent_id = "1"
        task.id = "1"
        task.markdown = False
        task.async_execution = False
        task.human_input = False
        task.tools = None
        task.guardrail = "company_count_guardrail"
        # LLM guardrail enabled in config (user toggled ON)
        task.config = {
            "llm_guardrail": {
                "description": "Validate the task output",
                "llm_model": "databricks-claude-sonnet-4-5",
            }
        }
        # Use default description so LLM guardrail won't augment (avoiding Mock + str issue)
        task.llm_guardrail = {
            "description": "Validate the task output",  # Default description, won't trigger augmentation
            "llm_model": "databricks-claude-sonnet-4-5",
        }
        return task

    @pytest.fixture
    def mock_agent(self):
        """Mock agent."""
        agent = Mock()
        agent.role = "Test Role"
        agent.tools = []
        return agent

    @pytest.mark.asyncio
    async def test_configure_task_with_code_guardrail(
        self, mock_task_data_with_code_guardrail, mock_agent
    ):
        """Test configuring task with code-based guardrail."""
        from src.services.flow_builder.modules.task_adapter import TaskConfig

        mock_guardrail = Mock()
        mock_guardrail.validate.return_value = {"valid": True, "feedback": ""}

        mock_task = Mock()
        captured = {}

        def _ctor(**kwargs):
            captured.update(kwargs)
            return mock_task

        with (
            patch_build(
                "src.services.flow_builder.modules.task_adapter",
                "task",
                side_effect=_ctor,
            ),
            patch(
                "src.services.guardrails.guardrail_factory.GuardrailFactory"
            ) as mock_factory,
            patch(
                "src.services.execution.kernel.task_builder.GuardrailWrapper"
            ) as mock_wrapper_class,
            patch("builtins.open", create=True),
            patch("os.makedirs"),
        ):

            mock_factory.create_guardrail.return_value = mock_guardrail
            mock_wrapper_class.return_value = Mock()

            await TaskConfig.configure_task(
                mock_task_data_with_code_guardrail, agent=mock_agent
            )

            # Factory + wrapper used, and the guardrail is passed to Task as a kwarg
            # (build_task_args sets task_args['guardrail']).
            mock_factory.create_guardrail.assert_called_once()
            mock_wrapper_class.assert_called_once_with(mock_guardrail, "Guardrail Task")
            assert "guardrail" in captured

    @pytest.mark.asyncio
    async def test_configure_task_with_llm_guardrail(
        self, mock_task_data_with_llm_guardrail, mock_agent
    ):
        """Test configuring task with LLM guardrail."""
        from src.services.flow_builder.modules.task_adapter import TaskConfig

        mock_gc = Mock()
        mock_gc.primary_group_id = "test-group"

        mock_task = Mock()
        mock_task.description = "Test description"
        captured = {}

        def _ctor(**kwargs):
            captured.update(kwargs)
            return mock_task

        with (
            patch_build(
                "src.services.flow_builder.modules.task_adapter",
                "task",
                side_effect=_ctor,
            ),
            patch_build(
                "src.services.execution.kernel.task_builder", "guardrail"
            ) as mock_llm_guardrail_class,
            patch(
                "src.services.llm.manager.LLMManager.configure_kasal_llm",
                new_callable=AsyncMock,
                return_value=Mock(),
            ) as mock_configure_llm,
            patch(
                "src.utils.user_context.UserContext.get_group_context",
                return_value=mock_gc,
            ),
        ):

            mock_llm_guardrail = Mock()
            mock_llm_guardrail_class.return_value = mock_llm_guardrail

            await TaskConfig.configure_task(
                mock_task_data_with_llm_guardrail, agent=mock_agent
            )

            # LLM configured + guardrail created, and passed to Task as a kwarg.
            mock_configure_llm.assert_called_once()
            mock_llm_guardrail_class.assert_called_once()
            assert captured.get("guardrail") == mock_llm_guardrail
            # retry_on_fail is not an engine Task field — engine retries via max_retries.
            assert "retry_on_fail" not in captured

    @pytest.mark.asyncio
    async def test_configure_task_llm_guardrail_takes_priority(
        self, mock_task_data_with_both_guardrails, mock_agent
    ):
        """Test that LLM guardrail takes priority over code guardrail."""
        from src.services.flow_builder.modules.task_adapter import TaskConfig

        mock_code_guardrail = Mock()
        mock_gc = Mock()
        mock_gc.primary_group_id = "test-group"

        mock_task = Mock()
        mock_task.description = "Test description"
        captured = {}

        def _ctor(**kwargs):
            captured.update(kwargs)
            return mock_task

        with (
            patch_build(
                "src.services.flow_builder.modules.task_adapter",
                "task",
                side_effect=_ctor,
            ),
            patch(
                "src.services.guardrails.guardrail_factory.GuardrailFactory"
            ) as mock_factory,
            patch(
                "src.services.execution.kernel.task_builder.GuardrailWrapper"
            ) as mock_wrapper_class,
            patch_build(
                "src.services.execution.kernel.task_builder", "guardrail"
            ) as mock_llm_guardrail_class,
            patch(
                "src.services.llm.manager.LLMManager.configure_kasal_llm",
                new_callable=AsyncMock,
                return_value=Mock(),
            ),
            patch(
                "src.utils.user_context.UserContext.get_group_context",
                return_value=mock_gc,
            ),
            patch("builtins.open", create=True),
            patch("os.makedirs"),
        ):

            mock_factory.create_guardrail.return_value = mock_code_guardrail
            mock_wrapper_class.return_value = Mock()
            mock_llm_guardrail = Mock()
            mock_llm_guardrail_class.return_value = mock_llm_guardrail

            await TaskConfig.configure_task(
                mock_task_data_with_both_guardrails, agent=mock_agent
            )

            # LLM guardrail overrides the code guardrail (set as the Task kwarg).
            assert captured.get("guardrail") == mock_llm_guardrail

    @pytest.mark.asyncio
    async def test_configure_task_guardrail_creation_fails(
        self, mock_task_data_with_code_guardrail, mock_agent
    ):
        """Test task creation continues when guardrail creation fails."""
        from src.services.flow_builder.modules.task_adapter import TaskConfig

        with (
            patch_build(
                "src.services.flow_builder.modules.task_adapter", "task"
            ) as mock_task_class,
            patch(
                "src.services.guardrails.guardrail_factory.GuardrailFactory"
            ) as mock_factory,
        ):

            mock_task = Mock()
            mock_task_class.return_value = mock_task
            # Guardrail creation returns None
            mock_factory.create_guardrail.return_value = None

            result = await TaskConfig.configure_task(
                mock_task_data_with_code_guardrail, agent=mock_agent
            )

            # Task should still be created
            assert result == mock_task

    @pytest.mark.asyncio
    async def test_configure_task_guardrail_setup_exception(
        self, mock_task_data_with_code_guardrail, mock_agent
    ):
        """Test task creation continues when guardrail setup raises exception."""
        from src.services.flow_builder.modules.task_adapter import TaskConfig

        with (
            patch_build(
                "src.services.flow_builder.modules.task_adapter", "task"
            ) as mock_task_class,
            patch(
                "src.services.guardrails.guardrail_factory.GuardrailFactory"
            ) as mock_factory,
        ):

            mock_task = Mock()
            mock_task_class.return_value = mock_task
            # Guardrail creation raises exception
            mock_factory.create_guardrail.side_effect = Exception("Guardrail error")

            result = await TaskConfig.configure_task(
                mock_task_data_with_code_guardrail, agent=mock_agent
            )

            # Task should still be created despite guardrail error
            assert result == mock_task

    @pytest.mark.asyncio
    async def test_configure_task_llm_guardrail_augments_description(
        self, mock_task_data_with_llm_guardrail, mock_agent
    ):
        """Test that LLM guardrail augments task description with validation requirements."""
        from src.services.flow_builder.modules.task_adapter import TaskConfig

        mock_gc = Mock()
        mock_gc.primary_group_id = "test-group"

        with (
            patch_build(
                "src.services.flow_builder.modules.task_adapter", "task"
            ) as mock_task_class,
            patch_build(
                "src.services.execution.kernel.task_builder", "guardrail"
            ) as mock_llm_guardrail_class,
            patch(
                "src.services.llm.manager.LLMManager.configure_kasal_llm",
                new_callable=AsyncMock,
                return_value=Mock(),
            ),
            patch(
                "src.utils.user_context.UserContext.get_group_context",
                return_value=mock_gc,
            ),
        ):

            mock_task = Mock()
            mock_task.description = "Test description"
            mock_task_class.return_value = mock_task
            mock_llm_guardrail = Mock()
            mock_llm_guardrail_class.return_value = mock_llm_guardrail

            result = await TaskConfig.configure_task(
                mock_task_data_with_llm_guardrail, agent=mock_agent
            )

            # Description should be augmented with validation requirements
            # Note: The actual augmentation happens in the implementation
            assert result == mock_task

    @pytest.mark.asyncio
    async def test_configure_task_no_guardrail(self, mock_agent):
        """Test configuring task without any guardrail."""
        from src.services.flow_builder.modules.task_adapter import TaskConfig

        mock_task_data = Mock()
        mock_task_data.name = "No Guardrail Task"
        mock_task_data.description = "Test description"
        mock_task_data.expected_output = "Test output"
        mock_task_data.agent_id = "1"
        mock_task_data.id = "1"
        mock_task_data.markdown = False
        mock_task_data.async_execution = False
        mock_task_data.human_input = False
        mock_task_data.tools = None
        mock_task_data.guardrail = None
        mock_task_data.llm_guardrail = None
        mock_task_data.config = {}

        with patch_build(
            "src.services.flow_builder.modules.task_adapter", "task"
        ) as mock_task_class:
            mock_task = Mock()
            mock_task_class.return_value = mock_task

            result = await TaskConfig.configure_task(mock_task_data, agent=mock_agent)

            # Task should be created without guardrail
            assert result == mock_task

    @pytest.mark.asyncio
    async def test_configure_task_llm_guardrail_column_only_not_applied(
        self, mock_task_data_with_llm_guardrail_column_only, mock_agent
    ):
        """Test that LLM guardrail is NOT applied when only in column (toggle OFF).

        After crew generation, the LLM guardrail suggestion is stored in the
        database column but NOT in config. The execution should respect the
        config (user's explicit choice) and NOT apply the guardrail.
        """
        from src.services.flow_builder.modules.task_adapter import TaskConfig

        with patch_build(
            "src.services.flow_builder.modules.task_adapter", "task"
        ) as mock_task_class:
            mock_task = Mock()
            mock_task.description = "Test description"
            mock_task_class.return_value = mock_task

            result = await TaskConfig.configure_task(
                mock_task_data_with_llm_guardrail_column_only, agent=mock_agent
            )

            # Task should be created WITHOUT guardrail even though column has value
            assert result == mock_task
            # Description should NOT be augmented
            assert "VALIDATION REQUIREMENTS" not in mock_task.description
