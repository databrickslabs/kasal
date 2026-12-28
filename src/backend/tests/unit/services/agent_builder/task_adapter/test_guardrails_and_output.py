"""create_task: guardrails, and pydantic / JSON output configuration."""

from unittest.mock import Mock, patch

import pytest
from pydantic import create_model

from src.services.agent_builder.task_adapter import create_task
from src.services.execution.runtime import Agent, Task

pytestmark = pytest.mark.usefixtures("kasal_harness")


class TestCreateTaskGuardrails:
    """create_task: guardrails built from the task config and how their checks report."""

    @pytest.mark.asyncio
    async def test_create_task_with_guardrail(self):
        """Test creating a task with guardrail configuration."""
        task_key = "guardrail_task"
        task_config = {
            "description": "Task description",
            "expected_output": "Expected output",
            "guardrail": {"type": "test_guardrail", "config": "test"},
            "retry_on_fail": False,
        }
        agent = Agent(
            role="TestRole", goal="Test Goal", backstory="Test Backstory", verbose=True
        )

        mock_guardrail = Mock()
        mock_guardrail.validate.return_value = {"valid": True}

        with (
            patch(
                "src.services.guardrails.guardrail_factory.GuardrailFactory"
            ) as mock_factory,
        ):
            mock_factory.create_guardrail.return_value = mock_guardrail

            task = await create_task(task_key, task_config, agent)

        assert hasattr(task, "guardrail")
        # Note: retry_on_fail is passed to CrewAI during task creation but may not be accessible as an attribute

        # Test the guardrail function
        output = Mock()
        valid, result = task.guardrail(output)
        assert valid
        assert result == output

    @pytest.mark.asyncio
    async def test_create_task_with_guardrail_validation_failure(self):
        """Test guardrail validation failure."""
        task_key = "guardrail_fail_task"
        task_config = {
            "description": "Task description",
            "expected_output": "Expected output",
            "guardrail": {"type": "test_guardrail"},
        }
        agent = Agent(
            role="TestRole", goal="Test Goal", backstory="Test Backstory", verbose=True
        )

        mock_guardrail = Mock()
        mock_guardrail.validate.return_value = {
            "valid": False,
            "feedback": "Validation failed",
        }

        with (
            patch(
                "src.services.guardrails.guardrail_factory.GuardrailFactory"
            ) as mock_factory,
            patch("os.makedirs"),
            patch("builtins.open", create=True),
        ):
            mock_factory.create_guardrail.return_value = mock_guardrail

            task = await create_task(task_key, task_config, agent)

            # Test the guardrail function with failure
            output = Mock()
            valid, feedback = task.guardrail(output)
            assert not valid
            assert feedback == "Validation failed"

    @pytest.mark.asyncio
    async def test_create_task_guardrail_validation_exception(self):
        """Test guardrail validation exception handling (lines 555-563)."""
        task_key = "guardrail_exception_task"
        task_config = {
            "description": "Task description",
            "expected_output": "Expected output",
            "guardrail": {"type": "test_guardrail"},
        }
        agent = Agent(
            role="TestRole", goal="Test Goal", backstory="Test Backstory", verbose=True
        )

        mock_guardrail = Mock()
        # Make validate raise an exception
        mock_guardrail.validate.side_effect = Exception("Validation error occurred")

        with (
            patch(
                "src.services.guardrails.guardrail_factory.GuardrailFactory"
            ) as mock_factory,
            patch("os.makedirs"),
            patch("builtins.open", create=True),
        ):
            mock_factory.create_guardrail.return_value = mock_guardrail

            task = await create_task(task_key, task_config, agent)

            # Test the guardrail function with exception
            output = Mock()
            valid, error_msg = task.guardrail(output)
            assert not valid
            assert "Validation error" in error_msg

    @pytest.mark.asyncio
    async def test_create_task_guardrail_creation_failed_with_callback(self):
        """Test guardrail creation failure with existing callback (lines 575-578)."""
        existing_callback = Mock()
        task_key = "guardrail_fail_callback_task"
        task_config = {
            "description": "Task description",
            "expected_output": "Expected output",
            "guardrail": {"type": "test_guardrail"},
            "callback": existing_callback,
        }
        agent = Agent(
            role="TestRole", goal="Test Goal", backstory="Test Backstory", verbose=True
        )

        with (
            patch(
                "src.services.guardrails.guardrail_factory.GuardrailFactory"
            ) as mock_factory,
        ):
            # Guardrail creation fails
            mock_factory.create_guardrail.return_value = None

            task = await create_task(task_key, task_config, agent)

        # Should preserve the existing callback when guardrail creation fails
        assert task.callback == existing_callback

    @pytest.mark.asyncio
    async def test_create_task_guardrail_factory_import_error(self):
        """Test guardrail setup when factory import fails."""
        task_key = "guardrail_import_error_task"
        task_config = {
            "description": "Task description",
            "expected_output": "Expected output",
            "guardrail": {"type": "test_guardrail"},
            "callback": Mock(),  # Existing callback should be preserved
        }
        agent = Agent(
            role="TestRole", goal="Test Goal", backstory="Test Backstory", verbose=True
        )

        # Mock import error when trying to import GuardrailFactory
        with patch(
            "builtins.__import__",
            side_effect=ImportError("Cannot import guardrail factory"),
        ):
            task = await create_task(task_key, task_config, agent)

        # Should preserve existing callback when guardrail setup fails
        assert task.callback == task_config["callback"]


class TestCreateTaskOutput:
    """create_task: pydantic and JSON output configuration."""

    @pytest.mark.asyncio
    async def test_create_task_with_output_pydantic(self):
        """Test creating a task with output_pydantic configuration."""
        task_key = "pydantic_task"
        task_config = {
            "description": "Task description",
            "expected_output": "Expected output",
            "output_pydantic": "TestModel",
        }
        agent = Agent(
            role="TestRole", goal="Test Goal", backstory="Test Backstory", verbose=True
        )
        agent.llm = Mock()
        agent.llm.model = "test-model"

        # Create a test Pydantic model
        TestModel = create_model("TestModel", name=(str, ...))

        with (
            patch(
                "src.services.catalog.schema_models.get_pydantic_class_from_name"
            ) as mock_get_pydantic,
            patch(
                "src.services.execution.kernel.model_conversion_handler.get_compatible_converter_for_model"
            ) as mock_converter,
        ):
            mock_get_pydantic.return_value = TestModel
            mock_converter.return_value = (None, TestModel, False, True)

            task = await create_task(task_key, task_config, agent)

        assert task.output_pydantic == TestModel

    @pytest.mark.asyncio
    async def test_create_task_pydantic_model_not_found(self):
        """Test when pydantic model is not found (line 649)."""
        task_key = "pydantic_not_found_task"
        task_config = {
            "description": "Task description",
            "expected_output": "Expected output",
            "output_pydantic": "NonExistentModel",
        }
        agent = Agent(
            role="TestRole", goal="Test Goal", backstory="Test Backstory", verbose=True
        )

        with (
            patch(
                "src.services.catalog.schema_models.get_pydantic_class_from_name"
            ) as mock_get_pydantic,
        ):
            # Model not found
            mock_get_pydantic.return_value = None

            task = await create_task(task_key, task_config, agent)

        # output_pydantic should not be set when model is not found
        assert not hasattr(task, "output_pydantic") or task.output_pydantic is None

    @pytest.mark.asyncio
    async def test_create_task_output_json_string_false(self):
        """Test output_json handling when it's string 'false'."""
        task_key = "output_json_false_task"
        task_config = {
            "description": "Task description",
            "expected_output": "Expected output",
            "output_json": "false",  # String false should not be included
        }
        agent = Agent(
            role="TestRole", goal="Test Goal", backstory="Test Backstory", verbose=True
        )

        task = await create_task(task_key, task_config, agent)

        # output_json should not be set when it's "false"
        assert not hasattr(task, "output_json") or task.output_json != "false"

    @pytest.mark.asyncio
    async def test_create_task_output_json_string_true(self):
        """Test output_json handling when it's string 'true'."""
        task_key = "output_json_true_task"
        task_config = {
            "description": "Task description",
            "expected_output": "Expected output",
            "output_json": "true",  # String true should be included
        }
        agent = Agent(
            role="TestRole", goal="Test Goal", backstory="Test Backstory", verbose=True
        )

        task = await create_task(task_key, task_config, agent)

        # String output_json should be ignored since CrewAI requires BaseModel class
        assert isinstance(task, Task)

    @pytest.mark.asyncio
    async def test_create_task_pydantic_output_not_compatible(self):
        """Test output_pydantic when model is not compatible."""
        task_key = "incompatible_pydantic_task"
        task_config = {
            "description": "Task description",
            "expected_output": "Expected output",
            "output_pydantic": "TestModel",
        }
        agent = Agent(
            role="TestRole", goal="Test Goal", backstory="Test Backstory", verbose=True
        )
        agent.llm = Mock()
        agent.llm.model = "test-model"

        # Create a test Pydantic model
        TestModel = create_model("TestModel", name=(str, ...))

        with (
            patch(
                "src.services.catalog.schema_models.get_pydantic_class_from_name"
            ) as mock_get_pydantic,
            patch(
                "src.services.execution.kernel.model_conversion_handler.get_compatible_converter_for_model"
            ) as mock_converter,
        ):
            mock_get_pydantic.return_value = TestModel
            # Return incompatible result
            mock_converter.return_value = (None, None, False, False)

            task = await create_task(task_key, task_config, agent)

        # Should fall back to standard approach
        assert task.output_pydantic == TestModel

    @pytest.mark.asyncio
    async def test_create_task_pydantic_output_use_converter(self):
        """Test output_pydantic when using converter class."""
        task_key = "converter_pydantic_task"
        task_config = {
            "description": "Task description",
            "expected_output": "Expected output",
            "output_pydantic": "TestModel",
        }
        agent = Agent(
            role="TestRole", goal="Test Goal", backstory="Test Backstory", verbose=True
        )
        agent.llm = Mock()
        agent.llm.model = "test-model"

        # Create a test Pydantic model and converter. Task.converter_cls is
        # Any-typed, so any class exposing to_pydantic/to_json works.

        TestModel = create_model("TestModel", name=(str, ...))

        class MockConverter:
            def to_pydantic(self, data, agent=None):
                return TestModel(name="test")

            def to_json(self, data, agent=None):
                return '{"name": "test"}'

        with (
            patch(
                "src.services.catalog.schema_models.get_pydantic_class_from_name"
            ) as mock_get_pydantic,
            patch(
                "src.services.execution.kernel.model_conversion_handler.get_compatible_converter_for_model"
            ) as mock_converter,
        ):
            mock_get_pydantic.return_value = TestModel
            # Return compatible result with converter
            mock_converter.return_value = (MockConverter, TestModel, False, True)

            task = await create_task(task_key, task_config, agent)

        # Should use converter
        assert task.converter_cls == MockConverter
        assert task.output_pydantic == TestModel

    @pytest.mark.asyncio
    async def test_create_task_pydantic_output_use_json_approach(self):
        """Test output_pydantic when using output_json approach."""
        task_key = "json_approach_task"
        task_config = {
            "description": "Task description",
            "expected_output": "Expected output",
            "output_pydantic": "TestModel",
        }
        agent = Agent(
            role="TestRole", goal="Test Goal", backstory="Test Backstory", verbose=True
        )
        agent.llm = Mock()
        agent.llm.model = "test-model"

        # Create a test Pydantic model
        TestModel = create_model("TestModel", name=(str, ...))

        with (
            patch(
                "src.services.catalog.schema_models.get_pydantic_class_from_name"
            ) as mock_get_pydantic,
            patch(
                "src.services.execution.kernel.model_conversion_handler.get_compatible_converter_for_model"
            ) as mock_converter,
            patch(
                "src.services.execution.kernel.model_conversion_handler.configure_output_json_approach"
            ) as mock_configure,
        ):
            mock_get_pydantic.return_value = TestModel
            # Return compatible result with json approach
            mock_converter.return_value = (None, TestModel, True, True)

            # Mock configure_output_json_approach to return a dict with task args
            def mock_configure_fn(task_args, pydantic_class):
                # Return the original task_args with output_json added
                task_args_copy = task_args.copy()
                task_args_copy["output_json"] = pydantic_class
                return task_args_copy

            mock_configure.side_effect = mock_configure_fn

            await create_task(task_key, task_config, agent)

        # Should call configure_output_json_approach
        mock_configure.assert_called_once()
