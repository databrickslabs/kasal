"""TaskConfig.configure_task against the real class: fields, callbacks, output models and failures."""

import json
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.services.flow_builder.modules.task_adapter import TaskConfig
from tests.unit.helpers.harness_double import patch_build

from .support import make_real_task_with_mock_agent, make_task_data

pytestmark = pytest.mark.usefixtures("kasal_harness")


class TestConfigureTask:

    @pytest.mark.asyncio
    async def test_configure_task_no_task_data(self):
        result = await TaskConfig.configure_task(None)
        assert result is None

    @pytest.mark.asyncio
    async def test_configure_task_no_agent_returns_none(self):
        task_data = make_task_data()

        with (
            patch.object(
                TaskConfig, "_resolve_agent_for_task", new=AsyncMock(return_value=None)
            ),
            patch.object(TaskConfig, "_configure_task_tools", new=AsyncMock()),
        ):
            result = await TaskConfig.configure_task(task_data)
        assert result is None

    @pytest.mark.asyncio
    async def test_configure_task_success_basic(self):
        task_data = make_task_data()
        task, agent = make_real_task_with_mock_agent()

        with (
            patch.object(TaskConfig, "_configure_task_tools", new=AsyncMock()),
            patch_build(
                "src.services.flow_builder.modules.task_adapter",
                "task",
                return_value=task,
            ),
        ):
            result = await TaskConfig.configure_task(task_data, agent=agent)

        assert result is task

    @pytest.mark.asyncio
    async def test_configure_task_with_task_output_callback(self):
        task_data = make_task_data()
        task, agent = make_real_task_with_mock_agent()
        callback = MagicMock()

        with (
            patch.object(TaskConfig, "_configure_task_tools", new=AsyncMock()),
            patch_build(
                "src.services.flow_builder.modules.task_adapter",
                "task",
                return_value=task,
            ),
        ):
            await TaskConfig.configure_task(
                task_data, agent=agent, task_output_callback=callback
            )

        assert task.callback == callback

    @pytest.mark.asyncio
    async def test_configure_task_with_markdown(self):
        task_data = make_task_data(markdown=True)
        task, agent = make_real_task_with_mock_agent()

        captured_kwargs = {}

        def mock_task_ctor(**kwargs):
            captured_kwargs.update(kwargs)
            return task

        with (
            patch.object(TaskConfig, "_configure_task_tools", new=AsyncMock()),
            patch_build(
                "src.services.flow_builder.modules.task_adapter",
                "task",
                side_effect=mock_task_ctor,
            ),
        ):
            await TaskConfig.configure_task(task_data, agent=agent)

        # Unified to the crew path's wording ("markdown syntax").
        assert "markdown" in captured_kwargs.get("description", "").lower()

    @pytest.mark.asyncio
    async def test_configure_task_async_execution_set(self):
        task_data = make_task_data(async_execution=True)
        task, agent = make_real_task_with_mock_agent()

        captured_kwargs = {}

        def mock_task_ctor(**kwargs):
            captured_kwargs.update(kwargs)
            return task

        with (
            patch.object(TaskConfig, "_configure_task_tools", new=AsyncMock()),
            patch_build(
                "src.services.flow_builder.modules.task_adapter",
                "task",
                side_effect=mock_task_ctor,
            ),
        ):
            await TaskConfig.configure_task(task_data, agent=agent)

        assert captured_kwargs.get("async_execution") is True

    @pytest.mark.asyncio
    async def test_configure_task_human_input_set(self):
        task_data = make_task_data(human_input=True)
        task, agent = make_real_task_with_mock_agent()

        captured_kwargs = {}

        def mock_task_ctor(**kwargs):
            captured_kwargs.update(kwargs)
            return task

        with (
            patch.object(TaskConfig, "_configure_task_tools", new=AsyncMock()),
            patch_build(
                "src.services.flow_builder.modules.task_adapter",
                "task",
                side_effect=mock_task_ctor,
            ),
        ):
            await TaskConfig.configure_task(task_data, agent=agent)

        assert captured_kwargs.get("human_input") is True

    @pytest.mark.asyncio
    async def test_configure_task_guardrail_dict_config(self):
        """Guardrail config as dict is converted to JSON and factory is called."""
        task_data = make_task_data(guardrail={"type": "company_count", "max": 5})
        task, agent = make_real_task_with_mock_agent()

        captured_kwargs = {}

        def mock_task_ctor(**kwargs):
            captured_kwargs.update(kwargs)
            return task

        with (
            patch.object(TaskConfig, "_configure_task_tools", new=AsyncMock()),
            patch_build(
                "src.services.flow_builder.modules.task_adapter",
                "task",
                side_effect=mock_task_ctor,
            ),
            patch(
                "src.services.guardrails.guardrail_factory.GuardrailFactory"
            ) as MockGF,
        ):
            MockGF.create_guardrail.return_value = MagicMock()

            await TaskConfig.configure_task(task_data, agent=agent)

        MockGF.create_guardrail.assert_called_once()
        assert "guardrail" in captured_kwargs
        # retry_on_fail is not an engine Task field — engine retries via max_retries.
        assert "retry_on_fail" not in captured_kwargs

    @pytest.mark.asyncio
    async def test_configure_task_guardrail_self_reflection_stamps_run_model(self):
        """An LLM-backed code guardrail (self_reflection / prompt_injection_check)
        gets the run's model stamped into its config via resolve_guardrail_model
        (from the agent), so the LLM judge uses the SAME model as the run rather
        than the hardcoded default. Covers task_config.py:136-138."""
        task_data = make_task_data(guardrail={"type": "self_reflection"})
        task, agent = make_real_task_with_mock_agent()
        # Agent runs with this model (chat-input selection, top-down).
        agent.llm.model = "databricks/databricks-claude-sonnet-4-5"

        captured = {}

        def _capture(cfg):
            captured["cfg"] = cfg
            return MagicMock()

        with (
            patch.object(TaskConfig, "_configure_task_tools", new=AsyncMock()),
            patch_build(
                "src.services.flow_builder.modules.task_adapter",
                "task",
                return_value=task,
            ),
            patch(
                "src.services.guardrails.guardrail_factory.GuardrailFactory"
            ) as MockGF,
            patch(
                "src.services.guardrails.wrapper.GuardrailWrapper",
                return_value=MagicMock(),
            ),
        ):
            MockGF.create_guardrail.side_effect = _capture

            await TaskConfig.configure_task(task_data, agent=agent)

        # Reached the factory as JSON with the resolved (prefix-stripped) model stamped.
        sent = json.loads(captured["cfg"])
        assert sent["type"] == "self_reflection"
        assert sent["llm_model"] == "databricks-claude-sonnet-4-5"

    @pytest.mark.asyncio
    async def test_configure_task_guardrail_non_llm_type_not_stamped(self):
        """A non-LLM code guardrail (e.g. company_count) must NOT get an llm_model
        stamped — only self_reflection/prompt_injection_check do. Guards the
        branch condition at task_config.py:136."""
        task_data = make_task_data(guardrail={"type": "company_count", "max": 5})
        task, agent = make_real_task_with_mock_agent()
        agent.llm.model = "databricks/databricks-claude-sonnet-4-5"

        captured = {}

        def _capture(cfg):
            captured["cfg"] = cfg
            return MagicMock()

        with (
            patch.object(TaskConfig, "_configure_task_tools", new=AsyncMock()),
            patch_build(
                "src.services.flow_builder.modules.task_adapter",
                "task",
                return_value=task,
            ),
            patch(
                "src.services.guardrails.guardrail_factory.GuardrailFactory"
            ) as MockGF,
            patch(
                "src.services.guardrails.wrapper.GuardrailWrapper",
                return_value=MagicMock(),
            ),
        ):
            MockGF.create_guardrail.side_effect = _capture

            await TaskConfig.configure_task(task_data, agent=agent)

        sent = json.loads(captured["cfg"])
        assert "llm_model" not in sent

    @pytest.mark.asyncio
    async def test_configure_task_guardrail_factory_returns_none(self):
        task_data = make_task_data(guardrail='{"type": "unknown"}')
        task, agent = make_real_task_with_mock_agent()

        with (
            patch.object(TaskConfig, "_configure_task_tools", new=AsyncMock()),
            patch_build(
                "src.services.flow_builder.modules.task_adapter",
                "task",
                return_value=task,
            ),
            patch(
                "src.services.guardrails.guardrail_factory.GuardrailFactory"
            ) as MockGF,
        ):
            MockGF.create_guardrail.return_value = None

            result = await TaskConfig.configure_task(task_data, agent=agent)

        assert result is task  # Task still created, just no guardrail applied

    @pytest.mark.asyncio
    async def test_configure_task_guardrail_exception_continues(self):
        task_data = make_task_data(guardrail="bad_guardrail_string")
        task, agent = make_real_task_with_mock_agent()

        with (
            patch.object(TaskConfig, "_configure_task_tools", new=AsyncMock()),
            patch_build(
                "src.services.flow_builder.modules.task_adapter",
                "task",
                return_value=task,
            ),
            patch(
                "src.services.guardrails.guardrail_factory.GuardrailFactory",
                side_effect=ImportError("no module"),
            ),
        ):
            result = await TaskConfig.configure_task(task_data, agent=agent)

        # Should still return task even if guardrail setup fails
        assert result is task

    @pytest.mark.asyncio
    async def test_configure_task_llm_guardrail_dict_config(self):
        task_data = make_task_data(
            config={
                "llm_guardrail": {
                    "description": "Validate output",
                    "llm_model": "databricks-claude",
                }
            }
        )
        task, agent = make_real_task_with_mock_agent()

        mock_gc = MagicMock()
        mock_gc.primary_group_id = "test-group"

        captured_kwargs = {}

        def mock_task_ctor(**kwargs):
            captured_kwargs.update(kwargs)
            return task

        with (
            patch.object(TaskConfig, "_configure_task_tools", new=AsyncMock()),
            patch_build(
                "src.services.flow_builder.modules.task_adapter",
                "task",
                side_effect=mock_task_ctor,
            ),
            patch_build(
                "src.services.execution.kernel.task_builder", "guardrail"
            ) as MockLLMG,
            patch(
                "src.services.llm.manager.LLMManager.configure_kasal_llm",
                new_callable=AsyncMock,
                return_value=MagicMock(),
            ),
            patch(
                "src.utils.user_context.UserContext.get_group_context",
                return_value=mock_gc,
            ),
        ):
            MockLLMG.return_value = MagicMock()

            await TaskConfig.configure_task(task_data, agent=agent)

        # LLM guardrail should be applied (as a Task kwarg, with retry enabled)
        assert "guardrail" in captured_kwargs
        # retry_on_fail is not an engine Task field — engine retries via max_retries.
        assert "retry_on_fail" not in captured_kwargs

    @pytest.mark.asyncio
    async def test_configure_task_llm_guardrail_object_config(self):
        """llm_guardrail config as an object (not dict)."""
        llm_guardrail_cfg = MagicMock()
        llm_guardrail_cfg.description = "Validate"
        llm_guardrail_cfg.llm_model = "databricks-model"

        task_data = make_task_data(config={"llm_guardrail": llm_guardrail_cfg})
        task, agent = make_real_task_with_mock_agent()

        mock_gc = MagicMock()
        mock_gc.primary_group_id = "test-group"

        with (
            patch.object(TaskConfig, "_configure_task_tools", new=AsyncMock()),
            patch_build(
                "src.services.flow_builder.modules.task_adapter",
                "task",
                return_value=task,
            ),
            patch_build(
                "src.services.execution.kernel.task_builder", "guardrail"
            ) as MockLLMG,
            patch(
                "src.services.llm.manager.LLMManager.configure_kasal_llm",
                new_callable=AsyncMock,
                return_value=MagicMock(),
            ),
            patch(
                "src.utils.user_context.UserContext.get_group_context",
                return_value=mock_gc,
            ),
        ):
            mock_llm_guardrail = MagicMock()
            MockLLMG.return_value = mock_llm_guardrail

            result = await TaskConfig.configure_task(task_data, agent=agent)

        assert result is task

    async def _run_guardrail_and_get_model(self, guardrail_cfg, agent_model):
        """Configure a task with the given guardrail config + agent model,
        returning the model name passed to LLMManager.configure_kasal_llm."""
        task_data = make_task_data(config={"llm_guardrail": guardrail_cfg})
        task, agent = make_real_task_with_mock_agent()
        agent.llm.model = agent_model

        mock_gc = MagicMock()
        mock_gc.primary_group_id = "test-group"
        mock_configure_llm = AsyncMock(return_value=MagicMock())

        with (
            patch.object(TaskConfig, "_configure_task_tools", new=AsyncMock()),
            patch_build(
                "src.services.flow_builder.modules.task_adapter",
                "task",
                return_value=task,
            ),
            patch_build(
                "src.services.execution.kernel.task_builder", "guardrail"
            ) as MockLLMG,
            patch(
                "src.services.llm.manager.LLMManager.configure_kasal_llm",
                new=mock_configure_llm,
            ),
            patch(
                "src.utils.user_context.UserContext.get_group_context",
                return_value=mock_gc,
            ),
        ):
            MockLLMG.return_value = MagicMock()
            await TaskConfig.configure_task(task_data, agent=agent)

        mock_configure_llm.assert_called_once()
        call_args = mock_configure_llm.call_args
        return (
            call_args.args[0]
            if call_args.args
            else call_args.kwargs.get("model_name", "")
        )

    @pytest.mark.asyncio
    async def test_configure_task_llm_guardrail_defaults_to_agent_model(self):
        """With no explicit guardrail model, the guardrail defaults to the model
        its AGENT runs with (the chat-input selection), prefix-stripped."""
        model = await self._run_guardrail_and_get_model(
            {"description": "Validate"},  # no llm_model -> inherit run/agent model
            agent_model="databricks/run-selected-model",
        )
        assert model == "run-selected-model"

    @pytest.mark.asyncio
    async def test_configure_task_llm_guardrail_explicit_model_wins(self):
        """An explicitly chosen guardrail model overrides the agent/run model."""
        model = await self._run_guardrail_and_get_model(
            {"description": "Validate", "llm_model": "databricks-claude-opus-4"},
            agent_model="databricks/run-selected-model",
        )
        assert model == "databricks-claude-opus-4"

    @pytest.mark.asyncio
    async def test_configure_task_llm_guardrail_augments_description(self):
        """Non-default guardrail description augments task description."""
        task_data = make_task_data(
            config={
                "llm_guardrail": {
                    "description": "Check for exactly 5 items",
                    "llm_model": "databricks/claude",
                }
            }
        )
        task, agent = make_real_task_with_mock_agent()

        mock_gc = MagicMock()
        mock_gc.primary_group_id = "test-group"

        captured_desc = {}

        def mock_task_ctor(**kwargs):
            captured_desc["description"] = kwargs.get("description", "")
            return task

        with (
            patch.object(TaskConfig, "_configure_task_tools", new=AsyncMock()),
            patch_build(
                "src.services.flow_builder.modules.task_adapter",
                "task",
                side_effect=mock_task_ctor,
            ),
            patch_build("src.services.execution.kernel.task_builder", "guardrail"),
            patch(
                "src.services.llm.manager.LLMManager.configure_kasal_llm",
                new_callable=AsyncMock,
                return_value=MagicMock(),
            ),
            patch(
                "src.utils.user_context.UserContext.get_group_context",
                return_value=mock_gc,
            ),
        ):
            await TaskConfig.configure_task(task_data, agent=agent)

        # description should include VALIDATION REQUIREMENTS
        assert (
            "VALIDATION REQUIREMENTS" in task.description
            or "VALIDATION REQUIREMENTS" in captured_desc.get("description", "")
        )

    @pytest.mark.asyncio
    async def test_configure_task_llm_guardrail_exception_continues(self):
        task_data = make_task_data(
            config={"llm_guardrail": {"description": "validate", "llm_model": "m"}}
        )
        task, agent = make_real_task_with_mock_agent()

        mock_gc = MagicMock()
        mock_gc.primary_group_id = "test-group"

        with (
            patch.object(TaskConfig, "_configure_task_tools", new=AsyncMock()),
            patch_build(
                "src.services.flow_builder.modules.task_adapter",
                "task",
                return_value=task,
            ),
            patch_build(
                "src.services.execution.kernel.task_builder",
                "guardrail",
                side_effect=ImportError("no crewai"),
            ),
            patch(
                "src.services.llm.manager.LLMManager.configure_kasal_llm",
                new_callable=AsyncMock,
                return_value=MagicMock(),
            ),
            patch(
                "src.utils.user_context.UserContext.get_group_context",
                return_value=mock_gc,
            ),
        ):
            result = await TaskConfig.configure_task(task_data, agent=agent)

        assert result is task

    @pytest.mark.asyncio
    async def test_configure_task_exception_returns_none(self):
        task_data = make_task_data()
        _, agent = make_real_task_with_mock_agent()

        with patch.object(
            TaskConfig,
            "_configure_task_tools",
            new=AsyncMock(side_effect=RuntimeError("tools fail")),
        ):
            result = await TaskConfig.configure_task(task_data, agent=agent)

        assert result is None
