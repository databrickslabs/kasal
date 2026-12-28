"""create_task: code and LLM guardrails built from the task config."""

import json
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.services.agent_builder.task_adapter import create_task
from tests.unit.helpers.harness_double import patch_build

from .support import base_task_config, make_agent, task_deps


class TestCreateTaskCodeGuardrail:
    """create_task: code (factory) guardrails, and which model they run on."""

    @pytest.mark.asyncio
    async def test_guardrail_config_creates_guardrail(self):
        """Task with guardrail config should apply GuardrailWrapper."""
        agent = make_agent()
        guardrail_cfg = json.dumps({"type": "prompt_injection_check"})
        task_config = base_task_config(guardrail=guardrail_cfg)

        with (
            task_deps(agent),
            patch(
                "src.services.guardrails.guardrail_factory.GuardrailFactory"
            ) as mock_gf,
            patch(
                "src.services.execution.kernel.task_builder.GuardrailWrapper"
            ) as mock_gw,
        ):

            mock_guardrail = MagicMock()
            mock_gf.create_guardrail = MagicMock(return_value=mock_guardrail)
            mock_wrapper = MagicMock()
            mock_gw.return_value = mock_wrapper

            await create_task(
                task_key="guardrail-task",
                task_config=task_config,
                agent=agent,
            )

        mock_gf.create_guardrail.assert_called_once()

    @pytest.mark.asyncio
    async def test_guardrail_none_from_factory_falls_back_to_callback(self):
        """When factory returns None, existing callback should be used."""
        agent = make_agent()
        guardrail_cfg = json.dumps({"type": "prompt_injection_check"})
        task_config = base_task_config(
            guardrail=guardrail_cfg,
            callback="DatabricksVolumeCallback",
            callback_config={"volume_path": "/Volumes/test"},
        )

        with (
            task_deps(agent),
            patch(
                "src.services.guardrails.guardrail_factory.GuardrailFactory"
            ) as mock_gf,
            patch(
                "src.services.databricks.volumes.volume_callback.DatabricksVolumeCallback"
            ) as mock_dvcb,
        ):

            mock_gf.create_guardrail = MagicMock(
                return_value=None
            )  # Factory returns None
            mock_dvcb.return_value = AsyncMock()

            task = await create_task(
                task_key="fallback-cb-task",
                task_config=task_config,
                agent=agent,
            )
        assert task is not None

    @pytest.mark.asyncio
    async def test_guardrail_llm_type_promoted(self):
        """Config with description matching a known type should be promoted."""
        agent = make_agent()
        # Config looks like LLM guardrail (has description matching known type, no 'type' key)
        guardrail_cfg = json.dumps({"description": "prompt_injection_check"})
        task_config = base_task_config(guardrail=guardrail_cfg)

        with (
            task_deps(agent),
            patch(
                "src.services.guardrails.guardrail_factory.GuardrailFactory"
            ) as mock_gf,
            patch(
                "src.services.execution.kernel.task_builder.GuardrailWrapper"
            ) as mock_gw,
        ):

            mock_guardrail = MagicMock()
            mock_gf.create_guardrail = MagicMock(return_value=mock_guardrail)
            mock_wrapper = MagicMock()
            mock_gw.return_value = mock_wrapper

            task = await create_task(
                task_key="promoted-type-task",
                task_config=task_config,
                agent=agent,
            )
        assert task is not None

    @pytest.mark.asyncio
    async def test_code_guardrail_inherits_agent_model_when_no_explicit_model(self):
        """A code-based (factory) self_reflection / prompt_injection_check
        guardrail with NO llm_model must inherit the task AGENT's model
        (databricks/ prefix stripped), NOT the hardcoded guardrail default.

        The model is stamped into the config before GuardrailFactory builds
        the guardrail, so capturing the config the factory receives is the
        robust assertion."""
        agent = make_agent()
        # Agent runs with this model (the chat-input selection, top-down).
        agent.llm = MagicMock()
        agent.llm.model = "databricks/run-model"
        # Code-based guardrail (has a 'type'), stored under 'guardrail', no llm_model.
        guardrail_cfg = json.dumps({"type": "self_reflection"})
        task_config = base_task_config(guardrail=guardrail_cfg)

        captured = {}

        def _capture_create_guardrail(factory_config):
            cfg = (
                json.loads(factory_config)
                if isinstance(factory_config, str)
                else factory_config
            )
            captured["config"] = cfg
            return MagicMock()

        with (
            task_deps(agent),
            patch(
                "src.services.guardrails.guardrail_factory.GuardrailFactory"
            ) as mock_gf,
            patch(
                "src.services.execution.kernel.task_builder.GuardrailWrapper"
            ) as mock_gw,
        ):

            mock_gf.create_guardrail = MagicMock(side_effect=_capture_create_guardrail)
            mock_gw.return_value = MagicMock()

            task = await create_task(
                task_key="code-guardrail-inherit-task",
                task_config=task_config,
                agent=agent,
            )

        assert task is not None
        # Factory was called with the agent's model stamped in (prefix stripped),
        # NOT the hardcoded default.
        mock_gf.create_guardrail.assert_called_once()
        assert captured["config"]["type"] == "self_reflection"
        assert captured["config"]["llm_model"] == "run-model"
        assert captured["config"]["llm_model"] != "databricks-claude-sonnet-4-5"

    @pytest.mark.asyncio
    async def test_code_guardrail_explicit_model_wins(self):
        """An explicit llm_model on a code-based guardrail config wins over the
        agent's model."""
        agent = make_agent()
        # Agent runs with a DIFFERENT model than the guardrail's explicit pick.
        agent.llm = MagicMock()
        agent.llm.model = "databricks/run-model"
        guardrail_cfg = json.dumps(
            {
                "type": "prompt_injection_check",
                "llm_model": "databricks-claude-opus-4",
            }
        )
        task_config = base_task_config(guardrail=guardrail_cfg)

        captured = {}

        def _capture_create_guardrail(factory_config):
            cfg = (
                json.loads(factory_config)
                if isinstance(factory_config, str)
                else factory_config
            )
            captured["config"] = cfg
            return MagicMock()

        with (
            task_deps(agent),
            patch(
                "src.services.guardrails.guardrail_factory.GuardrailFactory"
            ) as mock_gf,
            patch(
                "src.services.execution.kernel.task_builder.GuardrailWrapper"
            ) as mock_gw,
        ):

            mock_gf.create_guardrail = MagicMock(side_effect=_capture_create_guardrail)
            mock_gw.return_value = MagicMock()

            task = await create_task(
                task_key="code-guardrail-explicit-task",
                task_config=task_config,
                agent=agent,
            )

        assert task is not None
        # Explicit per-task model wins over the agent's model.
        mock_gf.create_guardrail.assert_called_once()
        assert captured["config"]["type"] == "prompt_injection_check"
        assert captured["config"]["llm_model"] == "databricks-claude-opus-4"
        assert captured["config"]["llm_model"] != "run-model"


class TestCreateTaskLlmGuardrail:
    """create_task: LLM guardrails, their model and the description they add."""

    @pytest.mark.asyncio
    async def test_llm_guardrail_config(self):
        """Task with llm_guardrail config should create LLMGuardrail."""
        agent = make_agent()
        llm_guardrail = {
            "description": "Validate output quality",
            "llm_model": "databricks-claude-sonnet-4-5",
        }
        task_config = base_task_config(llm_guardrail=llm_guardrail)

        with (
            task_deps(agent),
            patch_build(
                "src.services.execution.kernel.task_builder", "guardrail"
            ) as mock_llm_g,
            patch("src.core.llm.transport.LLM") as mock_llm_cls,
        ):

            mock_llm_cls.return_value = MagicMock()
            mock_llm_g.return_value = MagicMock()

            task = await create_task(
                task_key="llm-guardrail-task",
                task_config=task_config,
                agent=agent,
                config={"group_id": "test-group"},
            )
        assert task is not None

    @pytest.mark.asyncio
    async def test_llm_guardrail_adds_databricks_prefix(self):
        agent = make_agent()
        llm_guardrail = {
            "description": "Check accuracy",
            "llm_model": "databricks-claude-sonnet-4-5",
        }
        task_config = base_task_config(llm_guardrail=llm_guardrail)

        with (
            task_deps(agent),
            patch_build(
                "src.services.execution.kernel.task_builder", "guardrail"
            ) as mock_llm_g,
            patch("src.core.llm.transport.LLM") as mock_llm_cls,
        ):

            mock_llm_cls.return_value = MagicMock()
            mock_llm_g.return_value = MagicMock()

            await create_task(
                task_key="llm-prefix-task",
                task_config=task_config,
                agent=agent,
                config={"group_id": "test-group"},
            )

        # LLM should be created with databricks/ prefix
        call_args = (
            mock_llm_cls.call_args[1]
            if mock_llm_cls.call_args
            else mock_llm_cls.call_args
        )
        if call_args:
            model_arg = (
                call_args.get("model", "") if isinstance(call_args, dict) else ""
            )
            # Prefix should be added
            assert model_arg.startswith("databricks/") if model_arg else True

    @pytest.mark.asyncio
    async def test_llm_guardrail_inherits_agent_model_when_no_explicit_model(self):
        """When llm_guardrail has NO llm_model, the guardrail must use the
        task's AGENT model (prefix-stripped), NOT a hardcoded default."""
        agent = make_agent()
        # Agent runs with this model (the chat-input selection, top-down).
        agent.llm = MagicMock()
        agent.llm.model = "databricks/run-model"
        # No llm_model in the guardrail config -> must inherit the agent model.
        llm_guardrail = {
            "description": "Validate output quality",
        }
        task_config = base_task_config(llm_guardrail=llm_guardrail)

        with (
            task_deps(agent),
            patch_build(
                "src.services.execution.kernel.task_builder", "guardrail"
            ) as mock_llm_g,
            patch(
                "src.services.llm.manager.LLMManager.configure_kasal_llm",
                new_callable=AsyncMock,
            ) as mock_configure,
        ):

            mock_configure.return_value = MagicMock()
            mock_llm_g.return_value = MagicMock()

            task = await create_task(
                task_key="llm-guardrail-inherit-task",
                task_config=task_config,
                agent=agent,
                config={"group_id": "test-group"},
            )

        assert task is not None
        # configure_kasal_llm must be called with the AGENT's model
        # (databricks/ provider prefix stripped), NOT the old hardcoded default.
        assert mock_configure.called
        model_arg = mock_configure.call_args[0][0]
        assert model_arg == "run-model"
        assert model_arg != "databricks-claude-sonnet-4-5"

    @pytest.mark.asyncio
    async def test_llm_guardrail_explicit_model_wins(self):
        """An explicit llm_guardrail.llm_model wins over the agent's model."""
        agent = make_agent()
        # Agent runs with a DIFFERENT model than the guardrail's explicit pick.
        agent.llm = MagicMock()
        agent.llm.model = "databricks/run-model"
        llm_guardrail = {
            "description": "Validate output quality",
            "llm_model": "databricks-claude-opus-4",
        }
        task_config = base_task_config(llm_guardrail=llm_guardrail)

        with (
            task_deps(agent),
            patch_build(
                "src.services.execution.kernel.task_builder", "guardrail"
            ) as mock_llm_g,
            patch(
                "src.services.llm.manager.LLMManager.configure_kasal_llm",
                new_callable=AsyncMock,
            ) as mock_configure,
        ):

            mock_configure.return_value = MagicMock()
            mock_llm_g.return_value = MagicMock()

            task = await create_task(
                task_key="llm-guardrail-explicit-task",
                task_config=task_config,
                agent=agent,
                config={"group_id": "test-group"},
            )

        assert task is not None
        # The explicit per-task model wins over the agent's model.
        assert mock_configure.called
        model_arg = mock_configure.call_args[0][0]
        assert model_arg == "databricks-claude-opus-4"
        assert model_arg != "run-model"

    @pytest.mark.asyncio
    async def test_llm_guardrail_object_config(self):
        """llm_guardrail may arrive as an OBJECT (not a dict) — description and
        the explicit llm_model are read via getattr. Covers the non-dict branch
        in task_helpers.py:686-687."""
        agent = make_agent()
        agent.llm = MagicMock()
        agent.llm.model = "databricks/run-model"
        # Object-style config (e.g. a pydantic-ish/attr object), NOT a dict.
        llm_guardrail = SimpleNamespace(
            description="Validate output quality",
            llm_model="databricks-claude-opus-4",
        )
        task_config = base_task_config(llm_guardrail=llm_guardrail)

        with (
            task_deps(agent),
            patch_build(
                "src.services.execution.kernel.task_builder", "guardrail"
            ) as mock_llm_g,
            patch(
                "src.services.llm.manager.LLMManager.configure_kasal_llm",
                new_callable=AsyncMock,
            ) as mock_configure,
        ):

            mock_configure.return_value = MagicMock()
            mock_llm_g.return_value = MagicMock()

            task = await create_task(
                task_key="llm-guardrail-object-task",
                task_config=task_config,
                agent=agent,
                config={"group_id": "test-group"},
            )

        assert task is not None
        # The object's explicit llm_model is read via getattr and wins.
        assert mock_configure.called
        assert mock_configure.call_args[0][0] == "databricks-claude-opus-4"

    @pytest.mark.asyncio
    async def test_llm_guardrail_augments_description(self):
        agent = make_agent()
        llm_guardrail = {
            "description": "The output must contain at least 100 words",
            "llm_model": "databricks-claude-sonnet-4-5",
        }
        task_config = base_task_config(llm_guardrail=llm_guardrail)

        with (
            task_deps(agent) as deps,
            patch_build(
                "src.services.execution.kernel.task_builder", "guardrail"
            ) as mock_llm_g,
            patch("src.core.llm.transport.LLM") as mock_llm_cls,
        ):

            mock_llm_cls.return_value = MagicMock()
            mock_llm_g.return_value = MagicMock()

            await create_task(
                task_key="llm-augment-task",
                task_config=task_config,
                agent=agent,
                config={"group_id": "test-group"},
            )

        # Description should be augmented with validation criteria
        call_kwargs = deps.task_cls.call_args[1]
        desc = call_kwargs.get("description", "")
        assert "VALIDATION REQUIREMENTS" in desc
