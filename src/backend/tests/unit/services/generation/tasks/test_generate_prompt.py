"""TaskGenerationService.generate_task: model, template, prompt and message construction."""

import json
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.schemas.task_generation import (
    Agent,
    TaskGenerationRequest,
    TaskGenerationResponse,
)
from src.services.generation.tasks import TaskGenerationService

from .support import GenerateTaskBase, make_group_context, valid_task_json


class TestGenerateTaskPrompt(GenerateTaskBase):
    """generate_task: model choice, template, prompt content and temperature."""

    @pytest.mark.asyncio
    async def test_happy_path_minimal(self):
        svc = self._build_service()
        request = TaskGenerationRequest(text="build a research task")

        with (
            patch("src.services.generation.tasks.TemplateService") as MockTS,
            patch("src.services.generation.tasks.LLMManager") as MockLLM,
        ):
            MockTS.get_effective_template_content = AsyncMock(
                return_value="System prompt here"
            )
            MockLLM.completion = AsyncMock(return_value=valid_task_json())

            result = await svc.generate_task(request)

        assert isinstance(result, TaskGenerationResponse)
        assert result.name == "Research Task"
        assert result.description == "Research the topic thoroughly"
        assert result.expected_output == "A detailed report"
        assert result.tools == []
        assert result.advanced_config is not None

    @pytest.mark.asyncio
    async def test_uses_model_from_request(self):
        svc = self._build_service()
        request = TaskGenerationRequest(text="task", model="my-custom-model")

        with (
            patch("src.services.generation.tasks.TemplateService") as MockTS,
            patch("src.services.generation.tasks.LLMManager") as MockLLM,
        ):
            MockTS.get_effective_template_content = AsyncMock(return_value="prompt")
            MockLLM.completion = AsyncMock(return_value=valid_task_json())

            await svc.generate_task(request)

            MockLLM.completion.assert_awaited_once()
            assert MockLLM.completion.call_args.kwargs["model"] == "my-custom-model"

    @pytest.mark.asyncio
    async def test_falls_back_to_the_engine_default_not_env(self):
        svc = self._build_service()
        request = TaskGenerationRequest(text="task")

        with (
            patch("src.services.generation.tasks.TemplateService") as MockTS,
            patch("src.services.generation.tasks.LLMManager") as MockLLM,
            patch.dict("os.environ", {"TASK_MODEL": "env-model"}),
        ):
            MockTS.get_effective_template_content = AsyncMock(return_value="prompt")
            MockLLM.completion = AsyncMock(return_value=valid_task_json())

            await svc.generate_task(request)

            MockLLM.completion.assert_awaited_once()
            # The engine default, not the old TASK_MODEL env override.
            from src.services.generation.tasks import DEFAULT_TASK_MODEL

            assert MockLLM.completion.call_args.kwargs["model"] == DEFAULT_TASK_MODEL

    @pytest.mark.asyncio
    async def test_no_template_raises_value_error(self):
        svc = self._build_service()
        request = TaskGenerationRequest(text="task")

        with patch("src.services.generation.tasks.TemplateService") as MockTS:
            MockTS.get_effective_template_content = AsyncMock(return_value="")

            with pytest.raises(ValueError, match="not found in database"):
                await svc.generate_task(request)

    @pytest.mark.asyncio
    async def test_none_template_raises_value_error(self):
        svc = self._build_service()
        request = TaskGenerationRequest(text="task")

        with patch("src.services.generation.tasks.TemplateService") as MockTS:
            MockTS.get_effective_template_content = AsyncMock(return_value=None)

            with pytest.raises(ValueError, match="not found in database"):
                await svc.generate_task(request)

    @pytest.mark.asyncio
    async def test_agent_context_appended_to_prompt(self):
        svc = self._build_service()
        agent = Agent(
            name="Analyst", role="Data Analyst", goal="Analyze data", backstory="Expert"
        )
        request = TaskGenerationRequest(text="analyze sales", agent=agent)
        captured_messages = []

        async def capture_completion(
            messages, model, temperature=0.7, max_tokens=4000, **kwargs
        ):
            captured_messages.extend(messages)
            return valid_task_json()

        with (
            patch("src.services.generation.tasks.TemplateService") as MockTS,
            patch("src.services.generation.tasks.LLMManager") as MockLLM,
        ):
            MockTS.get_effective_template_content = AsyncMock(
                return_value="Base prompt"
            )
            MockLLM.completion = capture_completion

            await svc.generate_task(request)

        system_msg = captured_messages[0]["content"]
        assert "Analyst" in system_msg
        assert "Data Analyst" in system_msg
        assert "Analyze data" in system_msg
        assert "Expert" in system_msg

    @pytest.mark.asyncio
    async def test_markdown_flag_appends_instructions(self):
        svc = self._build_service()
        request = TaskGenerationRequest(text="task")
        task_data = {
            "name": "T",
            "description": "D",
            "expected_output": "E",
            "advanced_config": {"markdown": True},
        }

        with (
            patch("src.services.generation.tasks.TemplateService") as MockTS,
            patch("src.services.generation.tasks.LLMManager") as MockLLM,
        ):
            MockTS.get_effective_template_content = AsyncMock(return_value="prompt")
            MockLLM.completion = AsyncMock(return_value=json.dumps(task_data))

            result = await svc.generate_task(request)

        assert "Markdown" in result.description
        assert "Markdown" in result.expected_output

    @pytest.mark.asyncio
    async def test_markdown_false_does_not_append(self):
        svc = self._build_service()
        request = TaskGenerationRequest(text="task")
        task_data = {
            "name": "T",
            "description": "Desc only",
            "expected_output": "Out only",
            "advanced_config": {"markdown": False},
        }

        with (
            patch("src.services.generation.tasks.TemplateService") as MockTS,
            patch("src.services.generation.tasks.LLMManager") as MockLLM,
        ):
            MockTS.get_effective_template_content = AsyncMock(return_value="prompt")
            MockLLM.completion = AsyncMock(return_value=json.dumps(task_data))

            result = await svc.generate_task(request)

        assert "Markdown" not in result.description
        assert "Markdown" not in result.expected_output

    @pytest.mark.asyncio
    async def test_fast_planning_uses_low_temperature(self):
        svc = self._build_service()
        request = TaskGenerationRequest(text="task")
        captured_kwargs = {}

        async def capture_completion(
            messages, model, temperature=0.7, max_tokens=4000, **kwargs
        ):
            captured_kwargs.update(
                dict(
                    messages=messages,
                    model=model,
                    temperature=temperature,
                    max_tokens=max_tokens,
                )
            )
            return valid_task_json()

        with (
            patch("src.services.generation.tasks.TemplateService") as MockTS,
            patch("src.services.generation.tasks.LLMManager") as MockLLM,
        ):
            MockTS.get_effective_template_content = AsyncMock(return_value="prompt")
            MockLLM.completion = capture_completion

            await svc.generate_task(request, fast_planning=True)

        assert captured_kwargs["temperature"] == 0.2
        assert captured_kwargs["max_tokens"] == 1200

    @pytest.mark.asyncio
    async def test_normal_planning_uses_higher_temperature(self):
        svc = self._build_service()
        request = TaskGenerationRequest(text="task")
        captured_kwargs = {}

        async def capture_completion(
            messages, model, temperature=0.7, max_tokens=4000, **kwargs
        ):
            captured_kwargs.update(
                dict(
                    messages=messages,
                    model=model,
                    temperature=temperature,
                    max_tokens=max_tokens,
                )
            )
            return valid_task_json()

        with (
            patch("src.services.generation.tasks.TemplateService") as MockTS,
            patch("src.services.generation.tasks.LLMManager") as MockLLM,
        ):
            MockTS.get_effective_template_content = AsyncMock(return_value="prompt")
            MockLLM.completion = capture_completion

            await svc.generate_task(request, fast_planning=False)

        assert captured_kwargs["temperature"] == 0.7
        assert captured_kwargs["max_tokens"] == 4000

    @pytest.mark.asyncio
    async def test_group_context_forwarded_to_log(self):
        svc = self._build_service()
        gc = make_group_context()
        request = TaskGenerationRequest(text="task")

        with (
            patch("src.services.generation.tasks.TemplateService") as MockTS,
            patch("src.services.generation.tasks.LLMManager") as MockLLM,
        ):
            MockTS.get_effective_template_content = AsyncMock(return_value="prompt")
            MockLLM.completion = AsyncMock(return_value=valid_task_json())

            await svc.generate_task(request, group_context=gc)

        call_kwargs = svc.log_service.create_log.call_args.kwargs
        assert call_kwargs["group_context"] is gc


class TestMessageConstruction:
    @pytest.mark.asyncio
    async def test_system_and_user_messages_sent(self):
        session = MagicMock()
        svc = TaskGenerationService(session)
        svc.log_service = MagicMock()
        svc.log_service.create_log = AsyncMock()
        request = TaskGenerationRequest(text="My specific task request")
        captured_messages = []

        async def capture_completion(**kwargs):
            captured_messages.extend(kwargs.get("messages", []))
            return valid_task_json()

        with (
            patch("src.services.generation.tasks.TemplateService") as MockTS,
            patch("src.services.generation.tasks.LLMManager") as MockLLM,
        ):
            MockTS.get_effective_template_content = AsyncMock(
                return_value="System template"
            )
            MockLLM.completion = capture_completion

            await svc.generate_task(request)

        assert len(captured_messages) == 2
        assert captured_messages[0]["role"] == "system"
        assert captured_messages[0]["content"] == "System template"
        assert captured_messages[1]["role"] == "user"
        assert captured_messages[1]["content"] == "My specific task request"

    @pytest.mark.asyncio
    async def test_model_params_forwarded_to_completion(self):
        session = MagicMock()
        svc = TaskGenerationService(session)
        svc.log_service = MagicMock()
        svc.log_service.create_log = AsyncMock()
        request = TaskGenerationRequest(text="task")
        captured_kwargs = {}

        async def capture_completion(
            messages, model, temperature=0.7, max_tokens=4000, **kwargs
        ):
            captured_kwargs.update(
                dict(
                    messages=messages,
                    model=model,
                    temperature=temperature,
                    max_tokens=max_tokens,
                )
            )
            return valid_task_json()

        with (
            patch("src.services.generation.tasks.TemplateService") as MockTS,
            patch("src.services.generation.tasks.LLMManager") as MockLLM,
        ):
            MockTS.get_effective_template_content = AsyncMock(return_value="prompt")
            MockLLM.completion = capture_completion

            await svc.generate_task(request)

        # completion() receives model, messages, temperature, max_tokens directly
        assert "model" in captured_kwargs
        assert "messages" in captured_kwargs
        assert "temperature" in captured_kwargs
