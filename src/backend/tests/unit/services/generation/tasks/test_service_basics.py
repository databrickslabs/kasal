"""TaskGenerationService: construction, guardrail suggestion, LLM logging and generate_and_save_task."""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.schemas.task_generation import TaskGenerationRequest
from src.services.generation.tasks import TaskGenerationService

from .support import make_group_context, valid_task_json


class TestInit:
    def test_session_stored(self):
        session = MagicMock()
        svc = TaskGenerationService(session)
        assert svc.session is session

    def test_log_service_created(self):
        session = MagicMock()
        with (
            patch("src.services.generation.tasks.LLMLogRepository") as MockRepo,
            patch("src.services.generation.tasks.LLMLogService") as MockLogSvc,
        ):
            svc = TaskGenerationService(session)
            MockRepo.assert_called_once_with(session)
            MockLogSvc.assert_called_once_with(MockRepo.return_value)
            assert svc.log_service is MockLogSvc.return_value


class TestSuggestGuardrail:
    @pytest.mark.asyncio
    async def test_returns_trimmed_criteria_using_passed_model(self):
        svc = TaskGenerationService(MagicMock())
        svc._log_llm_interaction = AsyncMock()
        with patch("src.services.generation.tasks.LLMManager") as MockLLM:
            MockLLM.completion = AsyncMock(
                return_value='  "Must include at least 4 KPI tiles."  '
            )
            result = await svc.suggest_guardrail(
                "Build a dashboard",
                "A dashboard with KPIs",
                model="databricks-claude-sonnet-4-5",
            )
        # Surrounding whitespace/quotes stripped.
        assert result == "Must include at least 4 KPI tiles."
        # Uses the model passed (the chat-input selection), not a hardcoded one.
        assert (
            MockLLM.completion.call_args.kwargs["model"]
            == "databricks-claude-sonnet-4-5"
        )
        svc._log_llm_interaction.assert_awaited()

    @pytest.mark.asyncio
    async def test_falls_back_to_a_default_model_when_none_passed(self):
        svc = TaskGenerationService(MagicMock())
        svc._log_llm_interaction = AsyncMock()
        with patch("src.services.generation.tasks.LLMManager") as MockLLM:
            MockLLM.completion = AsyncMock(return_value="Must be valid.")
            await svc.suggest_guardrail("desc", None, model=None)
        # A non-empty fallback model is always used (never empty/None).
        assert MockLLM.completion.call_args.kwargs["model"]

    @pytest.mark.asyncio
    async def test_empty_llm_response_raises(self):
        svc = TaskGenerationService(MagicMock())
        svc._log_llm_interaction = AsyncMock()
        with patch("src.services.generation.tasks.LLMManager") as MockLLM:
            MockLLM.completion = AsyncMock(return_value="   ")
            with pytest.raises(ValueError):
                await svc.suggest_guardrail("desc", "out", model="m")
        # The error path is logged (status='error').
        assert svc._log_llm_interaction.await_args.kwargs.get("status") == "error"


class TestLogLLMInteraction:
    @pytest.mark.asyncio
    async def test_success_logging(self):
        session = MagicMock()
        svc = TaskGenerationService(session)
        svc.log_service = MagicMock()
        svc.log_service.create_log = AsyncMock()

        gc = make_group_context()
        await svc._log_llm_interaction(
            endpoint="generate-task",
            prompt="test prompt",
            response="test response",
            model="test-model",
            status="success",
            group_context=gc,
        )

        svc.log_service.create_log.assert_awaited_once_with(
            endpoint="generate-task",
            prompt="test prompt",
            response="test response",
            model="test-model",
            status="success",
            error_message=None,
            group_context=gc,
        )

    @pytest.mark.asyncio
    async def test_error_status_logging(self):
        session = MagicMock()
        svc = TaskGenerationService(session)
        svc.log_service = MagicMock()
        svc.log_service.create_log = AsyncMock()

        await svc._log_llm_interaction(
            endpoint="ep",
            prompt="p",
            response="r",
            model="m",
            status="error",
            error_message="boom",
        )

        svc.log_service.create_log.assert_awaited_once()
        call_kwargs = svc.log_service.create_log.call_args.kwargs
        assert call_kwargs["status"] == "error"
        assert call_kwargs["error_message"] == "boom"

    @pytest.mark.asyncio
    async def test_create_log_exception_does_not_propagate(self):
        session = MagicMock()
        svc = TaskGenerationService(session)
        svc.log_service = MagicMock()
        svc.log_service.create_log = AsyncMock(side_effect=RuntimeError("db down"))

        # Should not raise
        await svc._log_llm_interaction(
            endpoint="ep", prompt="p", response="r", model="m"
        )


class TestGenerateAndSaveTask:
    @pytest.mark.asyncio
    async def test_delegates_to_generate_task(self):
        session = MagicMock()
        svc = TaskGenerationService(session)
        svc.log_service = MagicMock()
        svc.log_service.create_log = AsyncMock()

        gc = make_group_context()
        request = TaskGenerationRequest(text="task")

        with (
            patch("src.services.generation.tasks.TemplateService") as MockTS,
            patch("src.services.generation.tasks.LLMManager") as MockLLM,
        ):
            MockTS.get_effective_template_content = AsyncMock(return_value="prompt")
            MockLLM.completion = AsyncMock(return_value=valid_task_json())

            result = await svc.generate_and_save_task(request, gc)

        assert isinstance(result, dict)
        assert result["name"] == "Research Task"
        assert result["description"] == "Research the topic thoroughly"

    @pytest.mark.asyncio
    async def test_passes_fast_planning_flag(self):
        session = MagicMock()
        svc = TaskGenerationService(session)
        svc.log_service = MagicMock()
        svc.log_service.create_log = AsyncMock()
        gc = make_group_context()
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

            # fast_planning=True
            await svc.generate_and_save_task(request, gc, fast_planning=True)

        assert captured_kwargs["temperature"] == 0.2

    @pytest.mark.asyncio
    async def test_returns_model_dump_dict(self):
        session = MagicMock()
        svc = TaskGenerationService(session)
        svc.log_service = MagicMock()
        svc.log_service.create_log = AsyncMock()
        gc = make_group_context()
        request = TaskGenerationRequest(text="task")

        with (
            patch("src.services.generation.tasks.TemplateService") as MockTS,
            patch("src.services.generation.tasks.LLMManager") as MockLLM,
        ):
            MockTS.get_effective_template_content = AsyncMock(return_value="prompt")
            MockLLM.completion = AsyncMock(return_value=valid_task_json())

            result = await svc.generate_and_save_task(request, gc)

        # Verify it is a dict with all expected keys
        assert "name" in result
        assert "description" in result
        assert "expected_output" in result
        assert "tools" in result
        assert "advanced_config" in result
