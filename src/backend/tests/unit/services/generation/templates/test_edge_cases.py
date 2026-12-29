"""TemplateGenerationService.generate_templates: edge cases."""

from unittest.mock import AsyncMock, patch

import pytest

from .support import (
    GOOD_LLM_JSON,
    SYSTEM_MESSAGE,
    VALID_GROUP_ID,
    VALID_MODEL_CONFIG,
    build_request,
)


class TestGenerateTemplatesEdgeCases:
    """Additional edge-case scenarios."""

    @pytest.mark.asyncio
    async def test_completion_called_with_model_name(self, service):
        """Verify completion receives the name from model_config dict."""
        request = build_request()
        service.log_service.create_log = AsyncMock()

        with (
            patch("src.services.generation.templates.ModelConfigService") as MockMCS,
            patch("src.services.generation.templates.TemplateService") as MockTS,
            patch("src.services.generation.templates.LLMManager") as MockLLM,
            patch(
                "src.services.generation.templates.robust_json_parser"
            ) as mock_parser,
        ):
            custom_config = {**VALID_MODEL_CONFIG, "name": "special-model-v2"}
            mock_mcs_inst = AsyncMock()
            mock_mcs_inst.get_model_config = AsyncMock(return_value=custom_config)
            MockMCS.return_value = mock_mcs_inst

            mock_ts_inst = AsyncMock()
            mock_ts_inst.get_template_content = AsyncMock(return_value=SYSTEM_MESSAGE)
            MockTS.return_value = mock_ts_inst

            MockLLM.completion = AsyncMock(return_value=GOOD_LLM_JSON)

            mock_parser.return_value = {
                "system_template": "a",
                "prompt_template": "b",
                "response_template": "c",
            }

            await service.generate_templates(request)

        MockLLM.completion.assert_awaited_once()
        call_kwargs = MockLLM.completion.call_args.kwargs
        assert call_kwargs["model"] == "special-model-v2"

    @pytest.mark.asyncio
    async def test_completion_receives_correct_params(self, service):
        """Verify completion is called with messages, model, temperature, max_tokens."""
        request = build_request()
        service.log_service.create_log = AsyncMock()

        with (
            patch("src.services.generation.templates.ModelConfigService") as MockMCS,
            patch("src.services.generation.templates.TemplateService") as MockTS,
            patch("src.services.generation.templates.LLMManager") as MockLLM,
            patch(
                "src.services.generation.templates.robust_json_parser"
            ) as mock_parser,
        ):
            mock_mcs_inst = AsyncMock()
            mock_mcs_inst.get_model_config = AsyncMock(return_value=VALID_MODEL_CONFIG)
            MockMCS.return_value = mock_mcs_inst

            mock_ts_inst = AsyncMock()
            mock_ts_inst.get_template_content = AsyncMock(return_value=SYSTEM_MESSAGE)
            MockTS.return_value = mock_ts_inst

            MockLLM.completion = AsyncMock(return_value=GOOD_LLM_JSON)

            mock_parser.return_value = {
                "system_template": "a",
                "prompt_template": "b",
                "response_template": "c",
            }

            await service.generate_templates(request)

        call_kwargs = MockLLM.completion.call_args.kwargs
        assert call_kwargs["model"] == "test-model"
        assert call_kwargs["temperature"] == 0.7
        assert call_kwargs["max_tokens"] == 4000
        assert len(call_kwargs["messages"]) == 2
        assert call_kwargs["messages"][0]["role"] == "system"
        assert call_kwargs["messages"][1]["role"] == "user"

    @pytest.mark.asyncio
    async def test_user_prompt_contains_request_fields(self, service):
        """The user prompt sent to the LLM should include role, goal, backstory."""
        request = build_request(
            role="Architect",
            goal="Design systems",
            backstory="20 years in software",
        )
        service.log_service.create_log = AsyncMock()

        with (
            patch("src.services.generation.templates.ModelConfigService") as MockMCS,
            patch("src.services.generation.templates.TemplateService") as MockTS,
            patch("src.services.generation.templates.LLMManager") as MockLLM,
            patch(
                "src.services.generation.templates.robust_json_parser"
            ) as mock_parser,
        ):
            mock_mcs_inst = AsyncMock()
            mock_mcs_inst.get_model_config = AsyncMock(return_value=VALID_MODEL_CONFIG)
            MockMCS.return_value = mock_mcs_inst

            mock_ts_inst = AsyncMock()
            mock_ts_inst.get_template_content = AsyncMock(return_value=SYSTEM_MESSAGE)
            MockTS.return_value = mock_ts_inst

            MockLLM.completion = AsyncMock(return_value=GOOD_LLM_JSON)

            mock_parser.return_value = {
                "system_template": "a",
                "prompt_template": "b",
                "response_template": "c",
            }

            await service.generate_templates(request)

        user_message = MockLLM.completion.call_args.kwargs["messages"][1]["content"]
        assert "Architect" in user_message
        assert "Design systems" in user_message
        assert "20 years in software" in user_message

    @pytest.mark.asyncio
    async def test_model_config_service_gets_group_id(self, service):
        """Verify ModelConfigService is instantiated with the correct group_id."""
        request = build_request()
        service.log_service.create_log = AsyncMock()

        with (
            patch("src.services.generation.templates.ModelConfigService") as MockMCS,
            patch("src.services.generation.templates.TemplateService") as MockTS,
            patch("src.services.generation.templates.LLMManager") as MockLLM,
            patch(
                "src.services.generation.templates.robust_json_parser"
            ) as mock_parser,
        ):
            mock_mcs_inst = AsyncMock()
            mock_mcs_inst.get_model_config = AsyncMock(return_value=VALID_MODEL_CONFIG)
            MockMCS.return_value = mock_mcs_inst

            mock_ts_inst = AsyncMock()
            mock_ts_inst.get_template_content = AsyncMock(return_value=SYSTEM_MESSAGE)
            MockTS.return_value = mock_ts_inst

            MockLLM.completion = AsyncMock(return_value=GOOD_LLM_JSON)

            mock_parser.return_value = {
                "system_template": "a",
                "prompt_template": "b",
                "response_template": "c",
            }

            await service.generate_templates(request)

        MockMCS.assert_called_once_with(service.session, group_id=VALID_GROUP_ID)

    @pytest.mark.asyncio
    async def test_template_service_gets_correct_template_name(self, service):
        """Verify TemplateService.get_template_content is called with 'generate_templates'."""
        request = build_request()
        service.log_service.create_log = AsyncMock()

        with (
            patch("src.services.generation.templates.ModelConfigService") as MockMCS,
            patch("src.services.generation.templates.TemplateService") as MockTS,
            patch("src.services.generation.templates.LLMManager") as MockLLM,
            patch(
                "src.services.generation.templates.robust_json_parser"
            ) as mock_parser,
        ):
            mock_mcs_inst = AsyncMock()
            mock_mcs_inst.get_model_config = AsyncMock(return_value=VALID_MODEL_CONFIG)
            MockMCS.return_value = mock_mcs_inst

            mock_ts_inst = AsyncMock()
            mock_ts_inst.get_template_content = AsyncMock(return_value=SYSTEM_MESSAGE)
            MockTS.return_value = mock_ts_inst

            MockLLM.completion = AsyncMock(return_value=GOOD_LLM_JSON)

            mock_parser.return_value = {
                "system_template": "a",
                "prompt_template": "b",
                "response_template": "c",
            }

            await service.generate_templates(request)

        mock_ts_inst.get_template_content.assert_awaited_once()
        call = mock_ts_inst.get_template_content.await_args
        assert call.args == ("generate_templates",)
        # The service's own workspace, so its template override applies.
        assert call.kwargs["group_context"].primary_group_id == service.group_id

    @pytest.mark.asyncio
    async def test_generic_exception_reraises(self, service):
        """
        The outer except block re-raises non-JSONDecodeError / non-ValueError exceptions.
        """
        request = build_request()

        with (
            patch("src.services.generation.templates.ModelConfigService") as MockMCS,
            patch("src.services.generation.templates.TemplateService") as MockTS,
            patch("src.services.generation.templates.LLMManager") as MockLLM,
            patch(
                "src.services.generation.templates.robust_json_parser"
            ) as mock_parser,
        ):
            mock_mcs_inst = AsyncMock()
            mock_mcs_inst.get_model_config = AsyncMock(return_value=VALID_MODEL_CONFIG)
            MockMCS.return_value = mock_mcs_inst

            mock_ts_inst = AsyncMock()
            mock_ts_inst.get_template_content = AsyncMock(return_value=SYSTEM_MESSAGE)
            MockTS.return_value = mock_ts_inst

            MockLLM.completion = AsyncMock(return_value="content")

            # Parser succeeds but returns valid data; we trigger an error after
            # by making TemplateGenerationResponse constructor fail via a TypeError
            mock_parser.return_value = {
                "system_template": "a",
                "prompt_template": "b",
                "response_template": "c",
            }

            # Patch TemplateGenerationResponse to raise TypeError
            with patch(
                "src.services.generation.templates.TemplateGenerationResponse",
                side_effect=TypeError("unexpected kwarg"),
            ):
                with pytest.raises(TypeError, match="unexpected kwarg"):
                    await service.generate_templates(request)

    @pytest.mark.asyncio
    async def test_fallback_normalization_prefers_lowercase(self, service):
        """
        When both lowercase and Title Case keys exist, lowercase wins
        because of the `or` chain evaluation order.
        """
        request = build_request()
        service.log_service.create_log = AsyncMock()

        with (
            patch("src.services.generation.templates.ModelConfigService") as MockMCS,
            patch("src.services.generation.templates.TemplateService") as MockTS,
            patch("src.services.generation.templates.LLMManager") as MockLLM,
            patch(
                "src.services.generation.templates.robust_json_parser"
            ) as mock_parser,
        ):
            mock_mcs_inst = AsyncMock()
            mock_mcs_inst.get_model_config = AsyncMock(return_value=VALID_MODEL_CONFIG)
            MockMCS.return_value = mock_mcs_inst

            mock_ts_inst = AsyncMock()
            mock_ts_inst.get_template_content = AsyncMock(return_value=SYSTEM_MESSAGE)
            MockTS.return_value = mock_ts_inst

            MockLLM.completion = AsyncMock(return_value="irrelevant")

            mock_parser.return_value = {
                "system_template": "lowercase_wins",
                "System Template": "should_not_win",
                "prompt_template": "lowercase_prompt",
                "Prompt Template": "should_not_win_prompt",
                "response_template": "lowercase_response",
                "Response Template": "should_not_win_response",
            }

            result = await service.generate_templates(request)

        assert result.system_template == "lowercase_wins"
        assert result.prompt_template == "lowercase_prompt"
        assert result.response_template == "lowercase_response"

    @pytest.mark.asyncio
    async def test_completion_error_propagates(self, service):
        """When completion fails, the exception propagates through the outer handler."""
        request = build_request()

        with (
            patch("src.services.generation.templates.ModelConfigService") as MockMCS,
            patch("src.services.generation.templates.TemplateService") as MockTS,
            patch("src.services.generation.templates.LLMManager") as MockLLM,
        ):
            mock_mcs_inst = AsyncMock()
            mock_mcs_inst.get_model_config = AsyncMock(return_value=VALID_MODEL_CONFIG)
            MockMCS.return_value = mock_mcs_inst

            mock_ts_inst = AsyncMock()
            mock_ts_inst.get_template_content = AsyncMock(return_value=SYSTEM_MESSAGE)
            MockTS.return_value = mock_ts_inst

            MockLLM.completion = AsyncMock(
                side_effect=ValueError("provider not supported")
            )

            with pytest.raises(ValueError, match="provider not supported"):
                await service.generate_templates(request)

    @pytest.mark.asyncio
    async def test_successful_log_after_completion(self, service):
        """
        Verify the prompt logged includes both the system message and user prompt.
        """
        request = build_request(role="Logger")
        service.log_service.create_log = AsyncMock()

        with (
            patch("src.services.generation.templates.ModelConfigService") as MockMCS,
            patch("src.services.generation.templates.TemplateService") as MockTS,
            patch("src.services.generation.templates.LLMManager") as MockLLM,
            patch(
                "src.services.generation.templates.robust_json_parser"
            ) as mock_parser,
        ):
            mock_mcs_inst = AsyncMock()
            mock_mcs_inst.get_model_config = AsyncMock(return_value=VALID_MODEL_CONFIG)
            MockMCS.return_value = mock_mcs_inst

            mock_ts_inst = AsyncMock()
            mock_ts_inst.get_template_content = AsyncMock(
                return_value="System prompt text"
            )
            MockTS.return_value = mock_ts_inst

            MockLLM.completion = AsyncMock(return_value="llm output")

            mock_parser.return_value = {
                "system_template": "a",
                "prompt_template": "b",
                "response_template": "c",
            }

            await service.generate_templates(request)

        call_kwargs = service.log_service.create_log.call_args.kwargs
        assert "System: System prompt text" in call_kwargs["prompt"]
        assert "User:" in call_kwargs["prompt"]
        assert "Logger" in call_kwargs["prompt"]
        assert call_kwargs["response"] == "llm output"
