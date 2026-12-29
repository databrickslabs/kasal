"""TemplateGenerationService.generate_templates: model config, prompt, LLM and JSON failures."""

import json
from unittest.mock import AsyncMock, patch

import pytest

from .support import SYSTEM_MESSAGE, VALID_MODEL_CONFIG, build_request


class TestGenerateTemplatesModelConfigErrors:
    """Errors related to model config retrieval."""

    @pytest.mark.asyncio
    async def test_model_config_not_found(self, service):
        """When get_model_config returns None, raise ValueError."""
        request = build_request()

        with (
            patch("src.services.generation.templates.ModelConfigService") as MockMCS,
        ):
            mock_mcs_inst = AsyncMock()
            mock_mcs_inst.get_model_config = AsyncMock(return_value=None)
            MockMCS.return_value = mock_mcs_inst

            with pytest.raises(ValueError, match="not found in the database"):
                await service.generate_templates(request)

    @pytest.mark.asyncio
    async def test_model_config_raises_exception(self, service):
        """When get_model_config itself raises, the exception propagates."""
        request = build_request()

        with (
            patch("src.services.generation.templates.ModelConfigService") as MockMCS,
        ):
            mock_mcs_inst = AsyncMock()
            mock_mcs_inst.get_model_config = AsyncMock(
                side_effect=RuntimeError("DB connection lost")
            )
            MockMCS.return_value = mock_mcs_inst

            with pytest.raises(RuntimeError, match="DB connection lost"):
                await service.generate_templates(request)


class TestGenerateTemplatesPromptTemplateErrors:
    """Errors related to prompt template retrieval."""

    @pytest.mark.asyncio
    async def test_prompt_template_not_found_empty_string(self, service):
        """Empty string from get_template_content triggers ValueError."""
        request = build_request()

        with (
            patch("src.services.generation.templates.ModelConfigService") as MockMCS,
            patch("src.services.generation.templates.TemplateService") as MockTS,
        ):
            mock_mcs_inst = AsyncMock()
            mock_mcs_inst.get_model_config = AsyncMock(return_value=VALID_MODEL_CONFIG)
            MockMCS.return_value = mock_mcs_inst

            mock_ts_inst = AsyncMock()
            mock_ts_inst.get_template_content = AsyncMock(return_value="")
            MockTS.return_value = mock_ts_inst

            with pytest.raises(ValueError, match="Required prompt template"):
                await service.generate_templates(request)

    @pytest.mark.asyncio
    async def test_prompt_template_not_found_none(self, service):
        """None from get_template_content triggers ValueError."""
        request = build_request()

        with (
            patch("src.services.generation.templates.ModelConfigService") as MockMCS,
            patch("src.services.generation.templates.TemplateService") as MockTS,
        ):
            mock_mcs_inst = AsyncMock()
            mock_mcs_inst.get_model_config = AsyncMock(return_value=VALID_MODEL_CONFIG)
            MockMCS.return_value = mock_mcs_inst

            mock_ts_inst = AsyncMock()
            mock_ts_inst.get_template_content = AsyncMock(return_value=None)
            MockTS.return_value = mock_ts_inst

            with pytest.raises(ValueError, match="Required prompt template"):
                await service.generate_templates(request)


class TestGenerateTemplatesLLMCompletionErrors:
    """Errors during LLM completion calls."""

    @pytest.mark.asyncio
    async def test_completion_raises_value_error(self, service):
        """When LLMManager.completion fails, logs error and raises ValueError."""
        request = build_request()
        service.log_service.create_log = AsyncMock()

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
                side_effect=RuntimeError("Rate limit exceeded")
            )

            with pytest.raises(ValueError, match="Failed to generate templates"):
                await service.generate_templates(request)

        # Verify that the error was logged
        service.log_service.create_log.assert_awaited()
        call_kwargs = service.log_service.create_log.call_args.kwargs
        assert call_kwargs["status"] == "error"
        assert "Error generating completion" in call_kwargs["error_message"]

    @pytest.mark.asyncio
    async def test_completion_error_log_failure_does_not_mask_original(self, service):
        """If logging the error also fails, the original ValueError still propagates."""
        request = build_request()
        service.log_service.create_log = AsyncMock(
            side_effect=RuntimeError("log DB down")
        )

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

            MockLLM.completion = AsyncMock(side_effect=RuntimeError("LLM timeout"))

            with pytest.raises(ValueError, match="Failed to generate templates"):
                await service.generate_templates(request)


class TestGenerateTemplatesJSONParseErrors:
    """Errors during JSON parsing of LLM output."""

    @pytest.mark.asyncio
    async def test_robust_parser_raises_value_error(self, service):
        """When robust_json_parser raises ValueError, it should propagate."""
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

            MockLLM.completion = AsyncMock(return_value="not valid json at all")

            mock_parser.side_effect = ValueError(
                "Could not parse response as JSON after multiple recovery attempts"
            )

            with pytest.raises(ValueError, match="Could not parse"):
                await service.generate_templates(request)

    @pytest.mark.asyncio
    async def test_json_decode_error_branch(self, service):
        """
        Exercise the json.JSONDecodeError except clause in generate_templates.
        Even though robust_json_parser handles most cases, the code has an explicit
        json.JSONDecodeError handler.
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

            MockLLM.completion = AsyncMock(return_value="{invalid")

            mock_parser.side_effect = json.JSONDecodeError(
                "Expecting value", "{invalid", 0
            )

            with pytest.raises(ValueError, match="Failed to parse AI response as JSON"):
                await service.generate_templates(request)
