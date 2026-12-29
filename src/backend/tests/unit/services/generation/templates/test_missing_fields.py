"""TemplateGenerationService.generate_templates: missing or empty fields in the LLM response."""

from unittest.mock import AsyncMock, patch

import pytest

from .support import SYSTEM_MESSAGE, VALID_MODEL_CONFIG, build_request


class TestGenerateTemplatesMissingFields:
    """Tests for missing or empty required fields after parsing."""

    @pytest.mark.asyncio
    async def test_missing_system_template(self, service):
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

            # system_template is missing
            mock_parser.return_value = {
                "prompt_template": "b",
                "response_template": "c",
            }

            with pytest.raises(ValueError, match="system_template"):
                await service.generate_templates(request)

    @pytest.mark.asyncio
    async def test_missing_prompt_template_field(self, service):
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
                "system_template": "a",
                "response_template": "c",
            }

            with pytest.raises(ValueError, match="prompt_template"):
                await service.generate_templates(request)

    @pytest.mark.asyncio
    async def test_missing_response_template_field(self, service):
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
                "system_template": "a",
                "prompt_template": "b",
            }

            with pytest.raises(ValueError, match="response_template"):
                await service.generate_templates(request)

    @pytest.mark.asyncio
    async def test_empty_string_field_treated_as_missing(self, service):
        """An empty-string value for a required field triggers ValueError."""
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
                "system_template": "",
                "prompt_template": "b",
                "response_template": "c",
            }

            with pytest.raises(ValueError, match="system_template"):
                await service.generate_templates(request)

    @pytest.mark.asyncio
    async def test_all_fields_none_first_fails(self, service):
        """When all template fields resolve to None, the first one triggers the error."""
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

            # Empty dict from parser -- all fields will be None after normalization
            mock_parser.return_value = {}

            with pytest.raises(ValueError, match="system_template"):
                await service.generate_templates(request)
