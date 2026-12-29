"""TemplateGenerationService: construction, LLM logging and the generate_templates happy path."""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.schemas.template_generation import TemplateGenerationResponse
from src.services.generation.templates import TemplateGenerationService

from .support import (
    GOOD_LLM_JSON,
    SYSTEM_MESSAGE,
    VALID_GROUP_ID,
    VALID_MODEL_CONFIG,
    build_request,
)


class TestInit:
    """Tests for TemplateGenerationService constructor."""

    def test_init_stores_session_and_group_id(self):
        session = MagicMock()
        with patch("src.services.generation.templates.LLMLogService"):
            svc = TemplateGenerationService(session, group_id=VALID_GROUP_ID)
        assert svc.session is session
        assert svc.group_id == VALID_GROUP_ID

    def test_init_creates_log_service(self):
        session = MagicMock()
        with patch("src.services.generation.templates.LLMLogService") as MockLog:
            svc = TemplateGenerationService(session, group_id=VALID_GROUP_ID)
        MockLog.assert_called_once_with(session)
        assert svc.log_service is MockLog.return_value

    @pytest.mark.parametrize("bad_group_id", [None, "", 0, False])
    def test_init_raises_on_missing_group_id(self, bad_group_id):
        with pytest.raises(ValueError, match="SECURITY"):
            TemplateGenerationService(MagicMock(), group_id=bad_group_id)


class TestLogLLMInteraction:
    """Tests for the internal logging helper."""

    @pytest.mark.asyncio
    async def test_log_success(self, service):
        service.log_service.create_log = AsyncMock()

        await service._log_llm_interaction(
            endpoint="test-endpoint",
            prompt="hello",
            response="world",
            model="test-model",
            status="success",
            error_message=None,
        )

        service.log_service.create_log.assert_awaited_once_with(
            endpoint="test-endpoint",
            prompt="hello",
            response="world",
            model="test-model",
            status="success",
            error_message=None,
        )

    @pytest.mark.asyncio
    async def test_log_with_error_message(self, service):
        service.log_service.create_log = AsyncMock()

        await service._log_llm_interaction(
            endpoint="ep",
            prompt="p",
            response="r",
            model="m",
            status="error",
            error_message="something went wrong",
        )

        service.log_service.create_log.assert_awaited_once()
        call_kwargs = service.log_service.create_log.call_args.kwargs
        assert call_kwargs["status"] == "error"
        assert call_kwargs["error_message"] == "something went wrong"

    @pytest.mark.asyncio
    async def test_log_swallows_exception(self, service):
        """Logging failures must not propagate to callers."""
        service.log_service.create_log = AsyncMock(side_effect=RuntimeError("DB down"))

        # Should NOT raise
        await service._log_llm_interaction(
            endpoint="ep",
            prompt="p",
            response="r",
            model="m",
        )


class TestGenerateTemplatesHappyPath:
    """Verify the main success flow with various field-name conventions."""

    @pytest.mark.asyncio
    async def test_generate_templates_lowercase_keys(self, service):
        """Standard lowercase field names in LLM response."""
        request = build_request()

        with (
            patch("src.services.generation.templates.ModelConfigService") as MockMCS,
            patch("src.services.generation.templates.TemplateService") as MockTS,
            patch("src.services.generation.templates.LLMManager") as MockLLM,
            patch(
                "src.services.generation.templates.robust_json_parser"
            ) as mock_parser,
        ):
            # ModelConfigService
            mock_mcs_inst = AsyncMock()
            mock_mcs_inst.get_model_config = AsyncMock(return_value=VALID_MODEL_CONFIG)
            MockMCS.return_value = mock_mcs_inst

            # TemplateService
            mock_ts_inst = AsyncMock()
            mock_ts_inst.get_template_content = AsyncMock(return_value=SYSTEM_MESSAGE)
            MockTS.return_value = mock_ts_inst

            # LLMManager
            MockLLM.completion = AsyncMock(return_value=GOOD_LLM_JSON)

            # robust_json_parser
            mock_parser.return_value = {
                "system_template": "sys tpl",
                "prompt_template": "prompt tpl",
                "response_template": "resp tpl",
            }

            result = await service.generate_templates(request)

        assert isinstance(result, TemplateGenerationResponse)
        assert result.system_template == "sys tpl"
        assert result.prompt_template == "prompt tpl"
        assert result.response_template == "resp tpl"

    @pytest.mark.asyncio
    async def test_generate_templates_title_case_keys(self, service):
        """LLM returns Title Case keys like 'System Template'."""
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

            MockLLM.completion = AsyncMock(return_value="irrelevant")

            mock_parser.return_value = {
                "System Template": "sys",
                "Prompt Template": "pmt",
                "Response Template": "rsp",
            }

            result = await service.generate_templates(request)

        assert result.system_template == "sys"
        assert result.prompt_template == "pmt"
        assert result.response_template == "rsp"

    @pytest.mark.asyncio
    async def test_generate_templates_mixed_case_keys(self, service):
        """LLM returns mixed-style keys like System_Template."""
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

            MockLLM.completion = AsyncMock(return_value="irrelevant")

            mock_parser.return_value = {
                "System_Template": "sys_t",
                "Prompt_Template": "pmt_t",
                "Response_Template": "rsp_t",
            }

            result = await service.generate_templates(request)

        assert result.system_template == "sys_t"
        assert result.prompt_template == "pmt_t"
        assert result.response_template == "rsp_t"

    @pytest.mark.asyncio
    async def test_logs_successful_interaction(self, service):
        """Verify that a successful generation logs the interaction."""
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

        # The log_service.create_log should have been called at least once for success
        service.log_service.create_log.assert_awaited()
        call_kwargs = service.log_service.create_log.call_args.kwargs
        assert call_kwargs["endpoint"] == "generate-templates"
        assert call_kwargs["model"] == "test-model"
        assert call_kwargs.get("status", "success") == "success"
