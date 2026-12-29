"""TaskGenerationService.generate_task: parsing the LLM's JSON, field defaults and error logging."""

import json
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.schemas.task_generation import TaskGenerationRequest
from src.services.generation.tasks import TaskGenerationService

from .support import GenerateTaskBase, make_group_context, valid_task_json


class TestGenerateTaskParsing(GenerateTaskBase):
    """generate_task: extracting and validating the JSON the LLM returns."""

    @pytest.mark.asyncio
    async def test_json_in_code_block_extracted(self):
        svc = self._build_service()
        request = TaskGenerationRequest(text="task")
        wrapped = "```json\n" + valid_task_json() + "\n```"

        with (
            patch("src.services.generation.tasks.TemplateService") as MockTS,
            patch("src.services.generation.tasks.LLMManager") as MockLLM,
        ):
            MockTS.get_effective_template_content = AsyncMock(return_value="prompt")
            MockLLM.completion = AsyncMock(return_value=wrapped)

            result = await svc.generate_task(request)

        assert result.name == "Research Task"

    @pytest.mark.asyncio
    async def test_json_in_plain_code_block_extracted(self):
        svc = self._build_service()
        request = TaskGenerationRequest(text="task")
        wrapped = "```\n" + valid_task_json() + "\n```"

        with (
            patch("src.services.generation.tasks.TemplateService") as MockTS,
            patch("src.services.generation.tasks.LLMManager") as MockLLM,
        ):
            MockTS.get_effective_template_content = AsyncMock(return_value="prompt")
            MockLLM.completion = AsyncMock(return_value=wrapped)

            result = await svc.generate_task(request)

        assert result.name == "Research Task"

    @pytest.mark.asyncio
    async def test_json_in_truncated_code_block_extracted(self):
        """When LLM returns a code block with no closing ```, the truncated pattern extracts JSON."""
        svc = self._build_service()
        request = TaskGenerationRequest(text="task")
        # No closing ``` — simulates truncated LLM response
        wrapped = "```json\n" + valid_task_json() + "\n"

        with (
            patch("src.services.generation.tasks.TemplateService") as MockTS,
            patch("src.services.generation.tasks.LLMManager") as MockLLM,
        ):
            MockTS.get_effective_template_content = AsyncMock(return_value="prompt")
            MockLLM.completion = AsyncMock(return_value=wrapped)

            result = await svc.generate_task(request)

        assert result.name == "Research Task"

    @pytest.mark.asyncio
    async def test_truncated_code_block_no_match_falls_through(self):
        """When content has ``` but truncated pattern also fails, robust_json_parser handles it."""
        svc = self._build_service()
        request = TaskGenerationRequest(text="task")
        # Content with ``` prefix but JSON is also truncated
        wrapped = '```json\n{"name": "T", "description": "D", "expected_output": "E'

        with (
            patch("src.services.generation.tasks.TemplateService") as MockTS,
            patch("src.services.generation.tasks.LLMManager") as MockLLM,
        ):
            MockTS.get_effective_template_content = AsyncMock(return_value="prompt")
            MockLLM.completion = AsyncMock(return_value=wrapped)

            result = await svc.generate_task(request)

        # robust_json_parser should recover the truncated JSON
        assert result.name == "T"

    @pytest.mark.asyncio
    async def test_trailing_comma_cleaned(self):
        svc = self._build_service()
        request = TaskGenerationRequest(text="task")
        # JSON with trailing comma
        bad_json = '{"name": "T", "description": "D", "expected_output": "E",}'

        with (
            patch("src.services.generation.tasks.TemplateService") as MockTS,
            patch("src.services.generation.tasks.LLMManager") as MockLLM,
        ):
            MockTS.get_effective_template_content = AsyncMock(return_value="prompt")
            MockLLM.completion = AsyncMock(return_value=bad_json)

            result = await svc.generate_task(request)

        assert result.name == "T"

    @pytest.mark.asyncio
    async def test_empty_content_raises(self):
        svc = self._build_service()
        request = TaskGenerationRequest(text="task")

        with (
            patch("src.services.generation.tasks.TemplateService") as MockTS,
            patch("src.services.generation.tasks.LLMManager") as MockLLM,
        ):
            MockTS.get_effective_template_content = AsyncMock(return_value="prompt")
            MockLLM.completion = AsyncMock(return_value="")

            with pytest.raises(ValueError, match="Error generating completion"):
                await svc.generate_task(request)

    @pytest.mark.asyncio
    async def test_none_content_raises(self):
        svc = self._build_service()
        request = TaskGenerationRequest(text="task")

        with (
            patch("src.services.generation.tasks.TemplateService") as MockTS,
            patch("src.services.generation.tasks.LLMManager") as MockLLM,
        ):
            MockTS.get_effective_template_content = AsyncMock(return_value="prompt")
            MockLLM.completion = AsyncMock(return_value=None)

            with pytest.raises(ValueError, match="Error generating completion"):
                await svc.generate_task(request)

    @pytest.mark.asyncio
    async def test_llm_error_logs_and_raises(self):
        svc = self._build_service()
        request = TaskGenerationRequest(text="task")

        with (
            patch("src.services.generation.tasks.TemplateService") as MockTS,
            patch("src.services.generation.tasks.LLMManager") as MockLLM,
        ):
            MockTS.get_effective_template_content = AsyncMock(return_value="prompt")
            MockLLM.completion = AsyncMock(side_effect=RuntimeError("LLM unavailable"))

            with pytest.raises(ValueError, match="Error generating completion"):
                await svc.generate_task(request)

        # Verify error was logged
        assert svc.log_service.create_log.await_count == 1
        call_kwargs = svc.log_service.create_log.call_args.kwargs
        assert call_kwargs["status"] == "error"

    @pytest.mark.asyncio
    async def test_json_parse_error_logs_and_raises(self):
        svc = self._build_service()
        request = TaskGenerationRequest(text="task")

        with (
            patch("src.services.generation.tasks.TemplateService") as MockTS,
            patch("src.services.generation.tasks.LLMManager") as MockLLM,
            patch("src.services.generation.tasks.robust_json_parser") as mock_parser,
        ):
            MockTS.get_effective_template_content = AsyncMock(return_value="prompt")
            MockLLM.completion = AsyncMock(return_value="not valid json")
            mock_parser.side_effect = ValueError("cannot parse")

            with pytest.raises(ValueError, match="Could not parse response as JSON"):
                await svc.generate_task(request)

        # Two log calls: success for LLM response + error for parse failure
        assert svc.log_service.create_log.await_count == 2

    @pytest.mark.asyncio
    async def test_missing_name_raises(self):
        svc = self._build_service()
        request = TaskGenerationRequest(text="task")
        incomplete = json.dumps({"description": "D", "expected_output": "E"})

        with (
            patch("src.services.generation.tasks.TemplateService") as MockTS,
            patch("src.services.generation.tasks.LLMManager") as MockLLM,
        ):
            MockTS.get_effective_template_content = AsyncMock(return_value="prompt")
            MockLLM.completion = AsyncMock(return_value=incomplete)

            with pytest.raises(ValueError, match="Missing required field: name"):
                await svc.generate_task(request)

    @pytest.mark.asyncio
    async def test_missing_description_raises(self):
        svc = self._build_service()
        request = TaskGenerationRequest(text="task")
        incomplete = json.dumps({"name": "N", "expected_output": "E"})

        with (
            patch("src.services.generation.tasks.TemplateService") as MockTS,
            patch("src.services.generation.tasks.LLMManager") as MockLLM,
        ):
            MockTS.get_effective_template_content = AsyncMock(return_value="prompt")
            MockLLM.completion = AsyncMock(return_value=incomplete)

            with pytest.raises(ValueError, match="Missing required field: description"):
                await svc.generate_task(request)

    @pytest.mark.asyncio
    async def test_missing_expected_output_raises(self):
        svc = self._build_service()
        request = TaskGenerationRequest(text="task")
        incomplete = json.dumps({"name": "N", "description": "D"})

        with (
            patch("src.services.generation.tasks.TemplateService") as MockTS,
            patch("src.services.generation.tasks.LLMManager") as MockLLM,
        ):
            MockTS.get_effective_template_content = AsyncMock(return_value="prompt")
            MockLLM.completion = AsyncMock(return_value=incomplete)

            with pytest.raises(
                ValueError, match="Missing required field: expected_output"
            ):
                await svc.generate_task(request)


class TestGenerateTaskFields(GenerateTaskBase):
    """generate_task: defaults and fixes applied to tools and advanced_config."""

    @pytest.mark.asyncio
    async def test_tools_default_to_empty_list(self):
        svc = self._build_service()
        request = TaskGenerationRequest(text="task")

        with (
            patch("src.services.generation.tasks.TemplateService") as MockTS,
            patch("src.services.generation.tasks.LLMManager") as MockLLM,
        ):
            MockTS.get_effective_template_content = AsyncMock(return_value="prompt")
            MockLLM.completion = AsyncMock(return_value=valid_task_json())

            result = await svc.generate_task(request)

        assert result.tools == []

    @pytest.mark.asyncio
    async def test_tools_preserved_when_present(self):
        svc = self._build_service()
        request = TaskGenerationRequest(text="task")
        task_json = valid_task_json(tools=[{"name": "web_search"}])

        with (
            patch("src.services.generation.tasks.TemplateService") as MockTS,
            patch("src.services.generation.tasks.LLMManager") as MockLLM,
        ):
            MockTS.get_effective_template_content = AsyncMock(return_value="prompt")
            MockLLM.completion = AsyncMock(return_value=task_json)

            result = await svc.generate_task(request)

        assert result.tools == [{"name": "web_search"}]

    @pytest.mark.asyncio
    async def test_advanced_config_defaults_created(self):
        svc = self._build_service()
        request = TaskGenerationRequest(text="task")

        with (
            patch("src.services.generation.tasks.TemplateService") as MockTS,
            patch("src.services.generation.tasks.LLMManager") as MockLLM,
        ):
            MockTS.get_effective_template_content = AsyncMock(return_value="prompt")
            MockLLM.completion = AsyncMock(return_value=valid_task_json())

            result = await svc.generate_task(request)

        ac = result.advanced_config
        assert ac.async_execution is False
        assert ac.context == []
        assert ac.output_json is None
        assert ac.output_pydantic is None
        assert ac.output_file is None
        assert ac.human_input is False
        assert ac.markdown is False
        assert ac.retry_on_fail is True
        assert ac.max_retries == 3
        assert ac.timeout is None
        assert ac.priority == 1
        assert ac.dependencies == []

    @pytest.mark.asyncio
    async def test_output_json_bool_fixed_to_none(self):
        svc = self._build_service()
        request = TaskGenerationRequest(text="task")
        task_data = {
            "name": "T",
            "description": "D",
            "expected_output": "E",
            "advanced_config": {"output_json": True},
        }

        with (
            patch("src.services.generation.tasks.TemplateService") as MockTS,
            patch("src.services.generation.tasks.LLMManager") as MockLLM,
        ):
            MockTS.get_effective_template_content = AsyncMock(return_value="prompt")
            MockLLM.completion = AsyncMock(return_value=json.dumps(task_data))

            result = await svc.generate_task(request)

        assert result.advanced_config.output_json is None

    @pytest.mark.asyncio
    async def test_output_json_valid_string_parsed_to_dict(self):
        svc = self._build_service()
        request = TaskGenerationRequest(text="task")
        task_data = {
            "name": "T",
            "description": "D",
            "expected_output": "E",
            "advanced_config": {"output_json": '{"key": "value"}'},
        }

        with (
            patch("src.services.generation.tasks.TemplateService") as MockTS,
            patch("src.services.generation.tasks.LLMManager") as MockLLM,
        ):
            MockTS.get_effective_template_content = AsyncMock(return_value="prompt")
            MockLLM.completion = AsyncMock(return_value=json.dumps(task_data))

            result = await svc.generate_task(request)

        assert result.advanced_config.output_json == {"key": "value"}

    @pytest.mark.asyncio
    async def test_output_json_invalid_string_fixed_to_none(self):
        svc = self._build_service()
        request = TaskGenerationRequest(text="task")
        task_data = {
            "name": "T",
            "description": "D",
            "expected_output": "E",
            "advanced_config": {"output_json": "not-json-at-all"},
        }

        with (
            patch("src.services.generation.tasks.TemplateService") as MockTS,
            patch("src.services.generation.tasks.LLMManager") as MockLLM,
        ):
            MockTS.get_effective_template_content = AsyncMock(return_value="prompt")
            MockLLM.completion = AsyncMock(return_value=json.dumps(task_data))

            result = await svc.generate_task(request)

        assert result.advanced_config.output_json is None

    @pytest.mark.asyncio
    async def test_output_pydantic_bool_fixed_to_none(self):
        svc = self._build_service()
        request = TaskGenerationRequest(text="task")
        task_data = {
            "name": "T",
            "description": "D",
            "expected_output": "E",
            "advanced_config": {"output_pydantic": True},
        }

        with (
            patch("src.services.generation.tasks.TemplateService") as MockTS,
            patch("src.services.generation.tasks.LLMManager") as MockLLM,
        ):
            MockTS.get_effective_template_content = AsyncMock(return_value="prompt")
            MockLLM.completion = AsyncMock(return_value=json.dumps(task_data))

            result = await svc.generate_task(request)

        assert result.advanced_config.output_pydantic is None

    @pytest.mark.asyncio
    async def test_context_non_list_fixed(self):
        svc = self._build_service()
        request = TaskGenerationRequest(text="task")
        task_data = {
            "name": "T",
            "description": "D",
            "expected_output": "E",
            "advanced_config": {"context": "not-a-list"},
        }

        with (
            patch("src.services.generation.tasks.TemplateService") as MockTS,
            patch("src.services.generation.tasks.LLMManager") as MockLLM,
        ):
            MockTS.get_effective_template_content = AsyncMock(return_value="prompt")
            MockLLM.completion = AsyncMock(return_value=json.dumps(task_data))

            result = await svc.generate_task(request)

        assert result.advanced_config.context == []

    @pytest.mark.asyncio
    async def test_dependencies_non_list_fixed(self):
        svc = self._build_service()
        request = TaskGenerationRequest(text="task")
        task_data = {
            "name": "T",
            "description": "D",
            "expected_output": "E",
            "advanced_config": {"dependencies": "not-a-list"},
        }

        with (
            patch("src.services.generation.tasks.TemplateService") as MockTS,
            patch("src.services.generation.tasks.LLMManager") as MockLLM,
        ):
            MockTS.get_effective_template_content = AsyncMock(return_value="prompt")
            MockLLM.completion = AsyncMock(return_value=json.dumps(task_data))

            result = await svc.generate_task(request)

        assert result.advanced_config.dependencies == []

    @pytest.mark.asyncio
    async def test_llm_field_set_in_existing_advanced_config(self):
        svc = self._build_service()
        request = TaskGenerationRequest(text="task")
        task_data = {
            "name": "T",
            "description": "D",
            "expected_output": "E",
            "advanced_config": {"async_execution": True},
        }

        with (
            patch("src.services.generation.tasks.TemplateService") as MockTS,
            patch("src.services.generation.tasks.LLMManager") as MockLLM,
        ):
            MockTS.get_effective_template_content = AsyncMock(return_value="prompt")
            MockLLM.completion = AsyncMock(return_value=json.dumps(task_data))

            result = await svc.generate_task(request)

        # The LLM field is set on the raw dict, not on AdvancedConfig schema
        # but async_execution should be preserved
        assert result.advanced_config.async_execution is True

    @pytest.mark.asyncio
    async def test_llm_guardrail_passed_through(self):
        svc = self._build_service()
        request = TaskGenerationRequest(text="task")
        task_data = {
            "name": "T",
            "description": "D",
            "expected_output": "E",
            "llm_guardrail": {
                "description": "Check for correctness",
                "llm_model": "some-model",
            },
        }

        with (
            patch("src.services.generation.tasks.TemplateService") as MockTS,
            patch("src.services.generation.tasks.LLMManager") as MockLLM,
        ):
            MockTS.get_effective_template_content = AsyncMock(return_value="prompt")
            MockLLM.completion = AsyncMock(return_value=json.dumps(task_data))

            result = await svc.generate_task(request)

        assert result.llm_guardrail is not None
        assert result.llm_guardrail.description == "Check for correctness"

    @pytest.mark.asyncio
    async def test_llm_guardrail_none_by_default(self):
        svc = self._build_service()
        request = TaskGenerationRequest(text="task")

        with (
            patch("src.services.generation.tasks.TemplateService") as MockTS,
            patch("src.services.generation.tasks.LLMManager") as MockLLM,
        ):
            MockTS.get_effective_template_content = AsyncMock(return_value="prompt")
            MockLLM.completion = AsyncMock(return_value=valid_task_json())

            result = await svc.generate_task(request)

        assert result.llm_guardrail is None

    @pytest.mark.asyncio
    async def test_advanced_config_missing_fields_get_defaults(self):
        svc = self._build_service()
        request = TaskGenerationRequest(text="task")
        # Provide advanced_config with only one field
        task_data = {
            "name": "T",
            "description": "D",
            "expected_output": "E",
            "advanced_config": {"priority": 5},
        }

        with (
            patch("src.services.generation.tasks.TemplateService") as MockTS,
            patch("src.services.generation.tasks.LLMManager") as MockLLM,
        ):
            MockTS.get_effective_template_content = AsyncMock(return_value="prompt")
            MockLLM.completion = AsyncMock(return_value=json.dumps(task_data))

            result = await svc.generate_task(request)

        ac = result.advanced_config
        assert ac.priority == 5  # preserved
        assert ac.async_execution is False  # default
        assert ac.retry_on_fail is True  # default
        assert ac.max_retries == 3  # default

    @pytest.mark.asyncio
    async def test_output_json_dict_preserved(self):
        svc = self._build_service()
        request = TaskGenerationRequest(text="task")
        task_data = {
            "name": "T",
            "description": "D",
            "expected_output": "E",
            "advanced_config": {"output_json": {"schema": "v1"}},
        }

        with (
            patch("src.services.generation.tasks.TemplateService") as MockTS,
            patch("src.services.generation.tasks.LLMManager") as MockLLM,
        ):
            MockTS.get_effective_template_content = AsyncMock(return_value="prompt")
            MockLLM.completion = AsyncMock(return_value=json.dumps(task_data))

            result = await svc.generate_task(request)

        assert result.advanced_config.output_json == {"schema": "v1"}


class TestGenerateTaskErrorLogging:
    @pytest.mark.asyncio
    async def test_llm_error_includes_group_context_in_log(self):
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
            MockLLM.completion = AsyncMock(side_effect=RuntimeError("fail"))

            with pytest.raises(ValueError):
                await svc.generate_task(request, group_context=gc)

        call_kwargs = svc.log_service.create_log.call_args.kwargs
        assert call_kwargs["group_context"] is gc
        assert call_kwargs["status"] == "error"

    @pytest.mark.asyncio
    async def test_json_parse_error_includes_group_context_in_log(self):
        session = MagicMock()
        svc = TaskGenerationService(session)
        svc.log_service = MagicMock()
        svc.log_service.create_log = AsyncMock()
        gc = make_group_context()
        request = TaskGenerationRequest(text="task")

        with (
            patch("src.services.generation.tasks.TemplateService") as MockTS,
            patch("src.services.generation.tasks.LLMManager") as MockLLM,
            patch("src.services.generation.tasks.robust_json_parser") as mock_parser,
        ):
            MockTS.get_effective_template_content = AsyncMock(return_value="prompt")
            MockLLM.completion = AsyncMock(return_value="bad json")
            mock_parser.side_effect = ValueError("parse fail")

            with pytest.raises(ValueError):
                await svc.generate_task(request, group_context=gc)

        # Second call should be the error log for parse failure
        error_call = svc.log_service.create_log.call_args_list[1]
        assert error_call.kwargs["group_context"] is gc
        assert error_call.kwargs["status"] == "error"
