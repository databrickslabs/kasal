"""ConnectionService.generate_connections: template lookup, model, auth, LLM and parsing paths."""

import json
import os
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.schemas.connection import ConnectionResponse
from src.services.generation.connections import ConnectionService
from src.utils.model_config import DEFAULT_ENGINE_MODEL

from .support import (
    AUTH_PATCH,
    JSON_PARSER_PATCH,
    LLM_MANAGER_PATCH,
    TEMPLATE_REPO_PATCH,
    TEMPLATE_SVC_PATCH,
    make_request,
    make_task,
    valid_response_data,
)


class TestGenerateConnections:

    @pytest.mark.asyncio
    @patch(LLM_MANAGER_PATCH)
    @patch(JSON_PARSER_PATCH)
    @patch(TEMPLATE_SVC_PATCH)
    @patch(AUTH_PATCH, new_callable=AsyncMock, return_value=None)
    async def test_happy_path_no_session(
        self, mock_auth, MockTemplateService, mock_parser, MockLLMManager
    ):
        """Test generate_connections with no session (static fallback)."""
        svc = ConnectionService(session=None)
        request = make_request()

        # Template static method -- no session means TemplateService.get_template_content is called as static
        MockTemplateService.get_effective_template_content = AsyncMock(
            return_value="system prompt"
        )

        # LLM
        response_data = valid_response_data()
        MockLLMManager.completion = AsyncMock(return_value=json.dumps(response_data))

        # Parser
        mock_parser.return_value = response_data

        result = await svc.generate_connections(request)

        assert isinstance(result, ConnectionResponse)
        assert len(result.assignments) == 1

    @pytest.mark.asyncio
    @patch(LLM_MANAGER_PATCH)
    @patch(JSON_PARSER_PATCH)
    @patch(AUTH_PATCH, new_callable=AsyncMock, return_value=None)
    async def test_happy_path_with_session(
        self, mock_auth, mock_parser, MockLLMManager
    ):
        """Test generate_connections with a session (instance template lookup)."""
        svc = ConnectionService(session=MagicMock())
        request = make_request()

        response_data = valid_response_data()

        # Patch the template repository and service at their real import locations
        with (
            patch(TEMPLATE_REPO_PATCH),
            patch(TEMPLATE_SVC_PATCH) as MockTplSvc,
        ):

            mock_tpl_instance = MagicMock()
            mock_tpl_instance.get_template_content = AsyncMock(
                return_value="system prompt"
            )
            MockTplSvc.return_value = mock_tpl_instance

            MockLLMManager.completion = AsyncMock(
                return_value=json.dumps(response_data)
            )
            mock_parser.return_value = response_data

            result = await svc.generate_connections(request)

        assert isinstance(result, ConnectionResponse)

    @pytest.mark.asyncio
    @patch(LLM_MANAGER_PATCH)
    @patch(JSON_PARSER_PATCH)
    @patch(TEMPLATE_SVC_PATCH)
    @patch(AUTH_PATCH, new_callable=AsyncMock, return_value=None)
    async def test_template_not_found_raises(
        self, mock_auth, MockTemplateService, mock_parser, MockLLMManager
    ):
        """Raises ValueError when template is not found."""
        svc = ConnectionService(session=None)
        request = make_request()

        MockTemplateService.get_effective_template_content = AsyncMock(
            return_value=None
        )

        with pytest.raises(ValueError, match="template.*not found"):
            await svc.generate_connections(request)

    @pytest.mark.asyncio
    @patch(LLM_MANAGER_PATCH)
    @patch(JSON_PARSER_PATCH)
    @patch(TEMPLATE_SVC_PATCH)
    @patch(AUTH_PATCH, new_callable=AsyncMock, return_value=None)
    async def test_empty_template_raises(
        self, mock_auth, MockTemplateService, mock_parser, MockLLMManager
    ):
        """Raises ValueError when template content is empty string."""
        svc = ConnectionService(session=None)
        request = make_request()

        MockTemplateService.get_effective_template_content = AsyncMock(return_value="")

        with pytest.raises(ValueError, match="template.*not found"):
            await svc.generate_connections(request)

    @pytest.mark.asyncio
    @patch(LLM_MANAGER_PATCH)
    @patch(JSON_PARSER_PATCH)
    @patch(TEMPLATE_SVC_PATCH)
    @patch(AUTH_PATCH, new_callable=AsyncMock, return_value=None)
    async def test_additional_instructions_appended(
        self, mock_auth, MockTemplateService, mock_parser, MockLLMManager
    ):
        """When request has instructions, they are included in user message."""
        svc = ConnectionService(session=None)
        request = make_request(instructions="Focus on performance")

        MockTemplateService.get_effective_template_content = AsyncMock(
            return_value="system prompt"
        )

        response_data = valid_response_data()

        captured_kwargs = {}

        async def capture_completion(**kwargs):
            captured_kwargs.update(kwargs)
            return json.dumps(response_data)

        MockLLMManager.completion = capture_completion
        mock_parser.return_value = response_data

        await svc.generate_connections(request)

        # Verify user message includes additional instructions
        messages = captured_kwargs.get("messages", [])
        user_msg = messages[-1]["content"]
        assert "Focus on performance" in user_msg
        assert "ADDITIONAL INSTRUCTIONS" in user_msg

    @pytest.mark.asyncio
    @patch(LLM_MANAGER_PATCH)
    @patch(TEMPLATE_SVC_PATCH)
    @patch(AUTH_PATCH, new_callable=AsyncMock, return_value=None)
    async def test_llm_completion_error_raises_valueerror(
        self, mock_auth, MockTemplateService, MockLLMManager
    ):
        """When LLM completion raises, it becomes a ValueError."""
        svc = ConnectionService(session=None)
        request = make_request()

        MockTemplateService.get_effective_template_content = AsyncMock(
            return_value="system prompt"
        )
        MockLLMManager.completion = AsyncMock(side_effect=RuntimeError("API down"))

        with pytest.raises(ValueError, match="Failed to generate connections"):
            await svc.generate_connections(request)

    @pytest.mark.asyncio
    @patch(LLM_MANAGER_PATCH)
    @patch(JSON_PARSER_PATCH)
    @patch(TEMPLATE_SVC_PATCH)
    @patch(AUTH_PATCH, new_callable=AsyncMock, return_value=None)
    async def test_json_parsing_error_raises_valueerror(
        self, mock_auth, MockTemplateService, mock_parser, MockLLMManager
    ):
        """When JSON parsing fails, a ValueError is raised."""
        svc = ConnectionService(session=None)
        request = make_request()

        MockTemplateService.get_effective_template_content = AsyncMock(
            return_value="system prompt"
        )
        MockLLMManager.completion = AsyncMock(return_value="not json at all")
        mock_parser.side_effect = ValueError("Cannot parse")

        with pytest.raises(ValueError, match="Error processing connection response"):
            await svc.generate_connections(request)

    @pytest.mark.asyncio
    @patch(LLM_MANAGER_PATCH)
    @patch(JSON_PARSER_PATCH)
    @patch(TEMPLATE_SVC_PATCH)
    @patch(AUTH_PATCH, new_callable=AsyncMock, return_value=None)
    async def test_validation_failure_raises_valueerror(
        self, mock_auth, MockTemplateService, mock_parser, MockLLMManager
    ):
        """When _validate_response raises ValueError, it is re-raised."""
        svc = ConnectionService(session=None)
        tasks = [make_task(name="T1"), make_task(name="T2")]
        request = make_request(tasks=tasks)

        MockTemplateService.get_effective_template_content = AsyncMock(
            return_value="system prompt"
        )

        # Only assign T1, leave T2 unassigned
        bad_data = {
            "assignments": [
                {
                    "agent_name": "Agent1",
                    "tasks": [{"task_name": "T1", "reasoning": "ok"}],
                }
            ],
            "dependencies": [],
        }
        MockLLMManager.completion = AsyncMock(return_value=json.dumps(bad_data))
        mock_parser.return_value = bad_data

        with pytest.raises(ValueError, match="Error processing connection response"):
            await svc.generate_connections(request)

    @pytest.mark.asyncio
    @patch(LLM_MANAGER_PATCH)
    @patch(JSON_PARSER_PATCH)
    @patch(TEMPLATE_SVC_PATCH)
    @patch(AUTH_PATCH, new_callable=AsyncMock, return_value=None)
    async def test_markdown_json_extraction(
        self, mock_auth, MockTemplateService, mock_parser, MockLLMManager
    ):
        """Content wrapped in ```json ``` is stripped before parsing."""
        svc = ConnectionService(session=None)
        request = make_request()

        MockTemplateService.get_effective_template_content = AsyncMock(
            return_value="system prompt"
        )

        response_data = valid_response_data()
        markdown_content = f"```json\n{json.dumps(response_data)}\n```"
        MockLLMManager.completion = AsyncMock(return_value=markdown_content)
        mock_parser.return_value = response_data

        result = await svc.generate_connections(request)

        assert isinstance(result, ConnectionResponse)
        # Verify the parser was called with the stripped content, not the raw markdown
        call_arg = mock_parser.call_args[0][0]
        assert "```" not in call_arg

    @pytest.mark.asyncio
    @patch(LLM_MANAGER_PATCH)
    @patch(JSON_PARSER_PATCH)
    @patch(TEMPLATE_SVC_PATCH)
    @patch(AUTH_PATCH, new_callable=AsyncMock, return_value=None)
    async def test_generic_code_block_extraction(
        self, mock_auth, MockTemplateService, mock_parser, MockLLMManager
    ):
        """Content wrapped in generic ``` ``` blocks is also stripped."""
        svc = ConnectionService(session=None)
        request = make_request()

        MockTemplateService.get_effective_template_content = AsyncMock(
            return_value="system prompt"
        )

        response_data = valid_response_data()
        # generic code block (no 'json' keyword)
        code_content = f"```\n{json.dumps(response_data)}\n```"
        MockLLMManager.completion = AsyncMock(return_value=code_content)
        mock_parser.return_value = response_data

        result = await svc.generate_connections(request)

        assert isinstance(result, ConnectionResponse)

    @pytest.mark.asyncio
    @patch(LLM_MANAGER_PATCH)
    @patch(JSON_PARSER_PATCH)
    @patch(TEMPLATE_SVC_PATCH)
    @patch(AUTH_PATCH, new_callable=AsyncMock, return_value=None)
    async def test_model_default_no_env_no_request(
        self, mock_auth, MockTemplateService, mock_parser, MockLLMManager
    ):
        """When request.model is empty and no env var, defaults to the engine model."""
        svc = ConnectionService(session=None)
        # Use empty string model to trigger default logic
        request = make_request(model="")

        MockTemplateService.get_effective_template_content = AsyncMock(
            return_value="system prompt"
        )

        response_data = valid_response_data()
        captured_model = []

        async def capture_completion(**kwargs):
            captured_model.append(kwargs.get("model", ""))
            return json.dumps(response_data)

        MockLLMManager.completion = capture_completion
        mock_parser.return_value = response_data

        # Clear the CONNECTION_MODEL env var if present
        env_patch = {k: v for k, v in os.environ.items() if k != "CONNECTION_MODEL"}
        with patch.dict(os.environ, env_patch, clear=True):
            result = await svc.generate_connections(request)

        assert isinstance(result, ConnectionResponse)
        assert any(DEFAULT_ENGINE_MODEL in m for m in captured_model)

    @pytest.mark.asyncio
    @patch(LLM_MANAGER_PATCH)
    @patch(JSON_PARSER_PATCH)
    @patch(TEMPLATE_SVC_PATCH)
    @patch(AUTH_PATCH, new_callable=AsyncMock, return_value=None)
    async def test_empty_model_uses_the_engine_default(
        self, mock_auth, MockTemplateService, mock_parser, MockLLMManager
    ):
        """When request.model is empty, the engine default is used — the old
        CONNECTION_MODEL env override is ignored."""
        svc = ConnectionService(session=None)
        # Empty string model triggers fallback to env var
        request = make_request(model="")

        MockTemplateService.get_effective_template_content = AsyncMock(
            return_value="system prompt"
        )

        response_data = valid_response_data()
        captured_model = []

        async def capture_completion(**kwargs):
            captured_model.append(kwargs.get("model", ""))
            return json.dumps(response_data)

        MockLLMManager.completion = capture_completion
        mock_parser.return_value = response_data

        with patch.dict(os.environ, {"CONNECTION_MODEL": "custom-model"}):
            await svc.generate_connections(request)

        from src.services.generation.connections import DEFAULT_ENGINE_MODEL

        assert captured_model == [DEFAULT_ENGINE_MODEL]

    @pytest.mark.asyncio
    @patch(LLM_MANAGER_PATCH)
    @patch(JSON_PARSER_PATCH)
    @patch(TEMPLATE_SVC_PATCH)
    async def test_auth_method_does_not_change_the_default_model(
        self, MockTemplateService, mock_parser, MockLLMManager
    ):
        """The default no longer branches on auth method.

        It used to: gpt-4o-mini normally, databricks-llama-4-maverick under
        service principal auth — so a Databricks-only deployment silently needed
        an OPENAI_API_KEY for connection generation. One default now covers both.
        """
        svc = ConnectionService(session=None)
        # Empty string model triggers default logic
        request = make_request(model="")

        MockTemplateService.get_effective_template_content = AsyncMock(
            return_value="system prompt"
        )

        response_data = valid_response_data()
        captured_model = []

        async def capture_completion(**kwargs):
            captured_model.append(kwargs.get("model", ""))
            return json.dumps(response_data)

        MockLLMManager.completion = capture_completion
        mock_parser.return_value = response_data

        auth_ctx = SimpleNamespace(auth_method="service_principal")
        with patch(AUTH_PATCH, new_callable=AsyncMock, return_value=auth_ctx):
            # Remove CONNECTION_MODEL if present
            os.environ.pop("CONNECTION_MODEL", None)
            await svc.generate_connections(request)

        assert any(DEFAULT_ENGINE_MODEL in m for m in captured_model)

    @pytest.mark.asyncio
    @patch(LLM_MANAGER_PATCH)
    @patch(JSON_PARSER_PATCH)
    @patch(TEMPLATE_SVC_PATCH)
    async def test_auth_context_exception_falls_back(
        self, MockTemplateService, mock_parser, MockLLMManager
    ):
        """When get_auth_context raises, the default model is still the engine model."""
        svc = ConnectionService(session=None)
        # Empty string model triggers default logic
        request = make_request(model="")

        MockTemplateService.get_effective_template_content = AsyncMock(
            return_value="system prompt"
        )

        response_data = valid_response_data()
        captured_model = []

        async def capture_completion(**kwargs):
            captured_model.append(kwargs.get("model", ""))
            return json.dumps(response_data)

        MockLLMManager.completion = capture_completion
        mock_parser.return_value = response_data

        with patch(
            AUTH_PATCH, new_callable=AsyncMock, side_effect=ImportError("no module")
        ):
            os.environ.pop("CONNECTION_MODEL", None)
            await svc.generate_connections(request)

        assert any(DEFAULT_ENGINE_MODEL in m for m in captured_model)

    @pytest.mark.asyncio
    @patch(LLM_MANAGER_PATCH)
    @patch(JSON_PARSER_PATCH)
    @patch(TEMPLATE_SVC_PATCH)
    @patch(AUTH_PATCH, new_callable=AsyncMock, return_value=None)
    async def test_request_model_overrides_default(
        self, mock_auth, MockTemplateService, mock_parser, MockLLMManager
    ):
        """When request.model is specified, it overrides all defaults."""
        svc = ConnectionService(session=None)
        request = make_request(model="claude-3-opus")

        MockTemplateService.get_effective_template_content = AsyncMock(
            return_value="system prompt"
        )

        response_data = valid_response_data()
        captured_model = []

        async def capture_completion(**kwargs):
            captured_model.append(kwargs.get("model", ""))
            return json.dumps(response_data)

        MockLLMManager.completion = capture_completion
        mock_parser.return_value = response_data

        await svc.generate_connections(request)

        assert "claude-3-opus" in captured_model

    @pytest.mark.asyncio
    @patch(LLM_MANAGER_PATCH)
    @patch(JSON_PARSER_PATCH)
    @patch(TEMPLATE_SVC_PATCH)
    @patch(AUTH_PATCH, new_callable=AsyncMock, return_value=None)
    async def test_response_without_explanation(
        self, mock_auth, MockTemplateService, mock_parser, MockLLMManager
    ):
        """Response data without 'explanation' key still works (defaults to empty)."""
        svc = ConnectionService(session=None)
        request = make_request()

        MockTemplateService.get_effective_template_content = AsyncMock(
            return_value="system prompt"
        )

        response_data = {
            "assignments": [
                {
                    "agent_name": "Agent1",
                    "tasks": [{"task_name": "Task1", "reasoning": "ok"}],
                }
            ],
            "dependencies": [],
        }
        MockLLMManager.completion = AsyncMock(return_value=json.dumps(response_data))
        mock_parser.return_value = response_data

        result = await svc.generate_connections(request)

        assert isinstance(result, ConnectionResponse)
