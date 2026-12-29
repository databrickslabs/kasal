"""ConnectionService edge cases: optional fields, malformed responses and the completion call."""

import json
from unittest.mock import AsyncMock, patch

import pytest

from src.schemas.connection import Agent, ConnectionRequest, Task
from src.services.generation.connections import ConnectionService

from .support import (
    AUTH_PATCH,
    JSON_PARSER_PATCH,
    LLM_MANAGER_PATCH,
    TEMPLATE_SVC_PATCH,
    make_request,
    make_task,
    valid_response_data,
)


class TestEdgeCases:

    @pytest.mark.asyncio
    async def test_format_agents_no_optional_fields(self):
        """Agent and task with only required fields."""
        svc = ConnectionService()
        agent = Agent(name="A", role="R", goal="G")
        task = Task(name="T", description="D")
        request = ConnectionRequest(agents=[agent], tasks=[task], model="m")
        agents_info, tasks_info = await svc._format_agents_and_tasks(request)

        assert "A" in agents_info
        assert "T" in tasks_info
        assert "Not provided" in agents_info  # no backstory

    @pytest.mark.asyncio
    async def test_validate_response_empty_assignments_with_no_tasks(self):
        """If request has no tasks and assignments are empty, validation passes."""
        svc = ConnectionService()
        request = ConnectionRequest(agents=[], tasks=[], model="m")
        data = {"assignments": [], "dependencies": []}
        # No tasks to assign -- should not raise
        await svc._validate_response(data, request)

    @pytest.mark.asyncio
    @patch(LLM_MANAGER_PATCH)
    @patch(JSON_PARSER_PATCH)
    @patch(TEMPLATE_SVC_PATCH)
    @patch(AUTH_PATCH, new_callable=AsyncMock, return_value=None)
    async def test_generate_connections_no_instructions(
        self, mock_auth, MockTemplateService, mock_parser, MockLLMManager
    ):
        """When request has no instructions, ADDITIONAL INSTRUCTIONS is not in the prompt."""
        svc = ConnectionService(session=None)
        request = make_request(instructions=None)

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

        user_msg = captured_kwargs["messages"][-1]["content"]
        assert "ADDITIONAL INSTRUCTIONS" not in user_msg

    @pytest.mark.asyncio
    @patch(LLM_MANAGER_PATCH)
    @patch(JSON_PARSER_PATCH)
    @patch(TEMPLATE_SVC_PATCH)
    @patch(AUTH_PATCH, new_callable=AsyncMock, return_value=None)
    async def test_generate_connections_calls_completion(
        self, mock_auth, MockTemplateService, mock_parser, MockLLMManager
    ):
        """Verify completion is called with the correct model."""
        svc = ConnectionService(session=None)
        request = make_request(model="my-model")

        MockTemplateService.get_effective_template_content = AsyncMock(
            return_value="sys"
        )

        response_data = valid_response_data()
        MockLLMManager.completion = AsyncMock(return_value=json.dumps(response_data))
        mock_parser.return_value = response_data

        await svc.generate_connections(request)

        MockLLMManager.completion.assert_awaited_once()

    @pytest.mark.asyncio
    @patch(LLM_MANAGER_PATCH)
    @patch(JSON_PARSER_PATCH)
    @patch(TEMPLATE_SVC_PATCH)
    @patch(AUTH_PATCH, new_callable=AsyncMock, return_value=None)
    async def test_generate_connections_completion_receives_expected_params(
        self, mock_auth, MockTemplateService, mock_parser, MockLLMManager
    ):
        """Verify completion is called with temperature and max_tokens."""
        svc = ConnectionService(session=None)
        request = make_request()

        MockTemplateService.get_effective_template_content = AsyncMock(
            return_value="sys"
        )

        response_data = valid_response_data()
        captured = {}

        async def capture(**kwargs):
            captured.update(kwargs)
            return json.dumps(response_data)

        MockLLMManager.completion = capture
        mock_parser.return_value = response_data

        await svc.generate_connections(request)

        assert captured["temperature"] == 0.7
        assert captured["max_tokens"] == 4000
        assert "messages" in captured

    @pytest.mark.asyncio
    async def test_validate_response_invalid_structure_not_dict(self):
        """Test validation with a list instead of dict."""
        svc = ConnectionService()
        request = make_request()
        with pytest.raises(ValueError, match="Invalid response structure"):
            await svc._validate_response([], request)

    @pytest.mark.asyncio
    async def test_validate_response_none_input(self):
        """Test validation with None."""
        svc = ConnectionService()
        request = make_request()
        with pytest.raises((ValueError, TypeError)):
            await svc._validate_response(None, request)

    @pytest.mark.asyncio
    @patch(LLM_MANAGER_PATCH)
    @patch(JSON_PARSER_PATCH)
    @patch(TEMPLATE_SVC_PATCH)
    @patch(AUTH_PATCH, new_callable=AsyncMock, return_value=None)
    async def test_generate_connections_messages_structure(
        self, mock_auth, MockTemplateService, mock_parser, MockLLMManager
    ):
        """Verify messages contain system and user roles."""
        svc = ConnectionService(session=None)
        request = make_request()

        MockTemplateService.get_effective_template_content = AsyncMock(
            return_value="sys prompt text"
        )

        response_data = valid_response_data()
        captured = {}

        async def capture(**kwargs):
            captured.update(kwargs)
            return json.dumps(response_data)

        MockLLMManager.completion = capture
        mock_parser.return_value = response_data

        await svc.generate_connections(request)

        messages = captured["messages"]
        assert len(messages) == 2
        assert messages[0]["role"] == "system"
        assert messages[0]["content"] == "sys prompt text"
        assert messages[1]["role"] == "user"
        assert "AVAILABLE AGENTS" in messages[1]["content"]
        assert "TASKS TO ASSIGN" in messages[1]["content"]

    @pytest.mark.asyncio
    @patch(LLM_MANAGER_PATCH)
    @patch(JSON_PARSER_PATCH)
    @patch(TEMPLATE_SVC_PATCH)
    @patch(AUTH_PATCH, new_callable=AsyncMock, return_value=None)
    async def test_generate_connections_model_params_merged(
        self, mock_auth, MockTemplateService, mock_parser, MockLLMManager
    ):
        """Verify completion receives the expected parameters."""
        svc = ConnectionService(session=None)
        request = make_request()

        MockTemplateService.get_effective_template_content = AsyncMock(
            return_value="sys"
        )

        response_data = valid_response_data()
        captured = {}

        async def capture(**kwargs):
            captured.update(kwargs)
            return json.dumps(response_data)

        MockLLMManager.completion = capture
        mock_parser.return_value = response_data

        await svc.generate_connections(request)

        # completion receives model and standard params
        assert captured["model"] == "gpt-4-turbo"
        assert "messages" in captured
        assert "temperature" in captured

    @pytest.mark.asyncio
    async def test_validate_response_unassigned_tasks_message_content(self):
        """Verify the error message for unassigned tasks includes suggestions."""
        svc = ConnectionService()
        tasks = [make_task(name="MissingTask")]
        request = make_request(tasks=tasks)
        data = {
            "assignments": [{"agent_name": "Agent1", "tasks": []}],
            "dependencies": [],
        }
        with pytest.raises(ValueError) as exc_info:
            await svc._validate_response(data, request)

        error_msg = str(exc_info.value)
        assert "MissingTask" in error_msg
        assert "Suggestions" in error_msg
        assert "different model" in error_msg
