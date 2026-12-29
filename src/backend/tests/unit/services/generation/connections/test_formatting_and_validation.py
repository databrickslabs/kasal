"""ConnectionService: construction, LLM logging, prompt formatting and response validation."""

from unittest.mock import MagicMock, patch

import pytest

from src.schemas.connection import TaskContext
from src.services.generation.connections import ConnectionService

from .support import make_agent, make_request, make_task, valid_response_data


class TestInit:
    def test_init_with_session(self):
        session = MagicMock()
        svc = ConnectionService(session=session)
        assert svc.session is session

    def test_init_without_session(self):
        svc = ConnectionService()
        assert svc.session is None


class TestLogLLMInteraction:

    @pytest.mark.asyncio
    async def test_success_log(self):
        svc = ConnectionService()
        # Should complete without raising
        await svc._log_llm_interaction(
            endpoint="test-endpoint",
            prompt="test prompt",
            response="test response",
            model="gpt-4",
            status="success",
        )

    @pytest.mark.asyncio
    async def test_error_log_with_error_message(self):
        svc = ConnectionService()
        await svc._log_llm_interaction(
            endpoint="test-endpoint",
            prompt="test prompt",
            response="err",
            model="gpt-4",
            status="error",
            error_message="something broke",
        )

    @pytest.mark.asyncio
    async def test_exception_in_logging_does_not_propagate(self):
        svc = ConnectionService()
        with patch("src.services.generation.connections.logger") as mock_logger:
            mock_logger.info.side_effect = RuntimeError("logging failed")
            # Should not raise, error is caught internally
            await svc._log_llm_interaction(
                endpoint="ep", prompt="p", response="r", model="m"
            )
            mock_logger.error.assert_called()


class TestFormatAgentsAndTasks:

    @pytest.mark.asyncio
    async def test_basic_agent_and_task(self):
        svc = ConnectionService()
        request = make_request()
        agents_info, tasks_info = await svc._format_agents_and_tasks(request)

        assert "Agent1" in agents_info
        assert "Researcher" in agents_info
        assert "Research" in agents_info
        assert "Not provided" in agents_info  # backstory is None
        assert "Task1" in tasks_info
        assert "Do stuff" in tasks_info

    @pytest.mark.asyncio
    async def test_agent_with_tools(self):
        svc = ConnectionService()
        agent = make_agent(tools=["scraper", "browser"])
        request = make_request(agents=[agent])
        agents_info, _ = await svc._format_agents_and_tasks(request)

        assert "scraper" in agents_info
        assert "browser" in agents_info

    @pytest.mark.asyncio
    async def test_agent_with_backstory(self):
        svc = ConnectionService()
        agent = make_agent(backstory="Expert in AI")
        request = make_request(agents=[agent])
        agents_info, _ = await svc._format_agents_and_tasks(request)

        assert "Expert in AI" in agents_info
        assert "Not provided" not in agents_info

    @pytest.mark.asyncio
    async def test_task_with_expected_output_and_tools(self):
        svc = ConnectionService()
        task = make_task(expected_output="A report", tools=["tool_a", "tool_b"])
        request = make_request(tasks=[task])
        _, tasks_info = await svc._format_agents_and_tasks(request)

        assert "A report" in tasks_info
        assert "tool_a" in tasks_info
        assert "tool_b" in tasks_info

    @pytest.mark.asyncio
    async def test_task_with_context(self):
        svc = ConnectionService()
        ctx = TaskContext(
            type="analysis",
            priority="high",
            complexity="complex",
            required_skills=["python", "ml"],
        )
        task = make_task(context=ctx)
        request = make_request(tasks=[task])
        _, tasks_info = await svc._format_agents_and_tasks(request)

        assert "analysis" in tasks_info
        assert "high" in tasks_info
        assert "complex" in tasks_info
        assert "python" in tasks_info
        assert "ml" in tasks_info

    @pytest.mark.asyncio
    async def test_task_context_without_required_skills(self):
        svc = ConnectionService()
        ctx = TaskContext(type="general", priority="low", complexity="simple")
        task = make_task(context=ctx)
        request = make_request(tasks=[task])
        _, tasks_info = await svc._format_agents_and_tasks(request)

        assert "general" in tasks_info
        assert "Required Skills" not in tasks_info

    @pytest.mark.asyncio
    async def test_multiple_agents_and_tasks(self):
        svc = ConnectionService()
        agents = [make_agent(name="A1"), make_agent(name="A2")]
        tasks = [make_task(name="T1"), make_task(name="T2")]
        request = make_request(agents=agents, tasks=tasks)
        agents_info, tasks_info = await svc._format_agents_and_tasks(request)

        assert "A1" in agents_info
        assert "A2" in agents_info
        assert "T1" in tasks_info
        assert "T2" in tasks_info


class TestValidateResponse:

    @pytest.mark.asyncio
    async def test_valid_response_passes(self):
        svc = ConnectionService()
        request = make_request()
        data = valid_response_data()
        # Should not raise
        await svc._validate_response(data, request)

    @pytest.mark.asyncio
    async def test_missing_assignments_key(self):
        svc = ConnectionService()
        request = make_request()
        with pytest.raises(ValueError, match="Invalid response structure"):
            await svc._validate_response({"dependencies": []}, request)

    @pytest.mark.asyncio
    async def test_missing_dependencies_key(self):
        svc = ConnectionService()
        request = make_request()
        with pytest.raises(ValueError, match="Invalid response structure"):
            await svc._validate_response({"assignments": []}, request)

    @pytest.mark.asyncio
    async def test_not_a_dict(self):
        svc = ConnectionService()
        request = make_request()
        with pytest.raises(ValueError, match="Invalid response structure"):
            await svc._validate_response("not a dict", request)

    @pytest.mark.asyncio
    async def test_assignment_missing_agent_name(self):
        svc = ConnectionService()
        request = make_request()
        data = {
            "assignments": [{"tasks": [{"task_name": "Task1", "reasoning": "ok"}]}],
            "dependencies": [],
        }
        with pytest.raises(ValueError, match="Invalid assignment structure"):
            await svc._validate_response(data, request)

    @pytest.mark.asyncio
    async def test_assignment_missing_tasks(self):
        svc = ConnectionService()
        request = make_request()
        data = {
            "assignments": [{"agent_name": "Agent1"}],
            "dependencies": [],
        }
        with pytest.raises(ValueError, match="Invalid assignment structure"):
            await svc._validate_response(data, request)

    @pytest.mark.asyncio
    async def test_task_missing_task_name(self):
        svc = ConnectionService()
        request = make_request()
        data = {
            "assignments": [{"agent_name": "Agent1", "tasks": [{"reasoning": "ok"}]}],
            "dependencies": [],
        }
        with pytest.raises(ValueError, match="Invalid task structure"):
            await svc._validate_response(data, request)

    @pytest.mark.asyncio
    async def test_task_missing_reasoning(self):
        svc = ConnectionService()
        request = make_request()
        data = {
            "assignments": [
                {"agent_name": "Agent1", "tasks": [{"task_name": "Task1"}]}
            ],
            "dependencies": [],
        }
        with pytest.raises(ValueError, match="Invalid task structure"):
            await svc._validate_response(data, request)

    @pytest.mark.asyncio
    async def test_unassigned_tasks(self):
        svc = ConnectionService()
        tasks = [make_task(name="T1"), make_task(name="T2")]
        request = make_request(tasks=tasks)
        # Only T1 assigned, T2 missing
        data = {
            "assignments": [
                {
                    "agent_name": "Agent1",
                    "tasks": [{"task_name": "T1", "reasoning": "ok"}],
                }
            ],
            "dependencies": [],
        }
        with pytest.raises(ValueError, match="failed to assign"):
            await svc._validate_response(data, request)

    @pytest.mark.asyncio
    async def test_all_tasks_assigned_multiple_agents(self):
        svc = ConnectionService()
        tasks = [make_task(name="T1"), make_task(name="T2")]
        request = make_request(tasks=tasks)
        data = {
            "assignments": [
                {
                    "agent_name": "Agent1",
                    "tasks": [{"task_name": "T1", "reasoning": "ok"}],
                },
                {
                    "agent_name": "Agent2",
                    "tasks": [{"task_name": "T2", "reasoning": "ok"}],
                },
            ],
            "dependencies": [],
        }
        # Should not raise
        await svc._validate_response(data, request)

    @pytest.mark.asyncio
    async def test_task_in_assignment_not_a_dict(self):
        svc = ConnectionService()
        request = make_request()
        data = {
            "assignments": [{"agent_name": "Agent1", "tasks": ["not a dict"]}],
            "dependencies": [],
        }
        with pytest.raises(ValueError, match="Invalid task structure"):
            await svc._validate_response(data, request)

    @pytest.mark.asyncio
    async def test_assignment_not_a_dict(self):
        svc = ConnectionService()
        request = make_request()
        data = {
            "assignments": ["not a dict"],
            "dependencies": [],
        }
        with pytest.raises(ValueError, match="Invalid assignment structure"):
            await svc._validate_response(data, request)
