"""The ChatMode 'chat' answer mode: no crew generation, the light agent on the raw prompt."""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest

import src.services.generation.crew.chat_fast_path as _chat_mod
from src.services.generation.crews import CrewGenerationService


class TestChatFastPath:
    """ChatMode 'chat' answer mode bypasses crew generation (no plan/agent/task
    LLM calls) and runs the light agent directly on the raw prompt."""

    @staticmethod
    def _req(**kw):
        from src.schemas.crew import CrewStreamingRequest

        return CrewStreamingRequest(prompt="p", **kw)

    @pytest.mark.asyncio
    async def test_fast_path_executes_without_generation_and_emits_complete(self):
        """_run_chat_fast_path synthesizes a default agent+task, auto-executes the
        light agent, and emits a single generation_complete with execution_id."""
        svc = CrewGenerationService(MagicMock())
        req = self._req(
            original_prompt="what's the weather",
            model="m1",
            auto_execute=True,
            session_id="s1",
            tools=["webtool"],
        )

        exec_instance = MagicMock()
        exec_instance.create_execution = AsyncMock(
            return_value={"execution_id": "exec-1", "run_name": "Run A"}
        )
        broadcast = AsyncMock()
        with (
            patch(
                "src.services.execution.service.ExecutionService",
                MagicMock(return_value=exec_instance),
            ),
            patch.object(_chat_mod.sse_manager, "broadcast_to_job", broadcast),
        ):
            await svc._run_chat_fast_path(req, None, "gen-1", None)

        # Light agent execution launched from a config built WITHOUT generation.
        exec_instance.create_execution.assert_awaited_once()
        crew_config = exec_instance.create_execution.await_args.kwargs["config"]
        assert crew_config.execution_type == "agent"  # light path
        assert crew_config.reasoning is False
        # CrewConfig no longer models the removed planner at all.
        assert not hasattr(crew_config, "planning")
        assert crew_config.session_id == "s1"
        # Exactly one default assistant agent + one task, carrying the attached tool.
        assert len(crew_config.agents_yaml) == 1
        agent = next(iter(crew_config.agents_yaml.values()))
        assert agent["role"] == "Assistant" and "webtool" in agent["tools"]

        # Single terminal event carrying the execution_id the chat UI needs.
        broadcast.assert_awaited_once()
        _gen_id, event = broadcast.await_args.args
        assert event.event == "generation_complete"
        assert event.data["execution_id"] == "exec-1"
        assert event.data["run_name"] == "Run A"
        assert len(event.data["agents"]) == 1 and len(event.data["tasks"]) == 1

    @pytest.mark.asyncio
    async def test_fast_path_execution_error_is_surfaced_not_raised(self):
        """A failure launching the run is reported on generation_complete, never
        raised (so the chat shows an error instead of hanging)."""
        svc = CrewGenerationService(MagicMock())
        req = self._req(original_prompt="hi", auto_execute=True)
        exec_instance = MagicMock()
        exec_instance.create_execution = AsyncMock(side_effect=RuntimeError("boom"))
        broadcast = AsyncMock()
        with (
            patch(
                "src.services.execution.service.ExecutionService",
                MagicMock(return_value=exec_instance),
            ),
            patch.object(_chat_mod.sse_manager, "broadcast_to_job", broadcast),
        ):
            await svc._run_chat_fast_path(req, None, "gen-1", None)
        event = broadcast.await_args.args[1]
        assert event.data.get("execution_error") == "boom"
        assert "execution_id" not in event.data

    @pytest.mark.asyncio
    async def test_chat_mode_takes_fast_path_skipping_generation(self):
        """create_crew_progressive routes a chat+auto_execute request to the fast
        path and NEVER runs the planning LLM call."""
        svc = CrewGenerationService(MagicMock())
        req = self._req(chat_mode_type="chat", auto_execute=True)
        with (
            patch.object(svc, "_run_chat_fast_path", new=AsyncMock()) as fast,
            patch.object(svc, "_generate_crew_plan", new=AsyncMock()) as plan,
        ):
            await svc.create_crew_progressive(req, None, "gen-1", mlflow_enabled=False)
        fast.assert_awaited_once()
        plan.assert_not_called()

    @pytest.mark.asyncio
    async def test_research_mode_does_not_take_fast_path(self):
        """research/deep still generate a crew (fast path is chat-only)."""
        svc = CrewGenerationService(MagicMock())
        req = self._req(chat_mode_type="research", auto_execute=True)
        with (
            patch.object(svc, "_run_chat_fast_path", new=AsyncMock()) as fast,
            patch.object(
                svc,
                "_generate_crew_plan",
                new=AsyncMock(return_value={"agents": [], "tasks": []}),
            ) as plan,
        ):
            await svc.create_crew_progressive(req, None, "gen-1", mlflow_enabled=False)
        fast.assert_not_called()
        plan.assert_awaited_once()
