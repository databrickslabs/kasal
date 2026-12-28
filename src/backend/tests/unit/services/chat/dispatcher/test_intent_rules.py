"""Intent rules: explicit creation, multi-agent requests, surface intent and repeated turns."""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.schemas.dispatcher import DispatcherRequest
from src.services.chat.dispatcher import DispatcherService

from .support import INTENT_GENERATE_CREW, build


class TestExplicitCreationIntent:
    """An explicit single-entity creation request must deterministically route
    to that generator, regardless of how a weak intent model classifies it —
    but multi-step messages stay crew-first."""

    def test_create_a_task_routes_to_task(self):
        svc = build(DispatcherService)
        # The exact bug report: "create a task with gpt nano" was misrouted to a crew/plan.
        assert (
            svc._explicit_creation_intent("create a task with gpt nano")
            == "generate_task"
        )
        assert (
            svc._explicit_creation_intent("add a task to check server status")
            == "generate_task"
        )
        assert svc._explicit_creation_intent("create a new task") == "generate_task"

    def test_create_an_agent_routes_to_agent(self):
        svc = build(DispatcherService)
        assert (
            svc._explicit_creation_intent("create an agent that analyzes data")
            == "generate_agent"
        )
        assert svc._explicit_creation_intent("make me a bot") == "generate_agent"

    def test_multi_step_messages_stay_crew_first(self):
        svc = build(DispatcherService)
        # "and <verb>" / "then" -> multi-step workflow -> crew (None = let LLM/default decide)
        assert (
            svc._explicit_creation_intent("create a task and then send an email")
            is None
        )
        assert (
            svc._explicit_creation_intent(
                "create a task, analyze it, and write a report"
            )
            is None
        )

    def test_task_force_is_not_a_task(self):
        svc = build(DispatcherService)
        # "task force"/"task list" connote broader work, not a single task entity.
        assert (
            svc._explicit_creation_intent("create a task force to research the market")
            is None
        )

    def test_generic_messages_defer_to_llm(self):
        svc = build(DispatcherService)
        assert (
            svc._explicit_creation_intent("get me the latest news from switzerland")
            is None
        )
        assert (
            svc._explicit_creation_intent("analyze sales and build a dashboard") is None
        )


class TestMultiAgentIsNotSingleAgent:
    """The single-agent guardrail is for ONE agent only. AGENT_CREATION_PATTERNS
    use a greedy `.*`, so a multi-agent request that also contains a singular
    "agent" later in the sentence used to match and force-route the whole crew
    into the single-agent generator — which emitted one agent and dropped the
    rest (llmlog #1370: five Swiss news topics -> "Swiss Sports News Reporter")."""

    def test_the_swiss_news_bug_report(self):
        svc = build(DispatcherService)
        # Exactly as typed by the user.
        assert (
            svc._explicit_creation_intent(
                "create 4 agents one is going to give the swiss news on sports, "
                "the other agent going to give news on politics, the other is going "
                "to give on economy, on innovation and another on technology"
            )
            is None
        )

    def test_the_rewritten_prompt_variant(self):
        svc = build(DispatcherService)
        # What improve-prompt/suggested_prompt turns it into — spelled-out count.
        assert (
            svc._explicit_creation_intent(
                "Create a CrewAI crew with four specialized agents: one agent reports "
                "the latest Swiss sports news, one reports Swiss politics news, one "
                "reports Swiss economy and innovation news, and one reports Swiss "
                "technology news."
            )
            is None
        )

    def test_plural_counted_and_collective_forms_defer_to_crew(self):
        svc = build(DispatcherService)
        for msg in (
            "create two agents to research and write",
            "build a team of agents for customer support",
            "make a crew with ten agents",
            "generate 3 specialized research agents",
        ):
            assert svc._explicit_creation_intent(msg) is None, msg

    def test_singular_requests_still_route_to_agent(self):
        svc = build(DispatcherService)
        # The guard must not swallow the case the guardrail exists for.
        for msg in (
            "create an agent that analyzes data",
            "make me a chatbot for support",
            "build an assistant that summarizes emails",
            "i need a bot to monitor uptime",
        ):
            assert svc._explicit_creation_intent(msg) == "generate_agent", msg

    def test_canvas_surface_no_longer_overrides_crew_for_multi_agent(self):
        svc = build(DispatcherService)
        # chat_mode=False is the AgentBuilder canvas — the LLM's generate_crew
        # verdict must survive instead of being forced to generate_agent.
        assert svc._resolve_surface_intent(
            "create 4 agents one for sports, another agent for politics",
            "generate_crew",
            chat_mode=False,
        ) == ("generate_crew", None)


class TestResolveSurfaceIntent:
    """ChatMode always builds a crew; the AgentBuilder/crew canvas allows
    explicit task/agent creation."""

    def test_chatmode_collapses_task_and_agent_to_crew(self):
        svc = build(DispatcherService)
        # Even if the LLM (or the explicit phrasing) says task/agent, ChatMode -> crew.
        assert (
            svc._resolve_surface_intent(
                "create a task", "generate_task", chat_mode=True
            )[0]
            == "generate_crew"
        )
        assert (
            svc._resolve_surface_intent(
                "create an agent", "generate_agent", chat_mode=True
            )[0]
            == "generate_crew"
        )

    def test_chatmode_leaves_commands_untouched(self):
        svc = build(DispatcherService)
        # Commands (execute/configure/catalog) are not generation — left as-is in ChatMode.
        assert svc._resolve_surface_intent(
            "execute crew", "execute_crew", chat_mode=True
        ) == ("execute_crew", None)
        assert svc._resolve_surface_intent(
            "get me the news", "generate_crew", chat_mode=True
        ) == ("generate_crew", None)

    def test_canvas_honours_explicit_task_creation(self):
        svc = build(DispatcherService)
        # Canvas (chat_mode=False): explicit "create a task" overrides an LLM crew guess.
        intent, reason = svc._resolve_surface_intent(
            "create a task with gpt nano", "generate_crew", chat_mode=False
        )
        assert intent == "generate_task" and reason is not None

    def test_canvas_multi_step_stays_crew(self):
        svc = build(DispatcherService)
        assert svc._resolve_surface_intent(
            "create a task and then email it", "generate_crew", chat_mode=False
        ) == ("generate_crew", None)


class TestRepeatedTurnAnswersFromTheConversation:
    """A chat answer run whose message repeats, word for word, the request the
    previous answer already covered is answered by the light agent from the
    transcript — not generated and run again. A canvas (no auto-execute)
    asking twice for a crew still gets a crew."""

    @staticmethod
    def _turns(asked):
        from src.services.chat.conversation_context import Turn

        return [
            Turn(index=0, role="user", preview=asked, content=asked),
            Turn(index=1, role="assistant", preview="the answer", content="the answer"),
        ]

    @pytest.mark.asyncio
    async def test_a_verbatim_repeat_in_chat_mode_becomes_a_light_agent_turn(self):
        svc = build(DispatcherService)
        svc._maybe_enable_mlflow_tracing = AsyncMock(return_value=False)
        svc.detect_intent = AsyncMock(return_value=INTENT_GENERATE_CREW)
        svc._log_llm_interaction = AsyncMock()
        svc.crew_service.create_crew_progressive = AsyncMock(return_value=None)
        request = DispatcherRequest(
            message="provide me the features of crewAI in a table",
            model="test-model",
            session_id="s1",
            auto_execute=True,
            chat_mode_type="research",
        )
        with (
            patch(
                "src.services.chat.conversation_context.recent_turns",
                AsyncMock(
                    return_value=self._turns(
                        "Provide me the features of CrewAI in a table."
                    )
                ),
            ),
            patch("asyncio.create_task", return_value=MagicMock()),
        ):
            await svc.dispatch(request)
        # The run that follows is the light agent's: grounded on the transcript,
        # memory kept but scoped to this session.
        assert request.chat_mode_type == "chat"
        assert request.answer_from_conversation is True
        assert request.memory_workspace_scope is False
        assert request.disable_memory is False

    @pytest.mark.asyncio
    async def test_a_new_request_and_a_canvas_repeat_are_left_alone(self):
        svc = build(DispatcherService)
        svc._maybe_enable_mlflow_tracing = AsyncMock(return_value=False)
        svc.detect_intent = AsyncMock(return_value=INTENT_GENERATE_CREW)
        svc._log_llm_interaction = AsyncMock()
        svc.crew_service.create_crew_progressive = AsyncMock(return_value=None)
        turns = self._turns("provide me the features of crewAI in a table")
        with (
            patch(
                "src.services.chat.conversation_context.recent_turns",
                AsyncMock(return_value=turns),
            ),
            patch("asyncio.create_task", return_value=MagicMock()),
        ):
            reworded = DispatcherRequest(
                message="now the same for langgraph",
                model="m",
                session_id="s1",
                auto_execute=True,
                chat_mode_type="research",
            )
            await svc.dispatch(reworded)
            assert reworded.chat_mode_type == "research"
            canvas = DispatcherRequest(
                message="provide me the features of crewAI in a table",
                model="m",
                session_id="s1",
                auto_execute=False,
                chat_mode_type="research",
            )
            await svc.dispatch(canvas)
            assert canvas.chat_mode_type == "research"
