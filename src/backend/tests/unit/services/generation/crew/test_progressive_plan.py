"""The progressive planner: the plan call, its caps, and planning from the user's own words."""

from unittest.mock import AsyncMock, MagicMock, Mock, patch

import pytest

from src.core.exceptions import BadRequestError, KasalError
from src.services.generation.crews import CrewGenerationService

from .support import ProgressiveGenerationCase


class TestCrewPlanGeneration(ProgressiveGenerationCase):
    """_generate_crew_plan: the plan LLM call, its validation and its logging."""

    @pytest.mark.asyncio
    async def test_generate_crew_plan_success(self):
        """_generate_crew_plan returns dict with agents/tasks/process_type/complexity."""
        request = Mock()
        request.prompt = "build a data pipeline crew"
        plan_dict = {
            "agents": [{"name": "Extractor", "role": "Data Extractor"}],
            "tasks": [{"name": "Extract Data", "assigned_agent": "Extractor"}],
            "process_type": "sequential",
            "complexity": "standard",
        }

        with (
            patch("src.services.generation.crew.progressive.TemplateService") as ts,
            patch("src.services.generation.crew.progressive.LLMManager") as lm,
            patch("src.services.generation.crew.progressive.robust_json_parser") as rjp,
        ):
            ts.get_effective_template_content = AsyncMock(return_value="system prompt")
            lm.completion = AsyncMock(return_value='{"agents":[]}')
            rjp.return_value = plan_dict
            self.log_svc.create_log = AsyncMock()

            result = await self.service._generate_crew_plan(request, None, "test-model")
            assert result == plan_dict
            assert "agents" in result
            assert "tasks" in result
            lm.completion.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_generate_crew_plan_no_agents_raises(self):
        """Malformed agents (not a list) raise; an EMPTY list returns — the
        caller decides what an empty plan means (it degrades to a single
        responder instead of failing a greeting)."""
        request = Mock()
        request.prompt = "empty crew"
        plan_dict = {"agents": "nope", "tasks": [{"name": "T"}]}

        with (
            patch("src.services.generation.crew.progressive.TemplateService") as ts,
            patch("src.services.generation.crew.progressive.LLMManager") as lm,
            patch("src.services.generation.crew.progressive.robust_json_parser") as rjp,
        ):
            ts.get_effective_template_content = AsyncMock(return_value="sys")
            lm.completion = AsyncMock(return_value="{}")
            rjp.return_value = plan_dict
            self.log_svc.create_log = AsyncMock()

            with pytest.raises(BadRequestError, match="no agents"):
                await self.service._generate_crew_plan(request, None, "m")

    @pytest.mark.asyncio
    async def test_generate_crew_plan_no_tasks_raises(self):
        """Malformed tasks (not a list) raise; empty lists return."""
        request = Mock()
        request.prompt = "no tasks crew"
        plan_dict = {
            "agents": [{"name": "A", "role": "R"}],
            "tasks": "nope",
        }

        with (
            patch("src.services.generation.crew.progressive.TemplateService") as ts,
            patch("src.services.generation.crew.progressive.LLMManager") as lm,
            patch("src.services.generation.crew.progressive.robust_json_parser") as rjp,
        ):
            ts.get_effective_template_content = AsyncMock(return_value="sys")
            lm.completion = AsyncMock(return_value="{}")
            rjp.return_value = plan_dict
            self.log_svc.create_log = AsyncMock()

            with pytest.raises(BadRequestError, match="no tasks"):
                await self.service._generate_crew_plan(request, None, "m")

    @pytest.mark.asyncio
    async def test_generate_crew_plan_template_not_found(self):
        """KasalError when template 'generate_crew_plan' is missing."""
        request = Mock()
        request.prompt = "anything"

        with patch("src.services.generation.crew.progressive.TemplateService") as ts:
            ts.get_effective_template_content = AsyncMock(return_value=None)

            with pytest.raises(KasalError, match="not found"):
                await self.service._generate_crew_plan(request, None, "m")

    @pytest.mark.asyncio
    async def test_generate_crew_plan_log_failure_swallowed(self):
        """Exception during plan LLM interaction logging is swallowed."""
        request = Mock()
        request.prompt = "build something"
        plan_dict = {
            "agents": [{"name": "A", "role": "R"}],
            "tasks": [{"name": "T", "assigned_agent": "A"}],
        }

        with (
            patch("src.services.generation.crew.progressive.TemplateService") as ts,
            patch("src.services.generation.crew.progressive.LLMManager") as lm,
            patch("src.services.generation.crew.progressive.robust_json_parser") as rjp,
        ):
            ts.get_effective_template_content = AsyncMock(return_value="sys prompt")
            lm.completion = AsyncMock(return_value='{"agents":[{"name":"A"}]}')
            rjp.return_value = plan_dict

            # Make acquiring the session raise, to trigger the except.
            # The log write is ROUTED (routed_scoped_session), because this runs
            # in a background task where the raw factory would have written the
            # row to the local DB while the rest of the generation used Lakebase.
            mock_session_ctx = AsyncMock()
            mock_session_ctx.__aenter__ = AsyncMock(
                side_effect=RuntimeError("db connection failed")
            )
            mock_session_ctx.__aexit__ = AsyncMock(return_value=False)

            with patch(
                "src.db.session.routed_scoped_session",
                return_value=mock_session_ctx,
            ):
                result = await self.service._generate_crew_plan(request, None, "m")

            assert result == plan_dict
            assert "agents" in result


class TestPlanCaps(ProgressiveGenerationCase):
    """The agent and task caps handed to the planner are upper bounds, set only by an explicit count."""

    @pytest.mark.asyncio
    async def test_canvas_generate_only_plans_multiple_agents_and_tasks(self):
        """Regression (vs v1.3.0): the AgentBuilder canvas chat generates with
        auto_execute=False and the SCHEMA-DEFAULT chat_mode_type='chat'. The
        light-agent 1/1 clamp must NOT apply to it — the plan gets the template
        LIMITS as headroom (6 tasks / 3 agents), exactly like research/deep.
        (The clamp used to key on chat_mode_type alone, collapsing every canvas
        generation to one agent with one task.)"""
        request = self._make_progressive_request(
            prompt="research the top competitors, analyze their pricing, and write a summary report",
            auto_execute=False,
            chat_mode_type="chat",  # the schema default the canvas ends up with
        )

        with self._progressive_patches() as m:
            await self.service.create_crew_progressive(request, None, "gen-canvas")

            kwargs = m["plan"].call_args.args[3]
            assert kwargs.caps.max_tasks == 6
            assert kwargs.caps.max_agents == 3

    @pytest.mark.asyncio
    async def test_caps_are_upper_bounds_not_verb_lexicon_predictions(self):
        """Regression: caps must not be derived from a hardcoded verb lexicon.
        This real user prompt's verbs ("list", "understand") were not in the old
        ACTION_VERBS set — only "create" matched — so the plan was capped to ONE
        task and ONE agent. The plan LLM owns verb-to-task mapping; the caps
        stay at the template limits."""
        request = self._make_progressive_request(
            prompt=(
                "list dataproducts, create a comprehensive information on the "
                "product, understand the contracts on the product, understand "
                "the domain and team members and create a report with it"
            ),
            auto_execute=False,
            chat_mode_type="chat",
        )

        with self._progressive_patches() as m:
            await self.service.create_crew_progressive(request, None, "gen-lexicon")

            kwargs = m["plan"].call_args.args[3]
            assert kwargs.caps.max_tasks == 6
            assert kwargs.caps.max_agents == 3

    @pytest.mark.asyncio
    async def test_explicit_agent_and_task_counts_set_the_caps(self):
        """An explicit numeric request overrides the defaults (up to the hard cap)."""
        request = self._make_progressive_request(
            prompt="build a crew with 4 agents and 8 tasks to run our market analysis",
            auto_execute=False,
            chat_mode_type="chat",
        )

        with self._progressive_patches() as m:
            await self.service.create_crew_progressive(request, None, "gen-explicit")

            kwargs = m["plan"].call_args.args[3]
            assert kwargs.caps.max_agents == 4
            assert kwargs.caps.max_tasks == 8
            # An explicit count is a TARGET, not a ceiling — the planner is told
            # to hit it exactly instead of minimising agents.
            assert kwargs.caps.explicit_agents == 4

    @pytest.mark.asyncio
    async def test_spelled_out_agent_count_sets_the_cap(self):
        """Regression: the cap parser was digit-only, so the dispatcher's prompt
        rewrite ("create 4 agents" -> "four specialized agents") silently dropped
        the user's count back to DEFAULT_MAX_AGENTS=3 and the fourth topic agent
        was never planned."""
        request = self._make_progressive_request(
            prompt=(
                "Create a CrewAI crew with four specialized agents: one agent "
                "reports the latest Swiss sports news, one reports Swiss politics "
                "news, one reports Swiss economy news, and one reports Swiss "
                "technology news."
            ),
            auto_execute=False,
            chat_mode_type="chat",
        )

        with self._progressive_patches() as m:
            await self.service.create_crew_progressive(request, None, "gen-spelled")

            kwargs = m["plan"].call_args.args[3]
            assert kwargs.caps.max_agents == 4
            assert kwargs.caps.explicit_agents == 4
            # Every agent needs a task of its own or the orphan sweep drops it.
            assert kwargs.caps.max_tasks >= 4

    @pytest.mark.asyncio
    async def test_agent_count_above_default_task_ceiling_raises_tasks(self):
        """8 agents with no stated task count must not be squeezed under the
        6-task default — agents without tasks are deleted as orphans."""
        request = self._make_progressive_request(
            prompt="build a crew with 8 agents, one per region",
            auto_execute=False,
            chat_mode_type="chat",
        )

        with self._progressive_patches() as m:
            await self.service.create_crew_progressive(request, None, "gen-8")

            kwargs = m["plan"].call_args.args[3]
            assert kwargs.caps.max_agents == 8
            assert kwargs.caps.max_tasks == 8

    @pytest.mark.asyncio
    async def test_no_explicit_count_leaves_planner_free(self):
        """Without a stated count the caps stay upper bounds and the planner is
        NOT told to hit an exact number."""
        request = self._make_progressive_request(
            prompt="research the top competitors and write a summary report",
            auto_execute=False,
            chat_mode_type="chat",
        )

        with self._progressive_patches() as m:
            await self.service.create_crew_progressive(request, None, "gen-free")

            kwargs = m["plan"].call_args.args[3]
            assert kwargs.caps.max_agents == 3
            assert kwargs.caps.max_tasks == 6
            assert kwargs.caps.explicit_agents is None


class TestThePlanUsesTheUsersOwnWords:
    """ChatMode reaches the planner through the dispatcher, which substitutes its
    own LLM rewrite for the user's message. The rewrite reliably grows steps:

        typed:   "gather the latest innovation around agent memory and give me
                  a table with the innovation and the citation link"
        rewrite: "Research AND compile a table of the latest innovations in agent
                  memory, INCLUDING the innovation name and citation links"

    The constraint appended to that same message asks the planner to match task
    count to the distinct action verbs in it, so the manufactured verbs became
    manufactured tasks — run 97ff3d3a got three agents and three tasks, two of
    them separately searching the web for the same thing. The crew canvas plans
    against the typed message and produces the right crew: the same code, doing
    better work on better input.

    The rewrite is still used — it grounds the run and shapes each task's
    write-up. It just no longer decides how many tasks exist.
    """

    def setup_method(self):
        self.service = CrewGenerationService(MagicMock())
        self.service.log_service = MagicMock()

    async def _plan_with(self, prompt, original_prompt):
        request = Mock()
        request.prompt = prompt
        request.original_prompt = original_prompt
        plan = {
            "agents": [{"name": "A", "role": "r"}],
            "tasks": [{"name": "T", "assigned_agent": "A"}],
            "process_type": "sequential",
            "complexity": "light",
        }
        with (
            patch("src.services.generation.crew.progressive.TemplateService") as ts,
            patch("src.services.generation.crew.progressive.LLMManager") as lm,
            patch("src.services.generation.crew.progressive.robust_json_parser") as rjp,
        ):
            ts.get_effective_template_content = AsyncMock(return_value="system")
            lm.completion = AsyncMock(return_value="{}")
            rjp.return_value = plan
            self.service.log_service.create_log = AsyncMock()
            await self.service._generate_crew_plan(request, None, "test-model")
            sent = lm.completion.await_args.kwargs["messages"]
        # The plan call sends verb-to-task few-shots as user/assistant pairs, so
        # the real message is the LAST user message, not the first.
        return [m["content"] for m in sent if m["role"] == "user"][-1]

    @pytest.mark.asyncio
    async def test_the_typed_message_is_what_gets_planned(self):
        user_message = await self._plan_with(
            prompt="Research AND compile a table, INCLUDING citation links",
            original_prompt="gather the latest agent memory innovations in a table",
        )
        assert "gather the latest agent memory innovations" in user_message

    @pytest.mark.asyncio
    async def test_the_rewrite_does_not_reach_the_planner(self):
        """The specific harm: its extra verbs become extra tasks."""
        user_message = await self._plan_with(
            prompt="Research AND compile a table, INCLUDING citation links",
            original_prompt="gather the latest agent memory innovations in a table",
        )
        assert "INCLUDING citation links" not in user_message

    @pytest.mark.asyncio
    async def test_the_canvas_path_is_unchanged(self):
        """The canvas sends no rewrite, so prompt is already the typed message —
        it must keep planning against exactly that."""
        user_message = await self._plan_with(
            prompt="build a data pipeline crew", original_prompt=None
        )
        assert "build a data pipeline crew" in user_message

    @pytest.mark.asyncio
    async def test_an_empty_rewrite_falls_back_to_prompt(self):
        user_message = await self._plan_with(
            prompt="build a data pipeline crew", original_prompt=""
        )
        assert "build a data pipeline crew" in user_message

    @pytest.mark.asyncio
    async def test_the_cap_constraint_is_still_appended(self):
        user_message = await self._plan_with(
            prompt="rewrite", original_prompt="typed message"
        )
        assert "CONSTRAINT" in user_message
