"""How each progressive task is written: its share of the request, its agent, its dependencies and its tools."""

from unittest.mock import AsyncMock, Mock, patch

import pytest

from src.schemas.task_generation import Agent as TaskGenAgent
from src.services.generation.crews import CrewGenerationService

from .support import ProgressiveGenerationCase


class TestThePlanDividesTheWork:
    """Each task is written up by its own LLM call. Those calls used to receive
    the task's name and the WHOLE user request, and nothing about the other
    tasks — so N calls were each asked to satisfy the entire request, and each
    did. Asked to "gather the latest innovations in agent memory and give me a
    table", all three tasks described gathering, all three took PerplexityTool,
    and run 499624b2 spent 4 searches on one question (two differing by a
    hyphen).

    The plan had already divided the work; it simply was not passed on. It now
    states each task's scope, what it receives and what it produces.
    """

    PROMPT = "gather the latest innovation around agent memory and give me a table"

    def _brief(self, task_plan, name="Format the table"):
        return CrewGenerationService._task_brief(task_plan, name, self.PROMPT)

    def test_the_scope_leads_and_the_request_is_only_background(self):
        """Order matters: leading with the whole request is what made every task
        restate the whole job."""
        brief = self._brief({"scope": "Turn the sourced findings into a table"})
        assert brief.index("SCOPE") < brief.index("For background")

    def test_the_scope_is_stated_as_the_only_responsibility(self):
        brief = self._brief({"scope": "Turn the sourced findings into a table"})
        assert "its only responsibility" in brief
        assert "Turn the sourced findings into a table" in brief

    def test_earlier_work_is_named_as_already_done(self):
        brief = self._brief({"scope": "Format it", "context": ["Source findings"]})
        assert "already done" in brief
        assert "Source findings" in brief

    def test_the_artifact_it_owes_is_stated(self):
        brief = self._brief({"scope": "Format it", "produces": "a comparison table"})
        assert "PRODUCES: a comparison table" in brief

    def test_the_user_request_is_still_present(self):
        """Dropping it entirely would leave a task with no idea what it serves."""
        brief = self._brief({"scope": "Format it"})
        assert self.PROMPT in brief

    def test_a_plan_without_the_contract_falls_back_to_the_old_wording(self):
        """An older plan, or a model that dropped the fields. Must not regress."""
        brief = CrewGenerationService._task_brief({}, "Research", self.PROMPT)
        assert brief == (
            f"Create a task named 'Research' for a crew that: {self.PROMPT}. "
            "THIS SPECIFIC TASK is 'Research'."
        )

    def test_blank_contract_fields_are_treated_as_absent(self):
        brief = CrewGenerationService._task_brief(
            {"scope": "   ", "produces": "", "context": []}, "Research", self.PROMPT
        )
        assert "SCOPE" not in brief

    def test_empty_context_names_are_dropped(self):
        brief = self._brief({"scope": "Format it", "context": ["", "  ", "Source"]})
        assert "RECEIVES" in brief and "Source" in brief
        assert ", ," not in brief

    def test_whitespace_in_a_scope_is_collapsed(self):
        brief = self._brief({"scope": "line one\n\n   line two"})
        assert "line one line two" in brief

    def test_the_template_tells_the_model_to_obey_the_scope(self):
        """The brief carries DATA; the instruction lives in the DB-backed
        template. Neither half works alone."""
        from src.seeds.prompt_templates import GENERATE_TASK_TEMPLATE as T

        assert "SCOPE" in T
        assert "describe ONLY that" in T
        assert "Do not restate the crew's overall goal" in T

    def test_the_plan_template_asks_for_the_contract(self):
        from src.seeds.prompt_templates import GENERATE_CREW_PLAN_TEMPLATE as T

        assert '"scope"' in T and '"produces"' in T
        # The MEANING of each field lives in the schema, not here: it is sent as a
        # strict json_schema response_format, so the model reads those descriptions
        # as part of the contract it must satisfy. Restating them in the template
        # only spent prompt budget — the plan template has a 2000-char cap
        # (tests/unit/seeds/test_prompt_templates_diet.py) that exists because the
        # old approach shipped a 9.4k template and told the model to ignore most.
        assert "The response schema defines" in T

    def test_the_schema_forbids_two_tasks_sharing_a_scope(self):
        """The merge rule, stated where the model is obliged to read it."""
        from src.schemas.crew import CrewPlanTask

        scope = CrewPlanTask.model_fields["scope"].description or ""
        assert "share a scope are one task" in scope

    def test_the_plan_template_still_forbids_tool_names(self):
        """The plan says WHO acts, never WHICH tool — it is never given the
        workspace tool list, so a name there would be invented."""
        from src.seeds.prompt_templates import GENERATE_CREW_PLAN_TEMPLATE as T

        assert "or tool names" in T


class TestToolIdsAreHeldToThePlan:
    """Enforcement: a prompt rule is a preference, this is the check."""

    MAP = {"PerplexityTool": "31", "GenieTool": 7}

    def test_names_become_ids_for_an_acting_task(self):
        assert CrewGenerationService._task_tool_ids(["PerplexityTool"], self.MAP) == [
            "31"
        ]

    def test_dict_entries_are_accepted(self):
        assert CrewGenerationService._task_tool_ids(
            [{"name": "GenieTool"}], self.MAP
        ) == [7]

    def test_an_invented_name_is_dropped_not_raised(self):
        assert CrewGenerationService._task_tool_ids(["NoSuchTool"], self.MAP) == []

    def test_order_is_preserved(self):
        assert CrewGenerationService._task_tool_ids(
            ["GenieTool", "PerplexityTool"], self.MAP
        ) == [7, "31"]

    def test_nothing_requested_is_nothing_assigned(self):
        assert CrewGenerationService._task_tool_ids(None, self.MAP) == []
        assert CrewGenerationService._task_tool_ids([], self.MAP) == []


class TestATaskCannotRetakeItsDependencysTool:
    """The failure neither the prompt nor the schema could fix.

    Told that "find the sources" and "collect their links" are the same lookup,
    given a schema that REQUIRED an answer, and finally planning against the
    user's own words with no rewrite in the way, the planner still returned:

        {"name": "Extract Citation Links",
         "context": ["Gather Latest Innovation Information"],
         "needs_tools": true}

    A second web search for links the first search had already returned.

    A dependency is the crew stating "this task receives that task's output", so
    re-taking the same capability along that chain is doing the upstream task's
    work again — a structural fact about the plan, not a judgement call. Keyed on
    the TOOL, not the kind of work, which is what keeps it general.
    """

    MAP = {"PerplexityTool": "31", "EmailTool": 9}

    PLAN = [
        {"name": "Gather", "context": [], "needs_tools": True},
        {"name": "Extract Links", "context": ["Gather"], "needs_tools": True},
        {"name": "Format", "context": ["Extract Links"], "needs_tools": False},
    ]

    def _ancestors(self, name, held):
        plan_task = next(t for t in self.PLAN if t["name"] == name)
        return CrewGenerationService._ancestor_tool_ids(plan_task, self.PLAN, held)

    def test_the_first_task_keeps_the_tool(self):
        assert self._ancestors("Gather", {}) == set()
        assert CrewGenerationService._task_tool_ids(
            ["PerplexityTool"], self.MAP, set()
        ) == ["31"]

    def test_the_dependent_task_loses_the_same_tool(self):
        """The exact regression: a second search for what it was just handed."""
        exclude = self._ancestors("Extract Links", {"Gather": ["31"]})
        assert exclude == {"31"}
        assert (
            CrewGenerationService._task_tool_ids(["PerplexityTool"], self.MAP, exclude)
            == []
        )

    def test_a_different_tool_survives_the_same_chain(self):
        """ "fetch the numbers -> publish the dashboard" must keep working: the
        publisher depends on the fetcher but performs a different act."""
        exclude = self._ancestors("Extract Links", {"Gather": ["31"]})
        assert CrewGenerationService._task_tool_ids(
            ["EmailTool"], self.MAP, exclude
        ) == [9]

    def test_exclusion_follows_the_chain_transitively(self):
        held = {"Gather": ["31"], "Extract Links": []}
        assert self._ancestors("Format", held) == {"31"}

    def test_independent_tasks_may_share_a_tool(self):
        """A fan-out — one per sports/politics/economy — acts on different
        subjects, so sharing a tool is correct, not duplication."""
        fan_out = [
            {"name": "Sports", "context": [], "needs_tools": True},
            {"name": "Politics", "context": [], "needs_tools": True},
        ]
        exclude = CrewGenerationService._ancestor_tool_ids(
            fan_out[1], fan_out, {"Sports": ["31"]}
        )
        assert exclude == set()
        assert CrewGenerationService._task_tool_ids(
            ["PerplexityTool"], self.MAP, exclude
        ) == ["31"]

    def test_a_cycle_in_the_plan_does_not_hang(self):
        cyclic = [{"name": "A", "context": ["B"]}, {"name": "B", "context": ["A"]}]
        assert CrewGenerationService._ancestor_tool_ids(
            cyclic[0], cyclic, {"B": ["31"]}
        ) == {"31"}

    def test_an_unknown_context_name_is_ignored(self):
        stale = [{"name": "X", "context": ["DeletedTask"]}]
        assert CrewGenerationService._ancestor_tool_ids(stale[0], stale, {}) == set()

    def test_no_exclusion_set_behaves_as_before(self):
        assert CrewGenerationService._task_tool_ids(["PerplexityTool"], self.MAP) == [
            "31"
        ]


class TestProgressiveAgentLookup(ProgressiveGenerationCase):
    """Finding a task's agent and resolving its dependencies on earlier tasks."""

    def test_find_agent_context_found(self):
        """Returns TaskGenAgent when name matches."""
        task_plan = {"assigned_agent": "Researcher"}
        agent_results = [
            {
                "name": "Researcher",
                "role": "Research",
                "goal": "Find data",
                "backstory": "Expert",
            },
        ]
        result = CrewGenerationService._find_agent_context(task_plan, agent_results)
        assert result is not None
        assert isinstance(result, TaskGenAgent)
        assert result.name == "Researcher"
        assert result.role == "Research"
        assert result.goal == "Find data"

    def test_find_agent_context_not_found(self):
        """Returns None when no match exists."""
        task_plan = {"assigned_agent": "NonExistent"}
        agent_results = [
            {"name": "Researcher", "role": "R", "goal": "G", "backstory": "B"},
        ]
        result = CrewGenerationService._find_agent_context(task_plan, agent_results)
        assert result is None

    def test_find_agent_context_case_insensitive(self):
        """Matches regardless of case."""
        task_plan = {"assigned_agent": "DATA ANALYST"}
        agent_results = [
            {
                "name": "data analyst",
                "role": "Analysis",
                "goal": "Analyze",
                "backstory": "Pro",
            },
        ]
        result = CrewGenerationService._find_agent_context(task_plan, agent_results)
        assert result is not None
        assert result.name == "data analyst"

    def test_find_agent_context_no_assigned_agent(self):
        """Returns None when task_plan has no assigned_agent key."""
        task_plan = {"name": "some task"}
        agent_results = [
            {"name": "Agent1", "role": "R", "goal": "G", "backstory": "B"},
        ]
        result = CrewGenerationService._find_agent_context(task_plan, agent_results)
        assert result is None

    def test_resolve_agent_id_exact_match(self):
        """Returns correct ID for matching agent name."""
        task_plan = {"assigned_agent": "Writer"}
        agent_results = [
            {"name": "Researcher", "id": "id-1"},
            {"name": "Writer", "id": "id-2"},
        ]
        result = CrewGenerationService._resolve_agent_id(task_plan, agent_results)
        assert result == "id-2"

    def test_resolve_agent_id_fallback_first(self):
        """Returns first agent ID when assigned_agent does not match any."""
        task_plan = {"assigned_agent": "Unknown"}
        agent_results = [
            {"name": "Alpha", "id": "id-alpha"},
            {"name": "Beta", "id": "id-beta"},
        ]
        result = CrewGenerationService._resolve_agent_id(task_plan, agent_results)
        assert result == "id-alpha"

    def test_resolve_agent_id_no_agents(self):
        """Returns None when agent_results is empty."""
        task_plan = {"assigned_agent": "Someone"}
        result = CrewGenerationService._resolve_agent_id(task_plan, [])
        assert result is None

    def test_resolve_agent_id_no_assigned_agent(self):
        """When no assigned_agent, falls back to first agent."""
        task_plan = {"name": "task without agent"}
        agent_results = [{"name": "Default", "id": "id-default"}]
        result = CrewGenerationService._resolve_agent_id(task_plan, agent_results)
        assert result == "id-default"

    def test_resolve_agent_id_case_insensitive(self):
        """Case-insensitive matching of agent names."""
        task_plan = {"assigned_agent": "WRITER"}
        agent_results = [{"name": "writer", "id": "id-w"}]
        result = CrewGenerationService._resolve_agent_id(task_plan, agent_results)
        assert result == "id-w"

    @pytest.mark.asyncio
    async def test_resolve_progressive_dependencies_success(self):
        """Name-to-ID mapping works and updates task context."""
        repo = Mock()
        repo.update_task_dependencies = AsyncMock()

        task_results = [
            {"name": "Task A", "id": "tid-a", "_plan": {}},
            {"name": "Task B", "id": "tid-b", "_plan": {"context": ["Task A"]}},
        ]

        await self.service._resolve_progressive_dependencies(
            task_results, "gen-1", repo
        )

        repo.update_task_dependencies.assert_awaited_once_with("tid-b", ["tid-a"])
        assert task_results[1]["context"] == ["tid-a"]

    @pytest.mark.asyncio
    async def test_resolve_progressive_dependencies_no_context(self):
        """Skips tasks without context references."""
        repo = Mock()
        repo.update_task_dependencies = AsyncMock()

        task_results = [
            {"name": "Task A", "id": "tid-a", "_plan": {}},
            {"name": "Task B", "id": "tid-b", "_plan": {}},
        ]

        await self.service._resolve_progressive_dependencies(
            task_results, "gen-1", repo
        )

        repo.update_task_dependencies.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_resolve_progressive_dependencies_missing_dep(self):
        """Skips unresolved references (name not found in task_results)."""
        repo = Mock()
        repo.update_task_dependencies = AsyncMock()

        task_results = [
            {"name": "Task A", "id": "tid-a", "_plan": {"context": ["NonExistent"]}},
        ]

        await self.service._resolve_progressive_dependencies(
            task_results, "gen-1", repo
        )

        repo.update_task_dependencies.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_resolve_progressive_dependencies_self_reference_excluded(self):
        """A task referencing itself is excluded from resolved IDs."""
        repo = Mock()
        repo.update_task_dependencies = AsyncMock()

        task_results = [
            {"name": "Task A", "id": "tid-a", "_plan": {"context": ["Task A"]}},
        ]

        await self.service._resolve_progressive_dependencies(
            task_results, "gen-1", repo
        )

        repo.update_task_dependencies.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_resolve_progressive_dependencies_repo_error_swallowed(self):
        """Exception from repo.update_task_dependencies is logged, not raised."""
        repo = Mock()
        repo.update_task_dependencies = AsyncMock(side_effect=RuntimeError("db error"))

        task_results = [
            {"name": "Task A", "id": "tid-a", "_plan": {}},
            {"name": "Task B", "id": "tid-b", "_plan": {"context": ["Task A"]}},
        ]

        # Should not raise
        await self.service._resolve_progressive_dependencies(
            task_results, "gen-1", repo
        )


class TestGenieSpaceSuggestion(ProgressiveGenerationCase):
    """_suggest_genie_space: matching a task to a Genie space."""

    @pytest.mark.asyncio
    async def test_suggest_genie_space_with_results(self):
        """Returns best match dict when search returns spaces."""
        mock_space = Mock()
        mock_space.id = "space-1"
        mock_space.name = "Sales Space"
        mock_space.description = "Sales data"
        mock_response = Mock()
        mock_response.spaces = [mock_space]

        mock_genie_repo = Mock()
        mock_genie_repo.get_spaces = AsyncMock(return_value=mock_response)

        mock_genie_module = Mock()
        mock_genie_module.GenieRepository = Mock(return_value=mock_genie_repo)

        with patch(
            "src.repositories.genie_repository.GenieRepository",
            mock_genie_module.GenieRepository,
        ):
            result = await self.service._suggest_genie_space(
                "sales analysis", "analyze sales"
            )

        assert result is not None
        assert result["id"] == "space-1"
        assert result["name"] == "Sales Space"

    @pytest.mark.asyncio
    async def test_suggest_genie_space_fallback(self):
        """Returns first available space when search returns empty."""
        mock_space = Mock()
        mock_space.id = "space-fallback"
        mock_space.name = "Fallback Space"
        mock_space.description = ""

        empty_response = Mock()
        empty_response.spaces = []
        fallback_response = Mock()
        fallback_response.spaces = [mock_space]

        mock_genie_repo = Mock()
        mock_genie_repo.get_spaces = AsyncMock(
            side_effect=[empty_response, fallback_response]
        )
        mock_genie_module = Mock()
        mock_genie_module.GenieRepository = Mock(return_value=mock_genie_repo)

        with patch(
            "src.repositories.genie_repository.GenieRepository",
            mock_genie_module.GenieRepository,
        ):
            result = await self.service._suggest_genie_space("test", "desc")

        assert result is not None
        assert result["id"] == "space-fallback"

    @pytest.mark.asyncio
    async def test_suggest_genie_space_no_spaces(self):
        """Returns None when no spaces exist at all."""
        empty_response = Mock()
        empty_response.spaces = []

        mock_genie_repo = Mock()
        mock_genie_repo.get_spaces = AsyncMock(return_value=empty_response)
        mock_genie_module = Mock()
        mock_genie_module.GenieRepository = Mock(return_value=mock_genie_repo)

        with patch(
            "src.repositories.genie_repository.GenieRepository",
            mock_genie_module.GenieRepository,
        ):
            result = await self.service._suggest_genie_space("test", "desc")

        assert result is None

    @pytest.mark.asyncio
    async def test_suggest_genie_space_exception(self):
        """Returns None on exception."""
        mock_genie_module = Mock()
        mock_genie_module.GenieRepository = Mock(
            side_effect=RuntimeError("connection failed")
        )

        with patch(
            "src.repositories.genie_repository.GenieRepository",
            mock_genie_module.GenieRepository,
        ):
            result = await self.service._suggest_genie_space("test", "desc")

        assert result is None
