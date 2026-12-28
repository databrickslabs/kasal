"""CrewGenerationService: construction, LLM logging, the prompt template and crew-setup processing."""

from unittest.mock import AsyncMock, Mock, patch

import pytest

from src.services.generation.crews import CrewGenerationService

from .support import allowed_tools, build_service, minimal_setup, tool_id_map


class TestInit:
    def test_init_creates_all_dependencies(self):
        mock_session = Mock()
        with (
            patch("src.services.generation.crews.LLMLogService") as log_svc,
            patch("src.services.generation.crews.LLMLogRepository") as log_repo,
            patch("src.services.generation.crews.CrewGeneratorRepository") as crew_repo,
        ):
            svc = CrewGenerationService(mock_session)

            log_repo.assert_called_once_with(mock_session)
            log_svc.assert_called_once_with(log_repo.return_value)
            crew_repo.assert_called_once_with(mock_session)

            assert svc.session is mock_session
            assert svc.log_service is log_svc.return_value
            assert svc.tool_service is None
            assert svc.crew_generator_repository is crew_repo.return_value


class TestLogLlmInteraction:
    def setup_method(self):
        self.service, self.session, self.log_svc, _ = build_service()

    @pytest.mark.asyncio
    async def test_log_success(self):
        self.log_svc.create_log = AsyncMock()
        await self.service._log_llm_interaction(
            endpoint="ep",
            prompt="p",
            response="r",
            model="m",
            status="success",
            error_message=None,
            group_context=None,
        )
        self.log_svc.create_log.assert_awaited_once_with(
            endpoint="ep",
            prompt="p",
            response="r",
            model="m",
            status="success",
            error_message=None,
            group_context=None,
        )

    @pytest.mark.asyncio
    async def test_log_with_group_context(self):
        gc = Mock()
        self.log_svc.create_log = AsyncMock()
        await self.service._log_llm_interaction(
            endpoint="ep",
            prompt="p",
            response="r",
            model="m",
            group_context=gc,
        )
        self.log_svc.create_log.assert_awaited_once()
        call_kwargs = self.log_svc.create_log.call_args.kwargs
        assert call_kwargs["group_context"] is gc

    @pytest.mark.asyncio
    async def test_log_exception_swallowed(self):
        self.log_svc.create_log = AsyncMock(side_effect=RuntimeError("db down"))
        # Should NOT raise -- exception is swallowed and logged
        await self.service._log_llm_interaction(
            endpoint="ep",
            prompt="p",
            response="r",
            model="m",
        )


class TestPreparePromptTemplate:
    def setup_method(self):
        self.service, *_ = build_service()

    @pytest.mark.asyncio
    async def test_template_not_found_raises(self):
        with patch("src.services.generation.crews.TemplateService") as ts:
            ts.get_effective_template_content = AsyncMock(return_value=None)
            with pytest.raises(ValueError, match="not found"):
                await self.service._prepare_prompt_template([], None)

    @pytest.mark.asyncio
    async def test_no_tools(self):
        with patch("src.services.generation.crews.TemplateService") as ts:
            ts.get_effective_template_content = AsyncMock(return_value="BASE")
            result = await self.service._prepare_prompt_template([], None)
            assert result == "BASE"

    @pytest.mark.asyncio
    async def test_none_tools(self):
        with patch("src.services.generation.crews.TemplateService") as ts:
            ts.get_effective_template_content = AsyncMock(return_value="BASE")
            result = await self.service._prepare_prompt_template(None, None)
            assert result == "BASE"

    @pytest.mark.asyncio
    async def test_tools_without_nl2sql(self):
        with patch("src.services.generation.crews.TemplateService") as ts:
            ts.get_effective_template_content = AsyncMock(return_value="BASE")
            tools = [
                {
                    "name": "MyTool",
                    "description": "desc",
                    "parameters": {"p1": {"description": "pd", "type": "str"}},
                }
            ]
            result = await self.service._prepare_prompt_template(tools, None)
            assert "Available tools:" in result
            assert "- MyTool: desc" in result
            # The trimmed catalog lists tool name + description only — per-parameter
            # schemas are intentionally omitted from the generation prompt
            # (they matter at execution, not when picking tool assignments).
            assert "p1 (str): pd" not in result
            assert "NL2SQLTool" not in result

    @pytest.mark.asyncio
    async def test_tools_with_nl2sql(self):
        with patch("src.services.generation.crews.TemplateService") as ts:
            ts.get_effective_template_content = AsyncMock(return_value="BASE")
            tools = [{"name": "NL2SQLTool", "description": "sql tool"}]
            result = await self.service._prepare_prompt_template(tools, None)
            assert "NL2SQLTool" in result
            assert "sql_query" in result

    @pytest.mark.asyncio
    async def test_tool_missing_fields_uses_defaults(self):
        with patch("src.services.generation.crews.TemplateService") as ts:
            ts.get_effective_template_content = AsyncMock(return_value="BASE")
            tools = [{}]  # name/description/parameters all missing
            result = await self.service._prepare_prompt_template(tools, None)
            assert "Unknown Tool" in result
            assert "No description available" in result

    @pytest.mark.asyncio
    async def test_tool_parameters_are_omitted(self):
        """The trimmed catalog renders name + description only; per-parameter
        details (and their missing-field fallbacks) are no longer emitted."""
        with patch("src.services.generation.crews.TemplateService") as ts:
            ts.get_effective_template_content = AsyncMock(return_value="BASE")
            tools = [
                {
                    "name": "T",
                    "description": "d",
                    "parameters": {
                        "x": {}  # parameters are ignored by the trimmed catalog
                    },
                }
            ]
            result = await self.service._prepare_prompt_template(tools, None)
            assert "- T: d" in result
            assert "No description" not in result
            assert "(any)" not in result

    @pytest.mark.asyncio
    async def test_tool_without_parameters(self):
        with patch("src.services.generation.crews.TemplateService") as ts:
            ts.get_effective_template_content = AsyncMock(return_value="BASE")
            tools = [{"name": "SimpleTool", "description": "simple"}]
            result = await self.service._prepare_prompt_template(tools, None)
            assert "SimpleTool" in result
            assert "Parameters:" not in result

    @pytest.mark.asyncio
    async def test_tool_with_empty_parameters(self):
        with patch("src.services.generation.crews.TemplateService") as ts:
            ts.get_effective_template_content = AsyncMock(return_value="BASE")
            tools = [{"name": "T", "description": "d", "parameters": {}}]
            result = await self.service._prepare_prompt_template(tools, None)
            assert "Parameters:" not in result

    @pytest.mark.asyncio
    async def test_group_context_passed_to_template_service(self):
        gc = Mock()
        with patch("src.services.generation.crews.TemplateService") as ts:
            ts.get_effective_template_content = AsyncMock(return_value="BASE")
            await self.service._prepare_prompt_template([], gc)
            ts.get_effective_template_content.assert_awaited_once_with(
                "generate_crew", gc
            )


class TestProcessCrewSetup:
    def setup_method(self):
        self.service, *_ = build_service()

    # --- Validation errors ---
    def test_missing_agents_key_raises(self):
        """No 'agents' key at all."""
        with pytest.raises(ValueError, match="agents"):
            self.service._process_crew_setup({"tasks": [{"name": "t"}]}, [], {})

    def test_empty_agents_raises(self):
        with pytest.raises(ValueError, match="agents"):
            self.service._process_crew_setup(
                {"agents": [], "tasks": [{"name": "t"}]}, [], {}
            )

    def test_agents_not_list_raises(self):
        """When agents is a tuple (iterable but not list), isinstance check catches it."""
        with pytest.raises(ValueError, match="agents"):
            self.service._process_crew_setup(
                {"agents": ({"name": "a"},), "tasks": [{"name": "t"}]}, [], {}
            )

    def test_missing_tasks_key_raises(self):
        with pytest.raises(ValueError, match="tasks"):
            self.service._process_crew_setup(
                {"agents": [{"name": "a", "role": "r", "goal": "g", "backstory": "b"}]},
                [],
                {},
            )

    def test_empty_tasks_raises(self):
        with pytest.raises(ValueError, match="tasks"):
            self.service._process_crew_setup(
                {
                    "agents": [
                        {"name": "a", "role": "r", "goal": "g", "backstory": "b"}
                    ],
                    "tasks": [],
                },
                [],
                {},
            )

    def test_tasks_not_list_raises(self):
        with pytest.raises(ValueError, match="tasks"):
            self.service._process_crew_setup(
                {
                    "agents": [
                        {"name": "a", "role": "r", "goal": "g", "backstory": "b"}
                    ],
                    "tasks": ({"name": "t"},),
                },
                [],
                {},
            )

    def test_agent_missing_required_field_raises(self):
        setup = {
            "agents": [{"name": "a", "role": "r"}],
            "tasks": [{"name": "t", "agent": "a"}],
        }
        with pytest.raises(ValueError, match="Missing required field"):
            self.service._process_crew_setup(setup, [], {})

    # --- Model assignment ---
    def test_model_assigned_to_agents_when_provided(self):
        setup = minimal_setup()
        result = self.service._process_crew_setup(
            setup, allowed_tools(), tool_id_map(), model="gpt-4"
        )
        for agent in result["agents"]:
            assert agent["llm"] == "gpt-4"

    def test_model_not_assigned_when_none(self):
        setup = minimal_setup()
        result = self.service._process_crew_setup(
            setup, allowed_tools(), tool_id_map(), model=None
        )
        for agent in result["agents"]:
            assert "llm" not in agent

    def test_model_empty_string_not_assigned(self):
        """Empty string is falsy, so model should not be assigned."""
        setup = minimal_setup()
        result = self.service._process_crew_setup(
            setup, allowed_tools(), tool_id_map(), model=""
        )
        for agent in result["agents"]:
            assert "llm" not in agent

    # --- Agent tool filtering ---
    def test_agent_tools_filtered_to_allowed(self):
        setup = minimal_setup(
            agents=[
                {
                    "name": "A",
                    "role": "r",
                    "goal": "g",
                    "backstory": "b",
                    "tools": ["ToolA", "Bad"],
                }
            ],
            tasks=[{"name": "T", "agent": "A", "tools": []}],
        )
        result = self.service._process_crew_setup(setup, allowed_tools(), tool_id_map())
        assert result["agents"][0]["tools"] == ["id-a"]

    def test_agent_tool_id_not_in_map_keeps_name(self):
        setup = minimal_setup(
            agents=[
                {
                    "name": "A",
                    "role": "r",
                    "goal": "g",
                    "backstory": "b",
                    "tools": ["ToolA"],
                }
            ],
            tasks=[{"name": "T", "agent": "A", "tools": []}],
        )
        result = self.service._process_crew_setup(setup, allowed_tools(), {})
        assert result["agents"][0]["tools"] == ["ToolA"]

    def test_agent_existing_id_removed(self):
        setup = minimal_setup(
            agents=[
                {
                    "name": "A",
                    "role": "r",
                    "goal": "g",
                    "backstory": "b",
                    "id": "old-id",
                }
            ],
            tasks=[{"name": "T", "agent": "A", "tools": []}],
        )
        result = self.service._process_crew_setup(setup, allowed_tools(), tool_id_map())
        assert "id" not in result["agents"][0]

    def test_agent_non_list_tools_initialized(self):
        setup = minimal_setup(
            agents=[
                {
                    "name": "A",
                    "role": "r",
                    "goal": "g",
                    "backstory": "b",
                    "tools": "invalid",
                }
            ],
            tasks=[{"name": "T", "agent": "A", "tools": []}],
        )
        result = self.service._process_crew_setup(setup, allowed_tools(), tool_id_map())
        assert result["agents"][0]["tools"] == []

    def test_agent_no_tools_key_initialized(self):
        setup = minimal_setup(
            agents=[{"name": "A", "role": "r", "goal": "g", "backstory": "b"}],
            tasks=[{"name": "T", "agent": "A", "tools": []}],
        )
        result = self.service._process_crew_setup(setup, allowed_tools(), tool_id_map())
        assert result["agents"][0]["tools"] == []

    def test_agent_tools_none_initialized(self):
        setup = minimal_setup(
            agents=[
                {"name": "A", "role": "r", "goal": "g", "backstory": "b", "tools": None}
            ],
            tasks=[{"name": "T", "agent": "A", "tools": []}],
        )
        result = self.service._process_crew_setup(setup, allowed_tools(), tool_id_map())
        assert result["agents"][0]["tools"] == []

    # --- Task tool filtering ---
    def test_task_tools_filtered_and_converted(self):
        setup = minimal_setup(
            tasks=[{"name": "T", "agent": "A", "tools": ["ToolA", "Unknown"]}],
        )
        result = self.service._process_crew_setup(setup, allowed_tools(), tool_id_map())
        assert result["tasks"][0]["tools"] == ["id-a"]

    def test_task_tool_id_not_in_map_keeps_name(self):
        setup = minimal_setup(
            tasks=[{"name": "T", "agent": "A", "tools": ["ToolA"]}],
        )
        result = self.service._process_crew_setup(setup, allowed_tools(), {})
        assert result["tasks"][0]["tools"] == ["ToolA"]

    def test_task_non_list_tools_initialized(self):
        setup = minimal_setup(
            tasks=[{"name": "T", "agent": "A", "tools": "bad"}],
        )
        result = self.service._process_crew_setup(setup, allowed_tools(), tool_id_map())
        assert result["tasks"][0]["tools"] == []

    def test_task_no_tools_key_initialized(self):
        setup = minimal_setup(
            tasks=[{"name": "T", "agent": "A"}],
        )
        result = self.service._process_crew_setup(setup, allowed_tools(), tool_id_map())
        assert result["tasks"][0]["tools"] == []

    def test_task_existing_id_removed(self):
        setup = minimal_setup(
            tasks=[{"name": "T", "agent": "A", "id": "old-id", "tools": []}],
        )
        result = self.service._process_crew_setup(setup, allowed_tools(), tool_id_map())
        assert "id" not in result["tasks"][0]

    # --- Task context ---
    def test_task_context_non_empty_list_stored(self):
        setup = minimal_setup(
            tasks=[{"name": "T", "agent": "A", "tools": [], "context": ["dep1"]}],
        )
        result = self.service._process_crew_setup(setup, allowed_tools(), tool_id_map())
        assert result["tasks"][0]["_context_refs"] == ["dep1"]
        assert result["tasks"][0]["context"] == []

    def test_task_context_empty_list_clears_refs(self):
        setup = minimal_setup(
            tasks=[
                {
                    "name": "T",
                    "agent": "A",
                    "tools": [],
                    "context": [],
                    "_context_refs": ["old"],
                }
            ],
        )
        result = self.service._process_crew_setup(setup, allowed_tools(), tool_id_map())
        assert "_context_refs" not in result["tasks"][0]

    def test_task_context_none_no_refs(self):
        setup = minimal_setup(
            tasks=[{"name": "T", "agent": "A", "tools": [], "context": None}],
        )
        result = self.service._process_crew_setup(setup, allowed_tools(), tool_id_map())
        assert "_context_refs" not in result["tasks"][0]

    def test_task_context_invalid_type_no_refs_noop(self):
        """When context is not a list and _context_refs does not already exist, else branch is no-op."""
        setup = minimal_setup(
            tasks=[{"name": "T", "agent": "A", "tools": [], "context": "invalid"}],
        )
        result = self.service._process_crew_setup(setup, allowed_tools(), tool_id_map())
        assert "_context_refs" not in result["tasks"][0]

    # --- Task agent assignment ---
    def test_task_with_agent_field(self):
        setup = minimal_setup(
            tasks=[{"name": "T", "agent": "A", "tools": []}],
        )
        result = self.service._process_crew_setup(setup, allowed_tools(), tool_id_map())
        assert result["tasks"][0]["agent"] == "A"
        assert result["tasks"][0]["assigned_agent"] == "A"

    def test_task_with_assigned_agent_fallback(self):
        setup = minimal_setup(
            tasks=[{"name": "T", "assigned_agent": "A", "tools": []}],
        )
        result = self.service._process_crew_setup(setup, allowed_tools(), tool_id_map())
        assert result["tasks"][0]["agent"] == "A"
        assert result["tasks"][0]["assigned_agent"] == "A"

    def test_task_no_agent_assignment(self):
        setup = minimal_setup(
            tasks=[{"name": "T", "tools": []}],
        )
        result = self.service._process_crew_setup(setup, allowed_tools(), tool_id_map())
        # No agent assigned, so task should not get agent/assigned_agent set
        assert result["tasks"][0].get("agent") is None

    def test_task_tools_removed_logged(self):
        setup = minimal_setup(
            tasks=[{"name": "T", "agent": "A", "tools": ["ToolA", "NotAllowed"]}],
        )
        result = self.service._process_crew_setup(setup, allowed_tools(), tool_id_map())
        assert result["tasks"][0]["tools"] == ["id-a"]

    def test_agent_missing_name_uses_index(self):
        """Agent without 'name' is removed as orphan (no name -> can't match task assignment).
        The method proceeds with an empty agents list after orphan removal."""
        setup = {
            "agents": [{"role": "r", "goal": "g", "backstory": "b"}],
            "tasks": [{"name": "t", "agent": "nonexistent"}],
        }
        # Agent has no name -> not in assigned_agent_names -> removed as orphan
        # After orphan removal, agents list is empty but validation already passed
        result = self.service._process_crew_setup(setup, [], {})
        assert len(result["agents"]) == 0

    def test_model_assigned_to_all_agents(self):
        setup = minimal_setup(
            agents=[
                {"name": "A1", "role": "r", "goal": "g", "backstory": "b"},
                {"name": "A2", "role": "r", "goal": "g", "backstory": "b"},
            ],
            tasks=[
                {"name": "T1", "agent": "A1", "tools": []},
                {"name": "T2", "agent": "A2", "tools": []},
            ],
        )
        result = self.service._process_crew_setup(
            setup, allowed_tools(), tool_id_map(), model="some-model"
        )
        assert result["agents"][0]["llm"] == "some-model"
        assert result["agents"][1]["llm"] == "some-model"

    def test_agent_tools_all_allowed(self):
        """When no tools are removed, the removed-tools log branch is skipped."""
        setup = minimal_setup(
            agents=[
                {
                    "name": "A",
                    "role": "r",
                    "goal": "g",
                    "backstory": "b",
                    "tools": ["ToolA"],
                }
            ],
            tasks=[{"name": "T", "agent": "A", "tools": []}],
        )
        result = self.service._process_crew_setup(setup, allowed_tools(), tool_id_map())
        assert result["agents"][0]["tools"] == ["id-a"]

    def test_task_all_tools_allowed_no_removal_log(self):
        setup = minimal_setup(
            tasks=[{"name": "T", "agent": "A", "tools": ["ToolA"]}],
        )
        result = self.service._process_crew_setup(setup, allowed_tools(), tool_id_map())
        assert result["tasks"][0]["tools"] == ["id-a"]

    def test_task_with_assigned_agent_not_in_task_sets_assigned_agent(self):
        """First loop: task has 'agent' but not 'assigned_agent' -> assigned_agent is set."""
        setup = minimal_setup(
            tasks=[{"name": "T", "agent": "A", "tools": []}],
        )
        result = self.service._process_crew_setup(setup, allowed_tools(), tool_id_map())
        assert result["tasks"][0]["assigned_agent"] == "A"

    def test_task_with_both_agent_and_assigned_agent(self):
        """First loop: task has both 'agent' and 'assigned_agent' -> assigned_agent not overwritten."""
        setup = minimal_setup(
            tasks=[{"name": "T", "agent": "A", "assigned_agent": "B", "tools": []}],
        )
        result = self.service._process_crew_setup(setup, allowed_tools(), tool_id_map())
        # The first loop sets task['agent'] = 'A' and doesn't overwrite assigned_agent since it exists
        # The final loop sets both to 'A' (because agent='A')
        assert result["tasks"][0]["agent"] == "A"

    # --- disable_memory ---
    def test_disable_memory_sets_memory_false_on_all_agents(self):
        """disable_memory=True sets memory=False on every agent."""
        setup = minimal_setup(
            agents=[
                {"name": "A1", "role": "r", "goal": "g", "backstory": "b", "tools": []},
                {"name": "A2", "role": "r", "goal": "g", "backstory": "b", "tools": []},
            ],
            tasks=[
                {"name": "T1", "agent": "A1", "tools": []},
                {"name": "T2", "agent": "A2", "tools": []},
            ],
        )
        result = self.service._process_crew_setup(
            setup, allowed_tools(), tool_id_map(), disable_memory=True
        )
        assert all(agent["memory"] is False for agent in result["agents"])

    def test_disable_memory_default_does_not_add_memory(self):
        """Default (disable_memory=False) does NOT add a memory key to agents."""
        setup = minimal_setup(
            agents=[
                {"name": "A1", "role": "r", "goal": "g", "backstory": "b", "tools": []}
            ],
            tasks=[{"name": "T1", "agent": "A1", "tools": []}],
        )
        result = self.service._process_crew_setup(setup, allowed_tools(), tool_id_map())
        for agent in result["agents"]:
            assert "memory" not in agent
