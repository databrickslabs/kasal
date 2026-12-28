"""CrewPreparation agent creation: reasoning, MCP requirements, and agent/task tool dedupe."""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.services.agent_builder.crew_preparation import CrewPreparation

from .support import CrewPreparationCase


class TestCreateAgents(CrewPreparationCase):
    """CrewPreparation._create_agents, including crew-level reasoning reaching the agents."""

    @pytest.mark.asyncio
    async def test_create_agents_success(self, crew_preparation):
        """Test successful agent creation."""
        mock_agent1 = MagicMock()
        mock_agent2 = MagicMock()

        with patch(
            "src.services.agent_builder.crew_preparation.create_agent",
            side_effect=[mock_agent1, mock_agent2],
        ) as mock_create:
            result = await crew_preparation._create_agents()

            assert result is True
            assert len(crew_preparation.agents) == 2
            assert crew_preparation.agents["researcher"] == mock_agent1
            assert crew_preparation.agents["writer"] == mock_agent2

            # Verify create_agent was called correctly
            assert mock_create.call_count == 2
            call_kwargs_list = [c.kwargs for c in mock_create.call_args_list]
            researcher_call = next(
                ck for ck in call_kwargs_list if ck.get("agent_key") == "researcher"
            )
            assert (
                researcher_call["agent_config"] == crew_preparation.config["agents"][0]
            )
            assert researcher_call["tool_service"] is crew_preparation.tool_service
            assert researcher_call["tool_factory"] is crew_preparation.tool_factory
            assert researcher_call["config"] is crew_preparation.config
            assert (
                "agent_id" in researcher_call
            )  # modern implementation passes resolved agent_id

    @pytest.mark.asyncio
    async def test_create_agents_with_fallback_names(self, crew_preparation):
        """Test agent creation with fallback naming."""
        # Modify config to test fallback naming
        crew_preparation.config["agents"] = [
            {
                "role": "Analyst",
                "goal": "Analyze data",
                "backstory": "Expert analyst",
            },  # No name, should use role
            {
                "role": "Worker",
                "goal": "Do work",
                "backstory": "Hard worker",
            },  # No name or role, should use agent_1
        ]

        mock_agent1 = MagicMock()
        mock_agent2 = MagicMock()

        with patch(
            "src.services.agent_builder.crew_preparation.create_agent",
            side_effect=[mock_agent1, mock_agent2],
        ):
            result = await crew_preparation._create_agents()

            assert result is True
            assert "Analyst" in crew_preparation.agents
            assert "Worker" in crew_preparation.agents

    @pytest.mark.asyncio
    async def test_create_agents_creation_failure(self, crew_preparation):
        """Test agent creation when create_agent returns None."""
        with patch(
            "src.services.agent_builder.crew_preparation.create_agent",
            return_value=None,
        ):
            result = await crew_preparation._create_agents()
            assert result is False

    @pytest.mark.asyncio
    async def test_create_agents_exception_handling(self, crew_preparation):
        """Test agent creation handles exceptions."""
        with (
            patch(
                "src.services.agent_builder.crew_preparation.create_agent",
                side_effect=Exception("Test error"),
            ),
            patch(
                "src.services.agent_builder.crew_preparation.handle_crew_error"
            ) as mock_handle_error,
        ):

            result = await crew_preparation._create_agents()
            assert result is False
            mock_handle_error.assert_called_once()

    @pytest.mark.asyncio
    async def test_crew_level_reasoning_config_propagated_to_agents(
        self, crew_preparation
    ):
        """Crew-level reasoning + reasoning_config must be fanned out to each agent's
        config so the shared builder can apply the model's native reasoning budget
        to each agent's own LLM."""
        crew_preparation.config["crew"]["reasoning"] = True
        crew_preparation.config["crew"]["reasoning_config"] = {
            "reasoning_effort": "low",
            "max_steps": 3,
            "max_replans": 0,
        }
        with patch(
            "src.services.agent_builder.crew_preparation.create_agent",
            side_effect=[MagicMock(), MagicMock()],
        ) as mock_create:
            result = await crew_preparation._create_agents()

            assert result is True
            for ck in (c.kwargs for c in mock_create.call_args_list):
                cfg = ck["agent_config"]
                assert cfg["reasoning"] is True
                assert cfg["reasoning_config"] == {
                    "reasoning_effort": "low",
                    "max_steps": 3,
                    "max_replans": 0,
                }

    @pytest.mark.asyncio
    async def test_no_reasoning_config_when_crew_has_none(self, crew_preparation):
        """Without a crew-level reasoning_config, none is injected onto agents."""
        crew_preparation.config["crew"]["reasoning"] = False
        with patch(
            "src.services.agent_builder.crew_preparation.create_agent",
            side_effect=[MagicMock(), MagicMock()],
        ) as mock_create:
            await crew_preparation._create_agents()
            for ck in (c.kwargs for c in mock_create.call_args_list):
                assert "reasoning_config" not in ck["agent_config"]

    @pytest.mark.asyncio
    async def test_reasoning_propagated_to_agents(self, crew_preparation):
        """Crew-level reasoning is fanned out to each agent's config so the shared
        builder can put the model's native reasoning budget on the agent's LLM.

        The legacy CrewAI replan cap (max_reasoning_attempts) is NO LONGER
        propagated — there is no refine loop to bound.
        """
        crew_preparation.config["crew"]["reasoning"] = True
        crew_preparation.config["crew"]["max_reasoning_attempts"] = 3

        mock_agent1 = MagicMock()
        mock_agent2 = MagicMock()

        with patch(
            "src.services.agent_builder.crew_preparation.create_agent",
            side_effect=[mock_agent1, mock_agent2],
        ) as mock_create:
            result = await crew_preparation._create_agents()

            assert result is True
            assert len(crew_preparation.agents) == 2

            for call in mock_create.call_args_list:
                agent_config = call.kwargs["agent_config"]
                assert agent_config.get("reasoning") is True
                assert "max_reasoning_attempts" not in agent_config


class TestCreateAgentsMCPRequirements:
    """Test suite for MCP server requirements resolution in _create_agents."""

    @pytest.fixture
    def sample_config(self):
        """Sample crew configuration with a single agent."""
        return {
            "agents": [
                {
                    "id": "agent_agent-config-id-1234",
                    "name": "researcher",
                    "role": "Senior Research Analyst",
                    "goal": "Research AI trends",
                    "backstory": "Expert AI researcher",
                    "tools": [],
                    "verbose": True,
                }
            ],
            "tasks": [
                {
                    "id": "task1",
                    "name": "task1",
                    "description": "Do research",
                    "agent": "researcher",
                    "expected_output": "Report",
                }
            ],
            "crew": {
                "process": "sequential",
                "verbose": True,
                "memory": False,
                "planning": False,
                "reasoning": False,
            },
            "model": "gpt-4",
        }

    @pytest.fixture
    def mock_tool_service(self):
        tool_service = MagicMock()
        tool_service.get_tool = AsyncMock()
        return tool_service

    @pytest.fixture
    def mock_tool_factory(self):
        tool_factory = MagicMock()
        tool_factory.create_tool = AsyncMock()
        return tool_factory

    @pytest.fixture
    def crew_prep(self, sample_config, mock_tool_service, mock_tool_factory):
        return CrewPreparation(sample_config, mock_tool_service, mock_tool_factory)

    # -- helpers used across all MCP tests --
    def _common_patches(self, mcp_requirements, kasal_uuid=None):
        """Return a combined context-manager that patches MCPIntegration, agent UUID lookup and create_agent."""
        mock_agent = MagicMock()
        return (
            patch(
                "src.services.tools.mcp_integration.MCPIntegration.collect_agent_mcp_requirements",
                new_callable=AsyncMock,
                return_value=mcp_requirements,
            ),
            patch.object(
                CrewPreparation,
                "_lookup_kasal_agent_uuid_via_service",
                new_callable=AsyncMock,
                return_value=kasal_uuid,
            ),
            patch(
                "src.services.agent_builder.crew_preparation.create_agent",
                new_callable=AsyncMock,
                return_value=mock_agent,
            ),
        )

    @pytest.mark.asyncio
    async def test_mcp_found_via_agent_id_kasal_uuid(self, crew_prep):
        """MCP requirements found via the Kasal UUID (agent_id) -- first lookup key."""
        kasal_uuid = "kasal-uuid-aaaa-bbbb"
        mcp_servers = [{"name": "server_a", "url": "https://example.com/a"}]
        mcp_requirements = {kasal_uuid: mcp_servers}

        p1, p2, p3 = self._common_patches(mcp_requirements, kasal_uuid=kasal_uuid)
        with p1, p2, p3:
            result = await crew_prep._create_agents()

        assert result is True
        agent_config = crew_prep.config["agents"][0]
        assert agent_config["tool_configs"]["MCP_SERVERS"]["servers"] == mcp_servers

    @pytest.mark.asyncio
    async def test_mcp_found_via_config_agent_id_fallback(self, crew_prep):
        """MCP requirements found via config_agent_id -- second lookup key."""
        config_agent_id = "agent_agent-config-id-1234"
        mcp_servers = [{"name": "server_b", "url": "https://example.com/b"}]
        # Only keyed by config_agent_id, not kasal_uuid
        mcp_requirements = {config_agent_id: mcp_servers}

        # kasal_uuid resolves to something different so first .get() returns []
        p1, p2, p3 = self._common_patches(mcp_requirements, kasal_uuid="different-uuid")
        with p1, p2, p3:
            result = await crew_prep._create_agents()

        assert result is True
        agent_config = crew_prep.config["agents"][0]
        assert agent_config["tool_configs"]["MCP_SERVERS"]["servers"] == mcp_servers

    @pytest.mark.asyncio
    async def test_mcp_found_via_agent_name_fallback(self, crew_prep):
        """MCP requirements found via agent_name -- third lookup key."""
        mcp_servers = [{"name": "server_c", "url": "https://example.com/c"}]
        # Only keyed by agent_name "researcher"
        mcp_requirements = {"researcher": mcp_servers}

        p1, p2, p3 = self._common_patches(mcp_requirements, kasal_uuid="different-uuid")
        with p1, p2, p3:
            result = await crew_prep._create_agents()

        assert result is True
        agent_config = crew_prep.config["agents"][0]
        assert agent_config["tool_configs"]["MCP_SERVERS"]["servers"] == mcp_servers

    @pytest.mark.asyncio
    async def test_mcp_no_requirements_found(self, crew_prep):
        """No MCP requirements match any key -- tool_configs should not have MCP_SERVERS."""
        mcp_requirements = {"unrelated_agent": [{"name": "srv"}]}

        p1, p2, p3 = self._common_patches(mcp_requirements, kasal_uuid="different-uuid")
        with p1, p2, p3:
            result = await crew_prep._create_agents()

        assert result is True
        agent_config = crew_prep.config["agents"][0]
        # MCP_SERVERS should not be present
        tool_configs = agent_config.get("tool_configs", {})
        assert "MCP_SERVERS" not in tool_configs

    @pytest.mark.asyncio
    async def test_mcp_servers_stored_in_tool_configs(self, crew_prep):
        """Verify MCP servers end up under agent_config['tool_configs']['MCP_SERVERS']."""
        kasal_uuid = "kasal-uuid-1111"
        mcp_servers = [
            {"name": "s1", "url": "https://example.com/s1"},
            {"name": "s2", "url": "https://example.com/s2"},
        ]
        mcp_requirements = {kasal_uuid: mcp_servers}

        p1, p2, p3 = self._common_patches(mcp_requirements, kasal_uuid=kasal_uuid)
        with p1, p2, p3:
            result = await crew_prep._create_agents()

        assert result is True
        agent_config = crew_prep.config["agents"][0]
        assert "tool_configs" in agent_config
        assert "MCP_SERVERS" in agent_config["tool_configs"]
        assert agent_config["tool_configs"]["MCP_SERVERS"] == {"servers": mcp_servers}


class TestDedupeAgentTaskTools:
    """Tests for _dedupe_agent_task_tools — the agent∩task duplicate-tool fix."""

    def _prep(self, config):
        return CrewPreparation(config, MagicMock(), MagicMock())

    def test_removes_tool_present_on_both_agent_and_task(self):
        """A tool on BOTH the agent and its task is dropped from the agent."""
        config = {
            "agents": [
                {
                    "id": "a1",
                    "name": "pcg-agent",
                    "role": "Specialist",
                    "tools": ["90"],
                },
            ],
            "tasks": [
                {
                    "id": "t1",
                    "name": "t1",
                    "agent": "pcg-agent",
                    "tools": ["90"],
                    "tool_configs": {
                        "Pipeline Config Generator": {"workspace_id": "ws"}
                    },
                },
            ],
        }
        prep = self._prep(config)
        prep._dedupe_agent_task_tools()
        assert config["agents"][0]["tools"] == []
        # Task keeps its tool + config untouched.
        assert config["tasks"][0]["tools"] == ["90"]
        assert (
            config["tasks"][0]["tool_configs"]["Pipeline Config Generator"][
                "workspace_id"
            ]
            == "ws"
        )

    def test_keeps_agent_only_tool(self):
        """An agent tool NOT on any of its tasks is preserved."""
        config = {
            "agents": [
                {"id": "a1", "name": "agent", "role": "R", "tools": ["search_tool"]},
            ],
            "tasks": [
                {"id": "t1", "name": "t1", "agent": "agent", "tools": []},
            ],
        }
        prep = self._prep(config)
        prep._dedupe_agent_task_tools()
        assert config["agents"][0]["tools"] == ["search_tool"]

    def test_partial_overlap_only_removes_duplicate(self):
        """Only the overlapping tool is removed; agent-only tools stay."""
        config = {
            "agents": [
                {
                    "id": "a1",
                    "name": "agent",
                    "role": "R",
                    "tools": ["90", "extra_tool"],
                },
            ],
            "tasks": [
                {"id": "t1", "name": "t1", "agent": "agent", "tools": ["90"]},
            ],
        }
        prep = self._prep(config)
        prep._dedupe_agent_task_tools()
        assert config["agents"][0]["tools"] == ["extra_tool"]

    def test_int_and_string_ids_compared_equal(self):
        """Config mixes int and str ids — 90 (int) on task removes '90' (str) on agent."""
        config = {
            "agents": [
                {"id": "a1", "name": "agent", "role": "R", "tools": ["90"]},
            ],
            "tasks": [
                {"id": "t1", "name": "t1", "agent": "agent", "tools": [90]},
            ],
        }
        prep = self._prep(config)
        prep._dedupe_agent_task_tools()
        assert config["agents"][0]["tools"] == []

    def test_agent_referenced_by_role(self):
        """Task references the agent by role, not name — still de-duped."""
        config = {
            "agents": [
                {
                    "id": "a1",
                    "name": "agent",
                    "role": "Pipeline Specialist",
                    "tools": ["90"],
                },
            ],
            "tasks": [
                {
                    "id": "t1",
                    "name": "t1",
                    "agent": "Pipeline Specialist",
                    "tools": ["90"],
                },
            ],
        }
        prep = self._prep(config)
        prep._dedupe_agent_task_tools()
        assert config["agents"][0]["tools"] == []

    def test_tool_on_different_agents_task_not_removed(self):
        """A task belonging to ANOTHER agent must not strip this agent's tool."""
        config = {
            "agents": [
                {"id": "a1", "name": "agent1", "role": "R1", "tools": ["90"]},
                {"id": "a2", "name": "agent2", "role": "R2", "tools": ["other"]},
            ],
            "tasks": [
                {"id": "t2", "name": "t2", "agent": "agent2", "tools": ["90"]},
            ],
        }
        prep = self._prep(config)
        prep._dedupe_agent_task_tools()
        # agent1's tool "90" stays — the task carrying "90" belongs to agent2.
        assert config["agents"][0]["tools"] == ["90"]

    def test_no_tasks_is_noop(self):
        config = {
            "agents": [{"id": "a1", "name": "a", "role": "R", "tools": ["90"]}],
            "tasks": [],
        }
        prep = self._prep(config)
        prep._dedupe_agent_task_tools()
        assert config["agents"][0]["tools"] == ["90"]

    def test_no_agents_is_noop(self):
        config = {
            "agents": [],
            "tasks": [{"id": "t", "name": "t", "agent": "x", "tools": ["90"]}],
        }
        prep = self._prep(config)
        prep._dedupe_agent_task_tools()  # must not raise

    def test_inheriting_task_preserves_agent_tool(self):
        """An agent with a tool-less task (relies on inheritance) is NOT stripped,
        even if another of its tasks lists the same tool — behavior-preserving."""
        config = {
            "agents": [
                {"id": "a1", "name": "agent", "role": "R", "tools": ["90"]},
            ],
            "tasks": [
                # This task lists the tool...
                {"id": "t1", "name": "t1", "agent": "agent", "tools": ["90"]},
                # ...but this one relies on inheriting the agent's tool.
                {"id": "t2", "name": "t2", "agent": "agent", "tools": []},
            ],
        }
        prep = CrewPreparation(config, MagicMock(), MagicMock())
        prep._dedupe_agent_task_tools()
        # Agent keeps its tool so the inheriting task t2 still gets it.
        assert config["agents"][0]["tools"] == ["90"]
