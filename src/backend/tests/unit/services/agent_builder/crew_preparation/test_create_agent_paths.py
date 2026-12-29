"""CrewPreparation._create_agents: success, reasoning, failures and MCP servers taken from tasks."""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.services.agent_builder.crew_preparation import CrewPreparation


class TestCreateAgents:
    @pytest.mark.asyncio
    async def test_creates_agents_successfully(self):
        config = {
            "agents": [{"role": "R", "goal": "G", "backstory": "B", "name": "ag1"}],
            "tasks": [],
            "group_id": "grp-1",
        }
        cp = CrewPreparation(config=config)

        mock_agent = MagicMock()
        with (
            patch("src.services.tools.mcp_integration.MCPIntegration") as mock_mcp,
            patch(
                "src.services.agent_builder.crew_preparation.create_agent",
                new_callable=AsyncMock,
            ) as mock_ca,
            patch.object(
                cp, "_lookup_kasal_agent_uuid_via_service", new_callable=AsyncMock
            ) as mock_lookup,
        ):

            mock_mcp.collect_agent_mcp_requirements = AsyncMock(return_value={})
            mock_ca.return_value = mock_agent
            mock_lookup.return_value = None

            result = await cp._create_agents()

        assert result is True
        assert "ag1" in cp.agents

    @pytest.mark.asyncio
    async def test_create_agents_propagates_reasoning_from_crew_config(self):
        config = {
            "agents": [{"role": "R", "goal": "G", "backstory": "B", "name": "ag1"}],
            "tasks": [],
            "group_id": "grp-1",
            "crew": {"reasoning": True, "max_reasoning_attempts": 5},
        }
        cp = CrewPreparation(config=config)

        mock_agent = MagicMock()
        with (
            patch("src.services.tools.mcp_integration.MCPIntegration") as mock_mcp,
            patch(
                "src.services.agent_builder.crew_preparation.create_agent",
                new_callable=AsyncMock,
            ) as mock_ca,
            patch.object(
                cp, "_lookup_kasal_agent_uuid_via_service", new_callable=AsyncMock
            ) as mock_lookup,
        ):

            mock_mcp.collect_agent_mcp_requirements = AsyncMock(return_value={})
            mock_ca.return_value = mock_agent
            mock_lookup.return_value = None

            result = await cp._create_agents()

        assert result is True
        # Verify reasoning was propagated into agent_config
        call_kwargs = mock_ca.call_args[1]
        assert call_kwargs.get("agent_config", {}).get("reasoning") is True

    @pytest.mark.asyncio
    async def test_create_agents_agent_none_returns_false(self):
        config = {
            "agents": [{"role": "R", "goal": "G", "backstory": "B", "name": "ag1"}],
            "tasks": [],
            "group_id": "grp-1",
        }
        cp = CrewPreparation(config=config)

        with (
            patch("src.services.tools.mcp_integration.MCPIntegration") as mock_mcp,
            patch(
                "src.services.agent_builder.crew_preparation.create_agent",
                new_callable=AsyncMock,
            ) as mock_ca,
            patch.object(
                cp, "_lookup_kasal_agent_uuid_via_service", new_callable=AsyncMock
            ) as mock_lookup,
        ):

            mock_mcp.collect_agent_mcp_requirements = AsyncMock(return_value={})
            mock_ca.return_value = None  # Agent creation failed
            mock_lookup.return_value = None

            result = await cp._create_agents()

        assert result is False

    @pytest.mark.asyncio
    async def test_create_agents_exception_returns_false(self):
        config = {
            "agents": [{"role": "R", "goal": "G", "backstory": "B", "name": "ag1"}],
            "tasks": [],
            "group_id": "grp-1",
        }
        cp = CrewPreparation(config=config)

        with (
            patch("src.services.tools.mcp_integration.MCPIntegration") as mock_mcp,
            patch(
                "src.services.agent_builder.crew_preparation.create_agent",
                new_callable=AsyncMock,
            ) as mock_ca,
            patch.object(
                cp, "_lookup_kasal_agent_uuid_via_service", new_callable=AsyncMock
            ) as mock_lookup,
        ):

            mock_mcp.collect_agent_mcp_requirements = AsyncMock(return_value={})
            mock_ca.side_effect = Exception("agent creation error")
            mock_lookup.return_value = None

            result = await cp._create_agents()

        assert result is False

    @pytest.mark.asyncio
    async def test_create_agents_adds_mcp_servers_from_tasks(self):
        config = {
            "agents": [{"role": "R", "goal": "G", "backstory": "B", "name": "ag1"}],
            "tasks": [],
            "group_id": "grp-1",
        }
        cp = CrewPreparation(config=config)

        mock_agent = MagicMock()
        mcp_requirements = {"ag1": [{"name": "server1", "url": "http://server1"}]}

        with (
            patch("src.services.tools.mcp_integration.MCPIntegration") as mock_mcp,
            patch(
                "src.services.agent_builder.crew_preparation.create_agent",
                new_callable=AsyncMock,
            ) as mock_ca,
            patch.object(
                cp, "_lookup_kasal_agent_uuid_via_service", new_callable=AsyncMock
            ) as mock_lookup,
        ):

            mock_mcp.collect_agent_mcp_requirements = AsyncMock(
                return_value=mcp_requirements
            )
            mock_ca.return_value = mock_agent
            mock_lookup.return_value = None

            result = await cp._create_agents()

        assert result is True
        # Verify MCP servers were added to agent config
        call_kwargs = mock_ca.call_args[1]
        agent_config = call_kwargs.get("agent_config", {})
        assert "tool_configs" in agent_config
        assert "MCP_SERVERS" in agent_config["tool_configs"]
