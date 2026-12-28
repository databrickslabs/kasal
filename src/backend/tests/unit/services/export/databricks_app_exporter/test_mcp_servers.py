"""DatabricksAppExporter: MCP servers in the export and their per-agent scoping."""

import pytest
import yaml

from .support import exported_files


class TestExportedMCPServers:
    """MCP servers in the export: their paths, transports, tokens and dependency."""

    @pytest.mark.asyncio
    async def test_mcp_servers_rendered_as_relative_path_with_transport(
        self, exporter, crew_data
    ):
        agent = exported_files(await exporter.export(crew_data, {}))[
            "agent_server/agent.py"
        ]
        # Databricks-managed MCP keeps the host-relative path AND is pinned to
        # streamable-http (else the adapter defaults to SSE and times out).
        assert '("genie space", "/api/2.0/mcp/genie/01ef", "streamable-http")' in agent

    @pytest.mark.asyncio
    async def test_third_party_mcp_transport_and_token_env(self, exporter, crew_data):
        crew = dict(crew_data)
        crew["mcp_servers"] = [
            {
                "name": "Acme Tools",
                "server_url": "https://acme.example.com/sse",
                "server_type": "sse",
            }
        ]
        files = exported_files(await exporter.export(crew, {}))
        agent = files["agent_server/agent.py"]
        # Third-party server keeps its configured transport and full URL.
        assert '("Acme Tools", "https://acme.example.com/sse", "sse")' in agent
        # Its bearer comes from a per-server env var (never the Databricks token).
        assert "ACME_TOOLS_MCP_TOKEN" in files[".env.example"]

    @pytest.mark.asyncio
    async def test_mcp_setup_is_best_effort(self, exporter, crew_data):
        """MCP wiring is wrapped so a missing package / bad server doesn't 500."""
        agent = exported_files(await exporter.export(crew_data, {}))[
            "agent_server/agent.py"
        ]
        assert "MCPServerAdapter" in agent
        assert "running crew without MCP" in agent  # the fallback log
        # The adapter use sits inside a try/except in _run_crew.
        start = agent.index("def _run_crew")
        run_crew = agent[start : agent.index("def _conversation_model")]
        assert "try:" in run_crew and "except Exception" in run_crew

    @pytest.mark.asyncio
    async def test_mcp_package_dep_added_when_mcp_servers(self, exporter, crew_data):
        """When MCP servers are configured, `mcp` is a dependency so the app can
        connect to them; when none are, it is not shipped at all."""
        with_mcp = exported_files(await exporter.export(crew_data, {}))[
            "pyproject.toml"
        ]
        assert "mcp>=" in with_mcp
        # mcpadapt existed ONLY because crewai_tools' MCPServerAdapter imported
        # mcpadapt.core. The app now uses the mcp SDK directly, so shipping it
        # would be a dependency nothing imports.
        assert "mcpadapt" not in with_mcp

        no_mcp_crew = dict(crew_data, mcp_servers=[])
        without = exported_files(await exporter.export(no_mcp_crew, {}))[
            "pyproject.toml"
        ]
        assert "mcp>=" not in without


class TestDatabricksAppPerAgentMCP:
    """Per-agent MCP scoping: only agents that reference a server get its tools."""

    @staticmethod
    def _scoped_crew():
        return {
            "id": "m1",
            "name": "Scoped Crew",
            "agents": [
                {
                    "id": "a1",
                    "name": "Searcher",
                    "role": "r",
                    "goal": "g",
                    "backstory": "b",
                    "llm": "databricks-llama-4-maverick",
                    "tools": [],
                    "mcp_servers": ["genie space"],
                },
                {
                    "id": "a2",
                    "name": "Writer",
                    "role": "r",
                    "goal": "g",
                    "backstory": "b",
                    "llm": "databricks-llama-4-maverick",
                    "tools": [],
                    "mcp_servers": [],
                },
            ],
            "tasks": [
                {
                    "id": "t1",
                    "name": "Find",
                    "description": "Find things.",
                    "expected_output": "o",
                    "agent_id": "a1",
                    "tools": [],
                }
            ],
            "mcp_servers": [
                {
                    "name": "genie space",
                    "server_url": "https://workspace.example.com/api/2.0/mcp/genie/01ef",
                    "server_type": "streamable",
                }
            ],
        }

    @pytest.mark.asyncio
    async def test_per_agent_mcp_in_agents_yaml(self, exporter):
        files = exported_files(await exporter.export(self._scoped_crew(), {}))
        agents_cfg = yaml.safe_load(files["config/agents.yaml"])
        # Only the searcher is scoped to the server; the writer gets none.
        assert agents_cfg["searcher"]["mcp_servers"] == ["genie space"]
        assert agents_cfg["writer"]["mcp_servers"] == []

    @pytest.mark.asyncio
    async def test_runtime_filters_mcp_per_agent(self, exporter):
        agent = exported_files(await exporter.export(self._scoped_crew(), {}))[
            "agent_server/agent.py"
        ]
        # Each agent gets ONLY its configured servers; absent key = legacy all.
        assert 'allowed = cfg.get("mcp_servers")' in agent
        assert "if allowed is None:" in agent
        assert (
            "agent_mcp = [t for s in allowed for t in mcp_by_server.get(s, [])]"
            in agent
        )
