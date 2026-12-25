"""Pins the behaviour the agent/task and enabled/explicit paths now share.

``create_mcp_tools_for_agent`` and ``create_mcp_tools_for_task`` were two
copies of one body, as were the two server-merging loops of
``resolve_effective_mcp_servers``; these tests hold each copy's contract.
"""

from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest

from src.services.tools.mcp_integration import MCPIntegration


class _Server:
    def __init__(self, **payload):
        self._payload = payload

    def model_dump(self):
        return dict(self._payload)


def _service(enabled=(), explicit=()):
    service = SimpleNamespace()
    service.get_enabled_servers = AsyncMock(
        return_value=SimpleNamespace(servers=list(enabled))
    )
    service.get_servers_by_names_group_aware = AsyncMock(return_value=list(explicit))
    return service


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "create,key,context_key",
    [
        (MCPIntegration.create_mcp_tools_for_agent, "researcher", "researcher"),
        (MCPIntegration.create_mcp_tools_for_task, "t1", "task_t1"),
    ],
)
async def test_owner_paths_pass_their_context_key_and_credentials(
    create, key, context_key
):
    servers = [{"name": "s1"}, {"name": "s2"}]
    with (
        patch.object(
            MCPIntegration,
            "resolve_effective_mcp_servers",
            new=AsyncMock(return_value=servers),
        ) as resolve,
        patch.object(
            MCPIntegration,
            "_create_tools_for_server",
            new=AsyncMock(side_effect=[["a"], ["b"]]),
        ) as per_server,
    ):
        tools = await create(
            {"tool_configs": {"MCP_SERVERS": {"servers": ["s1", " s2 "]}}},
            key,
            "svc",
            {"group_id": "g1", "user_token": "tok"},
        )

    assert tools == ["a", "b"]
    assert resolve.await_args.args[0] == ["s1", "s2"]
    assert resolve.await_args.kwargs == {"include_global": False, "group_id": "g1"}
    for call, server in zip(per_server.await_args_list, servers):
        assert call.args == (server, context_key, "svc")
        assert call.kwargs == {"user_token": "tok", "group_id": "g1"}


@pytest.mark.asyncio
async def test_one_failing_server_does_not_drop_the_others():
    with (
        patch.object(
            MCPIntegration,
            "resolve_effective_mcp_servers",
            new=AsyncMock(return_value=[{"name": "bad"}, {"name": "good"}]),
        ),
        patch.object(
            MCPIntegration,
            "_create_tools_for_server",
            new=AsyncMock(side_effect=[RuntimeError("boom"), ["ok"]]),
        ),
    ):
        tools = await MCPIntegration.create_mcp_tools_for_task(
            {"tool_configs": {"MCP_SERVERS": ["bad", "good"]}}, "t", "svc", None
        )
    assert tools == ["ok"]


@pytest.mark.asyncio
async def test_a_broken_owner_config_yields_no_tools():
    assert await MCPIntegration.create_mcp_tools_for_agent(None, "a", "svc") == []


@pytest.mark.asyncio
async def test_a_group_scoped_server_replaces_the_base_one_of_the_same_name():
    base = _Server(name="genie", group_id=None, server_url="https://example.com/a")
    scoped = _Server(name="genie", group_id="g1", server_url="https://example.com/b")
    other_group = _Server(
        name="genie", group_id="g2", server_url="https://example.com/c"
    )
    service = _service(enabled=[base, other_group], explicit=[scoped])

    servers = await MCPIntegration.resolve_effective_mcp_servers(
        ["genie"], service, include_global=True, group_id="g1"
    )

    assert servers == [scoped.model_dump()]
    service.get_enabled_servers.assert_awaited_once_with(["g1"])


@pytest.mark.asyncio
async def test_the_first_server_of_a_name_wins_otherwise():
    first = _Server(name="s", group_id="g1", server_url="https://example.com/1")
    second = _Server(name="s", group_id="g1", server_url="https://example.com/2")
    unnamed = _Server(group_id="g1")
    service = _service(explicit=[first, unnamed, second])

    servers = await MCPIntegration.resolve_effective_mcp_servers(
        ["s"], service, include_global=False, group_id="g1"
    )

    assert servers == [first.model_dump()]
    service.get_enabled_servers.assert_not_called()


@pytest.mark.asyncio
async def test_task_requirements_are_collected_per_agent_without_duplicates():
    config = {
        "agents": [{"id": "a1", "name": "Researcher", "role": "research"}],
        "tasks": [
            {"agent": "Researcher", "tool_configs": {"MCP_SERVERS": ["x", "y", "x"]}},
            {"agent": "research", "tool_configs": {"MCP_SERVERS": ["y", "z"]}},
            {"tool_configs": {"MCP_SERVERS": ["orphan"]}},
            {"agent": "a1", "tool_configs": {}},
        ],
    }
    assert await MCPIntegration.collect_agent_mcp_requirements(config) == {
        "a1": ["x", "y", "z"]
    }
