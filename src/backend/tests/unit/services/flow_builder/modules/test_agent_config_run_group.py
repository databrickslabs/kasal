"""A flow agent's tools are built for the run's teamspace, never ``"default"``.

``configure_agent_and_tools`` used to fall back to group ``"default"`` when the
run's context named none, so the agent's tools were built and authenticated
for no workspace at all. It now builds under the run's group id and raises
``RunTenantError`` when there is none, before anything is built.
"""

from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.services.execution.run_tenant import RunTenantError
from src.services.flow_builder.modules.agent_adapter import AgentConfig
from src.utils.user_context import GroupContext

_ADAPTER = "src.services.flow_builder.modules.agent_adapter"
_BUILD = "src.services.execution.kernel.agent_tools.build_agent_with_tools"


def _agent_data() -> MagicMock:
    agent = MagicMock()
    agent.name = "Analyst"
    agent.role = "Data Analyst"
    agent.goal = "Analyze data"
    agent.backstory = "An analyst"
    agent.tools = ["tool-1"]
    agent.tool_configs = {"tool-1": {"limit": 5}}
    agent.memory = True
    return agent


@asynccontextmanager
async def _session():
    yield MagicMock()


@pytest.fixture
def factory():
    """ToolFactory and its API-key session, with no database behind them."""
    with (
        patch(f"{_ADAPTER}.ToolFactory") as factory_cls,
        patch("src.db.session.routed_scoped_session", _session),
        patch("src.services.settings.api_keys.ApiKeysService") as keys_cls,
    ):
        factory_cls.create = AsyncMock(return_value=MagicMock())
        yield SimpleNamespace(cls=factory_cls, keys=keys_cls)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "group_context",
    [
        pytest.param(None, id="no-context"),
        pytest.param(GroupContext(group_ids=[]), id="no-group-ids"),
        pytest.param(SimpleNamespace(primary_group_id=None), id="no-group-id"),
    ],
)
async def test_a_run_with_no_teamspace_stops_before_any_tool_is_built(
    factory, group_context
):
    with patch(_BUILD, new_callable=AsyncMock) as build:
        with pytest.raises(RunTenantError):
            await AgentConfig.configure_agent_and_tools(
                _agent_data(), group_context=group_context
            )

    build.assert_not_awaited()
    factory.cls.create.assert_not_awaited()


@pytest.mark.asyncio
async def test_tools_and_mcp_are_built_for_the_runs_teamspace(factory):
    agent = MagicMock()
    with patch(_BUILD, new_callable=AsyncMock, return_value=agent) as build:
        result = await AgentConfig.configure_agent_and_tools(
            _agent_data(), group_context=GroupContext(group_ids=["team-a"])
        )

    assert result is agent
    kwargs = build.await_args.kwargs
    assert kwargs["group_id"] == "team-a"
    assert kwargs["mcp_config"]["group_id"] == "team-a"
    assert factory.cls.create.await_args.kwargs["config"] == {"group_id": "team-a"}
    assert factory.keys.call_args.kwargs["group_id"] == "team-a"
