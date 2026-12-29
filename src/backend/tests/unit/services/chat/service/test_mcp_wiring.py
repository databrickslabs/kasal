"""Genie MCP fixups and OBO token threading in the chat agent's MCP configs."""

from src.services.chat.service import LightAgentService

from .light_agent_support import agent_with_tools, genie_mcp_tool, genie_tool_stub


def test_genie_fixups_bridge_space_id_to_genie_tool():
    """A picked Genie MCP server hands its space id to a co-assigned GenieTool. No
    output formatting is injected — the answer renders via the shared A2UI composer."""
    genie_tool = genie_tool_stub()
    agent = agent_with_tools([genie_mcp_tool("01efspace"), genie_tool])

    LightAgentService._apply_genie_mcp_fixups(agent)

    assert genie_tool._space_id == "01efspace"  # bridged from the MCP server URL


def test_genie_fixups_noop_without_genie_mcp():
    """No Genie MCP server attached → no space id set."""
    genie_tool = genie_tool_stub()
    agent = agent_with_tools([genie_tool])

    LightAgentService._apply_genie_mcp_fixups(agent)

    assert genie_tool._space_id is None


def test_genie_fixups_handle_no_tools():
    """An agent with no tools is safe (catalog agents)."""
    agent = agent_with_tools([])
    assert LightAgentService._apply_genie_mcp_fixups(agent) is None


def test_build_mcp_configs_threads_obo_token():
    """With a user OBO token, both configs carry it so managed MCP (Genie) auths
    on behalf of the user, not the app SPN."""
    spec = {"role": "Assistant", "tool_configs": {"MCP_SERVERS": {"servers": ["g"]}}}
    mcp_config, call_config = LightAgentService._build_mcp_configs(
        spec, "grp-1", "USER_OBO_TOKEN"
    )
    assert mcp_config["group_id"] == "grp-1"
    assert mcp_config["user_token"] == "USER_OBO_TOKEN"
    assert call_config == {"group_id": "grp-1", "user_token": "USER_OBO_TOKEN"}
    # agent_spec is copied, not mutated.
    assert "user_token" not in spec


def test_build_mcp_configs_omits_token_when_absent():
    """No OBO token → user_token is omitted so SPN/PAT service auth still applies."""
    mcp_config, call_config = LightAgentService._build_mcp_configs(
        {"role": "Assistant"}, "grp-1", None
    )
    assert "user_token" not in mcp_config
    assert call_config == {"group_id": "grp-1"}
