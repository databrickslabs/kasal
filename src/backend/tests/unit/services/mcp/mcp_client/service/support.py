"""Fake MCP server rows, settings, sessions and auth contexts for the MCPService tests."""

from datetime import datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

# Callers for the ownership checks: a base row changes for a system admin
# only; a workspace row for its own workspace.
SYSADMIN = SimpleNamespace(
    primary_group_id="ws1", current_user=SimpleNamespace(is_system_admin=True)
)


WS1 = SimpleNamespace(
    primary_group_id="ws1", current_user=SimpleNamespace(is_system_admin=False)
)


def mk_server(
    id=1,
    name="s1",
    group_id=None,
    encrypted_api_key=None,
    server_url="https://example.com",
    server_type="sse",
    auth_type="api_key",
    enabled=True,
    global_enabled=False,
    timeout_seconds=30,
    max_retries=3,
    model_mapping_enabled=False,
    rate_limit=60,
    additional_config=None,
):
    now = datetime.utcnow()
    return SimpleNamespace(
        id=id,
        name=name,
        group_id=group_id,
        encrypted_api_key=encrypted_api_key,
        server_url=server_url,
        server_type=server_type,
        auth_type=auth_type,
        enabled=enabled,
        global_enabled=global_enabled,
        timeout_seconds=timeout_seconds,
        max_retries=max_retries,
        model_mapping_enabled=model_mapping_enabled,
        rate_limit=rate_limit,
        additional_config=additional_config or {},
        created_at=now,
        updated_at=now,
    )


def mk_settings(id=1, global_enabled=True, individual_enabled=True):
    now = datetime.utcnow()
    return SimpleNamespace(
        id=id,
        global_enabled=global_enabled,
        individual_enabled=individual_enabled,
        created_at=now,
        updated_at=now,
    )


def mock_mcp_session(tool_count=2):
    """Helper to create a mock MCP ClientSession with list_tools."""
    mock_tool = Mock()
    mock_tool.name = "test_tool"
    mock_tool.description = "A test tool"
    mock_tools_result = Mock()
    mock_tools_result.tools = [mock_tool] * tool_count

    mock_session = AsyncMock()
    mock_session.initialize = AsyncMock()
    mock_session.list_tools = AsyncMock(return_value=mock_tools_result)
    return mock_session


def mock_auth_context(token="spn-token", auth_method="service_principal"):
    """Create a mock AuthContext for SPN/PAT tests, issued for the workspace the
    test servers live on (so the credential-host guard lets it through)."""
    return SimpleNamespace(
        token=token, auth_method=auth_method, workspace_url="https://example.com"
    )
