"""GenieTool: the space id from the MCP picker, and error chaining.

* The kernel (``apply_genie_mcp_space_id``) sets ``_space_id`` on a GenieTool
  built without one, after construction. Every request must read the space id
  at call time, so the picked space is the one queried.
* ``_get_workspace_url`` now chains the original error (``raise ... from e``).
"""

from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.services.execution.kernel.genie_formatting import apply_genie_mcp_space_id
from src.services.tools.genie_tool import GenieTool


def _response(payload):
    response = MagicMock()
    response.raise_for_status = MagicMock()
    response.json = AsyncMock(return_value=payload)
    context = MagicMock()
    context.__aenter__ = AsyncMock(return_value=response)
    context.__aexit__ = AsyncMock(return_value=False)
    return context


@pytest.mark.asyncio
async def test_a_space_id_picked_from_the_mcp_server_is_the_one_queried():
    tool = GenieTool(tool_config={})
    mcp_tool = SimpleNamespace(
        _mcp_tool_wrapper=SimpleNamespace(
            adapter=SimpleNamespace(
                server_url="https://example.com/api/2.0/mcp/genie/picked-space"
            )
        )
    )
    assert apply_genie_mcp_space_id([tool, mcp_tool]) == "picked-space"

    session = MagicMock()
    session.post = MagicMock(
        return_value=_response({"conversation_id": "c1", "message_id": "m1"})
    )
    session_context = MagicMock()
    session_context.__aenter__ = AsyncMock(return_value=session)
    session_context.__aexit__ = AsyncMock(return_value=False)

    with (
        patch.object(
            tool, "_get_workspace_url", AsyncMock(return_value="https://example.com")
        ),
        patch.object(
            tool, "_get_auth_headers", AsyncMock(return_value={"Authorization": "x"})
        ),
        patch.object(tool, "_test_token_permissions", AsyncMock(return_value=True)),
        patch(
            "src.services.tools.genie_tool.aiohttp.ClientSession",
            return_value=session_context,
        ),
    ):
        ref = await tool._start_or_continue_conversation("Revenue?")

    assert ref == {"conversation_id": "c1", "message_id": "m1"}
    url = session.post.call_args.args[0]
    assert (
        url
        == "https://example.com/api/2.0/genie/spaces/picked-space/start-conversation"
    )


@pytest.mark.asyncio
async def test_a_workspace_url_failure_keeps_its_cause():
    tool = GenieTool()
    cause = RuntimeError("network down")
    auth = MagicMock()
    auth.get_workspace_url = AsyncMock(side_effect=cause)
    with patch("src.utils.databricks_auth._databricks_auth", auth):
        with pytest.raises(ValueError) as raised:
            await tool._get_workspace_url()
    assert raised.value.__cause__ is cause
