"""Unit tests for MCP handler functions.

Tests adapter management (register, stop, pool), Databricks API integration,
CrewAI tool creation from MCP dictionaries, tool wrapping, and subprocess
isolation logic.
"""

from types import SimpleNamespace
from unittest.mock import (
    AsyncMock,
    MagicMock,
    Mock,
    patch,
)

import pytest

import src.services.tools.mcp_handler as mcp_handler
from src.services.tools.mcp_handler import (
    create_kasal_tool_from_mcp,
    format_mcp_exception,
    get_or_create_mcp_adapter,
    register_mcp_adapter,
    stop_all_adapters,
    stop_mcp_adapter,
)

# ---------------------------------------------------------------------------
# format_mcp_exception — unwrap anyio ExceptionGroup to the real cause
# ---------------------------------------------------------------------------


class TestFormatMcpException:
    def test_unwraps_exception_group_to_leaf_cause(self):
        """The MCP client wraps real errors in a TaskGroup ExceptionGroup whose
        str() is opaque; the leaf cause must surface instead."""
        eg = ExceptionGroup(
            "unhandled errors in a TaskGroup (1 sub-exception)",
            [PermissionError("PERMISSION_DENIED: Unable to get space 01f1")],
        )
        out = format_mcp_exception(eg)
        assert "PERMISSION_DENIED: Unable to get space 01f1" in out
        assert "TaskGroup" not in out

    def test_nested_groups_and_dedup(self):
        inner = ExceptionGroup("inner", [ValueError("boom"), ValueError("boom")])
        outer = ExceptionGroup("outer", [inner])
        out = format_mcp_exception(outer)
        # Deduplicated, leaf message preserved.
        assert out == "ValueError: boom"

    def test_plain_exception_passthrough(self):
        out = format_mcp_exception(RuntimeError("just an error"))
        assert out == "RuntimeError: just an error"


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


@pytest.fixture(autouse=True)
def _reset_global_state():
    """Ensure module-level dicts are clean before/after each test."""
    mcp_handler._active_mcp_adapters.clear()
    mcp_handler._mcp_connection_pool.clear()
    yield
    mcp_handler._active_mcp_adapters.clear()
    mcp_handler._mcp_connection_pool.clear()


# ===========================================================================
# register_mcp_adapter
# ===========================================================================


class TestRegisterMCPAdapter:

    def test_registers_adapter(self):
        adapter = Mock()
        register_mcp_adapter("id_1", adapter)
        assert mcp_handler._active_mcp_adapters["id_1"] is adapter

    def test_overwrites_existing_id(self):
        adapter_a = Mock()
        adapter_b = Mock()
        register_mcp_adapter("id_1", adapter_a)
        register_mcp_adapter("id_1", adapter_b)
        assert mcp_handler._active_mcp_adapters["id_1"] is adapter_b


# ===========================================================================
# get_or_create_mcp_adapter
# ===========================================================================


def _healthy_adapter():
    """A mock adapter that passed discovery (reusable from the pool)."""
    adapter = MagicMock()
    adapter._initialized = True
    adapter.initialization_error = None
    adapter.tools = [{"name": "some_tool"}]
    adapter.initialize = AsyncMock()
    return adapter


class TestGetOrCreateMCPAdapter:

    @pytest.mark.asyncio
    async def test_creates_new_adapter_when_pool_empty(self):
        mock_adapter = _healthy_adapter()

        with patch(
            "src.services.tools.mcp_adapter.MCPAdapter",
            return_value=mock_adapter,
        ):
            result = await get_or_create_mcp_adapter(
                {"url": "http://example.com", "auth_type": "pat"},
                adapter_id="a1",
            )
            assert result is mock_adapter
            mock_adapter.initialize.assert_awaited_once()
            # Also registered in both pool and active
            assert "a1" in mcp_handler._active_mcp_adapters

    @pytest.mark.asyncio
    async def test_reuses_adapter_from_pool(self):
        existing = _healthy_adapter()
        # No auth material in server_params → identity fingerprint is 'noauth'.
        mcp_handler._mcp_connection_pool["http://example.com_pat_noauth"] = existing

        result = await get_or_create_mcp_adapter(
            {"url": "http://example.com", "auth_type": "pat"},
            adapter_id="a2",
        )
        assert result is existing
        assert "a2" in mcp_handler._active_mcp_adapters

    @pytest.mark.asyncio
    async def test_removes_stale_adapter_from_pool(self):
        stale = MagicMock()
        stale._initialized = False
        mcp_handler._mcp_connection_pool["http://example.com_pat_noauth"] = stale

        fresh = _healthy_adapter()

        with patch(
            "src.services.tools.mcp_adapter.MCPAdapter",
            return_value=fresh,
        ):
            result = await get_or_create_mcp_adapter(
                {"url": "http://example.com", "auth_type": "pat"}
            )
            assert result is fresh

    @pytest.mark.asyncio
    async def test_obo_tokens_get_separate_pooled_adapters(self):
        """Two different OBO users must NOT share one pooled connection — sharing
        causes Genie 'does not own conversation' errors across identities."""
        made = []

        def _make(_params):
            a = _healthy_adapter()
            made.append(a)
            return a

        with patch("src.services.tools.mcp_adapter.MCPAdapter", side_effect=_make):
            a_user = await get_or_create_mcp_adapter(
                {
                    "url": "https://w/api/2.0/mcp/genie/s1",
                    "auth_type": "databricks_obo",
                    "headers": {"Authorization": "Bearer USER_A_TOKEN"},
                }
            )
            b_user = await get_or_create_mcp_adapter(
                {
                    "url": "https://w/api/2.0/mcp/genie/s1",
                    "auth_type": "databricks_obo",
                    "headers": {"Authorization": "Bearer USER_B_TOKEN"},
                }
            )
        # Distinct adapters + two distinct pool keys (one per identity).
        assert a_user is not b_user
        assert len(mcp_handler._mcp_connection_pool) == 2

    @pytest.mark.asyncio
    async def test_same_token_reuses_pooled_adapter(self):
        """The same caller (identical credential) reuses one pooled connection."""
        existing = _healthy_adapter()
        params = {
            "url": "https://w/api/2.0/mcp/genie/s1",
            "auth_type": "databricks_obo",
            "headers": {"Authorization": "Bearer SAME_TOKEN"},
        }
        # Prime the pool via a first create, then assert the second call reuses it.
        with patch("src.services.tools.mcp_adapter.MCPAdapter", return_value=existing):
            first = await get_or_create_mcp_adapter(params)
        second = await get_or_create_mcp_adapter(params)
        assert first is existing and second is existing
        assert len(mcp_handler._mcp_connection_pool) == 1

    @pytest.mark.asyncio
    async def test_stdio_transport_pool_key(self):
        adapter = _healthy_adapter()

        with patch(
            "src.services.tools.mcp_adapter.MCPAdapter",
            return_value=adapter,
        ):
            await get_or_create_mcp_adapter(
                {"transport": "stdio", "command": ["python", "-m", "server"]}
            )
            assert "stdio_python -m server" in mcp_handler._mcp_connection_pool

    @pytest.mark.asyncio
    async def test_failed_adapter_is_returned_but_not_pooled(self):
        """A discovery failure (initialization_error set, 0 tools) must surface
        to the caller but must NOT be cached — the next run retries fresh."""
        failed = MagicMock()
        failed._initialized = True  # initialize() sets this even on failure
        failed.initialization_error = Exception("Session terminated")
        failed.tools = []
        failed.initialize = AsyncMock()

        with patch("src.services.tools.mcp_adapter.MCPAdapter", return_value=failed):
            result = await get_or_create_mcp_adapter(
                {"url": "http://example.com", "auth_type": "api_key"}
            )
        assert result is failed
        assert len(mcp_handler._mcp_connection_pool) == 0

    @pytest.mark.asyncio
    async def test_pooled_adapter_with_no_tools_is_evicted(self):
        """An adapter that discovered zero tools (even without a recorded
        error) is useless to agents — retry the connection instead of reusing."""
        empty = MagicMock()
        empty._initialized = True
        empty.initialization_error = None
        empty.tools = []
        mcp_handler._mcp_connection_pool["http://example.com_api_key_noauth"] = empty

        fresh = _healthy_adapter()
        with patch("src.services.tools.mcp_adapter.MCPAdapter", return_value=fresh):
            result = await get_or_create_mcp_adapter(
                {"url": "http://example.com", "auth_type": "api_key"}
            )
        assert result is fresh
        fresh.initialize.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_failed_pooled_adapter_is_evicted_and_reconnected(self):
        """Regression: a pooled adapter whose discovery failed (e.g. a
        404/'Session terminated' handshake) was reused forever because only
        _initialized was checked, so the server gave 0 tools until restart.
        It must be evicted and the connection retried."""
        poisoned = MagicMock()
        poisoned._initialized = True
        poisoned.initialization_error = Exception("Session terminated")
        poisoned.tools = []
        mcp_handler._mcp_connection_pool["http://example.com_api_key_noauth"] = poisoned

        fresh = _healthy_adapter()
        with patch("src.services.tools.mcp_adapter.MCPAdapter", return_value=fresh):
            result = await get_or_create_mcp_adapter(
                {"url": "http://example.com", "auth_type": "api_key"}
            )
        assert result is fresh
        fresh.initialize.assert_awaited_once()
        # The recovered (healthy) adapter replaces the poisoned one in the pool.
        assert (
            mcp_handler._mcp_connection_pool["http://example.com_api_key_noauth"]
            is fresh
        )


# ===========================================================================
# stop_mcp_adapter
# ===========================================================================


class TestStopMCPAdapter:

    @pytest.mark.asyncio
    async def test_calls_async_stop(self):
        adapter = AsyncMock()
        adapter.stop = AsyncMock()
        await stop_mcp_adapter(adapter)
        adapter.stop.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_calls_async_close_when_no_stop(self):
        adapter = MagicMock()
        # Remove stop, keep close as async
        del adapter.stop
        adapter.close = AsyncMock()
        await stop_mcp_adapter(adapter)
        adapter.close.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_handles_none_adapter(self):
        # Should not raise
        await stop_mcp_adapter(None)

    @pytest.mark.asyncio
    async def test_handles_exception_gracefully(self):
        adapter = AsyncMock()
        adapter.stop = AsyncMock(side_effect=Exception("stop error"))
        # Should not propagate
        await stop_mcp_adapter(adapter)

    @pytest.mark.asyncio
    async def test_cleans_up_connections(self):
        adapter = AsyncMock()
        adapter.stop = AsyncMock()
        conn = MagicMock()
        adapter._connections = [conn]
        await stop_mcp_adapter(adapter)
        conn.close.assert_called_once()


# ===========================================================================
# stop_all_adapters
# ===========================================================================


class TestStopAllAdapters:

    @pytest.mark.asyncio
    async def test_stops_pooled_and_active_adapters(self):
        pooled = AsyncMock()
        pooled.stop = AsyncMock()
        mcp_handler._mcp_connection_pool["key1"] = pooled

        active = AsyncMock()
        active.stop = AsyncMock()
        mcp_handler._active_mcp_adapters["id1"] = active

        await stop_all_adapters()

        assert len(mcp_handler._active_mcp_adapters) == 0
        assert len(mcp_handler._mcp_connection_pool) == 0

    @pytest.mark.asyncio
    async def test_survives_errors(self):
        bad = AsyncMock()
        bad.stop = AsyncMock(side_effect=Exception("boom"))
        mcp_handler._active_mcp_adapters["bad"] = bad

        await stop_all_adapters()
        assert len(mcp_handler._active_mcp_adapters) == 0


# ===========================================================================
# create_kasal_tool_from_mcp
# ===========================================================================


class TestCreateCrewAIToolFromMCP:

    def test_creates_tool_with_schema(self):
        mcp_dict = {
            "name": "search",
            "description": "Search tool",
            "input_schema": {
                "properties": {
                    "query": {"type": "string", "description": "search query"},
                },
                "required": ["query"],
            },
        }
        with patch("src.services.tools.mcp_adapter.MCPTool") as MockMCPTool:
            wrapper = MagicMock()
            wrapper.name = "search"
            wrapper.description = "Search tool"
            wrapper.input_schema = mcp_dict["input_schema"]
            MockMCPTool.return_value = wrapper

            tool = create_kasal_tool_from_mcp(mcp_dict)
            assert tool.name == "search"
            assert hasattr(tool, "_run")
            assert hasattr(tool, "args_schema")

    def test_param_with_null_default_is_optional_despite_required(self):
        """Regression: managed-Genie `query_space` lists `conversation_id` in
        `required` even though it declares `default: null`. Forcing it made Claude
        fabricate a value ("discovery-session") that Genie rejected with
        PERMISSION_DENIED, surfaced to the user as
        "unhandled errors in a TaskGroup (1 sub-exception)". A param with a
        default must be OPTIONAL so the agent can omit it (→ None → fresh
        conversation)."""
        mcp_dict = {
            "name": "query_space",
            "description": "Query the genie space",
            "input_schema": {
                "properties": {
                    "query": {"type": "string", "description": "Query for genie space"},
                    "conversation_id": {
                        "default": None,
                        "type": "string",
                        "description": "Optional conversation ID to continue an existing conversation",
                    },
                },
                "required": ["query", "conversation_id"],
            },
        }
        with patch("src.services.tools.mcp_adapter.MCPTool") as MockMCPTool:
            wrapper = MagicMock()
            wrapper.name = "query_space"
            wrapper.description = "Query the genie space"
            wrapper.input_schema = mcp_dict["input_schema"]
            MockMCPTool.return_value = wrapper

            tool = create_kasal_tool_from_mcp(mcp_dict)
            fields = tool.args_schema.model_fields
            assert fields["query"].is_required() is True
            assert fields["conversation_id"].is_required() is False

    def test_nullable_anyof_param_is_optional_despite_required(self):
        """A param typed nullable via `anyOf: [{string},{null}]` and listed in
        `required` is also treated as optional."""
        mcp_dict = {
            "name": "t",
            "description": "d",
            "input_schema": {
                "properties": {
                    "a": {"type": "string"},
                    "b": {"anyOf": [{"type": "string"}, {"type": "null"}]},
                },
                "required": ["a", "b"],
            },
        }
        with patch("src.services.tools.mcp_adapter.MCPTool") as MockMCPTool:
            wrapper = MagicMock()
            wrapper.name = "t"
            wrapper.description = "d"
            wrapper.input_schema = mcp_dict["input_schema"]
            MockMCPTool.return_value = wrapper

            tool = create_kasal_tool_from_mcp(mcp_dict)
            fields = tool.args_schema.model_fields
            assert fields["a"].is_required() is True
            assert fields["b"].is_required() is False

    def test_creates_dummy_field_when_no_properties(self):
        mcp_dict = {
            "name": "simple",
            "description": "No params",
            "input_schema": None,
        }
        with patch("src.services.tools.mcp_adapter.MCPTool") as MockMCPTool:
            wrapper = MagicMock()
            wrapper.name = "simple"
            wrapper.description = "No params"
            wrapper.input_schema = {}
            MockMCPTool.return_value = wrapper

            tool = create_kasal_tool_from_mcp(mcp_dict)
            fields = (
                tool.args_schema.model_fields
                if hasattr(tool.args_schema, "model_fields")
                else tool.args_schema.__fields__
            )
            assert "dummy" in fields

    def test_tool_run_returns_text_from_result(self):
        mcp_dict = {
            "name": "echo",
            "description": "Echo tool",
            "input_schema": {"properties": {}, "required": []},
        }

        # A realistic CallToolResult: a single text block, no structured content
        # or error. (MagicMock would auto-vivify structuredContent/isError, which
        # the normalizer correctly prefers/flags — so use SimpleNamespace.)
        mock_result = SimpleNamespace(
            content=[SimpleNamespace(type="text", text="hello")],
            structuredContent=None,
            isError=False,
        )

        with patch("src.services.tools.mcp_adapter.MCPTool") as MockMCPTool:
            wrapper = MagicMock()
            wrapper.name = "echo"
            wrapper.description = "Echo tool"
            wrapper.input_schema = {"properties": {}, "required": []}
            wrapper.execute = AsyncMock(return_value=mock_result)
            MockMCPTool.return_value = wrapper

            tool = create_kasal_tool_from_mcp(mcp_dict)

            # Simulate: no running loop -> uses new_event_loop
            with patch("asyncio.get_running_loop", side_effect=RuntimeError):
                result = tool._run()
                assert "hello" in result

    def test_tool_run_returns_error_on_exception(self):
        mcp_dict = {
            "name": "fail",
            "description": "Fail tool",
            "input_schema": {"properties": {}, "required": []},
        }
        with patch("src.services.tools.mcp_adapter.MCPTool") as MockMCPTool:
            wrapper = MagicMock()
            wrapper.name = "fail"
            wrapper.description = "Fail tool"
            wrapper.input_schema = {"properties": {}, "required": []}
            wrapper.execute = AsyncMock(side_effect=Exception("exec error"))
            MockMCPTool.return_value = wrapper

            tool = create_kasal_tool_from_mcp(mcp_dict)

            with patch("asyncio.get_running_loop", side_effect=RuntimeError):
                result = tool._run()
                assert "Error:" in result


# ===========================================================================
# stop_all_adapters: pooled adapter stop failure
# ===========================================================================


class TestStopAllAdaptersPooledFailure:

    @pytest.mark.asyncio
    async def test_pooled_adapter_stop_error_still_clears_pool(self):
        """stop_all_adapters clears pool even when stopping a pooled adapter raises."""
        bad = AsyncMock()
        bad.stop = AsyncMock(side_effect=Exception("pool stop error"))
        mcp_handler._mcp_connection_pool["bad_key"] = bad

        await stop_all_adapters()
        assert len(mcp_handler._mcp_connection_pool) == 0

    @pytest.mark.asyncio
    async def test_active_adapter_stop_failure_still_removes_from_tracking(self):
        """Even when stop raises, the adapter is removed from active tracking."""
        bad = AsyncMock()
        bad.stop = AsyncMock(side_effect=Exception("active stop error"))
        mcp_handler._active_mcp_adapters["bad_id"] = bad

        await stop_all_adapters()
        assert len(mcp_handler._active_mcp_adapters) == 0


# ===========================================================================
# create_kasal_tool_from_mcp: running event loop path
# ===========================================================================


class TestCreateCrewAIToolFromMCPRunningLoop:

    def test_tool_run_with_running_event_loop_uses_thread_pool(self):
        """When event loop IS running, uses ThreadPoolExecutor."""
        mcp_dict = {
            "name": "echo",
            "description": "Echo tool",
            "input_schema": {"properties": {}, "required": []},
        }

        mock_result = MagicMock()
        content_item = MagicMock()
        content_item.text = "thread_result"
        mock_result.content = [content_item]

        with patch("src.services.tools.mcp_adapter.MCPTool") as MockMCPTool:
            wrapper = MagicMock()
            wrapper.name = "echo"
            wrapper.description = "Echo tool"
            wrapper.input_schema = {"properties": {}, "required": []}
            wrapper.execute = AsyncMock(return_value=mock_result)
            MockMCPTool.return_value = wrapper

            tool = create_kasal_tool_from_mcp(mcp_dict)

            # Simulate running event loop — uses concurrent.futures
            with patch("asyncio.get_running_loop", return_value=MagicMock()):
                with patch("concurrent.futures.ThreadPoolExecutor") as mock_tpe:
                    future = MagicMock()
                    future.result.return_value = mock_result
                    executor_instance = MagicMock()
                    executor_instance.submit.return_value = future
                    executor_instance.__enter__ = MagicMock(
                        return_value=executor_instance
                    )
                    executor_instance.__exit__ = MagicMock(return_value=False)
                    mock_tpe.return_value = executor_instance

                    result = tool._run()
                    # With mocked ThreadPoolExecutor, result should be str(mock_result)
                    assert result is not None

    def test_tool_run_result_with_no_content(self):
        """Tool run where result has no .content returns str(result)."""
        mcp_dict = {
            "name": "plain",
            "description": "Plain tool",
            "input_schema": {"properties": {}, "required": []},
        }

        plain_result = "plain string result"

        with patch("src.services.tools.mcp_adapter.MCPTool") as MockMCPTool:
            wrapper = MagicMock()
            wrapper.name = "plain"
            wrapper.description = "Plain tool"
            wrapper.input_schema = {"properties": {}, "required": []}
            wrapper.execute = AsyncMock(return_value=plain_result)
            MockMCPTool.return_value = wrapper

            tool = create_kasal_tool_from_mcp(mcp_dict)

            with patch("asyncio.get_running_loop", side_effect=RuntimeError):
                result = tool._run()
                assert "plain string result" in result


# ===========================================================================
# stop_mcp_adapter: sync stop and connection cleanup with error
# ===========================================================================


class TestStopMCPAdapterAdditional:

    @pytest.mark.asyncio
    async def test_sync_stop_runs_in_executor(self):
        """Adapter with sync stop (not async) runs in loop executor."""
        sync_adapter = MagicMock()
        # stop is NOT a coroutine — synchronous
        sync_adapter.stop = MagicMock()

        # We need asyncio.iscoroutinefunction to return False for stop
        # By default MagicMock().stop is a plain MagicMock, not a coroutine
        await stop_mcp_adapter(sync_adapter)
        sync_adapter.stop.assert_called_once()

    @pytest.mark.asyncio
    async def test_connection_close_error_is_suppressed(self):
        """Error when closing a connection is swallowed."""
        adapter = AsyncMock()
        adapter.stop = AsyncMock()
        bad_conn = MagicMock()
        bad_conn.close = MagicMock(side_effect=Exception("conn close fail"))
        adapter._connections = [bad_conn]

        # Should not raise
        await stop_mcp_adapter(adapter)
