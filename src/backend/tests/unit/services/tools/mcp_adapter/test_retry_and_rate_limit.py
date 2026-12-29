"""MCPAdapter retries, rate limiting, the per-server call gate and hard deadlines."""

import asyncio
import time
from unittest.mock import AsyncMock, Mock, patch

import pytest

from src.services.tools.mcp_adapter import MCPAdapter

from .support import MCP_UA


class TestMCPAdapterRetry:
    """Test retry logic in MCPAdapter.execute_tool."""

    @pytest.fixture
    def adapter(self) -> MCPAdapter:
        return MCPAdapter(
            {
                "url": "https://test.mcp.server/api/mcp/",
                "timeout_seconds": 5,
                "max_retries": 3,
                "rate_limit": 0,  # disable rate limiting for retry tests
                "headers": {"Authorization": "Bearer test-token"},
            }
        )

    @pytest.mark.asyncio
    async def test_retry_succeeds_on_second_attempt(self, adapter):
        """Transient error on first attempt, success on second."""
        mock_result = Mock()

        mock_session = AsyncMock()
        mock_session.initialize = AsyncMock()
        mock_session.call_tool = AsyncMock(return_value=mock_result)

        call_count = 0

        class FakeConnect:
            async def __aenter__(self_inner):
                nonlocal call_count
                call_count += 1
                if call_count == 1:
                    raise ConnectionError("transient failure")
                return (Mock(), Mock(), None)

            async def __aexit__(self_inner, *args):
                pass

        with patch(
            "mcp.client.streamable_http.streamablehttp_client",
            return_value=FakeConnect(),
        ):
            with patch("mcp.ClientSession") as mock_cs:
                mock_cs.return_value.__aenter__.return_value = mock_session
                with patch("asyncio.sleep", new_callable=AsyncMock) as mock_sleep:
                    result = await adapter.execute_tool("test_tool", {})

        assert result == mock_result
        assert call_count == 2
        mock_sleep.assert_called_once_with(1)  # 2^0 = 1

    @pytest.mark.asyncio
    async def test_retry_exhaustion_raises(self, adapter):
        """All attempts fail with transient error -> raises last error."""
        with patch("mcp.client.streamable_http.streamablehttp_client") as mock_connect:
            mock_connect.side_effect = ConnectionError("persistent failure")
            with patch("asyncio.sleep", new_callable=AsyncMock):
                with pytest.raises(ConnectionError, match="persistent failure"):
                    await adapter.execute_tool("test_tool", {})

    @pytest.mark.asyncio
    async def test_non_transient_error_no_retry(self, adapter):
        """Non-transient errors (e.g. ValueError) are raised immediately without retry."""
        mock_session = AsyncMock()
        mock_session.initialize = AsyncMock()
        mock_session.call_tool = AsyncMock(side_effect=ValueError("bad input"))

        with patch("mcp.client.streamable_http.streamablehttp_client") as mock_connect:
            with patch("mcp.ClientSession") as mock_cs:
                mock_connect.return_value.__aenter__.return_value = (
                    Mock(),
                    Mock(),
                    None,
                )
                mock_cs.return_value.__aenter__.return_value = mock_session
                with pytest.raises(ValueError, match="bad input"):
                    await adapter.execute_tool("test_tool", {})

    @pytest.mark.asyncio
    async def test_timeout_passed_to_client(self, adapter):
        """Verify timeout_seconds is passed to streamablehttp_client."""
        mock_session = AsyncMock()
        mock_session.initialize = AsyncMock()
        mock_session.call_tool = AsyncMock(return_value=Mock())

        with patch("mcp.client.streamable_http.streamablehttp_client") as mock_connect:
            with patch("mcp.ClientSession") as mock_cs:
                mock_connect.return_value.__aenter__.return_value = (
                    Mock(),
                    Mock(),
                    None,
                )
                mock_cs.return_value.__aenter__.return_value = mock_session

                await adapter.execute_tool("test_tool", {})

                mock_connect.assert_called_once_with(
                    adapter.server_url,
                    headers={
                        "Authorization": "Bearer test-token",
                        "User-Agent": MCP_UA,
                    },
                    timeout=5,
                )


class TestMCPAdapterRateLimit:
    """Test rate limiting in MCPAdapter."""

    @pytest.mark.asyncio
    async def test_rate_limit_waits_when_exceeded(self):
        """When rate limit is hit, _wait_for_rate_limit should sleep."""
        adapter = MCPAdapter(
            {
                "url": "https://test.mcp.server/api/mcp/",
                "rate_limit": 2,
                "headers": {"Authorization": "Bearer tok"},
            }
        )

        now = time.monotonic()
        # Simulate 2 calls within the last 60s
        adapter._call_timestamps.append(now - 10)
        adapter._call_timestamps.append(now - 5)

        with patch("asyncio.sleep", new_callable=AsyncMock) as mock_sleep:
            await adapter._wait_for_rate_limit()
            # Should have been called with wait_time > 0
            mock_sleep.assert_called_once()
            wait_arg = mock_sleep.call_args[0][0]
            assert wait_arg > 0

    @pytest.mark.asyncio
    async def test_rate_limit_no_wait_when_under_limit(self):
        """No waiting when under the rate limit."""
        adapter = MCPAdapter(
            {
                "url": "https://test.mcp.server/api/mcp/",
                "rate_limit": 10,
                "headers": {"Authorization": "Bearer tok"},
            }
        )

        now = time.monotonic()
        adapter._call_timestamps.append(now - 5)

        with patch("asyncio.sleep", new_callable=AsyncMock) as mock_sleep:
            await adapter._wait_for_rate_limit()
            mock_sleep.assert_not_called()

    @pytest.mark.asyncio
    async def test_rate_limit_disabled_when_zero(self):
        """Rate limiting is skipped when rate_limit <= 0."""
        adapter = MCPAdapter(
            {
                "url": "https://test.mcp.server/api/mcp/",
                "rate_limit": 0,
                "headers": {"Authorization": "Bearer tok"},
            }
        )

        # Fill timestamps - should still not wait
        now = time.monotonic()
        adapter._call_timestamps.extend([now - 1] * 100)

        with patch("asyncio.sleep", new_callable=AsyncMock) as mock_sleep:
            await adapter._wait_for_rate_limit()
            mock_sleep.assert_not_called()

    @pytest.mark.asyncio
    async def test_old_timestamps_pruned(self):
        """Timestamps older than 60s should be removed."""
        adapter = MCPAdapter(
            {
                "url": "https://test.mcp.server/api/mcp/",
                "rate_limit": 5,
                "headers": {"Authorization": "Bearer tok"},
            }
        )

        now = time.monotonic()
        # Add old timestamps (>60s ago) and fresh ones
        adapter._call_timestamps.append(now - 120)
        adapter._call_timestamps.append(now - 90)
        adapter._call_timestamps.append(now - 5)

        await adapter._wait_for_rate_limit()

        # Old ones should be pruned, only the recent one remains
        assert len(adapter._call_timestamps) == 1


class TestRateLimitRetryAndGate:
    """429-aware retry + the per-server concurrency gate (the 'Calling tools.'
    incident: 18 parallel calls hit /api/2.0/mcp/sql, all got 429, none were
    retried, and the agent's placeholder text leaked out as the answer)."""

    def _params(self):
        return {
            "url": f"https://gate-{time.monotonic()}.example.com/mcp",
            "timeout_seconds": 5,
            "max_retries": 3,
            "rate_limit": 60,
            "headers": {"Authorization": "Bearer t"},
        }

    def _http_error(self, status):
        """An anyio-style ExceptionGroup wrapping an httpx-like status error."""
        inner = Exception(f"Client error '{status}'")
        inner.response = Mock(status_code=status)  # type: ignore[attr-defined]
        try:
            raise ExceptionGroup("unhandled errors in a TaskGroup", [inner])
        except ExceptionGroup as eg:
            return eg

    def test_extract_http_status_walks_exception_groups(self):
        from src.services.tools.mcp_adapter_utils.errors import extract_http_status

        assert extract_http_status(self._http_error(429)) == 429
        # Nested groups resolve too.
        nested = ExceptionGroup("outer", [self._http_error(503)])
        assert extract_http_status(nested) == 503
        assert extract_http_status(Exception("no status")) is None

    def test_server_call_gate_is_shared_per_url(self):
        from src.services.tools.mcp_adapter_utils.throttle import server_call_gate

        a1 = server_call_gate("https://one.example.com/mcp")
        a2 = server_call_gate("https://one.example.com/mcp")
        b = server_call_gate("https://two.example.com/mcp")
        assert a1 is a2
        assert a1 is not b

    @pytest.mark.asyncio
    async def test_429_is_retried_with_backoff_until_success(self):
        adapter = MCPAdapter(self._params())
        result = Mock()
        adapter._get_authentication_headers = AsyncMock(
            return_value={"Authorization": "Bearer t"}
        )
        adapter._execute_with_transport = AsyncMock(
            side_effect=[self._http_error(429), result]
        )

        with patch("asyncio.sleep", new=AsyncMock()) as mock_sleep:
            out = await adapter.execute_tool("execute_sql_read_only", {"q": "1"})

        assert out is result
        assert adapter._execute_with_transport.await_count == 2
        # Rate limits back off longer than flaky gateways (4x base).
        mock_sleep.assert_awaited_once_with(4)

    @pytest.mark.asyncio
    async def test_non_retryable_http_error_raises_immediately(self):
        adapter = MCPAdapter(self._params())
        adapter._get_authentication_headers = AsyncMock(
            return_value={"Authorization": "Bearer t"}
        )
        adapter._execute_with_transport = AsyncMock(side_effect=self._http_error(401))

        with pytest.raises(ExceptionGroup):
            await adapter.execute_tool("tool", {})
        assert adapter._execute_with_transport.await_count == 1

    @pytest.mark.asyncio
    async def test_429_exhausting_retries_raises_the_last_error(self):
        adapter = MCPAdapter(self._params())
        adapter._get_authentication_headers = AsyncMock(
            return_value={"Authorization": "Bearer t"}
        )
        adapter._execute_with_transport = AsyncMock(
            side_effect=[self._http_error(429)] * 3
        )

        with patch("asyncio.sleep", new=AsyncMock()):
            with pytest.raises(ExceptionGroup):
                await adapter.execute_tool("tool", {})
        assert adapter._execute_with_transport.await_count == 3

    @pytest.mark.asyncio
    async def test_gate_is_released_after_failure(self):
        from src.services.tools.mcp_adapter_utils.throttle import server_call_gate

        params = self._params()
        adapter = MCPAdapter(params)
        adapter._get_authentication_headers = AsyncMock(
            return_value={"Authorization": "Bearer t"}
        )
        adapter._execute_with_transport = AsyncMock(side_effect=self._http_error(401))

        with pytest.raises(ExceptionGroup):
            await adapter.execute_tool("tool", {})

        # All permits are back: acquiring non-blocking succeeds 3 times.
        gate = server_call_gate(adapter.server_url)
        permits = [gate.acquire(blocking=False) for _ in range(3)]
        try:
            assert permits == [True, True, True]
        finally:
            for _ in permits:
                gate.release()


class TestHardDeadlines:
    """Discovery and execution attempts run under a hard per-attempt deadline.

    The MCP SDK's ``timeout`` parameter only bounds the HTTP connect: a server
    that ACCEPTS the connection but never answers initialize/tools-list/call
    used to hang crew preparation (or a tool call) until the user force-stopped
    the run. asyncio.wait_for(timeout_seconds) caps every attempt.
    """

    def _adapter(self) -> MCPAdapter:
        return MCPAdapter(
            {
                "url": "https://test.mcp.server/api/mcp/",
                "timeout_seconds": 0.05,
                "max_retries": 1,
                "rate_limit": 0,
                "headers": {"Authorization": "Bearer test-token"},
            }
        )

    class _HangingConnect:
        """Async CM that connects fine but whose session never responds."""

        async def __aenter__(self):
            await asyncio.sleep(30)  # way past the 0.05s deadline

        async def __aexit__(self, *args):
            return False

    @pytest.mark.asyncio
    async def test_streamable_discovery_times_out(self):
        adapter = self._adapter()
        with patch(
            "mcp.client.streamable_http.streamablehttp_client",
            return_value=self._HangingConnect(),
        ):
            with pytest.raises(asyncio.TimeoutError):
                await adapter._discover_via_streamable_http({})

    @pytest.mark.asyncio
    async def test_sse_discovery_times_out(self):
        adapter = self._adapter()
        with patch(
            "mcp.client.sse.sse_client",
            return_value=self._HangingConnect(),
        ):
            with pytest.raises(asyncio.TimeoutError):
                await adapter._discover_via_sse({})

    @pytest.mark.asyncio
    async def test_execution_times_out_and_is_retried_as_transient(self):
        adapter = self._adapter()
        adapter.max_retries = 2
        adapter._get_authentication_headers = AsyncMock(
            return_value={"Authorization": "Bearer t"}
        )

        calls = {"count": 0}

        async def hang(*args, **kwargs):
            calls["count"] += 1
            await asyncio.sleep(30)  # way past the 0.05s deadline

        with patch.object(
            adapter, "_execute_with_transport_unbounded", side_effect=hang
        ):
            with pytest.raises(asyncio.TimeoutError):
                await adapter.execute_tool("tool", {})

        # The deadline fired on each attempt: retried once (transient), then
        # surfaced — instead of hanging the agent until a force stop.
        assert calls["count"] == 2
