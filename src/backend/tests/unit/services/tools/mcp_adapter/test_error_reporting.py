"""How MCPAdapter reads and reports failures: error summaries, auth errors, exception groups."""

from unittest.mock import AsyncMock, Mock, patch

import pytest

from src.services.tools.mcp_adapter import MCPAdapter
from src.services.tools.mcp_adapter_utils.errors import (
    error_summary,
    extract_mcp_error,
    is_http_auth_error,
    log_exception_group,
)

#: Where log_exception_group looks its logger up.
_ERRORS_LOGGER = "src.services.tools.mcp_adapter_utils.errors.logger"


def _logged(method):
    """Each message a mock logger method was called with, %-args applied."""
    return [c.args[0] % c.args[1:] for c in method.call_args_list]


class TestExtractErrorSummary:
    """Test suite for the error_summary standalone function."""

    def test_regular_exception_returns_str(self):
        """Regular exception returns str(exc)."""

        exc = Exception("something went wrong")
        result = error_summary(exc)
        assert result == "something went wrong"

    def test_exception_with_response_status_code(self):
        """Exception with .response.status_code returns 'HTTP {code} - {exc}' with body."""

        exc = Exception("Forbidden")
        mock_response = Mock()
        mock_response.status_code = 403
        mock_response.text = "Access denied"
        exc.response = mock_response

        result = error_summary(exc)
        assert "HTTP 403" in result
        assert "Forbidden" in result
        assert "Access denied" in result

    def test_exception_with_status_attribute(self):
        """Exception with .status attribute returns 'HTTP {status} - {exc}'."""

        exc = Exception("Unauthorized")
        exc.status = 401

        result = error_summary(exc)
        assert result == "HTTP 401 - Unauthorized"

    def test_exception_group_recurses_and_joins(self):
        """ExceptionGroup (has .exceptions list) recurses and joins with '; '."""

        sub1 = Exception("error one")
        sub2 = Exception("error two")
        group = Exception("group")
        group.exceptions = [sub1, sub2]

        result = error_summary(group)
        assert result == "error one; error two"

    def test_response_with_empty_body(self):
        """Response with empty body does not append body text."""

        exc = Exception("Server Error")
        mock_response = Mock()
        mock_response.status_code = 500
        mock_response.text = ""
        exc.response = mock_response

        result = error_summary(exc)
        assert "HTTP 500" in result
        assert "Server Error" in result
        assert "body:" not in result


class TestIsHttpAuthError:
    """Test suite for the is_http_auth_error standalone function."""

    def test_response_status_code_403(self):
        """Returns True for exc with .response.status_code == 403."""

        exc = Exception("Forbidden")
        mock_response = Mock()
        mock_response.status_code = 403
        exc.response = mock_response

        assert is_http_auth_error(exc) is True

    def test_response_status_code_401(self):
        """Returns True for exc with .response.status_code == 401."""

        exc = Exception("Unauthorized")
        mock_response = Mock()
        mock_response.status_code = 401
        exc.response = mock_response

        assert is_http_auth_error(exc) is True

    def test_response_status_code_500_returns_false(self):
        """Returns False for .response.status_code == 500."""

        exc = Exception("Server Error")
        mock_response = Mock()
        mock_response.status_code = 500
        exc.response = mock_response

        assert is_http_auth_error(exc) is False

    def test_status_attribute_403(self):
        """Returns True for exc with .status == 403."""

        exc = Exception("Forbidden")
        # Ensure no .response attribute so .status branch is reached
        exc.status = 403

        # Remove response attribute if Mock adds it
        if hasattr(exc, "response"):
            delattr(exc, "response")

        assert is_http_auth_error(exc) is True

    def test_string_contains_403(self):
        """Returns True when '403' in str(exc)."""

        exc = Exception("Client error 403 Forbidden")
        assert is_http_auth_error(exc) is True

    def test_string_contains_401(self):
        """Returns True when '401' in str(exc)."""

        exc = Exception("Client error 401 Unauthorized")
        assert is_http_auth_error(exc) is True

    def test_non_auth_error_returns_false(self):
        """Returns False for non-auth errors."""

        exc = Exception("Connection timed out")
        assert is_http_auth_error(exc) is False

    def test_exception_group_with_auth_sub_exception(self):
        """Recurses into ExceptionGroup with one auth sub-exception."""

        sub_auth = Exception("Forbidden")
        mock_response = Mock()
        mock_response.status_code = 403
        sub_auth.response = mock_response

        sub_other = Exception("timeout")

        group = Exception("group")
        group.exceptions = [sub_other, sub_auth]

        assert is_http_auth_error(group) is True

    def test_exception_group_with_no_auth_sub_exceptions(self):
        """Returns False for ExceptionGroup with no auth sub-exceptions."""

        sub1 = Exception("Connection reset")
        sub2 = Exception("DNS resolution failed")

        group = Exception("group")
        group.exceptions = [sub1, sub2]

        assert is_http_auth_error(group) is False


class TestLogExceptionGroup:
    """Test suite for the log_exception_group standalone function."""

    def test_logs_error_for_regular_exception(self):
        """Logs error for regular exception."""

        exc = Exception("something broke")

        with patch(_ERRORS_LOGGER) as mock_logger:
            log_exception_group(exc, "test context")

            # Should log the main error message
            assert "test context: something broke" in _logged(mock_logger.error)

    def test_logs_sub_exceptions_for_exception_group(self):
        """Logs sub-exceptions for ExceptionGroup."""

        sub1 = Exception("sub error 1")
        sub2 = Exception("sub error 2")
        group = Exception("group error")
        group.exceptions = [sub1, sub2]

        with patch(_ERRORS_LOGGER) as mock_logger:
            log_exception_group(group, "ctx")

            # Check that sub-exceptions are logged
            error_calls = _logged(mock_logger.error)
            # Should contain sub-exception log lines
            assert any("sub-exception [0]" in call for call in error_calls)
            assert any("sub-exception [1]" in call for call in error_calls)

    def test_logs_response_body_for_sub_exception_with_response(self):
        """Logs response body for sub-exception with .response."""

        sub = Exception("HTTP error")
        mock_response = Mock()
        mock_response.text = "Detailed error body"
        sub.response = mock_response
        sub.__traceback__ = None

        group = Exception("group")
        group.exceptions = [sub]

        with patch(_ERRORS_LOGGER) as mock_logger:
            log_exception_group(group, "ctx")

            error_calls = _logged(mock_logger.error)
            assert any("response body" in call for call in error_calls)
            assert any("Detailed error body" in call for call in error_calls)


class TestExtractErrorSummaryEdgeCases:
    """Additional edge cases for error_summary."""

    def test_response_text_raises_exception(self):
        """Should handle exception when accessing response.text."""
        exc = Exception("HTTP error")
        resp = Mock()
        resp.status_code = 500
        # Make .text raise an exception
        type(resp).text = property(
            lambda self: (_ for _ in ()).throw(RuntimeError("decode error"))
        )
        exc.response = resp
        result = error_summary(exc)
        assert "HTTP 500" in result


class TestLogExceptionGroupEdgeCases:
    """Additional edge cases for log_exception_group."""

    def test_sub_exception_response_text_raises(self):
        """Should handle exception when accessing sub_exc.response.text."""
        sub_exc = Exception("sub error")
        resp = Mock()
        type(resp).text = property(
            lambda self: (_ for _ in ()).throw(RuntimeError("decode"))
        )
        sub_exc.response = resp
        group = type("EG", (Exception,), {"exceptions": [sub_exc]})("group")
        # Should not raise
        log_exception_group(group, "test context")

    def test_sub_exception_with_traceback(self):
        """Should log sub-exception traceback when __traceback__ is set."""
        try:
            raise ValueError("inner error")
        except ValueError as e:
            sub_exc = e  # has __traceback__ set
        group = type("EG", (Exception,), {"exceptions": [sub_exc]})("group")
        log_exception_group(group, "test context")  # Should not raise


class TestMcpErrorShortCircuit:
    """A server-side McpError is authoritative — surface it, skip fallbacks.

    The lenses_mcp case: streamable HTTP got a proper UNAUTHENTICATED McpError
    ("login to the connection first…"), but the SSE fallback then failed with
    "Expected text/event-stream, got application/json" and MASKED it. The
    actionable server message must win.
    """

    def _adapter(self) -> MCPAdapter:
        return MCPAdapter(
            {
                "url": "https://ws.example.com/api/2.0/mcp/external/lenses_mcp",
                "timeout_seconds": 5,
                "max_retries": 1,
                "rate_limit": 0,
                "headers": {"Authorization": "Bearer t"},
            }
        )

    def _mcp_error(self, message: str):
        from mcp.shared.exceptions import McpError
        from mcp.types import ErrorData

        inner = McpError(ErrorData(code=-32001, message=message))
        # The SDK raises inside anyio task groups — wrap it like production.
        return ExceptionGroup("tg", [ExceptionGroup("tg", [inner])])

    @pytest.mark.asyncio
    async def test_streamable_mcp_error_skips_sse_and_surfaces_server_message(self):
        adapter = self._adapter()
        message = (
            "Credential for user identity('123') is not found for the "
            "connection 'lenses_mcp'. Please login first to the connection"
        )
        with (
            patch.object(
                adapter, "_discover_via_streamable_http", new_callable=AsyncMock
            ) as mock_sh,
            patch.object(
                adapter, "_discover_via_sse", new_callable=AsyncMock
            ) as mock_sse,
        ):
            mock_sh.side_effect = self._mcp_error(message)

            result = await adapter._discover_tools_with_mcp_client(
                {"Authorization": "Bearer t"}
            )

        assert result == []
        mock_sse.assert_not_called()  # transport works — no pointless fallback
        assert adapter.initialization_error is not None
        assert message in adapter.initialization_error.detail
        assert "text/event-stream" not in adapter.initialization_error.detail

    @pytest.mark.asyncio
    async def test_sse_mcp_error_is_surfaced_too(self):
        adapter = self._adapter()
        with (
            patch.object(
                adapter, "_discover_via_streamable_http", new_callable=AsyncMock
            ) as mock_sh,
            patch.object(
                adapter, "_discover_via_sse", new_callable=AsyncMock
            ) as mock_sse,
        ):
            mock_sh.side_effect = ConnectionError(
                "transport down"
            )  # genuine transport issue
            mock_sse.side_effect = self._mcp_error("UNAUTHENTICATED via sse")

            result = await adapter._discover_tools_with_mcp_client(
                {"Authorization": "Bearer t"}
            )

        assert result == []
        assert "UNAUTHENTICATED via sse" in adapter.initialization_error.detail

    def test_extract_mcp_error_walks_groups_and_ignores_others(self):
        from mcp.shared.exceptions import McpError
        from mcp.types import ErrorData

        inner = McpError(ErrorData(code=-32001, message="boom"))
        wrapped = ExceptionGroup("a", [ValueError("x"), ExceptionGroup("b", [inner])])
        assert extract_mcp_error(wrapped) is inner
        assert extract_mcp_error(ValueError("not mcp")) is None
        assert extract_mcp_error(ExceptionGroup("c", [ValueError("y")])) is None
