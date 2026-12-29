"""How the MCP adapter reads a failure.

The MCP SDK raises inside anyio task groups, so what reaches the adapter is
usually an ExceptionGroup wrapping the real error (an httpx status error, or
the server's own McpError). These helpers walk that tree.
"""

import contextlib
import logging
import traceback
from typing import Optional

logger = logging.getLogger(__name__)

#: HTTP statuses worth retrying with backoff: rate limiting + transient
#: upstream failures.
RETRYABLE_HTTP_STATUSES = frozenset({429, 502, 503, 504})


def extract_http_status(exc: BaseException) -> Optional[int]:
    """The HTTP status buried in an exception, walking ExceptionGroup
    sub-exceptions (anyio TaskGroups wrap httpx.HTTPStatusError)."""
    response = getattr(exc, "response", None)
    status = getattr(response, "status_code", None)
    if isinstance(status, int):
        return status
    for sub in getattr(exc, "exceptions", None) or []:
        found = extract_http_status(sub)
        if found is not None:
            return found
    return None


def extract_mcp_error(exc: BaseException) -> Optional[BaseException]:
    """Find a protocol-level McpError anywhere in an ExceptionGroup tree.

    The McpError carries the server's actual error payload (e.g.
    UNAUTHENTICATED: "login to the connection first").
    """
    try:
        from mcp.shared.exceptions import McpError
    except ImportError:  # pragma: no cover - mcp is a hard dependency
        return None
    if isinstance(exc, McpError):
        return exc
    for sub in getattr(exc, "exceptions", None) or []:
        found = extract_mcp_error(sub)
        if found is not None:
            return found
    return None


def error_summary(exc: BaseException) -> str:
    """A concise error summary from an exception, unwrapping ExceptionGroups."""
    subs = getattr(exc, "exceptions", None)
    if subs is not None:
        return "; ".join(error_summary(sub) for sub in subs)
    # HTTP status from httpx / aiohttp / requests — include response body
    response = getattr(exc, "response", None)
    if response is not None and hasattr(response, "status_code"):
        body = ""
        # An unread or closed body: report the status without it.
        with contextlib.suppress(Exception):
            body = response.text[:500] if response.text else ""
        return f"HTTP {response.status_code} - {exc}" + (
            f" | body: {body}" if body else ""
        )
    if hasattr(exc, "status"):
        return f"HTTP {exc.status} - {exc}"
    return str(exc)


def is_http_auth_error(exc: BaseException) -> bool:
    """Whether an exception (or any sub-exception in an ExceptionGroup) is a
    401/403 HTTP error."""
    subs = getattr(exc, "exceptions", None)
    if subs is not None:
        return any(is_http_auth_error(sub) for sub in subs)
    response = getattr(exc, "response", None)
    if response is not None and hasattr(response, "status_code"):
        return response.status_code in (401, 403)
    if hasattr(exc, "status"):
        return exc.status in (401, 403)
    error_str = str(exc)
    return "403" in error_str or "401" in error_str


def _log_sub_exception(context: str, index: int, sub_exc: BaseException) -> None:
    """One sub-exception of a group: its type, its HTTP body, its traceback."""
    logger.error(
        "%s sub-exception [%d]: %s: %s",
        context,
        index,
        type(sub_exc).__name__,
        sub_exc,
    )
    # Log HTTP response body for 4xx/5xx errors
    response = getattr(sub_exc, "response", None)
    if response is not None:
        with contextlib.suppress(Exception):  # best-effort diagnostics
            body = response.text[:500] if response.text else "(empty)"
            logger.error(
                "%s sub-exception [%d] response body: %s", context, index, body
            )
    if hasattr(sub_exc, "__traceback__"):
        tb = "".join(
            traceback.format_exception(type(sub_exc), sub_exc, sub_exc.__traceback__)
        )
        logger.error("%s sub-exception [%d] traceback:\n%s", context, index, tb)


def log_exception_group(exc: BaseException, context: str) -> None:
    """Log an error and, for an ExceptionGroup, each of its sub-exceptions."""
    logger.error("%s: %s", context, exc)
    logger.error("%s traceback:\n%s", context, traceback.format_exc())
    # Python 3.11+ ExceptionGroup / BaseExceptionGroup
    for index, sub_exc in enumerate(getattr(exc, "exceptions", None) or []):
        _log_sub_exception(context, index, sub_exc)
