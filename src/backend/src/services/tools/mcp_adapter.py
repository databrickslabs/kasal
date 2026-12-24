"""
MCP Adapter using the official MCP client library.

This adapter supports both SSE and Streamable MCP protocols using the official
MCP client library with Databricks OAuth authentication.
"""

import asyncio
import contextlib
import logging
import threading
import time
import traceback
from collections import deque
from typing import Any, Dict, List, Optional
from urllib.parse import urlparse

from src.core.exceptions import MCPConnectionError
from src.utils.telemetry import KasalProduct, get_user_agent

# Cap concurrent in-flight calls PER SERVER across all tools and threads.
# CrewAI can emit many parallel tool_calls in one model response, and each MCP
# execution runs in its own thread + event loop — an unthrottled stampede gets
# the whole batch 429-rate-limited by managed endpoints (observed: 18 calls in
# ~3s against /api/2.0/mcp/sql, all rejected). A threading semaphore (not an
# asyncio one) coordinates across those per-call event loops.
_MAX_CONCURRENT_CALLS_PER_SERVER = 3
_SERVER_CALL_GATES: Dict[str, threading.BoundedSemaphore] = {}
_SERVER_CALL_GATES_LOCK = threading.Lock()

# HTTP statuses worth retrying with backoff: rate limiting + transient
# upstream failures.
_RETRYABLE_HTTP_STATUSES = {429, 502, 503, 504}


def _server_call_gate(server_url: str) -> threading.BoundedSemaphore:
    """The shared per-server concurrency gate (created on first use)."""
    with _SERVER_CALL_GATES_LOCK:
        gate = _SERVER_CALL_GATES.get(server_url)
        if gate is None:
            gate = threading.BoundedSemaphore(_MAX_CONCURRENT_CALLS_PER_SERVER)
            _SERVER_CALL_GATES[server_url] = gate
        return gate


def _extract_http_status(exc: BaseException) -> Optional[int]:
    """The HTTP status buried in an exception, walking ExceptionGroup
    sub-exceptions (anyio TaskGroups wrap httpx.HTTPStatusError)."""
    response = getattr(exc, "response", None)
    status = getattr(response, "status_code", None)
    if isinstance(status, int):
        return status
    for sub in getattr(exc, "exceptions", None) or []:
        found = _extract_http_status(sub)
        if found is not None:
            return found
    return None


def _extract_mcp_error(exc: BaseException) -> Optional[BaseException]:
    """Find a protocol-level McpError anywhere in an ExceptionGroup tree.

    The MCP SDK raises inside anyio task groups, so the McpError carrying the
    server's actual error payload (e.g. UNAUTHENTICATED: "login to the
    connection first") arrives wrapped in one or more ExceptionGroups.
    """
    try:
        from mcp.shared.exceptions import McpError
    except ImportError:  # pragma: no cover - mcp is a hard dependency
        return None
    if isinstance(exc, McpError):
        return exc
    for sub in getattr(exc, "exceptions", None) or []:
        found = _extract_mcp_error(sub)
        if found is not None:
            return found
    return None


logger = logging.getLogger(__name__)


def _extract_error_summary(exc: Exception) -> str:
    """Extract a concise error summary from an exception, unwrapping ExceptionGroups."""
    # ExceptionGroup: recurse into sub-exceptions
    if hasattr(exc, "exceptions"):
        parts = [_extract_error_summary(sub) for sub in exc.exceptions]
        return "; ".join(parts)
    # HTTP status from httpx / aiohttp / requests — include response body
    if hasattr(exc, "response") and hasattr(exc.response, "status_code"):
        body = ""
        # An unread or closed body: report the status without it.
        with contextlib.suppress(Exception):
            body = exc.response.text[:500] if exc.response.text else ""
        return f"HTTP {exc.response.status_code} - {exc}" + (
            f" | body: {body}" if body else ""
        )
    if hasattr(exc, "status"):
        return f"HTTP {exc.status} - {exc}"
    return str(exc)


def _is_http_auth_error(exc: Exception) -> bool:
    """Check if an exception (or any sub-exception in an ExceptionGroup) is a 401/403 HTTP error."""
    if hasattr(exc, "exceptions"):
        return any(_is_http_auth_error(sub) for sub in exc.exceptions)
    if hasattr(exc, "response") and hasattr(exc.response, "status_code"):
        return exc.response.status_code in (401, 403)
    if hasattr(exc, "status"):
        return exc.status in (401, 403)
    error_str = str(exc)
    return "403" in error_str or "401" in error_str


def _log_exception_group(exc: Exception, context: str) -> None:
    """Log ExceptionGroup sub-exceptions for visibility."""
    logger.error(f"{context}: {exc}")
    logger.error(f"{context} traceback:\n{traceback.format_exc()}")
    # Python 3.11+ ExceptionGroup / BaseExceptionGroup
    if hasattr(exc, "exceptions"):
        for i, sub_exc in enumerate(exc.exceptions):
            logger.error(
                f"{context} sub-exception [{i}]: {type(sub_exc).__name__}: {sub_exc}"
            )
            # Log HTTP response body for 4xx/5xx errors
            if hasattr(sub_exc, "response"):
                with contextlib.suppress(Exception):  # best-effort diagnostics
                    body = (
                        sub_exc.response.text[:500]
                        if sub_exc.response.text
                        else "(empty)"
                    )
                    logger.error(f"{context} sub-exception [{i}] response body: {body}")
            if hasattr(sub_exc, "__traceback__"):
                tb = "".join(
                    traceback.format_exception(
                        type(sub_exc), sub_exc, sub_exc.__traceback__
                    )
                )
                logger.error(f"{context} sub-exception [{i}] traceback:\n{tb}")


class MCPAdapter:
    """
    MCP Adapter for both SSE and Streamable protocols.

    Uses the official MCP client library with proper authentication fallback.
    """

    def __init__(self, server_params: Dict[str, Any]) -> None:
        """
        Initialize the MCP adapter.

        Args:
            server_params: Server configuration parameters
        """
        self.server_params = server_params
        self.server_url = server_params.get("url", "").strip()
        self.timeout_seconds = server_params.get("timeout_seconds", 30)
        self.max_retries = server_params.get("max_retries", 3)
        self.rate_limit = server_params.get("rate_limit", 60)

        self._tools: List[Dict[str, Any]] = []
        self._tool_schemas: Dict[str, Any] = (
            {}
        )  # Store schemas for parameter type conversion
        self._initialized = False
        self._call_timestamps: deque = deque()
        self._transport: str = "streamable_http"  # Track which transport works
        self.initialization_error: Optional[MCPConnectionError] = (
            None  # Structured error for UI
        )
        self._spn_fallback_headers: Optional[Dict[str, str]] = (
            None  # SPN headers that worked during discovery
        )

    async def initialize(self) -> None:
        """Initialize the adapter and discover tools using the working MCP client approach."""
        try:
            logger.info(f"Initializing MCPAdapter for {self.server_url}")

            # Get authentication headers using our mechanism
            headers = await self._get_authentication_headers()
            if not headers:
                self.initialization_error = MCPConnectionError(
                    server_name=self.server_url,
                    server_url=self.server_url,
                    detail=f"MCP server '{self.server_url}': failed to get authentication headers",
                )
                logger.error(self.initialization_error.detail)
                self._tools = []
                self._initialized = True
                return

            logger.info("Successfully obtained authentication headers")

            # Use the working MCP client approach
            tools_list = await self._discover_tools_with_mcp_client(headers)
            self._tools = tools_list

            self._initialized = True
            logger.info(f"MCPAdapter initialized with {len(self._tools)} tools")

        except Exception as e:
            summary = _extract_error_summary(e)
            self.initialization_error = MCPConnectionError(
                server_name=self.server_url,
                server_url=self.server_url,
                detail=f"MCP server '{self.server_url}': {summary}",
                cause=e,
            )
            logger.error(f"Error initializing MCPAdapter: {e}")
            self._tools = []
            self._initialized = True

    async def _discover_tools_with_mcp_client(
        self, headers: Dict[str, str]
    ) -> List[Dict[str, Any]]:
        """Discover tools using the MCP client with streamable HTTP → SSE fallback."""
        clean_headers = {"Authorization": headers["Authorization"]}
        last_error: Optional[Exception] = None

        # Log auth type for debugging (no token content)
        auth_value = headers.get("Authorization", "")
        if auth_value.startswith("Bearer "):
            logger.info(
                f"MCP discovery using Bearer token (length={len(auth_value) - 7})"
            )
        else:
            logger.warning("MCP discovery using non-Bearer auth type")

        # Add User-Agent header to identify Kasal MCP client for Databricks telemetry tracking
        clean_headers = {
            "Authorization": headers["Authorization"],
            "User-Agent": get_user_agent(KasalProduct.MCP),
        }

        # Try streamable HTTP first
        try:
            tools = await self._discover_via_streamable_http(clean_headers)
            if tools:
                self._transport = "streamable_http"
                return tools
        except Exception as e:
            # A protocol-level McpError means the server RECEIVED and answered
            # our MCP request — the transport works. Falling back to SSE can
            # only fail with a less useful transport error that masks the real
            # one (e.g. UNAUTHENTICATED: "login to the connection first" was
            # hidden behind "Expected text/event-stream, got application/json").
            mcp_error = _extract_mcp_error(e)
            if mcp_error is not None:
                return self._fail_discovery_with(mcp_error, e)
            last_error = e
            _log_exception_group(e, "Streamable HTTP discovery failed")
            logger.info("Falling back to SSE transport for tool discovery")

        # Fallback: try SSE transport
        try:
            tools = await self._discover_via_sse(clean_headers)
            if tools:
                self._transport = "sse"
                return tools
        except Exception as e:
            mcp_error = _extract_mcp_error(e)
            if mcp_error is not None:
                return self._fail_discovery_with(mcp_error, e)
            last_error = e
            _log_exception_group(e, "SSE discovery also failed")

        # If auth error (401/403) and using Databricks auth, retry with SPN fallback
        # This handles both databricks_obo (legacy) and databricks_spn (unified auth chain
        # where OBO was tried first but rejected by the MCP server)
        if (
            last_error
            and _is_http_auth_error(last_error)
            and self.server_params.get("auth_type")
            in ("databricks_obo", "databricks_spn")
        ):
            logger.warning(
                "OBO authentication rejected by MCP server (403/401). Attempting SPN fallback..."
            )
            spn_headers = await self._get_spn_fallback_headers()
            if spn_headers:
                spn_clean = {"Authorization": spn_headers["Authorization"]}
                auth_value = spn_clean.get("Authorization", "")
                if auth_value.startswith("Bearer "):
                    logger.info(
                        f"MCP SPN fallback using Bearer token (length={len(auth_value) - 7})"
                    )

                try:
                    tools = await self._discover_via_streamable_http(spn_clean)
                    if tools:
                        self._transport = "streamable_http"
                        self._spn_fallback_headers = spn_clean
                        logger.info(
                            f"SPN fallback succeeded via streamable HTTP: {len(tools)} tools. Headers saved for tool execution."
                        )
                        return tools
                except Exception as e:
                    _log_exception_group(e, "SPN fallback streamable HTTP failed")

                try:
                    tools = await self._discover_via_sse(spn_clean)
                    if tools:
                        self._transport = "sse"
                        self._spn_fallback_headers = spn_clean
                        logger.info(
                            f"SPN fallback succeeded via SSE: {len(tools)} tools. Headers saved for tool execution."
                        )
                        return tools
                except Exception as e:
                    last_error = e
                    _log_exception_group(e, "SPN fallback SSE also failed")
            else:
                logger.warning("No SPN credentials available for fallback")

        # All transports failed — capture error details for UI
        summary = _extract_error_summary(last_error) if last_error else "unknown error"
        self.initialization_error = MCPConnectionError(
            server_name=self.server_url,
            server_url=self.server_url,
            detail=f"MCP server '{self.server_url}': {summary}",
            cause=last_error,
        )
        logger.error(f"All MCP transports failed for {self.server_url}: {summary}")
        return []

    def _fail_discovery_with(
        self, mcp_error: BaseException, cause: Exception
    ) -> List[Dict[str, Any]]:
        """Record a server-side McpError as the discovery failure and stop.

        The error payload is the server's own message (error_code + remedial
        action, e.g. the connection login URL for per-user credentials), so it
        is surfaced verbatim instead of being masked by transport fallbacks.
        """
        detail = f"MCP server '{self.server_url}': {mcp_error}"
        self.initialization_error = MCPConnectionError(
            server_name=self.server_url,
            server_url=self.server_url,
            detail=detail,
            cause=cause,
        )
        logger.error(detail)
        return []

    async def _discover_via_streamable_http(
        self, clean_headers: Dict[str, str]
    ) -> List[Dict[str, Any]]:
        """Discover tools using streamable HTTP transport."""
        from mcp.client.streamable_http import streamablehttp_client as connect

        async def _attempt() -> List[Dict[str, Any]]:
            async with connect(
                self.server_url, headers=clean_headers, timeout=self.timeout_seconds
            ) as (read_stream, write_stream, _):
                logger.info(
                    "Connected to MCP streamable HTTP endpoint for tool discovery"
                )
                return await self._list_tools_from_session(read_stream, write_stream)

        # Hard deadline for the WHOLE attempt. The SDK's ``timeout`` only
        # bounds the HTTP connect — a server that accepts the connection but
        # never answers initialize/tools-list would otherwise hang crew
        # preparation indefinitely (until the user force-stops the run).
        return await asyncio.wait_for(_attempt(), timeout=self.timeout_seconds)

    async def _discover_via_sse(
        self, clean_headers: Dict[str, str]
    ) -> List[Dict[str, Any]]:
        """Discover tools using SSE transport (fallback)."""
        from mcp.client.sse import sse_client

        async def _attempt() -> List[Dict[str, Any]]:
            async with sse_client(
                self.server_url, headers=clean_headers, timeout=self.timeout_seconds
            ) as (read_stream, write_stream):
                logger.info("Connected to MCP SSE endpoint for tool discovery")
                return await self._list_tools_from_session(read_stream, write_stream)

        # Same hard deadline as the streamable attempt (see above).
        return await asyncio.wait_for(_attempt(), timeout=self.timeout_seconds)

    async def _list_tools_from_session(
        self, read_stream: Any, write_stream: Any
    ) -> List[Dict[str, Any]]:
        """List tools from an established MCP session."""
        from mcp import ClientSession

        tools_list: List[Dict[str, Any]] = []
        async with ClientSession(read_stream, write_stream) as session:
            logger.info("Created MCP client session")
            await session.initialize()
            logger.info("MCP session initialized")

            tools_result = await session.list_tools()
            logger.info("Retrieved tools from MCP server")

            if hasattr(tools_result, "tools") and tools_result.tools:
                logger.info(f"Found {len(tools_result.tools)} tools")
                for mcp_tool in tools_result.tools:
                    tool_wrapper = {
                        "name": mcp_tool.name,
                        "description": mcp_tool.description,
                        "mcp_tool": mcp_tool,
                        "input_schema": mcp_tool.inputSchema,
                        "adapter": self,
                    }
                    tools_list.append(tool_wrapper)
                    self._tool_schemas[mcp_tool.name] = mcp_tool.inputSchema
                    logger.debug(f"Added tool: {mcp_tool.name}")
            else:
                logger.warning("No tools found in MCP server response")

        return tools_list

    def _convert_parameters(
        self, tool_name: str, parameters: Dict[str, Any]
    ) -> Dict[str, Any]:
        """
        Convert parameter types according to the tool's input schema.

        Args:
            tool_name: Name of the tool
            parameters: Raw parameters from CrewAI (often strings)

        Returns:
            Parameters with correct types for MCP server
        """
        try:
            # Get the schema for this tool
            schema = self._tool_schemas.get(tool_name)
            if not schema:
                logger.warning(
                    f"No schema found for tool {tool_name}, using parameters as-is"
                )
                return parameters

            # Get properties from schema
            properties = schema.get("properties", {})
            if not properties:
                logger.debug(f"No properties in schema for {tool_name}")
                return parameters

            logger.info(f"Converting parameters for {tool_name}")
            logger.info(f"  Input parameters: {parameters}")
            logger.info(f"  Expected schema properties: {list(properties.keys())}")

            converted = {}

            for param_name, param_value in parameters.items():
                # Skip None, null, empty strings
                if param_value is None or param_value == "" or param_value == "null":
                    logger.debug(f"Skipping null/empty parameter: {param_name}")
                    continue

                # Get the property schema
                prop_schema = properties.get(param_name, {})
                param_type = prop_schema.get("type")

                try:
                    # Convert based on type
                    if param_type == "number":
                        # Convert to float
                        if isinstance(param_value, str):
                            converted[param_name] = float(param_value)
                        else:
                            converted[param_name] = float(param_value)
                    elif param_type == "integer":
                        # Convert to int
                        if isinstance(param_value, str):
                            converted[param_name] = int(param_value)
                        else:
                            converted[param_name] = int(param_value)
                    elif param_type == "boolean":
                        # Convert to bool
                        if isinstance(param_value, str):
                            converted[param_name] = param_value.lower() in (
                                "true",
                                "1",
                                "yes",
                            )
                        else:
                            converted[param_name] = bool(param_value)
                    elif param_type == "array":
                        # Keep arrays as-is, or parse JSON if string
                        if isinstance(param_value, str):
                            import json

                            try:
                                converted[param_name] = json.loads(param_value)
                            except json.JSONDecodeError as e:
                                logger.warning(
                                    f"Failed to parse array parameter {param_name}='{param_value}' as JSON: {e}. Skipping parameter."
                                )
                                # Skip parameter - don't send invalid data to MCP server
                                continue
                        else:
                            converted[param_name] = param_value
                    elif param_type == "object":
                        # Keep objects as-is, or parse JSON if string
                        if isinstance(param_value, str):
                            import json

                            try:
                                converted[param_name] = json.loads(param_value)
                            except json.JSONDecodeError as e:
                                logger.warning(
                                    f"Failed to parse object parameter {param_name}='{param_value}' as JSON: {e}. Skipping parameter."
                                )
                                # Skip parameter - don't send invalid data to MCP server
                                continue
                        else:
                            converted[param_name] = param_value
                    else:
                        # For string or unknown types, keep as-is
                        converted[param_name] = param_value

                    # Validate enum if present
                    if "enum" in prop_schema:
                        allowed_values = prop_schema["enum"]
                        if converted[param_name] not in allowed_values:
                            logger.warning(
                                f"Parameter {param_name}={converted[param_name]} not in allowed enum values: {allowed_values}"
                            )
                            # Remove invalid enum value
                            del converted[param_name]

                except (ValueError, TypeError) as e:
                    logger.warning(
                        f"Failed to convert parameter {param_name}={param_value} to {param_type}: {e}"
                    )
                    # Skip parameters that fail conversion
                    continue

            # Log the conversion results
            skipped_params = (
                set(parameters.keys()) - set(converted.keys()) - {None, "", "null"}
            )
            if skipped_params:
                logger.warning(f"Skipped parameters for {tool_name}: {skipped_params}")
            logger.info(f"Final converted parameters for {tool_name}: {converted}")
            return converted

        except Exception as e:
            logger.error(f"Error converting parameters for {tool_name}: {e}")
            # Return original parameters as fallback
            return parameters

    async def execute_tool(self, tool_name: str, parameters: Dict[str, Any]) -> Any:
        """Execute a tool by creating a new MCP session (stateless approach).

        Includes rate limiting and retry with exponential backoff for transient errors.
        Uses the same transport (streamable HTTP or SSE) that succeeded during discovery.
        """
        # Rate limiting: enforce max calls per 60-second window
        await self._wait_for_rate_limit()

        # Convert parameters according to schema before execution
        converted_params = self._convert_parameters(tool_name, parameters)

        # Get authentication headers
        headers = await self._get_authentication_headers()
        if not headers:
            raise ValueError("No authentication headers available")

        # Use Authorization and User-Agent headers
        # User-Agent identifies Kasal MCP client for tracking in Databricks telemetry
        clean_headers = {
            "Authorization": headers["Authorization"],
            "User-Agent": get_user_agent(KasalProduct.MCP),
        }

        # Per-server concurrency gate: parallel tool_calls queue here instead
        # of stampeding the endpoint into rate limiting. Acquired via
        # to_thread so a busy gate never blocks this thread's event loop.
        gate = _server_call_gate(self.server_url)
        await asyncio.to_thread(gate.acquire)
        try:
            last_error: Optional[Exception] = None
            for attempt in range(self.max_retries):
                try:
                    result = await self._execute_with_transport(
                        tool_name, converted_params, clean_headers
                    )
                    self._call_timestamps.append(time.monotonic())
                    return result

                except (ConnectionError, OSError, asyncio.TimeoutError) as e:
                    last_error = e
                    if attempt < self.max_retries - 1:
                        backoff = 2**attempt
                        logger.warning(
                            f"Transient error executing MCP tool {tool_name} "
                            f"(attempt {attempt + 1}/{self.max_retries}), "
                            f"retrying in {backoff}s: {e}"
                        )
                        await asyncio.sleep(backoff)
                    else:
                        logger.error(
                            f"MCP tool {tool_name} failed after {self.max_retries} attempts: {e}"
                        )
                except Exception as e:
                    # Rate limiting (429) and transient upstream errors arrive
                    # as httpx.HTTPStatusError wrapped in anyio ExceptionGroups
                    # — without this they bypassed retry entirely and the agent
                    # saw every call fail.
                    status = _extract_http_status(e)
                    if (
                        status in _RETRYABLE_HTTP_STATUSES
                        and attempt < self.max_retries - 1
                    ):
                        last_error = e
                        # Rate limits need a longer pause than flaky gateways.
                        backoff = (2**attempt) * (4 if status == 429 else 1)
                        logger.warning(
                            f"MCP tool {tool_name} got HTTP {status} "
                            f"(attempt {attempt + 1}/{self.max_retries}), "
                            f"retrying in {backoff}s"
                        )
                        await asyncio.sleep(backoff)
                    else:
                        _log_exception_group(e, f"Error executing MCP tool {tool_name}")
                        raise

            raise last_error  # type: ignore[misc]
        finally:
            gate.release()

    async def _execute_with_transport(
        self, tool_name: str, params: Dict[str, Any], clean_headers: Dict[str, str]
    ) -> Any:
        """Execute a tool using the transport that succeeded during discovery.

        The whole attempt runs under a hard deadline (``timeout_seconds``,
        per-server, default 30s): the SDK's connect timeout doesn't cover
        initialize/call_tool, so a hung server would otherwise block the agent
        forever. The resulting asyncio.TimeoutError is retried by execute_tool
        like any other transient error, then surfaced.
        """
        return await asyncio.wait_for(
            self._execute_with_transport_unbounded(tool_name, params, clean_headers),
            timeout=self.timeout_seconds,
        )

    async def _execute_with_transport_unbounded(
        self, tool_name: str, params: Dict[str, Any], clean_headers: Dict[str, str]
    ) -> Any:
        from mcp import ClientSession

        if self._transport == "sse":
            from mcp.client.sse import sse_client

            async with sse_client(
                self.server_url, headers=clean_headers, timeout=self.timeout_seconds
            ) as (read_stream, write_stream):
                async with ClientSession(read_stream, write_stream) as session:
                    await session.initialize()
                    logger.info(
                        f"Executing MCP tool (SSE): {tool_name} with parameters: {params}"
                    )
                    result = await session.call_tool(tool_name, params)
                    logger.info(f"Tool {tool_name} executed successfully (SSE)")
                    return result
        else:
            from mcp.client.streamable_http import streamablehttp_client as connect

            async with connect(
                self.server_url, headers=clean_headers, timeout=self.timeout_seconds
            ) as (read_stream, write_stream, _):
                async with ClientSession(read_stream, write_stream) as session:
                    await session.initialize()
                    logger.info(
                        f"Executing MCP tool (streamable HTTP): {tool_name} with parameters: {params}"
                    )
                    result = await session.call_tool(tool_name, params)
                    logger.info(
                        f"Tool {tool_name} executed successfully (streamable HTTP)"
                    )
                    return result

    def poll_session(self) -> "_PollSession":
        """One connection for MANY tool calls — the polling companion to the
        stateless ``execute_tool``.

        ``execute_tool`` deliberately reconnects per call, which is right for
        one-shot tool calls but ruinous for a poll loop: every poll then pays
        auth-header resolution + a fresh TLS/SSE handshake + MCP initialize —
        15-25s against a managed Databricks endpoint — so a "3s interval" loop
        managed ~10 polls in a 300s budget. A poll session opens the transport
        once and issues every call over it.

        Usage::

            async with adapter.poll_session() as session:
                result = await session.call(tool_name, params)

        Rate limiting and parameter conversion still apply per call. The
        session does NOT retry: a poll loop already owns retry/failure policy,
        and the caller falls back to ``execute_tool`` when the session dies.
        """
        return _PollSession(self)

    async def _wait_for_rate_limit(self) -> None:
        """Enforce sliding-window rate limiting (max calls per 60-second window)."""
        if self.rate_limit <= 0:
            return

        now = time.monotonic()
        window = 60.0

        # Remove timestamps outside the window
        while self._call_timestamps and (now - self._call_timestamps[0]) > window:
            self._call_timestamps.popleft()

        if len(self._call_timestamps) >= self.rate_limit:
            oldest = self._call_timestamps[0]
            wait_time = window - (now - oldest)
            if wait_time > 0:
                logger.info(
                    f"Rate limit reached ({self.rate_limit} calls/min), "
                    f"waiting {wait_time:.1f}s"
                )
                await asyncio.sleep(wait_time)
                # Clean up again after waiting
                now = time.monotonic()
                while (
                    self._call_timestamps and (now - self._call_timestamps[0]) > window
                ):
                    self._call_timestamps.popleft()

    async def _get_spn_fallback_headers(self) -> Optional[Dict[str, str]]:
        """Get SPN (Service Principal) authentication headers as fallback when OBO fails."""
        if urlparse(self.server_url).scheme.lower() != "https":
            return None
        try:
            from src.utils.databricks_auth import get_auth_context

            # Call get_auth_context WITHOUT user_token so it skips OBO and tries SPN → PAT
            group_id = self.server_params.get("group_id")
            auth_context = await get_auth_context(user_token=None, group_id=group_id)
            if auth_context and auth_context.token:
                logger.info(
                    f"SPN/PAT fallback obtained token via auth method: {auth_context.auth_method}"
                )
                return {"Authorization": f"Bearer {auth_context.token}"}
            else:
                logger.warning("SPN/PAT fallback: no auth context available")
                return None
        except Exception as e:
            logger.error(f"Error getting SPN fallback headers: {e}")
            return None

    async def _get_authentication_headers(self) -> Optional[Dict[str, str]]:
        """Get authentication headers using our fallback mechanism."""
        if urlparse(self.server_url).scheme.lower() != "https" and (
            self._spn_fallback_headers
            or self.server_params.get("auth_type")
            in ("databricks_obo", "databricks_spn")
            or "/api/2.0/mcp/" in self.server_url
        ):
            return None
        try:
            # If SPN fallback headers were obtained during discovery (OBO was rejected),
            # use them directly — the OBO token is known to be rejected by this server.
            if self._spn_fallback_headers:
                logger.info(
                    "Using SPN fallback headers (OBO was rejected during discovery)"
                )
                return self._spn_fallback_headers

            # First try using provided headers
            provided_headers = self.server_params.get("headers", {})
            if provided_headers and "Authorization" in provided_headers:
                auth_type = self.server_params.get("auth_type", "unknown")
                has_obo = bool(self.server_params.get("user_token"))
                logger.info(
                    f"Using provided authentication headers (auth_type={auth_type}, has_obo_token={has_obo})"
                )
                provided: Dict[str, str] = provided_headers
                return provided

            # If no provided headers, try to get them using our auth mechanism
            from src.utils.databricks_auth import get_mcp_auth_headers

            logger.info("Getting authentication headers using fallback mechanism")
            headers, error = await get_mcp_auth_headers(
                self.server_url,
                user_token=self.server_params.get("user_token"),
                api_key=self.server_params.get("api_key"),
                include_sse_headers=False,  # Don't include extra headers
            )

            if headers:
                logger.info("Successfully obtained authentication headers via fallback")
                return headers
            else:
                logger.error(f"Failed to get authentication headers: {error}")
                return None

        except Exception as e:
            logger.error(f"Error getting authentication headers: {e}")
            return None

    @property
    def tools(self) -> List[Any]:
        """Get the tools from the adapter."""
        return self._tools if self._tools is not None else []

    async def stop(self) -> None:
        """Stop the adapter and clean up resources."""
        try:
            logger.info("MCPAdapter stopped")
        except Exception as e:
            logger.error(f"Error stopping MCPAdapter: {e}")

    async def close(self) -> None:
        """Alias for stop() for compatibility."""
        await self.stop()


class _PollSession:
    """A single MCP connection reused for many tool calls (see
    :meth:`MCPAdapter.poll_session`). Not for concurrent use — one poll loop,
    one session."""

    def __init__(self, adapter: "MCPAdapter"):
        self._adapter = adapter
        self._stack: Optional[Any] = None
        self._session: Optional[Any] = None

    async def __aenter__(self) -> "_PollSession":
        from contextlib import AsyncExitStack

        from mcp import ClientSession

        adapter = self._adapter
        headers = await adapter._get_authentication_headers()
        if not headers:
            raise ValueError("No authentication headers available")
        clean_headers = {
            "Authorization": headers["Authorization"],
            "User-Agent": get_user_agent(KasalProduct.MCP),
        }

        stack = AsyncExitStack()
        try:
            # Same hard deadline shape as _execute_with_transport: the SDK's
            # connect timeout does not cover initialize.
            async def _open() -> ClientSession:
                if adapter._transport == "sse":
                    from mcp.client.sse import sse_client

                    read_stream, write_stream = await stack.enter_async_context(
                        sse_client(
                            adapter.server_url,
                            headers=clean_headers,
                            timeout=adapter.timeout_seconds,
                        )
                    )
                else:
                    from mcp.client.streamable_http import (
                        streamablehttp_client as connect,
                    )

                    read_stream, write_stream, _ = await stack.enter_async_context(
                        connect(
                            adapter.server_url,
                            headers=clean_headers,
                            timeout=adapter.timeout_seconds,
                        )
                    )
                session = await stack.enter_async_context(
                    ClientSession(read_stream, write_stream)
                )
                await session.initialize()
                return session

            # asyncio.timeout, not wait_for: wait_for would run _open in a
            # separate task, and the anyio cancel scopes the mcp transports
            # enter are task-bound — they must be exited from the task that
            # entered them.
            async with asyncio.timeout(adapter.timeout_seconds):
                self._session = await _open()
        except BaseException:
            # Already failing: close quietly.
            with contextlib.suppress(Exception):
                await stack.aclose()
            raise
        self._stack = stack
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        stack, self._stack, self._session = self._stack, None, None
        if stack is not None:
            try:
                await stack.aclose()
            except Exception as e:  # noqa: BLE001 — a dead transport may
                # protest on close; the session is being dropped either way.
                logger.debug(f"poll session close raised (ignored): {e}")

    async def call(self, tool_name: str, parameters: Dict[str, Any]) -> Any:
        """One tool call over the open session. Raises on any failure —
        no retries here (the poll loop owns that policy)."""
        if self._session is None:
            raise RuntimeError("poll session is not open")
        adapter = self._adapter
        await adapter._wait_for_rate_limit()
        converted = adapter._convert_parameters(tool_name, parameters)
        async with asyncio.timeout(adapter.timeout_seconds):
            result = await self._session.call_tool(tool_name, converted)
        adapter._call_timestamps.append(time.monotonic())
        return result


class MCPTool:
    """
    Wrapper for MCP tools that can be executed via the MCP adapter.
    """

    def __init__(self, tool_wrapper: Dict[str, Any]):
        """Initialize the tool wrapper."""
        self.name = tool_wrapper.get("name", "unknown")
        self.description = tool_wrapper.get("description", "")
        self.input_schema = tool_wrapper.get("input_schema", {})
        self.mcp_tool = tool_wrapper.get("mcp_tool")
        self.adapter = tool_wrapper.get("adapter")

    async def execute(self, parameters: Dict[str, Any]) -> Any:
        """Execute the tool with the given parameters."""
        try:
            if not self.adapter:
                raise ValueError("No MCP adapter available for tool execution")

            result = await self.adapter.execute_tool(self.name, parameters)
            return result

        except Exception as e:
            logger.error(f"Error executing MCP tool {self.name}: {e}")
            raise

    def __str__(self) -> str:
        return f"MCPTool(name={self.name}, description={self.description})"
