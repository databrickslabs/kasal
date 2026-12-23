import asyncio
import concurrent.futures
import contextlib
import hashlib
import json
import logging
import traceback
from typing import TYPE_CHECKING, Any, Dict, Optional

from src.services.tools.mcp_follow import follow_spec_from_config, follow_tool_call

if TYPE_CHECKING:
    from src.services.tools.base import BaseTool
    from src.services.tools.mcp_adapter import MCPAdapter

logger = logging.getLogger(__name__)


def format_mcp_exception(exc: BaseException) -> str:
    """Render an MCP error into its real underlying cause(s).

    The MCP client runs over ``anyio`` task groups, so a failed connection OR a
    failed tool call (403, PERMISSION_DENIED, timeout, …) surfaces as an
    ``ExceptionGroup`` whose ``str()`` is the useless "unhandled errors in a
    TaskGroup (1 sub-exception)". This walks the group (duck-typed on
    ``.exceptions`` so it also works with the 3.9 backport) and joins the leaf
    messages, so logs/traces show e.g. "PERMISSION_DENIED: Unable to get space …"
    instead of the wrapper.
    """
    msgs = []

    def _walk(e: BaseException) -> None:
        subs = getattr(e, "exceptions", None)
        if subs and isinstance(subs, (list, tuple)):
            for sub in subs:
                _walk(sub)
            return
        text = str(e).strip()
        msgs.append(f"{type(e).__name__}: {text}" if text else type(e).__name__)

    _walk(exc)
    unique = list(dict.fromkeys(msgs))  # order-preserving de-duplication
    return "; ".join(unique) or f"{type(exc).__name__}: {exc}"


def _is_image_mime(mime: Optional[str]) -> bool:
    return bool(mime) and str(mime).lower().startswith("image/")


def _format_resource_link(uri: str, name: Optional[str], mime: Optional[str]) -> str:
    """A markdown image line for image resources, else a plain link line, so the
    agent can carry it into the final deliverable (A2UI image/album components or
    inline links) instead of losing it."""
    label = name or uri
    return f"![{label}]({uri})" if _is_image_mime(mime) else f"[{label}]({uri})"


def _format_content_block(block: Any) -> Optional[str]:
    """Render a single MCP content block as agent-friendly text.

    Duck-typed (the exact classes vary by MCP SDK version):
    - text                                  -> the text
    - embedded resource with text           -> the text
    - resource link / resource with a uri   -> markdown image line (images) or link
    - inline image / audio / blob (no uri)  -> a compact placeholder; NEVER the
      base64 payload, which would flood the LLM context window
    """
    text = getattr(block, "text", None)
    if isinstance(text, str):
        return text

    btype = str(getattr(block, "type", "") or "").lower()

    # Embedded resource: may carry inline text, a uri, or an inline blob.
    resource = getattr(block, "resource", None)
    if resource is not None:
        rtext = getattr(resource, "text", None)
        if isinstance(rtext, str):
            return rtext
        ruri = getattr(resource, "uri", None)
        rmime = getattr(resource, "mimeType", None)
        if ruri:
            return _format_resource_link(str(ruri), getattr(block, "name", None), rmime)
        if getattr(resource, "blob", None) is not None:
            return f"[resource: {rmime or 'application/octet-stream'}]"

    # Resource link (newer MCP) — carries a uri directly.
    uri = getattr(block, "uri", None)
    if uri:
        return _format_resource_link(
            str(uri), getattr(block, "name", None), getattr(block, "mimeType", None)
        )

    # Inline binary (image/audio) — placeholder only, never the base64 data.
    if btype in ("image", "audio") or getattr(block, "data", None) is not None:
        mime = getattr(block, "mimeType", None) or btype or "binary"
        return f"[{btype or 'binary'}: {mime}]"

    return None


def _format_mcp_tool_result(result: Any) -> str:
    """Normalize an MCP CallToolResult into agent-friendly text.

    Prefers structured JSON output, surfaces tool errors (``isError``), preserves
    resource links/images as markdown image lines, and replaces inline binary
    payloads with compact placeholders — so nothing is silently dropped and the
    LLM context is never flooded with base64. Falls back to ``str(result)`` for
    unknown shapes.
    """
    if result is None:
        return ""

    is_error = bool(getattr(result, "isError", False))

    def _flag(body: str) -> str:
        return f"Tool error: {body}" if is_error else body

    # Modern MCP servers can return structured JSON alongside/instead of content.
    structured = getattr(result, "structuredContent", None)
    if structured is not None:
        try:
            # ensure_ascii=False: the default turns every non-ASCII character
            # into ``\uXXXX`` — six characters and ~5 tokens for one letter. A
            # run whose searches surfaced Russian pages paid 129k tokens for
            # tool results worth 56k, overflowed a 131k window and died; and at
            # 1.4 chars/token the escaped form also hid from the context trim,
            # which assumes 3.4. The model reads UTF-8.
            return _flag(json.dumps(structured, ensure_ascii=False, default=str))
        except Exception:
            return _flag(str(structured))

    content = getattr(result, "content", None)
    if content:
        parts = [r for block in content if (r := _format_content_block(block))]
        return _flag("\n".join(parts) if parts else str(result))

    return _flag(str(result))


# Dictionary to track all active MCP adapters
_active_mcp_adapters: Dict[str, Any] = {}

# Connection pool for MCP adapters to reuse connections
_mcp_connection_pool: Dict[str, "MCPAdapter"] = {}


def _adapter_is_healthy(adapter: Any) -> bool:
    """Whether a pooled adapter can be reused for tool discovery.

    ``MCPAdapter.initialize()`` sets ``_initialized = True`` even when
    discovery FAILS (it records ``initialization_error`` and leaves an empty
    tool list), so ``_initialized`` alone cannot distinguish a working
    connection from a dead one. A failed adapter must never be reused —
    otherwise one transient failure (e.g. a 404/"Session terminated"
    handshake) pins 0 tools for that server until the process restarts.
    """
    return bool(
        getattr(adapter, "_initialized", False)
        and not getattr(adapter, "initialization_error", None)
        and getattr(adapter, "tools", None)
    )


async def get_or_create_mcp_adapter(
    server_params: Dict[str, Any], adapter_id: Optional[str] = None
) -> "MCPAdapter":
    """
    Get an existing MCP adapter from the connection pool or create a new one.
    This improves performance by reusing existing connections when possible.

    Args:
        server_params: Dictionary containing MCP server configuration
        adapter_id: Optional adapter ID for registration tracking

    Returns:
        MCPAdapter instance (reused from pool or newly created)
    """
    global _mcp_connection_pool

    # Create a unique key for this server configuration
    # Include URL and auth type to ensure different auth contexts get different adapters
    server_url = server_params.get("url", "stdio")
    auth_type = server_params.get("auth_type", "default")

    # For stdio transport, include the command in the key
    if server_params.get("transport") == "stdio" and server_params.get("command"):
        command_str = (
            " ".join(server_params["command"])
            if isinstance(server_params["command"], list)
            else server_params["command"]
        )
        pool_key = f"stdio_{command_str}"
    else:
        # For HTTP-based servers, key by URL + auth type + a fingerprint of the
        # ACTUAL credential being sent. A pooled connection's server-side identity
        # is fixed when it is opened, so sharing one connection across callers is
        # only safe when they authenticate as the SAME principal. For OBO this is
        # per-USER — without the fingerprint, user A's pooled Genie connection is
        # reused for user B, and B's query against a conversation A created fails
        # with "PERMISSION_DENIED: ... does not own conversation". The fingerprint
        # also rotates the key when an OBO token refreshes, so a stale (expired)
        # connection is never reused. Hashing keeps the raw token out of keys/logs.
        auth_material = (
            (server_params.get("headers") or {}).get("Authorization")
            or server_params.get("user_token")
            or ""
        )
        identity_fp = (
            hashlib.sha256(auth_material.encode()).hexdigest()[:12]
            if auth_material
            else "noauth"
        )
        pool_key = f"{server_url}_{auth_type}_{identity_fp}"

    # Check if we have a valid adapter in the pool
    if pool_key in _mcp_connection_pool:
        adapter = _mcp_connection_pool[pool_key]
        # Verify the adapter is still initialized and functional
        if _adapter_is_healthy(adapter):
            logger.info(f"Reusing MCP adapter from pool for key: {pool_key}")
            # Still register it with the specific adapter_id if provided
            if adapter_id:
                register_mcp_adapter(adapter_id, adapter)
            return adapter
        else:
            # Remove stale/failed adapter from pool and reconnect
            logger.warning(f"Removing stale adapter from pool for key: {pool_key}")
            del _mcp_connection_pool[pool_key]

    # Create new adapter
    logger.info(f"Creating new MCP adapter for key: {pool_key}")
    from src.services.tools.mcp_adapter import MCPAdapter

    adapter = MCPAdapter(server_params)
    await adapter.initialize()

    # Pool only healthy adapters for reuse. A failed discovery is still
    # returned to the caller (so its initialization_error surfaces as a
    # warning), but must not poison the pool — the next run retries fresh.
    if _adapter_is_healthy(adapter):
        _mcp_connection_pool[pool_key] = adapter

    # Also register it for tracking if adapter_id provided
    if adapter_id:
        register_mcp_adapter(adapter_id, adapter)

    return adapter


def register_mcp_adapter(adapter_id: str, adapter: Any) -> None:
    """
    Register an MCP adapter for tracking

    Args:
        adapter_id: A unique identifier for the adapter
        adapter: The MCP adapter to register
    """
    global _active_mcp_adapters
    _active_mcp_adapters[adapter_id] = adapter
    logger.info(f"Registered MCP adapter with ID {adapter_id}")


async def stop_all_adapters() -> None:
    """
    Stop all active MCP adapters that have been registered (async version)

    This function is used during cleanup to ensure that all MCP resources
    are properly released, especially important for stdio adapters that
    could otherwise leave lingering processes.
    """
    global _active_mcp_adapters, _mcp_connection_pool
    logger.info(f"Stopping all MCP adapters, count: {len(_active_mcp_adapters)}")

    # First, stop all pooled adapters
    for pool_key, adapter in list(_mcp_connection_pool.items()):
        try:
            logger.info(f"Stopping pooled MCP adapter: {pool_key}")
            await stop_mcp_adapter(adapter)
        except Exception as e:
            logger.error(f"Error stopping pooled adapter {pool_key}: {str(e)}")

    # Clear the connection pool
    _mcp_connection_pool.clear()

    # Make a copy of the keys since we'll be modifying the dictionary
    adapter_ids = list(_active_mcp_adapters.keys())

    for adapter_id in adapter_ids:
        tracked = _active_mcp_adapters.get(adapter_id)
        if tracked:
            try:
                logger.info(f"Stopping MCP adapter: {adapter_id}")
                await stop_mcp_adapter(tracked)
                # Remove from tracked adapters
                del _active_mcp_adapters[adapter_id]
            except Exception as e:
                logger.error(f"Error stopping MCP adapter {adapter_id}: {str(e)}")
                # Still try to remove from tracking
                with contextlib.suppress(KeyError):
                    del _active_mcp_adapters[adapter_id]

    # Reset the dictionary
    _active_mcp_adapters.clear()
    logger.info("All MCP adapters stopped")


def create_kasal_tool_from_mcp(mcp_tool_dict: Dict[str, Any]) -> "BaseTool":
    """
    Create a CrewAI tool from an MCP tool dictionary.

    Args:
        mcp_tool_dict: Dictionary containing MCP tool information

    Returns:
        CrewAI tool instance
    """
    from typing import Type

    from pydantic import BaseModel, Field

    from src.services.tools.base import BaseTool
    from src.services.tools.mcp_adapter import MCPTool

    # Create MCPTool wrapper
    mcp_tool_wrapper = MCPTool(mcp_tool_dict)

    # Create a dynamic input schema based on the MCP tool's input schema
    input_schema = mcp_tool_wrapper.input_schema or {}

    # Create fields for the Pydantic model
    fields = {}
    annotations = {}
    properties = input_schema.get("properties", {})
    required = input_schema.get("required", [])

    for field_name, field_info in properties.items():
        field_type = str  # Default to string
        field_description = field_info.get("description", f"{field_name} parameter")
        # A param the MCP server lists as "required" but that ALSO declares a
        # `default` (incl. null) or is nullable is effectively OPTIONAL. Forcing
        # it makes the LLM fabricate a value: managed-Genie `query_space` marks
        # `conversation_id` required despite `default: null`, so the agent invents
        # e.g. "discovery-session"; Genie then rejects it with "PERMISSION_DENIED:
        # ... does not own conversation discovery-session", which surfaces to the
        # user as "unhandled errors in a TaskGroup (1 sub-exception)". Models that
        # happen to omit/null it (e.g. gpt-5.3) work; Claude does not. Drop such
        # params from `required` so the agent can omit them (→ None → server uses
        # its default / starts a fresh conversation).
        has_default = "default" in field_info
        is_nullable = field_info.get("type") == "null" or any(
            isinstance(s, dict) and s.get("type") == "null"
            for s in field_info.get("anyOf", [])
        )
        is_required = (field_name in required) and not has_default and not is_nullable

        # Add type annotation
        annotations[field_name] = field_type

        if is_required:
            fields[field_name] = Field(..., description=field_description)
        else:
            fields[field_name] = Field(default=None, description=field_description)

    # If no fields, add a dummy field
    if not fields:
        annotations["dummy"] = str
        fields["dummy"] = Field(default="", description="Dummy field")

    # Create dynamic Pydantic model with annotations
    DynamicToolInput = type(
        f"{mcp_tool_wrapper.name}_Input",
        (BaseModel,),
        {"__annotations__": annotations, **fields},
    )

    # Create the custom tool class
    class MCPCrewAITool(BaseTool):
        name: str = mcp_tool_wrapper.name
        description: str = mcp_tool_wrapper.description
        args_schema: Type[BaseModel] = DynamicToolInput
        _mcp_tool_wrapper: MCPTool  # set in __init__ (pydantic private attr)

        def __init__(self) -> None:
            super().__init__()  # type: ignore[call-arg]  # pydantic plugin: defaults live on the subclass
            self._mcp_tool_wrapper = mcp_tool_wrapper

        def _run(self, **kwargs: Any) -> str:
            """Execute the MCP tool."""
            try:
                # Remove dummy field if it exists
                kwargs.pop("dummy", None)

                # Helper function to run async code in a fresh event loop
                def run_async_in_new_loop(params: Dict[str, Any]) -> Any:
                    """Run the async function in a completely isolated event loop."""
                    new_loop = asyncio.new_event_loop()
                    asyncio.set_event_loop(new_loop)
                    try:
                        # follow_tool_call executes the tool and, when the
                        # SERVER'S OWN follow configuration declares this tool
                        # as the start of a start+poll pair (e.g. the managed
                        # Genie presets), blocks until the work completes — for
                        # every other tool it's a single execute(), unchanged.
                        return new_loop.run_until_complete(
                            follow_tool_call(
                                self._mcp_tool_wrapper, params, follow_spec_from_config
                            )
                        )
                    except Exception as e:
                        logger.error(
                            f"Error in async execution for {self._mcp_tool_wrapper.name}: {e}"
                        )
                        logger.error(traceback.format_exc())
                        raise
                    finally:
                        new_loop.close()

                # Check if there's already an event loop running
                try:
                    asyncio.get_running_loop()
                    # TRIPWIRE: this thread is running an event loop, and the
                    # .result() below BLOCKS it — for a followed Genie call, for
                    # minutes. Every runtime path executes tools on a worker
                    # thread (asyncio.to_thread in runtime/agent.py / crew.py),
                    # so this branch should never fire; if this warning appears,
                    # some new caller is invoking a tool on a loop thread and
                    # must be moved off it.
                    logger.warning(
                        f"MCP tool {self._mcp_tool_wrapper.name} invoked on an "
                        "event-loop thread; executing in a side thread but the "
                        "caller blocks — move this call path off the loop."
                    )
                    with concurrent.futures.ThreadPoolExecutor() as executor:
                        result = executor.submit(run_async_in_new_loop, kwargs).result()
                except RuntimeError:
                    # No event loop running, we can execute directly
                    logger.debug(
                        f"No running event loop, executing directly for {self._mcp_tool_wrapper.name}"
                    )
                    result = run_async_in_new_loop(kwargs)

                # Normalize the MCP result into agent-friendly text: prefer
                # structured JSON, surface errors, keep resource/image links as
                # markdown image lines, and replace inline binary with compact
                # placeholders (never raw base64).
                if hasattr(result, "content") or hasattr(result, "structuredContent"):
                    return _format_mcp_tool_result(result)
                return str(result)
            except Exception as e:
                logger.error(
                    f"Error executing MCP tool {self._mcp_tool_wrapper.name}: {e}"
                )
                logger.error(traceback.format_exc())
                return f"Error: {str(e)}"

    # Return an instance of the tool
    return MCPCrewAITool()


async def stop_mcp_adapter(adapter: Any) -> None:
    """
    Safely stop an MCP adapter (async version)

    Args:
        adapter: The MCP adapter to stop
    """
    try:
        logger.info("Stopping MCP adapter")

        if adapter is None:
            logger.warning("Attempted to stop None adapter")
            return

        # Check if this is an async adapter (including OAuthMCPAdapter)
        if hasattr(adapter, "stop") and asyncio.iscoroutinefunction(adapter.stop):
            # Async adapter
            await adapter.stop()
        elif hasattr(adapter, "close") and asyncio.iscoroutinefunction(adapter.close):
            # OAuthMCPAdapter uses close()
            await adapter.close()
        elif hasattr(adapter, "stop"):
            # Sync adapter - run in thread pool
            loop = asyncio.get_event_loop()
            await loop.run_in_executor(None, adapter.stop)

        # Add extra cleanup steps to ensure clean shutdown
        if hasattr(adapter, "_connections"):
            for conn in adapter._connections:
                try:
                    if hasattr(conn, "close"):
                        conn.close()
                except Exception as conn_error:
                    logger.warning(f"Error closing connection: {conn_error}")

        logger.info("MCP adapter stopped successfully")
    except Exception as e:
        logger.error(f"Error stopping MCP adapter: {e}")
        import traceback

        logger.error(traceback.format_exc())
