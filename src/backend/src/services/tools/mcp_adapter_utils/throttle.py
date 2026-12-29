"""How hard the MCP adapter may hit one server.

Two limits: a concurrency gate per server, shared by every adapter and thread,
and a per-adapter sliding window of calls per minute.
"""

import asyncio
import logging
import threading
import time
from typing import Deque, Dict

logger = logging.getLogger(__name__)

# Cap concurrent in-flight calls PER SERVER across all tools and threads.
# CrewAI can emit many parallel tool_calls in one model response, and each MCP
# execution runs in its own thread + event loop — an unthrottled stampede gets
# the whole batch 429-rate-limited by managed endpoints (observed: 18 calls in
# ~3s against /api/2.0/mcp/sql, all rejected). A threading semaphore (not an
# asyncio one) coordinates across those per-call event loops.
MAX_CONCURRENT_CALLS_PER_SERVER = 3
_SERVER_CALL_GATES: Dict[str, threading.BoundedSemaphore] = {}
_SERVER_CALL_GATES_LOCK = threading.Lock()

#: The window ``rate_limit`` counts calls over, in seconds.
_RATE_WINDOW_SECONDS = 60.0


def server_call_gate(server_url: str) -> threading.BoundedSemaphore:
    """The shared per-server concurrency gate (created on first use)."""
    with _SERVER_CALL_GATES_LOCK:
        gate = _SERVER_CALL_GATES.get(server_url)
        if gate is None:
            gate = threading.BoundedSemaphore(MAX_CONCURRENT_CALLS_PER_SERVER)
            _SERVER_CALL_GATES[server_url] = gate
        return gate


def _drop_expired(timestamps: Deque[float], now: float) -> None:
    """Forget the calls that fell out of the window."""
    while timestamps and (now - timestamps[0]) > _RATE_WINDOW_SECONDS:
        timestamps.popleft()


async def wait_for_rate_limit(timestamps: Deque[float], rate_limit: int) -> None:
    """Wait until one more call fits in the window (``rate_limit`` calls per
    60 seconds; 0 or less means no limit). ``timestamps`` holds the adapter's
    recent calls, oldest first, and is pruned in place."""
    if rate_limit <= 0:
        return

    now = time.monotonic()
    _drop_expired(timestamps, now)
    if len(timestamps) < rate_limit:
        return

    wait_time = _RATE_WINDOW_SECONDS - (now - timestamps[0])
    if wait_time > 0:
        logger.info(
            "Rate limit reached (%s calls/min), waiting %.1fs", rate_limit, wait_time
        )
        await asyncio.sleep(wait_time)
        _drop_expired(timestamps, time.monotonic())
