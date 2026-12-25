"""
Server-Sent Events (SSE) API router for real-time updates.

Provides SSE endpoints for:
- Execution status updates
- Trace streaming
- HITL notifications
"""

from dataclasses import dataclass
from typing import Annotated, Any, Dict, Mapping, Optional

from fastapi import APIRouter, Depends, Query, Request
from fastapi.responses import StreamingResponse

from src.core.exceptions import NotFoundError
from src.core.logger import LoggerManager
from src.core.sse_manager import (
    DEFAULT_HEARTBEAT_SECONDS,
    bounded_event_stream,
    event_stream_generator,
    sse_manager,
)
from src.dependencies.admin_auth import SystemAdminUserDep
from src.dependencies.providers import GroupContextDep, SessionDep
from src.services.execution.service import ExecutionService
from src.utils.user_context import GroupContext

logger = LoggerManager.get_instance().system

router = APIRouter(prefix="/sse", tags=["Server-Sent Events"])

# HTTP/2-safe headers for SSE streaming responses.
# IMPORTANT: Do NOT include "Connection: keep-alive" — it is a hop-by-hop
# header forbidden in HTTP/2 (RFC 7540 §8.1.2.2). Sending it through an
# HTTP/2 reverse proxy (e.g., Databricks Apps) causes
# ERR_HTTP2_PROTOCOL_ERROR and kills the stream immediately.
#
# "Content-Encoding: none" is borrowed from Databricks AppKit — it tells
# the HTTP/2 proxy NOT to buffer/compress the response, which is critical
# for SSE to stream through without being held back.
SSE_HEADERS = {
    "Cache-Control": "no-cache, no-transform",
    "Content-Encoding": "none",  # Prevent proxy buffering/compression
    "X-Accel-Buffering": "no",  # Disable buffering in nginx / envoy
    "X-Content-Type-Options": "nosniff",
}

# Default heartbeat cadence for the stream endpoints (well inside the Databricks
# Apps proxy's idle window). An explicit ?heartbeat= query param always wins.
_DEFAULT_HEARTBEAT = DEFAULT_HEARTBEAT_SECONDS
_DEFAULT_GEN_HEARTBEAT = 10


@dataclass(frozen=True)
class _StreamWindow:
    """A stream's lifetime and keep-alive interval, read from the query string."""

    lifetime: int
    heartbeat: int


def _job_stream_window(
    timeout: int = Query(3600, ge=30, le=7200, description="Stream timeout in seconds"),
    heartbeat: int = Query(
        _DEFAULT_HEARTBEAT, ge=5, le=120, description="Heartbeat interval in seconds"
    ),
) -> _StreamWindow:
    """Query parameters of the per-job stream."""
    return _StreamWindow(lifetime=timeout, heartbeat=heartbeat)


def _all_stream_window(
    timeout: int = Query(3600, ge=30, le=7200),
    heartbeat: int = Query(_DEFAULT_HEARTBEAT, ge=5, le=120),
) -> _StreamWindow:
    """Query parameters of the all-executions stream."""
    return _StreamWindow(lifetime=timeout, heartbeat=heartbeat)


def _generation_stream_window(
    timeout: int = Query(300, ge=30, le=600, description="Stream timeout in seconds"),
    heartbeat: int = Query(
        _DEFAULT_GEN_HEARTBEAT, ge=5, le=60, description="Heartbeat interval in seconds"
    ),
) -> _StreamWindow:
    """Query parameters of the progressive-generation stream."""
    return _StreamWindow(lifetime=timeout, heartbeat=heartbeat)


def _parse_last_event_id(request: Request) -> Optional[int]:
    """Extract Last-Event-ID from request headers (sent by EventSource on reconnect)."""
    # Native retries send a header; a newly constructed EventSource cannot
    # set headers, so allow its replay cursor in the URL. Ownership checks on
    # the stream and replay buffer apply identically to both transports.
    raw = request.headers.get("last-event-id") or request.query_params.get(
        "last_event_id"
    )
    if isinstance(raw, str) and raw:
        try:
            return int(raw)
        except (ValueError, TypeError):
            pass
    return None


#: Request headers worth a log line. Never the whole set: behind the Databricks
#: proxy it carries the user's forwarded access token, and elsewhere
#: Authorization and cookies (audit F08).
_LOGGABLE_HEADERS = frozenset(
    {
        "user-agent",
        "accept",
        "cache-control",
        "last-event-id",
        "x-forwarded-for",
        "x-forwarded-host",
        "x-forwarded-proto",
    }
)


def _loggable_headers(headers: Mapping[str, str]) -> Dict[str, str]:
    """The allowlisted subset of a request's headers, for diagnostics."""
    return {k: v for k, v in headers.items() if k.lower() in _LOGGABLE_HEADERS}


def _require_owned(stream_id: str, group_context: GroupContext) -> None:
    """A generation (or a job id handed to the generation routes) belongs to
    a workspace; only that workspace's callers may read it. Unknown ids read
    as not found — the id space is not an authorization (audit F04)."""
    owner = sse_manager.job_owner(stream_id)
    if owner is None or owner not in (group_context.group_ids or []):
        logger.warning(
            f"[SSE_STREAM] access denied | id={stream_id} | "
            f"caller_groups={group_context.group_ids}"
        )
        raise NotFoundError(f"Generation {stream_id} not found")


@router.get("/executions/{job_id}/stream")
async def stream_execution_updates(
    request: Request,
    job_id: str,
    group_context: GroupContextDep,
    session: SessionDep,
    window: Annotated[_StreamWindow, Depends(_job_stream_window)],
) -> StreamingResponse:
    """
    Stream real-time updates for a specific execution via Server-Sent Events.

    Supports automatic reconnection with event replay: when the connection
    drops (common behind HTTP/2 proxies like Databricks Apps), the browser
    reconnects with ``Last-Event-ID`` and the server replays missed events.
    """
    # SECURITY: the per-job stream carries the execution's live traces/outputs
    # (which include group_id/group_email/output). Verify the execution belongs
    # to one of the caller's groups before streaming. Deny on a positive
    # cross-tenant mismatch (a not-yet-persisted job is allowed, mirroring the
    # flow-execution read path).
    group_ids = group_context.group_ids or []
    execution = await ExecutionService(session=session).get_run_by_job_id(job_id)
    # Affirmative ownership, from the persisted row when there is one and from
    # the registered owner for a job or generation not yet persisted. This
    # used to deny only a POSITIVE foreign match, so an id with no row — a
    # generation id, a not-yet-persisted job — streamed to anyone (R2-01).
    owner = getattr(execution, "group_id", None) if execution else None
    owner = owner or sse_manager.job_owner(job_id)
    if owner is None or owner not in group_ids:
        logger.warning(
            f"[SSE_STREAM] access denied | job={job_id} | caller_groups={group_ids}"
        )
        raise NotFoundError(f"Execution {job_id} not found")

    last_event_id = _parse_last_event_id(request)

    logger.info(
        f"[SSE_STREAM] per-job endpoint hit | job={job_id} | "
        f"timeout={window.lifetime}s | heartbeat={window.heartbeat}s | "
        f"last_event_id={last_event_id}"
    )

    return StreamingResponse(
        bounded_event_stream(
            event_stream_generator(
                job_id,
                heartbeat_interval=window.heartbeat,
                last_event_id=last_event_id,
            ),
            window.lifetime,
        ),
        media_type="text/event-stream",
        headers=SSE_HEADERS,
    )


@router.get("/executions/stream-all")
async def stream_all_executions(
    request: Request,
    group_context: GroupContextDep,
    window: Annotated[_StreamWindow, Depends(_all_stream_window)],
) -> StreamingResponse:
    """
    Stream updates for all executions in the user's groups.

    Supports automatic reconnection with event replay (see per-job endpoint).
    """
    last_event_id = _parse_last_event_id(request)
    group_ids = group_context.group_ids or []
    stream_id = f"all_groups_{'-'.join(sorted(group_ids))}"

    logger.info(
        f"[SSE_STREAM] stream-all endpoint hit | groups={group_ids} | "
        f"stream_id={stream_id} | timeout={window.lifetime}s | "
        f"heartbeat={window.heartbeat}s | "
        f"last_event_id={last_event_id} | "
        f"headers={_loggable_headers(request.headers)}"
    )

    return StreamingResponse(
        bounded_event_stream(
            event_stream_generator(
                stream_id,
                heartbeat_interval=window.heartbeat,
                last_event_id=last_event_id,
                # What this subscription may see: its own workspaces' runs. The
                # fan-out and the replay buffer both filter on it (audit F04).
                group_ids=group_ids,
            ),
            window.lifetime,
        ),
        media_type="text/event-stream",
        headers=SSE_HEADERS,
    )


@router.get("/generations/{generation_id}/stream")
async def stream_generation_updates(
    request: Request,
    generation_id: str,
    group_context: GroupContextDep,
    window: Annotated[_StreamWindow, Depends(_generation_stream_window)],
) -> StreamingResponse:
    """
    Stream real-time updates for a progressive crew generation via SSE.

    Supports automatic reconnection with event replay.
    """
    _require_owned(generation_id, group_context)
    last_event_id = _parse_last_event_id(request)

    logger.info(
        f"[SSE_STREAM] generation endpoint hit | id={generation_id} | "
        f"timeout={window.lifetime}s | heartbeat={window.heartbeat}s | "
        f"last_event_id={last_event_id}"
    )

    return StreamingResponse(
        bounded_event_stream(
            event_stream_generator(
                generation_id,
                heartbeat_interval=window.heartbeat,
                last_event_id=last_event_id,
            ),
            window.lifetime,
        ),
        media_type="text/event-stream",
        headers=SSE_HEADERS,
    )


@router.get("/generations/{generation_id}/result", response_model=None)
async def get_generation_result(
    generation_id: str,
    group_context: GroupContextDep,
) -> Dict[str, Any]:
    """
    Non-streaming fallback to recover a generation's terminal outcome.

    The chat fast path completes in well under a second and the Databricks
    Apps proxy drops the first SSE connect of a page often enough that the
    client can miss the ``generation_complete`` event — which is the sole
    carrier of the ``execution_id``. Without it the run is orphaned and the
    chat appears dead until the user submits again. The frontend polls this
    endpoint when the stream fails or stalls; it reads the same replay buffer
    the stream replays from, so it returns the buffered terminal event over
    plain HTTP.

    Returns:
        ``{"status": "completed"|"failed", ...event data...}`` once the
        terminal event is buffered, or ``{"status": "pending"}`` while the
        generation is still in flight / not yet known.
    """
    _require_owned(generation_id, group_context)
    event = sse_manager.get_terminal_event(
        generation_id, group_ids=group_context.group_ids or []
    )
    if event is None:
        return {"status": "pending", "generation_id": generation_id}

    payload: Dict[str, Any] = (
        dict(event.data) if isinstance(event.data, dict) else {"data": event.data}
    )
    payload.setdefault("generation_id", generation_id)
    # Normalize a top-level status so the client can branch without inspecting
    # the SSE event name.
    if event.event == "generation_failed":
        payload.setdefault("status", "failed")
    else:
        payload.setdefault("status", "completed")
    return payload


@router.get("/stats", response_model=None)
async def get_sse_stats(admin: SystemAdminUserDep) -> Dict[str, Any]:
    """
    Get SSE connection statistics.

    Useful for monitoring and debugging SSE connections.

    Returns:
        Statistics about active SSE connections
    """
    return sse_manager.get_statistics()


@router.get("/health", response_model=None)
async def sse_health() -> Dict[str, Any]:
    """
    Health check endpoint for SSE infrastructure.

    Returns:
        Health status
    """
    stats = sse_manager.get_statistics()
    return {
        "status": "healthy",
        "active_connections": stats["total_connections"],
        "active_streams": len(stats["active_jobs"]),
    }
