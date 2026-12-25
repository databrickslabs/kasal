"""The trace rows of one in-process chat run, and the writes that land them.

Split out of ``chat/service.py`` (over the file-size limit). ``emit`` runs sync
bus handlers in a worker thread (and parallel native tool calls emit from a pool
thread), so the async DB write + SSE broadcast is bridged onto THIS run's loop —
the same loop the SSE clients live on — via ``run_coroutine_threadsafe``.
"""

from __future__ import annotations

import asyncio
import concurrent.futures
import logging
from datetime import UTC, datetime
from typing import Dict, List, Optional

from src.core.logger import LoggerManager
from src.services.chat.run_trace_writer import RunTraceWriter, await_pending_persists
from src.services.chat.turn_setup import ChatTurn
from src.services.execution.config.auto_model import link_run_row

# These lines were written in chat/service.py and still log under its name.
logger = logging.getLogger("src.services.chat.service")
# The terminal steps of a run log here too: this module's logger does not reach
# system.log, and a run that answered but never reached COMPLETED was invisible.
_system_log = LoggerManager.get_instance().system

TraceRow = Dict[str, object]


class ChatRunTracer:
    """Builds this run's trace rows and schedules their persistence."""

    def __init__(self, turn: ChatTurn, writer: RunTraceWriter) -> None:
        self._turn = turn
        try:
            self.main_loop: Optional[asyncio.AbstractEventLoop] = (
                asyncio.get_running_loop()
            )
        except RuntimeError:
            self.main_loop = None
        # Futures for every scheduled trace write, awaited before the run is
        # marked COMPLETED so a fire-and-forget write is never dropped (the
        # crew/flow OTel exporter flushes before the subprocess exits — this
        # is the in-process equivalent).
        self.pending: List[concurrent.futures.Future[None]] = []
        # Per-run trace writer: one private session for all of this run's
        # trace writes, serialized internally (see RunTraceWriter).
        self._writer = writer

    def schedule(self, trace_data: TraceRow) -> None:
        if self.main_loop is None:
            logger.warning("[light_agent] no main loop — trace dropped")
            return
        try:
            fut = asyncio.run_coroutine_threadsafe(
                self._writer.persist(trace_data), self.main_loop
            )
            self.pending.append(fut)
            fut.add_done_callback(lambda f: f.exception())  # drain, never raise
        except Exception as sched_err:  # noqa: BLE001
            logger.warning(
                "[light_agent] trace schedule FAILED: %s",
                sched_err,
                exc_info=True,
            )

    def base(
        self,
        event_type: str,
        output: Dict[str, object],
        tool_name: str,
        metadata: Optional[Dict[str, object]] = None,
    ) -> TraceRow:
        """A trace row of this run; ``metadata`` is added to its trace_metadata
        after the row joins the run's Auto decision."""
        turn = self._turn
        trace_metadata: Dict[str, object] = {
            "agent_role": turn.role,
            "tool_name": tool_name,
            "turn_key": turn.turn_key,
        }
        td: TraceRow = {
            "job_id": turn.execution_id,
            "event_source": turn.role,
            "event_context": turn.trace_context,
            "event_type": event_type,
            "created_at": datetime.now(UTC).replace(tzinfo=None),
            "output": output,
            "trace_metadata": trace_metadata,
        }
        if turn.group_id and turn.group_id != "default":
            td["group_id"] = turn.group_id
        if turn.group_email:
            td["group_email"] = turn.group_email
        link_run_row(td, turn.execution_id)  # under the run's Auto decision
        trace_metadata.update(metadata or {})
        return td

    async def flush(self, timeout: float) -> None:
        """Wait for the scheduled writes (bounded), then release the run's private
        trace session. Bounded so a slow/hung write never wedges completion."""
        execution_id = self._turn.execution_id
        try:
            async with asyncio.timeout(timeout):
                await await_pending_persists(self.pending, execution_id)
        except TimeoutError:
            _system_log.warning(
                "[light_agent] trace flush timed out for %s; "
                "some traces may be written after completion",
                execution_id,
            )
        await self._writer.close()
