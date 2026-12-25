"""What one chat run streams to the browser while it runs: token chunks and A2UI deltas.

Split out of ``chat/service.py`` (over the file-size limit) as one seam.

Token chunks (chat live-typing): chunk events fire on the LLM worker thread
(kickoff runs under asyncio.to_thread), so they are buffered here and flushed onto
the main loop in ~50ms frames: one SSE event per frame instead of one per token,
which keeps the per-client queue (maxsize 100) and the wire chatty-but-sane.
skip_replay: chunks are ephemeral — replaying them after a reconnect is useless
and would evict trace/status history from the replay buffer. Scoped to THIS run
via ``source is agent_llm`` (fresh LLM instance per build — same guarantee the
LLM handlers rely on).
"""

from __future__ import annotations

import asyncio
import logging
import threading
from typing import Dict, List, Optional

from src.services.chat.run_handlers import RunIdentity

# These lines were written in chat/service.py and still log under its name.
logger = logging.getLogger("src.services.chat.service")


class ChatRunStream:
    """The SSE side of one chat run."""

    def __init__(
        self,
        *,
        execution_id: str,
        run: RunIdentity,
        main_loop: Optional[asyncio.AbstractEventLoop],
    ) -> None:
        self._execution_id = execution_id
        self._run = run
        self._main_loop = main_loop
        self._chunk_buf: List[str] = []
        self._chunk_scheduled = False
        self._chunk_seq = 0
        self._chunk_lock = threading.Lock()
        self._delta_seq = 0

    async def on_a2ui_delta(self, msg: Dict[str, object]) -> None:
        """Ship the surface AS IT IS COMPOSED.

        Set up before the agent runs, because the instant shell needs it BEFORE
        there is an answer. skip_replay because the finished surface is the
        durable record — a client that reconnects mid-compose gets the whole
        thing on completion, so replaying half a deck at it would only fight the
        real one.
        """
        try:
            from src.core.sse_manager import SSEEvent, sse_manager
            from src.services.a2ui.stream import is_snapshot

            seq = self._delta_seq
            self._delta_seq += 1
            # Snapshots (createSurface / deleteSurface) REPLAY;
            # incremental batches do not. The instant shell goes out
            # before the browser can even open its event stream — it
            # only learns the job id from the POST that starts the run
            # — so a non-replayable shell is one nobody ever receives.
            await sse_manager.broadcast_to_job(
                self._execution_id,
                SSEEvent(
                    data={
                        "job_id": self._execution_id,
                        "seq": seq,
                        "message": msg,
                    },
                    event="a2ui_delta",
                ),
                skip_replay=not is_snapshot(msg),
            )
        except Exception as sse_err:  # noqa: BLE001
            logger.debug("[light_agent] a2ui_delta broadcast skipped: %s", sse_err)

    async def flush_chunks(self) -> None:
        await asyncio.sleep(0.05)
        with self._chunk_lock:
            self._chunk_scheduled = False
            text = "".join(self._chunk_buf)
            self._chunk_buf.clear()
            seq = self._chunk_seq
            self._chunk_seq += 1
        if not text:
            return
        try:
            from src.core.sse_manager import SSEEvent, sse_manager

            await sse_manager.broadcast_to_job(
                self._execution_id,
                SSEEvent(
                    data={
                        "job_id": self._execution_id,
                        "chunk": text,
                        "seq": seq,
                    },
                    event="llm_chunk",
                ),
                skip_replay=True,
            )
        except Exception as sse_err:  # noqa: BLE001
            logger.debug("[light_agent] llm_chunk broadcast skipped: %s", sse_err)

    def on_llm_chunk(self, source: object, event: object) -> None:
        try:
            agent_llm = self._run.agent_llm
            if agent_llm is None or source is not agent_llm:
                return
            # Only the agent's OWN turn is the answer: memory's recall
            # planner, labelling and LLM guardrails stream on this same
            # object and name no agent — their JSON was typed as the reply.
            if getattr(event, "from_agent", None) is not self._run.agent:
                return
            text = getattr(event, "chunk", "") or ""
            if not text or self._main_loop is None:
                return
            with self._chunk_lock:
                self._chunk_buf.append(text)
                if self._chunk_scheduled:
                    return
                self._chunk_scheduled = True
            fut = asyncio.run_coroutine_threadsafe(self.flush_chunks(), self._main_loop)
            fut.add_done_callback(lambda f: f.exception())  # drain, never raise
        except Exception as h_err:  # noqa: BLE001
            logger.debug("[light_agent] llm-chunk forward skipped: %s", h_err)

    async def ship_instant_shell(self, prompt: str, group_id: str) -> bool:
        """A surface frame the INSTANT the request names a canvas deliverable.

        No model and no answer, so it costs nothing and lands before the agent
        writes a word; the composed surface replaces it in place (see
        ``a2ui/early.py``). Whether it shipped is threaded into compose_surface
        (``shell_shipped``) so a turn that ends up answering in prose RETRACTS
        the frame rather than stranding an empty one.
        """
        try:
            from src.services.a2ui.early import emit_instant_shell

            return await emit_instant_shell(
                prompt, on_delta=self.on_a2ui_delta, group_id=group_id
            )
        except Exception as shell_err:  # noqa: BLE001
            logger.debug("[light_agent] instant shell skipped: %s", shell_err)
            return False
