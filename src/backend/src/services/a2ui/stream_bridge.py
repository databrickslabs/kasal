"""Carry an A2UI surface to the reader while the composer is still writing it.

``compose_surface`` (``runner``) opts the composer LLM into streamed
completions; ``ComposeStreamBridge`` parses the chunks into A2UI messages and
ships each one through the caller's ``DeltaSink``. The stream is an optimisation,
never a second source of truth: when composition ends the finished surface
replaces whatever streamed, or the streamed copy is retracted.
"""

import asyncio
import logging
import threading
import time
from typing import TYPE_CHECKING, Callable, Coroutine, Dict, List, Mapping, Optional

from src.services.a2ui.compose import ComposeStream
from src.services.a2ui.stream import (
    SurfaceStreamer,
    delete_surface_msg,
    surface_to_messages,
)

if TYPE_CHECKING:
    from src.core.events.bus import Handler

logger = logging.getLogger(__name__)

#: Ships one A2UI message to the reader. Awaited on the event loop; the bridge
#: hops threads for you, so an implementation only has to broadcast.
DeltaSink = Callable[[Dict[str, object]], Coroutine[object, object, None]]


class ComposeStreamBridge(ComposeStream):
    """Carries a surface to the reader WHILE the composer is still writing it.

    Three threads of control meet here, which is the whole difficulty:

    * the composer runs in a worker thread (``asyncio.to_thread``), so the LLM's
      chunk events arrive off-loop and the buffer needs a lock;
    * the delta sink is a coroutine owned by the event loop, so every delivery
      hops back via ``run_coroutine_threadsafe``;
    * the composer may generate the surface more than once (a design-lint
      correction regenerates the whole deck), so each attempt is a REVISION that
      supersedes the last.

    Failure is always silent and always degrades to today's behavior: if anything
    here goes wrong the reader simply waits for the finished surface, exactly as
    before. Nothing in this class may raise into the composer.
    """

    def __init__(
        self,
        surface_id: str,
        on_delta: DeltaSink,
        loop: asyncio.AbstractEventLoop,
        llm: object,
        settings: Optional[Mapping[str, object]] = None,
    ) -> None:
        #: Delta delivery cadence (the effective a2ui_stream_interval_ms);
        #: parsing consumes each character once.
        interval_ms = (settings or {}).get("a2ui_stream_interval_ms", 120)
        if not isinstance(interval_ms, (int, float, str)):
            raise TypeError(f"a2ui_stream_interval_ms is not a number: {interval_ms!r}")
        self._interval_s = max(0, int(interval_ms)) / 1000.0
        self._surface_id = surface_id
        self._on_delta = on_delta
        self._loop = loop
        self._llm = llm
        self._lock = threading.Lock()
        self._buf: List[str] = []
        self._streamer: Optional[SurfaceStreamer] = None
        self._revision = 0
        self._active = False
        self._last_feed = 0.0
        self.sent = 0
        self.chunks = 0
        self._characters = 0

    # -- delivery ----------------------------------------------------------
    def _ship(self, msg: Dict[str, object]) -> None:
        self.sent += 1
        try:
            asyncio.run_coroutine_threadsafe(self._on_delta(msg), self._loop)
        except Exception as err:  # noqa: BLE001
            logger.debug("[a2ui] delta not shipped: %s", err)

    # -- LLM chunk handler --------------------------------------------------
    def on_chunk(self, source: object, event: object) -> None:
        """Bus handler. Matched by INSTANCE so a concurrent chat run's tokens can
        never be parsed as this composer's surface."""
        try:
            if source is not self._llm or not self._active:
                return
            chunk = getattr(event, "chunk", "") or ""
            if not chunk:
                return
            with self._lock:
                self._buf.append(chunk)
                self.chunks += 1
                self._characters += len(chunk)
                now = time.monotonic()
                if now - self._last_feed < self._interval_s:
                    return
                self._last_feed = now
                buf = "".join(self._buf)
                self._buf.clear()
                self._feed(buf)
        except Exception as err:  # noqa: BLE001
            logger.debug("[a2ui] chunk not streamed: %s", err)

    def _feed(self, buf: str) -> None:
        if self._streamer is not None:
            self._streamer.feed_chunk(buf)

    # -- ComposeStream protocol (called from the composer thread) -----------
    def attempt(self, n: int) -> None:
        """A surface generation starts. Everything it emits replaces revision n-1."""
        try:
            with self._lock:
                self._buf = []
                self._last_feed = 0.0
                self._revision = n
                self._active = True
            self._streamer = SurfaceStreamer(self._surface_id, self._ship, revision=n)
        except Exception as err:  # noqa: BLE001
            logger.debug("[a2ui] stream attempt not armed: %s", err)

    def final(self, surface: Optional[Dict[str, object]]) -> None:
        """Composition returned. Stop parsing; the caller decides what ships."""
        try:
            with self._lock:
                self._active = False
                buf = "".join(self._buf)
                self._buf.clear()
                self._feed(buf)  # Flush the tail inside the same ordering lock.
            # One line per composed surface, at INFO. "The deck composed but
            # streamed nothing" is invisible at debug level and costs a whole
            # 3-minute run to reproduce; this says which half failed.
            logger.info(
                "[a2ui] stream: %d chunks -> %d messages (%d chars, revision %d)",
                self.chunks,
                self.sent,
                self._characters,
                self._revision,
            )
        except Exception as err:  # noqa: BLE001
            logger.debug("[a2ui] final stream pass skipped: %s", err)

    # -- outcome ------------------------------------------------------------
    def commit(self, surface: Dict[str, object]) -> None:
        """Replace whatever streamed with the validated surface.

        The stream is an optimisation, never a second source of truth: it may
        hold a superseded revision, a component the design-retry rewrote, or
        simply less than the whole. Sending the finished surface as one more
        ``createSurface`` makes the reader's copy exactly the stored one.
        """
        if not self.sent:
            return
        try:
            for msg in surface_to_messages(surface, self._surface_id):
                self._ship(msg)
        except Exception as err:  # noqa: BLE001
            logger.debug("[a2ui] final surface not shipped: %s", err)

    def retract(self) -> None:
        """Take back a surface that streamed but will not be delivered.

        Streaming commits early, so a late gate (a prose fallback, a
        dashboard that turned out to carry no data) can fire AFTER the reader
        has seen something. Leaving it there would strand a half-drawn artefact
        of an answer that was never delivered.
        """
        if not self.sent:
            return
        try:
            self._ship(delete_surface_msg(self._surface_id))
        except Exception as err:  # noqa: BLE001
            logger.debug("[a2ui] retraction not shipped: %s", err)


def stop_streaming(handler: Optional["Handler"]) -> None:
    """Unregister the chunk handler.

    ALWAYS: a handler left on the global bus would parse the next run's tokens
    (it filters by instance, so it would parse nothing — but it would still leak
    a bridge per composed surface, forever).
    """
    if handler is None:
        return
    try:
        from src.core.events import LLMStreamChunkEvent
        from src.core.events.bus import event_bus

        event_bus.off(LLMStreamChunkEvent, handler)
    except Exception as off_err:  # noqa: BLE001
        logger.debug("[a2ui] chunk handler not removed: %s", off_err)
