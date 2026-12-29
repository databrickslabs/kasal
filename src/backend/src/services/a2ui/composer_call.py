"""The live composer's ``llm_call``: one LLM call per surface generation.

``compose_a2ui`` is portable and takes its LLM as an injected
``llm_call(messages) -> str``. In live Kasal that is a ``ComposerCall``: it calls
the composer LLM built through ``LLMManager``, degrades a failed streamed call to
a non-streamed one, and files a request row and a response row in the run's trace
for every call, like every other LLM call.
"""

import asyncio
import logging
import time
from typing import TYPE_CHECKING, Dict, List, Optional, Protocol

if TYPE_CHECKING:
    from src.core.llm.transport import OpenAICompletion
    from src.utils.user_context import GroupContext

logger = logging.getLogger(__name__)


class TraceTarget(Protocol):
    """Where a composer call's trace rows go: the run, and whose run it is."""

    @property
    def execution_id(self) -> Optional[str]: ...

    @property
    def group_context(self) -> Optional["GroupContext"]: ...


class ComposerCall:
    """The composer's ``llm_call``: one LLM call per surface generation.

    Runs in the composer's worker thread, so a call cannot await its own trace
    write; each row is handed back to the event loop the compose started on.
    """

    def __init__(
        self,
        llm: "OpenAICompletion",
        model_name: str,
        target: TraceTarget,
        loop: asyncio.AbstractEventLoop,
    ) -> None:
        self._llm = llm
        self._model_name = model_name
        self._target = target
        self._loop = loop
        self.attempts = 0

    def __call__(self, messages: List[Dict[str, str]]) -> str:
        began = time.monotonic()
        out = self._call(messages)
        text = out if isinstance(out, str) else str(out)
        self.attempts += 1
        if self._target.execution_id:
            self._trace(messages, text, began)
        return text

    def _call(self, messages: List[Dict[str, str]]) -> object:
        try:
            return self._llm.call(messages)
        except Exception as call_exc:
            # Streaming the compose must never cost the whole surface. If the
            # streamed call fails, degrade to a NON-streamed compose so the deck is
            # still produced (it just arrives at once). Without this, a streaming
            # error propagated into compose_a2ui and dropped the surface to plain
            # text on every model — the conversation_fallback seen even on Fable 5.
            if not getattr(self._llm, "stream", False):
                raise
            logger.warning(
                "[a2ui] streamed compose call failed (%s); retrying without "
                "streaming",
                call_exc,
            )
        try:
            self._llm.stream = False
        except (AttributeError, ValueError) as stop_exc:
            # A frozen or slotted LLM (AttributeError) or a validating model
            # (ValueError) refuses the assignment; the retry then streams again.
            logger.warning("[a2ui] could not turn streaming off: %s", stop_exc)
        return self._llm.call(messages)

    def _trace(self, messages: List[Dict[str, str]], text: str, began: float) -> None:
        """A request row and a response row, like every other LLM call.

        Each composer call gets its own rows: a compose can cost a surface call
        plus any correction pass, and they used to be a silent minute at the end
        of a run. One row can only report one length, so a lone "A2UI Compose
        (2,474 chars)" left the reader guessing whether that was sent or
        received. Stored WHOLE: the list response trims what it ships, so the
        size costs the browser nothing until someone opens the row.
        """
        prompt = "\n\n".join(
            f"{m.get('role', '')}: {m.get('content', '')}" for m in messages
        )
        shared = {
            "llm_purpose": "a2ui_compose",
            "model": self._model_name,
            "attempt": self.attempts,
        }
        duration_ms = round((time.monotonic() - began) * 1000, 2)
        rows = [
            ("llm_call", "kasal.a2ui.llm_call", prompt, {**shared, "prompt": prompt}),
            (
                "llm_response",
                "kasal.a2ui.llm_response",
                text,
                {**shared, "duration_ms": duration_ms},
            ),
        ]
        try:
            from src.services.trace.writer import write_rows

            asyncio.run_coroutine_threadsafe(
                write_rows(
                    self._target.execution_id,
                    rows,
                    fallback_source="A2UI",
                    fallback_context="a2ui compose",
                    group_context=self._target.group_context,
                ),
                self._loop,
            )
        except (ImportError, RuntimeError) as call_trace_err:
            # The writer is unavailable, or the compose's loop has closed: the
            # call's rows are lost, never the surface.
            logger.debug("[a2ui] composer call trace skipped: %s", call_trace_err)
