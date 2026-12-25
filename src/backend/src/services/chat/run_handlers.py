"""The bus handlers that turn ONE chat run's tool, LLM and agent events into traces.

Split out of ``chat/service.py`` (over the file-size limit) as one seam, next to
``memory_trace_handlers.py`` (the memory events) and ``run_stream.py`` (token
chunks).

Tool-activity tracing goes through the event bus. The agent's per-instance
``step_callback`` only fires on the ReAct path; native/function-calling tool
calls (e.g. the vLLM function caller + MCP tools) go through
``execute_native_tool``, which does NOT invoke it. The event bus, by contrast,
emits ToolUsage{Started,Finished} for BOTH paths, so it is the reliable source.
Handlers are filtered by this run's agent id, so concurrent in-process light runs
never cross-talk — tenant-safe (each run only traces its own agent's tools) —
and are unregistered in a ``finally`` so nothing leaks on the bus.

A ``tool_usage`` trace marks the call; a ``<tool>_run`` trace carries the result
(the chat pane renders both and restores ``_run`` from the DB on refresh).
"""

from __future__ import annotations

import contextlib
import json
import logging
import re
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Callable, Dict, List, Optional, Tuple

from src.services.chat.llm_trace_text import messages_text
from src.services.chat.memory_trace_handlers import MemoryTraceHandlers
from src.services.chat.run_tracing import ChatRunTracer
from src.services.chat.turn_setup import ChatTurn
from src.services.trace.tool_args import tool_args_text

# These lines were written in chat/service.py and still log under its name.
logger = logging.getLogger("src.services.chat.service")

BusHandler = Callable[[object, object], None]
Binding = Tuple[type, BusHandler]

# Cap the stored/streamed trace so a large tool dump (e.g. a full web-search
# payload) doesn't bloat the run record. The frontend renders a clamped body
# gracefully — it decodes any escapes and unwraps a JSON envelope even when the
# cut left invalid JSON — so this only bounds size, it doesn't garble.
_TRACE_TEXT_MAX = 20000


def _clamp(text: str) -> str:
    if len(text) > _TRACE_TEXT_MAX:
        return text[:_TRACE_TEXT_MAX] + "…[truncated]"
    return text


def _norm(tool_name: str) -> str:
    return re.sub(r"[^a-z0-9]+", "", tool_name.lower()) or "tool"


@dataclass(frozen=True)
class RunIdentity:
    """What attributes a bus event to THIS run (see ``LightAgentService._event_matches_run``)."""

    agent: object
    agent_id: str
    role_lower: str
    agent_llm: object = None


def _tool_result(event: object, tool_name: str, content: str) -> Dict[str, object]:
    output: Dict[str, object] = {
        "tool_name": tool_name,
        "input": tool_args_text(getattr(event, "tool_args", None)),
        "content": content,
        # Whether this answer came from an earlier run's
        # recording. The crew path gets it for free via the
        # OTel bridge; this path builds its own row, so
        # without it a replayed chat call renders exactly
        # like a live one — which is how replay looked
        # broken here while it was working. Not inferable
        # from the duration either: wrap_tool stamps
        # started_at before the pre-hooks, so an approval
        # gate's wait is counted whether or not the tool
        # ever ran.
        "from_cache": bool(getattr(event, "from_cache", False)),
    }
    with contextlib.suppress(Exception):
        sa = getattr(event, "started_at", None)
        fa = getattr(event, "finished_at", None)
        if sa and fa:
            output["duration_ms"] = int((fa - sa).total_seconds() * 1000)
    return output


def _llm_reply_fields(
    event: object, model_name: str, content: str
) -> Tuple[Dict[str, object], Dict[str, object]]:
    """The ``extra_data`` of an ``llm_response`` row and what its trace_metadata adds.

    Built BY HAND, not via the otel bridge's kasal.extra.* pass-through, so each
    new LLMCallCompletedEvent field (reasoning, the router's served model) is
    copied here or it silently misses ChatMode's Run activity. Also mirrored into
    trace_metadata: the row label reads there. The Jobs timeline's llm_response
    label reads output_length from trace_metadata; it is mirrored there too.
    """
    extra: Dict[str, object] = {"model": model_name, "output_length": len(content)}
    metadata: Dict[str, object] = {"output_length": len(content), "model": model_name}
    reasoning = getattr(event, "reasoning", None)
    if reasoning:
        extra["reasoning"] = str(reasoning)
    if served := getattr(event, "served_model", None):
        extra["served_model"] = str(served)
    usage = getattr(event, "usage", None)
    if usage is not None:
        with contextlib.suppress(Exception):
            extra["usage"] = json.loads(json.dumps(usage, default=str))
    if reasoning:
        metadata["reasoning"] = str(reasoning)
    if served:
        metadata["served_model"] = str(served)
    return extra, metadata


@dataclass(eq=False)
class ChatRunHandlers:
    """Tool, LLM and agent-lifecycle handlers of one chat run.

    ``eq=False``: the bus finds a handler by equality, and a bound method's
    equality goes through its instance, so two runs' handlers must never compare
    equal however alike their fields are.
    """

    turn: ChatTurn
    tracer: ChatRunTracer
    run: RunIdentity
    matches_run: Callable[[object, object], bool]
    slide_evidence: List[str] = field(default_factory=list)
    # Shared kickoff start time, so the (sync, possibly worker-thread)
    # started/completed handlers can compute a duration.
    _agent_started_at: List[datetime] = field(default_factory=list)

    def _matches(self, event: object, source: object = None) -> bool:
        if self.matches_run(event, source):
            return True
        # Nothing matched — log once so a dropped MCP/tool event is
        # visible instead of silently vanishing from the trace.
        logger.info(
            "[light_agent] tool event NOT matched to this run "
            "(tool=%s event_agent_id=%s our_agent_id=%s source=%s) — dropped",
            getattr(event, "tool_name", "?"),
            getattr(event, "agent_id", None),
            self.run.agent_id,
            type(source).__name__ if source is not None else None,
        )
        return False

    def _emit(
        self,
        event_type: str,
        output: Dict[str, object],
        tool_name: str,
        metadata: Optional[Dict[str, object]] = None,
    ) -> None:
        self.tracer.schedule(self.tracer.base(event_type, output, tool_name, metadata))

    def on_tool_started(self, source: object, event: object) -> None:
        try:
            if not self._matches(event, source):
                return
            tool_name = str(getattr(event, "tool_name", "") or "tool")
            args = tool_args_text(getattr(event, "tool_args", None))
            self.turn.log(f"Using tool: {tool_name}({args[:200]})")
            self._emit(
                "tool_usage",
                {
                    "tool_name": tool_name,
                    "extra_data": {"tool_name": tool_name, "tool_args": args},
                },
                tool_name,
            )
        except Exception as h_err:  # noqa: BLE001
            logger.debug("[light_agent] tool-start trace skipped: %s", h_err)

    def on_tool_finished(self, source: object, event: object) -> None:
        try:
            if not self._matches(event, source):
                return
            tool_name = str(getattr(event, "tool_name", "") or "tool")
            out_val = getattr(event, "output", None)
            content = "" if out_val is None else str(out_val)
            if self.turn.slide_edit:
                from src.services.decks.finish_slide import capture_evidence

                capture_evidence(
                    self.slide_evidence,
                    tool_name,
                    tool_args_text(getattr(event, "tool_args", None)),
                    content,
                )
            content = _clamp(content)
            output = _tool_result(event, tool_name, content)
            self.turn.log(f"Tool {tool_name} returned ({len(content)} chars)")
            self._emit(f"{_norm(tool_name)}_run", output, tool_name)
        except Exception as h_err:  # noqa: BLE001
            logger.debug("[light_agent] tool-finish trace skipped: %s", h_err)

    def on_tool_error(self, source: object, event: object) -> None:
        # Without this a tool that ERRORS (e.g. an MCP server timeout or
        # 4xx) fires ToolUsageErrorEvent — NOT Finished — so the chat
        # showed "using tool" then nothing. Surface the failure as a
        # ``<tool>_error`` trace so the result is never silently missing.
        try:
            if not self._matches(event, source):
                return
            tool_name = str(getattr(event, "tool_name", "") or "tool")
            err = str(getattr(event, "error", "") or "Tool error")
            self.turn.log(f"Tool {tool_name} failed: {err[:200]}")
            self._emit(
                f"{_norm(tool_name)}_error",
                {
                    "tool_name": tool_name,
                    "input": tool_args_text(getattr(event, "tool_args", None)),
                    "content": err,
                    "error": err,
                },
                tool_name,
            )
        except Exception as h_err:  # noqa: BLE001
            logger.debug("[light_agent] tool-error trace skipped: %s", h_err)

    # ── LLM call tracing ────────────────────────────────────────
    # Each LLM round-trip (the reasoning behind the answer and every
    # tool-calling turn) fires LLMCall{Started,Completed,Failed}. The
    # crew/flow OTel bridge maps these to ``llm_call`` / ``llm_response``;
    # mirror that here so the chat trace shows the model calls too.
    def on_llm_started(self, source: object, event: object) -> None:
        try:
            if not self._matches(event, source):
                return
            model_name = str(getattr(event, "model", "") or "llm")
            prompt_text = _clamp(messages_text(event))
            self.turn.log(f"LLM call ({model_name})")
            self._emit(
                "llm_call",
                {
                    "tool_name": "LLM",
                    "input": model_name,
                    # The Jobs timeline reads output.content; the prompt here
                    # makes 'LLM Request → View' show the real request.
                    "content": prompt_text,
                    "extra_data": {
                        "model": model_name,
                        "prompt": prompt_text,
                        "prompt_length": len(prompt_text),
                    },
                },
                "LLM",
            )
        except Exception as h_err:  # noqa: BLE001
            logger.debug("[light_agent] llm-start trace skipped: %s", h_err)

    def on_llm_completed(self, source: object, event: object) -> None:
        try:
            if not self._matches(event, source):
                return
            model_name = str(getattr(event, "model", "") or "llm")
            resp = getattr(event, "response", None)
            content = _clamp("" if resp is None else str(resp))
            extra, metadata = _llm_reply_fields(event, model_name, content)
            output: Dict[str, object] = {
                "tool_name": "LLM",
                "input": model_name,
                "content": content,
                "extra_data": extra,
            }
            td = self.tracer.base("llm_response", output, "LLM", metadata)
            self.turn.log(f"LLM responded ({len(content)} chars, {model_name})")
            self.tracer.schedule(td)
        except Exception as h_err:  # noqa: BLE001
            logger.debug("[light_agent] llm-complete trace skipped: %s", h_err)

    def on_llm_failed(self, source: object, event: object) -> None:
        try:
            if not self._matches(event, source):
                return
            err = str(getattr(event, "error", "") or "LLM error")
            self.turn.log(f"LLM call failed: {err[:200]}")
            self._emit(
                "llm_call_failed",
                {"tool_name": "LLM", "content": err, "error": err},
                "LLM",
            )
        except Exception as h_err:  # noqa: BLE001
            logger.debug("[light_agent] llm-fail trace skipped: %s", h_err)

    # ── Agent lifecycle tracing (fires even with NO tools) ──────
    # ``Agent.kickoff_async`` runs as a CrewAI "LiteAgent" and emits these
    # lifecycle events on the SAME bus — they fire on every run, even one
    # that calls no tools, which is what gives the chat a trace when the
    # answer is pure prose (the tool handlers above never fire then).
    # The LiteAgent events are emitted with the AGENT instance as the bus
    # ``source`` (see crewai.agent.core kickoff_async / _finalize_kickoff /
    # _emit_kickoff_error), so ``source is agent`` scopes them to THIS run
    # — tenant-safe for concurrent in-process light runs, the same
    # guarantee the tool handlers get from agent-id matching.
    #
    # The completed event becomes a ``response_run`` trace: the ``_run``
    # suffix is the convention the chat renders as a timeline step (live
    # AND restored from the DB on refresh), so a tool-less chat answer
    # still shows a "Response" step instead of an empty trace pane.
    # NB: chat mode does NOT reason or plan (that's the 'research'/'deep'
    # crew modes) — this is just the agent's single answer generation.
    def on_agent_started(self, source: object, event: object) -> None:
        try:
            if source is not self.run.agent:
                return
            self._agent_started_at.append(datetime.now(UTC))
        except Exception as h_err:  # noqa: BLE001
            logger.debug("[light_agent] agent-start trace skipped: %s", h_err)

    def on_agent_completed(self, source: object, event: object) -> None:
        try:
            if source is not self.run.agent:
                return
            out_val = getattr(event, "output", None)
            answer_text = "" if out_val is None else str(out_val)
            # A one-line preview as the step's expandable detail — informative
            # without dumping the whole answer (which already renders in chat).
            preview = " ".join(answer_text.split())[:280]
            note = preview or f"Generated {len(answer_text)} chars"
            output: Dict[str, object] = {
                "tool_name": "Response",
                "input": "",
                "content": note,
            }
            if self._agent_started_at:
                with contextlib.suppress(Exception):
                    elapsed = datetime.now(UTC) - self._agent_started_at[0]
                    output["duration_ms"] = int(elapsed.total_seconds() * 1000)
            self.turn.log(f"Response generated ({len(answer_text)} chars)")
            self._emit("response_run", output, "Response")
        except Exception as h_err:  # noqa: BLE001
            logger.debug("[light_agent] agent-complete trace skipped: %s", h_err)

    def on_agent_error(self, source: object, event: object) -> None:
        try:
            if source is not self.run.agent:
                return
            err = str(getattr(event, "error", "") or "Agent error")
            self._emit(
                "tool_error",
                {"tool_name": "Response", "content": err, "error": err},
                "Response",
            )
        except Exception as h_err:  # noqa: BLE001
            logger.debug("[light_agent] agent-error trace skipped: %s", h_err)


@dataclass(eq=False)
class BusBindings:
    """Every bus handler of one run, registered before kickoff and removed after.

    Memory recall/persist events are emitted by the unified Memory with
    source=<the Memory> (no agent_id), so their handlers match by identity
    (source is the run's Memory). They give the chat trace the same "Memory Read
    / Memory Context Retrieved / Memory Write" rows the crew/flow OTel timeline
    shows — homogeneous across paths.
    """

    handlers: ChatRunHandlers
    memory_traces: MemoryTraceHandlers
    on_llm_chunk: BusHandler
    _before_save_hook: List[Binding] = field(default_factory=list)
    _after_save_hook: List[Binding] = field(default_factory=list)

    def __post_init__(self) -> None:
        from src.core.events import (
            LiteAgentExecutionCompletedEvent,
            LiteAgentExecutionErrorEvent,
            LiteAgentExecutionStartedEvent,
            LLMCallCompletedEvent,
            LLMCallFailedEvent,
            LLMCallStartedEvent,
            LLMStreamChunkEvent,
            MemoryQueryCompletedEvent,
            MemoryRetrievalCompletedEvent,
            ToolUsageErrorEvent,
            ToolUsageFinishedEvent,
            ToolUsageStartedEvent,
        )

        h, mem = self.handlers, self.memory_traces
        self._before_save_hook = [
            (LLMStreamChunkEvent, self.on_llm_chunk),
            (ToolUsageStartedEvent, h.on_tool_started),
            (ToolUsageFinishedEvent, h.on_tool_finished),
            (ToolUsageErrorEvent, h.on_tool_error),
            (LLMCallStartedEvent, h.on_llm_started),
            (LLMCallCompletedEvent, h.on_llm_completed),
            (LLMCallFailedEvent, h.on_llm_failed),
            (MemoryQueryCompletedEvent, mem.on_memory_query),
            (MemoryRetrievalCompletedEvent, mem.on_memory_retrieval),
        ]
        self._after_save_hook = [
            (LiteAgentExecutionStartedEvent, h.on_agent_started),
            (LiteAgentExecutionCompletedEvent, h.on_agent_completed),
            (LiteAgentExecutionErrorEvent, h.on_agent_error),
        ]

    def register(self, agent_memory: object) -> None:
        from src.core.events import event_bus

        for event_type, handler in self._before_save_hook:
            event_bus.register_handler(event_type, handler)
        if agent_memory is not None:
            _add_save_hook = getattr(agent_memory, "add_save_hook", None)
            if callable(_add_save_hook):
                _add_save_hook(self.memory_traces.on_records_saved)
        for event_type, handler in self._after_save_hook:
            event_bus.register_handler(event_type, handler)

    def unregister(self) -> None:
        """Always unregister so handlers never leak on the global bus."""
        from src.core.events import event_bus

        try:
            for event_type, handler in self._before_save_hook + self._after_save_hook:
                event_bus.off(event_type, handler)
        except Exception as off_err:  # noqa: BLE001
            logger.debug("[light_agent] handler unregister skipped: %s", off_err)
