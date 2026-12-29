"""One streamed Chat Completions request: open it, then assemble its deltas.

Opening negotiates the usage opt-in (``stream_options``) — some endpoints
reject it, and only say so once the stream is read. Assembling turns the
deltas into ``(text, usage, function calls, finish reason)``, emitting a
``LLMStreamChunkEvent`` per answer delta and a ``LLMReasoningChunkEvent`` per
reasoning delta as they arrive.

The per-call state the deltas feed (reasoning text, served model, attribution)
lives on the LLM, so both functions take it through ``StreamingLLM``. Recording
usage and the finish reason is left to the caller, as on the non-streamed path.
"""

import logging
from collections.abc import Callable, Generator, Iterable, Mapping
from contextlib import closing
from dataclasses import dataclass, field
from typing import Protocol

from src.core.events.bus import event_bus
from src.core.events.types import LLMReasoningChunkEvent, LLMStreamChunkEvent

from .request_deadline import bounded_params, check_request_deadline
from .response_parsing import (
    REDACTED_REASONING,
    merge_tool_call_metadata,
    split_message_content,
    tool_call_metadata,
)

logger = logging.getLogger(__name__)

#: Words a gateway uses when it refuses a request field, as opposed to failing.
_REJECTION_MARKERS = (
    "unknown",
    "unsupported",
    "not supported",
    "invalid",
    "unrecognized",
    "not permitted",
)


class StreamingLLM(Protocol):
    """The slice of the LLM a streamed chat completion reads and feeds."""

    model: str
    #: Endpoint policy: cleared once the endpoint rejects the usage opt-in, so
    #: later tool rounds stop asking for it.
    stream_usage: bool

    def _note_served_model(self, response: object) -> None: ...

    def _extract_chat_token_usage(
        self, response: object
    ) -> dict[str, object] | None: ...

    def _add_reasoning(self, reasoning: str) -> None: ...

    def _call_attribution(self) -> tuple[object, object]: ...


@dataclass
class StreamedRound:
    """What one streamed request produced."""

    text: str
    usage: dict[str, object] | None
    function_calls: list[dict[str, object]]
    finish_reason: str | None


@dataclass
class _ToolCallSlot:
    """One tool call, assembled from the deltas that share its index."""

    id: str | None = None
    name: str = ""
    arguments: str = ""
    #: Opaque provider state (Gemini's thought signature), copied exactly.
    metadata: dict[str, object] = field(default_factory=dict)

    def absorb(self, delta_call: object) -> None:
        call_id = getattr(delta_call, "id", None)
        if call_id:
            self.id = call_id
        merge_tool_call_metadata(self.metadata, delta_call)
        function = getattr(delta_call, "function", None)
        if function is None:
            return
        name = getattr(function, "name", None)
        if name:
            self.name = name
        arguments = getattr(function, "arguments", None)
        if arguments:
            self.arguments += arguments


@dataclass
class _StreamState:
    chunks: list[str] = field(default_factory=list)
    slots: dict[int, _ToolCallSlot] = field(default_factory=dict)
    usage: dict[str, object] | None = None
    chunk_index: int = 0
    finish_reason: str | None = None

    def function_calls(self) -> list[dict[str, object]]:
        return [
            {
                "id": slot.id or f"call_{index}",
                "name": slot.name,
                "arguments": slot.arguments,
                **tool_call_metadata(slot.metadata),
            }
            for index, slot in sorted(self.slots.items())
            if slot.name
        ]


def _rejects_stream_options(error: Exception, params: Mapping[str, object]) -> bool:
    """Whether ``error`` is the endpoint refusing the usage opt-in itself."""
    # Some gateways put the actual field violation in the error body while
    # the SDK's message is only "error during streaming".
    detail = f"{error} {getattr(error, 'body', '')}".lower()
    return (
        getattr(error, "status_code", None) in (None, 400, 422)
        and "stream_options" in params
        and "stream_options" in detail
        and any(marker in detail for marker in _REJECTION_MARKERS)
    )


def open_chat_stream(
    llm: StreamingLLM,
    params: Mapping[str, object],
    create: Callable[[dict[str, object]], Iterable[object]],
) -> Generator[object, None, None]:
    """Negotiate usage before model fallback, including errors sent via SSE.

    The SDK can accept HTTP 200 and only raise the provider's validation
    error when the stream is read. Retry once on the SAME model, and only
    before yielding a chunk, so already-emitted output is never replayed.
    Remember rejection on this LLM to avoid repeating it every tool round.

    ``create`` sends one request; it is called per attempt, so it reads the
    client afresh each time.
    """
    request: dict[str, object] = {**params, "stream": True}
    if llm.stream_usage:
        request["stream_options"] = {"include_usage": True}
    else:
        request.pop("stream_options", None)
    while True:
        response_stream: Iterable[object] | None = None
        started = False
        try:
            response_stream = create(bounded_params(request))
            for part in response_stream:
                started = True
                yield part
            return
        except Exception as e:
            if started or not _rejects_stream_options(e, request):
                raise
            request.pop("stream_options")
            llm.stream_usage = False
            logger.info(
                "[llm] %s rejects stream_options; continuing streaming on "
                "the same model without usage opt-in",
                llm.model,
            )
        finally:
            close = getattr(response_stream, "close", None)
            if callable(close):
                close()


def stream_chat_completion(
    llm: StreamingLLM, stream: Generator[object, None, None]
) -> StreamedRound:
    """Read ``stream`` to its end, emitting an event per text/reasoning delta."""
    state = _StreamState()
    with closing(stream) as parts:
        for part in parts:
            check_request_deadline("".join(state.chunks))
            llm._note_served_model(part)
            if getattr(part, "usage", None) is not None:
                state.usage = llm._extract_chat_token_usage(part)
            choices = getattr(part, "choices", None)
            if not choices:
                continue
            # The last chunk carries why generation stopped. "length" means the
            # allowance ran out mid-sentence — the model never finished, and the
            # accumulated text is not an answer.
            if getattr(choices[0], "finish_reason", None):
                state.finish_reason = choices[0].finish_reason
            _absorb_delta(llm, state, choices[0].delta)
    return StreamedRound(
        text="".join(state.chunks),
        usage=state.usage,
        function_calls=state.function_calls(),
        finish_reason=state.finish_reason,
    )


def _absorb_delta(llm: StreamingLLM, state: _StreamState, delta: object) -> None:
    # `content` is a plain string on most endpoints, but Anthropic-style
    # reasoning models (Claude Fable 5) send a LIST of typed blocks and MIX the
    # two within one stream. Passing that list straight into
    # LLMStreamChunkEvent(chunk=...) — declared `chunk: str` — killed every run
    # with a pydantic string_type error, and appending it to `chunks` would
    # have put the reasoning block into the answer.
    text, reasoning = split_message_content(delta)
    if reasoning:
        llm._add_reasoning(reasoning)
        # Don't stream the placeholder: it is a per-call fact, not a chunk, and
        # one event per delta is what produced the repeated sentinel the user
        # saw. The final LLMCallCompletedEvent carries it once.
        if reasoning != REDACTED_REASONING:
            event_bus.emit(
                llm,
                LLMReasoningChunkEvent(
                    model=llm.model,
                    reasoning=reasoning,
                    chunk_index=state.chunk_index,
                ),
            )
    if text:
        state.chunks.append(text)
        chunk_task, chunk_agent = llm._call_attribution()
        event_bus.emit(
            llm,
            LLMStreamChunkEvent(
                model=llm.model,
                chunk=text,
                chunk_index=state.chunk_index,
                from_task=chunk_task,
                from_agent=chunk_agent,
            ),
        )
        state.chunk_index += 1
    for delta_call in getattr(delta, "tool_calls", None) or []:
        state.slots.setdefault(delta_call.index, _ToolCallSlot()).absorb(delta_call)
