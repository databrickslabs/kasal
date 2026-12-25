"""
Databricks Responses API

The LLM for Databricks-hosted OpenAI models routed through the native Responses
API. The phase-preservation behavior was discovered on Codex and is harmless
for response items that do not carry a phase.

The Responses API base path differs from chat/embeddings:
- AI Gateway on:  /ai-gateway/openai/v1  (→ /ai-gateway/openai/v1/responses)
- AI Gateway off: /serving-endpoints     (→ /serving-endpoints/responses)
The correct base_url is computed by DatabricksURLUtils.construct_responses_base_url()
in llm_manager.configure_kasal_llm — do NOT pass the chat base (/ai-gateway/mlflow/v1),
which has no /responses route and returns 404 "Supervisor API is not enabled".

Key differences from the base OpenAICompletion:

1. **Phase preservation** — gpt-5.3-codex emits a ``phase`` field on assistant
   output items (``null``, ``"commentary"``, ``"final_answer"``).  Dropping
   this metadata causes significant performance degradation including early
   stopping where the model returns text instead of calling tools.  This
   handler captures raw output items from each response and injects them
   back into subsequent requests.

2. **Stop-word suppression** — GPT-5 reasoning models reject the ``stop``
   parameter; we override ``supports_stop_words`` to return ``False``.

3. **Debug logging** — every request/response round-trip is logged with
   tool counts, output item types, and phase values so tool-calling issues
   can be diagnosed from crew.log.

Reference: https://developers.openai.com/cookbook/examples/gpt-5/codex_prompting_guide/
"""

from __future__ import annotations

import hashlib
import json
import logging
from collections.abc import Iterable
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, TypedDict

from agent_server.kasal_runtime.core.events import (
    LLMCallType,
    LLMStreamChunkEvent,
    event_bus,
)
from agent_server.kasal_runtime.core.llm.transport import OpenAICompletion
from agent_server.kasal_runtime.core.llm.transport.tool_rounds import cap_observation

if TYPE_CHECKING:
    from openai.types import responses

#: Output cap for the Responses API when the model sets none.
DEFAULT_RESPONSES_MAX_OUTPUT_TOKENS = 16000

# Use the "crew" logger so messages appear in crew.log alongside other
# subprocess output (the root logger is set to WARNING in subprocesses).
logger = logging.getLogger("crew")


@dataclass
class ParsedResponse:
    """What ``parse_tool_outputs`` mode returns: the answer and the
    provider-side (built-in) tools the model ran to produce it."""

    text: str
    builtin_tool_outputs: list[dict[str, Any]] = field(default_factory=list)


#: The Responses API rejects an ``input[].id`` longer than this.
_MAX_INPUT_ID_LENGTH = 64


class _ChatFunction(TypedDict, total=False):
    """``function`` of a Chat Completions tool call."""

    name: str
    arguments: str


class _ChatToolCall(TypedDict, total=False):
    """One entry of a Chat Completions assistant message's ``tool_calls``."""

    id: str
    function: _ChatFunction


def _scrub(item: dict[str, object]) -> None:
    """Drop or trim the fields the Responses API rejects on any input item."""
    # CrewAI's executor stamps a top-level ``cache_breakpoint`` flag on
    # messages for prompt caching (crewai.llms.cache.mark_cache_breakpoint).
    # Only Claude's native caching understands it; the Responses API
    # rejects it with 400 "Unknown parameter: 'input[N].cache_breakpoint'".
    # Strip it here — the sibling handlers (databricks_retry_llm and the
    # exported-app databricks_llm) do the same for chat completions.
    item.pop("cache_breakpoint", None)

    # Drop an empty ``name``. CrewAI can emit a message with
    # ``name=""``; the Responses API rejects it with 400
    # "Invalid 'input[N].name': empty string. Expected a string with
    # minimum length 1". The field is optional, so omit it when blank.
    if "name" in item and not item["name"]:
        item.pop("name", None)

    # Truncate oversized IDs
    item_id = item.get("id")
    if isinstance(item_id, str) and len(item_id) > _MAX_INPUT_ID_LENGTH:
        item["id"] = item_id[:_MAX_INPUT_ID_LENGTH]


def _function_call_output(
    item: dict[str, object], dropped_call_ids: set[str]
) -> list[object]:
    """A ``role: "tool"`` message as a ``function_call_output`` item."""
    call_id = item.get("tool_call_id", "")
    if call_id in dropped_call_ids:
        # Its function_call was dropped for a blank name; a
        # function_call_output with no matching call is a 400.
        return []
    output = item.get("content", "")
    if output is None:
        output = ""
    return [{"type": "function_call_output", "call_id": call_id, "output": str(output)}]


def _function_calls(
    tool_calls: Iterable[_ChatToolCall], dropped_call_ids: set[str]
) -> list[object]:
    """An assistant message's ``tool_calls`` as ``function_call`` items."""
    calls: list[object] = []
    for tc in tool_calls:
        func = tc.get("function", {})
        name = func.get("name", "")
        if not name:
            # Cannot send a function_call with a blank name;
            # drop it and remember to drop its output too.
            dropped_call_ids.add(tc.get("id", ""))
            continue
        calls.append(
            {
                "type": "function_call",
                "call_id": tc.get("id", ""),
                "name": name,
                "arguments": func.get("arguments", "{}"),
            }
        )
    return calls


def _sanitise_item(item: object, dropped_call_ids: set[str]) -> list[object]:
    """What one input item becomes on the wire: none, one, or several items."""
    if not isinstance(item, dict):
        return [item]
    entry = dict(item)  # shallow copy
    _scrub(entry)

    role = entry.get("role")
    # Convert role:"tool" → function_call_output
    if role == "tool":
        return _function_call_output(entry, dropped_call_ids)
    # Convert assistant tool_calls → function_call items
    if role == "assistant" and "tool_calls" in entry:
        return _function_calls(entry.get("tool_calls", []), dropped_call_ids)

    # Replace null content with empty string
    if "content" in entry and entry["content"] is None:
        entry["content"] = ""
    return [entry]


def _sanitise_input(items: Iterable[object]) -> list[object]:
    """Rewrite Chat Completions messages into Responses API input items.

    CrewAI's executor builds messages in Chat Completions format
    (role: assistant/tool with tool_calls), but the Responses API
    uses a different schema:
      - assistant tool calls → function_call items
      - tool results (role: "tool") → function_call_output items
      - content: null is rejected → use empty string
      - id fields max 64 chars

    A tool call with a blank function name cannot be sent: the Responses
    API requires input[].name (min length 1) on a function_call. Track any
    we drop so their matching function_call_output is dropped too — an
    orphaned output ("No tool call found for call_id …") is just a
    different 400. With the delegated-call shape now matching the transport
    (see ``DatabricksResponsesLLM._delegate``), a blank name should not arise;
    this is the belt-and-suspenders that stops one from failing the run.
    """
    sanitised: list[object] = []
    dropped_call_ids: set[str] = set()
    for item in items:
        sanitised.extend(_sanitise_item(item, dropped_call_ids))
    return sanitised


#: What a round returns when its tools ran and the model must be asked again.
_NEXT_ROUND = object()


@dataclass
class _Turn:
    """One ``_run_responses`` call: its request, its caller, and the usage the
    next completion event reports (the latest counted round's)."""

    params: dict[str, Any]
    available_functions: dict[str, object] | None
    from_task: object
    from_agent: object
    response_model: object
    usage: dict[str, object] | None = None


class DatabricksResponsesLLM(OpenAICompletion):
    """OpenAICompletion subclass for Databricks-hosted Responses API models.

    Preserves the ``phase`` field on assistant output items across
    multi-turn conversations so the model does not degrade into early
    text-only responses that skip tool calls.
    """

    #: Output cap for this model (Configuration → Models: params.output_token_cap;
    #: was the KASAL_RESPONSES/CODEX_MAX_OUTPUT_TOKENS env vars).
    output_token_cap: int = DEFAULT_RESPONSES_MAX_OUTPUT_TOKENS

    def __init__(self, **kwargs: Any) -> None:
        # Force Responses API — codex only works with this endpoint
        kwargs.setdefault("api", "responses")
        # BaseLLM routes unknown kwargs into additional_params (sent on the
        # wire), so the cap is taken out and set as the declared field.
        cap = kwargs.pop("output_token_cap", None)
        super().__init__(**kwargs)
        if cap:
            self.output_token_cap = int(cap)

        # Store raw output items (with phase) from the last response.
        # These are injected into the ``input`` array on the next call
        # so the model sees its own prior output with phase metadata intact.
        self._last_output_items: list[dict[str, Any]] = []

    # ------------------------------------------------------------------
    # Capability overrides
    # ------------------------------------------------------------------

    def supports_function_calling(self) -> bool:
        """gpt-5.3-codex supports native function calling via Responses API."""
        return True

    def supports_native_structured_output(self) -> bool:
        """The Responses API validates output_pydantic directly (see
        _run_responses → _validate_structured_output), so a task's
        output_pydantic is passed to the model as ``text.format`` and enforced,
        returning a typed object. Signals the converter selection NOT to
        downgrade this model to the soft output_json prompt, which would set
        ``output_json = True`` (a bool CrewAI can't validate) and silently drop
        fields the model omits — breaking routers that branch on those fields."""
        return True

    def supports_stop_words(self) -> bool:
        """GPT-5 reasoning models reject the 'stop' parameter."""
        return False

    # ------------------------------------------------------------------
    # Entry point
    # ------------------------------------------------------------------

    def call(
        self,
        messages: str | list[dict[str, Any]],
        tools: list[dict[str, Any]] | None = None,
        callbacks: list[Any] | None = None,
        available_functions: dict[str, Any] | None = None,
        from_task: Any = None,
        from_agent: Any = None,
        response_model: Any | None = None,
    ) -> Any:
        """Drive the Responses API through this handler's own ``_run_responses``.

        The base ``OpenAICompletion.call`` builds the response first and passes a
        ``Response`` into ``_handle_responses``; ``_run_responses`` takes the request
        PARAMS — it owns response creation (with caching), phase capture, tool
        execution and event emission. Bridge the two here so the codex path uses
        its own handler. It used to be named ``_handle_responses`` too, an
        incompatible override of the base's: any base path reaching it passed a
        ``Response`` where params were expected ("argument after ** must be a
        mapping, not Response").
        """
        conversation = self._normalize_messages(messages)
        self._emit_call_started_event(conversation, tools, from_task, from_agent)
        params = self._prepare_responses_params(
            conversation, tools, response_model=response_model
        )
        return self._run_responses(
            params,
            available_functions=available_functions,
            from_task=from_task,
            from_agent=from_agent,
            response_model=response_model,
        )

    # ------------------------------------------------------------------
    # Phase-aware param preparation
    # ------------------------------------------------------------------

    def _prepare_responses_params(
        self,
        messages: list[dict[str, Any]],
        tools: list[dict[str, Any]] | None = None,
        response_model: Any | None = None,
    ) -> dict[str, Any]:
        """Build Responses API params, injecting prior output items with phase."""
        params = super()._prepare_responses_params(
            messages=messages, tools=tools, response_model=response_model
        )

        # Cap the output budget. model_configs carries the model's CAPABILITY
        # (max_output_tokens=128000), which used to flow into every request —
        # ~30x the largest response ever observed (p99 well under 4k tokens)
        # and an open invitation for a runaway generation to bill 128k output
        # tokens. A model that genuinely needs more raises its own cap in
        # Configuration → Models (params.output_token_cap).
        cap = self.output_token_cap
        current = params.get("max_output_tokens")
        if current is None:
            explicit = getattr(self, "max_completion_tokens", None) or getattr(
                self, "max_tokens", None
            )
            params["max_output_tokens"] = min(int(explicit), cap) if explicit else cap
        elif int(current) > cap:
            params["max_output_tokens"] = cap

        # Sanitise input items for Responses API compatibility.
        params["input"] = _sanitise_input(params.get("input", []))

        # tool_choice is deliberately NOT set here. This handler used to keep
        # "required" until a tool-call counter passed
        # max(2, min(10, tool_count // 4 + 1)) — a floor of two forced calls,
        # scaling UP with the number of attached tools. The phase preservation
        # above addresses the symptom that rule was written for (assistant output
        # losing `phase` degrades into early text-only turns), and forcing on top
        # of it made a greeting call tools twice before it could answer. See
        # handlers/__init__.py for why no handler decides this.
        self._log_request_params(params)
        return params

    # ------------------------------------------------------------------
    # Phase-aware response handling
    # ------------------------------------------------------------------

    @staticmethod
    def _responses_cache_key(params: dict[str, Any]) -> str:
        """Stable cache key for a Responses API request.

        litellm's own ``get_cache_key`` only hashes its known chat params (model,
        messages, …) and would drop the Responses-API fields (``input``,
        ``instructions``, ``tools``), collapsing every codex request onto the same
        key. So hash the full request payload ourselves. ``default=str`` tolerates
        any non-JSON-serializable values in the params.
        """
        payload = json.dumps(params, sort_keys=True, default=str)
        return "codex-responses:" + hashlib.sha256(payload.encode("utf-8")).hexdigest()

    def _cached_responses_create(self, params: dict[str, Any]) -> Any:
        """Call the Responses API, served from litellm's cache when possible.

        gpt-5.3-codex bypasses ``litellm.completion`` (it uses the OpenAI Responses
        API directly), so litellm's response cache never sees these calls. Reuse
        the configured ``litellm.cache`` object as a plain key/value store —
        honoring its enabled / TTL / disk settings — so identical codex requests
        are served instantly on repeat. Best-effort: any cache error falls through
        to a live request. Codex requests are stateless (the full ``input`` is sent
        each turn; no ``previous_response_id``), so a cached response is safe to
        replay.
        """
        import litellm
        from openai.types.responses import Response

        # Reset per call: _run_responses reads this to decide whether the
        # response's token usage represents real API spend (cache replays cost
        # zero tokens and must not inflate the crew's total_tokens aggregate).
        self._last_response_from_cache = False

        cache = getattr(litellm, "cache", None)
        cache_key = None
        if cache is not None:
            try:
                cache_key = self._responses_cache_key(params)
                cached = cache.get_cache(cache_key=cache_key)
                if cached is not None:
                    logger.info("[DatabricksCodex] Responses cache HIT")
                    self._last_response_from_cache = True
                    # Reconstruct with the OpenAI SDK's lenient ``construct`` — the
                    # SAME path the live client uses to parse responses. Strict
                    # ``model_validate`` rejects Databricks-specific values the live
                    # parser accepts (e.g. ``prompt_cache_retention='in_memory'``,
                    # which is not one of the SDK's ``'in-memory'``/``'24h'``
                    # literals), which would make every cache hit raise and fall
                    # through to a live call — defeating the cache entirely.
                    return Response.construct(**cached)
            except Exception as exc:  # noqa: BLE001 — cache is best-effort
                logger.debug("[DatabricksCodex] cache read skipped: %s", exc)
                cache_key = None

        # CrewAI 1.14+ exposes the lazy _get_sync_client(); 1.9.x builds
        # self.client eagerly in __init__ — support both.
        getter = getattr(self, "_get_sync_client", None)
        client = getter() if callable(getter) else self.client
        response = client.responses.create(**params)

        if cache is not None and cache_key is not None:
            try:
                cache.add_cache(response.model_dump(), cache_key=cache_key)
            except Exception as exc:  # noqa: BLE001 — cache is best-effort
                logger.debug("[DatabricksCodex] cache write skipped: %s", exc)
        return response

    def _responses_create(
        self,
        params: dict[str, Any],
        from_task: Any | None = None,
        from_agent: Any | None = None,
    ) -> Any:
        """Create one response, streaming only when this LLM opted in.

        Keep the existing cached request path byte-for-byte for normal calls.
        A streamed call bypasses the response cache because replaying a completed
        response cannot reproduce its token deltas.
        """
        if not getattr(self, "stream", False):
            return self._cached_responses_create(params)
        return self._stream_responses_create(params, from_task, from_agent)

    def _stream_responses_create(
        self,
        params: dict[str, Any],
        from_task: Any | None,
        from_agent: Any | None,
    ) -> Any:
        """Consume one Responses API stream and return its terminal response."""
        getter = getattr(self, "_get_sync_client", None)
        client = getter() if callable(getter) else self.client
        response_stream = client.responses.create(**{**params, "stream": True})

        self._last_response_from_cache = False
        response = None
        chunk_index = 0
        try:
            for event in response_stream:
                event_type = getattr(event, "type", "")
                if event_type == "response.output_text.delta":
                    delta = getattr(event, "delta", "") or ""
                    if delta:
                        event_bus.emit(
                            self,
                            LLMStreamChunkEvent(
                                model=self.model,
                                chunk=delta,
                                chunk_index=chunk_index,
                                from_task=from_task,
                                from_agent=from_agent,
                            ),
                        )
                        chunk_index += 1
                elif event_type in {
                    "response.completed",
                    "response.incomplete",
                    "response.failed",
                }:
                    response = getattr(event, "response", None)

            # ``responses.create(stream=True)`` returns the SDK's basic Stream,
            # whose terminal response arrives in ``response.completed``. Accept
            # the richer ResponseStream accessor as well for SDK compatibility.
            if response is None:
                final_response = getattr(response_stream, "get_final_response", None)
                if callable(final_response):
                    response = final_response()
        finally:
            close = getattr(response_stream, "close", None)
            if callable(close):
                close()

        if response is None:
            raise RuntimeError(
                "Responses API stream ended without a terminal response event"
            )
        return response

    def _run_responses(
        self,
        params: dict[str, Any],
        available_functions: dict[str, Any] | None = None,
        from_task: Any | None = None,
        from_agent: Any | None = None,
        response_model: Any | None = None,
    ) -> Any:
        """Drive the Responses API, running the whole tool-call loop in one call.

        The Kasal runtime's contract (``runtime/executor.py``: "the transport
        runs the whole tool-call loop inside one ``call``") means that when
        ``available_functions`` is given, THIS method must execute the tools,
        feed the results back, and keep going until the model answers — exactly
        what the base ``OpenAICompletion._call_responses_api`` does.

        It used to be single-shot: it ran the FIRST tool call and returned that
        tool's raw output as the answer. So an agent that opened with a
        ``todo``/plan call (or any parallel calls) never got a turn to act on the
        plan — the MCP search it queued next never ran, and the task "completed"
        with a 0/N plan. Now it loops, round-bounded by the execution budget.

        The endpoint is stateless (no ``previous_response_id``), so each
        follow-up round resends the model's own ``function_call`` items next to
        their ``function_call_output``s — see ``_run_tool_round``.

        When ``available_functions`` is absent the model's decision is handed
        back to a caller that owns its own loop (the CrewAI executor); that path
        returns after the first response, unchanged.
        """
        from openai.types.responses import Response  # (parity import)

        # Round cap + wall-clock deadline for the tool loop. getattr-guarded so
        # the isolated unit test's minimal fake base (no _execution_budget) still
        # runs; the real base always provides both.
        budget = getattr(self, "_execution_budget", None)
        rounds, deadline = budget(from_agent) if callable(budget) else (10, None)

        turn = _Turn(params, available_functions, from_task, from_agent, response_model)
        try:
            for _round in range(max(1, rounds)):
                check_deadline = getattr(self, "_check_deadline", None)
                if callable(check_deadline):
                    check_deadline(deadline, _round, params.get("input"))

                # CrewAI 1.14+ moved the OpenAI client to a private attr; the
                # cached create uses the lazy getter. Served from litellm's cache
                # when an identical request is seen again (codex bypasses
                # litellm.completion, so we reuse the cache object directly).
                response: Response = self._responses_create(
                    params, from_task, from_agent
                )
                self._absorb(response, turn)
                answer = self._answer(response, turn)
                if answer is not _NEXT_ROUND:
                    return answer

            return self._final_answer(turn)

        except Exception as e:
            logger.error("[DatabricksCodex] API error: %s", str(e)[:300])
            # LLMCallFailedEvent.error expects a string, not an Exception
            self._emit_call_failed_event(
                error=str(e),
                from_task=from_task,
                from_agent=from_agent,
            )
            raise

    def _absorb(self, response: responses.Response, turn: _Turn) -> None:
        """Keep what one response leaves for the next request; count its usage."""
        # Capture raw output items WITH phase for next turn
        self._capture_output_items(response)

        if self.auto_chain and response.id:
            self._last_response_id = response.id
        if self.auto_chain_reasoning:
            reasoning_items = self._extract_reasoning_items(response)
            if reasoning_items:
                self._last_reasoning_items = reasoning_items

        turn.usage = self._record_round_usage(response)

        self._log_response(response)

    def _answer(self, response: responses.Response, turn: _Turn) -> object:
        """This round's answer, or ``_NEXT_ROUND`` when its tools ran."""
        # If parse_tool_outputs is enabled, return structured result
        if self.parse_tool_outputs:
            return self._parsed_answer(response, turn)

        function_calls = self._extract_function_calls_from_response(response)
        if function_calls:
            if not turn.available_functions:
                return self._delegate(function_calls, turn)
            return self._tool_round_answer(
                function_calls, turn.available_functions, turn
            )

        # No tool calls: this response is the answer.
        return self._text_answer(response, turn)

    def _complete(self, turn: _Turn, response: object, call_type: LLMCallType) -> None:
        """Announce the answer this call returns."""
        self._emit_call_completed_event(
            response=response,
            call_type=call_type,
            from_task=turn.from_task,
            from_agent=turn.from_agent,
            messages=turn.params.get("input", []),
            usage=turn.usage,
        )

    def _parsed_answer(
        self, response: responses.Response, turn: _Turn
    ) -> ParsedResponse:
        """The ``parse_tool_outputs`` answer: text plus built-in tool outputs."""
        parsed_result = ParsedResponse(
            text=self._apply_stop_words(response.output_text or ""),
            builtin_tool_outputs=self._extract_builtin_tool_outputs(response),
        )
        self._complete(turn, parsed_result.text, LLMCallType.LLM_CALL)
        return parsed_result

    def _delegate(
        self, function_calls: list[dict[str, object]], turn: _Turn
    ) -> list[dict[str, object]]:
        """Hand the model's tool calls back to a caller that owns the loop.

        The caller owns the tool loop and wants only the DECISION.
        Hand back the transport's normalized shape — flat
        {id, name, arguments}, exactly what base OpenAICompletion
        returns from its delegated path. The sole consumer,
        _as_crewai_tool_calls (harnesses/crewai/llm.py), reads these
        keys at the TOP LEVEL. Nesting name/arguments under
        "function" (the Chat Completions shape) made it read both as
        absent, so every codex tool call became a nameless
        _ToolCall and the next request 400'd on the empty
        function_call name.
        """
        delegated_calls: list[dict[str, object]] = [
            {
                "id": fc.get("id", ""),
                "name": fc.get("name", ""),
                "arguments": fc.get("arguments", "{}"),
            }
            for fc in function_calls
        ]
        self._complete(turn, delegated_calls, LLMCallType.TOOL_CALL)
        return delegated_calls

    def _tool_round_answer(
        self,
        function_calls: list[dict[str, object]],
        available_functions: dict[str, object],
        turn: _Turn,
    ) -> object:
        """Run this round's tools; a ``result_as_answer`` output ends the call."""
        answer = self._run_tool_round(turn.params, function_calls, available_functions)
        if answer is None:
            # Tools ran; their outputs are now in params["input"]. Loop
            # so the model can read them and decide the next step.
            return _NEXT_ROUND
        # A result_as_answer tool: its output IS the answer.
        answer = self._apply_stop_words(answer)
        self._complete(turn, answer, LLMCallType.TOOL_CALL)
        return answer

    def _text_answer(self, response: responses.Response, turn: _Turn) -> object:
        """A tool-free response: validated into ``response_model`` when one is
        set and the text fits it, else the text itself."""
        content = response.output_text or ""

        if turn.response_model:
            try:
                structured_result = self._validate_structured_output(
                    content, turn.response_model
                )
                self._complete(turn, structured_result, LLMCallType.LLM_CALL)
                return structured_result
            except ValueError as e:
                logging.warning(f"Structured output validation failed: {e}")

        content = self._apply_stop_words(content)
        self._complete(turn, content, LLMCallType.LLM_CALL)
        return content

    def _final_answer(self, turn: _Turn) -> str:
        """Round budget exhausted while still calling tools. One final,
        tool-less request so the model answers with what it gathered rather
        than the run ending on a bare tool result."""
        turn.params.pop("tools", None)
        response = self._responses_create(turn.params, turn.from_task, turn.from_agent)
        self._capture_output_items(response)
        if not getattr(self, "_last_response_from_cache", False):
            turn.usage = self._extract_responses_token_usage(response)
            self._track_token_usage_internal(turn.usage)
        content = self._apply_stop_words(response.output_text or "")
        self._complete(turn, content, LLMCallType.LLM_CALL)
        return content

    def _record_round_usage(self, response: Any) -> dict[str, Any] | None:
        """Count one response's tokens; the usage to report on its event.

        A cache replay reports None: the original usage is embedded in the cached
        payload but no API tokens were spent — counting it would overstate crew
        total_tokens by roughly the cache hit rate. Otherwise the usage goes on
        the event bus (LLMCallCompletedEvent carries it to the OTel bridge →
        execution_trace) and in the logs — this path bypasses litellm, so
        without this the codex path records zero token usage anywhere.
        """
        usage = self._extract_responses_token_usage(response)
        if getattr(self, "_last_response_from_cache", False):
            logger.debug("[DatabricksCodex] cache hit — token usage not counted")
            return None
        self._track_token_usage_internal(usage)
        if usage:
            logger.info(
                "[DatabricksCodex] usage: prompt=%s completion=%s total=%s",
                usage.get("prompt_tokens"),
                usage.get("completion_tokens"),
                usage.get("total_tokens"),
            )
        return usage

    def _run_tool_round(
        self,
        params: dict[str, Any],
        function_calls: list[dict[str, Any]],
        available_functions: dict[str, Any],
    ) -> str | None:
        """Execute EVERY tool call in one round; append the calls + outputs.

        Returns a string only when a tool is marked ``result_as_answer`` — its
        output is the final answer and the loop should stop. Otherwise returns
        None, meaning the outputs were appended to ``params["input"]`` and the
        caller should re-query the model with them.

        Both the model's ``function_call`` item and its ``function_call_output``
        are appended for every call, because the endpoint is stateless: an output
        whose call is absent from ``input`` is rejected with a 400 ("No tool call
        found for call_id ..."). This is also where the old single-shot bug lived
        — it ran only ``function_calls[0]`` and returned; here every call runs.
        """
        conversation = params.setdefault("input", [])
        for call in function_calls:
            call_id = call.get("id", "")
            name = call.get("name", "")
            raw_args = call.get("arguments", "{}")

            # Resend the call so its output has a matching function_call.
            conversation.append(
                {
                    "type": "function_call",
                    "call_id": call_id,
                    "name": name,
                    "arguments": (
                        raw_args if isinstance(raw_args, str) else json.dumps(raw_args)
                    ),
                }
            )

            args: Any = raw_args
            if isinstance(args, str):
                try:
                    args = json.loads(args) if args.strip() else {}
                except json.JSONDecodeError:
                    args = {}

            result = self._handle_tool_execution(name, args, available_functions)
            if result is None:
                # Unknown tool. Every sent call needs an output (a missing one is
                # a 400), so report the error back rather than dropping it.
                result = f"Error: tool {name!r} is not available."

            fn = available_functions.get(name)
            is_answer = fn is not None and getattr(fn, "result_as_answer", False)
            # A result_as_answer output IS the answer, so it is never capped.
            observed = str(result) if is_answer else cap_observation(str(result))
            conversation.append(
                {
                    "type": "function_call_output",
                    "call_id": call_id,
                    "output": observed,
                }
            )
            if is_answer:
                return str(result)
        return None

    # ------------------------------------------------------------------
    # Output-item capture (phase preservation)
    # ------------------------------------------------------------------

    def _capture_output_items(self, response: Any) -> None:
        """Extract output items from the response, preserving phase metadata.

        The Responses API returns output items like::

            {
                "type": "message",
                "role": "assistant",
                "content": [...],
                "phase": "commentary"   # <-- must be preserved
            }

        We serialise each item to a dict so it can be injected back into
        the ``input`` array on the next request.
        """
        items: list[dict[str, Any]] = []
        if not hasattr(response, "output") or not response.output:
            self._last_output_items = items
            return

        for item in response.output:
            try:
                if hasattr(item, "model_dump"):
                    item_dict = item.model_dump(exclude_none=False)
                elif hasattr(item, "to_dict"):
                    item_dict = item.to_dict()
                elif isinstance(item, dict):
                    item_dict = item
                else:
                    # Fallback: try to convert to dict
                    item_dict = (
                        dict(item)
                        if hasattr(item, "__iter__")
                        else {"type": str(type(item).__name__)}
                    )

                # The Responses API enforces a 64-char max on input[].id.
                # Output items may carry longer IDs (e.g. response IDs);
                # truncate them to avoid BAD_REQUEST errors on re-injection.
                if (
                    "id" in item_dict
                    and isinstance(item_dict["id"], str)
                    and len(item_dict["id"]) > 64
                ):
                    item_dict["id"] = item_dict["id"][:64]

                items.append(item_dict)
            except Exception:
                logger.debug(
                    "[DatabricksCodex] Could not serialise output item: %s",
                    type(item).__name__,
                )

        self._last_output_items = items

        phases = [it.get("phase") for it in items if it.get("phase")]
        if phases:
            logger.debug(
                "[DatabricksCodex] Captured %d output items, phases: %s",
                len(items),
                phases,
            )

    # ------------------------------------------------------------------
    # Diagnostics
    # ------------------------------------------------------------------

    def _log_request_params(self, params: dict[str, Any]) -> None:
        """Log outgoing request details for debugging tool-calling issues."""
        tool_count = len(params.get("tools", []))
        input_count = len(params.get("input", []))
        has_instructions = bool(params.get("instructions"))
        tool_choice = params.get("tool_choice", "not set")
        tool_names = [
            t.get("name", "?") for t in params.get("tools", []) if isinstance(t, dict)
        ]

        logger.info(
            "[DatabricksCodex] Responses API request: model=%s, input_items=%d, "
            "tools=%d%s, tool_choice=%s, has_instructions=%s",
            params.get("model", "?"),
            input_count,
            tool_count,
            f" ({', '.join(tool_names)})" if tool_names else "",
            tool_choice,
            has_instructions,
        )

        # Log full tool schemas ONCE per handler instance for debugging format
        # issues. Previously this fired on EVERY request (the request line
        # above already carries the tool names) — up to 500 chars per tool per
        # iteration, re-logged even on cache hits.
        if params.get("tools") and not getattr(self, "_tool_schemas_logged", False):
            self._tool_schemas_logged = True
            for i, tool in enumerate(params["tools"]):
                logger.info(
                    "[DatabricksCodex] Tool[%d] schema: %s",
                    i,
                    json.dumps(tool, default=str)[:500],
                )

    def _log_response(self, response: Any) -> None:
        """Log response details for debugging."""
        output_types = []
        phases = []
        if hasattr(response, "output") and response.output:
            for item in response.output:
                item_type = getattr(item, "type", "unknown")
                output_types.append(item_type)
                phase = getattr(item, "phase", None)
                if phase:
                    phases.append(phase)

        function_calls = self._extract_function_calls_from_response(response)
        text_len = (
            len(response.output_text or "") if hasattr(response, "output_text") else 0
        )

        logger.info(
            "[DatabricksCodex] Responses API response: output_items=%s, "
            "function_calls=%d, text_len=%d, phases=%s, status=%s",
            output_types,
            len(function_calls),
            text_len,
            phases or "none",
            getattr(response, "status", "unknown"),
        )

        # Log first 200 chars of text output for quick debugging
        if text_len > 0 and text_len < 500:
            logger.info(
                "[DatabricksCodex] Response text: %s",
                (response.output_text or "")[:200],
            )

        # Log function call details if any
        for i, fc in enumerate(function_calls):
            logger.info(
                "[DatabricksCodex] Function call[%d]: name=%s, args=%s",
                i,
                fc.get("name", "?"),
                str(fc.get("arguments", ""))[:200],
            )
