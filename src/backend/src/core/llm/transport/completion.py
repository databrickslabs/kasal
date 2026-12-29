"""OpenAICompletion — OpenAI-compatible provider (Chat Completions + Responses).

Authored module; surface validated against the kasal_engine datamodel
(the 33 kasal-required members of crewAI 1.15.5's 84; kasal's
DatabricksCodexCompletion subclasses this and overrides the Responses
plumbing). Uses the ``openai`` SDK — an optional dependency; a clear
ImportError is raised on first use if it is missing.
"""

import logging
from collections.abc import Callable
from typing import Any, Literal

from pydantic import BaseModel, PrivateAttr

from src.core.events.bus import event_bus
from src.core.events.types import LLMCallType, LLMReasoningChunkEvent

from .answer_recovery import answer_or_recover, answer_within_budget
from .base import BaseLLM
from .budget import (
    call_deadline,
    check_deadline,
    check_stopped,
    exhausted_mid_round,
    resolve_execution_budget,
    rounds_exhausted,
    spent_budget_answer,
    wrapup_conversation,
)
from .chat_stream import open_chat_stream, stream_chat_completion
from .context_recovery import MAX_REJECTIONS_PER_ROUND
from .context_window import ContextWindowBudget
from .exceptions import LLMContextLengthExceededError, is_context_length_exceeded
from .prompt_cache import CacheMode, cache_mode
from .request_bodies import chat_completion_body, responses_body
from .request_deadline import bounded_params

# Aliased: `function_calls` is the local variable name throughout the round
# loops, and a module-level import of the same name would shadow confusingly.
from .response_parsing import (
    REDACTED_REASONING,
    builtin_tool_outputs,
    chat_token_usage,
)
from .response_parsing import function_calls as parse_function_calls
from .response_parsing import (
    reasoning_items,
    responses_reasoning_text,
    responses_token_usage,
    split_message_content,
)
from .rpm import throttle

# Re-exported: model-config schemas and the wire-param builder ask the
# transport which thinking surface a model has.
from .thinking import thinking_mode as thinking_mode
from .tool_rounds import (
    NO_ANSWER_MARKUP_ONLY,
    RepeatGuard,
    answer_without_markup,
    run_chat_round,
    run_responses_round,
    stub_repeated_chat_round,
    stub_repeated_responses_round,
)

logger = logging.getLogger(__name__)

# A round's answer: text, or — with ``delegate_tool_calls`` and no local tool
# table — the model's tool calls, handed back for the caller to execute.
_RoundAnswer = str | list[dict[str, Any]]


#: Sent when no API key was resolved (keyless local vLLM/KAT, or a workspace
#: with none configured). Explicit so the OpenAI SDK never falls back to
#: OPENAI_API_KEY in the shared process environment.
NO_API_KEY = "no-key-configured"  # placeholder that keeps the SDK off env keys — nosemgrep: tmp.databricks.auth.hardcoded-secret-assignment


class OpenAICompletion(ContextWindowBudget, BaseLLM):
    llm_type: Literal["openai"] = "openai"

    model: str = "gpt-4o"
    timeout: float | None = None
    max_retries: int = 2
    top_p: float | None = None
    frequency_penalty: float | None = None
    presence_penalty: float | None = None
    max_tokens: int | None = None
    max_completion_tokens: int | None = None
    stream: bool = False
    # Endpoint policy: keep streaming even when usage opt-in is unsupported.
    stream_usage: bool = True
    response_format: Any | None = None
    reasoning_effort: str | None = None
    #: Anthropic extended thinking. Claude does NOT accept `reasoning_effort`;
    #: its budget is `thinking: {"type": "enabled", "budget_tokens": N}`, and the
    #: endpoint enforces `max_tokens > budget_tokens`. Set to a token count to
    #: enable; None leaves the request untouched. See `thinking.thinking_for`.
    #:
    #: Only MANUAL-mode models (Claude 4.1–4.6) use the number. On ADAPTIVE
    #: models a non-None value means "thinking on" and the depth comes from
    #: `thinking_effort` instead — they reject a budget outright.
    thinking_budget_tokens: int | None = None
    #: Depth for ADAPTIVE thinking, sent as `output_config: {"effort": ...}`.
    #: Ignored by manual-mode models, whose depth is the budget. Must be a value
    #: THIS model accepts — the scales differ per model, so validate against
    #: `model_capabilities.allowed_efforts(model)` rather than a global list.
    #: None lets the endpoint apply its own default (currently "high").
    thinking_effort: str | None = None
    api: Literal["completions", "responses"] = "completions"
    instructions: str | None = None
    store: bool | None = None
    parse_tool_outputs: bool = False
    auto_chain: bool = False
    auto_chain_reasoning: bool = False
    api_base: str | None = None

    _client: Any = PrivateAttr(default=None)
    _last_response_id: str | None = PrivateAttr(default=None)
    _last_reasoning_items: list[Any] | None = PrivateAttr(default=None)
    #: Reasoning/thinking text the model exposed on the CURRENT call, collected
    #: across streamed deltas (or read once when not streaming). Reported on
    #: LLMCallCompletedEvent so the trace records it once per call instead of
    #: once per delta. Reset per call, like _finish_reason.
    _reasoning_text: str = PrivateAttr(default="")
    #: How far the server's token count has been observed to exceed the
    #: chars-per-token estimate on THIS model's traffic — 1.0 until a rejection
    #: teaches otherwise. Divides the trim budget so the proactive trim fires
    #: where the server actually draws the line instead of every few rounds
    #: later. Only ever grows; see ``_compact_after_rejection``.
    _estimate_correction: float = PrivateAttr(default=1.0)

    def _add_reasoning(self, reasoning: str) -> None:
        """Accumulate a reasoning delta.

        ``REDACTED_REASONING`` is a FLAG, not prose: it means "the model thought
        but the provider encrypted the trace". Every delta of an encrypted stream
        reports it, so appending it like text rendered
        ``__kasal_reasoning_redacted____kasal_reasoning_redacted__…`` in the UI —
        the frontend tests the value for EQUALITY, so a repeated sentinel matched
        nothing and leaked to the user verbatim. Keep it idempotent, and never let
        it mix with real text: if any delta carries actual reasoning, that wins.
        """
        if reasoning == REDACTED_REASONING:
            if not self._reasoning_text:
                self._reasoning_text = REDACTED_REASONING
            return
        if self._reasoning_text == REDACTED_REASONING:
            self._reasoning_text = ""  # real text supersedes the placeholder
        self._reasoning_text += reasoning

    @property
    def client(self) -> Any:
        if self._client is None:
            try:
                from openai import OpenAI
            except ImportError as e:
                raise ImportError(
                    "src.core.llm.transport.OpenAICompletion requires the 'openai' "
                    "package: pip install openai"
                ) from e
            self._client = OpenAI(
                # Never an env fallback: the caller (LLMManager) resolves the
                # workspace's key; os.environ is shared by every workspace. The
                # OpenAI SDK reads OPENAI_API_KEY itself when api_key is None, so
                # an absent key is sent as an explicit placeholder instead — an
                # endpoint that needs one answers 401 rather than accepting
                # whatever key another tenant left in the environment.
                api_key=self.api_key or NO_API_KEY,
                base_url=self.base_url or self.api_base,
                timeout=self.timeout,
                max_retries=self.max_retries,
            )
        return self._client

    def supports_native_structured_output(self) -> bool:
        return True

    def supports_function_calling(self) -> bool:
        return True

    def supports_stop_words(self) -> bool:
        model = self.model.lower()
        if "gpt-5" in model:
            return False
        return not model.startswith(("o1", "o3", "o4"))

    async def acall(
        self,
        messages: str | list[dict[str, Any]],
        tools: list[dict[str, Any]] | None = None,
        callbacks: list[Any] | None = None,
        available_functions: dict[str, Callable[..., Any]] | None = None,
        from_task: Any = None,
        from_agent: Any = None,
        response_model: type[BaseModel] | None = None,
    ) -> str | Any:  # tool calls when delegated; a model with response_model
        import asyncio

        return await asyncio.to_thread(
            self.call,
            messages,
            tools,
            callbacks,
            available_functions,
            from_task,
            from_agent,
            # Endpoint handlers accept structured output via **kwargs.
            response_model=response_model,
        )

    # ------------------------------- call -------------------------------

    def call(
        self,
        messages: str | list[dict[str, Any]],
        tools: list[dict[str, Any]] | None = None,
        callbacks: list[Any] | None = None,
        available_functions: dict[str, Callable[..., Any]] | None = None,
        from_task: Any = None,
        from_agent: Any = None,
        response_model: type[BaseModel] | None = None,
    ) -> str | Any:  # tool calls when delegated; a model with response_model
        # Attribution for every delta this call streams — see BaseLLM._call_scope.
        with self._attributed(from_task, from_agent), call_deadline(from_agent):
            conversation = self._normalize_messages(messages)
            self._served_model = None  # per call, like _reasoning_text
            self._emit_call_started_event(conversation, tools, from_task, from_agent)
            try:
                if self.api == "responses":
                    text, usage, call_type = self._call_responses_api(
                        conversation, tools, available_functions, from_agent=from_agent
                    )
                else:
                    text, usage, call_type = self._call_completions_api(
                        conversation, tools, available_functions, from_agent=from_agent
                    )
            except LLMContextLengthExceededError:
                raise
            except Exception as e:
                # A delegated TASK turn (CrewAI): a spent clock ends it with the
                # partial as text, as the Kasal harness's Task does. A bare
                # agent call (Chat) still raises; its caller degrades it.
                spent = (
                    spent_budget_answer(e, self.model, conversation, from_task)
                    if self.delegate_tool_calls and from_task is not None
                    else None
                )
                if spent is None:
                    self._emit_call_failed_event(str(e), from_task, from_agent)
                    if is_context_length_exceeded(e):
                        raise LLMContextLengthExceededError(str(e)) from e
                    raise
                logger.warning("budget spent (%s); returning the partial answer", e)
                text, usage, call_type = spent, None, LLMCallType.LLM_CALL

            if isinstance(text, list):
                # Tool calls handed back for the caller to execute
                # (``delegate_tool_calls``). Not an answer: stop words, structured
                # output and the empty-answer recovery all describe TEXT. The
                # completed event still fires, carrying what the model DECIDED, so
                # the trace shows the round rather than a gap where one happened.
                self._emit_call_completed_event(
                    f"[tool_calls] {', '.join(c.get('name', '?') for c in text)}",
                    call_type,
                    usage,
                    conversation,
                    from_task,
                    from_agent,
                    finish_reason=self._finish_reason,
                    reasoning=self._reasoning_text or None,
                )
                return text

            if self.supports_stop_words():
                text = self._apply_stop_words(text)
            self._emit_call_completed_event(
                text,
                call_type,
                usage,
                conversation,
                from_task,
                from_agent,
                finish_reason=self._finish_reason,
                reasoning=self._reasoning_text or None,
            )
            # `response_model` was accepted and ignored here, so structured-output
            # callers got a JSON *string* and their
            # `isinstance(r, Model) or Model.model_validate(r)` fell back silently.
            # DatabricksRetryLLM compensated with a private coercion, which meant the
            # feature worked on exactly one provider. Honour it for all of them; the
            # helper returns the text unchanged when it does not parse, so the
            # caller's own fallback still applies.
            if response_model is not None:
                return self._validate_structured_output(text, response_model)
            return text

    # --------------------------- chat completions ---------------------------

    def _prompt_cache_mode(self) -> CacheMode | None:
        """Which ``cache_control`` dialect this endpoint takes — see prompt_cache."""
        return cache_mode(self.provider, self.model, self.api)

    def _prepare_completion_params(
        self,
        messages: list[dict[str, Any]],
        tools: list[dict[str, Any]] | None = None,
        skip_file_processing: bool = False,
    ) -> dict[str, Any]:
        """The Chat Completions body for one round — see ``request_bodies``.

        ``skip_file_processing``: crewAI 1.14.5 signature compatibility — kasal's
        LLM subclasses pass it through; the engine has no file-input processing
        path, so it is accepted and inert.
        """
        return chat_completion_body(self, messages, tools)

    def _execution_budget(self, from_agent: Any) -> tuple[int, float | None]:
        """(max tool rounds, wall-clock deadline) for one call — see budget.py."""
        return resolve_execution_budget(from_agent)

    def _check_deadline(
        self,
        deadline: float | None,
        rounds_done: int,
        conversation: list[dict[str, Any]] | None = None,
    ) -> None:
        # A user Stop ends the run at the same boundary as the wall clock:
        # before the next round's LLM request.
        check_stopped(rounds_done, self.model, conversation)
        check_deadline(deadline, rounds_done, self.model, conversation)

    def _executor(
        self, available_functions: dict[str, Callable[..., Any]]
    ) -> Callable[[str, Any], Any]:
        """A (name, arguments) -> result callable over this call's tool table."""
        return lambda name, arguments: self._handle_tool_execution(
            name, arguments, available_functions
        )

    def _answer_within_budget(
        self,
        error: Exception,
        conversation: list[dict[str, Any]],
        usage: dict[str, Any] | None,
    ) -> tuple[str, dict[str, Any] | None, LLMCallType]:
        """One last tool-less call, so a spent budget still yields an answer —
        see ``answer_recovery.answer_within_budget``; raises ``error`` when even
        that produced no answer text."""
        return (
            answer_within_budget(self, error, conversation),
            usage,
            LLMCallType.LLM_CALL,
        )

    def _wrapup_call(
        self, conversation: list[dict[str, Any]], error: Exception, *, direct: bool
    ) -> str:
        """One tool-less wrap-up call: its answer text, or '' when it said
        nothing real. A call that FAILS raises the budget error, as before.

        Un-executed tool-call markup does not count as an answer either — that
        is exactly the state a degenerate model is stuck in when the budget
        goes. The nested call() has already replaced markup-only text with
        NO_ANSWER_MARKUP_ONLY, which reads as '' here.
        """
        try:
            text = self.call(wrapup_conversation(conversation, direct=direct))
        except Exception as wrapup_failed:
            logger.warning("wrap-up call after %s failed: %s", error, wrapup_failed)
            raise error from wrapup_failed
        text = answer_without_markup(text, conversation, when_nothing_real="")
        return "" if text == NO_ANSWER_MARKUP_ONLY else text.strip()

    def _call_completions_api(
        self,
        conversation: list[dict[str, Any]],
        tools: list[dict[str, Any]] | None,
        available_functions: dict[str, Callable[..., Any]] | None,
        from_agent: Any = None,
    ) -> tuple[_RoundAnswer, dict[str, Any] | None, LLMCallType]:
        call_type = LLMCallType.LLM_CALL
        usage: dict[str, Any] | None = None
        # Per-call, like _finish_reason: a previous call's thinking must not be
        # reported against this one. Both API paths share the emit site.
        self._reasoning_text = ""
        rounds, deadline = self._execution_budget(from_agent)
        repeat_guard = RepeatGuard()
        for _round in range(rounds):
            self._check_deadline(deadline, _round, conversation)
            throttle(from_agent)
            self._trim_conversation_to_window(conversation, from_agent, tools)
            # Where THIS round's thinking starts. _reasoning_text is reset per
            # CALL (above) but appended per ROUND, so salvaging from the whole
            # buffer let an empty final round reach back into an earlier round's
            # deliberation and return the model's own tool ARGUMENTS as the
            # answer. Verified against a two-round tool call.
            reasoning_mark = len(self._reasoning_text)
            content, usage, function_calls = self._request_chat_round(
                conversation, tools, from_agent
            )
            if function_calls and not available_functions and self.delegate_tool_calls:
                # The caller runs its own tool loop; give it the decision.
                # Falling through here returns "" — a tool-call response has no
                # content — which the caller can only report as "empty response
                # from the LLM", nowhere near the real cause.
                return function_calls, usage, LLMCallType.TOOL_CALL
            if function_calls and available_functions:
                call_type = LLMCallType.TOOL_CALL
                # A batch identical to the last two is a degenerate loop (the
                # 21-times browser_close run): stop executing it, tell the
                # model to answer, and one repeat later drop the tools so the
                # next round CAN only answer.
                repeats = repeat_guard.observe(function_calls)
                if repeats >= 2:
                    stub_repeated_chat_round(conversation, content, function_calls)
                    if repeats >= 3:
                        tools = None
                    continue
                outcome = run_chat_round(
                    conversation,
                    content,
                    function_calls,
                    self._executor(available_functions),
                    deadline,
                    available_functions,
                )
                if outcome.final_answer is not None:
                    return outcome.final_answer, usage, call_type
                if outcome.exhausted:
                    return self._answer_within_budget(
                        exhausted_mid_round(self.model, conversation),
                        conversation,
                        usage,
                    )
                continue
            answer = self._answer_or_recover(
                content, usage, self._reasoning_text[reasoning_mark:]
            )
            # A "final answer" that is un-executed tool-call markup is not an
            # answer; see answer_without_markup for what stands in for it.
            answer = answer_without_markup(answer, conversation)
            return answer, usage, call_type
        return self._answer_within_budget(
            rounds_exhausted(rounds, self.model, conversation), conversation, usage
        )

    def _request_chat_round(
        self,
        conversation: list[dict[str, Any]],
        tools: list[dict[str, Any]] | None,
        from_agent: Any = None,
    ) -> tuple[str, dict[str, Any] | None, list[dict[str, Any]]]:
        """One chat request → ``(content, usage, function_calls)``.

        Retried behind forced compaction when the server rejects the prompt as
        too long (``_compact_after_rejection``); any other error propagates on
        the first attempt. The params are rebuilt per attempt because the output
        clamp is sized from the messages that were just stubbed.
        """
        rejections = 0
        while True:
            params = self._prepare_completion_params(conversation, tools)
            try:
                if self.stream:
                    return self._stream_chat_completion(params)
                response = self.client.chat.completions.create(**bounded_params(params))
            except Exception as e:
                rejections += 1
                if (
                    rejections > MAX_REJECTIONS_PER_ROUND
                    or not self._compact_after_rejection(
                        conversation, from_agent, tools, e
                    )
                ):
                    raise
                continue
            usage = self._extract_chat_token_usage(response)
            self._track_token_usage_internal(usage)
            self._note_served_model(response)
            function_calls = self._extract_function_calls_from_response(response)
            # Same block-list shape as the streaming path: without this the
            # reasoning blocks became part of the returned "answer".
            content, reasoning = split_message_content(response.choices[0].message)
            if reasoning:
                self._add_reasoning(reasoning)
                event_bus.emit(
                    self,
                    LLMReasoningChunkEvent(model=self.model, reasoning=reasoning),
                )
            self._finish_reason = getattr(response.choices[0], "finish_reason", None)
            return content, usage, function_calls

    def _answer_or_recover(self, content: str, usage: Any, reasoning: str) -> str:
        """The answer, salvaged from the reasoning channel if it went there —
        see ``answer_recovery.answer_or_recover``."""
        return answer_or_recover(
            content,
            usage,
            reasoning,
            model=self.model,
            finish_reason=self._finish_reason,
        )

    def _stream_chat_completion(
        self, params: dict[str, Any]
    ) -> tuple[str, dict[str, Any] | None, list[dict[str, Any]]]:
        """One streamed chat completion — see ``chat_stream``. Emits an event per
        text delta; returns (text, usage, calls) and records usage and the
        finish reason here, as the non-streamed path does."""
        stream = open_chat_stream(
            self, params, lambda request: self.client.chat.completions.create(**request)
        )
        streamed = stream_chat_completion(self, stream)
        if streamed.usage:
            self._track_token_usage_internal(streamed.usage)
        self._finish_reason = streamed.finish_reason
        return streamed.text, streamed.usage, streamed.function_calls

    # Delegates: the bodies live in response_parsing.py, but these names are a
    # subclass contract (DatabricksResponsesLLM calls them; its tests patch
    # them), so they stay methods.
    def _extract_chat_token_usage(self, response: Any) -> dict[str, Any] | None:
        return chat_token_usage(response)

    def _extract_function_calls_from_response(
        self, response: Any
    ) -> list[dict[str, Any]]:
        return parse_function_calls(response)

    # ----------------------------- responses api -----------------------------

    def _prepare_responses_params(
        self,
        messages: list[dict[str, Any]],
        tools: list[dict[str, Any]] | None = None,
        response_model: type[BaseModel] | None = None,
    ) -> dict[str, Any]:
        """The Responses body for one round — see ``request_bodies``."""
        return responses_body(self, messages, tools)

    def _call_responses_api(
        self,
        conversation: list[dict[str, Any]],
        tools: list[dict[str, Any]] | None,
        available_functions: dict[str, Callable[..., Any]] | None,
        from_agent: Any = None,
    ) -> tuple[_RoundAnswer, dict[str, Any] | None, LLMCallType]:
        call_type = LLMCallType.LLM_CALL
        usage: dict[str, Any] | None = None
        # Per-call, like _finish_reason: a previous call's thinking must not be
        # reported against this one. Both API paths share the emit site.
        self._reasoning_text = ""
        rounds, deadline = self._execution_budget(from_agent)
        repeat_guard = RepeatGuard()
        for _round in range(rounds):
            self._check_deadline(deadline, _round, conversation)
            throttle(from_agent)
            self._trim_conversation_to_window(conversation, from_agent, tools)
            # Where THIS round's thinking starts — same reason as the chat
            # path: _reasoning_text is reset per CALL but appended per ROUND.
            reasoning_mark = len(self._reasoning_text)
            response = self._request_responses_round(conversation, tools, from_agent)
            usage = self._extract_responses_token_usage(response)
            self._track_token_usage_internal(usage)
            text, function_calls = self._handle_responses(response)
            if function_calls and not available_functions and self.delegate_tool_calls:
                # Same contract as the chat path above.
                return function_calls, usage, LLMCallType.TOOL_CALL
            if function_calls and available_functions:
                call_type = LLMCallType.TOOL_CALL
                if not self.auto_chain:
                    # Without previous_response_id, replay the model's output
                    # before results: call IDs alone are not conversation state.
                    # Preserve reasoning items alongside the calls they produced.
                    conversation.extend(
                        (
                            item
                            if isinstance(item, dict)
                            else item.model_dump(exclude_none=True)
                        )
                        for item in response.output
                    )
                # Same degenerate-loop breaker as the chat path.
                repeats = repeat_guard.observe(function_calls)
                if repeats >= 2:
                    stub_repeated_responses_round(conversation, function_calls)
                    if repeats >= 3:
                        tools = None
                    continue
                outcome = run_responses_round(
                    conversation,
                    function_calls,
                    self._executor(available_functions),
                    deadline,
                    available_functions,
                )
                if outcome.final_answer is not None:
                    return outcome.final_answer, usage, call_type
                if outcome.exhausted:
                    return self._answer_within_budget(
                        exhausted_mid_round(self.model, conversation),
                        conversation,
                        usage,
                    )
                continue
            answer = self._answer_or_recover(
                text, usage, self._reasoning_text[reasoning_mark:]
            )
            answer = answer_without_markup(answer, conversation)
            return answer, usage, call_type
        return self._answer_within_budget(
            rounds_exhausted(rounds, self.model, conversation), conversation, usage
        )

    def _request_responses_round(
        self,
        conversation: list[dict[str, Any]],
        tools: list[dict[str, Any]] | None,
        from_agent: Any = None,
    ) -> Any:
        """One Responses request — the chat path's twin, same recovery."""
        rejections = 0
        while True:
            try:
                return self.client.responses.create(
                    **bounded_params(
                        self._prepare_responses_params(conversation, tools)
                    )
                )
            except Exception as e:
                rejections += 1
                if (
                    rejections > MAX_REJECTIONS_PER_ROUND
                    or not self._compact_after_rejection(
                        conversation, from_agent, tools, e
                    )
                ):
                    raise

    def _handle_responses(
        self,
        response: Any,
        params: dict[str, Any] | None = None,
        available_functions: dict[str, Any] | None = None,
        from_task: Any = None,
        from_agent: Any = None,
        response_model: type[BaseModel] | None = None,
    ) -> tuple[str, list[dict[str, Any]]]:
        """Extract output text + function calls; track chaining state."""
        self._last_response_id = getattr(response, "id", None)
        self._note_served_model(response)
        if self.auto_chain_reasoning:
            self._last_reasoning_items = self._extract_reasoning_items(response)
        reasoning = responses_reasoning_text(response)
        if reasoning:
            self._add_reasoning(reasoning)
            event_bus.emit(
                self,
                LLMReasoningChunkEvent(model=self.model, reasoning=reasoning),
            )
        # `output_text` is an SDK PROPERTY that joins the `output_text` blocks
        # and returns "" when there are none (openai 2.32.0) — it is never None.
        # Testing `is None` therefore made this fallback dead code for every real
        # SDK object, so a response whose text sat somewhere other than a
        # `message`/`output_text` block read as empty.
        text = getattr(response, "output_text", None)
        if not text:
            chunks = []
            for item in getattr(response, "output", None) or []:
                for part in getattr(item, "content", None) or []:
                    part_text = getattr(part, "text", None)
                    if part_text:
                        chunks.append(part_text)
            text = "".join(chunks)
        return text, self._extract_function_calls_from_response(response)

    def _extract_responses_token_usage(self, response: Any) -> dict[str, Any] | None:
        return responses_token_usage(response)

    def _extract_reasoning_items(self, response: Any) -> list[Any]:
        return reasoning_items(response)

    def _extract_builtin_tool_outputs(self, response: Any) -> list[dict[str, Any]]:
        return builtin_tool_outputs(response)
