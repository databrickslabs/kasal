"""DatabricksRetryLLM: the engine LLM for Databricks chat endpoints.

Adds what those endpoints need on the path requests actually take: retry with
backoff (longer for rate limits), a retry on an empty or placeholder answer,
token refresh on an auth error, and model fallback (``databricks_fallback``).
Requests are shaped first by ``databricks_payload``; errors are classified by
``databricks_errors``. Retry waits are traced as ``kasal.llm.retry`` spans.
"""

import logging
import time as _time_mod
from dataclasses import dataclass
from typing import (
    TYPE_CHECKING,
    Any,
    Callable,
    ClassVar,
    Dict,
    List,
    Optional,
    TypeVar,
    Union,
)

import litellm

from src.core.llm.transport import LLM, LLMContextLengthExceededError, OpenAICompletion

# Use centralized logger
from src.core.logger import get_logger
from src.services.llm.handlers.databricks_errors import (
    context_length_hint,
    is_auth_error,
    is_rate_limit_error,
    is_retryable_error,
)
from src.services.llm.handlers.databricks_fallback import (
    NO_FALLBACK,
    FallbackBuilder,
    ModelFallbackMixin,
)
from src.services.llm.handlers.databricks_payload import (
    append_placeholder_nudge,
    is_gemini_model,
    is_placeholder_response,
    merge_system_messages_for_gemini,
    sanitize_messages_for_databricks,
    sanitize_tools_for_gemini,
    strip_tool_strict,
)
from src.services.llm.handlers.databricks_token_renewal import (
    adopt_token,
    refresh_llm_token,
    renew_for_call,
    renewed_token,
)

# Configure logger using centralized configuration
logger = get_logger(__name__)

if TYPE_CHECKING:
    from openai import OpenAI
    from opentelemetry.trace import Tracer

    from src.services.llm.handlers.model_fallback import ModelCandidate


def _get_retry_tracer() -> Optional["Tracer"]:
    """Lazily obtain an OTel tracer for LLM retry instrumentation.

    Returns ``None`` when OpenTelemetry is not installed or no global
    TracerProvider has been configured (e.g. outside subprocess execution).
    The caller must handle ``None`` gracefully (no-op).
    """
    try:
        from opentelemetry import trace as _otel_trace

        tracer = _otel_trace.get_tracer("kasal.llm.retry")
        # If no real provider is set the tracer will be a no-op proxy;
        # that is fine – spans simply won't be exported.
        return tracer
    except Exception:
        return None


# DatabricksGPTOSSHandler lived here: a Harmony-format text extractor plus
# apply_monkey_patch(), which rewrote
# litellm.llms.databricks.chat.transformation.DatabricksConfig.extract_content_str
# and .extract_reasoning_content so gpt-oss reasoning blocks (which arrive with
# no "signature" field) would parse. It patched litellm's Databricks provider,
# which the engine never invokes, so it had no effect on any live call — and the
# models it existed for (databricks-gpt-oss-20b/120b) are on the REMOVED_MODELS
# prune list in seeds/model_configs.py. Recover it from git if a gpt-oss endpoint
# is ever re-seeded; it would need reimplementing against the engine's response
# handling rather than litellm's.


# What a call() attempt tells the retry loop besides an answer: try the same
# model again, or re-raise the error being handled.
_RETRY = object()
_GIVE_UP = object()


#: A chat request's messages, as ``LLM.call`` takes them.
_Messages = Union[str, List[Dict[str, Any]]]

_P = TypeVar("_P")


@dataclass(frozen=True)
class _Request:
    """One call's request: the shaped messages and what ``call`` forwards with them."""

    messages: _Messages
    kwargs: Dict[str, Any]

    def ask(self, llm: OpenAICompletion) -> object:
        """Put this request to ``llm`` (a fallback model)."""
        return llm.call(self.messages, **self.kwargs)

    async def aask(self, llm: OpenAICompletion) -> object:
        """Put this request to ``llm`` (a fallback model), asynchronously."""
        return await llm.acall(self.messages, **self.kwargs)


@dataclass
class _RetryState:
    """Where one call() retry sequence stands."""

    attempt: int = 0
    total_backoff: float = 0.0
    is_rate_limit: bool = False
    last_error: Optional[Exception] = None

    def waited(self, backoff: float) -> None:
        """Count a backoff that was slept and move to the next attempt."""
        self.total_backoff += backoff
        self.attempt += 1


@dataclass(frozen=True)
class RetryWait:
    """One backoff wait, as the ``kasal.llm.retry`` span records it.

    ``attempt`` is 0-indexed; ``error_type`` is "rate_limit", "empty_response",
    "retryable_error" or "model_fallback:<reason>"; ``method`` is the method
    that waits ("call", "acall").
    """

    attempt: int
    max_retries: int
    backoff: float
    error_type: str
    error_message: str
    is_rate_limit: bool
    method: str


class DatabricksRetryLLM(ModelFallbackMixin, LLM):
    """
    Custom LLM wrapper for Databricks models that adds retry logic for empty responses.

    Databricks models (including Llama 4 Maverick) can intermittently return empty responses,
    especially after many tool iterations. This wrapper retries the call with exponential
    backoff when an empty response is detected.

    Rate limit errors use longer backoffs (30s base) since Databricks rate limits
    typically reset after 60 seconds.
    """

    # CrewAI 1.13+ made ``LLM`` a Pydantic BaseModel, so class-level constants
    # must be annotated as ClassVar to avoid being mistaken for model fields.

    # Standard retry settings (for timeouts, connection errors, empty responses)
    MAX_RETRIES: ClassVar[int] = 3
    INITIAL_BACKOFF: ClassVar[float] = 1.0  # seconds

    # Rate limit specific settings - longer backoffs to allow quota reset
    RATE_LIMIT_MAX_RETRIES: ClassVar[int] = 5
    RATE_LIMIT_INITIAL_BACKOFF: ClassVar[float] = (
        30.0  # Databricks rate limits reset ~60s
    )
    RATE_LIMIT_MAX_BACKOFF: ClassVar[float] = 120.0  # cap at 2 minutes

    # Request timeout - prevents hanging on unresponsive endpoints.
    # litellm default is 6000s (100 min) which is way too long.
    # Databricks server-side limit is 297s, so we match it.
    REQUEST_TIMEOUT: ClassVar[float] = 297.0

    # NOTE: DatabricksRetryLLM intentionally does NOT report
    # supports_native_structured_output. Enforcing output_pydantic on the litellm
    # path routes structured output through instructor/response_model, which (a)
    # conflicts with tool-calling agents and (b) biases the model to fill the
    # schema directly instead of running the ReAct tool loop — observed as Claude
    # crews no longer calling their MCP/search tools. Databricks chat models
    # therefore keep the soft output_json downgrade (which leaves the tool loop
    # intact). Only the codex/Responses-API handler claims native support, because
    # it enforces the schema on a separate channel AND forces tool_choice, so
    # tools + structured output coexist. For deterministic structured output WITH
    # tools on Databricks, use a Responses-API (codex) model.

    def __init__(
        self,
        *,
        fallback_builder: Optional[FallbackBuilder] = None,
        **kwargs: Any,
    ) -> None:
        """Initialize the Databricks Retry LLM wrapper.

        ``fallback_builder(model_name, group_id)`` builds a fallback model. The
        production caller passes ``LLMManager.configure_kasal_llm``: this module
        must not import the manager, which imports it. Without a builder no
        fallback is built.
        """
        # Set default timeout if not provided to prevent hanging requests
        if "timeout" not in kwargs:
            kwargs["timeout"] = self.REQUEST_TIMEOUT

        # ONE retry policy, and it is this class's. The engine hands `max_retries`
        # to the OpenAI SDK client, which retries internally with its own backoff
        # — underneath the loop below, which cannot see it. At the default of 2
        # that turned a rate-limited call into (2+1) x 5 = 15 HTTP attempts, each
        # outer attempt paying the SDK's backoff before ours. The wrapper's
        # retryable set already covers what the SDK would retry (timeout,
        # connection, 429, 5xx) and its backoff is tuned to how Databricks quota
        # actually resets, so the inner layer is switched off. An explicit
        # max_retries still wins, for callers that want the SDK behaviour.
        kwargs.setdefault("max_retries", 0)

        # Databricks forwards this OpenAI-only option into Gemini's
        # generation_config, which rejects it. Generation without streaming
        # works; executing the same plan must also stay on the selected model.
        # Both Kasal and CrewAI use this transport. Usage returned by the
        # endpoint is still collected without requesting stream_options.
        if is_gemini_model(str(kwargs.get("model", ""))):
            kwargs["stream_usage"] = False

        # A global `litellm.request_timeout = REQUEST_TIMEOUT` used to be set here,
        # because litellm's Databricks provider ignored the per-call timeout. The
        # engine does not call litellm at all — `timeout` above is handed straight
        # to the OpenAI client that OpenAICompletion builds — so the global did
        # nothing but mutate process-wide litellm state.

        super().__init__(**kwargs)
        self._original_model_name = kwargs.get("model", "")
        timeout_val = kwargs.get("timeout", self.REQUEST_TIMEOUT)

        # Capture group_id at init time (main thread / request context) so
        # _try_refresh_token() can pass it explicitly to get_auth_context().
        # Background threads don't propagate contextvars, so without this the
        # PAT lookup from DB fails and the fallback silently gives up.
        self._group_id: str | None = None
        # How the credential was obtained, for the token-refresh log line.
        self._credential_method: Optional[str] = None
        try:
            from src.utils.user_context import UserContext

            ctx = UserContext.get_group_context()
            if ctx and hasattr(ctx, "primary_group_id"):
                self._group_id = ctx.primary_group_id
        except Exception as ctx_err:
            logger.debug("Could not read group context for retry LLM: %s", ctx_err)

        # Model-fallback state. When a call fails with a model-swappable error
        # (context-window exceeded, fatal model 4xx, sustained rate limit) we
        # rebuild another enabled model and delegate to it instead of failing.
        # Candidates are loaded lazily on first need (keeps the happy path free
        # of an extra DB query). _active_fallback, once set, short-circuits all
        # later calls so we don't re-fail on the original model every turn.
        self._fallback_candidates: Optional[List[ModelCandidate]] = (
            None  # lazy: None=unloaded, []=none available
        )
        self._tried_models = {self._current_model_key()}
        self._fallback_llm_cache: Dict[str, OpenAICompletion] = {}
        self._active_fallback: Optional[OpenAICompletion] = None
        self._fallback_builder = fallback_builder

        logger.info(
            "Initialized DatabricksRetryLLM wrapper for model: %s (timeout: %ss, "
            "litellm.request_timeout: %ss)",
            self._original_model_name,
            timeout_val,
            litellm.request_timeout,
        )

    def _emit_fallback_span(
        self, reason: str, candidate: "ModelCandidate", method: str
    ) -> None:
        """Surface the model switch in the trace (mirrors _emit_retry_span)."""
        try:
            self._emit_retry_span(
                RetryWait(
                    attempt=len(self._tried_models),
                    max_retries=len(self._tried_models),
                    backoff=0.0,
                    error_type=f"model_fallback:{reason}",
                    error_message=f"Falling back to model '{candidate.name}' ({reason})",
                    is_rate_limit=(reason == "rate_limit"),
                    method=method,
                )
            )
        except Exception as fallback_trace_err:
            logger.debug("Fallback retry trace not recorded: %s", fallback_trace_err)

    # supports_function_calling() used to be overridden here to return True,
    # because litellm's registry reported None for Databricks-hosted models and
    # crewAI would then fall back to the ReAct text pattern (which GPT-5 does not
    # follow — it hallucinates tool results instead of emitting Action:). The
    # engine's BaseLLM returns True for every model and consults no registry, so
    # the override said nothing the base class did not already say.

    def supports_stop_words(self) -> bool:
        """Check if this model supports the 'stop' parameter.

        Mostly redundant with ``OpenAICompletion.supports_stop_words`` (which
        already returns False when "gpt-5" appears in the model id). Kept for the
        one case it covers and the base does not: an endpoint named "gpt5" with no
        hyphen. Delegates otherwise.
        """
        model_lower = self._original_model_name.lower()
        if "gpt-5" in model_lower or "gpt5" in model_lower:
            return False
        return super().supports_stop_words()

    def _get_crew_logger(self) -> logging.Logger:
        """Get the crew logger for subprocess-compatible logging."""
        try:
            from src.core.logger import LoggerManager

            return LoggerManager.get_instance().crew
        except Exception:
            return logger  # Fallback to module logger

    def _is_rate_limit_error(self, error_str: str) -> bool:
        """True when the lowercased error text reports a rate limit."""
        return is_rate_limit_error(error_str)

    def _is_retryable_error(self, error_str: str) -> bool:
        """True when the lowercased error text is worth retrying (rate limits included)."""
        return is_retryable_error(error_str)

    def _context_length_hint(self, error_str: str) -> Optional[str]:
        """Guidance when the prompt no longer fits the model; see ``context_length_hint``."""
        return context_length_hint(error_str)

    def _is_auth_error(self, error_str: str) -> bool:
        """True when the lowercased error text reports an expired or invalid token."""
        return is_auth_error(error_str)

    def _try_refresh_token(self) -> bool:
        """Attempt to refresh the api_key after an auth error (see databricks_token_renewal)."""
        return refresh_llm_token(self)

    @property
    def client(self) -> "OpenAI":
        """The OpenAI client, built on the token this call should send.

        Asked on every access, so a renewable credential's token is current for
        each attempt: a run that outlives its token does not spend a 401 retry on
        it first (see databricks_token_renewal).
        """
        adopt_token(self, renewed_token(self._group_id))
        client: "OpenAI" = super().client
        return client

    def _get_backoff_time(self, attempt: int, is_rate_limit: bool) -> float:
        """Calculate backoff time based on error type and attempt number.

        Rate limit errors use longer backoffs (30s, 60s, 120s) to allow
        Databricks quota to reset (~60 seconds).

        Other errors use standard short backoffs (1s, 2s, 4s).

        Args:
            attempt: Current attempt number (0-indexed)
            is_rate_limit: Whether this is a rate limit error

        Returns:
            Backoff time in seconds
        """
        if is_rate_limit:
            backoff: float = self.RATE_LIMIT_INITIAL_BACKOFF * (2**attempt)
            return min(backoff, self.RATE_LIMIT_MAX_BACKOFF)
        else:
            backoff = self.INITIAL_BACKOFF * (2**attempt)  # int**int is Any
            return backoff

    def _get_max_retries(self, is_rate_limit: bool) -> int:
        """Get max retries based on error type.

        Rate limit errors get more retries since they just need time to reset.

        Args:
            is_rate_limit: Whether this is a rate limit error

        Returns:
            Maximum number of retry attempts
        """
        return self.RATE_LIMIT_MAX_RETRIES if is_rate_limit else self.MAX_RETRIES

    def _emit_retry_span(self, wait: RetryWait) -> None:
        """Emit an OTel span covering the retry backoff wait.

        The span duration matches the ``time.sleep(wait.backoff)`` so the trace
        timeline visually shows each wait period. Attributes carry enough detail
        to diagnose retry storms from the trace UI alone.
        """
        tracer = _get_retry_tracer()
        if tracer is None:
            # OTel not available – just sleep without tracing
            _time_mod.sleep(wait.backoff)
            return

        try:
            from opentelemetry.trace import StatusCode

            with tracer.start_as_current_span("kasal.llm.retry") as span:
                span.set_attribute("kasal.event_type", "llm_retry")
                span.set_attribute("kasal.retry.attempt", wait.attempt + 1)
                span.set_attribute("kasal.retry.max_retries", wait.max_retries)
                span.set_attribute("kasal.retry.backoff_seconds", wait.backoff)
                span.set_attribute("kasal.retry.error_type", wait.error_type)
                span.set_attribute("kasal.retry.is_rate_limit", wait.is_rate_limit)
                span.set_attribute("kasal.retry.method", wait.method)
                span.set_attribute("kasal.retry.model", self._original_model_name)
                if wait.error_message:
                    span.set_attribute(
                        "kasal.retry.error_message", wait.error_message[:500]
                    )
                span.set_status(StatusCode.OK, f"Retry backoff {wait.backoff}s")

                # The sleep happens *inside* the span so the span duration
                # matches the actual wait – making it visible in the timeline.
                _time_mod.sleep(wait.backoff)
        except Exception:
            # Never let tracing failures interrupt the retry logic
            _time_mod.sleep(wait.backoff)

    def _record_retry_summary(
        self, total_attempts: int, total_backoff: float, method: str
    ) -> None:
        """Add a span event summarising the retry sequence on the current span.

        This is a lightweight annotation: if an outer span is active (e.g.
        from the CrewAI event bridge) the summary will appear as an event on
        that span.  If there is no active span this is a no-op.
        """
        try:
            from opentelemetry import trace as _otel_trace

            current = _otel_trace.get_current_span()
            if current and current.is_recording():
                current.add_event(
                    "llm_retry_summary",
                    attributes={
                        "kasal.retry.total_attempts": total_attempts,
                        "kasal.retry.total_backoff_seconds": total_backoff,
                        "kasal.retry.model": self._original_model_name,
                        "kasal.retry.method": method,
                    },
                )
        except Exception as summary_err:
            logger.debug("Retry summary trace not recorded: %s", summary_err)

    @staticmethod
    def _sanitize_messages_for_databricks(messages: _P) -> _P:
        """Fix messages the Databricks API would reject; see ``databricks_payload``."""
        return sanitize_messages_for_databricks(messages)

    def _fix_message_format_for_llama(
        self, messages: _Messages, crew_log: logging.Logger
    ) -> _Messages:
        """
        Fix message format for Llama models only.

        Llama 4 (like Mistral) requires:
        1. Messages to alternate between user and assistant
        2. Last message should be 'user' role (not 'assistant')

        This fix is NOT applied to other models (Claude, Qwen, DBRX, etc.)
        which have their own message format requirements.

        Returns fixed messages list.
        """
        if not messages or not isinstance(messages, list):
            return messages

        # Only apply fix for Llama models - other models (Claude, Qwen, etc.) don't need it
        model_lower = self._original_model_name.lower()
        if "llama" not in model_lower:
            return messages

        # Check if last message is 'assistant' - Llama doesn't like this
        if messages[-1].get("role") == "assistant":
            crew_log.info(
                "[DatabricksRetryLLM] Fixing message format for Llama: adding user continuation prompt"
            )
            return [
                *messages,
                {"role": "user", "content": "Please continue with your response."},
            ]

        return messages

    def _coerce_to_response_model(self, result: Any, kwargs: Dict[str, Any]) -> Any:
        """Parse a JSON-string result into ``response_model``.

        The parsing itself lives in ``BaseLLM._validate_structured_output`` — the
        engine honours ``response_model`` for every provider now, so this is only
        the adapter for the ``**kwargs`` shape this wrapper's callers use, and no
        longer a second implementation. Returns ``result`` untouched when there is
        no model to parse into.
        """
        rm = kwargs.get("response_model")
        if rm is None or not isinstance(result, str):
            return result
        return self._validate_structured_output(result, rm)

    def call(
        self,
        messages: Union[str, List[Dict[str, Any]]],
        tools: Optional[List[Dict[str, Any]]] = None,
        callbacks: Optional[List[Any]] = None,
        available_functions: Optional[Dict[str, Callable[..., Any]]] = None,
        from_task: Any = None,
        from_agent: Any = None,
        response_model: Any = None,
        **kwargs: Any,
    ) -> Any:
        """
        Override the call method to add retry logic for empty responses.

        When Databricks returns an empty response (which happens intermittently,
        especially after many tool iterations), we retry with exponential backoff.
        Also fixes message format for Llama 4 compatibility.

        Rate limit errors get special treatment with longer backoffs (30s, 60s, 120s)
        and more retries (5 vs 3) since they just need time for quota to reset.

        Retry attempts are emitted as OTel spans so they appear in the trace
        timeline.  Each span covers the backoff wait period.
        """
        crew_log = self._get_crew_logger()
        forwarded: Dict[str, Any] = {
            "tools": tools,
            "callbacks": callbacks,
            "available_functions": available_functions,
            "from_task": from_task,
            "from_agent": from_agent,
            **kwargs,
            "response_model": response_model,  # forwarded with the rest
        }

        # Already fell back to a working model on a previous turn — keep using it.
        if self._active_fallback is not None:
            return self._active_fallback.call(messages, **forwarded)

        request = _Request(self._prepare_request(messages, tools, crew_log), forwarded)
        return self._call_with_retries(request, crew_log)

    def _prepare_request(
        self, messages: _Messages, tools: object, crew_log: logging.Logger
    ) -> _Messages:
        """Shape messages and tools the way Databricks endpoints accept them.

        Both ``call`` and ``acall`` send through this. Tools are fixed in place.
        """
        model = str(getattr(self, "model", ""))
        # Fix message format for Llama 4 before making calls
        fixed_messages = self._fix_message_format_for_llama(messages, crew_log)
        # Sanitize empty content blocks that Databricks API rejects
        fixed_messages = self._sanitize_messages_for_databricks(fixed_messages)
        # Gemini-on-Databricks quirks. These ran inside a litellm.completion monkey
        # patch, which the engine bypasses entirely — so a Databricks-served Gemini
        # model was reaching the endpoint unsanitized: multiple system prompts (only
        # one is supported) and $defs/$ref in tool schemas (rejected). Applying them
        # on the path the request actually takes is both the fix and the reason the
        # patch could be deleted.
        merge_system_messages_for_gemini(fixed_messages, model)
        if tools and isinstance(tools, list):
            sanitize_tools_for_gemini(tools, model)
            strip_tool_strict(tools)
        return fixed_messages

    def _call_with_retries(self, request: _Request, crew_log: logging.Logger) -> object:
        """Send ``request`` until an attempt answers or the retry budget is spent."""
        state = _RetryState()
        while state.attempt < self._get_max_retries(state.is_rate_limit):
            try:
                outcome = self._attempt(request, state, crew_log)
            except Exception as e:
                state.last_error = e
                outcome = self._after_failed_attempt(e, state, request, crew_log)
                if outcome is _GIVE_UP:
                    raise
            if outcome is not _RETRY:
                return outcome

        # If we get here, we've exhausted retries
        if state.attempt > 0:
            self._record_retry_summary(state.attempt, state.total_backoff, "call")
        if state.last_error:
            raise state.last_error
        return ""

    def _attempt(
        self, request: _Request, state: _RetryState, crew_log: logging.Logger
    ) -> object:
        """One request: its answer, ``""`` when every attempt came back empty, or
        ``_RETRY``."""
        max_retries = self._get_max_retries(state.is_rate_limit)
        messages = request.messages
        msg_count = len(messages) if isinstance(messages, list) else 1
        crew_log.info(
            f"[DatabricksRetryLLM] call() attempt {state.attempt + 1}/{max_retries} with {msg_count} messages"
        )
        # Call the parent class method with all arguments (including new kwargs like response_model)
        result = super().call(messages, **request.kwargs)

        # Check if response is empty — a bare "Calling tools." placeholder echo is
        # treated the same (it is never an answer).
        is_placeholder = is_placeholder_response(result)
        if result is None or result == "" or is_placeholder:
            return self._after_empty_answer(request, state, is_placeholder, crew_log)

        if state.attempt > 0:
            self._record_retry_summary(state.attempt + 1, state.total_backoff, "call")
        crew_log.info(
            f"[DatabricksRetryLLM] Success, response length: {len(str(result))}"
        )
        # Structured-output callers (e.g. memory consolidation) expect a
        # response_model instance, not a JSON string — coerce it here.
        return self._coerce_to_response_model(result, request.kwargs)

    def _after_empty_answer(
        self,
        request: _Request,
        state: _RetryState,
        is_placeholder: bool,
        crew_log: logging.Logger,
    ) -> object:
        """Retry an empty or placeholder answer; ``""`` once no attempt is left."""
        max_retries = self._get_max_retries(state.is_rate_limit)
        if state.attempt >= max_retries - 1:
            crew_log.error(
                f"[DatabricksRetryLLM] Empty response after {max_retries} attempts - failing"
            )
            if state.attempt > 0:
                self._record_retry_summary(
                    state.attempt + 1, state.total_backoff, "call"
                )
            return ""

        if is_placeholder:
            append_placeholder_nudge(request.messages)
        backoff = self._get_backoff_time(state.attempt, is_rate_limit=False)
        kind = "Placeholder (Calling tools.)" if is_placeholder else "Empty"
        crew_log.warning(
            f"[DatabricksRetryLLM] {kind} response (attempt {state.attempt + 1}/{max_retries}). "
            f"Retrying in {backoff}s..."
        )
        self._emit_retry_span(
            RetryWait(
                attempt=state.attempt,
                max_retries=max_retries,
                backoff=backoff,
                error_type="empty_response",
                error_message=(
                    "LLM echoed the tool-call placeholder"
                    if is_placeholder
                    else "LLM returned empty response"
                ),
                is_rate_limit=False,
                method="call",
            )
        )
        state.waited(backoff)
        return _RETRY

    def _after_failed_attempt(
        self,
        error: Exception,
        state: _RetryState,
        request: _Request,
        crew_log: logging.Logger,
    ) -> object:
        """Decide what a failed attempt means: ``_RETRY``, a fallback model's
        answer, or ``_GIVE_UP``."""
        error_str = str(error).lower()
        state.is_rate_limit = self._is_rate_limit_error(error_str)
        # Rate limits get more retries
        max_retries = self._get_max_retries(state.is_rate_limit)

        if self._is_retryable_error(error_str) and state.attempt < max_retries - 1:
            backoff = self._get_backoff_time(state.attempt, state.is_rate_limit)
            label = "rate_limit" if state.is_rate_limit else "retryable_error"
            crew_log.warning(
                f"[DatabricksRetryLLM] {label} (attempt {state.attempt + 1}/{max_retries}): {error}. "
                f"Retrying in {backoff}s..."
            )
            self._emit_retry_span(
                RetryWait(
                    attempt=state.attempt,
                    max_retries=max_retries,
                    backoff=backoff,
                    error_type=label,
                    error_message=str(error),
                    is_rate_limit=state.is_rate_limit,
                    method="call",
                )
            )
            state.waited(backoff)
            return _RETRY

        # Auth errors: try refreshing token (OBO → SPN/PAT fallback)
        if self._is_auth_error(error_str) and self._try_refresh_token():
            crew_log.info(
                f"[DatabricksRetryLLM] Retrying after token refresh (attempt {state.attempt + 1})"
            )
            state.attempt += 1
            return _RETRY
        return self._fall_back_or_give_up(error, state, request, crew_log)

    def _fall_back_or_give_up(
        self,
        error: Exception,
        state: _RetryState,
        request: _Request,
        crew_log: logging.Logger,
    ) -> object:
        """Answer from another model, or ``_GIVE_UP`` (re-raise ``error``).

        Model fallback switches to another enabled model before giving up
        (context-window exceeded, fatal model 4xx, or rate-limit after same-model
        backoff). For a context-window error with no larger model available it
        returns the sentinel, and the error is raised as CrewAI's context-length
        exception so its summarization runs.
        """
        fb = self._maybe_model_fallback(error, "call", request.ask)
        if fb is not NO_FALLBACK:
            return fb
        hint = self._context_length_hint(str(error).lower())
        if hint:
            crew_log.error(f"[DatabricksRetryLLM] Context window exceeded: {error}")
            # Must be CrewAI's context-length exception (with a
            # CONTEXT_LIMIT_ERRORS-matching message) so that
            # respect_context_window summarization fires instead of the agent
            # replaying the whole task max_retry times.
            raise LLMContextLengthExceededError(hint) from error
        crew_log.error(f"[DatabricksRetryLLM] Non-retryable error: {error}")
        if state.attempt > 0:
            self._record_retry_summary(state.attempt + 1, state.total_backoff, "call")
        return _GIVE_UP

    async def acall(
        self,
        messages: Union[str, List[Dict[str, Any]]],
        tools: Optional[List[Dict[str, Any]]] = None,
        callbacks: Optional[List[Any]] = None,
        available_functions: Optional[Dict[str, Callable[..., Any]]] = None,
        from_task: Any = None,
        from_agent: Any = None,
        response_model: Any = None,
        **kwargs: Any,
    ) -> Any:
        """Async counterpart of call() with model fallback.

        The base LLM.acall (used by CrewAI's context-window summarization,
        among others) bypassed this wrapper entirely, so async failures — most
        importantly a summarization prompt that itself blows the context window
        — fell straight through with no fallback. This override closes that gap:
        it applies the same request shaping as call() (``_prepare_request``) and,
        on a model-swappable error, delegates to another enabled model.
        """
        crew_log = self._get_crew_logger()
        forwarded: Dict[str, Any] = {
            "tools": tools,
            "callbacks": callbacks,
            "available_functions": available_functions,
            "from_task": from_task,
            "from_agent": from_agent,
            **kwargs,
            "response_model": response_model,  # forwarded with the rest
        }

        if self._active_fallback is not None:
            return await self._active_fallback.acall(messages, **forwarded)

        await renew_for_call(self)
        request = _Request(self._prepare_request(messages, tools, crew_log), forwarded)
        try:
            result = await super().acall(request.messages, **forwarded)
            # Coerce a JSON-string structured-output result into its response_model
            # (parity with call()), so structured-output callers get an instance.
            return self._coerce_to_response_model(result, forwarded)
        except Exception as e:
            fb = await self._amaybe_model_fallback(e, "acall", request.aask)
            if fb is not NO_FALLBACK:
                return fb
            raise

    # NOTE: the crewAI-era _handle_non_streaming_response override is gone:
    # kasal_engine's LLM funnels every completion through call()/acall(),
    # which this class already wraps with retry + fallback logic.


# NOTE: the crewAI-era apply_tool_calls_fix() patch is obsolete under
# kasal_engine: its completions loop executes tool_calls whenever they are
# present, even when the response also carries content text
# (see src.core.llm.transport.completion.OpenAICompletion._call_completions_api).


# `apply_empty_content_fix()` used to live here and ran at import: it wrapped
# litellm.completion to sanitize empty assistant content plus Gemini tool
# schemas / system messages "at the litellm level [so] every code path is
# covered". No code path goes through litellm any more — the engine talks to
# the endpoint with the OpenAI SDK — so it covered nothing. Its three fixes now
# live in databricks_payload and run from DatabricksRetryLLM._prepare_request, on
# the path requests actually take.
# LLMManager.completion_with_usage, the one remaining direct litellm caller,
# applies _sanitize_messages_for_databricks itself.
