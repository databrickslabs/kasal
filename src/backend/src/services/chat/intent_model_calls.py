"""One model call for the dispatcher's intent and routing chain.

Intent classification and capability routing ask a chain of models for a JSON
object (``DispatcherService._walk_model_chain``). Each candidate in that chain is
called the same way, and this mixin is that way: retry with exponential backoff
and a per-attempt timeout, a per-model circuit breaker (state on the class; the
policy is ``intent_breaker``), a process-wide concurrency cap, an MLflow LLM span
when MLflow is installed, and the check that what came back is a usable object.
"""

import asyncio
import logging
from types import ModuleType
from typing import Dict, Optional, Tuple, Union

from src.core.llm.robust_json import robust_json_parser
from src.services.llm.manager import LLMManager

from . import intent_breaker
from .intent_breaker import BreakerState

_mlflow: Optional[ModuleType]
try:
    import mlflow as _mlflow_module

    _mlflow = _mlflow_module
except ImportError:
    _mlflow = None
_HAS_MLFLOW = _mlflow is not None

logger = logging.getLogger(__name__)


class IntentModelCalls:
    """Calls one intent/routing model: retry, breaker, concurrency cap, tracing."""

    # --- Retry / timeout constants ---
    LLM_MAX_RETRIES = 3
    LLM_INITIAL_BACKOFF = 1.0  # exponential: 1s, 2s, 4s
    LLM_REQUEST_TIMEOUT = 30.0  # per-attempt timeout in seconds
    RETRYABLE_ERROR_TERMS: frozenset = frozenset(
        {
            "timeout",
            "connection",
            "rate limit",
            "ratelimit",
            "too many requests",
            "service unavailable",
            "503",
            "429",
            "502",
            "504",
            "gateway",
            "request_limit_exceeded",
        }
    )

    # --- Circuit breaker state (class-level, shared across instances) ---
    _intent_failures: Dict[str, BreakerState] = {}
    _failure_threshold = 5
    _circuit_reset_time = (
        60  # seconds (shorter than embedding's 300s; intent is interactive)
    )

    # --- Concurrency control ---
    _concurrency_semaphore: Optional[asyncio.Semaphore] = None
    _max_concurrent_detections = 10

    async def _call_llm_with_retry(
        self,
        messages: list,
        model: str,
        temperature: float = 0.3,
        max_tokens: int = 4000,
        extra_headers: Optional[dict] = None,
    ) -> Tuple[str, Optional[str]]:
        """Call LLMManager.completion with retry, timeout, and exponential backoff.

        Args:
            messages: Chat messages list
            model: LLM model identifier
            temperature: Sampling temperature
            max_tokens: Maximum tokens in response
            extra_headers: Optional extra HTTP headers (e.g. User-Agent for telemetry)

        Returns:
            ``(content, served_model)`` — the response text and the model key
            that ACTUALLY answered. The two differ whenever `model` was
            substituted (a Databricks model on a deployment with no workspace),
            and the llmlog row has to name the one that ran.

        Raises:
            Last encountered exception after all retries are exhausted
        """
        last_error: Optional[Exception] = None

        for attempt in range(self.LLM_MAX_RETRIES):
            try:
                out = await asyncio.wait_for(
                    self._completion(
                        messages, model, temperature, max_tokens, extra_headers
                    ),
                    timeout=self.LLM_REQUEST_TIMEOUT,
                )
                # completion() returns (content, served_model) for
                # with_served_model=True. Tolerate a bare string from any
                # wrapper or stub that ignores the flag — an unknown served
                # model is a worse log label, not a failed classification.
                if isinstance(out, tuple):
                    return out[0], out[1]
                return out, None
            except Exception as e:
                last_error = e
                error_str = str(e).lower()
                is_retryable = any(
                    term in error_str for term in self.RETRYABLE_ERROR_TERMS
                )

                if not is_retryable:
                    logger.warning(
                        "Non-retryable LLM error (attempt %s): %s", attempt + 1, e
                    )
                    raise

                backoff = self.LLM_INITIAL_BACKOFF * (2**attempt)
                logger.warning(
                    "Retryable LLM error (attempt %s/%s), retrying in %ss: %s",
                    attempt + 1,
                    self.LLM_MAX_RETRIES,
                    backoff,
                    e,
                )
                if attempt < self.LLM_MAX_RETRIES - 1:
                    await asyncio.sleep(backoff)

        if last_error is None:  # unreachable while LLM_MAX_RETRIES >= 1
            raise RuntimeError("no completion attempt was made")
        raise last_error

    @staticmethod
    async def _completion(
        messages: list,
        model: str,
        temperature: float,
        max_tokens: int,
        extra_headers: Optional[dict],
    ) -> Union[str, Tuple[str, str]]:
        """One ``LLMManager.completion`` asking for the served model too.

        ``extra_headers`` is passed only when there are some, so a call without
        them looks exactly as it always has to the transport."""
        if extra_headers:
            return await LLMManager.completion(
                messages=messages,
                model=model,
                temperature=temperature,
                max_tokens=max_tokens,
                with_served_model=True,
                extra_headers=extra_headers,
            )
        return await LLMManager.completion(
            messages=messages,
            model=model,
            temperature=temperature,
            max_tokens=max_tokens,
            with_served_model=True,
        )

    # --- Circuit breaker helpers (state lives on the class; see intent_breaker) ---

    @classmethod
    def _check_circuit_breaker(cls, model: str) -> bool:
        """Return True if the circuit is open (should fail fast)."""
        return intent_breaker.is_open(
            cls._intent_failures, model, cls._failure_threshold, cls._circuit_reset_time
        )

    @classmethod
    def _record_failure(cls, model: str) -> None:
        """Record a failure for the given model."""
        intent_breaker.record_failure(
            cls._intent_failures, model, cls._failure_threshold
        )

    @classmethod
    def _record_success(cls, model: str) -> None:
        """Reset failure counter on success."""
        intent_breaker.record_success(cls._intent_failures, model)

    # --- Concurrency helpers ---

    @classmethod
    def _get_semaphore(cls) -> asyncio.Semaphore:
        """Lazy-init the concurrency semaphore."""
        if cls._concurrency_semaphore is None:
            cls._concurrency_semaphore = asyncio.Semaphore(
                cls._max_concurrent_detections
            )
        return cls._concurrency_semaphore

    async def _complete_candidate(
        self,
        candidate: str,
        messages: list,
        span_name: str,
        extra_headers: dict,
    ) -> Tuple[Optional[str], Optional[str]]:
        """One completion against ``candidate``, under the semaphore and, when
        MLflow is available, inside an LLM span that records what was sent and
        what came back."""
        async with self._get_semaphore():
            if _HAS_MLFLOW and _mlflow is not None and hasattr(_mlflow, "start_span"):
                with _mlflow.start_span(name=span_name, span_type="LLM") as intent_span:
                    if hasattr(intent_span, "set_inputs"):
                        intent_span.set_inputs(
                            {
                                "model": candidate,
                                "messages": messages,
                                "temperature": 0.3,
                            }
                        )
                    content, served = await self._call_llm_with_retry(
                        messages=messages,
                        model=candidate,
                        extra_headers=extra_headers,
                    )
                    if hasattr(intent_span, "set_outputs"):
                        intent_span.set_outputs(
                            {"response": content[:500] if content else ""}
                        )
                    return content, served
            return await self._call_llm_with_retry(
                messages=messages,
                model=candidate,
                extra_headers=extra_headers,
            )

    @staticmethod
    def _usable_intent_object(
        candidate: str, content: Optional[str]
    ) -> Optional[Dict[str, object]]:
        """The JSON object in a model's output, or None when it is not usable."""
        if not content or not content.strip():
            logger.warning(
                "Intent model %s returned an empty response. Trying next fallback.",
                candidate,
            )
            return None
        try:
            parsed = robust_json_parser(content)
        except (ValueError, RecursionError) as e:
            # robust_json_parser reports every unparseable reply as ValueError;
            # RecursionError is json.loads on a pathologically nested one.
            logger.warning(
                "Intent model %s returned unparseable output: %s. Trying next fallback.",
                candidate,
                e,
            )
            return None
        if not isinstance(parsed, dict):
            logger.warning(
                "Intent model %s did not return a JSON object. Trying next fallback.",
                candidate,
            )
            return None
        return parsed
