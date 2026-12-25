"""Switching a Databricks LLM to another enabled model when its own one fails.

``DatabricksRetryLLM`` mixes this in. When a call fails with a model-swappable
error (context window exceeded, a fatal model 4xx, a sustained rate limit), the
wrapper builds another enabled model through the normal configuration path and
delegates to it instead of failing the run. Once a fallback answers, the wrapper
keeps using it, so later turns do not fail on the original model first.

The policy (which errors are swappable, which candidate comes next) lives in
``model_fallback``. This module is the mechanics: loading the candidates once,
building and caching the fallback LLMs, and the bounded cascade over them.
"""

import logging
from typing import (
    TYPE_CHECKING,
    Awaitable,
    Callable,
    Coroutine,
    Dict,
    List,
    Optional,
    Set,
    TypeVar,
)

from sqlalchemy.exc import SQLAlchemyError

from src.core.llm.transport import LLM_CONTEXT_WINDOW_SIZES, OpenAICompletion
from src.core.logger import get_logger

if TYPE_CHECKING:
    from src.services.llm.handlers.model_fallback import ModelCandidate

logger = get_logger(__name__)

_T = TypeVar("_T")

#: ``(model_name, group_id) -> configured LLM``; see ``DatabricksRetryLLM.__init__``.
FallbackBuilder = Callable[
    [str, Optional[str]], Coroutine[object, object, OpenAICompletion]
]

#: Puts the failed request to a fallback LLM and returns its answer.
AskFallback = Callable[[OpenAICompletion], object]
AskFallbackAsync = Callable[[OpenAICompletion], Awaitable[object]]

# Sentinel distinguishing "no fallback was taken" from a real (possibly falsy)
# fallback result.
NO_FALLBACK = object()

#: How many fallback models one failure may try before giving up.
MAX_FALLBACK_HOPS = 4

#: What building a fallback LLM fails with when the candidate cannot be served:
#: a missing or invalid model configuration (ValueError, LookupError), missing
#: credentials or auth wiring (RuntimeError, ImportError), an unreachable workspace
#: or database (OSError, SQLAlchemyError), or the sync bridge timing out
#: (TimeoutError is an OSError). Each of these skips the candidate; a programming
#: error (TypeError, AttributeError, ...) is not swallowed.
_BUILD_FAILURES = (
    ValueError,
    LookupError,
    ImportError,
    RuntimeError,
    OSError,
    SQLAlchemyError,
)

#: Upper bound on one LLM call made from sync code. Generous: a long completion
#: can take minutes. The point is that a stalled call returns instead of blocking.
_LLM_CALL_TIMEOUT_SECONDS = 1800.0


def _run_coro_sync(coro: Coroutine[object, object, _T]) -> _T:
    """Run an async coroutine to completion from a synchronous context.

    Runs on the bounded async bridge: a fresh loop on a daemon thread with the
    caller's ContextVars, and a timeout that returns instead of waiting for the
    worker. The previous asyncio.run / ``with ThreadPoolExecutor`` join could block
    forever. The bridge returns a thread-local Lakebase connection to its pool
    before the worker loop closes.
    """
    from src.services.tools.async_bridge import run_async_with_context

    return run_async_with_context(coro, timeout=_LLM_CALL_TIMEOUT_SECONDS)


class ModelFallbackMixin:
    """Model fallback for an LLM wrapper; the host sets the state in ``__init__``."""

    if TYPE_CHECKING:
        # Set by the host class. Declared only for the type checker: the host is
        # a pydantic model, and class annotations here would read as fields.
        model: str
        delegate_tool_calls: bool
        _original_model_name: str
        _group_id: Optional[str]
        _fallback_candidates: Optional[List[ModelCandidate]]
        _tried_models: Set[str]
        _fallback_llm_cache: Dict[str, OpenAICompletion]
        _active_fallback: Optional[OpenAICompletion]
        _fallback_builder: Optional[FallbackBuilder]

        def _get_crew_logger(self) -> logging.Logger: ...

        def _emit_fallback_span(
            self, reason: str, candidate: ModelCandidate, method: str
        ) -> None: ...

    def _current_model_key(self) -> str:
        """The bare model key (no provider prefix) for the model in use."""
        return str(getattr(self, "model", "") or self._original_model_name).split("/")[
            -1
        ]

    def _ensure_fallback_candidates(self) -> List["ModelCandidate"]:
        """Lazily load the enabled-model candidate list (once)."""
        if self._fallback_candidates is None:
            try:
                from src.services.llm.fallback_candidates import (
                    load_fallback_candidates,
                )

                self._fallback_candidates = _run_coro_sync(
                    load_fallback_candidates(self._current_model_key(), self._group_id)
                )
            # The loader turns its own failures into []; what is left is the sync
            # bridge (a stalled read times out, a dead loop is a RuntimeError).
            except (ImportError, RuntimeError, TimeoutError) as e:
                self._get_crew_logger().warning(
                    f"[DatabricksRetryLLM] could not load fallback candidates: {e}"
                )
                self._fallback_candidates = []
        return self._fallback_candidates

    def _select_fallback(
        self, candidates: List["ModelCandidate"], reason: str
    ) -> Optional["ModelCandidate"]:
        """Choose the next model for ``reason`` given what's already been tried."""
        from src.services.llm.handlers.model_fallback import select_fallback

        current_window = (
            LLM_CONTEXT_WINDOW_SIZES.get(getattr(self, "model", ""), 0) or 0
        )
        return select_fallback(
            candidates,
            current_window,
            reason,
            self._tried_models,
            current_model=self._current_model_key(),
        )

    def _build_fallback_llm(
        self, candidate: "ModelCandidate"
    ) -> Optional[OpenAICompletion]:
        """Build (and cache) a fully-configured LLM for ``candidate`` via the
        normal config path, so it reuses the correct per-model params/auth.
        Returns None if it can't be built (e.g. no group_id)."""
        if candidate.name in self._fallback_llm_cache:
            return self._fallback_llm_cache[candidate.name]
        if not self._group_id:
            self._get_crew_logger().warning(
                "[DatabricksRetryLLM] cannot build fallback LLM without group_id"
            )
            return None
        if self._fallback_builder is None:
            return None
        try:
            llm = _run_coro_sync(self._fallback_builder(candidate.name, self._group_id))
        except _BUILD_FAILURES as e:
            self._get_crew_logger().error(
                f"[DatabricksRetryLLM] failed to build fallback LLM '{candidate.name}': {e}"
            )
            return None
        return self._adopt_fallback_llm(candidate, llm)

    async def _abuild_fallback_llm(
        self, candidate: "ModelCandidate"
    ) -> Optional[OpenAICompletion]:
        """Async variant of _build_fallback_llm (no event-loop juggling)."""
        if candidate.name in self._fallback_llm_cache:
            return self._fallback_llm_cache[candidate.name]
        if not self._group_id or self._fallback_builder is None:
            return None
        try:
            llm = await self._fallback_builder(candidate.name, self._group_id)
        except _BUILD_FAILURES as e:
            self._get_crew_logger().error(
                f"[DatabricksRetryLLM] failed to build fallback LLM '{candidate.name}': {e}"
            )
            return None
        return self._adopt_fallback_llm(candidate, llm)

    def _adopt_fallback_llm(
        self, candidate: "ModelCandidate", llm: OpenAICompletion
    ) -> OpenAICompletion:
        """Cache a newly built fallback LLM, which must not start fallbacks of its own."""
        self._disable_nested_fallback(llm)
        llm.delegate_tool_calls = self.delegate_tool_calls  # CrewAI's contract
        self._fallback_llm_cache[candidate.name] = llm
        return llm

    @staticmethod
    def _disable_nested_fallback(llm: OpenAICompletion) -> None:
        """Stop a fallback LLM from spawning its own fallbacks — the original
        wrapper owns the chain and tracks what's been tried. Only an LLM with
        this mixin has fallbacks to stop."""
        if isinstance(llm, ModelFallbackMixin):
            llm._fallback_candidates = []

    def _next_fallback(self, reason: str) -> Optional["ModelCandidate"]:
        """The next candidate for ``reason``, marked tried BEFORE it is called so a
        failing one is skipped on the next hop."""
        candidate = self._select_fallback(self._ensure_fallback_candidates(), reason)
        if candidate is not None:
            self._tried_models.add(candidate.name)
        return candidate

    def _switch_to_fallback(
        self,
        exc: BaseException,
        reason: str,
        candidate: "ModelCandidate",
        fallback_llm: OpenAICompletion,
        method: str,
    ) -> None:
        """Make ``fallback_llm`` the model later calls use, and say so in the trace."""
        self._active_fallback = fallback_llm
        self._emit_fallback_span(reason, candidate, method)
        self._get_crew_logger().warning(
            f"[DatabricksRetryLLM] model fallback ({reason}): "
            f"{self._current_model_key()} -> {candidate.name}: {str(exc)[:300]}"
        )

    def _failed_fallback_reason(
        self, candidate: "ModelCandidate", fb_exc: BaseException
    ) -> Optional[str]:
        """Why ``candidate`` failed when the next candidate may still answer, or
        None when its error is not swappable (the caller re-raises it)."""
        from src.services.llm.handlers.model_fallback import (
            ENDPOINT_MISSING,
            classify_llm_error,
            mark_endpoint_missing,
        )

        fb_reason = classify_llm_error(fb_exc)
        if not fb_reason:
            return None
        if fb_reason == ENDPOINT_MISSING:
            # This model has no serving endpoint here — remember it so it's never
            # offered again (this run or later), preventing the
            # rate-limit→undeployed-endpoint cascade from recurring.
            mark_endpoint_missing(candidate.name)
        self._get_crew_logger().warning(
            f"[DatabricksRetryLLM] fallback candidate {candidate.name} failed "
            f"({fb_reason}); trying next candidate"
        )
        return fb_reason

    def _maybe_model_fallback(
        self, exc: BaseException, method: str, ask: AskFallback
    ) -> object:
        """On a model-swappable failure, switch to another enabled model and
        return ``ask(that_model)``; otherwise return the NO_FALLBACK sentinel so
        the caller preserves its existing error handling. Synchronous path.

        Cascades: if the chosen fallback ITSELF fails with a swappable reason
        (notably ENDPOINT_NOT_FOUND — the model isn't deployed in this
        workspace), it moves on to the next candidate instead of dying. This is
        what keeps a run alive when the context-window fallback target (e.g.
        databricks-gemini-2-5-flash) is enabled in config but not served here.
        """
        from src.services.llm.handlers.model_fallback import classify_llm_error

        reason = classify_llm_error(exc)
        if not reason:
            return NO_FALLBACK
        # Bounded cascade: try successive candidates until one answers or none remain.
        for _ in range(MAX_FALLBACK_HOPS):
            candidate = self._next_fallback(reason)
            if candidate is None:
                return NO_FALLBACK
            fallback_llm = self._build_fallback_llm(candidate)
            if fallback_llm is None:
                continue
            self._switch_to_fallback(exc, reason, candidate, fallback_llm, method)
            try:
                return ask(fallback_llm)
            except Exception as fb_exc:
                next_reason = self._failed_fallback_reason(candidate, fb_exc)
                if not next_reason:
                    raise  # a non-swappable error from the fallback → surface it
                reason = next_reason
        return NO_FALLBACK

    async def _amaybe_model_fallback(
        self, exc: BaseException, method: str, ask: AskFallbackAsync
    ) -> object:
        """Async variant of _maybe_model_fallback (cascades on swappable failures)."""
        from src.services.llm.handlers.model_fallback import classify_llm_error

        reason = classify_llm_error(exc)
        if not reason:
            return NO_FALLBACK
        for _ in range(MAX_FALLBACK_HOPS):
            candidate = self._next_fallback(reason)
            if candidate is None:
                return NO_FALLBACK
            fallback_llm = await self._abuild_fallback_llm(candidate)
            if fallback_llm is None:
                continue
            self._switch_to_fallback(exc, reason, candidate, fallback_llm, method)
            try:
                return await ask(fallback_llm)
            except Exception as fb_exc:
                next_reason = self._failed_fallback_reason(candidate, fb_exc)
                if not next_reason:
                    raise
                reason = next_reason
        return NO_FALLBACK
