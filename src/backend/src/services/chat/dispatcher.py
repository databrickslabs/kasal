"""
Service for dispatching natural language requests to appropriate generation services.

This module provides business logic for analyzing user messages and determining
whether they want to generate an agent, task, or crew, then calling the appropriate service.

The deterministic policy lives in ``intent_rules`` (over ``intent_vocabulary``), the
per-model circuit breaker in ``intent_breaker``, and the per-intent routes in
``intent_generation`` and ``intent_catalog``. This module owns the model calls, the
reads that feed them and the MLflow tracing around one dispatch.
"""

import asyncio
import contextlib
import logging
from contextlib import nullcontext
from typing import Any, ContextManager, Dict, List, Mapping, Optional, Tuple

try:
    import mlflow as _mlflow

    _HAS_MLFLOW = True
except ImportError:
    _mlflow = None  # type: ignore[assignment]
    _HAS_MLFLOW = False


from src.core.cache import intent_cache
from src.core.llm.robust_json import robust_json_parser
from src.schemas.dispatcher import DispatcherRequest, DispatcherResponse, IntentType

# The templates these prompts come from live in the database and are optimizable
# by GEPA; these constants are the rows' own source, used only when the row is
# missing. Imported rather than copied — see the fallbacks below.
from src.seeds.prompt_templates import DETECT_INTENT_TEMPLATE
from src.services.catalog.crews import CrewService
from src.services.catalog.templates import TemplateService
from src.services.chat.capability_dispatch import route_and_dispatch
from src.services.chat.intent_dispatch import detect_request_intent
from src.services.execution.logs.llm_log_service import LLMLogService
from src.services.flow_builder.flow_service import FlowService
from src.services.generation.agents import AgentGenerationService
from src.services.generation.crews import CrewGenerationService
from src.services.generation.tasks import TaskGenerationService
from src.services.llm.manager import LLMManager
from src.utils.user_context import GroupContext

from . import intent_breaker
from . import intent_vocabulary as _vocabulary
from .intent_breaker import BreakerState
from .intent_catalog import CATALOG_INTENTS, run_catalog_intent, unknown_result
from .intent_generation import GENERATION_INTENTS, run_generation_intent
from .intent_rules import (
    SemanticAnalysis,
    analyze_message_semantics,
    build_tool_catalog,
    chat_mode_result,
    clamped_confidence,
    explicit_creation_intent,
    fallback_intent,
    intent_cache_keys,
    intent_messages,
    intent_model_candidates,
    is_known_intent,
    prefer_existing_result,
    resolve_effective_tools,
    resolve_surface_intent,
)
from .model_policy import DEFAULT_DISPATCHER_MODEL, DISPATCHER_FALLBACK_MODELS
from .request_tools import resolve_request_tools
from .route_context import RouteContext
from .slash_commands import detect_slash_command
from .turn_routing import settle_turn_route

# Configure logging
logger = logging.getLogger(__name__)


class DispatcherService:
    """Service for dispatching natural language requests to generation services."""

    # --- Intent vocabulary (defined in intent_vocabulary; re-exposed here) ---
    TASK_ACTION_WORDS = _vocabulary.TASK_ACTION_WORDS
    AGENT_KEYWORDS = _vocabulary.AGENT_KEYWORDS
    AGENT_CREATION_PATTERNS = _vocabulary.AGENT_CREATION_PATTERNS
    MULTI_AGENT_PATTERNS = _vocabulary.MULTI_AGENT_PATTERNS
    TASK_CREATION_PATTERNS = _vocabulary.TASK_CREATION_PATTERNS
    MULTI_STEP_PATTERNS = _vocabulary.MULTI_STEP_PATTERNS
    CREW_KEYWORDS = _vocabulary.CREW_KEYWORDS
    EXECUTE_KEYWORDS = _vocabulary.EXECUTE_KEYWORDS
    CONFIGURE_KEYWORDS = _vocabulary.CONFIGURE_KEYWORDS
    CATALOG_KEYWORDS = _vocabulary.CATALOG_KEYWORDS

    # --- Confidence & scoring constants ---
    SEMANTIC_CONFIDENCE_NORMALIZER = 10.0
    SEMANTIC_FALLBACK_MIN_CONFIDENCE = 0.3
    SEMANTIC_OVERRIDE_THRESHOLD = 0.7
    LLM_CONFIDENCE_WEAK_THRESHOLD = 0.85
    DEFAULT_FALLBACK_CONFIDENCE = 0.5

    # --- Crew-first scoring constants ---
    CREW_BASE_SCORE = 6  # Crew is the default intent
    MULTI_STEP_BONUS = 4  # Bonus when multi-step workflow detected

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

    # detect_intent sources where NO LLM produced the answer — the result came
    # from semantic analysis or the deterministic guardrail. Logging these as a
    # "success" against a model is a lie about what ran.
    DEGRADED_INTENT_SOURCES = frozenset(
        {"semantic_fallback", "circuit_breaker_fallback", "explicit_override"}
    )

    def __init__(
        self,
        log_service: LLMLogService,
        template_service: TemplateService,
        session: Any,
    ) -> None:
        """Initialize the service; ``log_service`` records LLM interactions and
        ``session`` is the database session handed to every generation service.
        """
        self.log_service = log_service
        self.template_service = template_service
        self.session = session
        self.agent_service = AgentGenerationService(session)
        self.task_service = TaskGenerationService(session)
        self.crew_service = CrewGenerationService(session)
        self.catalog_service = CrewService(session)
        self.flow_service = FlowService(session)

    @classmethod
    def create(cls, session: Any) -> "DispatcherService":
        """
        Factory method to create a properly configured instance of the service.

        Args:
            session: Database session for repository operations

        Returns:
            An instance of DispatcherService with all required dependencies
        """
        log_service = LLMLogService.create(session)
        template_service = TemplateService(session)
        return cls(
            log_service=log_service, template_service=template_service, session=session
        )

    async def _log_llm_interaction(
        self,
        endpoint: str,
        prompt: str,
        response: str,
        model: str,
        status: str = "success",
        error_message: Optional[str] = None,
        group_context: Optional[GroupContext] = None,
    ) -> None:
        """
        Log LLM interaction using the log service.

        Args:
            endpoint: API endpoint name
            prompt: Input prompt
            response: Model response
            model: LLM model used
            status: Status of the interaction (success/error)
            error_message: Optional error message
            group_context: Optional group context for multi-group isolation
        """
        try:
            await self.log_service.create_log(
                endpoint=endpoint,
                prompt=prompt,
                response=response,
                model=model,
                status=status,
                error_message=error_message,
                group_context=group_context,
            )
            logger.info("Logged %s interaction to database", endpoint)
        except Exception as e:
            logger.error("Failed to log LLM interaction: %s", e)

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
                completion_kwargs: Dict[str, Any] = dict(
                    messages=messages,
                    model=model,
                    temperature=temperature,
                    max_tokens=max_tokens,
                    with_served_model=True,
                )
                if extra_headers:
                    completion_kwargs["extra_headers"] = extra_headers
                out = await asyncio.wait_for(
                    LLMManager.completion(**completion_kwargs),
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

    async def _walk_model_chain(
        self,
        messages: list,
        model: Optional[str],
        last_resort_model: Optional[str] = None,
        span_name: str = "intent_detection",
    ) -> Tuple[Optional[Dict[str, Any]], Optional[str], int]:
        """Ask the model chain for JSON, returning the first usable object.

        Walks the candidates preferred-first: skips a model whose circuit breaker
        is open, and on error or empty/unparseable output moves to the next. Only
        when no candidate yields a usable result does the caller drop to its own
        fallback.

        Extracted so intent classification and capability routing share ONE
        implementation of it. They need the same retry, the same breaker
        bookkeeping, the same semaphore and the same tracing, and the way those
        stop being the same is a second copy of this loop.

        Returns ``(parsed, served_model, attempted)``. ``attempted`` counts models
        actually called — breaker-open skips do not count, which is what lets the
        caller distinguish "every breaker was open" (no LLM ran at all) from "all
        attempts failed".
        """
        from src.utils.telemetry import KasalProduct, get_user_agent_header

        extra_headers = get_user_agent_header(KasalProduct.INTENT_DETECTION)
        attempted = 0

        for candidate in self._intent_model_candidates(model, last_resort_model):
            if self._check_circuit_breaker(candidate):
                logger.info(
                    "Skipping intent model %s (circuit breaker open)", candidate
                )
                continue
            attempted += 1
            try:
                content, served = await self._complete_candidate(
                    candidate, messages, span_name, extra_headers
                )
            except Exception as e:
                logger.warning(
                    "Intent model %s failed: %s. Trying next fallback.", candidate, e
                )
                self._record_failure(candidate)
                continue

            parsed = self._usable_intent_object(candidate, content)
            if parsed is None:
                continue

            # Usable result — record success and stop walking the chain.
            self._record_success(candidate)
            # `served` is the key that actually answered; it differs from the
            # candidate whenever the model was substituted downstream.
            return parsed, served or candidate, attempted

        return None, None, attempted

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
            if _HAS_MLFLOW and hasattr(_mlflow, "start_span"):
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
    ) -> Optional[Dict[str, Any]]:
        """The JSON object in a model's output, or None when it is not usable."""
        if not content or not content.strip():
            logger.warning(
                "Intent model %s returned an empty response. Trying next fallback.",
                candidate,
            )
            return None
        try:
            parsed = robust_json_parser(content)
        except Exception as e:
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

    @classmethod
    def _intent_model_candidates(
        cls, preferred: Optional[str], last_resort: Optional[str] = None
    ) -> List[str]:
        """Ordered intent models; the chain is read from this module at call time."""
        return intent_model_candidates(
            preferred, last_resort, DISPATCHER_FALLBACK_MODELS
        )

    async def _maybe_enable_mlflow_tracing(
        self, group_context: Optional[GroupContext]
    ) -> bool:
        """Enable MLflow tracing for dispatcher intent (shared parent-process setup)."""
        from src.services.otel_tracing.mlflow_parent_setup import (
            configure_parent_mlflow_tracing,
        )

        return await configure_parent_mlflow_tracing(
            self.session, group_context, label="Dispatcher"
        )

    #: Slash-command parsing lives in ``slash_commands`` — it is a parser, not
    #: dispatch logic, and it took up more of this file than the classifier does.
    #: Still bound here because it is the name every caller and test uses.
    _detect_slash_command = staticmethod(detect_slash_command)

    def _analyze_message_semantics(self, message: str) -> SemanticAnalysis:
        """Factual keyword analysis of ``message`` (see ``intent_rules``)."""
        return analyze_message_semantics(message)

    @staticmethod
    def _build_tool_catalog(available_tools: List[Dict[str, str]]) -> str:
        """Format available tools into a prompt section for the LLM."""
        return build_tool_catalog(available_tools)

    def _explicit_creation_intent(self, message: str) -> Optional[str]:
        """Deterministic intent for UNAMBIGUOUS single-entity creation requests."""
        return explicit_creation_intent(message)

    def _resolve_surface_intent(
        self, message: str, current_intent: Optional[str], chat_mode: bool
    ) -> tuple[str, Optional[str]]:
        """Apply the per-surface intent rule. Returns (intent, override_reason)."""
        return resolve_surface_intent(message, current_intent, chat_mode)

    @staticmethod
    def _resolve_effective_tools(
        requested: Optional[List[str]], enabled_titles: Mapping[str, Optional[str]]
    ) -> List[str]:
        """Restrict the tools available to generation to the workspace's ENABLED set."""
        return resolve_effective_tools(requested, enabled_titles)

    async def detect_intent(
        self,
        message: str,
        model: str,
        group_context: Optional[GroupContext] = None,
        available_tools: Optional[List[Dict[str, str]]] = None,
        chat_mode: bool = False,
        last_resort_model: Optional[str] = None,
        prefer_existing: bool = False,
    ) -> Dict[str, Any]:
        """
        Detect the intent from the user's message using LLM enhanced with semantic analysis.

        Args:
            message: User's natural language message.
            model: LLM model to use (preferred; tried first in the fallback chain).
            last_resort_model: Optional model appended after the fast fallback
                chain — used only if every faster candidate is unavailable (e.g.
                the user's selected crew model, so intent never hard-fails on a
                workspace where the fast intent models aren't enabled).
            prefer_existing: True when the user picked "Use existing". Opens the
                ChatMode fast path so the capability router can run — the ONLY
                thing that does.

        Returns:
            Dictionary containing intent, confidence, and extracted information
        """
        # Check for slash commands first (instant, no LLM needed)
        slash_result = self._detect_slash_command(message)
        if slash_result is not None:
            return slash_result

        # "Use existing": classification is settled; dispatch() picks the capability.
        if prefer_existing:
            return prefer_existing_result(message)

        # ChatMode fast path: this surface ONLY builds crews, so the
        # classification round-trip is skipped (saving a fast-model call per message).
        if chat_mode:
            return chat_mode_result(message)

        semantic_analysis = self._analyze_message_semantics(message)
        system_prompt = await self._intent_system_prompt(group_context)
        messages = intent_messages(system_prompt, message, available_tools)

        # Cache check — return cached result if available (group-scoped)
        group_id, cache_key = intent_cache_keys(
            message, model, available_tools, group_context
        )
        cached: Optional[Dict[str, Any]] = await intent_cache.get(group_id, cache_key)
        if cached is not None:
            return self._cached_intent(message, cached, chat_mode, model)

        from src.services.otel_tracing.generation_scope import generation_step

        with generation_step("Understand request"):
            result, used_model, attempted = await self._walk_model_chain(
                messages, model, last_resort_model
            )

        if result is None:
            return fallback_intent(message, chat_mode, attempted, semantic_analysis)

        logger.info("Intent resolved by model %s", used_model)
        # The model that ACTUALLY answered, which is rarely the first candidate:
        # the chain walks preferred -> fast fallbacks -> last resort.
        result["model"] = used_model
        self._normalize_llm_result(
            result, message, semantic_analysis, available_tools, chat_mode
        )

        # Cache successful LLM results (never cache fallback/degraded)
        await intent_cache.set(group_id, cache_key, result)
        return result

    async def _intent_system_prompt(self, group_context: Optional[GroupContext]) -> str:
        """The detect_intent template from the database, or its seed when absent.

        The seed is the row's own source (a fresh workspace, or a seed that has not
        run yet). A prompt with two sources has one that is quietly wrong, and it is
        always the one you are not reading, so there is no inlined copy.
        """
        system_prompt = await self.template_service.get_template_content(
            "detect_intent", group_context=group_context
        )
        return system_prompt or DETECT_INTENT_TEMPLATE

    def _cached_intent(
        self,
        message: str,
        cached: Dict[str, Any],
        chat_mode: bool,
        model: str,
    ) -> Dict[str, Any]:
        """A cached classification, with the per-surface rule applied again.

        A result cached before this guardrail existed (or from a weak model) must
        not keep misrouting, and ChatMode hits still collapse task/agent to crew.
        """
        logger.info("Intent cache hit for model %s", model)
        cached["source"] = "cache"
        new_intent, reason = self._resolve_surface_intent(
            message, cached.get("intent"), chat_mode
        )
        if reason:
            logger.info("Intent override (cache): %s -> '%s'.", reason, new_intent)
            cached["intent"] = new_intent
            cached["confidence"] = max(float(cached.get("confidence") or 0), 0.95)
            cached["source"] = "cache+surface_override"
        return cached

    def _normalize_llm_result(
        self,
        result: Dict[str, Any],
        message: str,
        semantic_analysis: SemanticAnalysis,
        available_tools: Optional[List[Dict[str, str]]],
        chat_mode: bool,
    ) -> None:
        """Fill, clamp and validate what the LLM returned, in place."""
        if "intent" not in result:
            result["intent"] = semantic_analysis["suggested_intent"]
        elif result["intent"] is not None and not is_known_intent(result["intent"]):
            # A name the router cannot dispatch would fail when the response is built.
            logger.warning(
                "Intent model returned unknown intent %r; using the semantic suggestion",
                result["intent"],
            )
            result["intent"] = semantic_analysis["suggested_intent"]
        if "confidence" not in result:
            result["confidence"] = 0.5
        else:
            # LLMs sometimes return values > 1.0 (e.g., 1.2 for 120%)
            result["confidence"] = clamped_confidence(result["confidence"])
        # A model may send null here; the enrichment below needs a dict to write into.
        if not isinstance(result.get("extracted_info"), dict):
            result["extracted_info"] = {}
        if "suggested_prompt" not in result:
            result["suggested_prompt"] = message

        # Keep only the suggested tools that were actually offered.
        raw_tools = result.get("suggested_tools", [])
        if available_tools and isinstance(raw_tools, list):
            valid_titles = {t["title"] for t in available_tools}
            result["suggested_tools"] = [t for t in raw_tools if t in valid_titles]
        else:
            result["suggested_tools"] = []

        # Enhance extracted_info with semantic analysis (factual only)
        result["extracted_info"]["semantic_analysis"] = semantic_analysis

        # Per-surface guardrail (keeps the LLM's extracted_info/suggested_prompt).
        new_intent, reason = self._resolve_surface_intent(
            message, result.get("intent"), chat_mode
        )
        if reason:
            logger.info(
                "Intent override: LLM returned '%s', %s -> forcing '%s'.",
                result.get("intent"),
                reason,
                new_intent,
            )
            result["intent"] = new_intent
            result["confidence"] = max(float(result.get("confidence") or 0), 0.95)
            result["source"] = "llm+surface_override"
        else:
            result["source"] = "llm"

    async def _route_to_capability(
        self,
        request: DispatcherRequest,
        group_context: Optional[GroupContext],
        model: str,
    ) -> Dict[str, Any]:
        """Run one prompt against the chat-published catalog and dispatch the winner.

        A thin binding: the run itself lives in ``capability_dispatch`` so this
        file does not carry it. What it hands over is the two collaborators the
        route needs and cannot build for itself — the model chain (with its
        retry, circuit breakers and tracing) and the llmlog writer.
        """
        return await route_and_dispatch(
            session=self.session,
            group_context=group_context,
            message=request.message,
            ask_models=lambda messages: self._walk_model_chain(
                messages,
                model or DEFAULT_DISPATCHER_MODEL,
                request.model,
                span_name="capability_routing",
            ),
            log_llm=self._log_llm_interaction,
            catalog_service=self.catalog_service,
            flow_service=self.flow_service,
            # The conversation this turn belongs to. Without it the router reads
            # every message as though nothing came before it.
            session_id=request.session_id,
            # False when the user broke out of a held conversation. Stickiness
            # the user cannot refuse is a trap, so the refusal has to reach here.
            allow_continuation=getattr(request, "allow_continuation", True),
        )

    async def detect_intent_logged(
        self,
        message: str,
        model: str,
        group_context: Optional[GroupContext] = None,
        available_tools: Optional[List[Dict[str, str]]] = None,
        chat_mode: bool = False,
        last_resort_model: Optional[str] = None,
        prefer_existing: bool = False,
    ) -> Dict[str, Any]:
        """detect_intent + the same llmlog record dispatch() writes.

        The preview endpoint used to classify silently, so a misroute showed up
        in llmlog as a bare generate-agent/generate-task call with no visible
        classification step — the reason a five-agent crew request that got
        force-routed to the single-agent generator looked inexplicable.
        """
        result = await self.detect_intent(
            message,
            model,
            group_context,
            available_tools,
            chat_mode=chat_mode,
            last_resort_model=last_resort_model,
            prefer_existing=prefer_existing,
        )
        # Skip when no LLM actually ran (ChatMode fast-path / slash command /
        # "Use existing", which settles the intent without asking anything),
        # otherwise every message records a phantom call against the model.
        # The capability router logs its OWN call, where one really happens.
        if result.get("source") in (
            "chat_mode_fast_path",
            "slash_command",
            "prefer_existing",
        ):
            return result

        # Report the model that ANSWERED, not the first candidate we tried.
        source = result.get("source") or ""
        degraded = source in self.DEGRADED_INTENT_SOURCES
        await self._log_llm_interaction(
            endpoint="detect-intent",
            prompt=message,
            response=str(result),
            model=result.get("model") or model,
            status="error" if degraded else "success",
            error_message=(
                f"no intent model answered; result came from {source}"
                if degraded
                else None
            ),
            group_context=group_context,
        )
        return result

    async def dispatch(
        self,
        request: DispatcherRequest,
        group_context: Optional[GroupContext] = None,
        available_tools: Optional[List[Dict[str, str]]] = None,
    ) -> Dict[str, Any]:
        """
        Dispatch the user's request to the appropriate generation service.

        Args:
            request: Dispatcher request with user message and options
            group_context: Group context from headers for multi-group isolation

        Returns:
            Dictionary containing the intent detection result and generation response
        """
        model = request.model or DEFAULT_DISPATCHER_MODEL

        # Enable MLflow tracing (same experiment as Crew execution) if workspace toggle is on
        mlflow_enabled = await self._maybe_enable_mlflow_tracing(group_context)

        with self._root_trace(mlflow_enabled, request.message) as root_trace:
            self._set_trace_inputs(root_trace, mlflow_enabled, request.message, model)
            if mlflow_enabled:
                self._log_active_trace_id()

            intent_result = await detect_request_intent(
                self,
                request,
                group_context,
                available_tools,
                DEFAULT_DISPATCHER_MODEL,
            )
            dispatcher_response = self._response_from(intent_result)
            effective_tools = await self._resolve_request_tools(
                request, group_context, available_tools
            )
            routed = await settle_turn_route(
                self.session,
                request,
                dispatcher_response,
                group_context,
                lambda: self._route_to_capability(request, group_context, model),
            )

            ctx = RouteContext(
                request=request,
                intent=dispatcher_response.intent,
                suggested_prompt=dispatcher_response.suggested_prompt,
                extracted_info=dispatcher_response.extracted_info,
                source=dispatcher_response.source,
                group_context=group_context,
                effective_tools=effective_tools,
                mlflow_enabled=mlflow_enabled,
                routed=routed,
                agent_service=self.agent_service,
                task_service=self.task_service,
                crew_service=self.crew_service,
                catalog_service=self.catalog_service,
                flow_service=self.flow_service,
            )
            generation_result = await self._run_intent(ctx, model)

            service_called = (
                dispatcher_response.intent.value
                if dispatcher_response.intent != IntentType.UNKNOWN
                else None
            )
            self._record_trace_outputs(
                root_trace,
                mlflow_enabled,
                dispatcher_response,
                service_called,
                generation_result,
            )
            return {
                "dispatcher": dispatcher_response.model_dump(),
                "generation_result": generation_result,
                "service_called": service_called,
            }

    # --- dispatch() steps ---

    @staticmethod
    def _response_from(intent_result: Dict[str, Any]) -> DispatcherResponse:
        """The classifier's dict as the typed response, confidence clamped to [0, 1]."""
        # LLMs sometimes return values > 1.0; clamp so the schema accepts it.
        confidence = min(max(float(intent_result["confidence"]), 0.0), 1.0)
        return DispatcherResponse(
            intent=IntentType(intent_result["intent"]),
            confidence=confidence,
            extracted_info=intent_result["extracted_info"],
            suggested_prompt=intent_result["suggested_prompt"],
            source=intent_result.get("source"),
            suggested_tools=intent_result.get("suggested_tools", []),
        )

    async def _resolve_request_tools(
        self,
        request: DispatcherRequest,
        group_context: Optional[GroupContext],
        available_tools: Optional[List[Dict[str, str]]],
    ) -> List[str]:
        """The request's tools, narrowed to the workspace's enabled set."""
        enabled_titles = await self._enabled_tool_titles(group_context, available_tools)
        return await resolve_request_tools(
            self.session, request.tools, group_context, enabled_titles
        )

    async def _enabled_tool_titles(
        self,
        group_context: Optional[GroupContext],
        available_tools: Optional[List[Dict[str, str]]],
    ) -> Mapping[str, Optional[str]]:
        """The workspace's enabled tool titles, in order."""
        if available_tools:
            # The router already fetched this workspace's enabled tools for this
            # very request — reuse them instead of a second fetch.
            return {
                title: None
                for title in (t.get("title") for t in available_tools)
                if title
            }
        try:
            from src.services.tools.tool_service import ToolService

            tool_svc = ToolService(self.session)
            if group_context:
                tools_resp = await tool_svc.get_enabled_tools_for_group(group_context)
            else:
                tools_resp = await tool_svc.get_enabled_tools()
            return dict.fromkeys(t.title for t in tools_resp.tools)
        except Exception as e:
            logger.warning("Failed to fetch enabled workspace tools: %s", e)
            return {}

    async def _run_intent(self, ctx: RouteContext, model: str) -> object:
        """The result for the resolved intent, from the route that owns it."""
        try:
            if ctx.intent in GENERATION_INTENTS:
                return await run_generation_intent(ctx)
            if ctx.intent == IntentType.CATALOG_ROUTE:
                # Decided before generation, so the router's answer is the result.
                return ctx.routed
            if ctx.intent in CATALOG_INTENTS:
                return await run_catalog_intent(ctx)
            logger.warning("Unknown intent detected: %s", ctx.intent)
            return unknown_result()
        except Exception as e:
            logger.error("Error in generation service: %s", e)
            await self._log_llm_interaction(
                endpoint=f"dispatch-{ctx.intent}",
                prompt=ctx.request.message,
                response=str(e),
                model=model,
                status="error",
                error_message=str(e),
                group_context=ctx.group_context,
            )
            raise

    # --- MLflow tracing around one dispatch ---

    def _root_trace(self, mlflow_enabled: bool, message: str) -> ContextManager[object]:
        """The root trace for this dispatch, or a no-op when tracing is off."""
        if not mlflow_enabled:
            return nullcontext()
        try:
            from src.services.mlflow.tracing import start_root_trace

            trace_ctx = start_root_trace("dispatcher", inputs={"message": message})
            logger.info(
                "[Dispatcher] MLflow root trace started using mlflow_tracing_service"
            )
            return trace_ctx
        except Exception as trace_e:
            logger.warning("[Dispatcher] Could not start root trace: %s", trace_e)
            return nullcontext()

    @staticmethod
    def _set_trace_inputs(
        root_trace: object, mlflow_enabled: bool, message: str, model: str
    ) -> None:
        """Set the root trace's inputs when there is a live trace to set them on."""
        if not (mlflow_enabled and root_trace is not None):
            return
        try:
            if hasattr(root_trace, "set_inputs"):
                root_trace.set_inputs({"message": message, "model": model})
                logger.info("[Dispatcher] Trace inputs set successfully")
        except Exception as input_e:
            logger.warning("[Dispatcher] Could not set trace inputs: %s", input_e)

    @staticmethod
    def _log_active_trace_id() -> None:
        """Log the active trace id for observability. Never fails the dispatch."""
        with contextlib.suppress(Exception):
            from src.services.mlflow.tracing import get_last_active_trace_id

            trace_id = get_last_active_trace_id()
            if trace_id:
                logger.info("[Dispatcher] Active trace id: %s", trace_id)

    @staticmethod
    def _record_trace_outputs(
        root_trace: object,
        mlflow_enabled: bool,
        response: DispatcherResponse,
        service_called: Optional[str],
        generation_result: object,
    ) -> None:
        """Set the root trace's outputs, summarising (not copying) the generation result."""
        if not (mlflow_enabled and root_trace is not None):
            return
        try:
            if hasattr(root_trace, "set_outputs"):
                trace_outputs: Dict[str, object] = {
                    "intent": response.intent.value,
                    "confidence": response.confidence,
                    "extracted_info": response.extracted_info,
                    "suggested_prompt": response.suggested_prompt,
                    "service_called": service_called,
                }
                # Add generation result summary (avoid large payloads)
                if generation_result and isinstance(generation_result, dict):
                    # Include type and summary info, exclude large data
                    trace_outputs["generation_summary"] = {
                        "type": generation_result.get("type"),
                        "message": generation_result.get("message"),
                        "has_result": bool(generation_result),
                    }
                root_trace.set_outputs(trace_outputs)
                logger.info("[Dispatcher] Trace outputs set successfully")
        except Exception as output_e:
            logger.warning("[Dispatcher] Could not set trace outputs: %s", output_e)
