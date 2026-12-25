"""
LLM Manager — the public facade for LLM work in kasal.

Turns a model KEY from the catalogue into a configured ``kasal_engine`` LLM:
database lookup, per-tenant credentials (OBO -> SPN -> PAT), endpoint URLs and
the parameter rules a given endpoint imposes. Entry points:

- ``LLMManager.completion()`` — standalone calls (intent detection, generation
  services, ...); 38+ call sites, so this signature stays stable.
- ``LLMManager.configure_kasal_llm()`` / ``get_llm()`` — a configured ``LLM``
  for crew, flow and chat execution.
- ``LLMManager.get_embedding(s)()`` — thin delegates to
  ``src/core/llm/embeddings.py``.

Layering is documented in ``src/core/llm/__init__.py``. The rule that matters
here: **litellm is not on the LLM path**. The engine drives endpoints with the
OpenAI SDK, so litellm globals and patches reach only ``completion_with_usage``,
and every parameter set when building an LLM IS sent — there is no drop-params
safety net behind this module.
"""

import asyncio
import concurrent.futures
import contextvars
import functools
import logging
import os
import time
from contextlib import AbstractContextManager, nullcontext
from typing import (
    TYPE_CHECKING,
    Any,
    Callable,
    Dict,
    List,
    Literal,
    Mapping,
    Optional,
    Tuple,
    Union,
    overload,
)

import litellm
from litellm import CustomLogger
from litellm.types.caching import LiteLLMCacheType

from src.core.llm.transport import LLM, OpenAICompletion
from src.core.logger import LoggerManager
from src.schemas.model_provider import ModelProvider
from src.services.llm.call_options import (
    apply_output_budget,
    is_http_400,
    merge_extra_headers,
    served_model_names,
    usage_auth,
    usage_limits,
)
from src.services.llm.context_windows import register_seeded_context_windows
from src.services.llm.fallback_candidates import load_fallback_candidates
from src.services.llm.group_context import get_group_id_from_context
from src.services.llm.provider_routing import (
    _DATABRICKS_OPENAI_RESPONSES_MODELS as _DATABRICKS_OPENAI_RESPONSES_MODELS,
)
from src.services.llm.provider_routing import (
    ProviderRoute,
    RouteRequest,
    databricks_route,
    log_model_choice,
    route_provider,
)
from src.services.llm.provider_routing import (
    uses_databricks_responses_api as _uses_databricks_responses_api,
)
from src.services.llm.wire_params import (
    DEFAULT_THINKING_BUDGET_TOKENS as DEFAULT_THINKING_BUDGET_TOKENS,
)
from src.services.llm.wire_params import (
    LLMParams,
    ModelSpec,
    apply_extended_thinking,
    catalogue_temperature,
    databricks_params,
    provider_params,
    responses_base_url,
)

if TYPE_CHECKING:
    from src.services.llm.handlers.model_fallback import ModelCandidate

#: Concurrent blocking LLM calls per server process (was the
#: KASAL_LLM_MAX_CONCURRENCY env var). A pool sized at import, so a constant.
LLM_MAX_CONCURRENCY = 64

# Dedicated executor for blocking LLM calls. ``asyncio.to_thread`` shares the
# loop's DEFAULT ThreadPoolExecutor (max ~min(32, cpu+4) workers) with every
# other to_thread user in the process, and Databricks LLM calls run with ~300s
# timeouts — a burst of slow calls saturated that pool and queued ALL
# concurrent chat users (plus every other to_thread caller) behind it. A
# dedicated, larger pool caps LLM concurrency without starving anyone else.
_LLM_EXECUTOR = concurrent.futures.ThreadPoolExecutor(
    max_workers=LLM_MAX_CONCURRENCY,
    thread_name_prefix="llm-call",
)


async def _run_llm_blocking(
    func: Callable[..., Any], /, *args: Any, **kwargs: Any
) -> Any:
    """Run a blocking LLM call on the dedicated executor.

    Mirrors ``asyncio.to_thread`` semantics (contextvars propagate, so ambient
    group/user context inside callbacks keeps working) but on ``_LLM_EXECUTOR``.
    """
    loop = asyncio.get_running_loop()
    ctx = contextvars.copy_context()
    call = functools.partial(ctx.run, func, *args, **kwargs)
    return await loop.run_in_executor(_LLM_EXECUTOR, call)


# Endpoint-specific LLM subclasses. This import no longer carries side effects:
# the module used to apply two litellm monkey patches at import time, both of
# which the engine bypasses (it speaks to endpoints with the OpenAI SDK).
from src.services.llm.handlers.databricks_retry_llm import (  # noqa: E402 - import follows module initialization
    DatabricksRetryLLM,
)
from src.services.llm.handlers.vllm import (  # noqa: E402 - import follows module initialization
    VLLMFunctionCallingLLM,
)
from src.services.llm.params import (  # noqa: E402 - import follows module initialization
    resolve as resolve_llm_params,
)

# ApiKeysService and DatabricksURLUtils are no longer called here (provider
# routing moved to provider_routing.py); they stay importable from this module
# because tests patch their methods through it.
from src.services.settings.api_keys import (  # noqa: E402 - import follows module initialization
    ApiKeysService as ApiKeysService,
)
from src.services.settings.models import (  # noqa: E402 - import follows module initialization
    ModelConfigService,
)
from src.utils.coercion import (  # noqa: E402 - import follows module initialization
    positive_int,
)
from src.utils.databricks_url_utils import (  # noqa: E402 - import follows module initialization
    DatabricksURLUtils as DatabricksURLUtils,
)

# The former crewai_memory_patch / crewai_instructor_patch side-effect
# imports are gone: kasal_engine's analyze models are tolerant of
# stringified-JSON metadata by design, and InternalInstructor accepts
# per-call api_key/base_url natively.


# The log directory comes from LoggerManager, which owns that decision. This
# used to recompute it as Path(__file__).parent.parent.parent / "logs" — a
# depth-counting path that was correct only while this module lived at
# src/core/. When it moved to src/services/llm/ the same expression started
# resolving to backend/src/logs, so LLM logs and the litellm disk cache were
# written INTO the source tree, in production as well as in tests.
log_dir = str(LoggerManager.get_instance().log_dir)
log_file_path = os.path.join(log_dir, "llm.log")

# Configure standard Python logger to also write to the llm.log file
logger = logging.getLogger(__name__)


def _responses_output_cap(model_config: Dict[str, Any]) -> Dict[str, int]:
    """``output_token_cap`` from the model's settings, when it sets one."""
    cap = (model_config.get("params") or {}).get("output_token_cap")
    return {"output_token_cap": int(cap)} if cap else {}


def _vllm_llm(
    llm_params: Dict[str, Any], model_config: Dict[str, Any]
) -> Optional[VLLMFunctionCallingLLM]:
    """The vLLM function-calling LLM, unless the model turned tool calling off.

    Per-model settings (Configuration → Models), formerly the
    VLLM_SUPPORTS_TOOLS / VLLM_TOOL_CHOICE env vars.
    """
    params = model_config.get("params") or {}
    if not params.get("supports_tools", True):
        return None
    return VLLMFunctionCallingLLM(
        **llm_params, tool_choice=str(params.get("tool_choice", "auto"))
    )


logger.setLevel(logging.DEBUG)


def _refused_params(
    model_config_dict: Dict[str, Any], served_model: Optional[str]
) -> List[str]:
    """Parameter names to strip before the request is built.

    The union of two sources, and both are needed:

    * ``ModelConfig.unsupported_params`` — the hand-declared list. It is the
      escape hatch for an endpoint nobody has measured, and for a workspace whose
      serving config differs from ours.
    * ``core.llm.model_capabilities`` — MEASURED refusals. This is what makes the
      filter real: the column was empty for all 63 seeded models, so the filter
      existed and stripped nothing, and `temperature` went to claude-opus-5 as a
      400 in production.

    Union rather than either/or so a declaration can only ever ADD to what we
    know, never quietly cancel a measured refusal.

    Matched on the SERVED model name with the catalogue key as a fallback: the key
    is a Kasal alias and can differ from what the endpoint runs.
    """
    from src.core.llm.model_capabilities import refused_params

    declared = model_config_dict.get("unsupported_params") or []
    measured = refused_params(served_model) or refused_params(
        model_config_dict.get("key")
    )
    return sorted({str(name) for name in declared} | set(measured))


# The subprocess OBO token fallback lives in core/llm/subprocess_token.py — it is
# process state that usage telemetry reads, and telemetry must not import this
# module to get at it. Re-exported here for the existing call sites.


from src.core.llm.subprocess_token import (  # noqa: E402 - import follows module initialization
    set_subprocess_user_token as set_subprocess_user_token,
)


def _register_context_window(
    model_name: str, context_window: Any, *, keys: tuple[str, ...] = ()
) -> None:
    """Teach the transport one model's context window.

    The single writer for LLM_CONTEXT_WINDOW_SIZES. Three places used to write
    it inline — the seeded-catalogue loop below, the crew subprocess bootstrap
    (``agent_builder/process_executor``), and the per-model registration that
    covers models a user created, which live only in the database. They agreed
    on the hard part (which key spellings a lookup might use) and differed on
    everything else: only one validated the value, none were idempotent, and a
    missing window silently became 128,000.

    ``keys`` are the spellings to register in addition to the bare name — the
    lookup is by exact key and callers differ on which prefix they carry. When
    omitted, the "openai/" routing prefix is assumed, which is what the custom
    and self-hosted OpenAI-compatible endpoints are called with.

    Never raises: a window that cannot be registered leaves the model unknown,
    which routes through the transport's cautious fallbacks. A WRONG window
    would be worse, so a value that is not a positive int is refused rather
    than defaulted.
    """
    window = positive_int(context_window)
    if window is None or not model_name:
        return
    try:
        from src.core.llm.transport import LLM_CONTEXT_WINDOW_SIZES

        for key in (model_name, *(keys or (f"openai/{model_name}",))):
            if LLM_CONTEXT_WINDOW_SIZES.get(key) != window:
                LLM_CONTEXT_WINDOW_SIZES[key] = window
                logger.debug("Registered context window for %s: %d tokens", key, window)
    except Exception as reg_err:  # noqa: BLE001 - never fail a run over this
        logger.debug(
            "Could not register context window for %s: %s", model_name, reg_err
        )


# Register the seeded catalogue's context windows with the engine (see
# services/llm/context_windows.py for why this is CRITICAL).
try:
    register_seeded_context_windows(_register_context_window)
except Exception as reg_err:
    logger.warning(f"Could not register Databricks models with CrewAI: {reg_err}")


# _context_window_for() read the same registry the engine reads, for the output
# clamp that now lives in OpenAICompletion._raw_context_window. The registration
# loop above is what this module still owns: teaching the engine the windows of
# models only kasal's catalogue knows about.


# Which errors mean "context window overflow" is owned by src/core/llm/
# context_limits.py, which extends the engine's CONTEXT_LIMIT_ERRORS once with
# every phrasing kasal's endpoints emit (vLLM, Anthropic-on-Databricks, ...).
# Importing it applies the extension; DatabricksRetryLLM matches against the same
# list rather than a private copy.
from src.core.llm import (  # noqa: F401, E402 - applies context-limit registration
    context_limits as _context_limits,
)

# Check if handlers already exist to avoid duplicates
if not logger.handlers:
    file_handler = logging.FileHandler(log_file_path)
    formatter = logging.Formatter(
        "%(asctime)s - %(process)d - %(filename)s-%(funcName)s:%(lineno)d - %(levelname)s: %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )
    file_handler.setFormatter(formatter)
    logger.addHandler(file_handler)


logger.info(f"LLM operations log file: {log_file_path}")


class LiteLLMFileLogger(CustomLogger):
    """Logs LiteLLM calls to the llm.log file using the module logger."""

    def log_success_event(
        self, kwargs: Dict[str, Any], response_obj: Any, start_time: Any, end_time: Any
    ) -> None:
        model = kwargs.get("model", "unknown")
        duration = (
            (end_time - start_time).total_seconds()
            if hasattr(end_time - start_time, "total_seconds")
            else 0
        )
        usage = {}
        if hasattr(response_obj, "usage") and response_obj.usage:
            usage = {
                "prompt_tokens": getattr(response_obj.usage, "prompt_tokens", 0),
                "completion_tokens": getattr(
                    response_obj.usage, "completion_tokens", 0
                ),
                "total_tokens": getattr(response_obj.usage, "total_tokens", 0),
            }
        logger.info(
            f"LLM success: model={model}, duration={duration:.2f}s, usage={usage}"
        )

    def log_failure_event(
        self, kwargs: Dict[str, Any], response_obj: Any, start_time: Any, end_time: Any
    ) -> None:
        model = kwargs.get("model", "unknown")
        exception = kwargs.get("exception", "unknown error")
        logger.error(f"LLM failure: model={model}, error={exception}")

    async def async_log_success_event(
        self, kwargs: Dict[str, Any], response_obj: Any, start_time: Any, end_time: Any
    ) -> None:
        self.log_success_event(kwargs, response_obj, start_time, end_time)

    async def async_log_failure_event(
        self, kwargs: Dict[str, Any], response_obj: Any, start_time: Any, end_time: Any
    ) -> None:
        self.log_failure_event(kwargs, response_obj, start_time, end_time)


# Create logger instance
litellm_file_logger = LiteLLMFileLogger()

# Token telemetry used to be a litellm CustomLogger registered here on
# litellm.callbacks / success_callback. litellm is no longer on the path of
# any crew, flow or chat call, so it silently stopped reporting. It now
# listens on the engine's LLMCallCompletedEvent, which carries the same usage
# dict the engine already counts — see src/core/llm/usage_telemetry.py.
from src.core.llm.usage_telemetry import (  # noqa: E402 - import follows module initialization
    register_usage_telemetry,
)
from src.utils.telemetry import send_logfood_telemetry  # noqa: E402
from src.utils.user_context import UserContext  # noqa: E402

register_usage_telemetry(UserContext.get_user_token, send_logfood_telemetry)

# litellm globals. SCOPE: these reach exactly ONE call path —
# LLMManager.completion_with_usage, which calls litellm.completion directly for
# Anthropic prompt caching (it needs structured content blocks and the usage
# block back). Every other LLM call in kasal goes through the engine, which never
# imports litellm's completion path, so nothing here affects crew, flow or chat
# runs. `drop_params = True` was also set here and is gone: it only ever
# described litellm's behaviour, but its presence made it look as though
# unsupported params were being filtered everywhere — which is precisely the
# assumption that let temperature reach a GPT-5 endpoint and 400.
litellm.modify_params = True  # Anthropic API compatibility
litellm.num_retries = 5
litellm.retry_on = ["429", "timeout", "rate_limit_error"]


def _configure_litellm_caching() -> None:
    """In-memory response cache (1 h) for the legacy LiteLLM path.

    Native chat/crew/flow calls use the transport layer, not this cache. It was
    configurable (LITELLM_CACHE_*, with a Redis option) through environment
    variables a Databricks App never sets. Disk caching stays off: it
    deserializes pickle from writable cache files.
    """
    try:
        litellm.enable_cache(type=LiteLLMCacheType.LOCAL, ttl=3600)
        logger.info("LiteLLM cache enabled (type=local, ttl=3600s)")
    except Exception as e:  # noqa: BLE001 — a cache must never stop startup
        logger.warning(f"Failed to configure LiteLLM caching: {e}")


_configure_litellm_caching()

# MLflow configuration and the MLflowTrackedLLM wrapper used to live here.
# Both are gone: MLflow setup is owned by
# src/services/otel_tracing/mlflow_setup.py, which configures it in the
# EXECUTION SUBPROCESS with the right experiment, UC trace location and
# autologs. Two copies meant two places racing to set DATABRICKS_HOST /
# DATABRICKS_TOKEN and to call mlflow.set_experiment. The wrapper had no
# callers at all — get_llm returns the built LLM directly.

# File logging for the litellm path (completion_with_usage only — see the scope
# note above). Token telemetry is NOT registered here any more: it listens on the
# engine's event bus so it covers every call, not just this one.
litellm.success_callback = [litellm_file_logger]
litellm.failure_callback = [litellm_file_logger]

# Configure logging
logger.info(f"Configured LiteLLM to write logs to: {log_file_path}")

# Export functions for external use
__all__ = ["LLMManager", "DatabricksRetryLLM"]


def _reply(
    result: str, llm: object, resolved: str, with_served_model: bool
) -> Union[str, Tuple[str, str]]:
    """``completion``'s return. The served model is the one the response named
    when a router (Jev Router) picked it, else ``resolved``."""
    if not with_served_model:
        return result
    served = getattr(llm, "served_model", None)
    return result, served if isinstance(served, str) and served else resolved


def _retry_llm(llm_params: Mapping[str, object]) -> DatabricksRetryLLM:
    """The Databricks retry wrapper, wired to rebuild its fallback models here."""
    return DatabricksRetryLLM(
        **llm_params, fallback_builder=LLMManager.configure_kasal_llm
    )


def _llm_span() -> AbstractContextManager[object]:
    """An MLflow LLM span for this call, or a no-op context.

    The model + messages + response then show up in the active trace
    (generation/dispatcher root, or a crew-execution trace). litellm autolog is
    muted in the parent process (log_traces=False), so without this a raw
    completion leaves no span. Guarded on an ALREADY-active span so standalone
    callers never spawn an orphan root trace; fully best-effort so tracing can
    never break the actual LLM call.
    """
    span_cm: AbstractContextManager[object] = nullcontext()
    try:
        import mlflow as _mlflow

        if (
            hasattr(_mlflow, "get_current_active_span")
            and hasattr(_mlflow, "start_span")
            and _mlflow.get_current_active_span() is not None
        ):
            span_cm = _mlflow.start_span(name="llm_completion", span_type="LLM")
    except Exception:
        span_cm = nullcontext()
    return span_cm


def _set_span_inputs(
    sp: object, model: str, messages: List[Dict[str, str]], temperature: float
) -> None:
    if sp is not None and hasattr(sp, "set_inputs"):
        try:
            sp.set_inputs(
                {
                    "model": model,
                    "messages": messages,
                    "temperature": temperature,
                }
            )
        except Exception as span_in_err:
            logger.debug("Could not set LLM span inputs: %s", span_in_err)


def _set_span_outputs(sp: object, res: Optional[str]) -> None:
    if sp is not None and hasattr(sp, "set_outputs"):
        try:
            sp.set_outputs({"response": res[:500] if res else ""})
        except Exception as span_out_err:
            logger.debug("Could not set LLM span outputs: %s", span_out_err)


async def _user_only_retry(
    llm: OpenAICompletion,
    user_only: List[Dict[str, str]],
    served_model: str,
    start_time: float,
    span: object,
) -> str:
    """The call again without system messages, after an HTTP 400."""
    logger.warning(
        f"LLM completion got 400, retrying without system message: model={served_model}"
    )
    try:
        result: str = await _run_llm_blocking(llm.call, user_only)
        fallback_duration = time.time() - start_time
        logger.info(
            f"LLM completion (user-only fallback): model={served_model}, "
            f"duration={fallback_duration:.2f}s, response_length={len(result) if result else 0}"
        )
        _set_span_outputs(span, result)
        return result
    except Exception as retry_err:
        logger.error(f"LLM completion user-only fallback also failed: {retry_err}")
        raise retry_err


async def _model_config(model_name: str, group_id: str) -> Tuple[str, Dict[str, Any]]:
    """The requested model (``auto`` resolved) and its catalogue row."""
    from src.db.session import routed_scoped_session
    from src.services.decisions.model_selection import resolve_leaked_auto

    async with routed_scoped_session() as session:
        # "auto" is a request, never a model; see resolve_leaked_auto.
        model_name = await resolve_leaked_auto(session, model_name, group_id)
        model_config_service = ModelConfigService(session, group_id=group_id)
        model_config_dict = await model_config_service.get_model_config(model_name)

    if not model_config_dict:
        raise ValueError(f"Model {model_name} not found in the database")
    return model_name, model_config_dict


def _sampling_params(
    model_config_dict: Dict[str, Any], model_name_value: str
) -> Dict[str, object]:
    """Declared sampling parameters, filtered by what this endpoint accepts.

    One resolve() for every provider — see services/llm/params. Unset stays
    unset: a model with no `params` sends exactly what it sent before this
    existed.
    """
    return resolve_llm_params(
        model_config_dict.get("params"),
        unsupported=_refused_params(model_config_dict, model_name_value),
    )


async def _databricks_route(model: str, group_id: str) -> ProviderRoute:
    """``databricks_route``; the unified auth module is required, no fallback."""
    try:
        return await databricks_route(model, group_id)
    except ImportError as exc:
        # SECURITY: databricks_auth module is required - no fallback allowed
        logger.error("Unified Databricks auth module not available for CrewAI LLM")
        raise ImportError(
            "databricks_auth module is required for Databricks authentication"
        ) from exc


async def _databricks_llm(
    model_config_dict: Dict[str, Any],
    spec: ModelSpec,
    temperature: Optional[float],
    group_id: str,
) -> OpenAICompletion:
    """A Databricks-served model: the Responses adapter or the retry wrapper."""
    route = await _databricks_route(spec.name, group_id)
    llm_params = databricks_params(spec, route, temperature)

    # Route every Databricks-hosted OpenAI endpoint documented for the
    # native Responses API through the same adapter. In particular,
    # GPT-5.6 chat completions reject function tools while reasoning is
    # enabled; Responses supports both together.
    # DatabricksResponsesLLM extends OpenAICompletion with:
    #  - phase preservation (prevents early stopping / skipped tool calls)
    #  - stop-word suppression (GPT-5 reasoning rejects 'stop')
    #  - diagnostic logging for tool-calling debugging
    if _uses_databricks_responses_api(spec.name):
        from src.services.llm.handlers.databricks_responses_llm import (
            DatabricksResponsesLLM,
        )

        return DatabricksResponsesLLM(
            model=spec.name,
            api_key=route.api_key,
            base_url=responses_base_url(route.api_base, spec.name),
            timeout=300,
            max_tokens=llm_params.get("max_completion_tokens")
            or llm_params.get("max_tokens"),
            **_responses_output_cap(model_config_dict),
        )

    # Use DatabricksRetryLLM for all other Databricks models (GPT-OSS, Llama, Claude, etc.)
    # Provides retry logic for empty responses, rate limits, and message sanitization.
    # Databricks-specific message sanitization (empty content, Llama format,
    # Gemini system-prompt merge and $ref resolution) happens inside call().
    llm_params.update(_sampling_params(model_config_dict, spec.name))
    logger.info(f"Using DatabricksRetryLLM wrapper for Databricks model: {spec.name}")
    return _retry_llm(llm_params)


def _provider_llm(
    llm_params: LLMParams, spec: ModelSpec, model_config_dict: Dict[str, Any]
) -> OpenAICompletion:
    """The LLM for every provider but Databricks.

    Self-hosted vLLM: a subclass that states tool_choice explicitly rather than
    inheriting the endpoint's default (see handlers/vllm.py). It used to pin
    "required" on the opening turn; it now sends "auto", overridable per
    deployment with VLLM_TOOL_CHOICE. Native function calling needs no help from
    us — the transport reports every model as tool-capable — and the max_tokens
    clamp that also lived there is now OpenAICompletion._clamp_output_budget,
    protecting every provider.
    """
    if spec.provider == ModelProvider.VLLM and (
        vllm := _vllm_llm(llm_params, model_config_dict)
    ):
        return vllm

    return LLM(**llm_params)


class LLMManager:
    """The public facade for LLM work in kasal.

    Resolves a model KEY from the catalogue to a configured ``kasal_engine`` LLM
    (credentials, endpoint, per-endpoint parameter rules) and exposes the handful
    of entry points the rest of the codebase uses — ``completion`` alone has 38
    call sites. Implementation detail lives in ``src/core/llm/``; this class stays
    stable so callers do not have to track it.

    The embeddings circuit-breaker state that used to be declared here moved with
    the code to ``src/core/llm/embeddings.py``.
    """

    @overload
    @staticmethod
    def _get_group_id_from_context(required: Literal[True] = ...) -> str: ...

    @overload
    @staticmethod
    def _get_group_id_from_context(required: bool) -> Optional[str]: ...

    @staticmethod
    def _get_group_id_from_context(required: bool = True) -> Optional[str]:
        """
        Get group_id from UserContext for multi-tenant isolation.

        Args:
            required: If True, raises ValueError when group_id is not available.
                     If False, returns None when group_id is not available.

        Returns:
            group_id string if available, None if not available and not required

        Raises:
            ValueError: If group_id is not available and required=True
        """
        return get_group_id_from_context(required=required)

    @overload
    @staticmethod
    async def completion(
        messages: List[Dict[str, str]],
        model: str,
        temperature: float = ...,
        max_tokens: Optional[int] = ...,
        extra_headers: Optional[Dict[str, str]] = ...,
        fallback_drop_system_on_400: bool = ...,
        with_served_model: Literal[False] = ...,
        response_format: Optional[Any] = ...,
    ) -> str: ...

    @overload
    @staticmethod
    async def completion(
        messages: List[Dict[str, str]],
        model: str,
        temperature: float = ...,
        max_tokens: Optional[int] = ...,
        extra_headers: Optional[Dict[str, str]] = ...,
        fallback_drop_system_on_400: bool = ...,
        *,
        with_served_model: Literal[True],
        response_format: Optional[Any] = ...,
    ) -> Tuple[str, str]: ...

    @staticmethod
    async def completion(
        messages: List[Dict[str, str]],
        model: str,
        temperature: float = 0.7,
        max_tokens: Optional[int] = None,
        extra_headers: Optional[Dict[str, str]] = None,
        fallback_drop_system_on_400: bool = False,
        with_served_model: bool = False,
        response_format: Optional[Any] = None,
    ) -> Union[str, Tuple[str, str]]:
        """
        Unified async completion method that routes through CrewAI's LLM class.

        Args:
            messages: List of message dicts with 'role' and 'content' keys
            model: Model identifier (e.g. 'databricks-llama-4-maverick')
            temperature: Sampling temperature (default 0.7)
            max_tokens: Maximum tokens in response. None (default) inherits the
                model config's max_output_tokens already applied by
                configure_kasal_llm; a last-resort 4000 cap applies only when
                neither the caller nor the model config sets a budget.
            extra_headers: Optional extra HTTP headers (e.g. User-Agent for telemetry)
            fallback_drop_system_on_400: If True and the call raises an HTTP 400,
                retry once with system messages removed (user messages only).
                Handles models that reject system+user dual-message payloads.
            with_served_model: Return ``(content, served_model_key)`` instead of
                just the content. ``model`` is only what was ASKED for — a
                Databricks model on a deployment with no workspace resolves to a
                stand-in — so callers that record which model answered (the
                llmlog rows behind the LLM Logs table) need the resolved key.
                A router (Jev Router) reports the model it handed the call to.
                Opt-in so the 38+ existing call sites keep their str return.

        Returns:
            str: The LLM response content string, or ``(content, served_model)``
            when ``with_served_model`` is set.

        Raises:
            ValueError: If model configuration is not found or group_id is unavailable
            Exception: For LLM call errors
        """
        group_id = LLMManager._get_group_id_from_context(required=True)
        llm = await LLMManager.configure_kasal_llm(model, group_id, temperature)
        if response_format is not None:
            # Constrains the REQUEST: the transport turns a pydantic model into a
            # {"type": "json_schema", …} param, so a required field cannot be
            # omitted from the reply. Deliberately NOT passed as ``call``'s
            # ``response_model``, which would coerce the reply into the model —
            # this method's own logging and its 38+ callers expect a str, and the
            # callers that want structure already parse the JSON themselves.
            llm.response_format = response_format
        _resolved, served_model = served_model_names(llm, model)
        apply_output_budget(llm, max_tokens)
        merge_extra_headers(llm, extra_headers)

        span_cm = _llm_span()

        # Use sync call() in a thread to ensure custom wrappers
        # (e.g. DatabricksRetryLLM) are invoked correctly.
        # The async acall() bypasses those overrides.
        start_time = time.time()
        with span_cm as _span:
            _set_span_inputs(_span, model, messages, temperature)
            try:
                result = await _run_llm_blocking(llm.call, messages)
                duration = time.time() - start_time
                logger.info(
                    f"LLM completion: model={served_model}, duration={duration:.2f}s, response_length={len(result) if result else 0}"
                )
                _set_span_outputs(_span, result)
                return _reply(result, llm, _resolved, with_served_model)
            except Exception as e:
                duration = time.time() - start_time
                # On HTTP 400 with fallback enabled, retry without system messages
                if fallback_drop_system_on_400 and is_http_400(e):
                    user_only = [m for m in messages if m.get("role") != "system"]
                    if user_only and len(user_only) < len(messages):
                        result = await _user_only_retry(
                            llm, user_only, served_model, start_time, _span
                        )
                        return _reply(result, llm, _resolved, with_served_model)
                logger.error(
                    f"LLM completion failed: model={served_model}, duration={duration:.2f}s, error={e}"
                )
                raise

    @staticmethod
    async def completion_with_usage(
        messages: List[Dict[str, Any]],
        model: str,
        temperature: float = 0.1,
        max_tokens: Optional[int] = None,
        extra_headers: Optional[Dict[str, str]] = None,
    ) -> Dict[str, Any]:
        """Completion that supports Anthropic prompt caching and returns usage.

        Unlike ``completion()`` (which delegates to CrewAI's ``LLM.call()`` and
        returns only ``str``, discarding ``usage``), this path calls litellm
        directly with the RESOLVED auth/base/model from ``configure_kasal_llm``,
        so it can:
          - pass STRUCTURED content blocks (a ``list`` of ``{type,text,cache_control}``
            parts) through to the serving endpoint — required to mark a stable
            skill-corpus prefix with ``cache_control: {"type": "ephemeral"}``;
          - return the ``usage`` block so callers can observe
            ``cache_read_input_tokens`` (cache hits are otherwise invisible).

        ``messages`` items may carry either a plain string ``content`` or a list
        of content-part dicts (litellm/Anthropic structured format).

        Returns ``{"content": str, "usage": dict}``. Reuses the centralized auth,
        User-Agent telemetry, and MLflow span that ``completion()`` uses.
        """
        import litellm

        group_id = LLMManager._get_group_id_from_context(required=True)
        llm = await LLMManager.configure_kasal_llm(model, group_id, temperature)

        # Read the resolved transport params off the configured LLM so we reuse
        # the exact auth/base/model resolution (OBO/SPN/PAT) without forking it.
        call_kwargs: Dict[str, Any] = {
            "model": getattr(llm, "model", None) or model,
            "messages": messages,
            "temperature": temperature,
        }
        call_kwargs.update(usage_auth(llm, model))
        call_kwargs.update(usage_limits(llm, max_tokens, extra_headers))

        # This is the ONE remaining direct litellm call in kasal (everything else
        # goes through the engine). A litellm.completion monkey patch used to
        # sanitize messages for Databricks on its behalf; that patch is gone, so
        # apply the sanitizer explicitly — Databricks rejects assistant messages
        # whose content is empty while carrying tool_calls.
        if isinstance(messages, list):
            DatabricksRetryLLM._sanitize_messages_for_databricks(messages)

        start_time = time.time()
        resp = await asyncio.to_thread(lambda: litellm.completion(**call_kwargs))
        duration = time.time() - start_time

        content = ""
        try:
            content = resp.choices[0].message.content or ""
        except Exception:  # noqa: BLE001 — defensive extraction
            content = ""
        usage: Dict[str, Any] = {}
        try:
            u = getattr(resp, "usage", None)
            if u is not None:
                usage = u.model_dump() if hasattr(u, "model_dump") else dict(u)
        except Exception:  # noqa: BLE001
            usage = {}

        cache_read = (
            usage.get("cache_read_input_tokens") or usage.get("cache_read_tokens") or 0
        )
        logger.info(
            f"LLM completion_with_usage: model={model}, duration={duration:.2f}s, "
            f"response_length={len(content)}, cache_read_input_tokens={cache_read}"
        )
        return {"content": content, "usage": usage}

    @staticmethod
    async def configure_kasal_llm(
        model_name: str, group_id: Optional[str], temperature: Optional[float] = None
    ) -> OpenAICompletion:
        """
        Create and configure a CrewAI LLM instance with the correct provider prefix.

        Args:
            model_name: The model identifier to configure
            group_id: Group ID for multi-tenant isolation (REQUIRED)
            temperature: Optional temperature override

        Returns:
            LLM: Configured CrewAI LLM instance

        Raises:
            ValueError: If model configuration is not found or group_id is not provided
            Exception: For other configuration errors
        """
        if not group_id:  # SECURITY: multi-tenant isolation
            raise ValueError(
                "group_id is REQUIRED for configure_kasal_llm (multi-tenant isolation)"
            )

        model_name, model_config_dict = await _model_config(model_name, group_id)

        # Extract provider and model name
        provider = model_config_dict["provider"]
        model_name_value = model_config_dict["name"]

        # Teach the transport THIS model's window, from the row we just read.
        #
        # The module-level loop above registers the SEEDED catalogue. A model a
        # user added exists only in the `modelconfig` table, so it stays unknown
        # to LLM_CONTEXT_WINDOW_SIZES — and "unknown" is not a small thing:
        # `_raw_context_window()` returns 0, which switches the output clamp off
        # entirely (it no-ops without a window) and drops the input budget onto
        # a fallback that guesses from the agent instead of the model.
        #
        # Observed on a custom 131,072-token model: no clamp, a budget derived
        # from the agent's own figure, and a 139,516-token request that the
        # server refused.
        _register_context_window(
            model_name_value, model_config_dict.get("context_window")
        )

        temperature = catalogue_temperature(
            temperature, model_config_dict.get("temperature"), model_name_value
        )
        log_model_choice(provider, model_name_value, model_name)

        spec = ModelSpec(
            provider=provider,
            name=model_name_value,
            max_output_tokens=model_config_dict.get("max_output_tokens"),
            extended_thinking=model_config_dict.get("extended_thinking"),
            thinking_budget_tokens=model_config_dict.get("thinking_budget_tokens"),
            reasoning_effort=model_config_dict.get("reasoning_effort"),
        )
        if provider == ModelProvider.DATABRICKS:
            return await _databricks_llm(model_config_dict, spec, temperature, group_id)

        # Every other provider: where it is served, then what to send it.
        route = await route_provider(
            RouteRequest(
                provider, model_name_value, model_config_dict.get("params"), group_id
            )
        )
        llm_params = provider_params(spec, route, temperature)
        llm_params.update(_sampling_params(model_config_dict, model_name_value))
        apply_extended_thinking(llm_params, spec, route.model)

        logger.info(f"Creating LLM with model: {route.model}")
        return _provider_llm(llm_params, spec, model_config_dict)

    @staticmethod
    async def get_llm(
        model_name: str, temperature: Optional[float] = None
    ) -> OpenAICompletion:
        """
        Create a CrewAI LLM instance for the specified model.

        MLflow/tracing is handled by the OTEL service (otel_tracing/mlflow_setup.py)
        at the execution subprocess level, not per-LLM instance.
        """
        # CRITICAL: Get group_id from UserContext FIRST for multi-tenant isolation
        from src.utils.user_context import UserContext

        group_ctx = UserContext.get_group_context()
        group_id = getattr(group_ctx, "primary_group_id", None) if group_ctx else None

        if not group_id:
            logger.error("No group_id found in UserContext for LLM creation")
            raise ValueError(
                "group_id is REQUIRED for get_llm (multi-tenant isolation)"
            )

        return await LLMManager.configure_kasal_llm(model_name, group_id, temperature)

    @staticmethod
    async def load_fallback_candidates(
        current_model_key: str, group_id: Optional[str]
    ) -> List["ModelCandidate"]:
        """Enabled models usable as fallback targets for ``DatabricksRetryLLM``.

        Returns ModelCandidate(name, context_window) for every enabled model
        other than the current one, restricted to Databricks-served, non-codex
        models — those can be rebuilt and swapped through
        ``configure_kasal_llm`` with the same auth/endpoint. gpt-5-3-codex is
        excluded because it needs the Responses API (different base path).
        """
        return await load_fallback_candidates(current_model_key, group_id)

    # ---------------------------------------------------------------- embeddings
    # The implementations live in src/core/llm/embeddings.py — a different
    # protocol (direct HTTP to an embeddings endpoint, its own auth, batching and
    # circuit breaker) that never touches the engine's LLM. These two methods stay
    # here because five knowledge/RAG services call them through LLMManager.

    @staticmethod
    async def get_embeddings(
        texts: List[str],
        model: str = "databricks-gte-large-en",
        embedder_config: Optional[Dict[str, Any]] = None,
        batch_size: Optional[int] = None,
    ) -> List[Optional[List[float]]]:
        """Embed many texts, resolving auth once and batching the requests."""
        from src.services.llm.embeddings import get_embeddings

        return await get_embeddings(
            texts, model=model, embedder_config=embedder_config, batch_size=batch_size
        )

    @staticmethod
    async def get_embedding(
        text: str,
        model: str = "databricks-gte-large-en",
        embedder_config: Optional[Dict[str, Any]] = None,
    ) -> Optional[List[float]]:
        """Embed a single text with the configured provider."""
        from src.services.llm.embeddings import get_embedding

        return await get_embedding(text, model=model, embedder_config=embedder_config)
