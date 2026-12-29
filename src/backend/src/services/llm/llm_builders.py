"""The engine LLM a catalogue row is built as, once its route is known.

``LLMManager.configure_kasal_llm`` reads the model's row and resolves where it is
served and what to send; this module picks the class and constructs it:

* a Databricks-hosted OpenAI model on the native Responses API →
  ``DatabricksResponsesLLM``;
* every other Databricks model → ``DatabricksRetryLLM`` (retry, model fallback,
  Databricks payload shaping);
* self-hosted vLLM → ``VLLMFunctionCallingLLM``, unless the model turned tool
  calling off;
* every other provider → the transport's ``LLM``.
"""

import logging
from collections.abc import Mapping
from typing import Dict, Optional

from src.core.llm.transport import LLM, OpenAICompletion
from src.schemas.model_provider import ModelProvider
from src.services.llm.handlers.databricks_fallback import FallbackBuilder
from src.services.llm.handlers.databricks_retry_llm import DatabricksRetryLLM
from src.services.llm.handlers.vllm import VLLMFunctionCallingLLM
from src.services.llm.params import sampling_params
from src.services.llm.provider_routing import (
    ProviderRoute,
    uses_databricks_responses_api,
)
from src.services.llm.wire_params import (
    LLMParams,
    ModelSpec,
    databricks_params,
    responses_base_url,
)

# The manager's logger, on purpose: its llm.log handler and DEBUG level are
# where these lines have always been written.
logger = logging.getLogger("src.services.llm.manager")


def _model_settings(model_config: Mapping[str, object]) -> Mapping[str, object]:
    """The row's per-model ``params`` (Configuration → Models), or none."""
    params = model_config.get("params")
    return params if isinstance(params, Mapping) else {}


def _responses_output_cap(model_config: Mapping[str, object]) -> Dict[str, int]:
    """``output_token_cap`` from the model's settings, when it sets one."""
    cap = _model_settings(model_config).get("output_token_cap")
    if cap and isinstance(cap, (int, float, str)):
        return {"output_token_cap": int(cap)}
    return {}


def databricks_llm(
    model_config: Mapping[str, object],
    spec: ModelSpec,
    route: ProviderRoute,
    temperature: Optional[float],
    fallback_builder: FallbackBuilder,
) -> OpenAICompletion:
    """A Databricks-served model: the Responses adapter or the retry wrapper.

    ``fallback_builder`` rebuilds another model when the retry wrapper falls
    back (``LLMManager.configure_kasal_llm``).
    """
    llm_params = databricks_params(spec, route, temperature)

    # Route every Databricks-hosted OpenAI endpoint documented for the
    # native Responses API through the same adapter. In particular,
    # GPT-5.6 chat completions reject function tools while reasoning is
    # enabled; Responses supports both together.
    # DatabricksResponsesLLM extends OpenAICompletion with:
    #  - phase preservation (prevents early stopping / skipped tool calls)
    #  - stop-word suppression (GPT-5 reasoning rejects 'stop')
    #  - diagnostic logging for tool-calling debugging
    if uses_databricks_responses_api(spec.name):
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
            **_responses_output_cap(model_config),
        )

    # Use DatabricksRetryLLM for all other Databricks models (GPT-OSS, Llama, Claude, etc.)
    # Provides retry logic for empty responses, rate limits, and message sanitization.
    # Databricks-specific message sanitization (empty content, Llama format,
    # Gemini system-prompt merge and $ref resolution) happens inside call().
    llm_params.update(sampling_params(model_config, spec.name))
    logger.info("Using DatabricksRetryLLM wrapper for Databricks model: %s", spec.name)
    return DatabricksRetryLLM(**llm_params, fallback_builder=fallback_builder)


def _vllm_llm(
    llm_params: LLMParams, model_config: Mapping[str, object]
) -> Optional[VLLMFunctionCallingLLM]:
    """The vLLM function-calling LLM, unless the model turned tool calling off.

    Per-model settings (Configuration → Models), formerly the
    VLLM_SUPPORTS_TOOLS / VLLM_TOOL_CHOICE env vars.
    """
    settings = _model_settings(model_config)
    if not settings.get("supports_tools", True):
        return None
    return VLLMFunctionCallingLLM(
        **llm_params, tool_choice=str(settings.get("tool_choice", "auto"))
    )


def provider_llm(
    llm_params: LLMParams, spec: ModelSpec, model_config: Mapping[str, object]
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
        vllm := _vllm_llm(llm_params, model_config)
    ):
        return vllm

    return LLM(**llm_params)
