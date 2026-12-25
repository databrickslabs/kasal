"""The request parameters a configured LLM sends: timeout, temperature, tokens.

``LLMManager.configure_kasal_llm`` routes a model (``provider_routing``), then
builds its parameters here. Every parameter set here IS sent: the engine has no
drop-params safety net, so a parameter an endpoint refuses must be left out
rather than dropped later.
"""

import logging
from dataclasses import dataclass
from typing import Dict, Optional

from src.schemas.model_provider import ModelProvider
from src.services.llm.provider_routing import ProviderRoute
from src.utils.databricks_url_utils import DatabricksURLUtils

# The manager's logger, on purpose: its llm.log handler and DEBUG level are
# where these lines have always been written.
logger = logging.getLogger("src.services.llm.manager")

LLMParams = Dict[str, object]

#: Thinking budget when a model enables extended thinking without one
#: (was the KASAL_THINKING_BUDGET_TOKENS env var).
DEFAULT_THINKING_BUDGET_TOKENS = 10240

#: Direct-OpenAI models whose tool calls with reasoning use the Responses API.
_OPENAI_RESPONSES_MODELS = frozenset({"gpt-6-astra", "gpt-6-sol", "gpt-6-luna"})


@dataclass(frozen=True)
class ModelSpec:
    """The catalogue-row fields that decide what an LLM build sends."""

    provider: str
    name: str
    max_output_tokens: Optional[int] = None
    extended_thinking: Optional[bool] = None
    thinking_budget_tokens: Optional[int] = None
    reasoning_effort: Optional[str] = None


def _is_openai_reasoning(model_name: str) -> bool:
    """Whether a Databricks-served model is in the GPT-5 / GPT-6 family."""
    name = model_name.lower()
    return "gpt-5" in name or "gpt5" in name or "gpt-6" in name or "gpt6" in name


def _set_temperature(
    llm_params: LLMParams, temperature: float, prefixed_model: str
) -> None:
    llm_params["temperature"] = temperature
    logger.info("Setting temperature to %s for model %s", temperature, prefixed_model)


def _set_credentials(llm_params: LLMParams, route: ProviderRoute) -> None:
    """Add API key and base URL if available."""
    if route.api_key:
        llm_params["api_key"] = route.api_key
    if route.api_base:
        llm_params["api_base"] = route.api_base


def _set_output_budget(
    llm_params: LLMParams,
    budget: int,
    prefixed_model: str,
    completion_tokens_for: Optional[str],
) -> None:
    """The model's ``max_output_tokens``, under the name its endpoint takes.

    ``completion_tokens_for`` names the model family when it takes
    ``max_completion_tokens`` (OpenAI reasoning models); otherwise
    ``max_tokens`` is set.
    """
    if completion_tokens_for:
        llm_params["max_completion_tokens"] = budget
        logger.info(
            "Setting max_completion_tokens to %s for %s %s",
            budget,
            completion_tokens_for,
            prefixed_model,
        )
    else:
        llm_params["max_tokens"] = budget
        logger.info("Setting max_tokens to %s for model %s", budget, prefixed_model)


def databricks_params(
    spec: ModelSpec, route: ProviderRoute, temperature: Optional[float]
) -> LLMParams:
    """The parameters for a Databricks-served model, before its sampling params."""
    from src.core.llm.request_params import model_rejects_temperature

    prefixed_model = route.model
    is_openai_reasoning = _is_openai_reasoning(spec.name)
    # Newer frontier models (GPT-5, Claude Opus 4.7+) reject `temperature`.
    rejects_temperature = model_rejects_temperature(spec.name)

    # Ensure the model string explicitly includes the provider for CrewAI compatibility
    # GPT-5 reasoning models need longer timeout (300s) — they can take 2-4 min on complex prompts
    # Standard Databricks models: 240s (server-side limit is 297s)
    llm_params: LLMParams = {
        "model": prefixed_model,
        "timeout": 300 if is_openai_reasoning else 297,
    }

    # `additional_drop_params` used to be set here for GPT-5 (stop,
    # temperature, presence_penalty, frequency_penalty, logit_bias) and for
    # any temperature-rejecting model. It was a litellm knob and the engine
    # ignores it entirely, so it protected nothing. What actually keeps
    # those params off the wire now:
    #   - temperature: omitted below when the model rejects it;
    #   - stop: the engine only sends it when supports_stop_words(), which
    #     is False for gpt-5 and the o-series;
    #   - presence_penalty / frequency_penalty / logit_bias: never set by
    #     kasal, and the engine only forwards params that are not None.
    if is_openai_reasoning:
        logger.info(
            "Databricks OpenAI reasoning model: %s — 300s timeout set", spec.name
        )
    elif rejects_temperature:
        logger.info("Databricks model %s rejects temperature — omitting it", spec.name)

    # Add temperature only for models that accept it.
    if temperature is not None and not rejects_temperature:
        _set_temperature(llm_params, temperature, prefixed_model)

    _set_credentials(llm_params, route)

    # Add User-Agent header for Databricks API attribution
    # Using extra_headers instead of user_agent param (which Databricks rejects in body)
    from src.utils.telemetry import KasalProduct, get_user_agent_header

    llm_params["extra_headers"] = get_user_agent_header(KasalProduct.AGENT)

    # Add max_output_tokens if defined in model config. Current OpenAI
    # reasoning models require max_completion_tokens on the chat-compatible path.
    if spec.max_output_tokens:
        reasoning_label = (
            "Databricks OpenAI reasoning model" if is_openai_reasoning else None
        )
        _set_output_budget(
            llm_params, spec.max_output_tokens, prefixed_model, reasoning_label
        )

    logger.info(
        "Creating CrewAI LLM with model: %s, has_api_key: %s, api_base: %s",
        prefixed_model,
        bool(route.api_key),
        route.api_base,
    )
    return llm_params


def responses_base_url(chat_api_base: Optional[str], model_name: str) -> Optional[str]:
    """The Responses API base for a workspace, given its chat base URL.

    The Responses API is served under a DIFFERENT base path than chat:
    /ai-gateway/openai/v1 (gateway) or /serving-endpoints (otherwise). The chat
    base is /ai-gateway/mlflow/v1 when the gateway is on, which has no
    /responses route — using it yields a 404 "Supervisor API is not enabled".
    """
    responses_workspace = DatabricksURLUtils.extract_workspace_from_endpoint(
        chat_api_base
    )
    base_url = DatabricksURLUtils.construct_responses_base_url(responses_workspace)
    logger.info(
        "Using DatabricksResponsesLLM for Responses API model: %s (base_url=%s)",
        model_name,
        base_url,
    )
    return base_url


def _rejects_temperature(spec: ModelSpec) -> bool:
    """Whether this model's endpoint refuses `temperature`.

    Temperature is OMITTED — never merely "dropped later" — for models whose
    endpoint rejects it. There is no drop_params safety net any more:
    `drop_params` / `additional_drop_params` were litellm knobs, and the
    engine's LLM neither reads nor forwards them (pydantic `extra="allow"`
    swallowed them silently), so every param set here IS sent. Three call
    sites used to set them; all are gone.

    Two reasons a model refuses the param:
      - model_rejects_temperature(): the GPT-5 family and Claude Opus 4.7+ /
        Fable 5 return 400 for any temperature. Previously only the Databricks
        branch consulted this, so a DIRECT-OpenAI gpt-5 model was sent
        temperature=0.7 and 400ed ("Only the default (1) is supported").
      - Kimi K2.x: 400s on ANY temperature other than 1 ("invalid temperature:
        only 1 is allowed for this model"). The seeds pass 0.7 and the A2UI
        surface composer passes 0, both of which silently killed surface
        generation. Omitted = server default (1), which is what we want.
    """
    from src.core.llm.request_params import model_rejects_temperature

    return model_rejects_temperature(spec.name) or spec.provider == ModelProvider.KIMI


def provider_params(
    spec: ModelSpec, route: ProviderRoute, temperature: Optional[float]
) -> LLMParams:
    """The parameters for every provider but Databricks, before sampling params."""
    # 300s across the board: reasoning models can take 2-4 minutes on a complex
    # prompt, and no provider here is served by an endpoint that caps lower.
    # (This used to be a ternary whose two branches were both 300, under a
    # comment claiming 120s for non-GPT-5 models.)
    llm_params: LLMParams = {"model": route.model, "timeout": 300}
    if spec.provider == ModelProvider.OPENROUTER:  # keeps "openai/..." ids intact
        llm_params["provider"] = "openrouter"
    if spec.provider == ModelProvider.OPENAI and spec.name in _OPENAI_RESPONSES_MODELS:
        # GPT-6 tool calls with reasoning use the Responses API.
        llm_params["api"] = "responses"

    rejects_temperature = _rejects_temperature(spec)
    if temperature is not None and not rejects_temperature:
        _set_temperature(llm_params, temperature, route.model)
    elif temperature is not None:
        logger.info(
            "Model %s rejects `temperature` — omitting it (requested %s)",
            spec.name,
            temperature,
        )
    # NOTE for Kimi: `tool_choice` must likewise never be forced — K2.7 cannot
    # disable thinking, and a forced tool_choice 400s ("tool_choice 'specified'
    # is incompatible with thinking enabled"). Nothing FORCES tool_choice for
    # any model now — the two handlers that did (vLLM's opening turn, the
    # codex counter) are gone. The one handler that still names a value sends
    # "auto", it serves self-hosted vLLM only, and Kimi has its own branch
    # returning a plain LLM, so nothing reaches Kimi to strip. Any future
    # forced-tool path must still exclude it.

    _set_credentials(llm_params, route)

    # Add max_output_tokens if defined in model config. GPT-5 and newer OpenAI
    # reasoning models take max_completion_tokens instead of max_tokens (the
    # engine sends whichever is set, preferring max_completion_tokens).
    if spec.max_output_tokens:
        gpt5 = spec.provider == ModelProvider.OPENAI and "gpt-5" in spec.name.lower()
        _set_output_budget(
            llm_params,
            spec.max_output_tokens,
            route.model,
            "GPT-5 model" if gpt5 else None,
        )
    return llm_params


def apply_extended_thinking(
    llm_params: LLMParams, spec: ModelSpec, prefixed_model: str
) -> None:
    """Anthropic extended thinking, when the model's row turns it on.

    `ModelConfig.extended_thinking` has existed (and been editable in the Edit
    Model dialog) since before this line: it was stored, seeded and returned by
    the API, but NOTHING ever read it when building an LLM, so the toggle
    silently did nothing.

    Claude takes a token BUDGET, not an effort level — the transport turns
    this into `extra_body: {"thinking": {"type": "enabled", "budget_tokens":
    N}}` and raises max_tokens to satisfy the endpoint's
    `max_tokens > budget_tokens` rule. Only the Claude 4.x line honours it
    (see _SUPPORTS_THINKING_BUDGET_RE); for anything else the transport
    drops it, so setting it here is safe for every provider.
    """
    if not spec.extended_thinking:
        return
    # `thinking_budget_tokens` doubles as the on-switch: the transport
    # treats any positive value as "thinking on" and then picks the shape
    # from the model. On adaptive models the number is unused (they reject
    # a budget) and `thinking_effort` carries the depth instead.
    llm_params["thinking_budget_tokens"] = int(
        spec.thinking_budget_tokens or DEFAULT_THINKING_BUDGET_TOKENS
    )
    effort = spec.reasoning_effort
    if effort:
        llm_params["thinking_effort"] = str(effort).strip().lower()
    from src.core.llm.transport.completion import thinking_mode

    logger.info(
        "Extended thinking enabled for %s (mode=%s, budget_tokens=%s, effort=%s)",
        prefixed_model,
        thinking_mode(spec.name),
        llm_params["thinking_budget_tokens"],
        llm_params.get("thinking_effort") or "endpoint default",
    )


def catalogue_temperature(
    temperature: Optional[float],
    catalogue_value: Optional[float],
    model_name: str,
) -> Optional[float]:
    """The caller's temperature, else the catalogue's own.

    `ModelConfig.temperature` has been a seeded column on every model for as long
    as the catalogue has existed and NOTHING read it: the two blocks that set
    temperature both key off the `temperature` ARGUMENT, so a caller passing None
    sent no temperature at all and the endpoint's default (1.0 for an
    OpenAI-compatible server) silently won. `build_agent_llm` passes None
    whenever an agent spec omits `temperature` — the common case — so on crew
    and flow runs the column was dead data. The symptom is invisible by
    construction: the run works, at a sampling setting nobody chose, and the
    "Setting temperature ..." line is simply absent from the log.

    An explicit argument still wins; this only fills the gap. Both
    `rejects_temperature` guards still apply, so a model whose endpoint 400s on
    the parameter is unaffected by what its row says.
    """
    if temperature is None and catalogue_value is not None:
        logger.info(
            "Using catalogue temperature %s for model %s (no override supplied)",
            catalogue_value,
            model_name,
        )
        return catalogue_value
    return temperature
