"""How a catalogue model's provider is reached: wire model id, key and base URL.

``LLMManager.configure_kasal_llm`` reads the model's row, then asks this module
for the three things that differ by provider. :func:`route_provider` covers every
provider but Databricks; :func:`databricks_route` resolves a Databricks-served
model's per-user credential (OBO -> SPN -> PAT).
"""

import logging
from dataclasses import dataclass
from typing import Awaitable, Callable, Dict, Mapping, Optional

from src.core.llm.transport.completion import NO_API_KEY
from src.schemas.model_provider import ModelProvider
from src.services.llm.endpoints import require_api_base
from src.services.settings.api_keys import ApiKeysService
from src.utils.databricks_url_utils import DatabricksURLUtils

# The manager's logger, on purpose: its llm.log handler and DEBUG level are
# where these lines have always been written.
logger = logging.getLogger("src.services.llm.manager")

# Databricks documents these pay-per-token endpoints as supported by its native
# OpenAI Responses API. Keep this exact rather than matching every ``gpt-*``
# name: GPT OSS and any user-created endpoint aliases are not on that contract.
# https://docs.databricks.com/aws/en/machine-learning/model-serving/query-openai-responses#supported-models
_DATABRICKS_OPENAI_RESPONSES_MODELS = frozenset(
    {
        "databricks-gpt-6-1-sol",
        "databricks-gpt-6-1-terra",
        "databricks-gpt-6-sol",
        "databricks-gpt-6-luna",
        "databricks-gpt-6-astra",
        "databricks-gpt-5-6-sol",
        "databricks-gpt-5-6-terra",
        "databricks-gpt-5-6-luna",
        "databricks-gpt-5-5-pro",
        "databricks-gpt-5-5",
        "databricks-gpt-5-4",
        "databricks-gpt-5-4-mini",
        "databricks-gpt-5-4-nano",
        "databricks-gpt-5-3-codex",
        "databricks-gpt-5-2",
        "databricks-gpt-5-1",
    }
)


def uses_databricks_responses_api(model_name: str) -> bool:
    """Whether a documented Databricks OpenAI endpoint uses Responses here."""
    endpoint = str(model_name or "").lower().rsplit("/", 1)[-1].replace(".", "-")
    return endpoint in _DATABRICKS_OPENAI_RESPONSES_MODELS


@dataclass(frozen=True)
class ProviderRoute:
    """Where a request goes: the model id on the wire, its key and base URL."""

    model: str
    api_key: Optional[str] = None
    api_base: Optional[str] = None


@dataclass(frozen=True)
class RouteRequest:
    """The catalogue facts a route is chosen from."""

    provider: str
    model: str
    params: Optional[Mapping[str, object]]
    group_id: str


async def _self_hosted_api_key(provider: str, group_id: Optional[str]) -> str:
    """The workspace's key for a self-hosted endpoint, or a harmless placeholder.

    ``provider`` names the API key (``vllm`` -> VLLM_API_KEY, ``kat`` ->
    KAT_API_KEY in Configuration -> API Keys). Self-hosted vLLM / KAT servers
    usually run without auth, so no key is not an error. The key is never read
    from os.environ (shared by every workspace).
    """
    if group_id:
        key = await ApiKeysService.get_provider_api_key(provider, group_id=group_id)
        if key:
            return key
    return NO_API_KEY


async def _required_provider_key(provider: str, group_id: str, label: str) -> str:
    """The workspace's key for a hosted provider, or a clear error naming it."""
    key = await ApiKeysService.get_provider_api_key(provider, group_id=group_id)
    if not key:
        raise ValueError(
            f"No {label} API key found for workspace '{group_id}'. "
            f"Add {provider.upper()}_API_KEY under Configuration -> API Keys."
        )
    return key


async def _workspace_key(req: RouteRequest) -> Optional[str]:
    """The workspace's stored key for this provider, if it has one."""
    return await ApiKeysService.get_provider_api_key(
        req.provider, group_id=req.group_id
    )


async def _deepseek(req: RouteRequest) -> ProviderRoute:
    api_key = await _workspace_key(req)
    api_base = require_api_base("deepseek", req.params, req.model)
    # No prefix. DeepSeek's endpoint is OpenAI-compatible and is reached
    # by api_base, so the model field must carry the bare name — this
    # branch sent "deepseek/deepseek-v4-flash" and the API rejected every
    # call with a 400: "The supported API model names are deepseek-v4-pro
    # or deepseek-v4-flash, but you passed deepseek/deepseek-v4-flash."
    #
    # The prefix was for litellm's router, which is not on this path.
    # It survived because LLM._split_provider_prefix only strips a prefix
    # it recognises AND only when that prefix is "openai" — "deepseek" is
    # in neither set, so the name travelled to the wire intact. Nothing
    # failed loudly at build time; every DeepSeek model simply looked
    # like it no longer existed.
    return ProviderRoute(req.model, api_key, api_base)


async def _openai(req: RouteRequest) -> ProviderRoute:
    # OpenAI doesn't need a prefix
    return ProviderRoute(req.model, await _workspace_key(req))


async def _anthropic(req: RouteRequest) -> ProviderRoute:
    api_key = await _workspace_key(req)
    # Direct Claude uses the native Messages API, including adaptive thinking.
    api_base = require_api_base("anthropic", req.params, req.model)
    return ProviderRoute(f"anthropic/{req.model}", api_key, api_base)


async def _ollama(req: RouteRequest) -> ProviderRoute:
    api_base = require_api_base("ollama", req.params, req.model)
    # Normalize model name: replace hyphen with colon for Ollama models
    normalized_model_name = req.model
    if "-" in normalized_model_name:
        normalized_model_name = normalized_model_name.replace("-", ":")
    return ProviderRoute(f"ollama/{normalized_model_name}", None, api_base)


async def _vllm(req: RouteRequest) -> ProviderRoute:
    # Self-hosted vLLM server — OpenAI-compatible endpoint
    api_base = require_api_base("vllm", req.params, req.model)
    api_key = await _self_hosted_api_key("vllm", req.group_id)
    # No prefix, exactly like the OpenAI branch above. This used to build
    # "openai/<model>" so litellm would route it, and the register_model
    # call that went with it is already gone (the transport asks its own
    # BaseLLM, which reports every model tool-capable and never consults
    # litellm's registry). What the prefix still did was mislabel the
    # model: LLM._split_provider_prefix sees a known "openai/" prefix,
    # sets provider="openai", and strips it back off — so a self-hosted
    # Qwen reported itself as an OpenAI model in every log and repr, and
    # the wire value was identical either way. Dropping it leaves
    # provider unset, which is what every other OpenAI-protocol endpoint
    # here does; the one consumer (instructor._extract_provider) already
    # defaults to "openai" for the protocol.
    return ProviderRoute(req.model, api_key, api_base)


async def _custom(req: RouteRequest) -> ProviderRoute:
    # Custom self-hosted OpenAI-compatible endpoint.
    api_base = require_api_base("custom", req.params, req.model)
    api_key = await _self_hosted_api_key("kat", req.group_id)
    return ProviderRoute(req.model, api_key, api_base)


async def _kimi(req: RouteRequest) -> ProviderRoute:
    # Kimi (Moonshot AI) — OpenAI-compatible endpoint. litellm 1.74.x has no
    # native "moonshot" provider, so route via the openai/ prefix with an
    # explicit api_base, exactly like the self-hosted vLLM path.
    api_key = await _required_provider_key(req.provider, req.group_id, "Kimi")
    api_base = require_api_base("kimi", req.params, req.model)
    return ProviderRoute(f"openai/{req.model}", api_key, api_base)


async def _openrouter(req: RouteRequest) -> ProviderRoute:
    # OpenAI-compatible, by api_base: the model id ("typesafe/jev-router",
    # "anthropic/...") goes on the wire as-is (see "provider" in the params).
    api_key = await _required_provider_key(req.provider, req.group_id, "OpenRouter")
    api_base = require_api_base("openrouter", req.params, req.model)
    return ProviderRoute(req.model, api_key, api_base)


async def _gemini(req: RouteRequest) -> ProviderRoute:
    # SECURITY: Use group_id parameter for multi-tenant isolation
    api_key = await _workspace_key(req)
    # SECURITY: do NOT write the per-tenant key into the shared process
    # os.environ — it persists across requests and would leak to other
    # tenants and to spawned subprocesses (cross-tenant credential bleed).
    # The key is passed per-request via llm_params["api_key"].
    if not api_key:
        logger.warning("No API key found for Gemini with group_id: %s", req.group_id)

    api_base = require_api_base("gemini", req.params, req.model)
    return ProviderRoute(f"gemini/{req.model}", api_key, api_base)


async def _default(req: RouteRequest) -> ProviderRoute:
    # Default fallback for other providers
    logger.warning("Using default model name format for provider: %s", req.provider)
    model = f"{req.provider.lower()}/{req.model}" if req.provider else req.model
    return ProviderRoute(model)


_ROUTES: Dict[str, Callable[[RouteRequest], Awaitable[ProviderRoute]]] = {
    ModelProvider.DEEPSEEK: _deepseek,
    ModelProvider.OPENAI: _openai,
    ModelProvider.ANTHROPIC: _anthropic,
    ModelProvider.OLLAMA: _ollama,
    ModelProvider.VLLM: _vllm,
    ModelProvider.CUSTOM: _custom,
    ModelProvider.KIMI: _kimi,
    ModelProvider.OPENROUTER: _openrouter,
    ModelProvider.GEMINI: _gemini,
}


async def route_provider(req: RouteRequest) -> ProviderRoute:
    """The route to ``req.provider`` (any provider but Databricks)."""
    return await _ROUTES.get(req.provider, _default)(req)


async def databricks_route(model: str, group_id: str) -> ProviderRoute:
    """A Databricks-served model's route, with the caller's credential.

    Unified Databricks authentication, passed straight to the LLM (thread-safe).
    Raises ``ImportError`` when the auth module is missing; the caller turns that
    into its own error.
    """
    from src.utils.databricks_app_auth import get_model_auth_context
    from src.utils.user_context import UserContext

    # Get user token from context for OBO authentication
    user_token = UserContext.get_user_token()

    # Get authentication context (OBO → Service Principal → PAT)
    auth = await get_model_auth_context(model, user_token=user_token, group_id=group_id)
    if not auth:
        # FAIL CLOSED: no usable Databricks credential resolved for the
        # SELECTED workspace (OBO -> SPN -> PAT all unavailable for this
        # group_id). Do NOT proceed with api_key=None — that silently
        # falls through to litellm's OpenAI placeholder ("OPENAI_API_KEY
        # is required"), which is a confusing error for a Databricks model.
        # A workspace with no credentials must fail loudly and clearly.
        raise ValueError(
            f"No Databricks credentials available for workspace '{group_id}'. "
            f"Add a Databricks API key (PAT) for this workspace under "
            f"Configuration -> API Keys, or run with OBO / Service Principal auth."
        )
    # Routes to /serving-endpoints or /ai-gateway/mlflow/v1 based on the
    # AI Gateway toggle; LiteLLM appends /chat/completions either way.
    api_base = DatabricksURLUtils.construct_llm_base_url(auth.workspace_url)
    logger.info("Using Databricks %s authentication for CrewAI LLM", auth.auth_method)
    return ProviderRoute(f"databricks/{model}", auth.token, api_base)


def log_model_choice(provider: str, served: str, requested: str) -> None:
    """Name the model that will ACTUALLY serve.

    get_model_config may have substituted one (a Databricks model on a
    deployment with no workspace resolves to a local/hosted stand-in), and
    logging the REQUESTED name next to the RESOLVED provider read as "haiku is
    running on openai".
    """
    if served != requested:
        logger.info(
            "Configuring CrewAI LLM with provider: %s, model: %s "
            "(substituted for requested '%s')",
            provider,
            served,
            requested,
        )
    else:
        logger.info(
            "Configuring CrewAI LLM with provider: %s, model: %s", provider, served
        )
