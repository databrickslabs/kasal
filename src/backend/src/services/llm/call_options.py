"""Per-call options applied to, or read off, an already-configured LLM.

``LLMManager.completion`` and ``completion_with_usage`` take the LLM that
``configure_kasal_llm`` built and adjust it for one call: the output budget,
extra headers, and — for the direct litellm path — the resolved key, base and
provider.
"""

import logging
from typing import Dict, Optional, Tuple

from src.core.llm.transport import OpenAICompletion
from src.core.llm.transport.completion import NO_API_KEY

# The manager's logger, on purpose: its llm.log handler and DEBUG level are
# where these lines have always been written.
logger = logging.getLogger("src.services.llm.manager")


def served_model_names(llm: OpenAICompletion, model: str) -> Tuple[str, str]:
    """The model that actually serves the call: bare, and as logged.

    configure_kasal_llm may have substituted one. Reporting the requested name is
    what made the logs claim a Databricks model ran on a workspace where no
    Databricks endpoint is reachable at all.
    """
    resolved = (getattr(llm, "model", None) or model).rsplit("/", 1)[-1]
    if not isinstance(resolved, str):  # defensive: mocked LLMs in tests
        resolved = model
    served_model = resolved if resolved == model else f"{resolved} (for '{model}')"
    return resolved, served_model


def apply_output_budget(llm: OpenAICompletion, max_tokens: Optional[int]) -> None:
    """The caller's ``max_tokens``, else the model's, else a 4000 last resort."""
    if max_tokens is not None:
        # Responses-API models (the GPT-5/Codex family, whether served by
        # OpenAI or Databricks) reject max_output_tokens below 16 with
        # "invalid max_output_tokens: integer below minimum value". Tiny
        # caps only ever mean "ping / one-word reply", so floor the value
        # centrally instead of teaching every caller the provider quirk.
        llm.max_tokens = max(16, max_tokens)
    elif not getattr(llm, "max_tokens", None) and not getattr(
        llm, "max_completion_tokens", None
    ):
        llm.max_tokens = 4000


def merge_extra_headers(
    llm: OpenAICompletion, extra_headers: Optional[Dict[str, str]]
) -> None:
    """Add the caller's headers to the ones the LLM already sends."""
    if extra_headers:
        # Request options live in additional_params: an attribute set after
        # construction is stored on the object and never sent.
        llm.additional_params["extra_headers"] = {
            **(llm.additional_params.get("extra_headers") or {}),
            **extra_headers,
        }


def usage_auth(llm: OpenAICompletion, model: str) -> Dict[str, object]:
    """The configured LLM's key, base and provider, for a direct litellm call."""
    resolved_model = getattr(llm, "model", None) or model
    auth: Dict[str, object] = {}
    for attr in ("api_key", "api_base"):
        val = getattr(llm, attr, None)
        if val:
            auth[attr] = val
    # litellm routes on a "<provider>/" model prefix. If the configured LLM
    # came back unprefixed, litellm raises "LLM Provider NOT provided" and every
    # DAX/M->SQL fallback in a crew subprocess fails, so pin the provider (this
    # cached path serves Databricks models only) and log why it was needed.
    if resolved_model and "/" not in str(resolved_model):
        recovered_provider = str(
            getattr(llm, "custom_llm_provider", None)
            or getattr(llm, "provider", None)
            or "databricks"
        )
        auth["custom_llm_provider"] = recovered_provider
        logger.warning(
            "[LLM] completion_with_usage: model '%s' arrived WITHOUT a provider "
            "prefix (llm=%s, requested=%s) — pinned custom_llm_provider=%s so "
            "litellm can route. Root-cause configure_kasal_llm's provider "
            "resolution for this model if this repeats.",
            resolved_model,
            type(llm).__name__,
            model,
            recovered_provider,
        )
    # litellm falls back to the provider's *_API_KEY in os.environ when no
    # key is passed; that env is shared by every workspace, so never let it.
    auth.setdefault("api_key", NO_API_KEY)
    return auth


def usage_limits(
    llm: OpenAICompletion,
    max_tokens: Optional[int],
    extra_headers: Optional[Dict[str, str]],
) -> Dict[str, object]:
    """Telemetry headers merged with the caller's, and the output budget."""
    limits: Dict[str, object] = {}
    headers = dict(getattr(llm, "extra_headers", None) or {})
    if extra_headers:
        headers.update(extra_headers)
    if headers:
        limits["extra_headers"] = headers
    if max_tokens is not None:
        limits["max_tokens"] = max_tokens
    elif getattr(llm, "max_tokens", None):
        limits["max_tokens"] = llm.max_tokens
    elif getattr(llm, "max_completion_tokens", None):
        limits["max_completion_tokens"] = llm.max_completion_tokens
    return limits


def is_http_400(exc: Exception) -> bool:
    """Check if an exception represents an HTTP 400 error."""
    # litellm raises BadRequestError (subclass of openai.BadRequestError)
    exc_name = type(exc).__name__
    if exc_name in ("BadRequestError",):
        return True
    # Also check status_code attribute (litellm exceptions carry it)
    if getattr(exc, "status_code", None) == 400:
        return True
    # Fallback: check string representation
    exc_str = str(exc)
    if "400" in exc_str and (
        "bad request" in exc_str.lower() or "BadRequest" in exc_str
    ):
        return True
    return False
