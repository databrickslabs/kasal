"""Model catalogue: the models served by a hosted provider's own API.

Part of ``DEFAULT_MODELS`` (``model_configs``), which seeds the ``model_configs``
table from these definitions; one dictionary per provider, keyed by model key.
"""

from typing import Dict

#: OpenAI's own API.
OPENAI_MODELS: Dict[str, Dict[str, object]] = {
    # --- OpenAI ---
    # Verified 2026-07-25 against developers.openai.com/api/docs/models and
    # .../deprecations. The GPT-5.6 family is the current flagship line; every
    # model previously seeded here is retired or scheduled:
    #   gpt-4 / gpt-4-turbo / gpt-3.5-turbo  retired 2026-10-23
    #   o1-preview                           shut down 2025-07-28
    #   o3-deep-research / o4-mini-deep-research  shut down 2026-07-23
    #   gpt-5                                shuts down 2026-12-11
    #   gpt-5.2-chat-latest                  shuts down 2026-08-10
    # GPT-6 direct API, verified against the OpenAI model catalog 2026-09-24.
    "gpt-6-astra": {
        "name": "gpt-6-astra",
        "temperature": 1,
        "provider": "openai",
        "context_window": 1050000,
        "max_output_tokens": 128000,
        "extended_thinking": True,
    },
    "gpt-6-sol": {
        "name": "gpt-6-sol",
        "temperature": 1,
        "provider": "openai",
        "context_window": 1050000,
        "max_output_tokens": 128000,
        "extended_thinking": True,
    },
    "gpt-6-luna": {
        "name": "gpt-6-luna",
        "temperature": 1,
        "provider": "openai",
        "context_window": 1050000,
        "max_output_tokens": 128000,
        "extended_thinking": True,
    },
    "gpt-5.6-sol": {
        "name": "gpt-5.6-sol",
        "temperature": 1,
        "provider": "openai",
        "context_window": 1050000,
        "max_output_tokens": 128000,
        "extended_thinking": True,
    },
    "gpt-5.6-terra": {
        "name": "gpt-5.6-terra",
        "temperature": 1,
        "provider": "openai",
        "context_window": 1050000,
        "max_output_tokens": 128000,
        "extended_thinking": True,
    },
    "gpt-5.6-luna": {
        "name": "gpt-5.6-luna",
        "temperature": 1,
        "provider": "openai",
        "context_window": 1050000,
        "max_output_tokens": 128000,
        "extended_thinking": True,
    },
}


#: Google's Gemini API.
GEMINI_MODELS: Dict[str, Dict[str, object]] = {
    # --- Gemini ---
    # Verified 2026-07-25 against ai.google.dev/gemini-api/docs/models and
    # .../latest-model. Only STABLE ids are seeded — the previous entries pointed
    # at `-preview` suffixes (gemini-3-pro-preview, gemini-3-flash-preview) and
    # gemini-2.0-flash, all of which Google now lists as Shut down.
    # Latest stable direct Flash model, verified 2026-09-24.
    "gemini-3.8-flash": {
        "name": "gemini-3.8-flash",
        "temperature": 1,
        "provider": "gemini",
        "context_window": 1048576,
        "max_output_tokens": 65536,
    },
    "gemini-3.6-flash": {
        "name": "gemini-3.6-flash",
        "temperature": 1,
        "provider": "gemini",
        "context_window": 1048576,
        "max_output_tokens": 65536,
    },
    "gemini-3.5-flash": {
        "name": "gemini-3.5-flash",
        "temperature": 1,
        "provider": "gemini",
        "context_window": 1048576,
        "max_output_tokens": 65536,
    },
    "gemini-3.5-flash-lite": {
        "name": "gemini-3.5-flash-lite",
        "temperature": 1,
        "provider": "gemini",
        "context_window": 1048576,
        "max_output_tokens": 65536,
    },
}


#: Anthropic's own API.
ANTHROPIC_MODELS: Dict[str, Dict[str, object]] = {
    # --- Anthropic ---
    # Current direct Claude API models, verified 2026-09-24:
    # https://platform.claude.com/docs/en/models/overview
    # Preserve older model keys for saved workflows; new versions are separate.
    "claude-opus-5-5": {
        "name": "claude-opus-5-5",
        "temperature": 0.7,
        "provider": "anthropic",
        "context_window": 1000000,
        "max_output_tokens": 128000,
    },
    "claude-fable-5-1": {
        "name": "claude-fable-5-1",
        "temperature": 0.7,
        "provider": "anthropic",
        "context_window": 1000000,
        "max_output_tokens": 128000,
    },
    "claude-opus-5": {
        "name": "claude-opus-5",
        "temperature": 0.7,
        "provider": "anthropic",
        "context_window": 1000000,
        "max_output_tokens": 128000,
    },
    "claude-sonnet-5": {
        "name": "claude-sonnet-5",
        "temperature": 0.7,
        "provider": "anthropic",
        "context_window": 1000000,
        "max_output_tokens": 128000,
    },
    "claude-haiku-4-5": {
        "name": "claude-haiku-4-5",
        "temperature": 0.7,
        "provider": "anthropic",
        "context_window": 200000,
        "max_output_tokens": 64000,
    },
}


#: DeepSeek's API.
DEEPSEEK_MODELS: Dict[str, Dict[str, object]] = {
    # --- DeepSeek ---
    # Verified 2026-09-18 against DeepSeek's pricing and September 10 release.
    # deepseek-flash now serves V4.1-Flash; V4 Pro remains available.
    # Both support 1M context, 384K output, and top-level reasoning_effort.
    "deepseek-flash": {
        "name": "deepseek-flash",
        "temperature": 0.7,
        "provider": "deepseek",
        "context_window": 1000000,
        "max_output_tokens": 384000,
        "extended_thinking": True,
    },
    # Preserve saved agent keys while sending the current API identifier.
    "deepseek-v4-flash": {
        "name": "deepseek-flash",
        "temperature": 0.7,
        "provider": "deepseek",
        "context_window": 1000000,
        "max_output_tokens": 384000,
        "extended_thinking": True,
    },
    "deepseek-v4-pro": {
        "name": "deepseek-v4-pro",
        "temperature": 0.7,
        "provider": "deepseek",
        "context_window": 1000000,
        "max_output_tokens": 384000,
        "extended_thinking": True,
    },
    # Compatibility aliases, NOT extra models. DeepSeek retired the v3.1 API
    # names; these keys stay because agents already reference them (the API call
    # uses the `name` field, not the key — see llm_manager.configure_crewai_llm —
    # so they resolve to the v4 endpoints and keep working). Removing them would
    # leave those agents pointing at a model that no longer exists.
    "deepseek-v3.1-non-thinking": {
        "name": "deepseek-flash",
        "temperature": 0.7,
        "provider": "deepseek",
        "context_window": 1000000,
        "max_output_tokens": 384000,
        "extended_thinking": True,
    },
    "deepseek-v3.1-thinking": {
        "name": "deepseek-v4-pro",
        "temperature": 0.7,
        "provider": "deepseek",
        "context_window": 1000000,
        "max_output_tokens": 384000,
        "extended_thinking": True,
    },
}


#: Moonshot AI's Kimi API.
KIMI_MODELS: Dict[str, Dict[str, object]] = {
    # --- Kimi (Moonshot AI — OpenAI-compatible API at https://api.moonshot.ai/v1,
    # override with KIMI_ENDPOINT; key = KIMI_API_KEY in the API Keys service) ---
    # k2.5 / k2.6 removed 2026-07-25: superseded by the k2.7 coding line and K3.
    "kimi-k2.7-code": {
        "name": "kimi-k2.7-code",
        "temperature": 0.7,
        "provider": "kimi",
        "context_window": 262144,
        "max_output_tokens": 32768,
    },
    "kimi-k2.7-code-highspeed": {
        # Same weights as kimi-k2.7-code served on faster infrastructure —
        # tuned for coding-agent loops (higher throughput, higher per-token cost).
        "name": "kimi-k2.7-code-highspeed",
        "temperature": 0.7,
        "provider": "kimi",
        "context_window": 262144,
        "max_output_tokens": 32768,
    },
    "kimi-k3": {
        # K3 flagship (released 2026-07-16): 2.8T-param open MoE, native 1M-token
        # context (1,048,576), default max output 131,072 per Moonshot docs.
        "name": "kimi-k3",
        "temperature": 0.7,
        "provider": "kimi",
        "context_window": 1048576,
        "max_output_tokens": 131072,
    },
}


#: OpenRouter.
OPENROUTER_MODELS: Dict[str, Dict[str, object]] = {
    # --- OpenRouter (OpenAI-compatible; key = OPENROUTER_API_KEY) ---
    "jev-router": {
        # TypeSafe's Jev Router: picks a model from OpenRouter's whole catalogue
        # per request and answers with it. Only by hand: Auto never offers a
        # router (model_selection.is_router_model), since its pick could be a
        # model the workspace never enabled. OpenRouter lists a 1M context,
        # router pricing and `supported_parameters: []`, so model_capabilities
        # marks every sampling knob refused. The output cap is conservative: the
        # model the router picks decides the real one.
        "name": "typesafe/jev-router",
        "temperature": 1,
        "provider": "openrouter",
        "context_window": 1000000,
        "max_output_tokens": 32768,
    },
}
