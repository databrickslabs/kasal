"""Model catalogue: the models Databricks serves (Model Serving and Unity Gateway).

Part of ``DEFAULT_MODELS`` (``model_configs``), which seeds the ``model_configs``
table from these definitions, keyed by model key.
"""

from typing import Dict

#: Databricks-served models.
DATABRICKS_MODELS: Dict[str, Dict[str, object]] = {
    # --- Databricks (sorted alphabetically) ---
    "databricks-claude-fable-5": {
        # Re-seeded 2026-08-05: Anthropic's 2026-06-12 export-control suspension
        # has been lifted. Verified against the deployed workspace — the endpoint
        # reports READY, advertises mlflow/v1/chat/completions (the API Kasal's
        # transport uses) and serves completions. Like Opus 4.7+ it REJECTS
        # `temperature` ("Model global.anthropic.claude-fable-5 does not support
        # the temperature parameter"), which utils.model_config's existing
        # "claude-fable" guard already covers — confirmed live both ways.
        "name": "databricks-claude-fable-5",
        "temperature": 0.7,
        "provider": "databricks",
        "context_window": 1000000,
        "max_output_tokens": 64000,
    },
    "databricks-claude-fable-5-1": {
        "name": "databricks-claude-fable-5-1",
        "temperature": 0.7,
        "provider": "databricks",
        "context_window": 1000000,
        "max_output_tokens": 128000,
    },
    "databricks-claude-fable-5-2": {
        # Newly launched: Databricks serves it ONLY through Unity Gateway, by its
        # model service name (the serving endpoint answers "available only via
        # Unity Gateway"), so it needs DatabricksConfig.ai_gateway_enabled, like
        # databricks-glm-5-2.
        # Anthropic: 1M context, 128K output. Probed 2026-12-15 through the gateway:
        # chat and tool calls work, temperature is refused.
        "name": "system.ai.claude-fable-5-2",
        "temperature": 0.7,
        "provider": "databricks",
        "context_window": 1000000,
        "max_output_tokens": 128000,
    },
    "databricks-claude-haiku-4-5": {
        "name": "databricks-claude-haiku-4-5",
        "temperature": 0.7,
        "provider": "databricks",
        "context_window": 200000,
        "max_output_tokens": 64000,
    },
    "databricks-claude-haiku-5-5": {
        # Anthropic: 1M context, 128K output (max_tokens=128000 accepted, probed
        # 2026-12-15). Adaptive thinking; temperature and top_p are refused.
        "name": "databricks-claude-haiku-5-5",
        "temperature": 0.7,
        "provider": "databricks",
        "context_window": 1000000,
        "max_output_tokens": 128000,
    },
    "databricks-claude-opus-4-1": {
        "name": "databricks-claude-opus-4-1",
        "temperature": 0.7,
        "provider": "databricks",
        "context_window": 200000,
        "max_output_tokens": 32000,
    },
    "databricks-claude-opus-4-5": {
        "name": "databricks-claude-opus-4-5",
        "temperature": 0.7,
        "provider": "databricks",
        "context_window": 200000,
        "max_output_tokens": 64000,
    },
    "databricks-claude-opus-4-6": {
        "name": "databricks-claude-opus-4-6",
        "temperature": 0.7,
        "provider": "databricks",
        "context_window": 200000,
        "max_output_tokens": 32000,
    },
    "databricks-claude-opus-4-7": {
        "name": "databricks-claude-opus-4-7",
        "temperature": 0.7,
        "provider": "databricks",
        "context_window": 1000000,
        "max_output_tokens": 64000,
    },
    "databricks-claude-opus-4-8": {
        "name": "databricks-claude-opus-4-8",
        "temperature": 0.7,
        "provider": "databricks",
        "context_window": 1000000,
        "max_output_tokens": 64000,
    },
    "databricks-claude-opus-5": {
        "name": "databricks-claude-opus-5",
        "temperature": 0.7,
        "provider": "databricks",
        "context_window": 1000000,
        "max_output_tokens": 64000,
    },
    "databricks-claude-opus-5-5": {
        # Pay-per-token since 2026-09-22 (Databricks release notes). Databricks
        # states Anthropic models keep the provider's limits: 1M context, 128K
        # output. Reasoning cannot be disabled and `temperature` is refused; the
        # capability registry (core/llm/model_capabilities) keeps it off the wire.
        "name": "databricks-claude-opus-5-5",
        "temperature": 0.7,
        "provider": "databricks",
        "context_window": 1000000,
        "max_output_tokens": 128000,
    },
    "databricks-claude-sonnet-4-5": {
        "name": "databricks-claude-sonnet-4-5",
        "temperature": 0.7,
        "provider": "databricks",
        "context_window": 200000,
        "max_output_tokens": 64000,
    },
    "databricks-claude-sonnet-4-6": {
        "name": "databricks-claude-sonnet-4-6",
        "temperature": 0.7,
        "provider": "databricks",
        "context_window": 200000,
        "max_output_tokens": 64000,
    },
    "databricks-claude-sonnet-5": {
        "name": "databricks-claude-sonnet-5",
        "temperature": 0.7,
        "provider": "databricks",
        "context_window": 1000000,
        "max_output_tokens": 64000,
    },
    "databricks-claude-sonnet-5-5": {
        # Anthropic: 1M context, 128K output (max_tokens=128000 accepted, probed
        # 2026-12-15). Databricks' recommended replacement for Sonnet 4.5, which
        # retires 2027-03-15. Temperature and top_p are refused.
        "name": "databricks-claude-sonnet-5-5",
        "temperature": 0.7,
        "provider": "databricks",
        "context_window": 1000000,
        "max_output_tokens": 128000,
    },
    "databricks-deepseek-v4-1-flash-1017": {
        # Newly launched: Databricks serves it ONLY through Unity Gateway, by its
        # model service name (the serving endpoint answers "available only via
        # Unity Gateway"), so it needs DatabricksConfig.ai_gateway_enabled, like
        # databricks-glm-5-2.
        # Replaces the retired DeepSeek V4 Flash (0731) and V4 Pro (0813). DeepSeek
        # gives V4.1 Flash a 1M context; the gateway caps max_tokens at 384,000
        # (bisected 2026-12-15; 393,216 is refused).
        "name": "system.ai.deepseek-v4-1-flash-1017",
        "temperature": 0.7,
        "provider": "databricks",
        "context_window": 1048576,
        "max_output_tokens": 384000,
    },
    "databricks-gemini-3-1-flash-lite": {
        "name": "databricks-gemini-3-1-flash-lite",
        "temperature": 0.7,
        "provider": "databricks",
        "context_window": 1000000,
        "max_output_tokens": 65536,
    },
    "databricks-gemini-3-1-pro": {
        "name": "databricks-gemini-3-1-pro",
        "temperature": 0.7,
        "provider": "databricks",
        "context_window": 1000000,
        "max_output_tokens": 65536,
    },
    "databricks-gemini-3-5-flash": {
        "name": "databricks-gemini-3-5-flash",
        "temperature": 0.7,
        "provider": "databricks",
        "context_window": 1000000,
        "max_output_tokens": 65536,
    },
    "databricks-gemini-3-5-flash-lite": {
        "name": "databricks-gemini-3-5-flash-lite",
        "temperature": 0.7,
        "provider": "databricks",
        "context_window": 1000000,
        "max_output_tokens": 65536,
    },
    "databricks-gemini-3-7-flash": {
        "name": "databricks-gemini-3-7-flash",
        "temperature": 0.7,
        "provider": "databricks",
        "context_window": 1048576,
        "max_output_tokens": 65536,
    },
    "databricks-gemini-3-8-flash": {
        # Global endpoint: the workspace must have cross-geography routing enabled.
        "name": "databricks-gemini-3-8-flash",
        "temperature": 0.7,
        "provider": "databricks",
        "context_window": 1048576,
        "max_output_tokens": 65536,
    },
    "databricks-gemini-4-argon": {
        # GA per Databricks' supported-models page (2026-10-19); cross-geography
        # routing required. Limits are Google's gemini-4-argon values (1,048,576
        # shared context, 65,536 synchronous output), which Databricks matches.
        # Reasoning-only: model_capabilities withholds temperature.
        "name": "databricks-gemini-4-argon",
        "temperature": 0.7,
        "provider": "databricks",
        "context_window": 1048576,
        "max_output_tokens": 65536,
    },
    "databricks-gemini-4-carbon": {
        # Newly launched: Databricks serves it ONLY through Unity Gateway, by its
        # model service name (the serving endpoint answers "available only via
        # Unity Gateway"), so it needs DatabricksConfig.ai_gateway_enabled, like
        # databricks-glm-5-2.
        # Google: 1M context, 64K output. Like Argon it refuses temperature and
        # reasoning_effort (probed 2026-12-15).
        "name": "system.ai.gemini-4-carbon",
        "temperature": 0.7,
        "provider": "databricks",
        "context_window": 1048576,
        "max_output_tokens": 65536,
    },
    "databricks-gemini-4-hydrogen": {
        # Newly launched: Databricks serves it ONLY through Unity Gateway, by its
        # model service name (the serving endpoint answers "available only via
        # Unity Gateway"), so it needs DatabricksConfig.ai_gateway_enabled, like
        # databricks-glm-5-2.
        # Databricks' recommended replacement for Gemini 3.7 Flash (retires
        # 2027-01-14). 65,536 output tokens including thinking, per Databricks.
        "name": "system.ai.gemini-4-hydrogen",
        "temperature": 0.7,
        "provider": "databricks",
        "context_window": 1048576,
        "max_output_tokens": 65536,
    },
    "databricks-gemini-4-neon": {
        # Newly launched: Databricks serves it ONLY through Unity Gateway, by its
        # model service name (the serving endpoint answers "available only via
        # Unity Gateway"), so it needs DatabricksConfig.ai_gateway_enabled, like
        # databricks-glm-5-2.
        # Google: 1M context, 64K output. Refuses temperature and reasoning_effort.
        "name": "system.ai.gemini-4-neon",
        "temperature": 0.7,
        "provider": "databricks",
        "context_window": 1048576,
        "max_output_tokens": 65536,
    },
    "databricks-gemma-3-12b": {
        "name": "databricks-gemma-3-12b",
        "temperature": 0.7,
        "provider": "databricks",
        "context_window": 128000,
        "max_output_tokens": 8192,
    },
    "databricks-glm-5-2": {
        # UC system.ai model served ONLY via the AI Gateway (/ai-gateway/mlflow/v1);
        # /serving-endpoints returns ENDPOINT_NOT_FOUND, so it needs
        # DatabricksConfig.ai_gateway_enabled. Gateway rejects max_tokens > 25000.
        "name": "system.ai.glm-5-2",
        "temperature": 0.7,
        "provider": "databricks",
        "context_window": 200000,
        "max_output_tokens": 25000,
    },
    "databricks-glm-5-3": {
        "name": "databricks-glm-5-3",
        "temperature": 0.7,
        "provider": "databricks",
        "context_window": 1048576,
        "max_output_tokens": 65536,
    },
    "databricks-glm-5-3-flash": {
        "name": "databricks-glm-5-3-flash",
        "temperature": 0.7,
        "provider": "databricks",
        "context_window": 1048576,
        "max_output_tokens": 65536,
    },
    "databricks-glm-5-4": {
        # Newly launched: Databricks serves it ONLY through Unity Gateway, by its
        # model service name (the serving endpoint answers "available only via
        # Unity Gateway"), so it needs DatabricksConfig.ai_gateway_enabled, like
        # databricks-glm-5-2.
        # Databricks: 1,048,576 context, up to 262,144 output tokens (accepted,
        # probed 2026-12-15). Always reasons; temperature is accepted.
        "name": "system.ai.glm-5-4",
        "temperature": 0.7,
        "provider": "databricks",
        "context_window": 1048576,
        "max_output_tokens": 262144,
    },
    "databricks-gpt-5-1": {
        "name": "databricks-gpt-5-1",
        "temperature": 0.7,
        "provider": "databricks",
        "context_window": 400000,
        "max_output_tokens": 128000,
    },
    "databricks-gpt-5-2": {
        "name": "databricks-gpt-5-2",
        "temperature": 0.7,
        "provider": "databricks",
        "context_window": 400000,
        "max_output_tokens": 128000,
    },
    "databricks-gpt-5-3-codex": {
        "name": "databricks-gpt-5-3-codex",
        "temperature": 0.7,
        "provider": "databricks",
        "context_window": 400000,
        "max_output_tokens": 128000,
    },
    "databricks-gpt-5-4": {
        "name": "databricks-gpt-5-4",
        "temperature": 0.7,
        "provider": "databricks",
        "context_window": 400000,
        "max_output_tokens": 128000,
    },
    "databricks-gpt-5-4-mini": {
        "name": "databricks-gpt-5-4-mini",
        "temperature": 0.7,
        "provider": "databricks",
        "context_window": 400000,
        "max_output_tokens": 64000,
    },
    "databricks-gpt-5-4-nano": {
        "name": "databricks-gpt-5-4-nano",
        "temperature": 0.7,
        "provider": "databricks",
        "context_window": 400000,
        "max_output_tokens": 32000,
    },
    "databricks-gpt-5-5": {
        # Responses API only; LLMManager routes this through DatabricksResponsesLLM.
        "name": "databricks-gpt-5-5",
        "temperature": 0.7,
        "provider": "databricks",
        "context_window": 1050000,
        "max_output_tokens": 128000,
    },
    "databricks-gpt-5-5-pro": {
        # Responses API only; optimized for the highest-accuracy workloads.
        "name": "databricks-gpt-5-5-pro",
        "temperature": 0.7,
        "provider": "databricks",
        "context_window": 1050000,
        "max_output_tokens": 128000,
    },
    "databricks-gpt-5-6-luna": {
        "name": "databricks-gpt-5-6-luna",
        "temperature": 0.7,
        "provider": "databricks",
        "context_window": 1050000,
        "max_output_tokens": 128000,
    },
    "databricks-gpt-5-6-sol": {
        "name": "databricks-gpt-5-6-sol",
        "temperature": 0.7,
        "provider": "databricks",
        "context_window": 1050000,
        "max_output_tokens": 128000,
    },
    "databricks-gpt-5-6-terra": {
        "name": "databricks-gpt-5-6-terra",
        "temperature": 0.7,
        "provider": "databricks",
        "context_window": 1050000,
        "max_output_tokens": 128000,
    },
    # GPT-6 family. Endpoint names from Databricks' supported-models page (Sol
    # and Luna pay-per-token since 2026-09-22). Databricks publishes no limits
    # for them, so context/output mirror the direct-OpenAI gpt-6-* seeds above.
    # All of them are Responses API models (services/llm/manager.py).
    "databricks-gpt-6-1-sol": {
        # OpenAI: 1,050,000 context, 128,000 output. Databricks' replacement for
        # GPT-5, retired 2026-12-11. Function tools need the Responses API (Chat
        # Completions refuses them with reasoning; probed 2026-12-15).
        "name": "databricks-gpt-6-1-sol",
        "temperature": 0.7,
        "provider": "databricks",
        "context_window": 1050000,
        "max_output_tokens": 128000,
    },
    "databricks-gpt-6-1-terra": {
        # OpenAI: 1,050,000 context, 128,000 output. Databricks' replacement for
        # GPT-5 mini, retired 2026-12-11. Responses API, as for Sol.
        "name": "databricks-gpt-6-1-terra",
        "temperature": 0.7,
        "provider": "databricks",
        "context_window": 1050000,
        "max_output_tokens": 128000,
    },
    "databricks-gpt-6-astra": {
        "name": "databricks-gpt-6-astra",
        "temperature": 0.7,
        "provider": "databricks",
        "context_window": 1050000,
        "max_output_tokens": 128000,
    },
    "databricks-gpt-6-luna": {
        "name": "databricks-gpt-6-luna",
        "temperature": 0.7,
        "provider": "databricks",
        "context_window": 1050000,
        "max_output_tokens": 128000,
    },
    "databricks-gpt-6-sol": {
        "name": "databricks-gpt-6-sol",
        "temperature": 0.7,
        "provider": "databricks",
        "context_window": 1050000,
        "max_output_tokens": 128000,
    },
    "databricks-grok-4-6": {
        "name": "databricks-grok-4-6",
        "temperature": 0.7,
        "provider": "databricks",
        "context_window": 500000,
        "max_output_tokens": 128000,
    },
    "databricks-grok-4-7": {
        # xAI: 500K context. Output mirrors Grok 4.6 (xAI publishes no cap; the
        # endpoint accepted max_tokens up to 256,000, probed 2026-12-15).
        "name": "databricks-grok-4-7",
        "temperature": 0.7,
        "provider": "databricks",
        "context_window": 500000,
        "max_output_tokens": 128000,
    },
    "databricks-kimi-k3": {
        "name": "databricks-kimi-k3",
        "temperature": 0.7,
        "provider": "databricks",
        "context_window": 1048576,
        "max_output_tokens": 131072,
    },
    "databricks-kimi-k3-1-pro": {
        # Newly launched: Databricks serves it ONLY through Unity Gateway, by its
        # model service name (the serving endpoint answers "available only via
        # Unity Gateway"), so it needs DatabricksConfig.ai_gateway_enabled, like
        # databricks-glm-5-2.
        # Databricks: 1,048,576 context. Output mirrors Kimi K3 (no published cap).
        "name": "system.ai.kimi-k3-1-pro",
        "temperature": 0.7,
        "provider": "databricks",
        "context_window": 1048576,
        "max_output_tokens": 131072,
    },
    "databricks-llama-4-maverick": {
        "name": "databricks-llama-4-maverick",
        "temperature": 0.7,
        "provider": "databricks",
        "context_window": 128000,
        "max_output_tokens": 8000,
    },
    "databricks-meta-llama-3-1-8b-instruct": {
        "name": "databricks-meta-llama-3-1-8b-instruct",
        "temperature": 0.7,
        "provider": "databricks",
        "context_window": 128000,
        "max_output_tokens": 4096,
    },
    "databricks-meta-llama-3-3-70b-instruct": {
        "name": "databricks-meta-llama-3-3-70b-instruct",
        "temperature": 0.7,
        "provider": "databricks",
        "context_window": 128000,
        "max_output_tokens": 4096,
    },
    "databricks-qwen3-next-80b-a3b-instruct": {
        "name": "databricks-qwen3-next-80b-a3b-instruct",
        "temperature": 0.7,
        "provider": "databricks",
        "context_window": 262144,
        # Endpoint caps output at 10000 ("max_tokens cannot exceed 10000"); a
        # higher value 400s on real crew runs.
        "max_output_tokens": 10000,
    },
}
