"""Context windows for the SEEDED model catalogue, registered at import.

This is CRITICAL for the engine's respect_context_window to work correctly.
LLM_CONTEXT_WINDOW_SIZES is the table it uses to decide when to trigger
automatic summarization. Without entries for Databricks models it falls back to
DEFAULT_CONTEXT_WINDOW_SIZE (8192 tokens), which is incorrect, so it does not
summarize when needed, leading to empty responses from models like Qwen that
silently fail when context is too large.

Models a user created live only in the database; ``LLMManager`` registers those
one at a time when it configures them.
"""

import logging
from typing import Protocol, Tuple

# The manager's logger, on purpose: these lines have always been written there.
logger = logging.getLogger("src.services.llm.manager")

# The litellm model-id prefix each provider is called with — must match the
# `prefixed_model` built in configure_crewai_llm, or the lookup misses.
# "openai/" for vllm/airllm/kimi is a ROUTING prefix, not a claim about who
# made the model: those endpoints are OpenAI-compatible, so litellm reaches
# them through its openai client with an explicit api_base (Moonshot for
# kimi, the self-hosted box for vllm). OpenAI itself takes no prefix.
_PROVIDER_PREFIXES = {
    "databricks": "databricks/",
    "vllm": "openai/",
    "airllm": "openai/",
    "kimi": "openai/",
    "openrouter": "",
    "openai": "",
    "anthropic": "anthropic/",
    "gemini": "gemini/",
    "deepseek": "deepseek/",
    "ollama": "ollama/",
    "custom": "",
}


class RegisterWindow(Protocol):
    """The single writer for LLM_CONTEXT_WINDOW_SIZES (``LLMManager``'s)."""

    def __call__(
        self, model_name: str, context_window: object, *, keys: Tuple[str, ...] = ...
    ) -> None: ...


def register_seeded_context_windows(register: RegisterWindow) -> None:
    """Register every seeded model's window under the spellings callers use."""
    from src.seeds.model_configs import MODEL_CONFIGS

    registered_count = 0
    for model_name, config in MODEL_CONFIGS.items():
        # Seed rows are heterogeneous dicts (values typed ``object``).
        provider = config.get("provider")
        context_window = config.get("context_window", 128000)
        # EVERY seeded model is registered, not just the Databricks/self-hosted
        # ones. An unregistered model falls back to DEFAULT_CONTEXT_WINDOW_SIZE
        # (8192 → 6963 after the 0.85 derate), so CrewAI's respect_context_window
        # and our max_tokens clamp would compact a 1M-token model at ~7k. The
        # engine's built-in table happened to cover the older catalogue (gpt-4o,
        # gemini-2.0-flash, deepseek-chat), which hid the gap; their replacements
        # — gpt-5.6, claude-5, gemini-3.x, deepseek-v4 — predate no table at all.
        if not isinstance(provider, str) or provider not in _PROVIDER_PREFIXES:
            logger.debug(
                "No litellm prefix known for provider %r; skipping %s",
                provider,
                model_name,
            )
            continue
        prefix = _PROVIDER_PREFIXES[provider]
        # The bare name is always registered by the writer; these are the extra
        # spellings this provider's callers use. Ollama ids are normalized
        # hyphen→colon before the call.
        keys = [f"{prefix}{model_name}"] if prefix else []
        if provider == "ollama" and "-" in model_name:
            keys.append(f"{prefix}{model_name.replace('-', ':')}")
        register(model_name, context_window, keys=tuple(keys))
        registered_count += 1
        logger.debug(
            "Registered %s with context_window=%s in CrewAI", keys, context_window
        )

    logger.info(
        "Registered %s models with CrewAI for context window management",
        registered_count,
    )
