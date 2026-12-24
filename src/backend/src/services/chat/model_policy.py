"""Intent classification model policy, including installation resource defaults."""

from src.utils.databricks_app import DatabricksAppInstallation

# Fast-model fallback chain for intent detection. Intent is a 6-way
# classification emitting fixed JSON — it wants small, fast, reliable instruct
# models, not a reasoning model. detect_intent tries the caller's preferred model
# first (the model picked in Agent Builder, else this chain's first entry), then walks the
# rest so a single gated or erroring endpoint can't drop intent to the dumb
# semantic fallback. Spread across providers (Anthropic / OpenAI / Google) to
# avoid a correlated outage. Inside Databricks Apps the chain is just the
# installed model (the one endpoint the app is granted); the old
# DISPATCHER_FALLBACK_MODELS / DEFAULT_DISPATCHER_MODEL env overrides are gone.
_installed_model = DatabricksAppInstallation.from_env().default_model
#: The chain outside Databricks Apps. Every entry must be a seeded model that
#: Databricks still serves (tests/unit/services/chat/test_model_policy.py).
CATALOGUE_FALLBACK_MODELS = (
    "databricks-claude-haiku-4-5",
    # gpt-5-nano retired 2026-12-11; gpt-5-4-nano is the same small tier.
    "databricks-gpt-5-4-nano",
    "databricks-gemini-3-5-flash",
)
DEFAULT_DISPATCHER_FALLBACK_MODELS = (
    [_installed_model] if _installed_model else list(CATALOGUE_FALLBACK_MODELS)
)
DISPATCHER_FALLBACK_MODELS = list(DEFAULT_DISPATCHER_FALLBACK_MODELS)
# First chain entry doubles as the default when no model is selected in chat.
DEFAULT_DISPATCHER_MODEL = DISPATCHER_FALLBACK_MODELS[0]
