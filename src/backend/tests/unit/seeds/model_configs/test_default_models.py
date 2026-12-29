"""Model configs seed: DEFAULT_MODELS data integrity and output ceilings."""

import pytest

from src.seeds.model_configs import DEFAULT_MODELS, MODEL_CONFIGS, REMOVED_MODEL_KEYS


class TestDefaultModelsDataStructure:
    """Test cases for DEFAULT_MODELS data integrity."""

    def test_default_models_is_dict(self):
        """Test that DEFAULT_MODELS is a dictionary."""
        assert isinstance(DEFAULT_MODELS, dict)

    def test_default_models_not_empty(self):
        """Test that DEFAULT_MODELS contains entries."""
        assert len(DEFAULT_MODELS) > 0

    def test_model_configs_alias(self):
        """Test that MODEL_CONFIGS is an alias for DEFAULT_MODELS."""
        assert MODEL_CONFIGS is DEFAULT_MODELS

    @pytest.mark.parametrize(
        "key,provider",
        [
            ("gpt-6-astra", "openai"),
            ("gpt-6-sol", "openai"),
            ("gpt-6-luna", "openai"),
            ("gpt-5.6-sol", "openai"),
            ("gpt-5.6-terra", "openai"),
            ("gpt-5.6-luna", "openai"),
            ("claude-opus-5-5", "anthropic"),
            ("claude-fable-5-1", "anthropic"),
            ("claude-sonnet-5", "anthropic"),
            ("gemini-3.8-flash", "gemini"),
            ("gemini-3.5-flash-lite", "gemini"),
        ],
    )
    def test_current_direct_models_preserve_existing_choices(self, key, provider):
        assert DEFAULT_MODELS[key]["provider"] == provider
        assert DEFAULT_MODELS[key]["name"] == key
        assert key not in REMOVED_MODEL_KEYS

    def test_specific_models_exist(self):
        """Test that the current model keys are present.

        Refreshed 2026-07-25: the OpenAI GPT-4 family was retired by OpenAI on
        2026-10-23 and replaced by GPT-5.6, and deepseek-chat/-reasoner were
        deprecated on 2026-07-24 in favour of the two v4 endpoints.
        """
        assert "gpt-5.6-sol" in DEFAULT_MODELS
        assert "databricks-llama-4-maverick" in DEFAULT_MODELS
        assert "deepseek-v4-flash" in DEFAULT_MODELS
        assert "deepseek-v4-pro" in DEFAULT_MODELS
        assert "databricks-gpt-5-3-codex" in DEFAULT_MODELS

    def test_default_engine_model_is_seeded(self):
        """The model the server falls back to must exist in the catalogue.

        Without this, a default can be repointed at a key that was never seeded
        and every agent without an explicit llm fails at run time.
        """
        from src.utils.model_config import DEFAULT_ENGINE_MODEL

        assert DEFAULT_ENGINE_MODEL == "databricks-gemini-3-8-flash"
        assert DEFAULT_ENGINE_MODEL in DEFAULT_MODELS
        assert DEFAULT_ENGINE_MODEL not in REMOVED_MODEL_KEYS

    def test_new_frontier_models_present(self):
        """The latest Databricks Claude (>4.6) and GPT (>5.3) models are seeded.
        (gpt-5-5 and gpt-5-5-pro are intentionally NOT here — they're
        Responses-API-only for tools, see TestAuditedDatabricksModels.)"""
        for key in (
            "databricks-claude-opus-4-7",
            "databricks-claude-opus-4-8",
            "databricks-gpt-5-4",
            "databricks-gpt-5-4-mini",
            "databricks-gpt-5-4-nano",
        ):
            assert key in DEFAULT_MODELS, f"expected new model {key}"
            assert DEFAULT_MODELS[key]["provider"] == "databricks"

    def test_claude_3_models_removed(self):
        """All Claude 3 models are removed from the catalog and listed for pruning."""
        claude_3 = [k for k in DEFAULT_MODELS if "claude-3" in k]
        assert claude_3 == [], f"Claude 3 models must be removed, found: {claude_3}"
        assert "databricks-claude-3-7-sonnet" not in DEFAULT_MODELS
        # Every removed key must be registered for DB pruning.
        for key in (
            "claude-3-5-sonnet-20241022",
            "claude-3-7-sonnet-20250219",
            "claude-3-opus-20240229",
            "databricks-claude-3-7-sonnet",
        ):
            assert key in REMOVED_MODEL_KEYS

    def test_databricks_gpt_5_3_codex_config(self):
        """Test that databricks-gpt-5-3-codex has correct configuration."""
        config = DEFAULT_MODELS["databricks-gpt-5-3-codex"]
        assert config["provider"] == "databricks"
        assert config["name"] == "databricks-gpt-5-3-codex"
        assert config["context_window"] == 400000
        assert config["max_output_tokens"] == 128000

    def test_databricks_glm_5_2_config(self):
        """system.ai.glm-5-2 is AI Gateway-only: UC-style name, 25k output cap."""
        config = DEFAULT_MODELS["databricks-glm-5-2"]
        assert config["provider"] == "databricks"
        assert config["name"] == "system.ai.glm-5-2"
        assert config["context_window"] == 200000
        assert config["max_output_tokens"] == 25000

    def test_required_fields_present(self):
        """Test that every model has the required fields."""
        required_fields = [
            "name",
            "temperature",
            "provider",
            "context_window",
            "max_output_tokens",
        ]
        for model_key, model_data in DEFAULT_MODELS.items():
            for field in required_fields:
                assert (
                    field in model_data
                ), f"Model '{model_key}' missing required field '{field}'"

    def test_temperature_types(self):
        """Test that temperature values are numeric."""
        for model_key, model_data in DEFAULT_MODELS.items():
            assert isinstance(
                model_data["temperature"], (int, float)
            ), f"Model '{model_key}' has non-numeric temperature"

    def test_temperature_range(self):
        """Test that temperature values are in a reasonable range."""
        for model_key, model_data in DEFAULT_MODELS.items():
            temp = model_data["temperature"]
            assert (
                0.0 <= temp <= 2.0
            ), f"Model '{model_key}' has temperature {temp} outside [0, 2]"

    def test_context_window_type(self):
        """Test that context_window values are integers."""
        for model_key, model_data in DEFAULT_MODELS.items():
            assert isinstance(
                model_data["context_window"], int
            ), f"Model '{model_key}' has non-integer context_window"

    def test_context_window_positive(self):
        """Test that context_window values are positive."""
        for model_key, model_data in DEFAULT_MODELS.items():
            assert (
                model_data["context_window"] > 0
            ), f"Model '{model_key}' has non-positive context_window"

    def test_max_output_tokens_type(self):
        """Test that max_output_tokens values are integers."""
        for model_key, model_data in DEFAULT_MODELS.items():
            assert isinstance(
                model_data["max_output_tokens"], int
            ), f"Model '{model_key}' has non-integer max_output_tokens"

    def test_max_output_tokens_positive(self):
        """Test that max_output_tokens values are positive."""
        for model_key, model_data in DEFAULT_MODELS.items():
            assert (
                model_data["max_output_tokens"] > 0
            ), f"Model '{model_key}' has non-positive max_output_tokens"

    def test_provider_type(self):
        """Test that provider values are strings."""
        for model_key, model_data in DEFAULT_MODELS.items():
            assert isinstance(
                model_data["provider"], str
            ), f"Model '{model_key}' has non-string provider"

    def test_valid_providers(self):
        """Test that all providers are known.

        Derived from the ModelProvider enum rather than a literal set: the
        literal went stale the moment `kimi` was added, failing this test for a
        catalogue that was perfectly valid.
        """
        from src.schemas.model_provider import ModelProvider

        valid_providers = {provider.value for provider in ModelProvider}
        for model_key, model_data in DEFAULT_MODELS.items():
            assert (
                model_data["provider"] in valid_providers
            ), f"Model '{model_key}' has unknown provider '{model_data['provider']}'"

    def test_name_type(self):
        """Test that name values are non-empty strings."""
        for model_key, model_data in DEFAULT_MODELS.items():
            assert isinstance(model_data["name"], str)
            assert len(model_data["name"]) > 0, f"Model '{model_key}' has empty name"

    def test_extended_thinking_field_is_optional_boolean(self):
        """extended_thinking is optional (the Claude 3.7 thinking model was
        removed); when a model declares it, it must be a boolean."""
        for k, v in DEFAULT_MODELS.items():
            if "extended_thinking" in v:
                assert isinstance(
                    v["extended_thinking"], bool
                ), f"Model {k} extended_thinking must be a bool"

    def test_databricks_models_exist(self):
        """Test that Databricks models are present."""
        databricks_models = [
            k for k, v in DEFAULT_MODELS.items() if v["provider"] == "databricks"
        ]
        assert len(databricks_models) > 0

    def test_ollama_models_exist(self):
        """Test that Ollama models are present."""
        ollama_models = [
            k for k, v in DEFAULT_MODELS.items() if v["provider"] == "ollama"
        ]
        assert len(ollama_models) > 0


class TestEveryModelDeclaresAnOutputCeiling:
    """A model with no ceiling can generate until something else stops it.

    Observed on a real run: a model repeating itself produced 197,336 characters
    before `max_tokens` cut it off — and the only thing that ended it WAS that
    ceiling. A model without one has no such backstop; a runaway runs until the
    request timeout, and the tokens are billed either way.

    This ceiling is now the ONLY thing bounding a runaway. A transport-side
    repetition detector briefly stood in front of it and was removed: no mature
    LLM client ships one, and it could only see exact verbatim loops — the
    observed failure drifted (`SOC 394`, `SOC 395`, …) and went straight
    through. So a model shipped without a ceiling has no backstop at all.
    """

    def test_no_model_is_missing_max_output_tokens(self):
        missing = [
            key
            for key, config in MODEL_CONFIGS.items()
            if not config.get("max_output_tokens")
        ]

        assert missing == [], (
            f"These models declare no max_output_tokens: {missing}. "
            "Add one — an unbounded model has no backstop against a runaway "
            "generation."
        )

    def test_every_ceiling_is_a_positive_integer(self):
        bad = {
            key: config.get("max_output_tokens")
            for key, config in MODEL_CONFIGS.items()
            if not isinstance(config.get("max_output_tokens"), int)
            or config["max_output_tokens"] <= 0
        }

        assert bad == {}, f"Non-positive or non-integer ceilings: {bad}"

    def test_a_ceiling_never_exceeds_the_context_window(self):
        # Output cannot exceed what the model can hold. A ceiling above the
        # window is a configuration error that only shows up as a provider
        # rejection mid-run.
        over = {
            key: (config["max_output_tokens"], config["context_window"])
            for key, config in MODEL_CONFIGS.items()
            if config.get("context_window")
            and config.get("max_output_tokens")
            and config["max_output_tokens"] > config["context_window"]
        }

        assert over == {}, f"max_output_tokens exceeds context_window for: {over}"
