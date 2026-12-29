"""Model configs seed: the dated Databricks and DeepSeek model audits."""

import pytest

from src.seeds.model_configs import DEFAULT_MODELS, REMOVED_MODEL_KEYS


class TestAuditedDatabricksModels:
    """Regression test for the 2026-06-20 Databricks model audit (hello-world run
    through Kasal's own LLM path against a serverless test workspace).
    Locks in which endpoints were removed and which working ones were added."""

    # Endpoints that no longer work and were pruned (removed from DEFAULT_MODELS
    # and registered for DB pruning).
    AUDIT_REMOVED = (
        "databricks-gemini-3-flash",
        "databricks-gemini-3-pro",
        "databricks-gpt-5-1-codex-max",
        "databricks-gpt-5-1-codex-mini",
        "databricks-gemini-2-5-pro",
        "databricks-meta-llama-3-1-405b-instruct",
        # Reasoning model: emits a "thinking" preamble instead of pure JSON, so
        # crew planning fails to parse it. Unsuited to one-shot JSON generation.
        "databricks-qwen35-122b-a10b",
        # GPT-OSS reasoning models fail crew runs.
        "databricks-gpt-oss-120b",
        "databricks-gpt-oss-20b",
    )
    # New workspace endpoints verified working and added.
    AUDIT_ADDED = (
        "databricks-gemini-3-1-flash-lite",
        "databricks-gemini-3-5-flash",
        "databricks-gpt-5-4-mini",
        "databricks-gpt-5-4-nano",
    )
    CURRENT_ADDED = (
        "databricks-claude-fable-5-1",
        "databricks-claude-opus-5-5",
        "databricks-gemini-3-7-flash",
        "databricks-gemini-3-8-flash",
        "databricks-gemini-4-argon",
        "databricks-glm-5-3",
        "databricks-glm-5-3-flash",
        "databricks-gpt-5-5",
        "databricks-gpt-5-5-pro",
        "databricks-gpt-6-astra",
        "databricks-gpt-6-luna",
        "databricks-gpt-6-sol",
        "databricks-grok-4-6",
        "databricks-kimi-k3",
    )

    def test_broken_models_pruned(self):
        """Each broken endpoint is gone from DEFAULT_MODELS and listed for pruning."""
        for key in self.AUDIT_REMOVED:
            assert (
                key not in DEFAULT_MODELS
            ), f"{key} should be removed from DEFAULT_MODELS"
            assert key in REMOVED_MODEL_KEYS, f"{key} must be registered for DB pruning"

    def test_new_working_models_added(self):
        """Each newly-verified working endpoint is seeded as a databricks model."""
        for key in self.AUDIT_ADDED:
            assert key in DEFAULT_MODELS, f"{key} should be added to DEFAULT_MODELS"
            assert DEFAULT_MODELS[key]["provider"] == "databricks"

    def test_current_databricks_chat_models_have_complete_seed_config(self):
        for key in self.CURRENT_ADDED:
            config = DEFAULT_MODELS[key]
            assert config["name"] == key
            assert config["provider"] == "databricks"
            assert config["context_window"] > 0
            assert config["max_output_tokens"] > 0
            assert key not in REMOVED_MODEL_KEYS

    def test_gemini_4_argon_seeded_with_provider_limits(self):
        """Google's gemini-4-argon limits, which Databricks matches."""
        config = DEFAULT_MODELS["databricks-gemini-4-argon"]
        assert config["context_window"] == 1048576
        assert config["max_output_tokens"] == 65536

    def test_gemini_3_1_flash_lite_no_longer_pruned(self):
        """It used to be (wrongly) in REMOVED_MODEL_KEYS; the workspace now serves
        it, so it must be seeded and NOT pruned."""
        assert "databricks-gemini-3-1-flash-lite" in DEFAULT_MODELS
        assert "databricks-gemini-3-1-flash-lite" not in REMOVED_MODEL_KEYS

    def test_claude_fable_5_seeded_and_not_pruned(self):
        """Pruned while Anthropic's 2026-06-12 export-control suspension was in
        force; lifted and re-verified 2026-08-05 (endpoint READY, serves
        completions over mlflow/v1/chat/completions). Being in BOTH lists would
        make the seeder delete it on every startup, so it must be seeded only."""
        assert "databricks-claude-fable-5" in DEFAULT_MODELS
        assert "databricks-claude-fable-5" not in REMOVED_MODEL_KEYS
        assert DEFAULT_MODELS["databricks-claude-fable-5"]["provider"] == "databricks"

    def test_claude_fable_5_temperature_is_dropped_before_the_request(self):
        """Fable 5 400s on `temperature` ("Model global.anthropic.claude-fable-5
        does not support the temperature parameter" — confirmed live). The seed
        still carries a temperature like every other row, so the guard in
        utils.model_config is what keeps it off the wire; assert that holds for
        both the Kasal key and the served name."""
        from src.core.llm.request_params import model_rejects_temperature

        assert model_rejects_temperature("databricks-claude-fable-5") is True
        assert model_rejects_temperature("global.anthropic.claude-fable-5") is True

    def test_claude_opus_5_5_on_databricks_matches_its_direct_api_limits(self):
        """Databricks keeps the provider's limits for Anthropic models, so the
        Databricks row and the direct-API row must agree: 1M in, 128K out."""
        databricks = DEFAULT_MODELS["databricks-claude-opus-5-5"]
        direct = DEFAULT_MODELS["claude-opus-5-5"]
        assert databricks["context_window"] == direct["context_window"] == 1000000
        assert databricks["max_output_tokens"] == direct["max_output_tokens"] == 128000

    @pytest.mark.parametrize("variant", ["astra", "sol", "luna"])
    def test_databricks_gpt6_matches_its_direct_api_limits(self, variant):
        """Databricks publishes no GPT-6 limits, so each Databricks row mirrors
        the direct-OpenAI row — and all three stay consistent with each other."""
        databricks = DEFAULT_MODELS[f"databricks-gpt-6-{variant}"]
        direct = DEFAULT_MODELS[f"gpt-6-{variant}"]
        assert databricks["provider"] == "databricks"
        assert databricks["context_window"] == direct["context_window"] == 1050000
        assert databricks["max_output_tokens"] == direct["max_output_tokens"] == 128000

    def test_codex_model_that_works_via_kasal_kept(self):
        """gpt-5-3-codex 400s on raw /invocations but works through Kasal's
        litellm path, so it stays."""
        assert "databricks-gpt-5-3-codex" in DEFAULT_MODELS

    def test_no_overlap_default_and_removed(self):
        """A key must never be both seeded and pruned."""
        assert set(DEFAULT_MODELS).isdisjoint(REMOVED_MODEL_KEYS)

    def test_qwen3_next_max_tokens_within_endpoint_cap(self):
        """The qwen3-next endpoint caps output at 10000 ('max_tokens cannot
        exceed 10000'); the seed must not exceed it or real runs 400."""
        assert (
            DEFAULT_MODELS["databricks-qwen3-next-80b-a3b-instruct"][
                "max_output_tokens"
            ]
            <= 10000
        )


class TestDeepSeekModels:
    """Direct API models and compatibility aliases, verified September 2026."""

    def test_two_live_models_plus_three_aliases(self):
        models = {
            k: v for k, v in DEFAULT_MODELS.items() if v.get("provider") == "deepseek"
        }
        assert set(models) == {
            "deepseek-flash",
            "deepseek-v4-flash",
            "deepseek-v4-pro",
            "deepseek-v3.1-non-thinking",
            "deepseek-v3.1-thinking",
        }
        assert {v["name"] for v in models.values()} == {
            "deepseek-flash",
            "deepseek-v4-pro",
        }

    def test_context_and_output_match_the_published_limits(self):
        for key in ("deepseek-flash", "deepseek-v4-flash", "deepseek-v4-pro"):
            model = DEFAULT_MODELS[key]
            assert model["context_window"] == 1_000_000, key
            assert model["max_output_tokens"] == 384_000, key
            assert model["extended_thinking"] is True, key

    def test_retired_names_resolve_to_a_live_endpoint(self):
        """Saved agent keys resolve to a currently supported API name."""
        assert DEFAULT_MODELS["deepseek-v4-flash"]["name"] == "deepseek-flash"
        assert DEFAULT_MODELS["deepseek-v3.1-non-thinking"]["name"] == "deepseek-flash"
        assert DEFAULT_MODELS["deepseek-v3.1-thinking"]["name"] == "deepseek-v4-pro"

    def test_deprecated_models_are_pruned_not_merely_dropped(self):
        """Dropping a key from DEFAULT_MODELS leaves it in already-seeded DBs —
        it has to be listed for pruning to leave the model picker."""
        for key in (
            "deepseek-chat",
            "deepseek-reasoner",
            "deepseek-coder-v2",
            "deepseek-v3",
        ):
            assert key not in DEFAULT_MODELS, key
            assert key in REMOVED_MODEL_KEYS, key

    def test_direct_api_supports_current_reasoning_efforts(self):
        from src.core.llm.model_capabilities import model_capability
        from src.core.llm.request_params import model_supports_reasoning_effort

        for key, config in DEFAULT_MODELS.items():
            if config.get("provider") == "deepseek":
                assert model_supports_reasoning_effort(key)
                assert model_capability(key).efforts == ("none", "low", "high", "max")


class TestDecember2026DatabricksModels:
    """The 2026-12-15 audit: Databricks' retired-models policy and supported-models
    page, with every new model probed through the path Kasal calls it on."""

    RETIRED = (
        "databricks-gpt-5",
        "databricks-gpt-5-mini",
        "databricks-gpt-5-nano",
        "databricks-gemini-3-6-flash",
        "databricks-deepseek-v4-flash-0731",
        "databricks-deepseek-v4-pro-0813",
        "databricks-inkling",
        "databricks-kimi-k2-7-code",
    )
    #: Served on /serving-endpoints: the endpoint name is the served name.
    SERVING_ENDPOINTS = {
        "databricks-claude-haiku-5-5": (1000000, 128000),
        "databricks-claude-sonnet-5-5": (1000000, 128000),
        "databricks-gpt-6-1-sol": (1050000, 128000),
        "databricks-gpt-6-1-terra": (1050000, 128000),
        "databricks-grok-4-7": (500000, 128000),
    }
    #: "Available only via Unity Gateway": served by model service name.
    GATEWAY_ONLY = {
        "databricks-claude-fable-5-2": (1000000, 128000),
        "databricks-deepseek-v4-1-flash-1017": (1048576, 384000),
        "databricks-gemini-4-carbon": (1048576, 65536),
        "databricks-gemini-4-hydrogen": (1048576, 65536),
        "databricks-gemini-4-neon": (1048576, 65536),
        "databricks-glm-5-4": (1048576, 262144),
        "databricks-kimi-k3-1-pro": (1048576, 131072),
    }

    def test_retired_models_leave_the_catalogue_and_seeded_databases(self):
        for key in self.RETIRED:
            assert key not in DEFAULT_MODELS
            assert key in REMOVED_MODEL_KEYS

    def test_new_serving_endpoint_models_are_seeded_by_endpoint_name(self):
        for key, (context, output) in self.SERVING_ENDPOINTS.items():
            config = DEFAULT_MODELS[key]
            assert config["name"] == key
            assert config["provider"] == "databricks"
            assert (config["context_window"], config["max_output_tokens"]) == (
                context,
                output,
            )
            assert key not in REMOVED_MODEL_KEYS

    def test_gateway_only_models_are_seeded_by_model_service_name(self):
        for key, (context, output) in self.GATEWAY_ONLY.items():
            config = DEFAULT_MODELS[key]
            assert config["name"] == "system.ai." + key.removeprefix("databricks-")
            assert config["provider"] == "databricks"
            assert (config["context_window"], config["max_output_tokens"]) == (
                context,
                output,
            )
            assert key not in REMOVED_MODEL_KEYS

    def test_deepseek_output_stays_under_the_gateway_cap(self):
        """The gateway refuses DeepSeek's published 384K (393,216): 384,000 is
        the largest max_tokens it accepts."""
        config = DEFAULT_MODELS["databricks-deepseek-v4-1-flash-1017"]
        assert config["max_output_tokens"] == 384000
