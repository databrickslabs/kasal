"""Gateway-only models (``system.ai.*``) start disabled on a fresh install.

Marketplace test 2026-12-21: a glm-5-4 run was answered by gpt-5-5, because the
gateway was off and DatabricksRetryLLM fell back to another model.
"""

from src.seeds.model_configs import DEFAULT_MODELS, _enabled_by_default


class TestGatewayOnlyModelsStartDisabled:
    def test_gateway_only_models_are_off_by_default(self):
        gateway = {
            key: data
            for key, data in DEFAULT_MODELS.items()
            if str(data.get("name", "")).startswith("system.ai.")
        }
        assert "databricks-glm-5-4" in gateway
        assert not any(_enabled_by_default(data) for data in gateway.values())

    def test_other_databricks_models_stay_on(self):
        assert _enabled_by_default(DEFAULT_MODELS["databricks-gpt-5-5"])

    def test_non_databricks_models_stay_off(self):
        assert not _enabled_by_default({"provider": "openai", "name": "gpt-x"})
