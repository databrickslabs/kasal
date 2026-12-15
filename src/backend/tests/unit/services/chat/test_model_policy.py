"""The intent-classification fallback chain only names models Kasal seeds."""

from src.seeds.model_configs import DEFAULT_MODELS, REMOVED_MODEL_KEYS
from src.services.chat.model_policy import CATALOGUE_FALLBACK_MODELS


def test_every_fallback_model_is_seeded_and_not_retired():
    """A retired endpoint here fails every intent classification that reaches
    it (databricks-gpt-5-nano stayed in this chain after 2026-12-11)."""
    for model in CATALOGUE_FALLBACK_MODELS:
        assert model in DEFAULT_MODELS, model
        assert model not in REMOVED_MODEL_KEYS, model


def test_the_chain_spans_providers():
    """Spread across providers so one outage cannot empty the chain."""
    families = {model.split("-")[1] for model in CATALOGUE_FALLBACK_MODELS}
    assert len(families) == len(CATALOGUE_FALLBACK_MODELS)
