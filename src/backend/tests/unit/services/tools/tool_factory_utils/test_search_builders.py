"""The Perplexity and Serper keyword arguments."""

from src.services.tools.tool_factory_utils.search_builders import (
    map_serper_endpoint,
    perplexity_kwargs,
    serper_kwargs,
)


class TestPerplexityKwargs:
    def test_the_key_replaces_perplexity_api_key(self):
        kwargs = perplexity_kwargs({"perplexity_api_key": "old", "n": 3}, "k", True)
        assert kwargs == {"api_key": "k", "n": 3, "result_as_answer": True}

    def test_without_a_key_the_config_is_kept(self):
        kwargs = perplexity_kwargs({"perplexity_api_key": "old"}, None, False)
        assert kwargs == {"perplexity_api_key": "old", "result_as_answer": False}

    def test_the_config_is_not_mutated(self):
        config = {"perplexity_api_key": "old"}
        perplexity_kwargs(config, "k", False)
        assert config == {"perplexity_api_key": "old"}


class TestMapSerperEndpoint:
    def test_news_becomes_the_search_type(self):
        config = {"endpoint_type": "news"}
        map_serper_endpoint(config)
        assert config["search_type"] == "news"

    def test_an_unsupported_type_is_a_search(self):
        config = {"endpoint_type": "images"}
        map_serper_endpoint(config)
        assert config["search_type"] == "search"

    def test_an_explicit_search_type_wins(self):
        config = {"endpoint_type": "news", "search_type": "search"}
        map_serper_endpoint(config)
        assert config["search_type"] == "search"


def test_serper_kwargs_drop_the_ui_fields():
    config = {
        "endpoint_type": "news",
        "search_url": "https://example.com",
        "serper_api_key": "old",
        "search_type": "news",
    }
    kwargs = serper_kwargs(config, "k", True)
    assert kwargs == {"search_type": "news", "api_key": "k", "result_as_answer": True}
