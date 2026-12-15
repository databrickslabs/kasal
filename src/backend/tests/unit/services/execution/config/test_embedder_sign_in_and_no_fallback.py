"""The default memory embedder follows the app's sign-in, with no Ollama fallback.

Regression: a run whose LLM calls authenticated (group PAT or DATABRICKS_TOKEN)
still built its embedder through a header-only credential chain that never
tried a PAT, so it fell back to a local Ollama embedder and failed on every
memory lookup. Embeddings now use the same chain as the LLM calls, and when no
Databricks sign-in exists there is no implicit embedder at all.
"""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.services.execution.config.embedder_config_builder import EmbedderConfigBuilder

_GET_AUTH_CONTEXT = "src.utils.databricks_auth.get_auth_context"
_LEGACY_HEADER_CHAIN = "src.utils.databricks_auth.get_databricks_auth_headers"
_API_KEY = "src.services.settings.api_keys.ApiKeysService.get_provider_api_key"
_ENDPOINT = "https://example.databricks.com"


def _crew_kwargs():
    return {
        "agents": ["agent1"],
        "tasks": ["task1"],
        "process": "sequential",
        "verbose": True,
        "memory": True,
    }


def _builder():
    # No agent embedder_config: the builder takes its default Databricks one,
    # which is what the default run does.
    return EmbedderConfigBuilder({"agents": [{"role": "a"}]}, user_token=None)


@pytest.mark.asyncio
async def test_default_embedder_uses_the_llm_credential_chain():
    auth = MagicMock(
        get_headers=MagicMock(return_value={"Authorization": "Bearer pat"})
    )
    builder = _builder()
    with (
        patch(_GET_AUTH_CONTEXT, new_callable=AsyncMock, return_value=auth) as ctx,
        patch(_LEGACY_HEADER_CHAIN, new_callable=AsyncMock) as legacy,
        patch(_API_KEY, new_callable=AsyncMock, return_value=None),
        patch.object(
            builder,
            "_get_databricks_endpoint",
            new_callable=AsyncMock,
            return_value=_ENDPOINT,
        ),
    ):
        _, custom_embedder, embedder_config = await builder.configure_embedder(
            _crew_kwargs()
        )

    ctx.assert_awaited()
    legacy.assert_not_awaited()
    assert custom_embedder is not None
    assert embedder_config["provider"] == "custom"


@pytest.mark.asyncio
async def test_no_databricks_sign_in_gives_no_implicit_embedder():
    builder = _builder()
    with (
        patch(_GET_AUTH_CONTEXT, new_callable=AsyncMock, return_value=None),
        patch(_API_KEY, new_callable=AsyncMock, return_value=None),
    ):
        result, custom_embedder, embedder_config = await builder.configure_embedder(
            _crew_kwargs()
        )

    assert custom_embedder is None
    assert embedder_config is None
    assert "embedder" not in result
    assert result["agents"] == ["agent1"]


@pytest.mark.asyncio
async def test_no_sign_in_does_not_log_a_warning_per_build(caplog):
    """The one warning belongs to CrewMemoryService, which disables memory."""
    builder = _builder()
    with (
        patch(_GET_AUTH_CONTEXT, new_callable=AsyncMock, return_value=None),
        patch(_API_KEY, new_callable=AsyncMock, return_value=None),
        caplog.at_level("WARNING"),
    ):
        await builder.configure_embedder(_crew_kwargs())

    warnings = [r for r in caplog.records if r.levelname == "WARNING"]
    assert not any("embed" in r.getMessage().lower() for r in warnings)
