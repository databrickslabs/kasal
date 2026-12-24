"""DatabricksRetryLLM builds fallback models through the injected ``fallback_builder``.

The handler used to import ``LLMManager`` to rebuild a fallback model, and the
manager imports the handler back. The builder is now passed in by the manager, so
the handler never imports it. These tests pin the injected path: the builder is
called with the candidate's name and the captured group, its result is cached, and
a handler built without a builder builds no fallback.
"""

import asyncio

from src.services.llm.handlers.databricks_retry_llm import DatabricksRetryLLM
from src.services.llm.handlers.model_fallback import ModelCandidate

FALLBACK_KEY = "databricks-claude-sonnet-4-5"


class _Built:
    """Stands in for a configured fallback model."""


def _candidate():
    return ModelCandidate(FALLBACK_KEY, context_window=2_000_000)


def test_fallback_builder_is_called_with_candidate_and_group_and_cached():
    calls = []
    built = _Built()

    async def builder(name, group_id):
        calls.append((name, group_id))
        return built

    llm = DatabricksRetryLLM(
        model="databricks/databricks-gemini-3-5-flash", fallback_builder=builder
    )
    llm._group_id = "g1"

    first = asyncio.run(llm._abuild_fallback_llm(_candidate()))
    second = asyncio.run(llm._abuild_fallback_llm(_candidate()))

    assert first is built
    assert second is built
    assert calls == [(FALLBACK_KEY, "g1")]  # built once, then served from the cache


def test_no_fallback_is_built_without_a_builder():
    llm = DatabricksRetryLLM(model="databricks/databricks-gemini-3-5-flash")
    llm._group_id = "g1"

    assert asyncio.run(llm._abuild_fallback_llm(_candidate())) is None
    assert FALLBACK_KEY not in llm._fallback_llm_cache


def test_builder_failure_yields_no_fallback_instead_of_raising():
    async def builder(name, group_id):
        raise RuntimeError("endpoint not deployed")

    llm = DatabricksRetryLLM(
        model="databricks/databricks-gemini-3-5-flash", fallback_builder=builder
    )
    llm._group_id = "g1"

    assert asyncio.run(llm._abuild_fallback_llm(_candidate())) is None
