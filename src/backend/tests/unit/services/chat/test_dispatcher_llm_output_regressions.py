"""Regression tests for intent-classifier output the dispatcher mishandled.

Each test drives the dispatcher's own methods, so the file runs unchanged against the
pre-refactor module and shows the failure there.
"""

import logging
from contextlib import nullcontext
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.core.cache import intent_cache
from src.schemas.dispatcher import DispatcherRequest, IntentType
from src.services.chat.dispatcher import DispatcherService


def _service() -> DispatcherService:
    svc = DispatcherService.__new__(DispatcherService)
    svc.template_service = MagicMock()
    svc.template_service.get_template_content = AsyncMock(return_value="PROMPT")
    svc._log_llm_interaction = AsyncMock()
    svc.session = MagicMock()
    return svc


@pytest.fixture(autouse=True)
def _isolated_intent_state(monkeypatch):
    monkeypatch.setattr(DispatcherService, "_intent_failures", {})
    monkeypatch.setattr(DispatcherService, "_concurrency_semaphore", None)
    monkeypatch.setattr(intent_cache, "get", AsyncMock(return_value=None))
    monkeypatch.setattr(intent_cache, "set", AsyncMock(return_value=None))
    with (
        patch("src.services.chat.intent_model_calls._HAS_MLFLOW", False),
        patch(
            "src.services.otel_tracing.generation_scope.generation_step",
            return_value=nullcontext(),
        ),
    ):
        yield


async def _classify_with(content: str) -> dict:
    svc = _service()
    with patch(
        "src.services.chat.intent_model_calls.LLMManager.completion",
        new_callable=AsyncMock,
        return_value=(content, None),
    ):
        return await svc.detect_intent("hello there", "model-a")


@pytest.mark.asyncio
async def test_null_extracted_info_from_the_model_does_not_fail_the_turn():
    """A model that sends ``"extracted_info": null`` used to raise TypeError."""
    result = await _classify_with(
        '{"intent": "generate_agent", "confidence": 0.9, "extracted_info": null}'
    )

    assert result["intent"] == "generate_agent"
    assert "semantic_analysis" in result["extracted_info"]


@pytest.mark.asyncio
async def test_unknown_intent_name_from_the_model_falls_back_to_the_semantic_suggestion():
    """An intent name the router cannot dispatch used to reach the response and raise."""
    result = await _classify_with('{"intent": "bogus_intent", "confidence": 0.9}')

    assert IntentType(result["intent"]) is IntentType.GENERATE_CREW
    assert result["source"] == "llm"


@pytest.mark.asyncio
async def test_id_picks_that_are_enabled_are_not_logged_as_dropped(caplog):
    """Builder ID picks were logged as dropped on every request, though they were kept."""
    svc = _service()
    tool_service = MagicMock()
    tool_service.get_enabled_tools_for_group = AsyncMock(
        return_value=MagicMock(tools=[MagicMock(title="Tool A", id=7)])
    )
    request = DispatcherRequest(message="build a crew", tools=["7"])

    with (
        patch(
            "src.services.tools.tool_service.ToolService",
            return_value=tool_service,
        ),
        caplog.at_level(logging.INFO),
    ):
        effective = await svc._resolve_request_tools(request, MagicMock(), None)

    assert effective == ["Tool A"]
    assert "Dropped non-enabled tools" not in caplog.text


@pytest.mark.asyncio
async def test_a_title_that_is_not_enabled_is_still_logged_as_dropped(caplog):
    svc = _service()
    request = DispatcherRequest(message="build a crew", tools=["Ghost Tool"])

    with caplog.at_level(logging.INFO):
        effective = await svc._resolve_request_tools(
            request, None, [{"title": "Tool A", "description": ""}]
        )

    assert effective == []
    assert "Dropped non-enabled tools from request.tools: ['Ghost Tool']" in caplog.text
