"""Handler and response-factory fixtures for the DatabricksResponsesLLM suites."""

from unittest.mock import MagicMock

import pytest

from .support import DatabricksResponsesLLM


@pytest.fixture
def handler():
    """Create a DatabricksResponsesLLM instance for testing."""
    return DatabricksResponsesLLM(
        model="databricks-gpt-5-3-codex",
        api_key="test-key",
        base_url="https://example.com/serving-endpoints",
        timeout=300,
        max_tokens=128000,
    )


@pytest.fixture
def make_response():
    """Factory for creating mock Responses API responses."""

    def _make(
        output_items=None, output_text="", status="completed", response_id="resp-123"
    ):
        resp = MagicMock()
        resp.id = response_id
        resp.status = status
        resp.output_text = output_text

        if output_items is None:
            resp.output = []
        else:
            items = []
            for item_dict in output_items:
                item = MagicMock()
                item.type = item_dict.get("type", "message")
                item.phase = item_dict.get("phase")
                item.id = item_dict.get("id", "item-1")
                item.name = item_dict.get("name", "")
                item.arguments = item_dict.get("arguments", "{}")
                item.role = item_dict.get("role", "assistant")
                item.content = item_dict.get("content", [])

                # model_dump for serialization
                item.model_dump.return_value = dict(item_dict)

                # Make getattr work for phase
                for k, v in item_dict.items():
                    setattr(item, k, v)

                items.append(item)
            resp.output = items

        return resp

    return _make
