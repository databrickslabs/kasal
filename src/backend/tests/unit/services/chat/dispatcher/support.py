"""Builders shared by the DispatcherService suites."""

from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock


def make_group_context(**overrides):
    defaults = dict(
        primary_group_id="grp-1",
        group_ids=["grp-1"],
        group_email="user@example.com",
        access_token="tok-123",
    )
    defaults.update(overrides)
    return SimpleNamespace(**defaults)


def build(service_class):
    """An instance of ``service_class`` (the DispatcherService under test),
    made without ``__init__``, with every collaborator mocked."""
    svc = service_class.__new__(service_class)
    svc.session = MagicMock()
    svc.log_service = AsyncMock()
    svc.template_service = AsyncMock()
    svc.agent_service = AsyncMock()
    svc.task_service = AsyncMock()
    svc.crew_service = AsyncMock()
    svc.catalog_service = AsyncMock()
    svc.flow_service = AsyncMock()
    return svc


class BareTrace:
    """A trace-like context manager that has no set_inputs/set_outputs."""

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False


INTENT_GENERATE_CREW = {
    "intent": "generate_crew",
    "confidence": 0.9,
    "extracted_info": {},
    "suggested_prompt": "test prompt",
    "suggested_tools": [],
}
