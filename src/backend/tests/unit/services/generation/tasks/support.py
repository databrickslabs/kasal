"""Builders shared by the TaskGenerationService tests."""

import json
from unittest.mock import AsyncMock, MagicMock

from src.services.generation.tasks import TaskGenerationService
from src.utils.user_context import GroupContext


def make_group_context(**overrides):
    defaults = dict(
        group_ids=["grp1"],
        group_email="user@example.com",
        email_domain="example.com",
    )
    defaults.update(overrides)
    return GroupContext(**defaults)


def valid_task_json(**overrides):
    base = {
        "name": "Research Task",
        "description": "Research the topic thoroughly",
        "expected_output": "A detailed report",
    }
    base.update(overrides)
    return json.dumps(base)


class GenerateTaskBase:
    """Shared service builder for the generate_task tests."""

    def _build_service(self):
        session = MagicMock()
        svc = TaskGenerationService(session)
        svc.log_service = MagicMock()
        svc.log_service.create_log = AsyncMock()
        return svc
