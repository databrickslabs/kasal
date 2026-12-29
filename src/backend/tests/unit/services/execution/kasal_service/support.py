"""Builders shared by the KasalExecutionService suites: a workspace context and crew configs."""

from unittest.mock import MagicMock

from src.schemas.execution import CrewConfig
from src.utils.user_context import GroupContext

#: Every run has a workspace; one without is refused before it starts.
CTX = GroupContext(group_ids=["g1"])


def make_config(**kwargs):
    # Build only valid CrewConfig fields
    config_kwargs = {
        "model": kwargs.get("model", "gpt-4"),
        "inputs": kwargs.get("inputs", {}),
        "planning": kwargs.get("planning", False),
    }
    # agents_yaml and tasks_yaml are Dict fields with default {}
    if "agents_yaml" in kwargs and kwargs["agents_yaml"] is not None:
        config_kwargs["agents_yaml"] = kwargs["agents_yaml"]
    if "tasks_yaml" in kwargs and kwargs["tasks_yaml"] is not None:
        config_kwargs["tasks_yaml"] = kwargs["tasks_yaml"]
    return CrewConfig(**config_kwargs)


def make_group_context(group_ids=None):
    ctx = MagicMock(spec=GroupContext)
    ctx.group_ids = group_ids or ["g1"]
    ctx.primary_group_id = (group_ids or ["g1"])[0]
    ctx.access_token = None
    return ctx
