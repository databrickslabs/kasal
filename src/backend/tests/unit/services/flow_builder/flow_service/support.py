"""Session, flow, schema and group-context builders for the FlowService tests."""

import uuid
from datetime import datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock


def make_session():
    session = AsyncMock()
    session.execute = AsyncMock()
    session.rollback = AsyncMock()
    session.commit = AsyncMock()
    return session


def make_flow(
    flow_id=None,
    name="test",
    group_id="g1",
    crew_id=None,
    nodes=None,
    edges=None,
    flow_config=None,
):
    f = MagicMock()
    f.id = flow_id or uuid.uuid4()
    f.name = name
    f.group_id = group_id
    f.crew_id = crew_id
    f.nodes = nodes or []
    f.edges = edges or []
    f.flow_config = flow_config or {}
    f.updated_at = datetime.utcnow()
    return f


def make_flow_create(**kwargs):
    from src.schemas.flow import FlowCreate

    return FlowCreate(
        name=kwargs.get("name", "My Flow"),
        crew_id=kwargs.get("crew_id", None),
        nodes=kwargs.get("nodes", []),
        edges=kwargs.get("edges", []),
        flow_config=kwargs.get("flow_config", {}),
    )


def make_flow_update(**kwargs):
    from src.schemas.flow import FlowUpdate

    return FlowUpdate(
        name=kwargs.get("name", "Updated"),
        nodes=kwargs.get("nodes", None),
        edges=kwargs.get("edges", None),
        flow_config=kwargs.get("flow_config", None),
    )


def make_group_context(group_ids=None, email="user@example.com"):
    ctx = SimpleNamespace(group_ids=group_ids or ["g1"], group_email=email)
    return ctx
