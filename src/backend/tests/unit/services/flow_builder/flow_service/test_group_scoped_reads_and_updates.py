"""FlowService group-scoped reads and updates: access checks, duplicate names, nodes and edges."""

import uuid
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.core.exceptions import ConflictError, ForbiddenError, KasalError, NotFoundError
from src.services.flow_builder.flow_service import FlowService

from .support import make_flow, make_flow_update, make_group_context, make_session


@pytest.mark.asyncio
async def test_get_flow_with_group_check_not_found():
    svc = FlowService(session=make_session())

    with patch("src.services.flow_builder.flow_service.FlowRepository") as MockRepo:
        mock_repo = AsyncMock()
        mock_repo.get = AsyncMock(return_value=None)
        MockRepo.return_value = mock_repo

        flow_id = uuid.uuid4()
        with pytest.raises(NotFoundError):
            await svc.get_flow_with_group_check(flow_id, make_group_context())


@pytest.mark.asyncio
async def test_get_flow_with_group_check_forbidden():
    svc = FlowService(session=make_session())

    with patch("src.services.flow_builder.flow_service.FlowRepository") as MockRepo:
        mock_repo = AsyncMock()
        flow = make_flow(group_id="different-group")
        mock_repo.get = AsyncMock(return_value=flow)
        MockRepo.return_value = mock_repo

        group_ctx = make_group_context(group_ids=["my-group"])
        with pytest.raises(ForbiddenError):
            await svc.get_flow_with_group_check(flow.id, group_ctx)


@pytest.mark.asyncio
async def test_get_flow_with_group_check_success():
    svc = FlowService(session=make_session())

    with patch("src.services.flow_builder.flow_service.FlowRepository") as MockRepo:
        mock_repo = AsyncMock()
        flow = make_flow(group_id="g1")
        mock_repo.get = AsyncMock(return_value=flow)
        MockRepo.return_value = mock_repo

        group_ctx = make_group_context(group_ids=["g1"])
        result = await svc.get_flow_with_group_check(flow.id, group_ctx)
        assert result.id == flow.id


@pytest.mark.asyncio
async def test_get_flow_with_group_check_no_group_id_in_flow():
    """Flow has no group_id - should be accessible."""
    svc = FlowService(session=make_session())

    with patch("src.services.flow_builder.flow_service.FlowRepository") as MockRepo:
        mock_repo = AsyncMock()
        flow = make_flow(group_id=None)
        mock_repo.get = AsyncMock(return_value=flow)
        MockRepo.return_value = mock_repo

        group_ctx = make_group_context(group_ids=["g1"])
        result = await svc.get_flow_with_group_check(flow.id, group_ctx)
        assert result is not None


@pytest.mark.asyncio
async def test_get_all_flows_for_group_no_context():
    svc = FlowService(session=make_session())
    result = await svc.get_all_flows_for_group(None)
    assert result == []


@pytest.mark.asyncio
async def test_get_all_flows_for_group_empty_group_ids():
    svc = FlowService(session=make_session())
    ctx = SimpleNamespace(group_ids=[])
    result = await svc.get_all_flows_for_group(ctx)
    assert result == []


@pytest.mark.asyncio
async def test_get_all_flows_for_group_success():
    session = make_session()
    svc = FlowService(session=session)

    flows = [make_flow(group_id="g1"), make_flow(group_id="g2")]
    mock_result = MagicMock()
    mock_scalars = MagicMock()
    mock_scalars.all.return_value = flows
    mock_result.scalars.return_value = mock_scalars
    session.execute = AsyncMock(return_value=mock_result)

    ctx = make_group_context(group_ids=["g1", "g2"])
    result = await svc.get_all_flows_for_group(ctx)
    assert len(result) == 2


@pytest.mark.asyncio
async def test_update_flow_with_group_check_not_found():
    svc = FlowService(session=make_session())

    with patch("src.services.flow_builder.flow_service.FlowRepository") as MockRepo:
        mock_repo = AsyncMock()
        mock_repo.get = AsyncMock(return_value=None)
        MockRepo.return_value = mock_repo

        flow_id = uuid.uuid4()
        with pytest.raises(NotFoundError):
            await svc.update_flow_with_group_check(
                flow_id, make_flow_update(), make_group_context()
            )


@pytest.mark.asyncio
async def test_update_flow_with_group_check_forbidden():
    svc = FlowService(session=make_session())

    with patch("src.services.flow_builder.flow_service.FlowRepository") as MockRepo:
        mock_repo = AsyncMock()
        flow = make_flow(group_id="other-group")
        mock_repo.get = AsyncMock(return_value=flow)
        MockRepo.return_value = mock_repo

        group_ctx = make_group_context(group_ids=["my-group"])
        with pytest.raises(ForbiddenError):
            await svc.update_flow_with_group_check(
                flow.id, make_flow_update(), group_ctx
            )


@pytest.mark.asyncio
async def test_update_flow_with_group_check_duplicate_name():
    svc = FlowService(session=make_session())

    with patch("src.services.flow_builder.flow_service.FlowRepository") as MockRepo:
        mock_repo = AsyncMock()
        flow = make_flow(group_id="g1", name="Old Name")
        duplicate = make_flow(group_id="g1", name="New Name")
        mock_repo.get = AsyncMock(return_value=flow)
        mock_repo.find_by_name_and_group = AsyncMock(return_value=duplicate)
        MockRepo.return_value = mock_repo

        group_ctx = make_group_context(group_ids=["g1"])
        update = make_flow_update(name="New Name")
        with pytest.raises(ConflictError):
            await svc.update_flow_with_group_check(flow.id, update, group_ctx)


@pytest.mark.asyncio
async def test_update_flow_with_group_check_success():
    svc = FlowService(session=make_session())
    flow_id = uuid.uuid4()
    updated_flow = make_flow(flow_id=flow_id, name="Updated", group_id="g1")

    with patch("src.services.flow_builder.flow_service.FlowRepository") as MockRepo:
        mock_repo = AsyncMock()
        existing = make_flow(flow_id=flow_id, name="Old", group_id="g1")
        mock_repo.get = AsyncMock(return_value=existing)
        mock_repo.find_by_name_and_group = AsyncMock(return_value=None)
        mock_repo.update = AsyncMock(return_value=updated_flow)
        MockRepo.return_value = mock_repo

        group_ctx = make_group_context(group_ids=["g1"])
        update = make_flow_update(name="Updated")
        result = await svc.update_flow_with_group_check(flow_id, update, group_ctx)
        assert result.name == "Updated"


@pytest.mark.asyncio
async def test_update_flow_with_nodes_and_edges():
    svc = FlowService(session=make_session())
    flow_id = uuid.uuid4()
    updated_flow = make_flow(flow_id=flow_id)

    with patch("src.services.flow_builder.flow_service.FlowRepository") as MockRepo:
        mock_repo = AsyncMock()
        existing = make_flow(flow_id=flow_id)
        mock_repo.get = AsyncMock(return_value=existing)
        mock_repo.update = AsyncMock(return_value=updated_flow)
        MockRepo.return_value = mock_repo

        from src.schemas.flow import Edge, FlowUpdate, Node

        nodes = [
            Node(
                id="n1",
                type="crewNode",
                position={"x": 0, "y": 0},
                data={"label": "n1"},
            )
        ]
        edges = [Edge(id="e1", source="n1", target="n2")]
        update = FlowUpdate(name="Updated", nodes=nodes, edges=edges)

        result = await svc.update_flow(flow_id, update)
        assert result is not None


@pytest.mark.asyncio
async def test_update_flow_with_flow_config_no_actions():
    svc = FlowService(session=make_session())
    flow_id = uuid.uuid4()
    updated_flow = make_flow(flow_id=flow_id)

    with patch("src.services.flow_builder.flow_service.FlowRepository") as MockRepo:
        mock_repo = AsyncMock()
        existing = make_flow(flow_id=flow_id)
        mock_repo.get = AsyncMock(return_value=existing)
        mock_repo.update = AsyncMock(return_value=updated_flow)
        MockRepo.return_value = mock_repo

        update = make_flow_update(flow_config={"type": "default"})  # no 'actions' key
        result = await svc.update_flow(flow_id, update)
        assert result is not None


@pytest.mark.asyncio
async def test_update_flow_generic_error():
    svc = FlowService(session=make_session())
    flow_id = uuid.uuid4()

    with patch("src.services.flow_builder.flow_service.FlowRepository") as MockRepo:
        mock_repo = AsyncMock()
        existing = make_flow(flow_id=flow_id)
        mock_repo.get = AsyncMock(return_value=existing)
        mock_repo.update = AsyncMock(side_effect=RuntimeError("DB error"))
        MockRepo.return_value = mock_repo

        with pytest.raises(KasalError):
            await svc.update_flow(flow_id, make_flow_update())
