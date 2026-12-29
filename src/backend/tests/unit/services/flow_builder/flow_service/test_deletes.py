"""FlowService deletes: group-wide deletes, force deletes with executions, and plain deletes."""

import uuid
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.core.exceptions import (
    BadRequestError,
    ForbiddenError,
    KasalError,
    NotFoundError,
)
from src.services.flow_builder.flow_service import FlowService

from .support import make_flow, make_group_context, make_session


@pytest.mark.asyncio
async def test_delete_all_flows_for_group_no_context():
    svc = FlowService(session=make_session())
    # Should return without error
    await svc.delete_all_flows_for_group(None)


@pytest.mark.asyncio
async def test_delete_all_flows_for_group_empty_groups():
    svc = FlowService(session=make_session())
    ctx = SimpleNamespace(group_ids=[])
    await svc.delete_all_flows_for_group(ctx)


@pytest.mark.asyncio
async def test_delete_all_flows_for_group_success():
    session = make_session()
    svc = FlowService(session=session)

    flows = [make_flow(flow_id=uuid.uuid4()), make_flow(flow_id=uuid.uuid4())]
    mock_result = MagicMock()
    mock_scalars = MagicMock()
    mock_scalars.all.return_value = flows
    mock_result.scalars.return_value = mock_scalars
    session.execute = AsyncMock(return_value=mock_result)

    with patch.object(
        svc, "force_delete_flow_with_executions", new_callable=AsyncMock
    ) as mock_delete:
        mock_delete.return_value = True
        ctx = make_group_context(group_ids=["g1"])
        await svc.delete_all_flows_for_group(ctx)
        assert mock_delete.call_count == 2


@pytest.mark.asyncio
async def test_delete_all_flows_for_group_error_swallowed():
    session = make_session()
    svc = FlowService(session=session)

    flows = [make_flow(flow_id=uuid.uuid4())]
    mock_result = MagicMock()
    mock_scalars = MagicMock()
    mock_scalars.all.return_value = flows
    mock_result.scalars.return_value = mock_scalars
    session.execute = AsyncMock(return_value=mock_result)

    with patch.object(
        svc, "force_delete_flow_with_executions", new_callable=AsyncMock
    ) as mock_delete:
        mock_delete.side_effect = RuntimeError("delete failed")
        ctx = make_group_context(group_ids=["g1"])
        # Should not raise
        await svc.delete_all_flows_for_group(ctx)


@pytest.mark.asyncio
async def test_force_delete_flow_not_found():
    session = make_session()
    svc = FlowService(session=session)

    mock_result = MagicMock()
    mock_result.first.return_value = None
    session.execute = AsyncMock(return_value=mock_result)

    flow_id = uuid.uuid4()
    with pytest.raises(NotFoundError):
        await svc.force_delete_flow_with_executions(flow_id)


@pytest.mark.asyncio
async def test_force_delete_flow_with_executions_success():
    session = make_session()
    svc = FlowService(session=session)
    flow_id = uuid.uuid4()

    # Content-aware mock: robust to the number of child-table deletes performed
    # before the executionhistory delete.
    rows = [(1, "job-1"), (2, "job-2")]

    def _execute(query, params=None):
        sql = str(query)
        r = MagicMock()
        r.rowcount = 0
        if "FROM flows" in sql and "SELECT" in sql:
            r.first.return_value = (str(flow_id),)
        elif "FROM executionhistory" in sql and "SELECT" in sql:
            r.fetchall.return_value = rows
        return r

    session.execute = AsyncMock(side_effect=_execute)

    result = await svc.force_delete_flow_with_executions(flow_id)
    assert result is True


@pytest.mark.asyncio
async def test_force_delete_flow_no_executions():
    session = make_session()
    svc = FlowService(session=session)
    flow_id = uuid.uuid4()

    # Content-aware, like the sibling test above: a fixed side_effect LIST breaks
    # the moment the service adds a query (child-table deletes, publication
    # withdrawal), and it fails as a bare StopIteration wrapped in KasalError —
    # which reads like a product bug rather than an out-of-date mock.
    def _execute(query, params=None):
        sql = str(query)
        r = MagicMock()
        r.rowcount = 0
        if "FROM flows" in sql and "SELECT" in sql:
            r.first.return_value = (str(flow_id),)
        elif "FROM executionhistory" in sql and "SELECT" in sql:
            r.fetchall.return_value = []  # No executions
        return r

    session.execute = AsyncMock(side_effect=_execute)

    result = await svc.force_delete_flow_with_executions(flow_id)
    assert result is True


@pytest.mark.asyncio
async def test_force_delete_flow_generic_error():
    session = make_session()
    svc = FlowService(session=session)
    flow_id = uuid.uuid4()

    session.execute = AsyncMock(side_effect=RuntimeError("DB crash"))

    with pytest.raises(KasalError):
        await svc.force_delete_flow_with_executions(flow_id)


@pytest.mark.asyncio
async def test_force_delete_with_group_check_not_found():
    session = make_session()
    svc = FlowService(session=session)

    check_result = MagicMock()
    check_result.first.return_value = None
    session.execute = AsyncMock(return_value=check_result)

    flow_id = uuid.uuid4()
    with pytest.raises(NotFoundError):
        await svc.force_delete_flow_with_executions_with_group_check(
            flow_id, make_group_context()
        )


@pytest.mark.asyncio
async def test_force_delete_with_group_check_forbidden():
    session = make_session()
    svc = FlowService(session=session)
    flow_id = uuid.uuid4()

    check_result = MagicMock()
    check_result.first.return_value = (str(flow_id), "other-group")
    session.execute = AsyncMock(return_value=check_result)

    group_ctx = make_group_context(group_ids=["my-group"])
    with pytest.raises(ForbiddenError):
        await svc.force_delete_flow_with_executions_with_group_check(flow_id, group_ctx)


@pytest.mark.asyncio
async def test_force_delete_with_group_check_success():
    session = make_session()
    svc = FlowService(session=session)
    flow_id = uuid.uuid4()

    # Content-aware mock: robust to the number of child-table deletes performed
    # before the executionhistory delete.
    rows = [(1, "job-1"), (2, "job-2")]

    def _execute(query, params=None):
        sql = str(query)
        r = MagicMock()
        r.rowcount = 0
        if "FROM flows" in sql and "SELECT" in sql:
            r.first.return_value = (str(flow_id), "g1")
        elif "FROM executionhistory" in sql and "SELECT" in sql:
            r.fetchall.return_value = rows
        return r

    session.execute = AsyncMock(side_effect=_execute)

    group_ctx = make_group_context(group_ids=["g1"])
    result = await svc.force_delete_flow_with_executions_with_group_check(
        flow_id, group_ctx
    )
    assert result is True


@pytest.mark.asyncio
async def test_force_delete_with_group_check_generic_error():
    session = make_session()
    svc = FlowService(session=session)
    flow_id = uuid.uuid4()

    session.execute = AsyncMock(side_effect=RuntimeError("crash"))

    with pytest.raises(KasalError):
        await svc.force_delete_flow_with_executions_with_group_check(
            flow_id, make_group_context()
        )


@pytest.mark.asyncio
async def test_delete_flow_not_found():
    svc = FlowService(session=make_session())

    with patch("src.services.flow_builder.flow_service.FlowRepository") as MockRepo:
        mock_repo = AsyncMock()
        mock_repo.get = AsyncMock(return_value=None)
        MockRepo.return_value = mock_repo

        flow_id = uuid.uuid4()
        with pytest.raises(NotFoundError):
            await svc.delete_flow(flow_id)


@pytest.mark.asyncio
async def test_delete_flow_has_executions():
    session = make_session()
    svc = FlowService(session=session)
    flow_id = uuid.uuid4()

    with patch("src.services.flow_builder.flow_service.FlowRepository") as MockRepo:
        mock_repo = AsyncMock()
        flow = make_flow(flow_id=flow_id)
        mock_repo.get = AsyncMock(return_value=flow)
        # The execution count is the REPOSITORY's job now, not a raw session query.
        mock_repo.count_executions = AsyncMock(return_value=3)
        MockRepo.return_value = mock_repo

        with pytest.raises(BadRequestError):
            await svc.delete_flow(flow_id)


@pytest.mark.asyncio
async def test_delete_flow_success():
    session = make_session()
    svc = FlowService(session=session)
    flow_id = uuid.uuid4()

    with patch("src.services.flow_builder.flow_service.FlowRepository") as MockRepo:
        mock_repo = AsyncMock()
        flow = make_flow(flow_id=flow_id)
        mock_repo.get = AsyncMock(return_value=flow)
        mock_repo.delete = AsyncMock()
        # The execution count is the REPOSITORY's job now, not a raw session query.
        mock_repo.count_executions = AsyncMock(return_value=0)
        MockRepo.return_value = mock_repo

        result = await svc.delete_flow(flow_id)
        assert result is True
