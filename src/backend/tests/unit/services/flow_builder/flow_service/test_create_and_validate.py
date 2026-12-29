"""FlowService flow creation and flow-data validation: listeners, actions, crews and names."""

import uuid
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.core.exceptions import BadRequestError, ConflictError, KasalError
from src.services.flow_builder.flow_service import FlowService

from .support import make_flow, make_flow_create, make_group_context, make_session


@pytest.mark.asyncio
async def test_create_flow_with_group_invalid_listener():
    svc = FlowService(session=make_session())
    group_ctx = make_group_context()

    with patch("src.services.flow_builder.flow_service.FlowRepository") as MockRepo:
        mock_repo = AsyncMock()
        mock_repo.find_by_name_and_group = AsyncMock(return_value=None)
        MockRepo.return_value = mock_repo

        flow_in = make_flow_create(flow_config={"listeners": ["not_a_dict"]})
        with pytest.raises(BadRequestError):
            await svc.create_flow_with_group(flow_in, group_ctx)


@pytest.mark.asyncio
async def test_create_flow_with_group_invalid_action():
    svc = FlowService(session=make_session())
    group_ctx = make_group_context()

    with patch("src.services.flow_builder.flow_service.FlowRepository") as MockRepo:
        mock_repo = AsyncMock()
        mock_repo.find_by_name_and_group = AsyncMock(return_value=None)
        MockRepo.return_value = mock_repo

        flow_in = make_flow_create(flow_config={"actions": ["not_a_dict"]})
        with pytest.raises(BadRequestError):
            await svc.create_flow_with_group(flow_in, group_ctx)


@pytest.mark.asyncio
async def test_create_flow_with_group_duplicate_name():
    svc = FlowService(session=make_session())
    group_ctx = make_group_context()

    with patch("src.services.flow_builder.flow_service.FlowRepository") as MockRepo:
        mock_repo = AsyncMock()
        existing = make_flow(name="My Flow")
        mock_repo.find_by_name_and_group = AsyncMock(return_value=existing)
        MockRepo.return_value = mock_repo

        flow_in = make_flow_create(name="My Flow")
        with pytest.raises(ConflictError):
            await svc.create_flow_with_group(flow_in, group_ctx)


@pytest.mark.asyncio
async def test_create_flow_with_group_crew_not_found():
    svc = FlowService(session=make_session())
    group_ctx = make_group_context()

    # Crews are CrewService's domain — flow_service goes through the SERVICE, so
    # patch that, not CrewRepository. Patching the repository at its definition
    # site only worked while catalog.crews had not been imported yet: that module
    # binds CrewRepository at import time, so once anything else in the suite
    # imported it first the patch missed, a real repository was built on the mock
    # session, and result.scalars() came back a coroutine.
    mock_crew_service = AsyncMock()
    mock_crew_service.get_by_group = AsyncMock(return_value=None)

    with patch("src.services.flow_builder.flow_service.FlowRepository") as MockFlowRepo:
        flow_repo = AsyncMock()
        flow_repo.find_by_name_and_group = AsyncMock(return_value=None)
        flow_repo.create = AsyncMock(return_value=make_flow())
        MockFlowRepo.return_value = flow_repo

        with patch(
            "src.services.catalog.crews.CrewService", return_value=mock_crew_service
        ):
            flow_in = make_flow_create(crew_id=str(uuid.uuid4()))
            result = await svc.create_flow_with_group(flow_in, group_ctx)

    assert result is not None
    mock_crew_service.get_by_group.assert_awaited_once()


@pytest.mark.asyncio
async def test_create_flow_with_group_crew_found():
    svc = FlowService(session=make_session())
    group_ctx = make_group_context()
    crew_id = str(uuid.uuid4())

    # See the note above: patch the SERVICE flow_service calls, not the repository.
    mock_crew = MagicMock()
    mock_crew_service = AsyncMock()
    mock_crew_service.get_by_group = AsyncMock(return_value=mock_crew)

    with patch("src.services.flow_builder.flow_service.FlowRepository") as MockFlowRepo:
        flow_repo = AsyncMock()
        flow_repo.find_by_name_and_group = AsyncMock(return_value=None)
        flow_repo.create = AsyncMock(return_value=make_flow(crew_id=crew_id))
        MockFlowRepo.return_value = flow_repo

        with patch(
            "src.services.catalog.crews.CrewService", return_value=mock_crew_service
        ):
            flow_in = make_flow_create(crew_id=crew_id)
            result = await svc.create_flow_with_group(flow_in, group_ctx)

    assert result is not None
    # FlowCreate coerces crew_id to a UUID, so that is what reaches the service,
    # with the caller's context: the crew must be in the flow's workspace.
    mock_crew_service.get_by_group.assert_awaited_once_with(
        uuid.UUID(crew_id), group_ctx
    )


@pytest.mark.asyncio
async def test_create_flow_with_group_no_group_context():
    svc = FlowService(session=make_session())

    with patch("src.services.flow_builder.flow_service.FlowRepository") as MockFlowRepo:
        flow_repo = AsyncMock()
        flow_repo.create = AsyncMock(return_value=make_flow())
        MockFlowRepo.return_value = flow_repo

        flow_in = make_flow_create()
        result = await svc.create_flow_with_group(flow_in, None)
        assert result is not None


@pytest.mark.asyncio
async def test_create_flow_with_group_generic_exception():
    svc = FlowService(session=make_session())
    group_ctx = make_group_context()

    with patch("src.services.flow_builder.flow_service.FlowRepository") as MockFlowRepo:
        flow_repo = AsyncMock()
        flow_repo.find_by_name_and_group = AsyncMock(return_value=None)
        flow_repo.create = AsyncMock(side_effect=RuntimeError("DB crash"))
        MockFlowRepo.return_value = flow_repo

        flow_in = make_flow_create()
        with pytest.raises(KasalError):
            await svc.create_flow_with_group(flow_in, group_ctx)


@pytest.mark.asyncio
async def test_create_flow_invalid_listener():
    svc = FlowService(session=make_session())
    flow_in = make_flow_create(flow_config={"listeners": ["not_a_dict"]})

    with pytest.raises(BadRequestError):
        await svc.create_flow(flow_in)


@pytest.mark.asyncio
async def test_create_flow_listener_missing_required_fields():
    svc = FlowService(session=make_session())
    flow_in = make_flow_create(flow_config={"listeners": [{"name": "only-name"}]})

    with pytest.raises(BadRequestError):
        await svc.create_flow(flow_in)


@pytest.mark.asyncio
async def test_create_flow_invalid_action():
    svc = FlowService(session=make_session())
    flow_in = make_flow_create(flow_config={"actions": [42]})

    with pytest.raises(BadRequestError):
        await svc.create_flow(flow_in)


@pytest.mark.asyncio
async def test_create_flow_action_missing_required_fields():
    svc = FlowService(session=make_session())
    flow_in = make_flow_create(flow_config={"actions": [{"crewId": "only-crew"}]})

    with pytest.raises(BadRequestError):
        await svc.create_flow(flow_in)


@pytest.mark.asyncio
async def test_validate_flow_data_error():
    svc = FlowService(session=make_session())

    # Pass a bad object that will fail model_dump
    bad_flow_in = MagicMock()
    bad_flow_in.model_dump = MagicMock(side_effect=RuntimeError("cannot dump"))

    result = await svc.validate_flow_data(bad_flow_in)
    assert result["status"] == "error"
    assert "Validation failed" in result["message"]
