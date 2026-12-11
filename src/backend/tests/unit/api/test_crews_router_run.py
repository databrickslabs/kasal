"""``POST /crews/{crew_id}/run``: the HTTP boundary of running a saved crew."""

from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from src.api.crews_router import get_saved_crew_run_service
from src.api.crews_router import router as crews_router
from src.core.exceptions import BadRequestError, NotFoundError
from src.db.database_router import get_smart_db_session
from src.dependencies.providers import get_group_context
from src.utils.user_context import GroupContext
from tests.unit.api.conftest import register_exception_handlers

CREATED = {"execution_id": "run-1", "status": "RUNNING", "run_name": "Saved crew"}


def _context(role: str | None) -> GroupContext:
    return GroupContext(
        group_ids=["g1"],
        group_email="u@x",
        email_domain="example.com",
        user_role=role,
        access_token="caller-token",
    )


def _client(service: AsyncMock, role: str | None = "editor") -> TestClient:
    app = FastAPI()
    app.include_router(crews_router)
    register_exception_handlers(app)

    async def override_group_context() -> GroupContext:
        return _context(role)

    async def override_session() -> AsyncMock:
        return AsyncMock()

    app.dependency_overrides[get_group_context] = override_group_context
    app.dependency_overrides[get_smart_db_session] = override_session
    app.dependency_overrides[get_saved_crew_run_service] = lambda: service
    return TestClient(app, raise_server_exceptions=False)


def _service(**kwargs: object) -> AsyncMock:
    service = AsyncMock()
    service.start = AsyncMock(**kwargs)
    return service


def test_run_returns_the_execution_handle():
    service = _service(return_value=CREATED)
    crew_id = uuid4()

    response = _client(service).post(
        f"/crews/{crew_id}/run",
        json={"inputs": {"topic": "sales"}, "model": "model-a"},
    )

    assert response.status_code == 200
    body = response.json()
    assert body["execution_id"] == "run-1"
    assert body["status"] == "RUNNING"
    assert body["run_name"] == "Saved crew"

    args, kwargs = service.start.await_args
    assert args[0] == crew_id
    assert kwargs["inputs"] == {"topic": "sales"}
    assert kwargs["model"] == "model-a"
    assert kwargs["background_tasks"] is not None


def test_run_passes_the_callers_context_and_token():
    """The run acts as the caller: the same context POST /executions passes."""
    service = _service(return_value=CREATED)

    _client(service, role="operator").post(f"/crews/{uuid4()}/run", json={})

    context = service.start.await_args.args[1]
    assert context.group_ids == ["g1"]
    assert context.access_token == "caller-token"


def test_run_without_a_body_uses_empty_inputs_and_no_model():
    service = _service(return_value=CREATED)

    response = _client(service).post(f"/crews/{uuid4()}/run")

    assert response.status_code == 200
    kwargs = service.start.await_args.kwargs
    assert kwargs["inputs"] == {}
    assert kwargs["model"] is None


@pytest.mark.parametrize("role", ["admin", "editor", "operator"])
def test_roles_that_may_run(role: str):
    service = _service(return_value=CREATED)
    assert (
        _client(service, role).post(f"/crews/{uuid4()}/run", json={}).status_code == 200
    )


def test_a_plain_user_may_not_run_and_nothing_is_started():
    service = _service(return_value=CREATED)

    response = _client(service, role="user").post(f"/crews/{uuid4()}/run", json={})

    assert response.status_code == 403
    service.start.assert_not_awaited()


def test_unknown_crew_is_404():
    service = _service(side_effect=NotFoundError("Crew not found"))

    response = _client(service).post(f"/crews/{uuid4()}/run", json={})

    assert response.status_code == 404
    assert response.json()["detail"] == "Crew not found"


def test_a_crew_with_nothing_to_run_is_400():
    service = _service(
        side_effect=BadRequestError("Crew 'C' cannot be run: it has no tasks.")
    )

    response = _client(service).post(f"/crews/{uuid4()}/run", json={})

    assert response.status_code == 400
    assert "no tasks" in response.json()["detail"]


def test_a_crew_id_that_is_not_a_uuid_is_rejected():
    service = _service(return_value=CREATED)

    response = _client(service).post("/crews/not-a-uuid/run", json={})

    assert response.status_code == 422
    service.start.assert_not_awaited()


def test_inputs_must_be_an_object():
    service = _service(return_value=CREATED)

    response = _client(service).post(f"/crews/{uuid4()}/run", json={"inputs": "x"})

    assert response.status_code == 422
    service.start.assert_not_awaited()


def test_a_member_without_a_role_may_not_run():
    service = _service(return_value=CREATED)

    response = _client(service, role=None).post(f"/crews/{uuid4()}/run", json={})

    assert response.status_code == 403
    service.start.assert_not_awaited()


@pytest.mark.parametrize(
    "body",
    [
        {"input": {"topic": "sales"}},  # a misspelt `inputs`
        {"inputs": {}, "harness": "crewai"},
        {"agents_yaml": {}},
    ],
)
def test_an_unknown_body_key_is_rejected_and_nothing_starts(body: dict):
    service = _service(return_value=CREATED)

    response = _client(service).post(f"/crews/{uuid4()}/run", json=body)

    assert response.status_code == 422
    service.start.assert_not_awaited()


def test_a_refused_crew_setting_is_400_with_the_services_message():
    message = (
        "These inputs are engine settings, not values for the crew's "
        "placeholders, and cannot be sent with a run: process."
    )
    service = _service(side_effect=BadRequestError(message))

    response = _client(service).post(
        f"/crews/{uuid4()}/run", json={"inputs": {"process": "hierarchical"}}
    )

    assert response.status_code == 400
    assert response.json()["detail"] == message
