"""``POST /executions`` checks the caller's role, for every kind of run.

Admins, editors and operators may all start a run: executing is what every role
of the three-tier model has (``utils/permissions.py``; operators "execute and
monitor"), and it holds for a chat turn (``agent``), a crew and a flow alike. A
caller with no resolved role is refused before anything is created.
"""

from unittest.mock import AsyncMock

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from src.api.executions_router import get_execution_service
from src.api.executions_router import router as executions_router
from src.db.database_router import get_smart_db_session
from src.dependencies.providers import get_group_context
from src.utils.user_context import GroupContext
from tests.unit.api.conftest import register_exception_handlers

CREATED = {"execution_id": "run-1", "status": "RUNNING", "run_name": "A run"}
BODIES = {
    "agent": {
        "execution_type": "agent",
        "agents_yaml": {"assistant": {"role": "Assistant"}},
        "tasks_yaml": {"answer": {"description": "Answer", "agent": "assistant"}},
    },
    "crew": {
        "execution_type": "crew",
        "agents_yaml": {"analyst": {"role": "Analyst"}},
        "tasks_yaml": {"report": {"description": "Report", "agent": "analyst"}},
    },
    "flow": {
        "execution_type": "flow",
        "agents_yaml": {},
        "tasks_yaml": {},
        "nodes": [{"id": "n1"}],
        "edges": [],
    },
}


def _client(service: AsyncMock, role: str | None) -> TestClient:
    app = FastAPI()
    app.include_router(executions_router)
    register_exception_handlers(app)

    async def override_group_context() -> GroupContext:
        return GroupContext(
            group_ids=["g1"],
            group_email="u@example.com",
            email_domain="example.com",
            user_role=role,
        )

    async def override_session() -> AsyncMock:
        return AsyncMock()

    app.dependency_overrides[get_group_context] = override_group_context
    app.dependency_overrides[get_smart_db_session] = override_session
    app.dependency_overrides[get_execution_service] = lambda: service
    return TestClient(app, raise_server_exceptions=False)


def _service() -> AsyncMock:
    service = AsyncMock()
    service.create_execution = AsyncMock(return_value=CREATED)
    return service


@pytest.mark.parametrize("execution_type", sorted(BODIES))
@pytest.mark.parametrize("role", ["admin", "editor", "operator", "Operator"])
def test_every_role_may_start_every_kind_of_run(role, execution_type):
    service = _service()

    response = _client(service, role).post("/executions", json=BODIES[execution_type])

    assert response.status_code == 200, response.text
    assert response.json()["execution_id"] == "run-1"
    service.create_execution.assert_awaited_once()


@pytest.mark.parametrize("execution_type", sorted(BODIES))
@pytest.mark.parametrize("role", [None, "", "viewer"])
def test_a_caller_without_one_of_the_roles_starts_nothing(role, execution_type):
    service = _service()

    response = _client(service, role).post("/executions", json=BODIES[execution_type])

    assert response.status_code == 403
    assert response.json() == {
        "detail": "Only admins, editors and operators can start a run"
    }
    service.create_execution.assert_not_awaited()
