"""Requests that can only fail are refused with a 4xx before anything is stored.

From the end-to-end API test: an agent with ``max_iter: -5`` was saved, a chat
message with ``session_id: ""`` was stored under no session, ``PUT /ui-config``
accepted ``catalog_type: "nonsense"``, and ``POST /executions`` with no agents or
no tasks answered 200 RUNNING and then went FAILED.

Rows saved before these checks must still READ: the constraints sit on the
write schemas, not on the shared bases the responses use.
"""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from pydantic import ValidationError

from src.core.exceptions import BadRequestError
from src.schemas.agent import Agent, AgentCreate, AgentUpdate
from src.schemas.chat_history import SaveMessageRequest
from src.schemas.execution import CrewConfig
from src.schemas.ui_config import UIConfigResponse, UIConfigUpdate
from src.services.execution.service import ExecutionService


@pytest.mark.parametrize("value", [-5, 0])
def test_agent_max_iter_must_be_positive(value):
    with pytest.raises(ValidationError, match="max_iter"):
        AgentCreate(role="r", goal="g", backstory="b", max_iter=value)
    with pytest.raises(ValidationError, match="max_iter"):
        AgentUpdate(max_iter=value)


def test_agent_max_iter_defaults_and_partial_updates_still_work():
    assert AgentCreate(role="r", goal="g", backstory="b").max_iter == 25
    assert AgentUpdate(name="x").max_iter is None


def test_an_old_agent_row_with_a_bad_max_iter_still_reads():
    agent = Agent.model_validate(
        {
            "id": "a1",
            "role": "r",
            "goal": "g",
            "backstory": "b",
            "max_iter": -5,
            "created_at": "2026-12-16T00:00:00",
            "updated_at": "2026-12-16T00:00:00",
        }
    )
    assert agent.max_iter == -5


@pytest.mark.parametrize("session_id", ["", "   "])
def test_chat_message_needs_a_session(session_id):
    with pytest.raises(ValidationError, match="session_id"):
        SaveMessageRequest(session_id=session_id, message_type="user", content="x")


def test_ui_config_catalog_type_is_one_the_composer_knows():
    with pytest.raises(ValidationError, match="catalog_type"):
        UIConfigUpdate(catalog_type="nonsense")
    assert UIConfigUpdate(catalog_type="Select").catalog_type == "select"
    # A stored row from before the check still reads.
    assert UIConfigResponse(catalog_type="nonsense").catalog_type == "nonsense"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "agents, tasks",
    [({}, {}), ({"a": {"role": "r", "goal": "g", "backstory": "b"}}, {})],
)
async def test_a_crew_run_with_no_agent_or_no_task_is_refused(agents, tasks):
    service = ExecutionService(session=MagicMock())
    config = CrewConfig(agents_yaml=agents, tasks_yaml=tasks, execution_type="crew")
    with (
        patch("src.services.execution.config.run_freeze.freeze", AsyncMock()),
        patch(
            "src.services.execution.run_launch.run_name_model",
            AsyncMock(return_value="m"),
        ),
        patch(
            "src.services.execution.status.ExecutionStatusService.create_execution",
            AsyncMock(return_value=True),
        ) as create_row,
        pytest.raises(BadRequestError, match="agent and one task"),
    ):
        await service.create_execution(config)
    create_row.assert_not_awaited()
