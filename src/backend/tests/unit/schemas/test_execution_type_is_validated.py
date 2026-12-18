"""An unknown execution_type is refused, not run as a stub that "completes".

Regression: ``CrewConfig.execution_type`` was free-form. A value that was not
crew/flow/agent fell through to a thread-pool stub that marked the run
COMPLETED with ``{"message": "banana execution completed"}``.
"""

from unittest.mock import AsyncMock, patch

import pytest
from pydantic import ValidationError

from src.core.exceptions import BadRequestError
from src.schemas.execution import CrewConfig
from src.schemas.schedule import ScheduleCreate
from src.services.execution.service import ExecutionService


@pytest.mark.parametrize("value", ["banana", "", "crews", "light"])
def test_unknown_execution_type_is_a_validation_error(value):
    with pytest.raises(ValidationError, match="execution_type"):
        CrewConfig(execution_type=value)


@pytest.mark.parametrize(
    "value, expected",
    [("crew", "crew"), ("Flow", "flow"), (" agent ", "agent"), (None, None)],
)
def test_known_execution_types_are_kept_lower_cased(value, expected):
    assert CrewConfig(execution_type=value).execution_type == expected


def test_a_schedule_cannot_be_saved_with_an_unknown_type():
    with pytest.raises(ValidationError, match="execution_type"):
        ScheduleCreate(
            name="x",
            cron_expression="* * * * *",
            execution_type="banana",
            agents_yaml={"a": {}},
            tasks_yaml={"t": {}},
        )


def test_the_stub_executor_is_gone():
    assert not hasattr(ExecutionService, "_execute_crew")
    assert not hasattr(ExecutionService, "_thread_pool")


@pytest.mark.asyncio
async def test_a_config_built_in_code_with_an_unknown_type_fails_the_run():
    config = CrewConfig.model_construct(execution_type="banana")
    module = "src.services.execution.service"
    with (
        patch(f"{module}.KasalExecutionService"),
        patch(
            f"{module}.ExecutionStatusService.update_status", AsyncMock()
        ) as update_status,
        pytest.raises(BadRequestError),
    ):
        await ExecutionService.run_crew_execution(
            execution_id="exec-banana",
            config=config,
            execution_type="banana",
        )
    assert update_status.await_args.kwargs["status"] == "failed"


def test_the_run_response_says_how_it_was_started():
    from datetime import datetime

    from src.schemas.execution import ExecutionResponse

    response = ExecutionResponse(
        execution_id="e1",
        status="COMPLETED",
        created_at=datetime(2026, 12, 16),
        trigger_type="scheduled",
    )
    assert response.model_dump()["trigger_type"] == "scheduled"
