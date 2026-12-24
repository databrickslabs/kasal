"""RunRecordService: the execution_history accessors, the run registry, and the
write path that takes its harness from the caller.

The record leaf must stay importable without the launcher, so these tests pin
the three things other code relies on: the registry is one dict shared with
ExecutionService, a row is written with the harness it was given, and the
launch-side wrapper decides the harness before it writes.
"""

import uuid
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.services.execution.run_records import RunRecordService
from src.services.execution.service import ExecutionService


def test_the_registry_is_one_dict_shared_with_execution_service():
    assert ExecutionService.executions is RunRecordService.executions


def test_create_execution_id_is_a_uuid_string():
    job_id = RunRecordService.create_execution_id()
    assert str(uuid.UUID(job_id)) == job_id


def test_registry_helpers_round_trip_through_the_shared_dict():
    job_id = "run-records-roundtrip"
    try:
        RunRecordService.add_execution_to_memory(job_id, "RUNNING", "r")
        assert RunRecordService.get_execution(job_id)["status"] == "RUNNING"
        assert ExecutionService.get_execution(job_id)["run_name"] == "r"
    finally:
        RunRecordService.executions.pop(job_id, None)


def test_accessors_refuse_to_run_without_a_session():
    with pytest.raises(ValueError, match="requires a session"):
        RunRecordService()._require_session("get_run_by_job_id")


async def test_insert_run_record_writes_the_harness_it_was_given():
    repo = MagicMock()
    repo.insert = AsyncMock(side_effect=lambda run, commit: run)
    with patch(
        "src.repositories.execution_history_repository.ExecutionHistoryRepository",
        return_value=repo,
    ):
        run = await RunRecordService.insert_run_record(
            MagicMock(),
            job_id="job-harness",
            run_name="r",
            inputs={},
            execution_type="crew",
            harness="crewai",
        )
    assert run.harness == "crewai"
    assert run.job_id == "job-harness"


async def test_the_launch_wrapper_decides_the_harness_then_writes():
    with (
        patch(
            "src.services.execution.harness_choice.resolve_run_harness",
            new=AsyncMock(return_value=MagicMock(value="kasal")),
        ),
        patch.object(
            RunRecordService, "insert_run_record", new=AsyncMock(return_value="row")
        ) as insert,
    ):
        result = await ExecutionService.create_run_record(
            MagicMock(), job_id="j", run_name="r", inputs={}, execution_type="flow"
        )
    assert result == "row"
    assert insert.await_args.kwargs["harness"] == "kasal"
