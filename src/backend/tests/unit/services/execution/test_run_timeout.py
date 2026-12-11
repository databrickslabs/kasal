"""Whole-run wall-clock limit: the server default, a run's own value, the cap,
and where the value reaches the crew runner, the flow runner and the flow child.
"""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from pydantic import ValidationError

from src.config.settings import Settings
from src.schemas.crew import CrewRunRequest
from src.schemas.execution import CrewConfig
from src.schemas.run_timeout import MAX_RUN_TIMEOUT_SECONDS
from src.services.execution import run_timeout
from src.services.execution.config_adapter import adapt_config
from src.services.execution.run_timeout import (
    adopt_run_timeout,
    flow_crew_kickoff_timeout,
    resolve_run_timeout,
)


@pytest.fixture(autouse=True)
def _reset_child_timeout():
    adopt_run_timeout(None)
    yield
    adopt_run_timeout(None)


def test_server_default_is_one_hour():
    assert Settings.model_fields["KASAL_CREW_RUN_TIMEOUT_SECONDS"].default == 3600.0


def test_absent_value_uses_the_configured_default(monkeypatch):
    monkeypatch.setattr(run_timeout.settings, "KASAL_CREW_RUN_TIMEOUT_SECONDS", 3600.0)
    assert resolve_run_timeout(None) == 3600.0


def test_the_run_own_value_is_used():
    assert resolve_run_timeout(10800) == 10800.0


def test_the_cap_is_the_largest_accepted_value():
    assert MAX_RUN_TIMEOUT_SECONDS == 12 * 3600
    assert resolve_run_timeout(MAX_RUN_TIMEOUT_SECONDS) == float(
        MAX_RUN_TIMEOUT_SECONDS
    )


@pytest.mark.parametrize("bad", [0, -1, MAX_RUN_TIMEOUT_SECONDS + 1, True, 1.5, "3600"])
def test_a_value_outside_the_cap_or_not_a_whole_number_is_refused(bad):
    with pytest.raises(ValueError):
        resolve_run_timeout(bad)


@pytest.mark.parametrize("bad", [0, -5, MAX_RUN_TIMEOUT_SECONDS + 1])
def test_the_request_schema_refuses_a_value_outside_the_cap(bad):
    with pytest.raises(ValidationError):
        CrewRunRequest(run_timeout_seconds=bad)


def test_the_request_schema_accepts_the_cap_and_defaults_to_none():
    assert CrewRunRequest().run_timeout_seconds is None
    assert (
        CrewRunRequest(run_timeout_seconds=MAX_RUN_TIMEOUT_SECONDS).run_timeout_seconds
        == MAX_RUN_TIMEOUT_SECONDS
    )


def test_the_crew_config_carries_the_value_into_the_engine_config():
    engine = adapt_config(CrewConfig(run_timeout_seconds=7200))
    assert engine["run_timeout_seconds"] == 7200
    assert adapt_config(CrewConfig())["run_timeout_seconds"] is None


def test_a_flow_child_without_its_own_value_keeps_the_kickoff_default():
    assert flow_crew_kickoff_timeout() == run_timeout.CREW_KICKOFF_TIMEOUT_SECONDS


def test_a_flow_child_raises_each_crew_kickoff_to_the_run_limit():
    adopt_run_timeout({"run_timeout_seconds": 10800})
    assert flow_crew_kickoff_timeout() == 10800.0


def test_a_run_limit_shorter_than_the_kickoff_default_does_not_lower_it():
    adopt_run_timeout({"run_timeout_seconds": 600})
    assert flow_crew_kickoff_timeout() == run_timeout.CREW_KICKOFF_TIMEOUT_SECONDS


@pytest.mark.asyncio
async def test_the_crew_runner_passes_the_run_value_to_the_subprocess():
    from src.services.agent_builder.execution_runner import run_crew_in_process

    with (
        patch("src.services.execution.status.ExecutionStatusService") as mock_svc,
        patch(
            "src.services.agent_builder.execution_runner.process_crew_executor"
        ) as mock_pce,
        patch("src.services.security.scanner_pipeline.security_scanner"),
        patch(
            "src.services.agent_builder.execution_runner.update_execution_status_with_retry",
            new_callable=AsyncMock,
        ),
    ):
        mock_svc.update_status = AsyncMock()
        mock_pce.run_crew_isolated = AsyncMock(
            return_value={"status": "FAILED", "error": "stopped"}
        )
        await run_crew_in_process(
            execution_id="exec-own-limit",
            config={"group_id": "g1", "run_timeout_seconds": 10800},
            running_jobs={},
        )
        assert mock_pce.run_crew_isolated.call_args.kwargs["timeout"] == 10800.0

        mock_pce.run_crew_isolated.reset_mock()
        await run_crew_in_process(
            execution_id="exec-default-limit",
            config={"group_id": "g1"},
            running_jobs={},
        )
        assert mock_pce.run_crew_isolated.call_args.kwargs["timeout"] == 3600.0


@pytest.mark.asyncio
async def test_the_flow_runner_passes_the_run_value_to_the_subprocess():
    from src.services.flow_builder.flow_execution_runner import run_flow_in_process

    group = MagicMock()
    group.primary_group_id = "g1"
    with (
        patch(
            "src.services.flow_builder.flow_execution_runner.process_flow_executor"
        ) as mock_executor,
        patch(
            "src.services.flow_builder.flow_execution_runner.update_execution_status_with_retry",
            new_callable=AsyncMock,
            return_value=True,
        ),
    ):
        mock_executor.run_flow_isolated = AsyncMock(
            return_value={"status": "FAILED", "error": "stopped"}
        )
        await run_flow_in_process(
            execution_id="exec-flow",
            config={"run_timeout_seconds": 7200, "group_id": "g1"},
            running_jobs={},
            group_context=group,
        )
        assert mock_executor.run_flow_isolated.call_args.kwargs["timeout"] == 7200.0
