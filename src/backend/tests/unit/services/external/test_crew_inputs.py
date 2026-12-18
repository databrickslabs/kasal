"""A free-text A2A / MCP request fits the published crew's placeholders, or is refused.

Live test 2026-12-16: a crew whose task reads ``{question}``, published and called
over A2A, failed ~10 s into the run with "Template variable 'question' not found":
the server always sends the message text as ``{"request": text}``.
"""

from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.core.exceptions import BadRequestError
from src.schemas.execution import CrewConfig
from src.services.external.crew_inputs import crew_placeholders, fit_inputs
from src.services.external.identity import ExternalCaller
from src.services.external.invocation import start_run
from src.utils.user_context import GroupContext

AGENTS = {"a": {"role": "Geographer", "goal": "Answer {topic}", "backstory": "x"}}
TASKS = {
    "t": {
        "description": "Answer this in one sentence: {question}",
        "expected_output": "One sentence about {topic}",
    }
}


def test_placeholders_are_read_from_agents_and_tasks_in_order():
    assert crew_placeholders(AGENTS, TASKS) == ["topic", "question"]
    assert crew_placeholders({}, {"t": {"description": 'JSON {"a": 1}'}}) == []


def test_the_request_fills_the_one_open_placeholder():
    assert fit_inputs("geo", {"request": "Capital of France?"}, ["question"]) == {
        "question": "Capital of France?"
    }


def test_a_crew_that_reads_request_keeps_it():
    assert fit_inputs("geo", {"request": "q"}, ["request"]) == {"request": "q"}


def test_named_arguments_pass_through():
    inputs = {"question": "q", "topic": "t"}
    assert fit_inputs("geo", inputs, ["topic", "question"]) == inputs


def test_the_request_fills_what_named_arguments_left_open():
    fitted = fit_inputs("geo", {"topic": "t", "request": "q"}, ["topic", "question"])
    assert fitted == {"topic": "t", "question": "q"}


def test_two_open_placeholders_are_a_clear_400():
    with pytest.raises(BadRequestError) as refused:
        fit_inputs("geo", {"request": "q"}, ["topic", "question"])
    assert refused.value.status_code == 400
    assert "'topic'" in refused.value.detail and "'question'" in refused.value.detail


def test_no_value_at_all_is_refused():
    with pytest.raises(BadRequestError, match="'question'"):
        fit_inputs("geo", {}, ["question"])


def test_a_crew_without_placeholders_runs_on_anything():
    assert fit_inputs("geo", {"request": "q"}, []) == {"request": "q"}


@pytest.mark.asyncio
async def test_start_run_sends_the_text_as_the_crews_input():
    config = CrewConfig(
        agents_yaml={"a": {"role": "r", "goal": "g", "backstory": "b"}},
        tasks_yaml={"t": {"description": "Answer: {question}", "expected_output": "x"}},
        inputs={"request": "Capital of France?"},
        execution_type="crew",
    )
    service = MagicMock()
    service.create_execution = AsyncMock(
        return_value={"execution_id": "run-1", "status": "pending"}
    )
    caller = ExternalCaller(
        group_context=GroupContext(group_ids=["g1"], group_email="a@example.com"),
        protocol="a2a",
        identifier="a@example.com",
    )
    publication = SimpleNamespace(
        entity_type="crew", entity_id="c-1", external_name="geo", group_id="g1"
    )
    with (
        patch(
            "src.services.catalog.crew_run_config.saved_crew_run_config",
            AsyncMock(return_value=config),
        ),
        patch("src.services.execution.service.ExecutionService", return_value=service),
    ):
        await start_run(caller, publication, inputs={"request": "Capital of France?"})
    sent = service.create_execution.await_args.kwargs["config"].inputs
    assert sent["question"] == "Capital of France?"
    assert "request" not in sent
