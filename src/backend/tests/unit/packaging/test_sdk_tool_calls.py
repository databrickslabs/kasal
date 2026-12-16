"""A run whose crew has tools and called none of them is not a clean success.

A standalone validator run ended COMPLETED with the agent asking for inputs as
its answer: the tool was configured, never called, and ``tool_errors`` had no
tool answer to read.
"""

from pathlib import Path
from typing import Any

from kasal.sdk.definitions import definition_from_dict
from kasal.sdk.settings import load_settings
from kasal.sdk.tool_calls import NO_TOOL_CALLED, no_tool_call

from tests.unit.packaging.test_sdk_runner import (FakeClient, crew_json,
                                                  execute, write_project)

AGENT_RAN = [
    {"event_type": "crew_started"},
    {"event_type": "agent_execution"},
    {"event_type": "llm_call"},
    {"event_type": "crew_completed"},
]
TOOL_CALLED = [*AGENT_RAN, {"event_type": "tool_usage"}]
VALIDATOR = "Metric View Validator"


def _crew(**tool_configs: Any) -> Any:
    return definition_from_dict(
        crew_json("Validator crew", "crew-v", "91", tool_configs=tool_configs)
    )


def test_a_tool_answer_task_without_a_call_fails():
    crew = _crew(**{VALIDATOR: {"result_as_answer": True}})
    warnings, failure = no_tool_call(crew, [crew], AGENT_RAN)
    assert warnings == []
    assert failure is not None and failure.startswith(NO_TOOL_CALLED)


def test_result_as_answer_given_as_text_counts():
    crew = _crew(**{VALIDATOR: {"result_as_answer": "true"}})
    assert no_tool_call(crew, [crew], AGENT_RAN)[1] is not None


def test_a_crew_with_tools_but_no_tool_answer_only_warns():
    crew = _crew()
    warnings, failure = no_tool_call(crew, [crew], AGENT_RAN)
    assert failure is None
    assert len(warnings) == 1 and warnings[0].startswith(NO_TOOL_CALLED)


def test_a_call_leaves_nothing_to_say():
    crew = _crew(**{VALIDATOR: {"result_as_answer": True}})
    assert no_tool_call(crew, [crew], TOOL_CALLED) == ([], None)


def test_no_evidence_no_verdict():
    crew = _crew(**{VALIDATOR: {"result_as_answer": True}})
    assert no_tool_call(crew, [crew], []) == ([], None)
    assert no_tool_call(crew, [crew], [{"event_type": "crew_started"}]) == ([], None)


def test_a_crew_without_tools_is_not_judged():
    raw = crew_json("Plain crew", "crew-p", "91")
    for node in raw["nodes"]:
        node["data"]["tools"] = []
    crew = definition_from_dict(raw)
    assert no_tool_call(crew, [crew], AGENT_RAN) == ([], None)


def test_a_flow_only_warns():
    crew = _crew(**{VALIDATOR: {"result_as_answer": True}})
    flow = definition_from_dict(
        {
            "id": "flow-1",
            "name": "Flow",
            "nodes": [{"id": "n", "type": "crewNode", "data": {"crewId": "crew-v"}}],
            "edges": [],
            "flow_config": {},
        }
    )
    warnings, failure = no_tool_call(flow, [crew], AGENT_RAN)
    assert failure is None and warnings


class _NoToolCallClient(FakeClient):
    async def traces(self, execution_id: str) -> list[dict[str, Any]]:
        return [dict(trace, job_id=execution_id) for trace in AGENT_RAN]


RUN = (
    "  validate:\n"
    "    definition: crews/validator.json\n"
    "    tool_configs:\n"
    f"      {VALIDATOR}:\n"
    "        result_as_answer: true\n"
)


def test_the_runner_fails_a_tool_answer_run_that_called_no_tool(tmp_path: Path):
    settings = load_settings(
        write_project(
            tmp_path,
            RUN,
            **{"crews/validator.json": crew_json("Validator crew", "crew-v", "91")},
        ),
        env={},
    )
    client = _NoToolCallClient()
    client.results["exec-1"] = "Please provide the yaml_content and measures_json."

    outcomes, events = execute(settings, ["validate"], client)

    assert outcomes[0].status == "FAILED"
    assert NO_TOOL_CALLED in (outcomes[0].error or "")


def test_the_runner_warns_when_a_crew_answers_without_its_tools(tmp_path: Path):
    settings = load_settings(
        write_project(
            tmp_path,
            RUN.replace("        result_as_answer: true\n", "        catalog: main\n"),
            **{"crews/validator.json": crew_json("Validator crew", "crew-v", "91")},
        ),
        env={},
    )
    client = _NoToolCallClient()
    client.results["exec-1"] = "An answer in prose."

    outcomes, events = execute(settings, ["validate"], client)

    assert outcomes[0].status == "COMPLETED"
    assert any(NO_TOOL_CALLED in warning for warning in outcomes[0].warnings)
    assert any(
        event.startswith("warning: validate:") and NO_TOOL_CALLED in event
        for event in events
    )
