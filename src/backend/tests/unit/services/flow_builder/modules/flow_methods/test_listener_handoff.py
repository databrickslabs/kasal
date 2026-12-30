"""The task descriptions and inputs a listener crew really starts with."""

from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.services.flow_builder.modules.flow_methods import FlowMethodFactory
from tests.unit.helpers.harness_double import patch_build

from .support import make_create_callbacks, make_flow_instance

METHODS = "src.services.flow_builder.modules.flow_methods"
RESEARCH = "A finding about the market. " * 400


def _task(description, tools=()):
    agent = MagicMock(role="Writer", tools=list(tools), reasoning=False)
    agent._kasal_memory_disabled = False
    return SimpleNamespace(
        agent=agent, description=description, tools=[], context=[], output=None
    )


async def _run(tasks, *results, condition_type="NONE", state=None):
    """Run a listener on ``results``; the (tasks, inputs) its crew got."""
    method = FlowMethodFactory.create_listener_method(
        method_name="listener_0",
        listener_tasks=tasks,
        method_condition="starting_point_0",
        condition_type=condition_type,
        callbacks={"job_id": "job"},
        group_context=None,
        create_execution_callbacks=make_create_callbacks(),
    )
    kickoff = AsyncMock(return_value="done")
    with (
        patch_build(METHODS, "crew") as crew,
        patch(f"{METHODS}.kickoff_flow_crew", kickoff),
    ):
        await method._meth(make_flow_instance(state), *results)
    return crew.call_args.kwargs["tasks"], kickoff.call_args.args[1]


@pytest.mark.asyncio
async def test_a_long_output_reaches_the_next_crew():
    tasks, _ = await _run([_task("Write the report.")], SimpleNamespace(raw=RESEARCH))

    assert tasks[0].description.startswith("Write the report.")
    assert RESEARCH.strip() in tasks[0].description
    assert "config_json" not in tasks[0].description


@pytest.mark.asyncio
async def test_a_join_hands_over_every_branch():
    tasks, _ = await _run(
        [_task("Compare."), _task("Conclude.")],
        "the market grows",
        RESEARCH,
        "the risk is supply",
        condition_type="AND",
    )

    for task in tasks:
        assert "the market grows" in task.description
        assert RESEARCH.strip() in task.description
        assert "the risk is supply" in task.description


@pytest.mark.asyncio
async def test_only_the_task_whose_tool_has_the_data_is_pointed_at_it():
    payload = '{"yaml": {"view": "' + "v" * 5_000 + '"}}'
    deployer = SimpleNamespace(name="deployer", _default_config={"ucmv_output": ""})

    tasks, _ = await _run(
        [_task("Deploy it.", tools=[deployer]), _task("Summarise it.")], payload
    )

    assert "pre-loaded into your tool's ucmv_output" in tasks[0].description
    assert "vvv" not in tasks[0].description
    assert payload in tasks[1].description
    assert deployer._default_config["ucmv_output"] == payload


@pytest.mark.asyncio
async def test_placeholders_in_the_output_stay_and_the_flow_values_win():
    _, inputs = await _run(
        [_task("Document {topic}.")],
        "GET /users/{id} for {topic}",
        state={"topic": "news"},
    )

    assert inputs["id"] == "{id}"
    assert inputs["topic"] == "news"
