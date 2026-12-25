"""Which run inputs reach crew.kickoff."""

import pytest

from src.services.agent_builder.execution_runner import _user_inputs


def test_system_inputs_never_reach_kickoff():
    config = {
        "inputs": {
            "topic": "AI",
            "planning": True,  # legacy, must stay filtered
            "planning_llm": "m",
            "tools": [],
            "max_rpm": 5,
        }
    }
    assert _user_inputs(config) == {"topic": "AI"}


@pytest.mark.parametrize("config", [{}, {"other": 1}])
def test_no_inputs_key_means_no_inputs(config):
    assert _user_inputs(config) == {}


@pytest.mark.parametrize("inputs", [None, ["topic"], "topic"])
def test_inputs_that_are_not_a_mapping_fail_the_run_with_a_named_reason(inputs):
    with pytest.raises(TypeError, match="run inputs must be a mapping"):
        _user_inputs({"inputs": inputs})
