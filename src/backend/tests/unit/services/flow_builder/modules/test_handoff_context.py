"""What a crew's tasks say about the crews before it (handoff_context).

Every output over 2,000 characters used to be replaced by "the data is in your
tool's config_json", whether or not the crew had such a tool. A writer crew after
a research crew was told to call a tool it did not have, and never saw the
research. After an AND join, only the first branch was mentioned at all.
"""

import json
from types import SimpleNamespace

import pytest

from src.services.execution.runtime.executor import interpolate_text
from src.services.flow_builder.modules import handoff_context as handoff

BUDGET = 100_000
LONG = "finding. " * 1_000


def _tool(**config):
    return SimpleNamespace(_default_config=config)


class TestOneOutput:
    def test_a_long_output_is_given_in_full(self):
        context = handoff.previous_outputs_context([LONG], [], BUDGET)
        assert context == f"\n\nContext from previous step:\n{LONG}"

    def test_a_tool_that_takes_something_else_changes_nothing(self):
        tools = [SimpleNamespace(name="search"), _tool(space_id="")]
        assert LONG in handoff.previous_outputs_context([LONG], tools, BUDGET)

    def test_what_does_not_fit_is_named(self):
        context = handoff.previous_outputs_context(["x" * 5_000], [], 3_000)
        assert "x" * 3_000 in context
        assert "x" * 3_001 not in context
        assert "first 3,000 of 5,000 characters" in context

    def test_no_output_adds_nothing(self):
        assert handoff.previous_outputs_context([], [], BUDGET) == ""


class TestDataTheToolHolds:
    PAYLOAD = json.dumps({"yaml": {"view": "v" * 5_000}})

    def test_the_task_is_pointed_at_the_input_that_has_it(self):
        context = handoff.previous_outputs_context(
            [self.PAYLOAD], [_tool(ucmv_output="")], BUDGET
        )
        assert "pre-loaded into your tool's ucmv_output parameter" in context
        assert "vvv" not in context

    def test_an_agent_without_that_tool_gets_the_text(self):
        context = handoff.previous_outputs_context([self.PAYLOAD], [], BUDGET)
        assert self.PAYLOAD in context

    def test_a_short_payload_is_given_even_when_the_tool_has_it(self):
        payload = json.dumps({"yaml": {"view": "v"}})
        context = handoff.previous_outputs_context(
            [payload], [_tool(ucmv_output="")], BUDGET
        )
        assert payload in context

    def test_two_payloads_for_one_input_are_both_given(self):
        # The input takes one of them, so a pointer would hide the other.
        other = json.dumps({"yaml": {"view": "w" * 5_000}})
        context = handoff.previous_outputs_context(
            [self.PAYLOAD, other], [_tool(ucmv_output="")], BUDGET
        )
        assert self.PAYLOAD in context and other in context


class TestJoinedBranches:
    def test_every_branch_is_given_in_order(self):
        context = handoff.previous_outputs_context(["markets", "risks"], [], BUDGET)
        assert "previous step (1 of 2):\nmarkets" in context
        assert "previous step (2 of 2):\nrisks" in context

    def test_a_short_branch_stays_whole_next_to_a_long_one(self):
        context = handoff.previous_outputs_context(["x" * 9_000, "risks"], [], 3_000)
        assert "\nrisks" in context
        assert "x" * 2_995 in context

    def test_a_payload_the_tool_holds_takes_none_of_the_budget(self):
        payload = TestDataTheToolHolds.PAYLOAD
        context = handoff.previous_outputs_context(
            [payload, "y" * 3_000], [_tool(ucmv_output="")], 3_000
        )
        assert "y" * 3_000 in context
        assert "Shortened" not in context


class TestPreviousOutputs:
    def test_each_result_gives_its_final_answer(self):
        results = (SimpleNamespace(raw="Thought: hm\nFinal Answer: one"), "two")
        assert handoff.previous_outputs(results) == ["one", "two"]

    def test_a_branch_that_gave_nothing_is_left_out(self):
        assert handoff.previous_outputs((None, "", "two")) == ["two"]


class TestBudget:
    def test_it_follows_the_model(self):
        assert handoff.handoff_budget(128_000, 16_000) == 235_200

    def test_a_model_with_no_input_left_still_gets_something(self):
        assert handoff.handoff_budget(8_000, 8_000) == handoff.MIN_BUDGET_CHARS


class TestLiteralPlaceholders:
    TEXT = 'GET /users/{id}, f"{user-name}", {"a": {"b": 1}}, {topic}'

    def test_only_names_are_taken(self):
        assert handoff.literal_placeholders([self.TEXT]) == {
            "id": "{id}",
            "topic": "{topic}",
            "user-name": "{user-name}",
        }

    def test_kasal_keeps_the_text(self):
        inputs = handoff.literal_placeholders([self.TEXT])
        assert interpolate_text(self.TEXT, inputs) == self.TEXT

    def test_crewai_keeps_the_text_instead_of_failing(self):
        strings = pytest.importorskip("crewai.utilities.string_utils")
        with pytest.raises(KeyError):
            strings.interpolate_only(self.TEXT, {"topic": "news"})
        inputs = {**handoff.literal_placeholders([self.TEXT]), "topic": "news"}
        assert strings.interpolate_only(self.TEXT, inputs) == self.TEXT.replace(
            "{topic}", "news"
        )
