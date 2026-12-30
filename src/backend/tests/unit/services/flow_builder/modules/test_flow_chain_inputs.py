"""What a listener crew receives from the crews before it (flow_chain_inputs)."""

import json
from types import SimpleNamespace

from src.services.flow_builder.modules import flow_chain_inputs as chain


def _tool(config, wrapped=False):
    class UCMetricViewTool:
        def __init__(self):
            self._default_config = config

    tool = UCMetricViewTool()
    return SimpleNamespace(kasal_tool=tool) if wrapped else tool


class TestPreviousOutputs:
    def test_each_output_is_stored_serialized(self):
        flow = SimpleNamespace(state={})
        chain.store_previous_outputs(flow, (SimpleNamespace(raw="first"), "second"))
        assert flow.state == {
            "previous_output_0": "first",
            "previous_output": "first",
            "previous_output_1": "second",
        }


class TestInjectionSource:
    def test_the_latest_listener_in_state_wins_when_longer(self):
        flow = SimpleNamespace(
            state={"listener_0": "old", "listener_2": "the newest output", "x": 1}
        )
        assert chain.injection_source(flow, "short") == "the newest output"

    def test_a_ucmv_output_wins_even_when_shorter(self):
        flow = SimpleNamespace(state={"listener_1": '{"yaml": {}}'})
        assert chain.injection_source(flow, "a much longer result") == '{"yaml": {}}'

    def test_the_results_stay_when_state_has_nothing_newer(self):
        flow = SimpleNamespace(state={"listener_0": "same"})
        assert chain.injection_source(flow, "same") == "same"
        assert chain.injection_source(SimpleNamespace(state=None), "r") == "r"


class TestChainOutputs:
    def test_predecessor_first_then_state_by_key_without_duplicates(self):
        predecessor = 'Here it is: {"a": 1}'
        flow = SimpleNamespace(
            state={
                "z_crew": '{"z": 1}',
                "b_crew": '{"a": 1}',
                "_private": '{"p": 1}',
                "empty": "",
            }
        )
        outputs, sources = chain.chain_outputs(flow, predecessor)
        assert outputs == [{"a": 1}, {"z": 1}]
        assert sources[0].startswith("immediate predecessor")
        assert sources[1] == "state[z_crew]"

    def test_non_string_keys_do_not_break_the_scan(self):
        flow = SimpleNamespace(state={None: '{"n": 1}', "crew": '{"c": 1}'})
        outputs, _ = chain.chain_outputs(flow, None)
        assert outputs == [{"c": 1}]


class TestInjection:
    def test_a_pipeline_config_answer_fills_the_ucmv_inputs(self):
        config = {"config_json": "", "measures_json": "[]"}
        agent = SimpleNamespace(tools=[_tool(config, wrapped=True)])
        answer = {
            "proposed_config": {"join_key_map": {"a": "b"}},
            "measures_json": [{"name": "m"}],
            "mquery_json": [],
        }
        count = chain.inject_chain_outputs([agent], [answer], ["predecessor"])
        assert count == 2
        assert json.loads(config["config_json"]) == {"join_key_map": {"a": "b"}}
        assert json.loads(config["measures_json"]) == [{"name": "m"}]

    def test_a_value_given_by_hand_is_kept(self):
        config = {"measures_json": '[{"name": "manual"}]'}
        agent = SimpleNamespace(tools=[_tool(config)])
        answer = {"measures_json": [{"name": "generated"}]}
        assert chain.inject_chain_outputs([agent], [answer], ["p"]) == 0
        assert config["measures_json"] == '[{"name": "manual"}]'

    def test_a_generator_answer_becomes_the_ucmv_output(self):
        config = {"ucmv_output": ""}
        agent = SimpleNamespace(tools=[_tool(config)])
        answer = {"yaml": {"view": "..."}}
        assert chain.inject_chain_outputs([agent], [answer], ["p"]) == 1
        assert json.loads(config["ucmv_output"]) == answer

    def test_generic_keys_come_from_the_immediate_predecessor_only(self):
        config = {"space_id": "", "table": ""}
        agent = SimpleNamespace(tools=[_tool(config)])
        outputs = [{"space_id": "s-1"}, {"table": "t-1"}]
        assert chain.inject_chain_outputs([agent], outputs, ["p", "q"]) == 1
        assert config == {"space_id": "s-1", "table": ""}

    def test_tools_without_a_dict_config_are_skipped(self):
        agent = SimpleNamespace(tools=[SimpleNamespace(_default_config="nope")])
        assert chain.inject_chain_outputs([agent], [{"a": 1}], ["p"]) == 0

    def test_the_unwrapped_tool_name_is_reported(self):
        found = chain.tool_default_config(_tool({}, wrapped=True))
        assert found is not None and found[0] == "UCMetricViewTool"


class TestToolInputHolding:
    """Which tool input already has an output, so the prompt need not repeat it."""

    GENERATED = json.dumps({"yaml": {"view": "..."}})

    def test_a_pipeline_answer_is_in_config_json(self):
        answer = json.dumps({"proposed_config": {}, "measures_json": []})
        tool = _tool({"config_json": ""}, wrapped=True)
        assert chain.tool_input_holding([tool], answer) == "config_json"

    def test_a_generator_answer_is_in_ucmv_output(self):
        tool = _tool({"ucmv_output": ""})
        assert chain.tool_input_holding([tool], self.GENERATED) == "ucmv_output"

    def test_report_references_are_in_their_own_input(self):
        tool = _tool({"report_references_json": ""})
        output = json.dumps({"reports": [{"id": "r"}]})
        assert chain.tool_input_holding([tool], output) == "report_references_json"

    def test_a_generic_key_match_does_not_count(self):
        # Only space_id is filled; the rest of the output is in no tool.
        output = json.dumps({"space_id": "s", "findings": "long text"})
        assert chain.tool_input_holding([_tool({"space_id": ""})], output) is None

    def test_neither_does_a_tool_that_takes_something_else(self):
        tools = [SimpleNamespace(name="search"), _tool({"warehouse_id": ""})]
        assert chain.tool_input_holding(tools, self.GENERATED) is None
        assert chain.tool_input_holding(tools, "a plain report") is None
