"""Crew methods and the flow class setup they are collected on."""

from unittest.mock import MagicMock

from src.services.flow_builder.checkpoint_skip import CrewSkipPolicy
from src.services.flow_builder.modules.flow_assembly import FlowAssembly
from src.services.flow_builder.modules.flow_class_state import (
    base_class_members,
    config_records,
    config_section,
    flow_class_settings,
)
from src.services.flow_builder.modules.flow_crew_methods import (
    _listen_sources,
    add_listener_methods,
    add_starting_point_methods,
)


def _assembly(flow_config=None, sequences=None, outputs=None, resume=None):
    sequences = sequences or {"starting_point_0": 1, "listener_0": 2}
    return FlowAssembly(
        factory=MagicMock(),
        create_execution_callbacks=MagicMock(),
        flow_config=flow_config or {},
        skip_policy=CrewSkipPolicy.decide(resume, None),
        crew_sequences=sequences,
        checkpoint_outputs=outputs,
        resume_from_crew_sequence=resume,
        callbacks=None,
        group_context=None,
        user_token=None,
        group_id="g1",
    )


def _task(key="k"):
    task = MagicMock()
    task.key = key
    return task


class TestListenSources:
    def test_a_starting_point_wins_over_other_listeners(self):
        sp = [("starting_point_0", ["t1"], [], "A", None)]
        others = [("listener_1", "c1", ["t1"], [], "B", [], "NONE", None)]

        assert _listen_sources("listener_0", ["t1"], sp, others, {}) == [
            "starting_point_0"
        ]

    def test_a_listener_can_follow_another_listener(self):
        others = [
            ("listener_0", "c0", ["t5"], [], "Self", ["t9"], "NONE", None),
            ("listener_1", "c1", ["t9"], [], "Upstream", [], "NONE", None),
        ]

        assert _listen_sources("listener_0", ["t9"], [], others, {}) == ["listener_1"]

    def test_router_branches_are_added_to_what_matched(self):
        sp = [("starting_point_0", ["t1"], [], "A", None)]
        routes = {"t2": "route_r_a_0", "t3": "route_r_b_0"}

        assert _listen_sources("listener_0", ["t1", "t2", "t3"], sp, [], routes) == [
            "starting_point_0",
            "route_r_a_0",
            "route_r_b_0",
        ]


class TestStartingPoints:
    def test_the_flow_config_name_is_published_with_the_crew_hash(self):
        assembly = _assembly(
            {"startingPoints": [{"taskId": "t1", "crewName": "Research"}]}
        )
        sp = [("starting_point_0", ["t1"], [_task()], "agent-role", None)]

        add_starting_point_methods(assembly, sp)

        call = assembly.factory.create_starting_point_crew_method.call_args
        assert call.kwargs["crew_name"] == "Research"
        assert call.kwargs["group_id"] == "g1"
        assert assembly.method_crews == {"starting_point_0": "Research"}
        assert assembly.crew_identities["Research"]

    def test_a_skipped_crew_hands_on_its_checkpoint(self):
        assembly = _assembly(outputs={"Crew1": "stored"}, resume=2)
        sp = [("starting_point_0", ["t1"], [_task()], "Crew1", None)]

        add_starting_point_methods(assembly, sp)

        call = assembly.factory.create_skipped_crew_method.call_args
        assert call.kwargs["checkpoint_output"] == "stored"
        assert call.kwargs["is_starting_point"] is True
        assembly.factory.create_starting_point_crew_method.assert_not_called()


class TestListeners:
    def test_a_listener_with_no_listen_targets_is_skipped(self):
        assembly = _assembly()
        listener = ("listener_0", "c1", ["t2"], [_task()], "B", [], "NONE", None)

        add_listener_methods(assembly, [listener], [], [])

        assert "listener_0" not in assembly.members
        assembly.factory.create_listener_method.assert_not_called()

    def test_a_listener_records_its_sequence_for_later_gates(self):
        assembly = _assembly(sequences={"starting_point_0": 1, "listener_0": 5})
        sp = [("starting_point_0", ["t1"], [_task()], "A", None)]
        listener = ("listener_0", "c1", ["t2"], [_task()], "B", ["t1"], "XOR", None)

        add_listener_methods(assembly, [listener], sp, [])

        call = assembly.factory.create_listener_method.call_args
        assert call.kwargs["method_condition"] == "starting_point_0"
        assert call.kwargs["condition_type"] == "NONE"
        assert assembly.method_to_sequence["listener_0"] == 5


class TestFlowClassState:
    def test_a_null_section_reads_as_empty(self):
        assert config_section({"state": None}, "state") == {}
        assert config_section(None, "state") == {}

    def test_records_keep_only_dict_entries(self):
        assert config_records({"edges": [{"a": 1}, "x", None]}, "edges") == [{"a": 1}]
        assert config_records({"edges": None}, "edges") == []

    def test_a_null_persistence_section_is_off(self):
        """``.get("persistence", {})`` returned the null and then failed on it."""
        settings = flow_class_settings({"state": None, "persistence": None})

        assert settings.persistence_enabled is False
        assert settings.state_class is None

    def test_base_members_share_the_assembly_maps(self):
        settings = flow_class_settings({})
        crews, identities = {}, {}

        members = base_class_members(settings, {"x": 1}, crews, identities)

        assert members["_kasal_method_crews"] is crews
        assert members["_kasal_crew_identities"] is identities
        assert members["_kasal_flow_config"] == {"x": 1}
        assert "initial_state" not in members
