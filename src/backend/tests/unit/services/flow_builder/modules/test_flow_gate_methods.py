"""The flow class's HITL gates: what they listen to, and what they log."""

import asyncio
import logging
from types import SimpleNamespace
from unittest.mock import MagicMock

from src.services.flow_builder.checkpoint_skip import CrewSkipPolicy
from src.services.flow_builder.modules.flow_assembly import FlowAssembly
from src.services.flow_builder.modules.flow_gate_methods import (
    add_connection_gate,
    add_gate_node_methods,
    edge_gate_config,
    node_gate_config,
)
from tests.unit.helpers.harness_double import (
    _fake_start,
    _patches,
    patch_flow_modules,
)


def _assembly(flow_config, factory=None):
    return FlowAssembly(
        factory=factory or MagicMock(),
        create_execution_callbacks=MagicMock(),
        flow_config=flow_config,
        skip_policy=CrewSkipPolicy.decide(None, None),
        crew_sequences={"starting_point_0": 1, "listener_0": 2},
        checkpoint_outputs=None,
        resume_from_crew_sequence=None,
        callbacks=None,
        group_context=None,
        user_token=None,
        group_id=None,
    )


class TestGateConfig:
    def test_a_connection_gate_names_its_kind_and_step(self):
        config = edge_gate_config({"message": "check"}, "Writer")

        assert config["kind"] == "flow_gate"
        assert config["step_name"] == "Writer"
        assert config["message"] == "check"
        assert config["timeout_seconds"] == 86400

    def test_a_node_gate_takes_its_step_from_the_label(self):
        config = node_gate_config({"label": "Review", "name": "ignored"})

        assert config["step_name"] == "Review"
        assert config["message"] == "Approval required to proceed"


class TestGateNodeSource:
    def test_a_gate_after_a_crew_row_resolves_to_that_crew(self):
        """The crew slot holds the ORM row, not a dict.

        The lookup called ``crew_data.get("id")``, which raised AttributeError
        on the row and failed the whole flow build.
        """
        crew_row = SimpleNamespace(id="crew-uuid")
        assembly = _assembly(
            {
                "nodes": [{"id": "gate-1", "type": "hitlGateNode", "data": {}}],
                "edges": [{"source": "crew-uuid", "target": "gate-1"}],
            }
        )
        sp = [("starting_point_0", ["t1"], [MagicMock()], "Crew1", crew_row)]

        added = add_gate_node_methods(assembly, sp, [], fallback_sequence=9)

        assert added == 1
        call = assembly.factory.create_hitl_gate_method.call_args
        assert call.kwargs["previous_method_name"] == "starting_point_0"
        assert call.kwargs["crew_sequence"] == 1

    def test_a_gate_after_a_crew_row_builds_through_the_builder(self):
        """The same case through ``_create_dynamic_flow``: it used to raise."""
        from src.services.flow_builder.modules.flow_builder import FlowBuilder

        p = _patches()
        task = MagicMock()
        p["FlowMethodFactory"].create_starting_point_crew_method = MagicMock(
            return_value=_fake_start()(lambda self: "ok")
        )
        sp = [("starting_point_0", ["t1"], [task], "Crew1", SimpleNamespace(id="c1"))]
        flow_config = {
            "state": {},
            "persistence": {},
            "nodes": [{"id": "gate-1", "type": "hitlGateNode", "data": {}}],
            "edges": [{"source": "c1", "target": "gate-1"}],
        }

        with patch_flow_modules(p):
            flow = asyncio.run(
                FlowBuilder._create_dynamic_flow(
                    sp, [], [], {}, {"t1": task}, flow_config=flow_config
                )
            )

        assert flow is not None
        call = p["FlowMethodFactory"].create_hitl_gate_method.call_args
        assert call.kwargs["previous_method_name"] == "starting_point_0"

    def test_a_gate_with_no_connection_follows_the_first_start(self):
        assembly = _assembly(
            {"nodes": [{"id": "gate-x", "type": "hitlGateNode", "data": {}}]}
        )

        add_gate_node_methods(assembly, [], [], fallback_sequence=4)

        call = assembly.factory.create_hitl_gate_method.call_args
        assert call.kwargs["previous_method_name"] == "starting_point_0"
        assert call.kwargs["crew_sequence"] == 1


class TestConnectionGate:
    def _config(self):
        return {
            "edges": [
                {
                    "id": "e1",
                    "target": "crew-abc-123",
                    "data": {
                        "hitl": {
                            "enabled": True,
                            "allowed_approvers": ["approver@example.com"],
                        }
                    },
                }
            ]
        }

    def test_the_gate_follows_the_source_crew_with_its_sequence(self):
        assembly = _assembly(self._config())

        name = add_connection_gate(
            assembly,
            crew_id="abc",
            task_ids=["t9"],
            crew_name="Writer",
            source_method="starting_point_0",
            target_sequence=2,
        )

        assert name == "hitl_gate_edge_e1"
        call = assembly.factory.create_hitl_gate_method.call_args
        assert call.kwargs["previous_method_name"] == "starting_point_0"
        assert call.kwargs["crew_sequence"] == 1
        assert call.kwargs["gate_config"]["step_name"] == "Writer"

    def test_an_edge_without_approval_adds_nothing(self):
        config = self._config()
        config["edges"][0]["data"]["hitl"]["enabled"] = False
        assembly = _assembly(config)

        name = add_connection_gate(
            assembly,
            crew_id="abc",
            task_ids=[],
            crew_name="Writer",
            source_method="starting_point_0",
            target_sequence=2,
        )

        assert name is None
        assembly.factory.create_hitl_gate_method.assert_not_called()

    def test_approver_addresses_are_not_logged(self, caplog):
        """The gate and edge configs were logged whole, approvers included."""
        assembly = _assembly(self._config())

        with caplog.at_level(logging.INFO, logger="flow"):
            add_connection_gate(
                assembly,
                crew_id="abc",
                task_ids=[],
                crew_name="Writer",
                source_method="starting_point_0",
                target_sequence=2,
            )

        assert "allowed_approvers" in caplog.text
        assert "approver@example.com" not in caplog.text
