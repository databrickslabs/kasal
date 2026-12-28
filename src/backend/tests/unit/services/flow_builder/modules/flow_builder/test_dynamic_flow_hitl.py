"""The dynamic flow class: HITL gates and listener checkpoint/router branches."""

import asyncio
from unittest.mock import MagicMock

import pytest

from tests.unit.helpers.harness_double import (
    _fake_listen,
    _fake_start,
    _patches,
    patch_flow_modules,
)

from .support import make_task


class TestCreateDynamicFlowHITL:
    """HITL gate creation paths."""

    @pytest.mark.asyncio
    async def test_hitl_edge_gate(self):
        """HITL enabled on an incoming edge creates a gate method."""
        from src.services.flow_builder.modules.flow_builder import FlowBuilder

        p = _patches()
        task1 = make_task("t1")
        task2 = make_task("t2")
        factory = p["FlowMethodFactory"]
        factory.create_starting_point_crew_method = MagicMock(
            return_value=_fake_start()(lambda self: "ok")
        )
        factory.create_hitl_gate_method = MagicMock(
            return_value=_fake_listen("starting_point_0")(lambda self, x: "gate")
        )
        factory.create_listener_method = MagicMock(
            return_value=_fake_listen("hitl_gate")(lambda self, x: "after_gate")
        )

        sp = [("starting_point_0", ["t1"], [task1], "Crew1", {})]
        listeners = [
            ("listen_1", "crew2", ["t2"], [task2], "Crew2", ["t1"], "NONE", {})
        ]

        edges = [
            {
                "id": "e1",
                "target": "crew2",
                "data": {"hitl": {"enabled": True, "message": "approve?"}},
            }
        ]
        nodes = [{"id": "crew2", "data": {"crewId": "crew2"}}]

        with patch_flow_modules(p):
            await FlowBuilder._create_dynamic_flow(
                sp,
                listeners,
                [],
                {},
                {"t1": task1, "t2": task2},
                flow_config={
                    "state": {},
                    "persistence": {},
                    "listeners": [],
                    "edges": edges,
                    "nodes": nodes,
                },
            )
            factory.create_hitl_gate_method.assert_called_once()

    @pytest.mark.asyncio
    async def test_hitl_gate_node(self):
        """hitlGateNode type in nodes array creates a gate method."""
        from src.services.flow_builder.modules.flow_builder import FlowBuilder

        p = _patches()
        task1 = make_task("t1")
        factory = p["FlowMethodFactory"]
        factory.create_starting_point_crew_method = MagicMock(
            return_value=_fake_start()(lambda self: "ok")
        )
        factory.create_hitl_gate_method = MagicMock(
            return_value=_fake_listen("starting_point_0")(lambda self, x: "gate")
        )

        sp = [("starting_point_0", ["t1"], [task1], "Crew1", {})]

        nodes = [
            {"id": "gate-1", "type": "hitlGateNode", "data": {"message": "check"}},
        ]
        edges = [{"source": "t1", "target": "gate-1"}]

        with patch_flow_modules(p):
            await FlowBuilder._create_dynamic_flow(
                sp,
                [],
                [],
                {},
                {"t1": task1},
                flow_config={
                    "state": {},
                    "persistence": {},
                    "nodes": nodes,
                    "edges": edges,
                },
            )
            factory.create_hitl_gate_method.assert_called_once()

    @pytest.mark.asyncio
    async def test_hitl_gate_node_matches_listener_crew(self):
        """hitlGateNode source matches a listener crew's task."""
        from src.services.flow_builder.modules.flow_builder import FlowBuilder

        p = _patches()
        task1 = make_task("t1")
        task2 = make_task("t2")
        factory = p["FlowMethodFactory"]
        factory.create_starting_point_crew_method = MagicMock(
            return_value=_fake_start()(lambda self: "ok")
        )
        factory.create_listener_method = MagicMock(
            return_value=_fake_listen("starting_point_0")(lambda self, x: "ok")
        )
        factory.create_hitl_gate_method = MagicMock(
            return_value=_fake_listen("listen_1")(lambda self, x: "gate")
        )

        sp = [("starting_point_0", ["t1"], [task1], "Crew1", {})]
        listeners = [
            ("listen_1", "crew2", ["t2"], [task2], "Crew2", ["t1"], "NONE", {})
        ]

        nodes = [
            {"id": "gate-2", "type": "hitlGateNode", "data": {}},
        ]
        # source is a listener task
        edges = [{"source": "t2", "target": "gate-2"}]

        with patch_flow_modules(p):
            await FlowBuilder._create_dynamic_flow(
                sp,
                listeners,
                [],
                {},
                {"t1": task1, "t2": task2},
                flow_config={
                    "state": {},
                    "persistence": {},
                    "listeners": [],
                    "nodes": nodes,
                    "edges": edges,
                },
            )
            factory.create_hitl_gate_method.assert_called_once()

    @pytest.mark.asyncio
    async def test_hitl_gate_node_matches_crew_id(self):
        """hitlGateNode source matches a listener by crew_id."""
        from src.services.flow_builder.modules.flow_builder import FlowBuilder

        p = _patches()
        task1 = make_task("t1")
        task2 = make_task("t2")
        factory = p["FlowMethodFactory"]
        factory.create_starting_point_crew_method = MagicMock(
            return_value=_fake_start()(lambda self: "ok")
        )
        factory.create_listener_method = MagicMock(
            return_value=_fake_listen("starting_point_0")(lambda self, x: "ok")
        )
        factory.create_hitl_gate_method = MagicMock(
            return_value=_fake_listen("listen_1")(lambda self, x: "gate")
        )

        sp = [("starting_point_0", ["t1"], [task1], "Crew1", {})]
        listeners = [
            ("listen_1", "crew2", ["t2"], [task2], "Crew2", ["t1"], "NONE", {})
        ]

        nodes = [
            {"id": "gate-3", "type": "hitlGateNode", "data": {}},
        ]
        # source is the crew_id "crew2"
        edges = [{"source": "crew2", "target": "gate-3"}]

        with patch_flow_modules(p):
            await FlowBuilder._create_dynamic_flow(
                sp,
                listeners,
                [],
                {},
                {"t1": task1, "t2": task2},
                flow_config={
                    "state": {},
                    "persistence": {},
                    "listeners": [],
                    "nodes": nodes,
                    "edges": edges,
                },
            )
            factory.create_hitl_gate_method.assert_called_once()

    @pytest.mark.asyncio
    async def test_hitl_gate_node_no_source(self):
        """hitlGateNode with no incoming edge uses default method."""
        from src.services.flow_builder.modules.flow_builder import FlowBuilder

        p = _patches()
        task1 = make_task("t1")
        factory = p["FlowMethodFactory"]
        factory.create_starting_point_crew_method = MagicMock(
            return_value=_fake_start()(lambda self: "ok")
        )
        factory.create_hitl_gate_method = MagicMock(
            return_value=_fake_listen("starting_point_0")(lambda self, x: "gate")
        )

        sp = [("starting_point_0", ["t1"], [task1], "Crew1", {})]

        nodes = [
            {"id": "gate-no-src", "type": "hitlGateNode", "data": {}},
        ]
        # No edge targeting gate-no-src
        edges = []

        with patch_flow_modules(p):
            await FlowBuilder._create_dynamic_flow(
                sp,
                [],
                [],
                {},
                {"t1": task1},
                flow_config={
                    "state": {},
                    "persistence": {},
                    "nodes": nodes,
                    "edges": edges,
                },
            )
            factory.create_hitl_gate_method.assert_called_once()

    @pytest.mark.asyncio
    async def test_hitl_gate_node_source_matches_sp_crew_data(self):
        """hitlGateNode source matches starting_point's crew_data.id."""
        from src.services.flow_builder.modules.flow_builder import FlowBuilder

        p = _patches()
        task1 = make_task("t1")
        factory = p["FlowMethodFactory"]
        factory.create_starting_point_crew_method = MagicMock(
            return_value=_fake_start()(lambda self: "ok")
        )
        factory.create_hitl_gate_method = MagicMock(
            return_value=_fake_listen("starting_point_0")(lambda self, x: "gate")
        )

        sp = [("starting_point_0", ["t1"], [task1], "Crew1", {"id": "node-xyz"})]

        nodes = [
            {"id": "gate-cd", "type": "hitlGateNode", "data": {}},
        ]
        edges = [{"source": "node-xyz", "target": "gate-cd"}]

        with patch_flow_modules(p):
            await FlowBuilder._create_dynamic_flow(
                sp,
                [],
                [],
                {},
                {"t1": task1},
                flow_config={
                    "state": {},
                    "persistence": {},
                    "nodes": nodes,
                    "edges": edges,
                },
            )
            factory.create_hitl_gate_method.assert_called_once()


class TestListenerSkipCheckpointMissing:
    """Cover line 694: listener skip with truthy checkpoint_outputs but wrong crew name."""

    @pytest.mark.asyncio
    async def test_listener_skip_checkpoint_output_not_found(self):
        from src.services.flow_builder.modules.flow_builder import FlowBuilder

        p = _patches()
        task1 = make_task("t1")
        task2 = make_task("t2")
        factory = p["FlowMethodFactory"]
        factory.create_starting_point_crew_method = MagicMock(
            return_value=_fake_start()(lambda self: "ok")
        )
        factory.create_skipped_crew_method = MagicMock(
            return_value=_fake_listen("starting_point_0")(lambda self, x: "skipped")
        )

        sp = [("starting_point_0", ["t1"], [task1], "Crew1", {})]
        listeners = [
            ("listen_1", "crew2", ["t2"], [task2], "Crew2", ["t1"], "NONE", {})
        ]

        with patch_flow_modules(p):
            flow = await FlowBuilder._create_dynamic_flow(
                sp,
                listeners,
                [],
                {},
                {"t1": task1, "t2": task2},
                flow_config={"state": {}, "persistence": {}, "listeners": []},
                resume_from_crew_sequence=5,
                checkpoint_outputs={"OtherCrew": "data"},
            )
            assert flow is not None


class TestListenerAfterRouterBranch:
    """A listener wired AFTER a router branch must listen to that branch's route
    method, not fall back to the start method (which made it fire in parallel
    with the router instead of after the branch)."""

    def _build(self, listen_to_task_ids, condition_type):
        from src.services.flow_builder.modules.flow_builder import FlowBuilder

        p = _patches()
        t1, t2, t3, t4 = (make_task(i) for i in ("t1", "t2", "t3", "t4"))
        factory = p["FlowMethodFactory"]
        factory.create_starting_point_crew_method = MagicMock(
            return_value=_fake_start()(lambda self: "ok")
        )
        factory.create_listener_method = MagicMock(
            return_value=_fake_listen("x")(lambda self, *a: "ok")
        )

        sp = [("starting_point_0", ["t1"], [t1], "Crew1", {})]
        router_cfg = {
            "name": "r1",
            "listenTo": "starting_point_0",
            "routes": {"route_to_a": [{"id": "t2"}], "route_to_b": [{"id": "t3"}]},
            "routeConditions": {"route_to_a": "x > 0", "route_to_b": "x <= 0"},
            "conditionField": "success",
        }
        # listener tuple: (method_name, crew_id, task_ids, task_objects,
        #                  crew_name, listen_to_task_ids, condition_type, crew_data)
        listener = (
            "listener_0",
            "crewL",
            ["t4"],
            [t4],
            "Report",
            listen_to_task_ids,
            condition_type,
            {},
        )

        with patch_flow_modules(p):
            flow = asyncio.run(
                FlowBuilder._create_dynamic_flow(
                    sp,
                    [listener],
                    [router_cfg],
                    {},
                    {"t1": t1, "t2": t2, "t3": t3, "t4": t4},
                    flow_config={
                        "state": {},
                        "persistence": {},
                        "listeners": [{"crewId": "crewL", "name": "Report"}],
                    },
                )
            )
        return flow, factory.create_listener_method.call_args

    def test_single_branch_listener_listens_to_route_method(self):
        """Listening to one router branch task → listens to that route method,
        NOT the start method."""
        _, call = self._build(["t2"], "NONE")
        cond = call.kwargs["method_condition"]
        assert cond == "route_r1_route_to_a_0"
        assert cond != "starting_point_0"  # regression guard

    def test_or_listener_spans_both_branches(self):
        """OR listener over both branches → or_(route_a, route_b), so it fires
        after whichever branch the router actually took."""
        _, call = self._build(["t2", "t3"], "OR")
        cond = call.kwargs["method_condition"]
        # _fake_or returns ("OR", names)
        assert cond[0] == "OR"
        assert set(cond[1]) == {"route_r1_route_to_a_0", "route_r1_route_to_b_0"}
