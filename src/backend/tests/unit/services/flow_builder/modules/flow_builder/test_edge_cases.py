"""FlowBuilder edge cases across build, listeners and routers."""

from unittest.mock import AsyncMock, MagicMock

import pytest

from tests.unit.helpers.harness_double import (
    _fake_listen,
    _fake_start,
    _patches,
    _use_engine,
    patch_flow_modules,
)

from .support import make_task


class TestEdgeCases:
    """Edge cases and misc coverage."""

    @pytest.mark.asyncio
    async def test_hitl_edge_target_matches_task_id(self):
        """HITL edge target matches a task ID (not crew_id)."""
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
            return_value=_fake_listen("gate")(lambda self, x: "after")
        )

        sp = [("starting_point_0", ["t1"], [task1], "Crew1", {})]
        listeners = [
            ("listen_1", "crew2", ["t2"], [task2], "Crew2", ["t1"], "NONE", {})
        ]

        # Edge targets a specific task ID
        edges = [{"id": "e2", "target": "t2", "data": {"hitl": {"enabled": True}}}]
        nodes = []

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
    async def test_hitl_edge_target_contains_crew_id(self):
        """HITL edge target node ID contains crew_id as substring."""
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
            return_value=_fake_listen("gate")(lambda self, x: "after")
        )

        sp = [("starting_point_0", ["t1"], [task1], "Crew1", {})]
        listeners = [
            ("listen_1", "crew2", ["t2"], [task2], "Crew2", ["t1"], "NONE", {})
        ]

        # Edge target is "crew-crew2-12345" which contains "crew2"
        edges = [
            {
                "id": "e3",
                "target": "crew-crew2-12345",
                "data": {"hitl": {"enabled": True}},
            }
        ]
        nodes = []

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
    async def test_hitl_edge_resolved_crew_id(self):
        """HITL edge resolved through node_to_crew_map."""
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
            return_value=_fake_listen("gate")(lambda self, x: "after")
        )

        sp = [("starting_point_0", ["t1"], [task1], "Crew1", {})]
        listeners = [
            ("listen_1", "crew2", ["t2"], [task2], "Crew2", ["t1"], "NONE", {})
        ]

        # Node maps uuid-node to crew2
        nodes = [{"id": "uuid-node", "data": {"crewId": "crew2"}}]
        edges = [
            {"id": "e4", "target": "uuid-node", "data": {"hitl": {"enabled": True}}}
        ]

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
    async def test_hitl_edge_not_enabled(self):
        """HITL config exists but enabled=False → no gate created."""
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

        sp = [("starting_point_0", ["t1"], [task1], "Crew1", {})]
        listeners = [
            ("listen_1", "crew2", ["t2"], [task2], "Crew2", ["t1"], "NONE", {})
        ]

        edges = [{"id": "e5", "target": "crew2", "data": {"hitl": {"enabled": False}}}]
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
            factory.create_hitl_gate_method.assert_not_called()

    @pytest.mark.asyncio
    async def test_no_flow_config(self):
        """flow_config=None uses empty defaults."""
        from src.services.flow_builder.modules.flow_builder import FlowBuilder

        p = _patches()
        task1 = make_task("t1")
        factory = p["FlowMethodFactory"]
        factory.create_starting_point_crew_method = MagicMock(
            return_value=_fake_start()(lambda self: "ok")
        )

        sp = [("starting_point_0", ["t1"], [task1], "Crew1", {})]

        with patch_flow_modules(p):
            flow = await FlowBuilder._create_dynamic_flow(
                sp,
                [],
                [],
                {},
                {"t1": task1},
                flow_config=None,
            )
            assert flow is not None

    @pytest.mark.asyncio
    async def test_listener_default_method_no_starting_points(self):
        """No starting points at all → uses 'starting_point_0' as default."""
        from src.services.flow_builder.modules.flow_builder import FlowBuilder

        p = _patches()
        task1 = make_task("t1")
        factory = p["FlowMethodFactory"]
        factory.create_listener_method = MagicMock(
            return_value=_fake_listen("starting_point_0")(lambda self, x: "ok")
        )

        listeners = [
            ("listen_1", "crew2", ["t1"], [task1], "Crew2", ["no-match"], "NONE", {})
        ]

        with patch_flow_modules(p):
            flow = await FlowBuilder._create_dynamic_flow(
                [],
                listeners,
                [],
                {},
                {"t1": task1},
                flow_config={"state": {}, "persistence": {}, "listeners": []},
            )
            assert flow is not None

    @pytest.mark.asyncio
    async def test_listener_frontend_crew_name_via_crewName_key(self):
        """Listener frontend config uses 'crewName' instead of 'name'."""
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

        sp = [("starting_point_0", ["t1"], [task1], "Crew1", {})]
        listeners = [
            ("listen_1", "crew2", ["t2"], [task2], "db_name", ["t1"], "NONE", {})
        ]

        with patch_flow_modules(p):
            flow = await FlowBuilder._create_dynamic_flow(
                sp,
                listeners,
                [],
                {},
                {"t1": task1, "t2": task2},
                flow_config={
                    "state": {},
                    "persistence": {},
                    "listeners": [{"crewId": "crew2", "crewName": "FrontendName2"}],
                },
            )
            assert flow is not None

    @pytest.mark.asyncio
    async def test_router_with_listen_to(self):
        """Router with explicit listenTo method name."""
        from src.services.flow_builder.modules.flow_builder import FlowBuilder

        p = _patches()
        task1 = make_task("t1")
        factory = p["FlowMethodFactory"]
        factory.create_starting_point_crew_method = MagicMock(
            return_value=_fake_start()(lambda self: "ok")
        )

        sp = [("starting_point_0", ["t1"], [task1], "Crew1", {})]
        router_cfg = {
            "name": "explicit_listen",
            "listenTo": "starting_point_0",
            "routes": {"a": []},
            "condition": None,
            "routeConditions": {},
            "conditionField": "success",
        }

        with patch_flow_modules(p):
            flow = await FlowBuilder._create_dynamic_flow(
                sp,
                [],
                [router_cfg],
                {},
                {"t1": task1},
                flow_config={"state": {}, "persistence": {}},
            )
            assert hasattr(flow, "router_explicit_listen_0")

    @pytest.mark.asyncio
    async def test_route_listener_crew_name_from_task(self):
        """Route listener gets crew name from route_tasks config."""
        from src.services.flow_builder.modules.flow_builder import FlowBuilder

        p = _patches()
        task1 = make_task("t1")
        task2 = make_task("t2")
        factory = p["FlowMethodFactory"]
        factory.create_starting_point_crew_method = MagicMock(
            return_value=_fake_start()(lambda self: "ok")
        )

        mock_crew_cls = MagicMock()
        mock_crew_instance = MagicMock()
        mock_crew_instance.kickoff_async = AsyncMock(return_value="ok")
        mock_crew_cls.return_value = mock_crew_instance
        _use_engine(p, crew=mock_crew_cls)
        _use_engine(p, task=MagicMock(return_value=MagicMock()))

        sp = [("starting_point_0", ["t1"], [task1], "Crew1", {})]
        router_cfg = {
            "name": "named",
            "listenTo": None,
            "routes": {"yes": [{"id": "t2", "crew_name": "CustomCrew"}]},
            "condition": "True",
            "routeConditions": {},
            "conditionField": "success",
        }

        with patch_flow_modules(p):
            flow = await FlowBuilder._create_dynamic_flow(
                sp,
                [],
                [router_cfg],
                {},
                {"t1": task1, "t2": task2},
                flow_config={"state": {}, "persistence": {}},
            )
            route_method = getattr(flow, "route_named_yes_0", None)
            await route_method(None)

    @pytest.mark.asyncio
    async def test_a_crash_outside_the_conditions_fails_the_router(self):
        """An error that is not the condition's own propagates, so the run fails.

        It used to be caught and turned into "no route": the flow then ended
        COMPLETED with the routed crews never run, and nothing said why. Only
        the errors a user-written condition can raise are caught now
        (``CONDITION_ERRORS``), and those are recorded against their route.
        """
        from src.services.flow_builder.modules.flow_builder import FlowBuilder

        p = _patches()
        task1 = make_task("t1")
        factory = p["FlowMethodFactory"]
        factory.create_starting_point_crew_method = MagicMock(
            return_value=_fake_start()(lambda self: "ok")
        )

        sp = [("starting_point_0", ["t1"], [task1], "Crew1", {})]

        # routeConditions must be truthy, so the per-route path builds the
        # evaluation context, and that is where this crash happens.
        router_cfg = {
            "name": "exc_rt",
            "listenTo": None,
            "routes": {"a": []},
            "condition": None,
            "routeConditions": {"a": "True"},
            "conditionField": "success",
        }

        with patch_flow_modules(p):
            flow = await FlowBuilder._create_dynamic_flow(
                sp,
                [],
                [router_cfg],
                {},
                {"t1": task1},
                flow_config={"state": {}, "persistence": {}},
            )
            method = flow.router_exc_rt_0

            # Force an exception during build_eval_context
            # by passing an arg whose .raw property raises RuntimeError
            # hasattr() in Python 3 only catches AttributeError, so the
            # RuntimeError leaves build_eval_context and the router
            class BadArg:
                @property
                def raw(self):
                    raise RuntimeError("raw boom")

            with pytest.raises(RuntimeError, match="raw boom"):
                method(BadArg())
