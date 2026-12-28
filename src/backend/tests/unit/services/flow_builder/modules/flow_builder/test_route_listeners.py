"""Listeners attached to router routes."""

from unittest.mock import AsyncMock, MagicMock

import pytest

from tests.unit.helpers.harness_double import (
    _fake_start,
    _patches,
    _use_engine,
    patch_flow_modules,
)

from .support import make_task


# ===================================================================
# Tests for route listener methods
# ===================================================================
class TestRouteListeners:
    """Test route_listener_factory and route_listener_method."""

    @pytest.mark.asyncio
    async def test_route_listener_with_previous_output(self):
        from src.services.flow_builder.modules.flow_builder import FlowBuilder

        p = _patches()
        task1 = make_task("t1")
        task2 = make_task("t2")
        task2.async_execution = False
        factory = p["FlowMethodFactory"]
        factory.create_starting_point_crew_method = MagicMock(
            return_value=_fake_start()(lambda self: "ok")
        )

        mock_crew_cls = MagicMock()
        mock_crew_instance = MagicMock()
        mock_crew_instance.kickoff_async = AsyncMock(return_value="route_result")
        mock_crew_cls.return_value = mock_crew_instance
        _use_engine(p, crew=mock_crew_cls)

        mock_task_cls = MagicMock()
        mock_task_cls.return_value = MagicMock()
        _use_engine(p, task=mock_task_cls)

        sp = [("starting_point_0", ["t1"], [task1], "Crew1", {})]
        router_cfg = {
            "name": "rt",
            "listenTo": None,
            "routes": {"yes": [{"id": "t2", "crewName": "RouteCrew"}]},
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
                callbacks={"job_id": "j1"},
            )

            # Find the route listener method
            route_method = getattr(flow, "route_rt_yes_0", None)
            assert route_method is not None

            # Call it with previous output
            result = await route_method("previous data")
            assert result == "route_result"

    @pytest.mark.asyncio
    async def test_route_listener_no_previous_output(self):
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
        mock_crew_instance.kickoff_async = AsyncMock(return_value="result")
        mock_crew_cls.return_value = mock_crew_instance
        _use_engine(p, crew=mock_crew_cls)
        _use_engine(p, task=MagicMock(return_value=MagicMock()))

        sp = [("starting_point_0", ["t1"], [task1], "Crew1", {})]
        router_cfg = {
            "name": "rt2",
            "listenTo": None,
            "routes": {"yes": [{"id": "t2"}]},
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
            route_method = getattr(flow, "route_rt2_yes_0", None)
            result = await route_method(None)
            assert result == "result"

    @pytest.mark.asyncio
    async def test_route_listener_truncated_output(self):
        """Previous output longer than context limit is truncated."""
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
        # Make extract_final_answer return very long string
        p["extract_final_answer"] = MagicMock(return_value="x" * 999999)
        # Small context to force truncation
        p["get_model_context_limits"] = AsyncMock(return_value=(1000, 500))

        sp = [("starting_point_0", ["t1"], [task1], "Crew1", {})]
        router_cfg = {
            "name": "trunc",
            "listenTo": None,
            "routes": {"yes": [{"id": "t2"}]},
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
                group_context=MagicMock(),
            )
            route_method = getattr(flow, "route_trunc_yes_0", None)
            await route_method("long data")

    @pytest.mark.asyncio
    async def test_route_listener_async_tasks_completion(self):
        """Multiple async tasks trigger auto-created completion task."""
        from src.services.flow_builder.modules.flow_builder import FlowBuilder

        p = _patches()
        task1 = make_task("t1")
        task2a = make_task("t2a")
        task2a.async_execution = True
        task2b = make_task("t2b")
        task2b.async_execution = True
        factory = p["FlowMethodFactory"]
        factory.create_starting_point_crew_method = MagicMock(
            return_value=_fake_start()(lambda self: "ok")
        )

        mock_crew_cls = MagicMock()
        mock_crew_instance = MagicMock()
        mock_crew_instance.kickoff_async = AsyncMock(return_value="combined")
        mock_crew_cls.return_value = mock_crew_instance
        _use_engine(p, crew=mock_crew_cls)
        _use_engine(p, task=MagicMock(return_value=MagicMock()))

        sp = [("starting_point_0", ["t1"], [task1], "Crew1", {})]
        router_cfg = {
            "name": "async_rt",
            "listenTo": None,
            "routes": {"yes": [{"id": "t2a"}, {"id": "t2b"}]},
            "condition": "True",
            "routeConditions": {},
            "conditionField": "success",
        }

        with (patch_flow_modules(p),):
            flow = await FlowBuilder._create_dynamic_flow(
                sp,
                [],
                [router_cfg],
                {},
                {"t1": task1, "t2a": task2a, "t2b": task2b},
                flow_config={"state": {}, "persistence": {}},
                callbacks={"job_id": "j2"},
            )
            route_method = getattr(flow, "route_async_rt_yes_0", None)
            result = await route_method("prev")
            assert result == "combined"

    @pytest.mark.asyncio
    async def test_route_listener_no_job_id(self):
        """No job_id in callbacks → skips callback setup."""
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
            "name": "nojobbies",
            "listenTo": None,
            "routes": {"yes": [{"id": "t2"}]},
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
                callbacks={},  # No job_id
            )
            route_method = getattr(flow, "route_nojobbies_yes_0", None)
            await route_method(None)

    @pytest.mark.asyncio
    async def test_route_listener_callback_error(self):
        """Callback creation fails → logs warning but continues."""
        from src.services.flow_builder.modules.flow_builder import FlowBuilder

        p = _patches()
        task1 = make_task("t1")
        task2 = make_task("t2")
        factory = p["FlowMethodFactory"]
        factory.create_starting_point_crew_method = MagicMock(
            return_value=_fake_start()(lambda self: "ok")
        )
        p["create_execution_callbacks"] = MagicMock(side_effect=RuntimeError("cb err"))

        mock_crew_cls = MagicMock()
        mock_crew_instance = MagicMock()
        mock_crew_instance.kickoff_async = AsyncMock(return_value="ok")
        mock_crew_cls.return_value = mock_crew_instance
        _use_engine(p, crew=mock_crew_cls)
        _use_engine(p, task=MagicMock(return_value=MagicMock()))

        sp = [("starting_point_0", ["t1"], [task1], "Crew1", {})]
        router_cfg = {
            "name": "cberr",
            "listenTo": None,
            "routes": {"yes": [{"id": "t2"}]},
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
                callbacks={"job_id": "j3"},
            )
            route_method = getattr(flow, "route_cberr_yes_0", None)
            result = await route_method(None)
            assert result == "ok"

    @pytest.mark.asyncio
    async def test_route_listener_no_crew_name(self):
        """Route with no crewName uses agent role."""
        from src.services.flow_builder.modules.flow_builder import FlowBuilder

        p = _patches()
        task1 = make_task("t1")
        task2 = make_task("t2", agent_role="MyAgent")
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
            "name": "nocn",
            "listenTo": None,
            "routes": {"yes": [{"id": "t2"}]},  # No crewName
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
            route_method = getattr(flow, "route_nocn_yes_0", None)
            await route_method(None)

    @pytest.mark.asyncio
    async def test_route_listener_no_callbacks(self):
        """callbacks_param is None → skips callback setup."""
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
            "name": "nocb",
            "listenTo": None,
            "routes": {"yes": [{"id": "t2"}]},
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
                callbacks=None,
            )
            route_method = getattr(flow, "route_nocb_yes_0", None)
            await route_method(None)

    @pytest.mark.asyncio
    async def test_route_listener_empty_route_tasks(self):
        """Route with task IDs not in all_tasks → no listener created."""
        from src.services.flow_builder.modules.flow_builder import FlowBuilder

        p = _patches()
        task1 = make_task("t1")
        factory = p["FlowMethodFactory"]
        factory.create_starting_point_crew_method = MagicMock(
            return_value=_fake_start()(lambda self: "ok")
        )

        sp = [("starting_point_0", ["t1"], [task1], "Crew1", {})]
        router_cfg = {
            "name": "empty",
            "listenTo": None,
            "routes": {"yes": [{"id": "nonexistent"}]},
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
                {"t1": task1},
                flow_config={"state": {}, "persistence": {}},
            )
            # No route listener should exist since no tasks were found
            assert (
                not hasattr(flow, "route_empty_yes_0")
                or getattr(flow, "route_empty_yes_0", None) is None
            )
