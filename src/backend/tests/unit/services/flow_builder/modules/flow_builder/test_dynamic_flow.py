"""The dynamic flow class: construction, start methods and listeners."""

from unittest.mock import MagicMock

import pytest

from tests.unit.helpers.harness_double import (
    _fake_listen,
    _fake_start,
    _patches,
    patch_flow_modules,
)

from .support import make_task


# ===================================================================
# Tests for _create_dynamic_flow
# ===================================================================
class TestCreateDynamicFlowInit:
    """Test __init__ creation with state enabled/disabled."""

    @pytest.mark.asyncio
    async def test_state_disabled(self):
        from src.services.flow_builder.modules.flow_builder import FlowBuilder

        p = _patches()
        task1 = make_task("t1")

        sp = [("starting_point_0", ["t1"], [task1], "Crew1", {})]
        factory = p["FlowMethodFactory"]
        factory.create_starting_point_crew_method = MagicMock(
            return_value=_fake_start()(lambda self: "ok")
        )

        with patch_flow_modules(p):
            flow = await FlowBuilder._create_dynamic_flow(
                sp,
                [],
                [],
                {},
                {"t1": task1},
                flow_config={"state": {"enabled": False}, "persistence": {}},
            )
            assert flow is not None

    @pytest.mark.asyncio
    async def test_state_enabled_with_initial_values(self):
        from src.services.flow_builder.modules.flow_builder import FlowBuilder

        p = _patches()
        task1 = make_task("t1")

        sp = [("starting_point_0", ["t1"], [task1], "Crew1", {})]
        factory = p["FlowMethodFactory"]
        factory.create_starting_point_crew_method = MagicMock(
            return_value=_fake_start()(lambda self: "ok")
        )

        with patch_flow_modules(p):
            flow = await FlowBuilder._create_dynamic_flow(
                sp,
                [],
                [],
                {},
                {"t1": task1},
                flow_config={
                    "state": {
                        "enabled": True,
                        "type": "unstructured",
                        "initialValues": {"x": 1},
                    },
                    "persistence": {},
                },
            )
            assert flow is not None
            assert flow.state.get("x") == 1


class TestCreateDynamicFlowStartMethods:
    """Start method creation paths."""

    @pytest.mark.asyncio
    async def test_skip_crew_with_checkpoint(self):
        from src.services.flow_builder.modules.flow_builder import FlowBuilder

        p = _patches()
        task1 = make_task("t1")
        factory = p["FlowMethodFactory"]
        factory.create_skipped_crew_method = MagicMock(
            return_value=_fake_start()(lambda self: "skipped")
        )

        sp = [("starting_point_0", ["t1"], [task1], "Crew1", {})]

        with patch_flow_modules(p):
            flow = await FlowBuilder._create_dynamic_flow(
                sp,
                [],
                [],
                {},
                {"t1": task1},
                flow_config={
                    "state": {},
                    "persistence": {},
                    "startingPoints": [{"taskId": "t1", "crewName": "FrontendCrew"}],
                },
                resume_from_crew_sequence=2,
                checkpoint_outputs={"FrontendCrew": "prev output"},
            )
            assert flow is not None
            factory.create_skipped_crew_method.assert_called_once()

    @pytest.mark.asyncio
    async def test_skip_crew_no_checkpoint_output(self):
        from src.services.flow_builder.modules.flow_builder import FlowBuilder

        p = _patches()
        task1 = make_task("t1")
        factory = p["FlowMethodFactory"]
        factory.create_skipped_crew_method = MagicMock(
            return_value=_fake_start()(lambda self: "skipped")
        )

        sp = [("starting_point_0", ["t1"], [task1], "Crew1", {})]

        with patch_flow_modules(p):
            flow = await FlowBuilder._create_dynamic_flow(
                sp,
                [],
                [],
                {},
                {"t1": task1},
                flow_config={"state": {}, "persistence": {}},
                resume_from_crew_sequence=2,
                checkpoint_outputs={"OtherCrew": "data"},
            )
            assert flow is not None

    @pytest.mark.asyncio
    async def test_skip_crew_no_checkpoint_outputs_dict(self):
        from src.services.flow_builder.modules.flow_builder import FlowBuilder

        p = _patches()
        task1 = make_task("t1")
        factory = p["FlowMethodFactory"]
        factory.create_skipped_crew_method = MagicMock(
            return_value=_fake_start()(lambda self: "skipped")
        )

        sp = [("starting_point_0", ["t1"], [task1], "Crew1", {})]

        with patch_flow_modules(p):
            flow = await FlowBuilder._create_dynamic_flow(
                sp,
                [],
                [],
                {},
                {"t1": task1},
                flow_config={"state": {}, "persistence": {}},
                resume_from_crew_sequence=2,
                checkpoint_outputs=None,
            )
            assert flow is not None

    @pytest.mark.asyncio
    async def test_crew_with_tasks(self):
        from src.services.flow_builder.modules.flow_builder import FlowBuilder

        p = _patches()
        task1 = make_task("t1")
        factory = p["FlowMethodFactory"]
        factory.create_starting_point_crew_method = MagicMock(
            return_value=_fake_start()(lambda self: "result")
        )

        sp = [("starting_point_0", ["t1"], [task1], "Crew1", {})]

        with patch_flow_modules(p):
            await FlowBuilder._create_dynamic_flow(
                sp,
                [],
                [],
                {},
                {"t1": task1},
                flow_config={"state": {}, "persistence": {}},
            )
            factory.create_starting_point_crew_method.assert_called_once()

    @pytest.mark.asyncio
    async def test_crew_no_tasks(self):
        from src.services.flow_builder.modules.flow_builder import FlowBuilder

        p = _patches()
        sp = [("starting_point_0", ["t1"], [], "EmptyCrew", {})]

        with patch_flow_modules(p):
            flow = await FlowBuilder._create_dynamic_flow(
                sp,
                [],
                [],
                {},
                {},
                flow_config={"state": {}, "persistence": {}},
            )
            assert flow is not None

    @pytest.mark.asyncio
    async def test_frontend_crew_name_lookup(self):
        """Starting point uses crewName from frontend config."""
        from src.services.flow_builder.modules.flow_builder import FlowBuilder

        p = _patches()
        task1 = make_task("t1")
        factory = p["FlowMethodFactory"]
        factory.create_starting_point_crew_method = MagicMock(
            return_value=_fake_start()(lambda self: "ok")
        )

        sp = [("starting_point_0", ["t1"], [task1], "db_name", {})]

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
                    "startingPoints": [{"taskId": "t1", "crewName": "FrontendName"}],
                },
            )
            # Verify factory called with frontend name
            call_kwargs = factory.create_starting_point_crew_method.call_args
            assert (
                call_kwargs[1]["crew_name"] == "FrontendName"
                or call_kwargs.kwargs.get("crew_name") == "FrontendName"
            )


class TestCreateDynamicFlowListeners:
    """Listener method creation paths."""

    @pytest.mark.asyncio
    async def test_listener_no_tasks_skipped(self):
        from src.services.flow_builder.modules.flow_builder import FlowBuilder

        p = _patches()
        task1 = make_task("t1")
        factory = p["FlowMethodFactory"]
        factory.create_starting_point_crew_method = MagicMock(
            return_value=_fake_start()(lambda self: "ok")
        )

        sp = [("starting_point_0", ["t1"], [task1], "Crew1", {})]
        # Listener with no tasks
        listeners = [("listen_1", "crew2", ["t2"], [], "Crew2", ["t1"], "NONE", {})]

        with patch_flow_modules(p):
            flow = await FlowBuilder._create_dynamic_flow(
                sp,
                listeners,
                [],
                {},
                {"t1": task1},
                flow_config={"state": {}, "persistence": {}, "listeners": []},
            )
            assert flow is not None

    @pytest.mark.asyncio
    async def test_listener_no_listen_targets_skipped(self):
        from src.services.flow_builder.modules.flow_builder import FlowBuilder

        p = _patches()
        task1 = make_task("t1")
        task2 = make_task("t2")
        factory = p["FlowMethodFactory"]
        factory.create_starting_point_crew_method = MagicMock(
            return_value=_fake_start()(lambda self: "ok")
        )

        sp = [("starting_point_0", ["t1"], [task1], "Crew1", {})]
        # Listener with tasks but no listen targets
        listeners = [("listen_1", "crew2", ["t2"], [task2], "Crew2", [], "NONE", {})]

        with patch_flow_modules(p):
            flow = await FlowBuilder._create_dynamic_flow(
                sp,
                listeners,
                [],
                {},
                {"t1": task1, "t2": task2},
                flow_config={"state": {}, "persistence": {}, "listeners": []},
            )
            assert flow is not None

    @pytest.mark.asyncio
    async def test_listener_matches_starting_point(self):
        from src.services.flow_builder.modules.flow_builder import FlowBuilder

        p = _patches()
        task1 = make_task("t1")
        task2 = make_task("t2")
        factory = p["FlowMethodFactory"]
        factory.create_starting_point_crew_method = MagicMock(
            return_value=_fake_start()(lambda self: "ok")
        )
        factory.create_listener_method = MagicMock(
            return_value=_fake_listen("starting_point_0")(lambda self, x: "listened")
        )

        sp = [("starting_point_0", ["t1"], [task1], "Crew1", {})]
        listeners = [
            ("listen_1", "crew2", ["t2"], [task2], "Crew2", ["t1"], "NONE", {})
        ]

        with patch_flow_modules(p):
            await FlowBuilder._create_dynamic_flow(
                sp,
                listeners,
                [],
                {},
                {"t1": task1, "t2": task2},
                flow_config={"state": {}, "persistence": {}, "listeners": []},
            )
            factory.create_listener_method.assert_called_once()

    @pytest.mark.asyncio
    async def test_listener_matches_other_listener(self):
        """Listener chaining – listener B listens to listener A."""
        from src.services.flow_builder.modules.flow_builder import FlowBuilder

        p = _patches()
        task1 = make_task("t1")
        task2 = make_task("t2")
        task3 = make_task("t3")
        factory = p["FlowMethodFactory"]
        factory.create_starting_point_crew_method = MagicMock(
            return_value=_fake_start()(lambda self: "ok")
        )
        factory.create_listener_method = MagicMock(
            return_value=_fake_listen("listen_1")(lambda self, x: "chained")
        )

        sp = [("starting_point_0", ["t1"], [task1], "Crew1", {})]
        listeners = [
            ("listen_1", "crew2", ["t2"], [task2], "Crew2", ["t1"], "NONE", {}),
            # listen_2 listens to t2 (from listen_1), but t2 is NOT in starting_points
            ("listen_2", "crew3", ["t3"], [task3], "Crew3", ["t2"], "NONE", {}),
        ]

        with patch_flow_modules(p):
            flow = await FlowBuilder._create_dynamic_flow(
                sp,
                listeners,
                [],
                {},
                {"t1": task1, "t2": task2, "t3": task3},
                flow_config={"state": {}, "persistence": {}, "listeners": []},
            )
            assert flow is not None

    @pytest.mark.asyncio
    async def test_listener_and_condition(self):
        from src.services.flow_builder.modules.flow_builder import FlowBuilder

        p = _patches()
        task1 = make_task("t1")
        task1b = make_task("t1b")
        task2 = make_task("t2")
        factory = p["FlowMethodFactory"]
        factory.create_starting_point_crew_method = MagicMock(
            return_value=_fake_start()(lambda self: "ok")
        )
        factory.create_listener_method = MagicMock(
            return_value=_fake_listen("starting_point_0")(lambda self, x: "and_result")
        )

        sp = [
            ("starting_point_0", ["t1"], [task1], "Crew1", {}),
            ("starting_point_1", ["t1b"], [task1b], "Crew1b", {}),
        ]
        # Listener with AND condition and multiple matching listen targets
        listeners = [
            ("listen_1", "crew2", ["t2"], [task2], "Crew2", ["t1", "t1b"], "AND", {})
        ]

        with patch_flow_modules(p):
            flow = await FlowBuilder._create_dynamic_flow(
                sp,
                listeners,
                [],
                {},
                {"t1": task1, "t1b": task1b, "t2": task2},
                flow_config={"state": {}, "persistence": {}, "listeners": []},
            )
            assert flow is not None

    @pytest.mark.asyncio
    async def test_listener_or_condition(self):
        from src.services.flow_builder.modules.flow_builder import FlowBuilder

        p = _patches()
        task1 = make_task("t1")
        task1b = make_task("t1b")
        task2 = make_task("t2")
        factory = p["FlowMethodFactory"]
        factory.create_starting_point_crew_method = MagicMock(
            return_value=_fake_start()(lambda self: "ok")
        )
        factory.create_listener_method = MagicMock(
            return_value=_fake_listen("starting_point_0")(lambda self, x: "or_result")
        )

        sp = [
            ("starting_point_0", ["t1"], [task1], "Crew1", {}),
            ("starting_point_1", ["t1b"], [task1b], "Crew1b", {}),
        ]
        listeners = [
            ("listen_1", "crew2", ["t2"], [task2], "Crew2", ["t1", "t1b"], "OR", {})
        ]

        with patch_flow_modules(p):
            flow = await FlowBuilder._create_dynamic_flow(
                sp,
                listeners,
                [],
                {},
                {"t1": task1, "t1b": task1b, "t2": task2},
                flow_config={"state": {}, "persistence": {}, "listeners": []},
            )
            assert flow is not None

    @pytest.mark.asyncio
    async def test_listener_frontend_crew_name_lookup(self):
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
                    "listeners": [{"crewId": "crew2", "name": "FrontendListener"}],
                },
            )
            assert flow is not None

    @pytest.mark.asyncio
    async def test_listener_skip_checkpoint_resume(self):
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
                checkpoint_outputs={"Crew2": "cached"},
            )
            assert flow is not None

    @pytest.mark.asyncio
    async def test_listener_skip_no_checkpoint_output(self):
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
                checkpoint_outputs=None,
            )
            assert flow is not None
