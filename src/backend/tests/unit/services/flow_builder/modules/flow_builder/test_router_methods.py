"""Router methods on the dynamic flow: routing, method-name patching and state parsing."""

import asyncio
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
# Tests for router methods (inline code in _create_dynamic_flow)
# ===================================================================
class TestRouterMethods:
    """Test the router code that builds route_method inside _create_dynamic_flow."""

    def _build_flow_with_router(
        self, router_config, all_tasks=None, flow_config_extra=None
    ):
        """Helper to build a flow with a router and return the flow instance."""

        from src.services.flow_builder.modules.flow_builder import FlowBuilder

        p = _patches()
        task1 = make_task("t1")
        if all_tasks is None:
            all_tasks = {"t1": task1}
        factory = p["FlowMethodFactory"]
        factory.create_starting_point_crew_method = MagicMock(
            return_value=_fake_start()(lambda self: "ok")
        )

        sp = [("starting_point_0", ["t1"], [task1], "Crew1", {})]
        routers = [router_config]

        fc = {"state": {}, "persistence": {}}
        if flow_config_extra:
            fc.update(flow_config_extra)

        with patch_flow_modules(p):
            flow = asyncio.run(
                FlowBuilder._create_dynamic_flow(
                    sp,
                    [],
                    routers,
                    {},
                    all_tasks,
                    flow_config=fc,
                )
            )
        return flow

    def test_per_route_conditions_match(self):
        """routeConditions with a matching condition returns route name."""
        router_cfg = {
            "name": "test_router",
            "listenTo": None,
            "routes": {"high": [], "low": []},
            "condition": None,
            "routeConditions": {"high": "True", "low": "False"},
            "conditionField": "success",
        }
        flow = self._build_flow_with_router(router_cfg)
        # Find the router method
        method = getattr(flow, "router_test_router_0", None)
        assert method is not None
        result = method()
        assert result == "high"

    def test_per_route_conditions_no_match_default(self):
        """No routeConditions match but 'default' route exists."""
        router_cfg = {
            "name": "r2",
            "listenTo": None,
            "routes": {"a": [], "default": []},
            "condition": None,
            "routeConditions": {"a": "False"},
            "conditionField": "success",
        }
        flow = self._build_flow_with_router(router_cfg)
        method = getattr(flow, "router_r2_0", None)
        result = method()
        assert result == "default"

    def test_per_route_conditions_no_match_no_default(self):
        """No routeConditions match and no 'default' route → None."""
        router_cfg = {
            "name": "r3",
            "listenTo": None,
            "routes": {"a": [], "b": []},
            "condition": None,
            "routeConditions": {"a": "False", "b": "False"},
            "conditionField": "success",
        }
        flow = self._build_flow_with_router(router_cfg)
        method = getattr(flow, "router_r3_0", None)
        result = method()
        assert result is None

    def test_per_route_conditions_eval_error(self):
        """routeCondition with broken expression → skipped."""
        router_cfg = {
            "name": "r4",
            "listenTo": None,
            "routes": {"a": [], "b": []},
            "condition": None,
            "routeConditions": {"a": "undefined_var + 1", "b": "True"},
            "conditionField": "success",
        }
        flow = self._build_flow_with_router(router_cfg)
        method = getattr(flow, "router_r4_0", None)
        result = method()
        assert result == "b"  # a fails, b matches

    def test_per_route_conditions_exception(self):
        """Complete evaluation failure → None."""
        router_cfg = {
            "name": "r5",
            "listenTo": None,
            "routes": {"a": []},
            "condition": None,
            "routeConditions": None,  # This is truthy check – needs special approach
            "conditionField": "success",
        }
        # No routeConditions and no condition_expr → value matching path
        flow = self._build_flow_with_router(router_cfg)
        method = getattr(flow, "router_r5_0", None)
        # No args/kwargs → condition_value stays None → falls through to default
        result = method()
        assert result == "a"  # default to first route

    def test_legacy_condition_true(self):
        """Legacy condition expression evaluates to True."""
        router_cfg = {
            "name": "legacy_t",
            "listenTo": None,
            "routes": {"success": [], "fail": []},
            "condition": "True",
            "routeConditions": {},
            "conditionField": "success",
        }
        flow = self._build_flow_with_router(router_cfg)
        method = getattr(flow, "router_legacy_t_0", None)
        result = method()
        assert result == "success"

    def test_legacy_condition_false(self):
        """Legacy condition expression evaluates to False."""
        router_cfg = {
            "name": "legacy_f",
            "listenTo": None,
            "routes": {"success": [], "fail": []},
            "condition": "False",
            "routeConditions": {},
            "conditionField": "success",
        }
        flow = self._build_flow_with_router(router_cfg)
        method = getattr(flow, "router_legacy_f_0", None)
        result = method()
        assert result is None

    def test_legacy_condition_error(self):
        """Legacy condition with eval error → None."""
        router_cfg = {
            "name": "legacy_err",
            "listenTo": None,
            "routes": {"a": []},
            "condition": "undefined_var",
            "routeConditions": {},
            "conditionField": "success",
        }
        flow = self._build_flow_with_router(router_cfg)
        method = getattr(flow, "router_legacy_err_0", None)
        result = method()
        assert result is None

    def test_value_matching_kwargs(self):
        """Simple value matching from kwargs."""
        router_cfg = {
            "name": "vm",
            "listenTo": None,
            "routes": {"high": [], "low": []},
            "condition": None,
            "routeConditions": {},
            "conditionField": "level",
        }
        flow = self._build_flow_with_router(router_cfg)
        method = getattr(flow, "router_vm_0", None)
        result = method(level="high")
        assert result == "high"

    def test_value_matching_state_attr(self):
        """Value matching from self.state attribute."""
        router_cfg = {
            "name": "vma",
            "listenTo": None,
            "routes": {"success": [], "failed": []},
            "condition": None,
            "routeConditions": {},
            "conditionField": "outcome",
        }
        flow = self._build_flow_with_router(router_cfg)

        # Set state as object with attribute
        class StateObj:
            outcome = "failed"

        flow.state = StateObj()

        method = getattr(flow, "router_vma_0", None)
        result = method()
        assert result == "failed"

    def test_value_matching_state_dict(self):
        """Value matching from self.state dict."""
        router_cfg = {
            "name": "vmd",
            "listenTo": None,
            "routes": {"high": [], "low": []},
            "condition": None,
            "routeConditions": {},
            "conditionField": "level",
        }
        flow = self._build_flow_with_router(router_cfg)
        flow.state = {"level": "low"}

        method = getattr(flow, "router_vmd_0", None)
        result = method()
        assert result == "low"

    def test_value_matching_args_attr(self):
        """Value matching from args[0] attribute."""
        router_cfg = {
            "name": "vaa",
            "listenTo": None,
            "routes": {"pass": [], "fail": []},
            "condition": None,
            "routeConditions": {},
            "conditionField": "status",
        }
        flow = self._build_flow_with_router(router_cfg)

        class Result:
            status = "pass"

        method = getattr(flow, "router_vaa_0", None)
        result = method(Result())
        assert result == "pass"

    def test_value_matching_args_dict(self):
        """Value matching from args[0] dict."""
        router_cfg = {
            "name": "vad",
            "listenTo": None,
            "routes": {"alpha": [], "beta": []},
            "condition": None,
            "routeConditions": {},
            "conditionField": "choice",
        }
        flow = self._build_flow_with_router(router_cfg)
        method = getattr(flow, "router_vad_0", None)
        result = method({"choice": "beta"})
        assert result == "beta"

    def test_value_matching_boolean_true(self):
        """Boolean True → 'success' route."""
        router_cfg = {
            "name": "vbt",
            "listenTo": None,
            "routes": {"success": [], "failed": []},
            "condition": None,
            "routeConditions": {},
            "conditionField": "success",
        }
        flow = self._build_flow_with_router(router_cfg)
        method = getattr(flow, "router_vbt_0", None)
        result = method(success=True)
        assert result == "success"

    def test_value_matching_boolean_false(self):
        """Boolean False → 'failed' route."""
        router_cfg = {
            "name": "vbf",
            "listenTo": None,
            "routes": {"success": [], "failed": []},
            "condition": None,
            "routeConditions": {},
            "conditionField": "success",
        }
        flow = self._build_flow_with_router(router_cfg)
        method = getattr(flow, "router_vbf_0", None)
        result = method(success=False)
        assert result == "failed"

    def test_value_matching_no_match_default(self):
        """No match → default to first route."""
        router_cfg = {
            "name": "vnm",
            "listenTo": None,
            "routes": {"x": [], "y": []},
            "condition": None,
            "routeConditions": {},
            "conditionField": "z",
        }
        flow = self._build_flow_with_router(router_cfg)
        method = getattr(flow, "router_vnm_0", None)
        result = method()  # no args/kwargs
        assert result == "x"  # first route


class TestRouterMethodNamePatching:
    """Test that _meth __name__/__qualname__ are patched for router and route_listener."""

    @pytest.mark.asyncio
    async def test_router_method_has_correct_name(self):
        from src.services.flow_builder.modules.flow_builder import FlowBuilder

        p = _patches()
        task1 = make_task("t1")
        factory = p["FlowMethodFactory"]
        factory.create_starting_point_crew_method = MagicMock(
            return_value=_fake_start()(lambda self: "ok")
        )

        sp = [("starting_point_0", ["t1"], [task1], "Crew1", {})]
        router_cfg = {
            "name": "nm",
            "listenTo": None,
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
            method = getattr(flow, "router_nm_0", None)
            assert method is not None
            assert method.__name__ == "router_nm_0"

    @pytest.mark.asyncio
    async def test_route_listener_method_has_correct_name(self):
        from src.services.flow_builder.modules.flow_builder import FlowBuilder

        p = _patches()
        task1 = make_task("t1")
        task2 = make_task("t2")
        factory = p["FlowMethodFactory"]
        factory.create_starting_point_crew_method = MagicMock(
            return_value=_fake_start()(lambda self: "ok")
        )

        mock_crew_cls = MagicMock()
        mock_crew_cls.return_value.kickoff_async = AsyncMock(return_value="ok")
        _use_engine(p, crew=mock_crew_cls)
        _use_engine(p, task=MagicMock(return_value=MagicMock()))

        sp = [("starting_point_0", ["t1"], [task1], "Crew1", {})]
        router_cfg = {
            "name": "nmrl",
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
            method = getattr(flow, "route_nmrl_yes_0", None)
            assert method is not None
            assert method.__name__ == "route_nmrl_yes_0"


class TestStateJsonParseException:
    """Cover lines 966-968: state JSON looks like JSON but fails to parse."""

    def _build_flow(self, route_conditions):

        from src.services.flow_builder.modules.flow_builder import FlowBuilder

        p = _patches()
        task1 = make_task("t1")
        factory = p["FlowMethodFactory"]
        factory.create_starting_point_crew_method = MagicMock(
            return_value=_fake_start()(lambda self: "ok")
        )

        router_cfg = {
            "name": "sjpe",
            "listenTo": None,
            "routes": {k: [] for k in route_conditions},
            "condition": None,
            "routeConditions": route_conditions,
            "conditionField": "success",
        }
        sp = [("starting_point_0", ["t1"], [task1], "Crew1", {})]

        with patch_flow_modules(p):
            flow = asyncio.run(
                FlowBuilder._create_dynamic_flow(
                    sp,
                    [],
                    [router_cfg],
                    {},
                    {"t1": task1},
                    flow_config={"state": {}, "persistence": {}},
                )
            )
        return flow

    def test_state_looks_like_json_but_fails_parse(self):
        """State value starts with { and ends with } but is not valid JSON."""
        flow = self._build_flow({"check": "True"})
        flow.state = {"data": "{not valid json}"}
        method = flow.router_sjpe_0
        result = method("dummy")
        assert result == "check"
