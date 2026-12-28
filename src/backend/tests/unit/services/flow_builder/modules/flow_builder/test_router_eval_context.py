"""The router's evaluation context and the merge helpers that build it."""

import asyncio
from unittest.mock import MagicMock

from tests.unit.helpers.harness_double import _fake_start, _patches, patch_flow_modules

from .support import make_task


class TestRouterBuildEvalContext:
    """Test build_eval_context inside the router's route_method."""

    def _build_flow_with_per_route(self, route_conditions, routes=None):
        """Build flow with per-route conditions to exercise build_eval_context."""

        from src.services.flow_builder.modules.flow_builder import FlowBuilder

        p = _patches()
        task1 = make_task("t1")
        factory = p["FlowMethodFactory"]
        factory.create_starting_point_crew_method = MagicMock(
            return_value=_fake_start()(lambda self: "ok")
        )

        if routes is None:
            routes = {k: [] for k in route_conditions}

        router_cfg = {
            "name": "ctx",
            "listenTo": None,
            "routes": routes,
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

    def test_eval_context_with_state(self):
        """State is added to eval context."""
        flow = self._build_flow_with_per_route({"yes": "state.get('x') == 1"})
        flow.state = {"x": 1}
        method = flow.router_ctx_0
        result = method()
        assert result == "yes"

    def test_eval_context_with_args_result(self):
        """args[0] is added as 'result' to eval context."""
        flow = self._build_flow_with_per_route({"match": "result == 'hello'"})
        method = flow.router_ctx_0
        result = method("hello")
        assert result == "match"

    def test_eval_context_crew_output_raw_json(self):
        """CrewOutput with .raw JSON object is parsed into context."""
        flow = self._build_flow_with_per_route({"check": "score > 50"})
        crew_output = MagicMock(pydantic=None, json_dict=None)
        crew_output.raw = '{"score": 75}'
        method = flow.router_ctx_0
        result = method(crew_output)
        assert result == "check"

    def test_eval_context_crew_output_raw_json_array(self):
        """CrewOutput with .raw JSON array parses first item."""
        flow = self._build_flow_with_per_route({"check": "score > 50"})
        crew_output = MagicMock(pydantic=None, json_dict=None)
        crew_output.raw = '[{"score": 75}]'
        method = flow.router_ctx_0
        result = method(crew_output)
        assert result == "check"

    def test_eval_context_crew_output_raw_not_json(self):
        """CrewOutput with .raw that is not JSON → skipped."""
        flow = self._build_flow_with_per_route(
            {"check": "True"}, routes={"check": [], "fallback": []}
        )
        crew_output = MagicMock()
        crew_output.raw = "just plain text"
        method = flow.router_ctx_0
        result = method(crew_output)
        assert result == "check"

    def test_eval_context_string_result_json(self):
        """String arg that looks like JSON is parsed."""
        flow = self._build_flow_with_per_route({"check": "value == 42"})
        method = flow.router_ctx_0
        result = method('{"value": 42}')
        assert result == "check"

    def test_eval_context_string_result_not_json(self):
        """String arg that is not JSON → no parse."""
        flow = self._build_flow_with_per_route({"check": "True"})
        method = flow.router_ctx_0
        result = method("plain text")
        assert result == "check"

    def test_eval_context_dict_arg(self):
        """Dict arg is merged into context."""
        flow = self._build_flow_with_per_route({"check": "x == 1"})
        method = flow.router_ctx_0
        result = method({"x": 1})
        assert result == "check"

    def test_eval_context_obj_arg(self):
        """Object arg has __dict__ merged into context."""
        flow = self._build_flow_with_per_route({"check": "x == 1"})

        class Obj:
            def __init__(self):
                self.x = 1

        method = flow.router_ctx_0
        result = method(Obj())
        assert result == "check"

    def test_eval_context_state_json_values(self):
        """JSON string values in state are parsed and merged."""
        flow = self._build_flow_with_per_route({"check": "number == 43"})
        flow.state = {"Random Number": '{"number": 43}'}
        method = flow.router_ctx_0
        # Pass a dummy arg so strip_code_fences/looks_like_json are defined
        result = method("dummy")
        assert result == "check"

    def test_eval_context_state_code_fences(self):
        """JSON wrapped in code fences is parsed."""
        flow = self._build_flow_with_per_route({"check": "val == 7"})
        flow.state = {"data": '```json\n{"val": 7}\n```'}
        method = flow.router_ctx_0
        result = method("dummy")
        assert result == "check"

    def test_eval_context_state_invalid_json(self):
        """Invalid JSON in state is silently ignored."""
        flow = self._build_flow_with_per_route({"check": "True"})
        flow.state = {"bad": '{"incomplete'}
        method = flow.router_ctx_0
        result = method("dummy")
        assert result == "check"

    def test_eval_context_kwargs(self):
        """kwargs are merged into context."""
        flow = self._build_flow_with_per_route({"check": "x == 5"})
        method = flow.router_ctx_0
        result = method(x=5)
        assert result == "check"

    def test_eval_context_safe_helpers(self):
        """Safe int/float/str/len helpers work in conditions."""
        flow = self._build_flow_with_per_route({"check": "int('42') == 42"})
        method = flow.router_ctx_0
        result = method()
        assert result == "check"

    def test_eval_context_auto_convert_string_int(self):
        """String numeric values auto-converted to int."""
        flow = self._build_flow_with_per_route({"check": "score > 50"})
        crew_output = MagicMock(pydantic=None, json_dict=None)
        crew_output.raw = '{"score": "75"}'
        method = flow.router_ctx_0
        result = method(crew_output)
        assert result == "check"

    def test_eval_context_auto_convert_string_float(self):
        """String float values auto-converted to float."""
        flow = self._build_flow_with_per_route({"check": "score > 50"})
        crew_output = MagicMock(pydantic=None, json_dict=None)
        crew_output.raw = '{"score": "75.5"}'
        method = flow.router_ctx_0
        result = method(crew_output)
        assert result == "check"

    def test_eval_context_code_fences_raw(self):
        """Code fences in raw output stripped before JSON parse."""
        flow = self._build_flow_with_per_route({"check": "x == 1"})
        crew_output = MagicMock(pydantic=None, json_dict=None)
        crew_output.raw = '```json\n{"x": 1}\n```'
        method = flow.router_ctx_0
        result = method(crew_output)
        assert result == "check"

    def test_eval_context_no_state(self):
        """Flow without state attribute uses empty dict."""
        flow = self._build_flow_with_per_route({"check": "True"})
        if hasattr(flow, "state"):
            del flow.state
        method = flow.router_ctx_0
        result = method()
        assert result == "check"

    def test_safe_int_invalid(self):
        """safe_int with invalid value returns default."""
        flow = self._build_flow_with_per_route({"check": "int('abc', 0) == 0"})
        method = flow.router_ctx_0
        result = method()
        assert result == "check"

    def test_safe_float_invalid(self):
        """safe_float with invalid value returns default."""
        flow = self._build_flow_with_per_route({"check": "float('abc', 0.0) == 0.0"})
        method = flow.router_ctx_0
        result = method()
        assert result == "check"


class TestMergeHelpers:
    """Test merge_parsed_json and strip_code_fences inside build_eval_context."""

    def _build(self, route_conditions):

        from src.services.flow_builder.modules.flow_builder import FlowBuilder

        p = _patches()
        task1 = make_task("t1")
        factory = p["FlowMethodFactory"]
        factory.create_starting_point_crew_method = MagicMock(
            return_value=_fake_start()(lambda self: "ok")
        )

        router_cfg = {
            "name": "merge",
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

    def test_json_array_non_dict_items(self):
        """JSON array with non-dict items → items stored but not merged."""
        flow = self._build({"check": "len(items) == 3"})
        crew_output = MagicMock(pydantic=None, json_dict=None)
        crew_output.raw = "[1, 2, 3]"
        method = flow.router_merge_0
        result = method(crew_output)
        assert result == "check"

    def test_state_json_array_first_item(self):
        """State value is JSON array → first item merged."""
        flow = self._build({"check": "name == 'alice'"})
        flow.state = {"data": '[{"name": "alice"}]'}
        method = flow.router_merge_0
        result = method("dummy")  # need arg so strip_code_fences is defined
        assert result == "check"

    def test_crew_output_raw_invalid_json(self):
        """CrewOutput .raw looks like JSON but isn't valid → silently skipped."""
        flow = self._build({"check": "True"})
        crew_output = MagicMock()
        crew_output.raw = "{invalid json}"
        method = flow.router_merge_0
        result = method(crew_output)
        assert result == "check"

    def test_string_arg_invalid_json(self):
        """String arg looks like JSON but invalid → silently skipped."""
        flow = self._build({"check": "True"})
        method = flow.router_merge_0
        result = method("{bad json}")
        assert result == "check"

    def test_no_args_no_state(self):
        """No args and no special state → still works."""
        flow = self._build({"check": "True"})
        method = flow.router_merge_0
        result = method()
        assert result == "check"

    def test_strip_code_fences_no_newline(self):
        """Code fences without newline after first ``` → strips all."""
        flow = self._build({"check": "True"})
        flow.state = {"data": '```{"x": 1}```'}
        method = flow.router_merge_0
        result = method("dummy")  # need arg so strip_code_fences is defined
        assert result == "check"

    def test_string_result_code_fences(self):
        """String result with code fences parsed."""
        flow = self._build({"check": "val == 5"})
        method = flow.router_merge_0
        result = method('```json\n{"val": 5}\n```')
        assert result == "check"

    def test_auto_convert_non_numeric_string(self):
        """String that is not numeric stays as string."""
        flow = self._build({"check": "name == 'hello'"})
        crew_output = MagicMock(pydantic=None, json_dict=None)
        crew_output.raw = '{"name": "hello"}'
        method = flow.router_merge_0
        result = method(crew_output)
        assert result == "check"
