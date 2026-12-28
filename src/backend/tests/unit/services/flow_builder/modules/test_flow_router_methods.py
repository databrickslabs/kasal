"""Router methods: which errors a condition may raise, and which it may not."""

from types import SimpleNamespace

import pytest

from src.services.flow_builder.modules import flow_router_methods
from src.services.flow_builder.modules.flow_router_methods import (
    RouterSpec,
    make_router_method,
    route_task_methods,
)


def _router(route_conditions=None, condition=None, routes=None):
    config = {
        "name": "r",
        "routes": routes if routes is not None else {"a": [], "b": []},
        "condition": condition,
        "routeConditions": route_conditions or {},
    }
    return make_router_method(RouterSpec.read(config, 0, {}, "starting_point_0"))


def _flow(**state):
    return SimpleNamespace(state=state)


class TestConditionErrors:
    @pytest.mark.parametrize(
        "broken",
        ["1 / 0", "undefined_name", "'abc'[10]", "len(1)", "(", "'x' + 1"],
    )
    def test_a_broken_condition_is_recorded_and_the_rest_still_run(self, broken):
        router = _router({"a": broken, "b": "True"})

        assert router(_flow()) == "b"

    def test_a_broken_legacy_condition_takes_no_route(self):
        router = _router(condition="1 / 0")

        assert router(_flow()) is None

    def test_a_crash_outside_the_condition_is_not_swallowed(self, monkeypatch):
        """Only the condition's own errors are caught.

        A failure building the evaluation context is Kasal's bug, and used to
        become "no route": the flow ended COMPLETED with its routed crews never
        run.
        """

        def broken_context(*_args):
            raise RuntimeError("context boom")

        monkeypatch.setattr(flow_router_methods, "build_eval_context", broken_context)
        router = _router({"a": "True"})

        with pytest.raises(RuntimeError, match="context boom"):
            router(_flow())


class TestRouting:
    def test_every_matching_route_is_taken(self):
        router = _router({"a": "True", "b": "True"})

        assert router(_flow()) == ["a", "b"]

    def test_no_match_takes_default_when_there_is_one(self):
        router = _router({"a": "False"}, routes={"a": [], "default": []})

        assert router(_flow()) == "default"

    def test_a_router_without_conditions_matches_by_value(self):
        router = _router(routes={"failed": [], "success": []})

        assert router(_flow(), success="false") == "failed"

    def test_the_router_lists_every_route_it_could_take(self):
        router = _router({"a": "True"})

        assert router._kasal_routes == ["a", "b"]
        assert router.__name__ == "router_r_0"


class TestRouteTaskMethods:
    def test_each_route_task_maps_to_its_route_listener(self):
        routers = [
            {"name": "r1", "routes": {"yes": [{"id": "t2"}], "no": [{"id": 3}]}},
            {"routes": {"go": [{"id": "t4"}, "not-a-task"]}},
        ]

        assert route_task_methods(routers) == {
            "t2": "route_r1_yes_0",
            "3": "route_r1_no_0",
            "t4": "route_router_1_go_1",
        }
