"""A literal route is reachable: no earlier parameterised route swallows it.

Starlette tries routes in registration order and takes the first FULL match.
``GET /executions/history`` was registered after ``GET /executions/{execution_id}``
(executions_router was included before execution_history_router), so it was
served as the run "history" and 404'd. ``GET /schedules/jobs`` was declared
after ``GET /schedules/{schedule_id}`` and answered 422 ("jobs" is not an int).
"""

import pytest
from starlette.routing import compile_path

from src.api import api_router


def _flatten(routes):
    """Every route in the order Starlette tries them, with its full path."""
    for route in routes:
        candidates = getattr(route, "effective_candidates", None)
        if candidates is not None:  # an included router (FastAPI >= 0.14x)
            yield from _flatten(candidates())
            continue
        path = getattr(route, "path", None)
        endpoint = getattr(route, "endpoint", None)
        methods = getattr(route, "methods", None) or getattr(
            getattr(route, "original_route", None), "methods", None
        )
        if path and endpoint and methods:
            yield path, set(methods), endpoint


def _first_match(method: str, path: str):
    for route_path, methods, endpoint in _flatten(api_router.routes):
        regex, _, _ = compile_path(route_path)
        if method in methods and regex.match(path):
            return endpoint
    return None


@pytest.mark.parametrize(
    "method, path, endpoint",
    [
        ("GET", "/executions/history", "get_execution_history"),
        ("GET", "/schedules/jobs", "get_all_jobs"),
        # The routes they were shadowed by still answer their own paths.
        ("GET", "/executions/abc-123", "get_execution_status"),
        ("GET", "/schedules/7", "get_schedule"),
    ],
)
def test_route_reaches_its_endpoint(method, path, endpoint):
    found = _first_match(method, path)
    assert found is not None, path
    assert found.__name__ == endpoint
