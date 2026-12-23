"""``GET /groups/stats`` must be declared before ``GET /groups/{group_id}``.

Marketplace test 2026-12-21: the path parameter read "stats" as a group id (404).
"""

from src.api.group_router import router as group_router


class TestGroupStatsRoute:
    def test_stats_is_declared_before_the_group_id_route(self):
        paths = [
            getattr(route, "path", None)
            for route in group_router.routes
            if "GET" in getattr(route, "methods", set())
        ]
        stats = paths.index("/groups/stats")
        by_id = paths.index("/groups/{group_id}")
        assert stats < by_id, "/stats must come first, or it is read as a group id"
