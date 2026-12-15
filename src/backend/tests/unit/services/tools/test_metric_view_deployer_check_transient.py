"""MetricViewDeployerTool, mode check: a network that drops mid-run.

A transient failure (a broken or timed-out connection, HTTP 429 / 5xx) is sent again; a 403 or
a SQL error is an answer and is not. What still fails is "not checked", named in the answer,
and a session that cannot be opened on the network gives a check-shaped answer instead of an
error. No network: every statement goes through a fake executor, and sleeps are skipped.
"""

import json
from unittest.mock import MagicMock, patch

import pytest
import requests

from src.services.tools.metric_view_deployer_tool import MetricViewDeployerTool
from src.services.tools.metric_view_deployer_utils import transient
from src.services.tools.metric_view_deployer_utils.measure_check import (
    check_view_measures,
)
from src.services.tools.metric_view_deployer_utils.transient import (
    NOT_CHECKED,
    TransientFailure,
    retrying,
    session_error_is_transient,
)

YAML = """version: 0.1
source: main.shop.orders
dimensions:
  - name: region
    expr: region
measures:
  - name: total_revenue
    expr: SUM(amount)
  - name: order_count
    expr: COUNT(1)
"""
OK = {
    "success": True,
    "state": "SUCCEEDED",
    "data": {"result": {"data_array": [["1"]]}},
}


@pytest.fixture(autouse=True)
def _no_sleep():
    with patch.object(transient.time, "sleep"):
        yield


def _sequence(*outcomes):
    """A runner answering each call with the next outcome (an exception is raised)."""
    calls: list[str] = []
    queue = list(outcomes)

    def run(sql: str) -> dict:
        calls.append(sql)
        item = queue.pop(0) if queue else OK
        if isinstance(item, Exception):
            raise item
        return item

    run.calls = calls  # type: ignore[attr-defined]
    return run


class TestRetrying:
    def test_a_503_then_success_is_retried(self):
        run = _sequence({"success": False, "http_status": 503, "error": "busy"}, OK)
        assert retrying(run, sleep=lambda s: None)("SELECT 1") == OK
        assert len(run.calls) == 2

    def test_429_and_a_dropped_connection_are_retried(self):
        run = _sequence(
            {"success": False, "http_status": 429, "error": "slow down"},
            requests.ConnectionError("Max retries exceeded"),
            requests.Timeout("read timed out"),
            OK,
        )
        assert retrying(run, sleep=lambda s: None)("SELECT 1") == OK
        assert len(run.calls) == 4

    def test_a_403_is_not_retried(self):
        refused = {"success": False, "http_status": 403, "error": "IP access list"}
        run = _sequence(refused, OK)
        assert retrying(run, sleep=lambda s: None)("SELECT 1") == refused
        assert len(run.calls) == 1

    def test_a_sql_error_is_not_retried(self):
        error = {"success": False, "state": "FAILED", "error": "UNRESOLVED_COLUMN"}
        run = _sequence(error, OK)
        assert retrying(run, sleep=lambda s: None)("SELECT 1") == error
        assert len(run.calls) == 1

    def test_still_failing_raises_transient_failure(self):
        run = _sequence(*[requests.ConnectionError("down")] * 4)
        with pytest.raises(TransientFailure, match="ConnectionError after 4 attempts"):
            retrying(run, sleep=lambda s: None)("SELECT 1")

    def test_another_exception_is_not_swallowed(self):
        run = _sequence(ValueError("bad payload"))
        with pytest.raises(ValueError):
            retrying(run, sleep=lambda s: None)("SELECT 1")


def test_session_errors_on_the_network_are_transient_and_others_are_not():
    assert session_error_is_transient(
        "Authentication error: HTTPSConnectionPool: Max retries exceeded"
    )
    assert not session_error_is_transient("Untrusted host: example.com")
    assert not session_error_is_transient("Authentication failed")
    assert not session_error_is_transient("Authentication error: invalid client secret")


def test_a_measure_whose_statement_still_fails_is_not_checked_not_failing():
    def run(sql: str) -> dict:
        if "order_count" in sql:
            raise TransientFailure("ConnectionError after 4 attempts")
        return OK

    report = check_view_measures(run, "main.shop.v", ["total_revenue", "order_count"])
    assert report["failing"] == 0
    assert report[NOT_CHECKED] == 1
    assert report["per_measure"]["order_count"]["status"] == NOT_CHECKED
    assert report["per_measure"]["total_revenue"]["status"] == "ok"


def _run(executor, open_error: str | None = None) -> dict:
    tool = MetricViewDeployerTool()
    auth = MagicMock()
    auth.workspace_url = "https://test.azuredatabricks.net"
    auth.get_headers.return_value = {"Authorization": "Bearer t"}
    authenticate = (
        patch.object(
            tool, "_authenticate", side_effect=requests.ConnectionError(open_error)
        )
        if open_error
        else patch.object(tool, "_authenticate", return_value=auth)
    )
    with authenticate, patch.object(tool, "_execute_sql_sync", side_effect=executor):
        return json.loads(
            tool._run(
                yaml_specs_json=json.dumps({"fact_orders": YAML, "fact_returns": YAML}),
                warehouse_id="wh-1",
                mode="check",
            )
        )


class TestCheckMode:
    def test_a_blip_is_retried_and_every_measure_checked(self):
        state = {"n": 0}

        def executor(sql, url, wh, headers):
            state["n"] += 1
            if state["n"] == 2:
                raise requests.ConnectionError("Connection reset by peer")
            return OK

        data = _run(executor)
        assert data["summary"]["ok"] == 2
        assert "views_not_checked" not in data["summary"]
        assert "warnings" not in data

    def test_a_dropped_network_names_the_views_not_checked(self):
        def executor(sql, url, wh, headers):
            if "fact_returns" in sql:
                raise requests.ConnectionError("Max retries exceeded")
            return OK

        data = _run(executor)
        assert data["mode"] == "check"
        assert data["results"]["fact_orders"]["status"] == "ok"
        returns = data["results"]["fact_returns"]
        assert returns["status"] == NOT_CHECKED
        assert returns[NOT_CHECKED] == 2
        assert data["summary"]["views_not_checked"] == ["main.default.fact_returns"]
        assert "1 of 2 view(s) not checked" in data["warnings"][0]

    def test_no_session_on_the_network_gives_a_check_shaped_answer(self):
        data = _run(lambda *a: OK, open_error="Max retries exceeded with url")
        assert "error" not in data
        assert data["mode"] == "check"
        assert {r["status"] for r in data["results"].values()} == {NOT_CHECKED}
        assert data["summary"][NOT_CHECKED] == 2
        assert "2 of 2 view(s) not checked" in data["warnings"][0]

    def test_an_untrusted_host_is_still_an_error(self):
        tool = MetricViewDeployerTool()
        auth = MagicMock()
        auth.workspace_url = "https://example.com"
        with patch.object(tool, "_authenticate", return_value=auth):
            data = json.loads(
                tool._run(
                    yaml_specs_json=json.dumps({"fact_orders": YAML}),
                    warehouse_id="wh-1",
                    mode="check",
                )
            )
        assert "Untrusted host" in data["error"]
