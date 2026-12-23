"""``local.experiment_id``: a best-effort REST lookup that must never raise."""

from unittest.mock import patch

import httpx

from src.services.mlflow import local


def _response(status: int, payload: dict | None = None) -> httpx.Response:
    request = httpx.Request("GET", "http://mlflow.test/api")
    return httpx.Response(status, json=payload or {}, request=request)


def test_returns_experiment_id_on_success():
    with patch(
        "httpx.get",
        return_value=_response(200, {"experiment": {"experiment_id": "42"}}),
    ) as get:
        assert local.experiment_id("http://mlflow.test", "exp") == "42"
    assert get.call_args.kwargs["timeout"] == local.REACHABILITY_TIMEOUT


def test_missing_experiment_returns_empty_string():
    with patch("httpx.get", return_value=_response(404)):
        assert local.experiment_id("http://mlflow.test", "exp") == ""


def test_transport_failure_returns_empty_string():
    with patch("httpx.get", side_effect=httpx.ConnectError("refused")):
        assert local.experiment_id("http://mlflow.test", "exp") == ""


def test_non_http_scheme_degrades_to_empty_string():
    # httpx refuses file: URLs, so a bad uri can never read a local file.
    assert local.experiment_id("file:///etc", "exp") == ""
