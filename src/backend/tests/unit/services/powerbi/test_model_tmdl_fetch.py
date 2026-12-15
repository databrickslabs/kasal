"""The semantic model's TMDL definition: a transient failure is asked again, and a failure is
never silent.

The live config run of 2026-12-15 lost the model definition once: ``fetch_tmdl_parts`` returned
``None`` on the failed call and the config came out with no fiscal calendar and no measure
description (``measures_with_tmdl_description: 0``), looking complete. Every HTTP call is faked;
no time is spent sleeping.
"""

import json
from unittest.mock import patch

import requests

from src.services.powerbi import fabric_definition, pipeline_config

WS = "11111111-2222-3333-4444-555555555555"
DS = "66666666-7777-8888-9999-000000000000"
LOCATION = "https://api.fabric.microsoft.com/v1/operations/op1"
PARTS = [{"path": "definition/model.tmdl", "payload": "eA=="}]


class _Resp:
    def __init__(self, status_code=200, body=None, headers=None):
        self.status_code = status_code
        self._body = body
        self.headers = headers or {}
        self.text = json.dumps(body) if body is not None else ""

    def json(self):
        if self._body is None:
            raise ValueError("no json")
        return self._body


def _ok():
    return _Resp(200, {"definition": {"parts": PARTS}})


def _fetch(posts, gets=()):
    with (
        patch("requests.post", side_effect=list(posts)) as post,
        patch("requests.get", side_effect=list(gets)),
        patch("time.sleep") as sleep,
    ):
        result = pipeline_config.fetch_tmdl("tok", WS, DS)
    return result, post.call_count, sleep


def test_a_definition_that_comes_back_at_once_is_returned():
    result, calls, _ = _fetch([_ok()])
    assert result.parts == PARTS and result.reason == "" and calls == 1


def test_a_server_error_is_asked_again_and_the_second_answer_is_used():
    result, calls, sleep = _fetch([_Resp(500, {"error": "busy"}), _ok()])
    assert result.parts == PARTS
    assert calls == 2
    assert sleep.call_count >= 1


def test_an_operation_that_failed_is_asked_again():
    """Two getDefinition calls on one model at the same time: the operation fails."""
    accepted = _Resp(202, headers={"Location": LOCATION})
    failed = _Resp(200, {"status": "Failed", "error": {"errorCode": "Conflict"}})
    result, calls, _ = _fetch([accepted, _ok()], gets=[failed])
    assert result.parts == PARTS and calls == 2


def test_a_connection_that_keeps_dropping_is_a_transient_failure_with_its_reason():
    drops = [requests.exceptions.ConnectionError("reset")] * 20
    result, _, _ = _fetch(drops)
    assert result.parts is None
    assert result.transient is True
    assert "ConnectionError" in result.reason


def test_failures_that_persist_are_given_up_after_the_attempts():
    result, calls, _ = _fetch([_Resp(500, {"error": "x"})] * 5)
    assert result.parts is None and result.transient is True
    assert "HTTP 500" in result.reason
    assert calls == fabric_definition.MODEL_DEFINITION_ATTEMPTS


def test_a_definition_not_available_to_the_caller_is_not_asked_again():
    """A workspace that is not Fabric-enabled answers 403 every time."""
    result, calls, _ = _fetch([_Resp(403, {"error": "no"})] * 3)
    assert result.parts is None and result.transient is False
    assert "HTTP 403" in result.reason and calls == 1


def test_the_parts_only_api_still_answers_none_on_failure():
    with (
        patch("requests.post", side_effect=[_Resp(404, {"error": "x"})]),
        patch("time.sleep"),
    ):
        assert pipeline_config.fetch_tmdl_parts("tok", WS, DS) is None
