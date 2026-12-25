"""The MLflow trace link and the texts an evaluation's judges score."""

from types import SimpleNamespace

import pytest

from src.services.mlflow.run_links import (
    auth_workspace,
    evaluation_input_text,
    evaluation_prediction_text,
    run_trace_id,
    trace_deeplink,
)


@pytest.mark.parametrize(
    "url,expected",
    [
        (
            "https://ws1.cloud.databricks.com/",
            ("https://ws1.cloud.databricks.com", "ws1"),
        ),
        ("https://example.com", ("https://example.com", None)),
        ("", ("", None)),
    ],
)
def test_auth_workspace(url, expected):
    assert auth_workspace(SimpleNamespace(workspace_url=url)) == expected
    assert auth_workspace(None) == ("", None)


@pytest.mark.parametrize(
    "value,expected",
    [("t-1", "t-1"), (42, "42"), ("", None), (None, None), (1.5, None)],
)
def test_run_trace_id(value, expected):
    assert run_trace_id(SimpleNamespace(mlflow_trace_id=value)) == expected
    assert run_trace_id(None) is None


def test_the_link_opens_the_experiment_traces_on_the_run():
    link = trace_deeplink("https://ws", "ws", "exp-1", "tr-1")
    assert link["url"] == (
        "https://ws/ml/experiments/exp-1/traces?o=ws&selectedEvaluationId=tr-1"
    )
    assert trace_deeplink("https://ws", None, "", None)["url"] == (
        "https://ws/ml/experiments"
    )


def test_no_workspace_is_no_link():
    link = trace_deeplink("", "ws", "exp", "tr")
    assert link["url"] is None and link["workspace_url"] is None
    assert "message" in link


def test_input_text_prefers_a_question_like_field_then_json():
    assert evaluation_input_text({"task": "t", "query": "  q  "}) == "q"
    assert evaluation_input_text({"x": 1}) == '{"x": 1}'
    unserializable = {"x": object()}
    assert evaluation_input_text(unserializable).startswith("{'x': <object")
    assert len(evaluation_input_text({"x": "y" * 5000})) == 4000


def test_prediction_text_reads_an_answer_field_or_the_result_itself():
    assert evaluation_prediction_text({"output": "", "result": "r"}) == "r"
    assert evaluation_prediction_text({"n": 1}) == '{"n": 1}'
    assert evaluation_prediction_text("plain") == "plain"
    assert evaluation_prediction_text(None) is None
    assert evaluation_prediction_text({"x": object()}) is None
