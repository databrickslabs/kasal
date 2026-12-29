"""MLflowEvaluationRunner.complete_evaluation: scorers, trace data, contexts and results tables."""

from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pandas as pd

from .support import make_minimal_auth_ctx, make_minimal_runner


def test_complete_evaluation_exception_swallowed():
    r = make_minimal_runner()

    with (
        patch("mlflow.set_tracking_uri"),
        patch.object(r, "_discover_traces_and_build_dataset", return_value=([], [])),
        patch.object(r, "_set_environment_vars"),
        patch.object(r, "_restore_environment_vars"),
    ):
        with patch("mlflow.start_run", side_effect=Exception("mlflow crash")):
            # Should not raise - exception is caught
            r.complete_evaluation("run-123", None)


def test_complete_evaluation_with_scorers():
    r = make_minimal_runner()

    mock_run = MagicMock()
    mock_run.__enter__ = MagicMock(return_value=mock_run)
    mock_run.__exit__ = MagicMock(return_value=False)

    mock_eval_result = MagicMock()
    mock_eval_result.tables = {}

    mock_genai = MagicMock()
    mock_genai.evaluate = MagicMock(return_value=mock_eval_result)

    with (
        patch("mlflow.set_tracking_uri"),
        patch("mlflow.start_run", return_value=mock_run),
        patch("mlflow.active_run", return_value=None),
        patch("mlflow.log_params"),
        patch("mlflow.log_metric"),
        patch.object(r, "_discover_traces_and_build_dataset", return_value=([], [])),
        patch.object(r, "_set_environment_vars"),
        patch.object(r, "_restore_environment_vars"),
    ):

        with patch("mlflow.genai", mock_genai, create=True):
            r.complete_evaluation("run-123", make_minimal_auth_ctx())


def test_complete_evaluation_with_trace_ids_and_objects():
    """Test complete_evaluation with trace IDs to exercise trace fetching and enrichment."""
    exec_obj = SimpleNamespace(
        id="exec-123", group_id="g1", status="completed", mlflow_trace_id="t1"
    )
    r = make_minimal_runner(exec_obj=exec_obj)

    mock_run = MagicMock()
    mock_run.__enter__ = MagicMock(return_value=mock_run)
    mock_run.__exit__ = MagicMock(return_value=False)

    mock_eval_result = MagicMock()
    mock_eval_result.tables = {}

    mock_genai = MagicMock()
    mock_genai.evaluate = MagicMock(return_value=mock_eval_result)

    # Build a trace object with request/response JSON
    trace_data = SimpleNamespace(
        request='{"inputs": {"query": "What is AI?"}, "messages": "msg"}',
        response='{"output": "AI is...", "response": "resp"}',
    )
    trace_obj = SimpleNamespace(data=trace_data)

    with (
        patch("mlflow.set_tracking_uri"),
        patch("mlflow.start_run", return_value=mock_run),
        patch("mlflow.active_run", return_value=None),
        patch("mlflow.log_params"),
        patch("mlflow.log_metric"),
        patch("mlflow.get_trace", return_value=trace_obj),
        patch.object(
            r, "_discover_traces_and_build_dataset", return_value=(["t1"], [])
        ),
        patch.object(r, "_set_environment_vars"),
        patch.object(r, "_restore_environment_vars"),
    ):

        with patch("mlflow.genai", mock_genai, create=True):
            r.complete_evaluation("run-123", make_minimal_auth_ctx())


def test_complete_evaluation_with_contexts_and_refs():
    """Test complete_evaluation with records having contexts and references."""
    r = make_minimal_runner()

    mock_run = MagicMock()
    mock_run.__enter__ = MagicMock(return_value=mock_run)
    mock_run.__exit__ = MagicMock(return_value=False)

    mock_eval_result = MagicMock()
    mock_eval_result.tables = {}

    mock_genai = MagicMock()
    mock_genai.evaluate = MagicMock(return_value=mock_eval_result)

    records_with_ctx = [
        {
            "messages": "Q?",
            "predictions": "A!",
            "contexts": "relevant ctx",
            "references": "ground truth",
        }
    ]

    with (
        patch("mlflow.set_tracking_uri"),
        patch("mlflow.start_run", return_value=mock_run),
        patch("mlflow.active_run", return_value=None),
        patch("mlflow.log_params"),
        patch("mlflow.log_metric"),
        patch.object(
            r, "_discover_traces_and_build_dataset", return_value=([], records_with_ctx)
        ),
        patch.object(r, "_set_environment_vars"),
        patch.object(r, "_restore_environment_vars"),
    ):

        with patch("mlflow.genai", mock_genai, create=True):
            # Mock scorers with all available types
            mock_scorers = MagicMock()
            mock_scorer_cls = MagicMock(return_value=MagicMock())
            mock_scorers.RelevanceToQuery = mock_scorer_cls
            mock_scorers.Safety = mock_scorer_cls
            mock_scorers.Correctness = mock_scorer_cls
            mock_scorers.Groundedness = mock_scorer_cls
            mock_scorers.Relevance = mock_scorer_cls
            mock_scorers.ContextSufficiency = mock_scorer_cls
            mock_genai.scorers = mock_scorers
            r.complete_evaluation("run-123", None)


def test_complete_evaluation_with_trace_ids_fetch_fails():
    """Test path where get_trace raises for some trace IDs."""
    r = make_minimal_runner()

    mock_run = MagicMock()
    mock_run.__enter__ = MagicMock(return_value=mock_run)
    mock_run.__exit__ = MagicMock(return_value=False)

    mock_eval_result = MagicMock()
    mock_eval_result.tables = {}

    mock_genai = MagicMock()
    mock_genai.evaluate = MagicMock(return_value=mock_eval_result)

    with (
        patch("mlflow.set_tracking_uri"),
        patch("mlflow.start_run", return_value=mock_run),
        patch("mlflow.active_run", return_value=None),
        patch("mlflow.log_params"),
        patch("mlflow.log_metric"),
        patch("mlflow.get_trace", side_effect=Exception("trace not found")),
        patch.object(
            r, "_discover_traces_and_build_dataset", return_value=(["bad-trace"], [])
        ),
        patch.object(r, "_set_environment_vars"),
        patch.object(r, "_restore_environment_vars"),
    ):

        with patch("mlflow.genai", mock_genai, create=True):
            r.complete_evaluation("run-123", None)


def test_complete_evaluation_trace_with_valid_request():
    """Test the valid_traces path where trace has request string."""
    r = make_minimal_runner()

    mock_run = MagicMock()
    mock_run.__enter__ = MagicMock(return_value=mock_run)
    mock_run.__exit__ = MagicMock(return_value=False)

    mock_eval_result = MagicMock()
    mock_eval_result.tables = {}

    mock_genai = MagicMock()
    mock_genai.evaluate = MagicMock(return_value=mock_eval_result)

    # Trace with valid request but no enriched records
    trace_data = SimpleNamespace(request="some request json", response=None)
    trace_obj = SimpleNamespace(data=trace_data)

    with (
        patch("mlflow.set_tracking_uri"),
        patch("mlflow.start_run", return_value=mock_run),
        patch("mlflow.active_run", return_value=None),
        patch("mlflow.log_params"),
        patch("mlflow.log_metric"),
        patch("mlflow.get_trace", return_value=trace_obj),
        patch.object(
            r, "_discover_traces_and_build_dataset", return_value=(["t1"], [])
        ),
        patch.object(r, "_set_environment_vars"),
        patch.object(r, "_restore_environment_vars"),
    ):

        with patch("mlflow.genai", mock_genai, create=True):
            r.complete_evaluation("run-123", None)


def test_complete_evaluation_genai_evaluate_raises():
    """Test that genai.evaluate exception is caught and re-raised."""
    r = make_minimal_runner()

    mock_run = MagicMock()
    mock_run.__enter__ = MagicMock(return_value=mock_run)
    mock_run.__exit__ = MagicMock(return_value=False)

    mock_genai = MagicMock()
    mock_genai.evaluate = MagicMock(side_effect=Exception("eval failed"))

    with (
        patch("mlflow.set_tracking_uri"),
        patch("mlflow.start_run", return_value=mock_run),
        patch("mlflow.active_run", return_value=None),
        patch("mlflow.log_params"),
        patch.object(r, "_discover_traces_and_build_dataset", return_value=([], [])),
        patch.object(r, "_set_environment_vars"),
        patch.object(r, "_restore_environment_vars"),
    ):

        import mlflow

        with patch.object(mlflow, "genai", mock_genai, create=True):
            # Exception is caught and logged (not re-raised)
            r.complete_evaluation("run-123", None)


def test_complete_evaluation_with_eval_results_table():
    r = make_minimal_runner()

    mock_run = MagicMock()
    mock_run.__enter__ = MagicMock(return_value=mock_run)
    mock_run.__exit__ = MagicMock(return_value=False)

    eval_df = pd.DataFrame({"score": [0.8, 0.9], "relevance": [0.7, 0.85]})
    mock_eval_result = MagicMock()
    mock_eval_result.tables = {"eval_results_table": eval_df}

    mock_genai = MagicMock()
    mock_genai.evaluate = MagicMock(return_value=mock_eval_result)

    with (
        patch("mlflow.set_tracking_uri"),
        patch("mlflow.start_run", return_value=mock_run),
        patch("mlflow.active_run", return_value=None),
        patch("mlflow.log_params"),
        patch("mlflow.log_metric"),
        patch("mlflow.log_text"),
        patch.object(r, "_discover_traces_and_build_dataset", return_value=([], [])),
        patch.object(r, "_set_environment_vars"),
        patch.object(r, "_restore_environment_vars"),
    ):

        with patch("mlflow.genai", mock_genai, create=True):
            r.complete_evaluation("run-123", make_minimal_auth_ctx())
