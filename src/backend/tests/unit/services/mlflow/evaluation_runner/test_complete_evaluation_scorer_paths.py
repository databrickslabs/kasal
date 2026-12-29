"""MLflowEvaluationRunner.complete_evaluation: scorer URIs, record expansion and the active-run check."""

from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pandas as pd

from .support import make_minimal_auth_ctx, make_minimal_runner


def test_complete_evaluation_scorer_uri_with_slash():
    """Test scorer URI building with route containing '/'."""
    r = make_minimal_runner(judge_model_route="openai/gpt-4")

    mock_run = MagicMock()
    mock_run.__enter__ = MagicMock(return_value=mock_run)
    mock_run.__exit__ = MagicMock(return_value=False)

    mock_eval_result = MagicMock()
    mock_eval_result.tables = {}

    mock_genai = MagicMock()
    mock_genai.evaluate = MagicMock(return_value=mock_eval_result)
    mock_scorers = MagicMock()
    mock_scorer_cls = MagicMock(return_value=MagicMock())
    mock_scorers.RelevanceToQuery = mock_scorer_cls
    mock_scorers.Safety = mock_scorer_cls
    mock_genai.scorers = mock_scorers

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
            r.complete_evaluation("run-123", None)


def test_complete_evaluation_scorer_uri_already_formatted():
    """Test scorer URI building with route already containing ':/'."""
    r = make_minimal_runner(judge_model_route="openai:/gpt-4")

    mock_run = MagicMock()
    mock_run.__enter__ = MagicMock(return_value=mock_run)
    mock_run.__exit__ = MagicMock(return_value=False)

    mock_eval_result = MagicMock()
    mock_eval_result.tables = {}

    mock_genai = MagicMock()
    mock_genai.evaluate = MagicMock(return_value=mock_eval_result)
    mock_scorers = MagicMock()
    mock_scorer_cls = MagicMock(return_value=MagicMock())
    mock_scorers.RelevanceToQuery = mock_scorer_cls
    mock_scorers.Safety = mock_scorer_cls
    mock_genai.scorers = mock_scorers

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
            r.complete_evaluation("run-123", None)


def test_complete_evaluation_scorer_uri_databricks():
    """Test scorer URI building with route='databricks'."""
    r = make_minimal_runner(judge_model_route="databricks")

    mock_run = MagicMock()
    mock_run.__enter__ = MagicMock(return_value=mock_run)
    mock_run.__exit__ = MagicMock(return_value=False)

    mock_eval_result = MagicMock()
    mock_eval_result.tables = {}

    mock_genai = MagicMock()
    mock_genai.evaluate = MagicMock(return_value=mock_eval_result)
    mock_scorers = MagicMock()
    mock_scorer_cls = MagicMock(return_value=MagicMock())
    mock_scorers.RelevanceToQuery = mock_scorer_cls
    mock_scorers.Safety = mock_scorer_cls
    mock_genai.scorers = mock_scorers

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
            r.complete_evaluation("run-123", None)


def test_complete_evaluation_scorer_not_found():
    """Test when scorer class is not found on m_scorers."""
    r = make_minimal_runner(judge_model_route="openai/gpt-4")

    mock_run = MagicMock()
    mock_run.__enter__ = MagicMock(return_value=mock_run)
    mock_run.__exit__ = MagicMock(return_value=False)

    mock_eval_result = MagicMock()
    mock_eval_result.tables = {}

    mock_genai = MagicMock()
    mock_genai.evaluate = MagicMock(return_value=mock_eval_result)
    # Empty scorers module - getattr returns None for all scorers
    mock_scorers = MagicMock(spec=[])  # no attributes
    mock_genai.scorers = mock_scorers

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
            r.complete_evaluation("run-123", None)


def test_complete_evaluation_scorer_init_exception():
    """Test when scorer initialization raises an exception."""
    r = make_minimal_runner(judge_model_route="openai/gpt-4")

    mock_run = MagicMock()
    mock_run.__enter__ = MagicMock(return_value=mock_run)
    mock_run.__exit__ = MagicMock(return_value=False)

    mock_eval_result = MagicMock()
    mock_eval_result.tables = {}

    mock_genai = MagicMock()
    mock_genai.evaluate = MagicMock(return_value=mock_eval_result)
    mock_scorers = MagicMock()
    # Scorer classes raise on instantiation
    mock_scorers.RelevanceToQuery = MagicMock(side_effect=TypeError("bad init"))
    mock_scorers.Safety = MagicMock(side_effect=TypeError("bad init"))
    mock_genai.scorers = mock_scorers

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
            r.complete_evaluation("run-123", None)


def test_complete_evaluation_records_with_contexts_refs_expansion():
    """Test complete_evaluation where records with contexts/refs cause eval_data expansion."""
    r = make_minimal_runner()

    mock_run = MagicMock()
    mock_run.__enter__ = MagicMock(return_value=mock_run)
    mock_run.__exit__ = MagicMock(return_value=False)

    mock_eval_result = MagicMock()
    mock_eval_result.tables = {}

    mock_genai = MagicMock()
    mock_genai.evaluate = MagicMock(return_value=mock_eval_result)
    mock_scorers = MagicMock()
    mock_scorer_cls = MagicMock(return_value=MagicMock())
    for attr in [
        "RelevanceToQuery",
        "Safety",
        "Correctness",
        "Groundedness",
        "Relevance",
        "ContextSufficiency",
    ]:
        setattr(mock_scorers, attr, mock_scorer_cls)
    mock_genai.scorers = mock_scorers

    # records with context and reference to trigger has_ctx_col, has_ref_col
    records = [
        {
            "messages": "question?",
            "predictions": "answer.",
            "contexts": "some ctx",
            "references": "truth",
        }
    ]

    with (
        patch("mlflow.set_tracking_uri"),
        patch("mlflow.start_run", return_value=mock_run),
        patch("mlflow.active_run", return_value=None),
        patch("mlflow.log_params"),
        patch("mlflow.log_metric"),
        patch.object(
            r, "_discover_traces_and_build_dataset", return_value=([], records)
        ),
        patch.object(r, "_set_environment_vars"),
        patch.object(r, "_restore_environment_vars"),
    ):

        with patch("mlflow.genai", mock_genai, create=True):
            r.complete_evaluation("run-123", make_minimal_auth_ctx())


def test_complete_evaluation_trace_objects_no_request():
    """Test trace objects are skipped when no request JSON."""
    r = make_minimal_runner()

    mock_run = MagicMock()
    mock_run.__enter__ = MagicMock(return_value=mock_run)
    mock_run.__exit__ = MagicMock(return_value=False)

    mock_eval_result = MagicMock()
    mock_eval_result.tables = {}

    mock_genai = MagicMock()
    mock_genai.evaluate = MagicMock(return_value=mock_eval_result)

    # A trace object with no request JSON - no data attribute
    trace_obj_no_data = SimpleNamespace(data=None)
    trace_obj_no_req = SimpleNamespace(
        data=SimpleNamespace(request=None, response=None)
    )

    with (
        patch("mlflow.set_tracking_uri"),
        patch("mlflow.start_run", return_value=mock_run),
        patch("mlflow.active_run", return_value=None),
        patch("mlflow.log_params"),
        patch("mlflow.log_metric"),
        patch("mlflow.get_trace", side_effect=[trace_obj_no_data, trace_obj_no_req]),
        patch.object(
            r, "_discover_traces_and_build_dataset", return_value=(["t1", "t2"], [])
        ),
        patch.object(r, "_set_environment_vars"),
        patch.object(r, "_restore_environment_vars"),
    ):

        with patch("mlflow.genai", mock_genai, create=True):
            r.complete_evaluation("run-123", None)


def test_complete_evaluation_with_mlflow_client_get_run():
    """Test the MLflow client get_run path."""
    r = make_minimal_runner()

    mock_run = MagicMock()
    mock_run.__enter__ = MagicMock(return_value=mock_run)
    mock_run.__exit__ = MagicMock(return_value=False)

    mock_eval_result = MagicMock()
    mock_eval_result.tables = {}

    mock_genai = MagicMock()
    mock_genai.evaluate = MagicMock(return_value=mock_eval_result)

    mock_mlflow_run = MagicMock()
    mock_mlflow_run.info.experiment_id = "exp-1"
    mock_exp = MagicMock()
    mock_exp.name = "/Shared/test-experiment"

    mock_client = MagicMock()
    mock_client.get_run.return_value = mock_mlflow_run
    mock_client.get_experiment.return_value = mock_exp

    with (
        patch("mlflow.set_tracking_uri"),
        patch("mlflow.set_experiment"),
        patch("mlflow.start_run", return_value=mock_run),
        patch("mlflow.active_run", return_value=None),
        patch("mlflow.log_params"),
        patch("mlflow.log_metric"),
        patch("mlflow.tracking.MlflowClient", return_value=mock_client),
        patch.object(r, "_discover_traces_and_build_dataset", return_value=([], [])),
        patch.object(r, "_set_environment_vars"),
        patch.object(r, "_restore_environment_vars"),
    ):

        with patch("mlflow.genai", mock_genai, create=True):
            r.complete_evaluation("run-123", None)


def test_complete_evaluation_with_eval_results_table_and_numeric():
    """Test the eval results table logging with numeric columns."""
    r = make_minimal_runner()

    mock_run = MagicMock()
    mock_run.__enter__ = MagicMock(return_value=mock_run)
    mock_run.__exit__ = MagicMock(return_value=False)

    eval_df = pd.DataFrame(
        {
            "messages": ["q1", "q2"],
            "predictions": ["a1", "a2"],
            "relevance_score": [0.8, 0.9],
            "safety_score": [0.95, 0.87],
        }
    )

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
            r.complete_evaluation("run-123", None)


def test_complete_evaluation_active_run_different():
    r = make_minimal_runner()

    mock_active_run = MagicMock()
    mock_active_run.info.run_id = "different-run-id"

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
        patch("mlflow.active_run", return_value=mock_active_run),
        patch("mlflow.end_run"),
        patch("mlflow.log_params"),
        patch("mlflow.log_metric"),
        patch.object(r, "_discover_traces_and_build_dataset", return_value=([], [])),
        patch.object(r, "_set_environment_vars"),
        patch.object(r, "_restore_environment_vars"),
    ):

        with patch("mlflow.genai", mock_genai, create=True):
            r.complete_evaluation("run-123", make_minimal_auth_ctx())
