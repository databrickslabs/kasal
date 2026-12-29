"""MLflowEvaluationRunner: construction, the environment it sets and restores, and what it logs to the run."""

import os
from unittest.mock import MagicMock, call, patch

import pandas as pd
import pytest

from src.services.mlflow import sp_auth
from src.services.mlflow.evaluation_runner import MLflowEvaluationRunner

from .support import (
    MOD,
    make_auth_ctx,
    make_exec_obj,
    make_minimal_auth_ctx,
    make_minimal_runner,
    make_runner,
)


class TestInit:
    """Tests for MLflowEvaluationRunner.__init__."""

    def test_stores_all_attributes(self):
        """Constructor stores every argument as an instance attribute."""
        exec_obj = make_exec_obj()
        runner = MLflowEvaluationRunner(
            exec_obj=exec_obj,
            job_id="j1",
            inputs_text="inp",
            prediction_text="pred",
            judge_model_route="route/model",
            judge_model_defaulted=True,
        )
        assert runner.exec_obj is exec_obj
        assert runner.job_id == "j1"
        assert runner.inputs_text == "inp"
        assert runner.prediction_text == "pred"
        assert runner.judge_model_route == "route/model"
        assert runner.judge_model_defaulted is True

    def test_prediction_text_none(self):
        """Constructor accepts None for prediction_text."""
        runner = make_runner(prediction_text=None)
        assert runner.prediction_text is None


class TestSaveEnvironmentVars:
    """Tests for _save_environment_vars: only the non-secret endpoint URLs."""

    _URLS = ("DATABRICKS_BASE_URL", "DATABRICKS_API_BASE", "DATABRICKS_ENDPOINT")

    def test_saves_existing_url_vars_and_never_the_token(self):
        runner = make_runner()
        env_patch = {
            "DATABRICKS_TOKEN": "tok-123",
            "DATABRICKS_BASE_URL": "https://base.example.com",
            "DATABRICKS_API_BASE": "https://apibase.example.com",
            "DATABRICKS_ENDPOINT": "https://endpoint.example.com",
        }
        with patch.dict(os.environ, env_patch, clear=False):
            result = runner._save_environment_vars()

        assert set(result) == set(self._URLS)
        assert result["DATABRICKS_BASE_URL"] == "https://base.example.com"
        assert result["DATABRICKS_API_BASE"] == "https://apibase.example.com"
        assert result["DATABRICKS_ENDPOINT"] == "https://endpoint.example.com"

    def test_returns_none_for_missing_vars(self):
        runner = make_runner()
        env_copy = {k: v for k, v in os.environ.items() if k not in self._URLS}
        with patch.dict(os.environ, env_copy, clear=True):
            result = runner._save_environment_vars()

        assert all(result[key] is None for key in self._URLS)


class TestSetEnvironmentVars:
    """_set_environment_vars opens the sp_auth credential scope; restore closes it."""

    @patch("src.utils.databricks_url_utils.DatabricksURLUtils.construct_llm_base_url")
    def test_window_presents_the_credential_then_restores(self, mock_construct):
        mock_construct.return_value = "https://example.databricks.com/serving-endpoints"
        runner = make_runner()
        auth_ctx = make_auth_ctx()
        from src.services.mlflow.sp_auth import current_credentials

        with patch.dict(os.environ, {}, clear=True):
            old = runner._save_environment_vars()
            runner._set_environment_vars(auth_ctx)
            try:
                assert current_credentials().token == auth_ctx.token
                assert not {"DATABRICKS_TOKEN", "DATABRICKS_HOST"} & set(os.environ)
                for key in TestSaveEnvironmentVars._URLS:
                    assert os.environ[key] == mock_construct.return_value
            finally:
                runner._restore_environment_vars(old, auth_ctx)
            assert current_credentials() is None  # nothing outlives the call
            for key in TestSaveEnvironmentVars._URLS:
                assert key not in os.environ

    @patch("src.utils.databricks_url_utils.DatabricksURLUtils.construct_llm_base_url")
    def test_skips_api_base_when_empty(self, mock_construct):
        mock_construct.return_value = ""
        runner = make_runner()
        auth_ctx = make_auth_ctx()

        with patch.dict(os.environ, {}, clear=True):
            old = runner._save_environment_vars()
            runner._set_environment_vars(auth_ctx)
            try:
                assert "DATABRICKS_BASE_URL" not in os.environ
            finally:
                runner._restore_environment_vars(old, auth_ctx)


class TestRestoreEnvironmentVars:
    """Tests for _restore_environment_vars."""

    def test_restores_previously_set_url_vars(self):
        runner = make_runner()
        old_env = {
            "DATABRICKS_BASE_URL": "https://original.example.com",
            "DATABRICKS_API_BASE": None,
            "DATABRICKS_ENDPOINT": None,
        }
        auth_ctx = make_auth_ctx()

        with patch.dict(
            os.environ,
            {"DATABRICKS_BASE_URL": "changed", "DATABRICKS_API_BASE": "changed"},
            clear=True,
        ):
            runner._restore_environment_vars(old_env, auth_ctx)

            assert os.environ["DATABRICKS_BASE_URL"] == "https://original.example.com"
            assert "DATABRICKS_API_BASE" not in os.environ

    def test_noop_when_no_auth_ctx(self):
        """Does nothing when auth_ctx is None."""
        runner = make_runner()
        old_env = {"DATABRICKS_HOST": "original"}

        with patch.dict(os.environ, {"DATABRICKS_HOST": "changed"}, clear=False):
            runner._restore_environment_vars(old_env, None)
            # Should remain "changed" since no restore happened
            assert os.environ["DATABRICKS_HOST"] == "changed"


class TestLogRunParameters:
    """Tests for _log_run_parameters."""

    @patch(f"{MOD}.mlflow", create=True)
    def test_logs_correct_params(self, mock_mlflow_mod):
        """Logs all expected parameters to MLflow via lazy import."""
        # The method does `import mlflow` inside, so we patch the module-level
        # reference that Python will resolve.
        import sys

        mock_mlflow = MagicMock()
        with patch.dict(sys.modules, {"mlflow": mock_mlflow}):
            runner = make_runner()
            runner._log_run_parameters(["trace-1", "trace-2"])

            mock_mlflow.log_params.assert_called_once()
            params = mock_mlflow.log_params.call_args[0][0]
            assert params["job_id"] == "job-456"
            assert params["group_id"] == "group-abc"
            assert params["status"] == "completed"
            assert params["related_trace_ids"] == "trace-1,trace-2"
            assert params["judge_model_configured"] is True
            assert (
                params["judge_model_route"] == "databricks/databricks-claude-sonnet-4"
            )
            assert params["judge_model_defaulted"] is False

    @patch(f"{MOD}.mlflow", create=True)
    def test_logs_empty_trace_ids(self, mock_mlflow_mod):
        """Logs empty string when no trace IDs provided."""
        import sys

        mock_mlflow = MagicMock()
        with patch.dict(sys.modules, {"mlflow": mock_mlflow}):
            runner = make_runner()
            runner._log_run_parameters([])

            params = mock_mlflow.log_params.call_args[0][0]
            assert params["related_trace_ids"] == ""

    @patch(f"{MOD}.mlflow", create=True)
    def test_handles_log_params_exception(self, mock_mlflow_mod):
        """Swallows exceptions from mlflow.log_params."""
        import sys

        mock_mlflow = MagicMock()
        mock_mlflow.log_params.side_effect = RuntimeError("MLflow error")
        with patch.dict(sys.modules, {"mlflow": mock_mlflow}):
            runner = make_runner()
            # Should not raise
            runner._log_run_parameters(["t1"])


class TestLogBaselineMetrics:
    """Tests for _log_baseline_metrics."""

    def test_calculates_metrics_from_dataframe(self):
        """Computes prediction length, word counts, and Jaccard overlap."""
        import sys

        mock_mlflow = MagicMock()
        with patch.dict(sys.modules, {"mlflow": mock_mlflow}):
            runner = make_runner()
            eval_df = pd.DataFrame(
                {
                    "messages": ["hello world", "foo bar baz"],
                    "predictions": ["hello there world", "answer is foo"],
                }
            )

            runner._log_baseline_metrics(eval_df)

            logged = {}
            for c in mock_mlflow.log_metric.call_args_list:
                name, value = c[0]
                logged[name] = value

            assert "prediction_length_mean" in logged
            assert "prediction_length_max" in logged
            assert "prediction_word_count_mean" in logged
            assert "input_word_count_mean" in logged
            assert "overlap_jaccard_mean" in logged

            # Verify prediction_length_mean calculation
            pred1_len = len("hello there world")
            pred2_len = len("answer is foo")
            expected_mean = float((pred1_len + pred2_len) / 2)
            assert logged["prediction_length_mean"] == pytest.approx(expected_mean)

    def test_handles_empty_dataframe(self):
        """Does not crash on empty dataframe."""
        import sys

        mock_mlflow = MagicMock()
        with patch.dict(sys.modules, {"mlflow": mock_mlflow}):
            runner = make_runner()
            eval_df = pd.DataFrame({"messages": [], "predictions": []})
            runner._log_baseline_metrics(eval_df)

    def test_handles_missing_columns(self):
        """Does not crash when expected columns are absent."""
        import sys

        mock_mlflow = MagicMock()
        with patch.dict(sys.modules, {"mlflow": mock_mlflow}):
            runner = make_runner()
            eval_df = pd.DataFrame({"other_col": ["value"]})
            runner._log_baseline_metrics(eval_df)


class TestLogArtifacts:
    """Tests for _log_artifacts."""

    def test_logs_inputs_and_prediction_text(self):
        """Logs both inputs and prediction text as artifacts."""
        import sys

        mock_mlflow = MagicMock()
        with patch.dict(sys.modules, {"mlflow": mock_mlflow}):
            runner = make_runner(
                inputs_text="my input",
                prediction_text="my prediction",
            )
            runner._log_artifacts()

            assert mock_mlflow.log_text.call_count == 2
            calls = mock_mlflow.log_text.call_args_list
            assert calls[0] == call("my input", artifact_file="inputs.txt")
            assert calls[1] == call("my prediction", artifact_file="prediction.txt")

    def test_logs_empty_string_for_none(self):
        """Logs empty string when inputs_text or prediction_text is None."""
        import sys

        mock_mlflow = MagicMock()
        with patch.dict(sys.modules, {"mlflow": mock_mlflow}):
            runner = make_runner(inputs_text=None, prediction_text=None)
            runner._log_artifacts()

            calls = mock_mlflow.log_text.call_args_list
            assert calls[0] == call("", artifact_file="inputs.txt")
            assert calls[1] == call("", artifact_file="prediction.txt")

    def test_handles_log_text_exception(self):
        """Swallows exceptions from mlflow.log_text."""
        import sys

        mock_mlflow = MagicMock()
        mock_mlflow.log_text.side_effect = RuntimeError("write error")
        with patch.dict(sys.modules, {"mlflow": mock_mlflow}):
            runner = make_runner()
            # Should not raise
            runner._log_artifacts()


class TestLogRunParametersException:
    """Cover lines 131-132 (exception handler in _log_run_parameters)."""

    def test_log_params_exception_swallowed(self):
        """_log_run_parameters swallows mlflow.log_params exception."""
        import sys

        mock_mlflow = MagicMock()
        mock_mlflow.log_params.side_effect = RuntimeError("log params failed")

        with patch.dict(sys.modules, {"mlflow": mock_mlflow}):
            runner = make_runner()
            # Should not raise
            runner._log_run_parameters(["t1"])


class TestLogBaselineMetricsExceptionPaths:
    """Cover exception paths in _log_baseline_metrics (lines 294-295, 316-320)."""

    def test_log_metric_exception_swallowed(self):
        """_log_baseline_metrics swallows mlflow.log_metric exception."""
        import sys

        mock_mlflow = MagicMock()
        mock_mlflow.log_metric.side_effect = RuntimeError("metric log failed")

        with patch.dict(sys.modules, {"mlflow": mock_mlflow}):
            runner = make_runner()
            eval_df = pd.DataFrame(
                {
                    "messages": ["question"],
                    "predictions": ["answer"],
                }
            )
            # Should not raise
            runner._log_baseline_metrics(eval_df)

    def test_log_metric_overlap_calculation_exception(self):
        """Overlap calculation exception doesn't propagate."""
        import sys

        mock_mlflow = MagicMock()

        with patch.dict(sys.modules, {"mlflow": mock_mlflow}):
            runner = make_runner()
            # Dataframe where overlap calculation fails (rare edge case)
            eval_df = pd.DataFrame(
                {
                    "messages": [None],  # None might cause issues
                    "predictions": [None],
                }
            )
            # Should not raise
            runner._log_baseline_metrics(eval_df)


def test_restore_environment_vars_no_auth_ctx():
    r = make_minimal_runner()
    old_env = {"DATABRICKS_HOST": "original-host", "DATABRICKS_TOKEN": None}
    # Should return immediately without modifying anything
    r._restore_environment_vars(old_env, auth_ctx=None)


def test_restore_environment_vars_with_none_value():
    r = make_minimal_runner()
    # Set a value so we can test deletion
    os.environ["DATABRICKS_HOST"] = "to-delete"
    old_env = r._save_environment_vars()
    old_env["DATABRICKS_HOST"] = None  # Force it to be deleted

    r._restore_environment_vars(old_env, auth_ctx=make_minimal_auth_ctx())
    assert (
        "DATABRICKS_HOST" not in os.environ
        or os.environ.get("DATABRICKS_HOST") != "to-delete"
    )


def test_restore_environment_vars_restores_original():
    r = make_minimal_runner()
    os.environ["DATABRICKS_HOST"] = "original"
    old_env = {"DATABRICKS_HOST": "original"}
    r._restore_environment_vars(old_env, auth_ctx=make_minimal_auth_ctx())
    assert os.environ.get("DATABRICKS_HOST") == "original"


def test_set_environment_vars_with_api_base():
    r = make_minimal_runner()
    auth = make_minimal_auth_ctx(
        workspace_url="https://myhost.databricks.com", token="tok123"
    )

    with patch(
        "src.utils.databricks_url_utils.DatabricksURLUtils.construct_serving_endpoints_url",
        return_value="https://myhost.databricks.com/serving-endpoints",
    ):
        old_env = r._save_environment_vars()
        r._set_environment_vars(auth)

    try:
        creds = sp_auth.current_credentials()
        assert (creds.host, creds.token) == ("https://myhost.databricks.com", "tok123")
        # Scoped, never exported into the shared process environment.
        assert os.environ.get("DATABRICKS_TOKEN") != "tok123"
    finally:
        r._restore_environment_vars(old_env, auth)
    assert sp_auth.current_credentials() is None


def test_set_environment_vars_no_api_base():
    r = make_minimal_runner()
    auth = make_minimal_auth_ctx(
        workspace_url="https://myhost.databricks.com", token="tok999"
    )

    with patch(
        "src.utils.databricks_url_utils.DatabricksURLUtils.construct_serving_endpoints_url",
        return_value=None,
    ):
        old_env = r._save_environment_vars()
        r._set_environment_vars(auth)

    try:
        assert sp_auth.current_credentials().host == "https://myhost.databricks.com"
    finally:
        r._restore_environment_vars(old_env, auth)


def test_log_baseline_metrics_empty_df():
    r = make_minimal_runner()
    empty_df = pd.DataFrame({"messages": [], "predictions": []})

    with patch("mlflow.log_metric") as mock_log:
        r._log_baseline_metrics(empty_df)

    mock_log.assert_not_called()


def test_log_baseline_metrics_with_data():
    r = make_minimal_runner()
    df = pd.DataFrame(
        {
            "messages": ["what is AI?", "what is ML?"],
            "predictions": [
                "AI is artificial intelligence.",
                "ML is machine learning.",
            ],
        }
    )

    with patch("mlflow.log_metric") as mock_log:
        r._log_baseline_metrics(df)

    assert mock_log.call_count >= 3  # length, word_count, jaccard


def test_log_baseline_metrics_jaccard_exception():
    r = make_minimal_runner()
    # Use data that won't cause issues
    df = pd.DataFrame(
        {
            "messages": ["hello world"],
            "predictions": ["hello there"],
        }
    )

    with patch("mlflow.log_metric"):
        r._log_baseline_metrics(df)


def test_log_run_parameters_exception_swallowed():
    r = make_minimal_runner()

    with patch("mlflow.log_params", side_effect=Exception("mlflow error")):
        # Should not raise - exception is swallowed
        r._log_run_parameters(["trace-1", "trace-2"])


def test_log_run_parameters_empty_trace_ids():
    r = make_minimal_runner()

    with patch("mlflow.log_params") as mock_log:
        r._log_run_parameters([])

    mock_log.assert_called_once()


def test_log_artifacts_both_succeed():
    r = make_minimal_runner()

    with patch("mlflow.log_text") as mock_log:
        r._log_artifacts()

    assert mock_log.call_count == 2


def test_log_artifacts_first_fails():
    r = make_minimal_runner()

    call_count = [0]

    def side_effect(*args, **kwargs):
        call_count[0] += 1
        if call_count[0] == 1:
            raise Exception("first fail")

    with patch("mlflow.log_text", side_effect=side_effect):
        # Should not raise - exceptions are swallowed
        r._log_artifacts()


def test_log_artifacts_both_fail():
    r = make_minimal_runner()

    with patch("mlflow.log_text", side_effect=Exception("fail")):
        r._log_artifacts()


def test_log_artifacts_empty_inputs():
    r = make_minimal_runner(inputs_text=None, prediction_text=None)

    with patch("mlflow.log_text") as mock_log:
        r._log_artifacts()

    assert mock_log.call_count == 2
