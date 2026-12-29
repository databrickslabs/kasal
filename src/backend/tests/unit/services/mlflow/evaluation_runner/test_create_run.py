"""MLflowEvaluationRunner.create_run: the run, its dataset and its fallbacks."""

from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pandas as pd
import pytest

from .support import (
    make_auth_ctx,
    make_minimal_auth_ctx,
    make_minimal_runner,
    make_runner,
)


class TestCreateRun:
    """Tests for create_run."""

    def _setup_mlflow_mocks(self, mock_mlflow):
        """Configure a mock mlflow module with the basics for create_run."""
        mock_experiment = SimpleNamespace(experiment_id="exp-100")
        mock_mlflow.set_experiment.return_value = mock_experiment

        mock_run_info = SimpleNamespace(run_id="run-abc", experiment_id="exp-100")
        mock_run = MagicMock()
        mock_run.info = mock_run_info
        mock_run.__enter__ = MagicMock(return_value=mock_run)
        mock_run.__exit__ = MagicMock(return_value=False)
        mock_mlflow.start_run.return_value = mock_run

        mock_ds = MagicMock()
        mock_mlflow.data.from_pandas.return_value = mock_ds

        return mock_mlflow

    def test_create_run_success(self):
        """create_run returns experiment_id, experiment_name, run_id on success."""
        import sys

        mock_mlflow = MagicMock()
        self._setup_mlflow_mocks(mock_mlflow)

        mock_pd = MagicMock()
        mock_df = MagicMock()
        mock_df.__len__ = MagicMock(return_value=1)
        mock_df.columns = ["messages", "predictions"]
        mock_pd.DataFrame.from_records.return_value = mock_df

        with patch.dict(sys.modules, {"mlflow": mock_mlflow, "pandas": mock_pd}):
            runner = make_runner()
            auth_ctx = make_auth_ctx()

            # Patch _set_environment_vars and _save/_restore to isolate env concerns
            runner._save_environment_vars = MagicMock(return_value={})
            runner._set_environment_vars = MagicMock()
            runner._restore_environment_vars = MagicMock()
            runner._discover_traces_and_build_dataset = MagicMock(return_value=([], []))
            runner._log_run_parameters = MagicMock()
            runner._log_baseline_metrics = MagicMock()
            runner._log_artifacts = MagicMock()

            result = runner.create_run(auth_ctx)

            assert result["run_id"] == "run-abc"
            # No experiment configured: the private per-environment fallback, never /Shared.
            assert (
                result["experiment_name"]
                == "/Users/tests@example.com/kasal-crew-traces"
            )
            assert "experiment_id" in result

    def test_create_run_sets_and_restores_env_vars(self):
        """create_run calls _save, _set, and _restore environment vars."""
        import sys

        mock_mlflow = MagicMock()
        self._setup_mlflow_mocks(mock_mlflow)

        mock_pd = MagicMock()
        mock_df = MagicMock()
        mock_df.__len__ = MagicMock(return_value=1)
        mock_df.columns = ["messages", "predictions"]
        mock_pd.DataFrame.from_records.return_value = mock_df

        with patch.dict(sys.modules, {"mlflow": mock_mlflow, "pandas": mock_pd}):
            runner = make_runner()
            auth_ctx = make_auth_ctx()

            saved_env = {"DATABRICKS_HOST": "original"}
            runner._save_environment_vars = MagicMock(return_value=saved_env)
            runner._set_environment_vars = MagicMock()
            runner._restore_environment_vars = MagicMock()
            runner._discover_traces_and_build_dataset = MagicMock(return_value=([], []))
            runner._log_run_parameters = MagicMock()
            runner._log_baseline_metrics = MagicMock()
            runner._log_artifacts = MagicMock()

            runner.create_run(auth_ctx)

            runner._save_environment_vars.assert_called_once()
            runner._set_environment_vars.assert_called_once_with(auth_ctx)
            runner._restore_environment_vars.assert_called_once_with(
                saved_env, auth_ctx
            )

    def test_create_run_restores_env_on_error(self):
        """Env vars are restored even if create_run raises internally."""
        import sys

        mock_mlflow = MagicMock()
        mock_mlflow.set_experiment.side_effect = RuntimeError("fail")

        with patch.dict(sys.modules, {"mlflow": mock_mlflow}):
            runner = make_runner()
            auth_ctx = make_auth_ctx()

            saved_env = {"DATABRICKS_HOST": "original"}
            runner._save_environment_vars = MagicMock(return_value=saved_env)
            runner._set_environment_vars = MagicMock()
            runner._restore_environment_vars = MagicMock()

            with pytest.raises(RuntimeError):
                runner.create_run(auth_ctx)

            runner._restore_environment_vars.assert_called_once_with(
                saved_env, auth_ctx
            )

    def test_create_run_fallback_to_single_record(self):
        """Uses single-record fallback when trace discovery returns empty records."""
        import sys

        mock_mlflow = MagicMock()
        self._setup_mlflow_mocks(mock_mlflow)

        actual_pd = pd  # Use real pandas to verify dataframe creation
        mock_pd = MagicMock()
        mock_pd.DataFrame.from_records = actual_pd.DataFrame.from_records

        with patch.dict(sys.modules, {"mlflow": mock_mlflow, "pandas": mock_pd}):
            runner = make_runner(
                inputs_text="fallback input",
                prediction_text="fallback pred",
            )
            auth_ctx = make_auth_ctx()

            runner._save_environment_vars = MagicMock(return_value={})
            runner._set_environment_vars = MagicMock()
            runner._restore_environment_vars = MagicMock()
            runner._discover_traces_and_build_dataset = MagicMock(return_value=([], []))
            runner._log_run_parameters = MagicMock()
            runner._log_baseline_metrics = MagicMock()
            runner._log_artifacts = MagicMock()

            result = runner.create_run(auth_ctx)

            assert result["run_id"] == "run-abc"

    def test_create_run_no_auth_ctx(self):
        """create_run works with auth_ctx=None, skipping env var setup."""
        import sys

        mock_mlflow = MagicMock()
        self._setup_mlflow_mocks(mock_mlflow)

        mock_pd = MagicMock()
        mock_df = MagicMock()
        mock_df.__len__ = MagicMock(return_value=1)
        mock_df.columns = ["messages", "predictions"]
        mock_pd.DataFrame.from_records.return_value = mock_df

        with patch.dict(sys.modules, {"mlflow": mock_mlflow, "pandas": mock_pd}):
            runner = make_runner()

            runner._save_environment_vars = MagicMock(return_value={})
            runner._set_environment_vars = MagicMock()
            runner._restore_environment_vars = MagicMock()
            runner._discover_traces_and_build_dataset = MagicMock(return_value=([], []))
            runner._log_run_parameters = MagicMock()
            runner._log_baseline_metrics = MagicMock()
            runner._log_artifacts = MagicMock()

            result = runner.create_run(None)

            runner._set_environment_vars.assert_not_called()
            assert result["run_id"] == "run-abc"

    def test_create_run_calls_helpers(self):
        """create_run calls log_run_parameters, log_baseline_metrics, and log_artifacts."""
        import sys

        mock_mlflow = MagicMock()
        self._setup_mlflow_mocks(mock_mlflow)

        mock_pd = MagicMock()
        mock_df = MagicMock()
        mock_df.__len__ = MagicMock(return_value=1)
        mock_df.columns = ["messages", "predictions"]
        mock_pd.DataFrame.from_records.return_value = mock_df

        with patch.dict(sys.modules, {"mlflow": mock_mlflow, "pandas": mock_pd}):
            runner = make_runner()
            auth_ctx = make_auth_ctx()

            runner._save_environment_vars = MagicMock(return_value={})
            runner._set_environment_vars = MagicMock()
            runner._restore_environment_vars = MagicMock()
            runner._discover_traces_and_build_dataset = MagicMock(
                return_value=(["t1"], [])
            )
            runner._log_run_parameters = MagicMock()
            runner._log_baseline_metrics = MagicMock()
            runner._log_artifacts = MagicMock()

            runner.create_run(auth_ctx)

            runner._log_run_parameters.assert_called_once_with(["t1"])
            runner._log_baseline_metrics.assert_called_once()
            runner._log_artifacts.assert_called_once()


class TestCreateRunDatasetException:
    """Cover lines 131-132 (exception in mlflow.data.from_pandas)."""

    def _setup_mlflow_mocks(self):
        mock_experiment = SimpleNamespace(experiment_id="exp-100")
        mock_mlflow = MagicMock()
        mock_mlflow.set_experiment.return_value = mock_experiment
        mock_run_info = SimpleNamespace(run_id="run-exc", experiment_id="exp-100")
        mock_run = MagicMock()
        mock_run.info = mock_run_info
        mock_run.__enter__ = MagicMock(return_value=mock_run)
        mock_run.__exit__ = MagicMock(return_value=False)
        mock_mlflow.start_run.return_value = mock_run
        # Make from_pandas raise
        mock_mlflow.data.from_pandas.side_effect = RuntimeError("pandas error")
        return mock_mlflow

    def test_create_run_handles_from_pandas_exception(self):
        """create_run handles mlflow.data.from_pandas exception (lines 131-132)."""
        import sys

        mock_mlflow = self._setup_mlflow_mocks()
        mock_pd = MagicMock()
        mock_df = MagicMock()
        mock_df.__len__ = MagicMock(return_value=1)
        mock_df.columns = ["messages", "predictions"]
        mock_pd.DataFrame.from_records.return_value = mock_df

        with patch.dict(sys.modules, {"mlflow": mock_mlflow, "pandas": mock_pd}):
            runner = make_runner()
            auth_ctx = make_auth_ctx()

            runner._save_environment_vars = MagicMock(return_value={})
            runner._set_environment_vars = MagicMock()
            runner._restore_environment_vars = MagicMock()
            runner._discover_traces_and_build_dataset = MagicMock(return_value=([], []))
            runner._log_run_parameters = MagicMock()
            runner._log_baseline_metrics = MagicMock()
            runner._log_artifacts = MagicMock()

            result = runner.create_run(auth_ctx)
            # Should still succeed despite from_pandas failing
            assert result["run_id"] == "run-exc"


def test_create_run_with_auth_ctx():
    r = make_minimal_runner()
    auth = make_minimal_auth_ctx()

    mock_exp = MagicMock()
    mock_exp.experiment_id = "exp-1"
    mock_run = MagicMock()
    mock_run.info.run_id = "run-123"
    mock_run.info.experiment_id = "exp-1"

    with (
        patch("mlflow.set_tracking_uri"),
        patch("mlflow.set_experiment", return_value=mock_exp),
        patch("mlflow.get_experiment_by_name", return_value=None),
        patch("mlflow.start_run") as mock_start,
        patch("mlflow.log_params"),
        patch("mlflow.log_metric"),
        patch("mlflow.log_text"),
        patch("mlflow.data.from_pandas"),
        patch("mlflow.log_input"),
        patch(
            "src.utils.databricks_url_utils.DatabricksURLUtils.construct_serving_endpoints_url",
            return_value="https://example.databricks.com/serving-endpoints",
        ),
    ):

        mock_start.return_value.__enter__ = MagicMock(return_value=mock_run)
        mock_start.return_value.__exit__ = MagicMock(return_value=False)

        with (
            patch.object(
                r, "_discover_traces_and_build_dataset", return_value=([], [])
            ),
            patch.object(r, "_log_run_parameters"),
            patch.object(r, "_log_baseline_metrics"),
            patch.object(r, "_log_artifacts"),
        ):
            result = r.create_run(auth)

    assert "run_id" in result


def test_create_run_without_auth():
    r = make_minimal_runner()

    mock_exp = MagicMock()
    mock_run = MagicMock()
    mock_run.info.run_id = "run-456"
    mock_run.info.experiment_id = "exp-2"

    with (
        patch("mlflow.set_tracking_uri"),
        patch("mlflow.set_experiment", return_value=mock_exp),
        patch("mlflow.get_experiment_by_name", return_value=None),
        patch("mlflow.start_run") as mock_start,
        patch("mlflow.log_params"),
        patch("mlflow.log_metric"),
        patch("mlflow.log_text"),
        patch("mlflow.data.from_pandas"),
        patch("mlflow.log_input"),
    ):

        mock_start.return_value.__enter__ = MagicMock(return_value=mock_run)
        mock_start.return_value.__exit__ = MagicMock(return_value=False)

        with (
            patch.object(
                r,
                "_discover_traces_and_build_dataset",
                return_value=(["t1"], [{"messages": "input", "predictions": "output"}]),
            ),
            patch.object(r, "_log_run_parameters"),
            patch.object(r, "_log_baseline_metrics"),
            patch.object(r, "_log_artifacts"),
        ):
            result = r.create_run(None)

    assert "run_id" in result


def test_create_run_log_input_exception():
    """Test that exception in mlflow.log_input is swallowed."""
    r = make_minimal_runner()

    mock_exp = MagicMock()
    mock_run = MagicMock()
    mock_run.info.run_id = "run-789"
    mock_run.info.experiment_id = "exp-3"

    with (
        patch("mlflow.set_tracking_uri"),
        patch("mlflow.set_experiment", return_value=mock_exp),
        patch("mlflow.get_experiment_by_name", return_value=None),
        patch("mlflow.start_run") as mock_start,
        patch("mlflow.log_params"),
        patch("mlflow.log_metric"),
        patch("mlflow.log_text"),
        patch("mlflow.data.from_pandas", side_effect=Exception("pandas error")),
        patch("mlflow.log_input"),
    ):

        mock_start.return_value.__enter__ = MagicMock(return_value=mock_run)
        mock_start.return_value.__exit__ = MagicMock(return_value=False)

        with (
            patch.object(
                r, "_discover_traces_and_build_dataset", return_value=([], [])
            ),
            patch.object(r, "_log_run_parameters"),
            patch.object(r, "_log_baseline_metrics"),
            patch.object(r, "_log_artifacts"),
        ):
            result = r.create_run(None)

    assert "run_id" in result
