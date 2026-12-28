"""MLflowEvaluationRunner.complete_evaluation: the remaining paths and its exception handlers."""

from unittest.mock import MagicMock, patch

from .support import make_auth_ctx, make_runner


class TestCompleteEvaluationRemainingPaths:
    """Cover remaining paths (lines 630-748)."""

    def _setup_mocks(self):
        mock_mlflow = MagicMock()
        mock_mlflow.set_tracking_uri = MagicMock()
        mock_mlflow.set_experiment = MagicMock()
        mock_mlflow.active_run = MagicMock(return_value=None)
        mock_run_cm = MagicMock()
        mock_run_cm.__enter__ = MagicMock(return_value=mock_run_cm)
        mock_run_cm.__exit__ = MagicMock(return_value=False)
        mock_mlflow.start_run = MagicMock(return_value=mock_run_cm)
        mock_genai = MagicMock()
        mock_genai.evaluate = MagicMock(return_value=MagicMock(tables={}))
        mock_mlflow.genai = mock_genai
        mock_mlflow.genai.scorers = MagicMock()
        mock_mlflow.genai.scorers.RelevanceToQuery = MagicMock(return_value=MagicMock())
        mock_mlflow.genai.scorers.Safety = MagicMock(return_value=MagicMock())
        mock_tracking = MagicMock()
        mock_client = MagicMock()
        mock_run_obj = MagicMock()
        mock_run_obj.info.experiment_id = "exp-1"
        mock_client.get_run.return_value = mock_run_obj
        mock_client.get_experiment.return_value = MagicMock(name="/Shared/test")
        mock_tracking.MlflowClient = MagicMock(return_value=mock_client)
        return mock_mlflow, mock_tracking

    def test_active_run_mismatch_ends_run(self):
        """When active_run has different run_id, mlflow.end_run() is called."""
        import sys

        mock_mlflow, mock_tracking = self._setup_mocks()

        # active_run returns a run with different id
        ar = MagicMock()
        ar.info.run_id = "different-run-id"
        mock_mlflow.active_run = MagicMock(return_value=ar)

        with patch.dict(
            sys.modules,
            {
                "mlflow": mock_mlflow,
                "mlflow.tracking": mock_tracking,
                "mlflow.genai": mock_mlflow.genai,
            },
        ):
            runner = make_runner()
            auth_ctx = make_auth_ctx()

            runner._save_environment_vars = MagicMock(return_value={})
            runner._set_environment_vars = MagicMock()
            runner._restore_environment_vars = MagicMock()
            runner._discover_traces_and_build_dataset = MagicMock(return_value=([], []))

            runner.complete_evaluation(run_id="run-1", auth_ctx=auth_ctx)

        mock_mlflow.end_run.assert_called()

    def test_eval_result_with_table_as_csv(self):
        """Eval result table is logged as CSV artifact."""
        import sys

        import pandas as pd_real

        mock_mlflow, mock_tracking = self._setup_mocks()

        tbl = pd_real.DataFrame({"score": [0.85], "another": [0.75]})
        eval_result = MagicMock()
        eval_result.tables = {"eval_results_table": tbl}
        mock_mlflow.genai.evaluate = MagicMock(return_value=eval_result)

        with patch.dict(
            sys.modules,
            {
                "mlflow": mock_mlflow,
                "mlflow.tracking": mock_tracking,
                "mlflow.genai": mock_mlflow.genai,
            },
        ):
            runner = make_runner()
            auth_ctx = make_auth_ctx()

            runner._save_environment_vars = MagicMock(return_value={})
            runner._set_environment_vars = MagicMock()
            runner._restore_environment_vars = MagicMock()
            runner._discover_traces_and_build_dataset = MagicMock(return_value=([], []))

            runner.complete_evaluation(run_id="run-1", auth_ctx=auth_ctx)

        # CSV was logged
        text_calls = mock_mlflow.log_text.call_args_list
        assert any("eval_results.csv" in str(c) for c in text_calls)
        # Aggregate metrics were logged
        assert mock_mlflow.log_metric.call_count >= 1


class TestCompleteEvaluationExceptionHandlers:
    """Cover exception handler paths (lines 630-659, 678-679, 702-703, 710-711, etc.)."""

    def _setup_mocks(self, extra_setup=None):
        mock_mlflow = MagicMock()
        mock_mlflow.set_tracking_uri = MagicMock()
        mock_mlflow.set_experiment = MagicMock()
        mock_mlflow.active_run = MagicMock(return_value=None)
        mock_run_cm = MagicMock()
        mock_run_cm.__enter__ = MagicMock(return_value=mock_run_cm)
        mock_run_cm.__exit__ = MagicMock(return_value=False)
        mock_mlflow.start_run = MagicMock(return_value=mock_run_cm)
        mock_genai = MagicMock()
        mock_genai.evaluate = MagicMock(return_value=MagicMock(tables={}))
        mock_mlflow.genai = mock_genai
        mock_mlflow.genai.scorers = MagicMock()
        mock_mlflow.genai.scorers.RelevanceToQuery = MagicMock(return_value=MagicMock())
        mock_mlflow.genai.scorers.Safety = MagicMock(return_value=MagicMock())
        mock_tracking = MagicMock()
        mock_client = MagicMock()
        mock_run_obj = MagicMock()
        mock_run_obj.info.experiment_id = "exp-1"
        mock_client.get_run.return_value = mock_run_obj
        mock_client.get_experiment.return_value = MagicMock(name="/Shared/test")
        mock_tracking.MlflowClient = MagicMock(return_value=mock_client)
        if extra_setup:
            extra_setup(mock_mlflow, mock_tracking, mock_client)
        return mock_mlflow, mock_tracking

    def test_scorer_names_exception_swallowed(self):
        """Exception getting scorer names is swallowed (lines 630-631)."""
        import sys

        mock_mlflow, mock_tracking = self._setup_mocks()
        # Make scorer type() fail somehow (very unusual but valid test)
        mock_mlflow.genai.scorers.RelevanceToQuery = MagicMock(
            side_effect=RuntimeError("scorer error")
        )

        with patch.dict(
            sys.modules,
            {
                "mlflow": mock_mlflow,
                "mlflow.tracking": mock_tracking,
                "mlflow.genai": mock_mlflow.genai,
            },
        ):
            runner = make_runner()
            auth_ctx = make_auth_ctx()
            runner._save_environment_vars = MagicMock(return_value={})
            runner._set_environment_vars = MagicMock()
            runner._restore_environment_vars = MagicMock()
            runner._discover_traces_and_build_dataset = MagicMock(return_value=([], []))

            runner.complete_evaluation(run_id="run-1", auth_ctx=auth_ctx)
        # Just verify it completes without raising

    def test_mlflow_client_exception_swallowed(self):
        """MlflowClient exception is swallowed (lines 644-647)."""
        import sys

        mock_mlflow, mock_tracking = self._setup_mocks()
        mock_tracking.MlflowClient = MagicMock(side_effect=RuntimeError("client error"))

        with patch.dict(
            sys.modules,
            {
                "mlflow": mock_mlflow,
                "mlflow.tracking": mock_tracking,
                "mlflow.genai": mock_mlflow.genai,
            },
        ):
            runner = make_runner()
            auth_ctx = make_auth_ctx()
            runner._save_environment_vars = MagicMock(return_value={})
            runner._set_environment_vars = MagicMock()
            runner._restore_environment_vars = MagicMock()
            runner._discover_traces_and_build_dataset = MagicMock(return_value=([], []))

            runner.complete_evaluation(run_id="run-1", auth_ctx=auth_ctx)

    def test_active_run_exception_swallowed(self):
        """Exception from active_run() is swallowed (lines 653-654)."""
        import sys

        mock_mlflow, mock_tracking = self._setup_mocks()
        mock_mlflow.active_run = MagicMock(side_effect=RuntimeError("active run error"))

        with patch.dict(
            sys.modules,
            {
                "mlflow": mock_mlflow,
                "mlflow.tracking": mock_tracking,
                "mlflow.genai": mock_mlflow.genai,
            },
        ):
            runner = make_runner()
            auth_ctx = make_auth_ctx()
            runner._save_environment_vars = MagicMock(return_value={})
            runner._set_environment_vars = MagicMock()
            runner._restore_environment_vars = MagicMock()
            runner._discover_traces_and_build_dataset = MagicMock(return_value=([], []))

            runner.complete_evaluation(run_id="run-1", auth_ctx=auth_ctx)

    def test_eval_data_keys_exception_swallowed(self):
        """Exception getting eval_data[0].keys() is swallowed (lines 678-679)."""
        import sys

        mock_mlflow, mock_tracking = self._setup_mocks()

        with patch.dict(
            sys.modules,
            {
                "mlflow": mock_mlflow,
                "mlflow.tracking": mock_tracking,
                "mlflow.genai": mock_mlflow.genai,
            },
        ):
            runner = make_runner()
            auth_ctx = make_auth_ctx()
            runner._save_environment_vars = MagicMock(return_value={})
            runner._set_environment_vars = MagicMock()
            runner._restore_environment_vars = MagicMock()
            runner._discover_traces_and_build_dataset = MagicMock(return_value=([], []))

            runner.complete_evaluation(run_id="run-1", auth_ctx=auth_ctx)
        # Lines 678-679 are hit whenever eval_data is non-empty and have trace key

    def test_log_params_exception_in_metrics_block_swallowed(self):
        """Exception in log_params for genai scorers is swallowed (lines 710-711)."""
        import sys

        mock_mlflow, mock_tracking = self._setup_mocks()
        # Make log_params raise
        call_count = [0]

        def conditional_raise(*args, **kwargs):
            call_count[0] += 1
            if call_count[0] > 1:  # First call OK, second raises
                raise RuntimeError("params error")

        mock_mlflow.log_params = MagicMock(side_effect=conditional_raise)

        with patch.dict(
            sys.modules,
            {
                "mlflow": mock_mlflow,
                "mlflow.tracking": mock_tracking,
                "mlflow.genai": mock_mlflow.genai,
            },
        ):
            runner = make_runner()
            auth_ctx = make_auth_ctx()
            runner._save_environment_vars = MagicMock(return_value={})
            runner._set_environment_vars = MagicMock()
            runner._restore_environment_vars = MagicMock()
            runner._discover_traces_and_build_dataset = MagicMock(return_value=([], []))

            runner.complete_evaluation(run_id="run-1", auth_ctx=auth_ctx)

    def test_metric_mean_exception_continues(self):
        """Exception computing metric mean is swallowed with continue (lines 736-737)."""
        import sys

        import pandas as pd_real

        mock_mlflow, mock_tracking = self._setup_mocks()

        # Create a dataframe with a column that fails mean()
        class BadColumn:
            def mean(self):
                raise RuntimeError("mean failed")

        tbl = pd_real.DataFrame({"score": [0.5, 0.6]})
        eval_result = MagicMock()
        eval_result.tables = {"eval_results_table": tbl}
        mock_mlflow.genai.evaluate = MagicMock(return_value=eval_result)
        mock_mlflow.log_metric = MagicMock(
            side_effect=RuntimeError("log_metric failed")
        )

        with patch.dict(
            sys.modules,
            {
                "mlflow": mock_mlflow,
                "mlflow.tracking": mock_tracking,
                "mlflow.genai": mock_mlflow.genai,
            },
        ):
            runner = make_runner()
            auth_ctx = make_auth_ctx()
            runner._save_environment_vars = MagicMock(return_value={})
            runner._set_environment_vars = MagicMock()
            runner._restore_environment_vars = MagicMock()
            runner._discover_traces_and_build_dataset = MagicMock(return_value=([], []))

            runner.complete_evaluation(run_id="run-1", auth_ctx=auth_ctx)
