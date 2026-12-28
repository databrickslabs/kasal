"""MLflowEvaluationRunner.complete_evaluation over enriched and record-based datasets."""

from unittest.mock import MagicMock, patch

from .support import make_auth_ctx, make_runner


class TestCompleteEvaluationEnrichedRecords:
    """Cover enriched records building from traces (lines 462-513)."""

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
        mock_run = MagicMock()
        mock_run.info.experiment_id = "exp-1"
        mock_client.get_run.return_value = mock_run
        mock_exp = MagicMock()
        mock_exp.name = "/Shared/test"
        mock_client.get_experiment.return_value = mock_exp
        mock_tracking.MlflowClient = MagicMock(return_value=mock_client)
        return mock_mlflow, mock_tracking

    def test_enriched_records_from_trace_with_contexts(self):
        """complete_evaluation builds enriched records when trace has contexts."""
        import sys

        mock_mlflow, mock_tracking = self._setup_mocks()

        # Trace with contexts in request
        mock_trace = MagicMock()
        mock_data = MagicMock()
        mock_data.request = '{"contexts": ["ctx1", "ctx2"], "query": "test question"}'
        mock_data.response = '{"response": "test answer"}'
        mock_trace.data = mock_data
        mock_mlflow.get_trace = MagicMock(return_value=mock_trace)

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
            runner._discover_traces_and_build_dataset = MagicMock(
                return_value=(["t1"], [])
            )

            runner.complete_evaluation(run_id="run-1", auth_ctx=auth_ctx)

        # Verify genai.evaluate was called with enriched eval_data
        mock_mlflow.genai.evaluate.assert_called()
        call_kwargs = mock_mlflow.genai.evaluate.call_args
        eval_data = call_kwargs[1].get("data") or call_kwargs[0][0]
        assert len(eval_data) >= 1

    def test_trace_with_invalid_request_json(self):
        """complete_evaluation handles traces with invalid request JSON."""
        import sys

        mock_mlflow, mock_tracking = self._setup_mocks()

        mock_trace = MagicMock()
        mock_data = MagicMock()
        mock_data.request = "not valid json"  # invalid JSON
        mock_data.response = "also not json"
        mock_trace.data = mock_data
        mock_mlflow.get_trace = MagicMock(return_value=mock_trace)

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
            runner._discover_traces_and_build_dataset = MagicMock(
                return_value=(["t1"], [])
            )

            # Should not raise
            runner.complete_evaluation(run_id="run-1", auth_ctx=auth_ctx)

    def test_complete_evaluation_scorer_none_when_m_scorers_none(self):
        """complete_evaluation handles missing genai.scorers module."""
        import sys

        mock_mlflow, mock_tracking = self._setup_mocks()
        # Remove genai.scorers
        mock_mlflow.genai.scorers = None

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

            # Should not raise
            runner.complete_evaluation(run_id="run-1", auth_ctx=auth_ctx)

    def test_complete_evaluation_with_eval_result_table_dataframe(self):
        """complete_evaluation processes eval_results_table as DataFrame."""
        import sys

        import pandas as pd_real

        mock_mlflow, mock_tracking = self._setup_mocks()

        tbl = pd_real.DataFrame({"relevance_score": [0.8, 0.9]})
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

        # Verify metrics were logged
        assert mock_mlflow.log_metric.call_count >= 1
        assert mock_mlflow.log_text.called  # CSV artifact was logged


class TestCompleteEvaluationRecordBasedPath:
    """Cover lines 544-561 (records-based eval path when trace-based fails)."""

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

    def test_records_based_eval_when_trace_has_no_request(self):
        """Lines 544-561: Use records format when trace has no request JSON."""
        import sys

        mock_mlflow, mock_tracking = self._setup_mocks()

        # Trace without request field → not added to valid_traces
        mock_trace = MagicMock()
        mock_data = MagicMock()
        mock_data.request = None  # No request → not a valid trace
        mock_trace.data = mock_data
        mock_mlflow.get_trace = MagicMock(return_value=mock_trace)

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
            # trace IDs exist but trace has no valid request → falls into records path
            runner._discover_traces_and_build_dataset = MagicMock(
                return_value=(["t1"], [])
            )

            runner.complete_evaluation(run_id="run-1", auth_ctx=auth_ctx)

        mock_mlflow.genai.evaluate.assert_called()

    def test_records_based_with_contexts_and_references(self):
        """Lines 544-561: Records path includes contexts and references."""
        import sys

        mock_mlflow, mock_tracking = self._setup_mocks()

        # Trace with no useful data
        mock_trace = MagicMock()
        mock_data = MagicMock()
        mock_data.request = None
        mock_trace.data = mock_data
        mock_mlflow.get_trace = MagicMock(return_value=mock_trace)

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
            # Records with contexts and references
            records = [
                {
                    "messages": "question",
                    "predictions": "answer",
                    "contexts": "some context",
                    "references": "expected answer",
                }
            ]
            runner._discover_traces_and_build_dataset = MagicMock(
                return_value=(["t1"], records)
            )

            runner.complete_evaluation(run_id="run-1", auth_ctx=auth_ctx)

        mock_mlflow.genai.evaluate.assert_called()

    def test_scorer_route_with_colon_slash(self):
        """Scorer model URI with ':/' prefix is returned as-is."""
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
            runner = make_runner(judge_model_route="databricks:/my-model")
            auth_ctx = make_auth_ctx()

            runner._save_environment_vars = MagicMock(return_value={})
            runner._set_environment_vars = MagicMock()
            runner._restore_environment_vars = MagicMock()
            runner._discover_traces_and_build_dataset = MagicMock(return_value=([], []))

            runner.complete_evaluation(run_id="run-1", auth_ctx=auth_ctx)

        mock_mlflow.genai.evaluate.assert_called()

    def test_scorer_route_databricks_string(self):
        """Scorer model URI 'databricks' is returned as-is."""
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
            runner = make_runner(judge_model_route="databricks")
            auth_ctx = make_auth_ctx()

            runner._save_environment_vars = MagicMock(return_value={})
            runner._set_environment_vars = MagicMock()
            runner._restore_environment_vars = MagicMock()
            runner._discover_traces_and_build_dataset = MagicMock(return_value=([], []))

            runner.complete_evaluation(run_id="run-1", auth_ctx=auth_ctx)

        mock_mlflow.genai.evaluate.assert_called()
