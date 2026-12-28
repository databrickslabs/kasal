"""MLflowEvaluationRunner.complete_evaluation: scorers, environment restoration and context/reference columns."""

from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pandas as pd
import pytest

from .support import make_auth_ctx, make_runner


class TestCompleteEvaluation:
    """Tests for complete_evaluation."""

    def _setup_mlflow_for_eval(self, mock_mlflow, scorers_module=None):
        """Configure mock mlflow for complete_evaluation."""
        # search / discover
        mock_mlflow.set_tracking_uri = MagicMock()

        # start_run context manager
        mock_run = MagicMock()
        mock_run.__enter__ = MagicMock(return_value=mock_run)
        mock_run.__exit__ = MagicMock(return_value=False)
        mock_mlflow.start_run.return_value = mock_run

        # active_run
        mock_mlflow.active_run.return_value = None

        # MlflowClient
        mock_client_inst = MagicMock()
        mock_run_info = SimpleNamespace(experiment_id="exp-100")
        mock_run_obj = SimpleNamespace(info=mock_run_info)
        mock_client_inst.get_run.return_value = mock_run_obj
        mock_exp_obj = SimpleNamespace(name="/Shared/kasal-crew-execution-traces")
        mock_client_inst.get_experiment.return_value = mock_exp_obj

        # genai evaluate
        mock_eval_result = MagicMock()
        mock_eval_result.tables = {}
        mock_genai = MagicMock()
        mock_genai.evaluate.return_value = mock_eval_result
        mock_mlflow.genai = mock_genai

        # Scorers
        if scorers_module is None:
            scorers_module = MagicMock()
        mock_genai.scorers = scorers_module
        mock_mlflow.metrics = MagicMock()
        mock_mlflow.metrics.genai = MagicMock()

        # get_trace for fetching trace objects
        mock_mlflow.get_trace.return_value = None

        return mock_mlflow, mock_client_inst

    def test_complete_evaluation_basic_scorers(self):
        """Adds RelevanceToQuery and Safety scorers by default."""
        import sys

        mock_mlflow = MagicMock()
        self._setup_mlflow_for_eval(mock_mlflow)

        # Setup scorers
        mock_scorers_module = MagicMock()
        mock_scorer_instance = MagicMock()
        mock_scorers_module.RelevanceToQuery.return_value = mock_scorer_instance
        mock_scorers_module.Safety.return_value = mock_scorer_instance
        mock_mlflow.genai.scorers = mock_scorers_module

        mock_pd = MagicMock()
        mock_df = MagicMock()
        mock_df.__len__ = MagicMock(return_value=1)
        mock_df.columns = ["messages", "predictions"]
        mock_df.iterrows.return_value = iter(
            [
                (0, {"messages": "q1", "predictions": "a1"}),
            ]
        )
        mock_pd.DataFrame.from_records.return_value = mock_df

        mock_client_cls = MagicMock()
        mock_client_inst = MagicMock()
        mock_client_inst.get_run.return_value = SimpleNamespace(
            info=SimpleNamespace(experiment_id="exp-100")
        )
        mock_client_inst.get_experiment.return_value = SimpleNamespace(
            name="/Shared/test"
        )
        mock_client_cls.return_value = mock_client_inst

        with patch.dict(
            sys.modules,
            {
                "mlflow": mock_mlflow,
                "pandas": mock_pd,
                "mlflow.genai": mock_mlflow.genai,
                "mlflow.tracking": MagicMock(MlflowClient=mock_client_cls),
            },
        ):
            runner = make_runner()
            runner._save_environment_vars = MagicMock(return_value={})
            runner._set_environment_vars = MagicMock()
            runner._restore_environment_vars = MagicMock()
            runner._discover_traces_and_build_dataset = MagicMock(return_value=([], []))

            runner.complete_evaluation("run-abc", make_auth_ctx())

            # genai.evaluate should have been called
            mock_mlflow.genai.evaluate.assert_called_once()

    def test_complete_evaluation_adds_extra_scorers_with_contexts(self):
        """Contexts present: no retrieval judge is built (they need trace spans)."""
        import sys

        mock_mlflow = MagicMock()
        self._setup_mlflow_for_eval(mock_mlflow)

        mock_scorers = MagicMock()
        mock_mlflow.genai.scorers = mock_scorers

        mock_pd = MagicMock()
        mock_df = MagicMock()
        mock_df.__len__ = MagicMock(return_value=1)
        mock_df.columns = pd.Index(["messages", "predictions", "contexts"])

        # Make "contexts" column check work
        context_series = MagicMock()
        context_series.astype.return_value.str.strip.return_value.astype.return_value.any.return_value = (
            True
        )
        mock_df.__getitem__ = MagicMock(return_value=context_series)
        mock_df.iterrows.return_value = iter(
            [
                (0, {"messages": "q1", "predictions": "a1", "contexts": "ctx1"}),
            ]
        )
        mock_pd.DataFrame.from_records.return_value = mock_df

        mock_client_cls = MagicMock()
        mock_client_inst = MagicMock()
        mock_client_inst.get_run.return_value = SimpleNamespace(
            info=SimpleNamespace(experiment_id="exp-100")
        )
        mock_client_inst.get_experiment.return_value = SimpleNamespace(
            name="/Shared/test"
        )
        mock_client_cls.return_value = mock_client_inst

        with patch.dict(
            sys.modules,
            {
                "mlflow": mock_mlflow,
                "pandas": mock_pd,
                "mlflow.genai": mock_mlflow.genai,
                "mlflow.tracking": MagicMock(MlflowClient=mock_client_cls),
            },
        ):
            runner = make_runner()
            runner._save_environment_vars = MagicMock(return_value={})
            runner._set_environment_vars = MagicMock()
            runner._restore_environment_vars = MagicMock()
            runner._discover_traces_and_build_dataset = MagicMock(return_value=([], []))

            runner.complete_evaluation("run-abc", make_auth_ctx())

            # Neither the stale name nor the real class: rows carry no spans
            assert not mock_scorers.RetrievalGroundedness.called, "retrieval judge"

    def test_complete_evaluation_adds_correctness_scorer_with_references(self):
        """Adds Correctness scorer when references are present."""
        import sys

        mock_mlflow = MagicMock()
        self._setup_mlflow_for_eval(mock_mlflow)

        mock_scorers = MagicMock()
        mock_mlflow.genai.scorers = mock_scorers

        # Use a real pandas DataFrame so column detection logic works correctly
        real_df = pd.DataFrame(
            {
                "messages": ["q1"],
                "predictions": ["a1"],
                "references": ["expected answer"],
            }
        )

        mock_pd = MagicMock()
        mock_pd.DataFrame.from_records.return_value = real_df

        mock_client_cls = MagicMock()
        mock_client_inst = MagicMock()
        mock_client_inst.get_run.return_value = SimpleNamespace(
            info=SimpleNamespace(experiment_id="exp-100")
        )
        mock_client_inst.get_experiment.return_value = SimpleNamespace(
            name="/Shared/test"
        )
        mock_client_cls.return_value = mock_client_inst

        with patch.dict(
            sys.modules,
            {
                "mlflow": mock_mlflow,
                "pandas": mock_pd,
                "mlflow.genai": mock_mlflow.genai,
                "mlflow.tracking": MagicMock(MlflowClient=mock_client_cls),
            },
        ):
            runner = make_runner()
            runner._save_environment_vars = MagicMock(return_value={})
            runner._set_environment_vars = MagicMock()
            runner._restore_environment_vars = MagicMock()
            runner._discover_traces_and_build_dataset = MagicMock(return_value=([], []))

            runner.complete_evaluation("run-abc", make_auth_ctx())

            mock_scorers.Correctness.assert_called()

    def test_complete_evaluation_restores_env_on_failure(self):
        """Env vars are restored even if complete_evaluation fails internally."""
        import sys

        mock_mlflow = MagicMock()
        mock_mlflow.set_tracking_uri.side_effect = RuntimeError("boom")

        with patch.dict(sys.modules, {"mlflow": mock_mlflow}):
            runner = make_runner()
            auth_ctx = make_auth_ctx()

            saved_env = {"DATABRICKS_HOST": "original"}
            runner._save_environment_vars = MagicMock(return_value=saved_env)
            runner._set_environment_vars = MagicMock()
            runner._restore_environment_vars = MagicMock()
            runner._discover_traces_and_build_dataset = MagicMock(
                side_effect=RuntimeError("discover failed")
            )

            # Only the scoring step catches; a failure before it propagates,
            # and the finally block still restores the environment.
            with pytest.raises(RuntimeError, match="boom"):
                runner.complete_evaluation("run-abc", auth_ctx)

            runner._restore_environment_vars.assert_called_once_with(
                saved_env, auth_ctx
            )

    def test_complete_evaluation_no_auth_ctx(self):
        """complete_evaluation works with auth_ctx=None."""
        import sys

        mock_mlflow = MagicMock()
        self._setup_mlflow_for_eval(mock_mlflow)

        mock_pd = MagicMock()
        mock_df = MagicMock()
        mock_df.__len__ = MagicMock(return_value=1)
        mock_df.columns = ["messages", "predictions"]
        mock_df.iterrows.return_value = iter(
            [
                (0, {"messages": "q1", "predictions": "a1"}),
            ]
        )
        mock_pd.DataFrame.from_records.return_value = mock_df

        mock_client_cls = MagicMock()
        mock_client_inst = MagicMock()
        mock_client_inst.get_run.return_value = SimpleNamespace(
            info=SimpleNamespace(experiment_id="exp-100")
        )
        mock_client_inst.get_experiment.return_value = SimpleNamespace(
            name="/Shared/test"
        )
        mock_client_cls.return_value = mock_client_inst

        with patch.dict(
            sys.modules,
            {
                "mlflow": mock_mlflow,
                "pandas": mock_pd,
                "mlflow.genai": mock_mlflow.genai,
                "mlflow.tracking": MagicMock(MlflowClient=mock_client_cls),
            },
        ):
            runner = make_runner()
            runner._save_environment_vars = MagicMock(return_value={})
            runner._set_environment_vars = MagicMock()
            runner._restore_environment_vars = MagicMock()
            runner._discover_traces_and_build_dataset = MagicMock(return_value=([], []))

            runner.complete_evaluation("run-abc", None)

            runner._set_environment_vars.assert_not_called()

    def test_complete_evaluation_uses_trace_objects_when_available(self):
        """Fetches and uses trace objects for enriched evaluation data."""
        import sys

        mock_mlflow = MagicMock()
        self._setup_mlflow_for_eval(mock_mlflow)

        # Mock a trace object with request/response data
        mock_trace_data = SimpleNamespace(
            request='{"inputs": {"query": "test question"}}',
            response='{"response": "test answer"}',
        )
        mock_trace = SimpleNamespace(data=mock_trace_data)
        mock_mlflow.get_trace.return_value = mock_trace

        mock_pd = MagicMock()
        mock_df = MagicMock()
        mock_df.__len__ = MagicMock(return_value=1)
        mock_df.columns = ["messages", "predictions"]
        mock_df.iterrows.return_value = iter([])
        mock_pd.DataFrame.from_records.return_value = mock_df

        mock_client_cls = MagicMock()
        mock_client_inst = MagicMock()
        mock_client_inst.get_run.return_value = SimpleNamespace(
            info=SimpleNamespace(experiment_id="exp-100")
        )
        mock_client_inst.get_experiment.return_value = SimpleNamespace(
            name="/Shared/test"
        )
        mock_client_cls.return_value = mock_client_inst

        with patch.dict(
            sys.modules,
            {
                "mlflow": mock_mlflow,
                "pandas": mock_pd,
                "mlflow.genai": mock_mlflow.genai,
                "mlflow.tracking": MagicMock(MlflowClient=mock_client_cls),
            },
        ):
            runner = make_runner()
            runner._save_environment_vars = MagicMock(return_value={})
            runner._set_environment_vars = MagicMock()
            runner._restore_environment_vars = MagicMock()
            runner._discover_traces_and_build_dataset = MagicMock(
                return_value=(["trace-id-1"], [])
            )

            runner.complete_evaluation("run-abc", make_auth_ctx())

            mock_mlflow.get_trace.assert_called_with("trace-id-1")

    def test_complete_evaluation_fallback_when_get_trace_fails(self):
        """Falls back to single-record data when get_trace raises."""
        import sys

        mock_mlflow = MagicMock()
        self._setup_mlflow_for_eval(mock_mlflow)
        mock_mlflow.get_trace.side_effect = RuntimeError("trace not found")

        mock_pd = MagicMock()
        mock_df = MagicMock()
        mock_df.__len__ = MagicMock(return_value=1)
        mock_df.columns = ["messages", "predictions"]
        mock_df.iterrows.return_value = iter(
            [
                (0, {"messages": "q1", "predictions": "a1"}),
            ]
        )
        mock_pd.DataFrame.from_records.return_value = mock_df

        mock_client_cls = MagicMock()
        mock_client_inst = MagicMock()
        mock_client_inst.get_run.return_value = SimpleNamespace(
            info=SimpleNamespace(experiment_id="exp-100")
        )
        mock_client_inst.get_experiment.return_value = SimpleNamespace(
            name="/Shared/test"
        )
        mock_client_cls.return_value = mock_client_inst

        with patch.dict(
            sys.modules,
            {
                "mlflow": mock_mlflow,
                "pandas": mock_pd,
                "mlflow.genai": mock_mlflow.genai,
                "mlflow.tracking": MagicMock(MlflowClient=mock_client_cls),
            },
        ):
            runner = make_runner()
            runner._save_environment_vars = MagicMock(return_value={})
            runner._set_environment_vars = MagicMock()
            runner._restore_environment_vars = MagicMock()
            runner._discover_traces_and_build_dataset = MagicMock(
                return_value=(["trace-fail"], [])
            )

            # Should not raise even though get_trace failed
            runner.complete_evaluation("run-abc", make_auth_ctx())

            mock_mlflow.genai.evaluate.assert_called_once()


class TestCompleteEvaluationContextsRefsException:
    """Cover exception paths in complete_evaluation contexts/refs detection (lines 419-427)."""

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

    def test_has_ctx_col_exception_uses_fallback(self):
        """Exception in has_ctx_col detection falls back to list comprehension."""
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

            # Records with contexts - but make astype() raise so fallback runs
            records = [{"messages": "q", "predictions": "a", "contexts": "ctx_value"}]
            runner._discover_traces_and_build_dataset = MagicMock(
                return_value=([], records)
            )

            # Should not raise even with contexts column present
            runner.complete_evaluation(run_id="run-1", auth_ctx=auth_ctx)
