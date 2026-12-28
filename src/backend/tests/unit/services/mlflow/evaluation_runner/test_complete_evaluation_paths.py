"""MLflowEvaluationRunner.complete_evaluation: its branches and the judge-route scorers."""

from unittest.mock import MagicMock, patch

from .support import main_loop_route, make_auth_ctx, make_runner, recording


class TestCompleteEvaluationPaths:
    """Tests for complete_evaluation() covering missing paths."""

    def _setup_complete_eval_mocks(self):
        """Build a comprehensive mock mlflow for complete_evaluation."""

        mock_mlflow = MagicMock()
        mock_mlflow.set_tracking_uri = MagicMock()
        mock_mlflow.get_trace = MagicMock(return_value=None)
        mock_mlflow.set_experiment = MagicMock()
        mock_mlflow.active_run = MagicMock(return_value=None)
        mock_mlflow.log_params = MagicMock()
        mock_mlflow.log_metric = MagicMock()
        mock_mlflow.log_text = MagicMock()

        # Mock MlflowClient
        mock_client = MagicMock()
        mock_run = MagicMock()
        mock_run.info.experiment_id = "exp-complete"
        mock_client.get_run.return_value = mock_run
        mock_exp = MagicMock()
        mock_exp.name = "/Shared/test"
        mock_client.get_experiment.return_value = mock_exp
        mock_mlflow_tracking = MagicMock()
        mock_mlflow_tracking.MlflowClient = MagicMock(return_value=mock_client)

        # Mock run context manager
        mock_run_cm = MagicMock()
        mock_run_cm.__enter__ = MagicMock(return_value=mock_run_cm)
        mock_run_cm.__exit__ = MagicMock(return_value=False)
        mock_mlflow.start_run = MagicMock(return_value=mock_run_cm)

        # Mock genai
        mock_eval_result = MagicMock()
        mock_eval_result.tables = {"eval_results_table": None}
        mock_genai = MagicMock()
        mock_genai.evaluate = MagicMock(return_value=mock_eval_result)
        mock_mlflow.genai = mock_genai

        # Mock scorers
        mock_scorers = MagicMock()
        mock_relevance_cls = MagicMock(return_value=MagicMock())
        mock_safety_cls = MagicMock(return_value=MagicMock())
        mock_scorers.RelevanceToQuery = mock_relevance_cls
        mock_scorers.Safety = mock_safety_cls
        mock_scorers.Groundedness = MagicMock(return_value=MagicMock())
        mock_scorers.Relevance = MagicMock(return_value=MagicMock())
        mock_scorers.Correctness = MagicMock(return_value=MagicMock())
        mock_scorers.ContextSufficiency = MagicMock(return_value=MagicMock())
        mock_genai.scorers = mock_scorers

        return mock_mlflow, mock_mlflow_tracking

    def test_complete_evaluation_basic_success(self):
        """complete_evaluation runs without error with basic setup."""
        import sys

        mock_mlflow, mock_mlflow_tracking = self._setup_complete_eval_mocks()

        with patch.dict(
            sys.modules,
            {
                "mlflow": mock_mlflow,
                "mlflow.tracking": mock_mlflow_tracking,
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
            runner.complete_evaluation(run_id="run-123", auth_ctx=auth_ctx)

            runner._restore_environment_vars.assert_called_once()

    def test_complete_evaluation_with_trace_ids(self):
        """complete_evaluation fetches and uses trace objects when IDs available."""
        import sys

        mock_mlflow, mock_mlflow_tracking = self._setup_complete_eval_mocks()

        mock_trace = MagicMock()
        mock_data = MagicMock()
        mock_data.request = '{"inputs": {"query": "test q"}, "parameters": {}}'
        mock_data.response = '{"response": "test answer"}'
        mock_trace.data = mock_data
        mock_mlflow.get_trace = MagicMock(return_value=mock_trace)

        with patch.dict(
            sys.modules,
            {
                "mlflow": mock_mlflow,
                "mlflow.tracking": mock_mlflow_tracking,
                "mlflow.genai": mock_mlflow.genai,
            },
        ):
            runner = make_runner()
            auth_ctx = make_auth_ctx()

            runner._save_environment_vars = MagicMock(return_value={})
            runner._set_environment_vars = MagicMock()
            runner._restore_environment_vars = MagicMock()
            runner._discover_traces_and_build_dataset = MagicMock(
                return_value=(["trace-abc"], [])
            )

            runner.complete_evaluation(run_id="run-123", auth_ctx=auth_ctx)

        # Should have called get_trace
        mock_mlflow.get_trace.assert_called()

    def test_complete_evaluation_with_eval_table(self):
        """complete_evaluation processes eval_results_table when present."""
        import sys

        import pandas as pd_real

        mock_mlflow, mock_mlflow_tracking = self._setup_complete_eval_mocks()

        # Create a real-ish eval result table
        tbl = pd_real.DataFrame(
            {"score_metric": [0.8, 0.9], "another_metric": [0.7, 0.85]}
        )
        eval_result = MagicMock()
        eval_result.tables = {"eval_results_table": tbl}
        mock_mlflow.genai.evaluate = MagicMock(return_value=eval_result)

        with patch.dict(
            sys.modules,
            {
                "mlflow": mock_mlflow,
                "mlflow.tracking": mock_mlflow_tracking,
                "mlflow.genai": mock_mlflow.genai,
            },
        ):
            runner = make_runner()
            auth_ctx = make_auth_ctx()

            runner._save_environment_vars = MagicMock(return_value={})
            runner._set_environment_vars = MagicMock()
            runner._restore_environment_vars = MagicMock()
            runner._discover_traces_and_build_dataset = MagicMock(return_value=([], []))

            runner.complete_evaluation(run_id="run-123", auth_ctx=auth_ctx)

        # log_metric should have been called for the numeric columns
        assert mock_mlflow.log_metric.call_count >= 2

    def test_complete_evaluation_with_contexts(self):
        """has_ctx_col=True: the retrieval judges are skipped, core ones kept."""
        import sys

        mock_mlflow, mock_mlflow_tracking = self._setup_complete_eval_mocks()

        with patch.dict(
            sys.modules,
            {
                "mlflow": mock_mlflow,
                "mlflow.tracking": mock_mlflow_tracking,
                "mlflow.genai": mock_mlflow.genai,
            },
        ):
            runner = make_runner()
            auth_ctx = make_auth_ctx()

            runner._save_environment_vars = MagicMock(return_value={})
            runner._set_environment_vars = MagicMock()
            runner._restore_environment_vars = MagicMock()
            # Return records with contexts
            records = [{"messages": "q", "predictions": "a", "contexts": "ctx"}]
            runner._discover_traces_and_build_dataset = MagicMock(
                return_value=([], records)
            )

            runner.complete_evaluation(run_id="run-123", auth_ctx=auth_ctx)

        assert not mock_mlflow.genai.scorers.Groundedness.called  # stale name gone
        mock_mlflow.genai.scorers.RelevanceToQuery.assert_called()

    def test_complete_evaluation_with_references(self):
        """complete_evaluation adds Correctness scorer when has_ref_col=True."""
        import sys

        mock_mlflow, mock_mlflow_tracking = self._setup_complete_eval_mocks()

        with patch.dict(
            sys.modules,
            {
                "mlflow": mock_mlflow,
                "mlflow.tracking": mock_mlflow_tracking,
                "mlflow.genai": mock_mlflow.genai,
            },
        ):
            runner = make_runner()
            auth_ctx = make_auth_ctx()

            runner._save_environment_vars = MagicMock(return_value={})
            runner._set_environment_vars = MagicMock()
            runner._restore_environment_vars = MagicMock()
            records = [{"messages": "q", "predictions": "a", "references": "expected"}]
            runner._discover_traces_and_build_dataset = MagicMock(
                return_value=([], records)
            )

            runner.complete_evaluation(run_id="run-123", auth_ctx=auth_ctx)

        mock_mlflow.genai.scorers.Correctness.assert_called()

    def test_complete_evaluation_no_auth_ctx(self):
        """complete_evaluation works with auth_ctx=None."""
        import sys

        mock_mlflow, mock_mlflow_tracking = self._setup_complete_eval_mocks()

        with patch.dict(
            sys.modules,
            {
                "mlflow": mock_mlflow,
                "mlflow.tracking": mock_mlflow_tracking,
                "mlflow.genai": mock_mlflow.genai,
            },
        ):
            runner = make_runner()

            runner._save_environment_vars = MagicMock(return_value={})
            runner._set_environment_vars = MagicMock()
            runner._restore_environment_vars = MagicMock()
            runner._discover_traces_and_build_dataset = MagicMock(return_value=([], []))

            runner.complete_evaluation(run_id="run-123", auth_ctx=None)

            # _set_environment_vars should not be called
            runner._set_environment_vars.assert_not_called()

    def test_complete_evaluation_genai_evaluate_fails(self):
        """complete_evaluation handles mlflow.genai.evaluate failure gracefully."""
        import sys

        mock_mlflow, mock_mlflow_tracking = self._setup_complete_eval_mocks()
        mock_mlflow.genai.evaluate = MagicMock(
            side_effect=RuntimeError("evaluate failed")
        )

        with patch.dict(
            sys.modules,
            {
                "mlflow": mock_mlflow,
                "mlflow.tracking": mock_mlflow_tracking,
                "mlflow.genai": mock_mlflow.genai,
            },
        ):
            runner = make_runner()
            auth_ctx = make_auth_ctx()

            runner._save_environment_vars = MagicMock(return_value={})
            runner._set_environment_vars = MagicMock()
            runner._restore_environment_vars = MagicMock()
            runner._discover_traces_and_build_dataset = MagicMock(return_value=([], []))

            # Should not raise - errors are swallowed in complete_evaluation
            runner.complete_evaluation(run_id="run-123", auth_ctx=auth_ctx)

        # restore should still be called
        runner._restore_environment_vars.assert_called_once()

    def test_complete_evaluation_trace_fetch_failure(self):
        """complete_evaluation handles trace fetch failure for individual traces."""
        import sys

        mock_mlflow, mock_mlflow_tracking = self._setup_complete_eval_mocks()
        mock_mlflow.get_trace = MagicMock(side_effect=RuntimeError("trace not found"))

        with patch.dict(
            sys.modules,
            {
                "mlflow": mock_mlflow,
                "mlflow.tracking": mock_mlflow_tracking,
                "mlflow.genai": mock_mlflow.genai,
            },
        ):
            runner = make_runner()
            auth_ctx = make_auth_ctx()

            runner._save_environment_vars = MagicMock(return_value={})
            runner._set_environment_vars = MagicMock()
            runner._restore_environment_vars = MagicMock()
            runner._discover_traces_and_build_dataset = MagicMock(
                return_value=(["t1", "t2"], [])
            )

            # Should not raise
            runner.complete_evaluation(run_id="run-123", auth_ctx=auth_ctx)

    def test_complete_evaluation_with_valid_traces_uses_trace_format(self):
        """complete_evaluation uses trace format when valid trace objects with request JSON."""
        import sys

        mock_mlflow, mock_mlflow_tracking = self._setup_complete_eval_mocks()

        mock_trace = MagicMock()
        mock_data = MagicMock()
        mock_data.request = '{"query": "test question"}'
        mock_data.response = None
        mock_trace.data = mock_data
        mock_mlflow.get_trace = MagicMock(return_value=mock_trace)

        with patch.dict(
            sys.modules,
            {
                "mlflow": mock_mlflow,
                "mlflow.tracking": mock_mlflow_tracking,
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

            runner.complete_evaluation(run_id="run-123", auth_ctx=auth_ctx)

        mock_mlflow.genai.evaluate.assert_called_once()

    def test_complete_evaluation_scorer_init_fails(self):
        """complete_evaluation handles scorer instantiation failure gracefully."""
        import sys

        mock_mlflow, mock_mlflow_tracking = self._setup_complete_eval_mocks()
        mock_mlflow.genai.scorers.RelevanceToQuery = MagicMock(
            side_effect=RuntimeError("scorer error")
        )

        with patch.dict(
            sys.modules,
            {
                "mlflow": mock_mlflow,
                "mlflow.tracking": mock_mlflow_tracking,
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
            runner.complete_evaluation(run_id="run-123", auth_ctx=auth_ctx)


class TestCompleteEvaluationScorerRoutePaths:
    """Cover scorer route URI conversion paths (lines 584, 593-603)."""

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
        # Return None for scorer (cls is None) for Safety but normal for Relevance
        mock_scorers = MagicMock()
        mock_scorers.RelevanceToQuery = MagicMock(return_value=MagicMock())
        mock_scorers.Safety = None  # cls is None → triggers line 601-602
        mock_mlflow.genai.scorers = mock_scorers
        mock_tracking = MagicMock()
        mock_client = MagicMock()
        mock_run_obj = MagicMock()
        mock_run_obj.info.experiment_id = "exp-1"
        mock_client.get_run.return_value = mock_run_obj
        mock_client.get_experiment.return_value = MagicMock(name="/Shared/test")
        mock_tracking.MlflowClient = MagicMock(return_value=mock_client)
        return mock_mlflow, mock_tracking

    def test_scorer_cls_is_none_skips(self):
        """When scorer class is None (not found), it logs warning and skips."""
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

            # Should not raise
            runner.complete_evaluation(run_id="run-1", auth_ctx=auth_ctx)

    def _run(self, **runner_kwargs):
        import sys

        mock_mlflow, mock_tracking = self._setup_mocks()
        mock_mlflow.genai.scorers.Safety = MagicMock(return_value=MagicMock())
        with patch.dict(
            sys.modules,
            {
                "mlflow": mock_mlflow,
                "mlflow.tracking": mock_tracking,
                "mlflow.genai": mock_mlflow.genai,
            },
        ):
            runner = make_runner(**runner_kwargs)
            runner._save_environment_vars = MagicMock(return_value={})
            runner._set_environment_vars = MagicMock()
            runner._restore_environment_vars = MagicMock()
            runner._discover_traces_and_build_dataset = MagicMock(return_value=([], []))
            runner.complete_evaluation(run_id="run-1", auth_ctx=make_auth_ctx())
        return mock_mlflow

    def test_scorers_get_the_bridge_placeholder_and_run_under_the_route(self):
        """Judges are built on ``openai:/kasal-judge--<key>`` and evaluate runs
        inside ``judging(route)``, so their calls reach LLMManager."""
        route = main_loop_route()
        seen = []
        with patch(
            "src.services.mlflow.evaluation_judges.judging",
            side_effect=lambda r: recording(seen, r),
        ):
            mock_mlflow = self._run(judge_model="judge-key", judge_route=route)
        mock_mlflow.genai.scorers.RelevanceToQuery.assert_called_with(
            model="openai:/kasal-judge--judge-key"
        )
        assert seen == [route]
        mock_mlflow.genai.evaluate.assert_called_once()

    def test_no_judge_model_evaluates_without_judges(self):
        """No resolvable judge model: evaluate still runs, with no scorers."""
        mock_mlflow = self._run(judge_model=None, judge_route=None)
        mock_mlflow.genai.scorers.RelevanceToQuery.assert_not_called()
        assert mock_mlflow.genai.evaluate.call_args.kwargs["scorers"] == []
