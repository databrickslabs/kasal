"""MLflowService.trigger_evaluation."""

from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.services.mlflow.service import MLflowService

from .support import make_service


class TestTriggerEvaluation:
    @pytest.mark.asyncio
    async def test_raises_when_evaluation_disabled(self):
        svc = make_service()
        svc.repo.is_evaluation_enabled = AsyncMock(return_value=False)
        with pytest.raises(RuntimeError, match="MLflow evaluation is disabled"):
            await svc.trigger_evaluation("job-1")

    @pytest.mark.asyncio
    async def test_raises_when_execution_not_found(self):
        svc = make_service()
        svc.repo.is_evaluation_enabled = AsyncMock(return_value=True)
        svc.execution_service.get_run_by_job_id = AsyncMock(return_value=None)
        with pytest.raises(RuntimeError, match="No execution found"):
            await svc.trigger_evaluation("job-1")

    def _trigger_context(self, judge_model="gpt-4", run_id="r-1", exp_id="e-1"):
        """Build patch stack for trigger_evaluation."""
        from contextlib import ExitStack

        stack = ExitStack()
        fake_auth = SimpleNamespace(
            token="tok", workspace_url="https://ws.databricks.com", auth_method="pat"
        )
        stack.enter_context(
            patch(
                "src.utils.databricks_auth.get_auth_context",
                AsyncMock(return_value=fake_auth),
            )
        )
        stack.enter_context(patch("src.utils.user_context.UserContext", MagicMock()))
        # trigger_evaluation now resolves the crew-traces experiment (a DB read)
        # to pass into the runner; stub it so these unit tests don't need a real
        # group/teamspace lookup.
        stack.enter_context(
            patch.object(
                MLflowService,
                "configured_crew_traces_experiment",
                AsyncMock(return_value="/Shared/kasal-test-traces"),
            )
        )
        mock_runner_cls = MagicMock()
        mock_runner = MagicMock()
        mock_runner.create_run = MagicMock(
            return_value={"experiment_id": exp_id, "run_id": run_id}
        )
        mock_runner_cls.return_value = mock_runner
        stack.enter_context(
            patch(
                "src.services.mlflow.evaluation_runner.MLflowEvaluationRunner",
                mock_runner_cls,
            )
        )
        stack.enter_context(
            patch(
                "asyncio.to_thread",
                AsyncMock(return_value={"experiment_id": exp_id, "run_id": run_id}),
            )
        )
        stack.enter_context(patch("asyncio.create_task", MagicMock()))
        ess_mock = MagicMock()
        ess_mock.update_mlflow_evaluation_run_id = AsyncMock(return_value=True)
        stack.enter_context(
            patch(
                "src.services.execution.status.ExecutionStatusService.update_mlflow_evaluation_run_id",
                AsyncMock(return_value=True),
            )
        )
        return stack

    @pytest.mark.asyncio
    async def test_successful_evaluation_returns_info(self):
        svc = make_service()
        svc.repo.is_evaluation_enabled = AsyncMock(return_value=True)
        fake_exec = SimpleNamespace(
            inputs={"question": "What is AI?"},
            result={"content": "AI is artificial intelligence."},
            mlflow_trace_id=None,
        )
        svc.execution_service.get_run_by_job_id = AsyncMock(return_value=fake_exec)
        with patch.object(
            svc, "_resolve_judge_model", return_value="databricks/claude-sonnet-4"
        ):
            with self._trigger_context():
                result = await svc.trigger_evaluation("job-1")
        assert isinstance(result, dict)

    @pytest.mark.asyncio
    async def test_runner_gets_the_kasal_judge_key_and_the_callers_route(self):
        """Evaluation judges use the configured judge's Kasal key through the
        LLMManager bridge, under the caller's group, on this event loop."""
        import asyncio

        from src.utils.user_context import GroupContext

        svc = make_service()
        svc.repo.is_evaluation_enabled = AsyncMock(return_value=True)
        svc.repo.get_evaluation_judge_model = AsyncMock(
            return_value="databricks/judge-a"
        )
        svc.model_config_service.find_by_key = AsyncMock(
            side_effect=lambda key: SimpleNamespace() if key == "judge-a" else None
        )
        svc.execution_service.get_run_by_job_id = AsyncMock(
            return_value=SimpleNamespace(
                inputs={"question": "q"}, result="a", mlflow_trace_id=None
            )
        )
        group = GroupContext(group_ids=["g1"], access_token="obo")
        with patch.object(svc, "_resolve_judge_model", return_value="gpt-4"):
            with self._trigger_context():
                from src.services.mlflow import evaluation_runner

                await svc.trigger_evaluation("job-1", group_context=group)
                kwargs = evaluation_runner.MLflowEvaluationRunner.call_args.kwargs
        assert kwargs["judge_model"] == "judge-a"
        route = kwargs["judge_route"]
        assert route.group_context is group and route.user_token == "obo"
        assert route.loop is asyncio.get_running_loop()

    @pytest.mark.asyncio
    async def test_inputs_fallback_to_json_dump(self):
        svc = make_service()
        svc.repo.is_evaluation_enabled = AsyncMock(return_value=True)
        fake_exec = SimpleNamespace(
            inputs={"unknown_key": "some value"}, result=None, mlflow_trace_id=None
        )
        svc.execution_service.get_run_by_job_id = AsyncMock(return_value=fake_exec)
        with patch.object(svc, "_resolve_judge_model", return_value="gpt-4"):
            with self._trigger_context(run_id=None):
                result = await svc.trigger_evaluation("job-2")
        assert isinstance(result, dict)

    @pytest.mark.asyncio
    async def test_prediction_from_result_dict_content_key(self):
        svc = make_service()
        svc.repo.is_evaluation_enabled = AsyncMock(return_value=True)
        fake_exec = SimpleNamespace(
            inputs={"query": "test"},
            result={"content": "my answer"},
            mlflow_trace_id=None,
        )
        svc.execution_service.get_run_by_job_id = AsyncMock(return_value=fake_exec)
        with patch.object(svc, "_resolve_judge_model", return_value="gpt-4"):
            with self._trigger_context(run_id=None):
                result = await svc.trigger_evaluation("job-3")
        assert isinstance(result, dict)

    @pytest.mark.asyncio
    async def test_prediction_from_string_result(self):
        svc = make_service()
        svc.repo.is_evaluation_enabled = AsyncMock(return_value=True)
        fake_exec = SimpleNamespace(
            inputs={"task": "do something"},
            result="plain string output",
            mlflow_trace_id=None,
        )
        svc.execution_service.get_run_by_job_id = AsyncMock(return_value=fake_exec)
        with patch.object(svc, "_resolve_judge_model", return_value="gpt-4"):
            with self._trigger_context(run_id=None):
                result = await svc.trigger_evaluation("job-4")
        assert isinstance(result, dict)

    @pytest.mark.asyncio
    async def test_persist_evaluation_failure_is_swallowed(self):
        svc = make_service()
        svc.repo.is_evaluation_enabled = AsyncMock(return_value=True)
        fake_exec = SimpleNamespace(
            inputs={"query": "q"}, result=None, mlflow_trace_id=None
        )
        svc.execution_service.get_run_by_job_id = AsyncMock(return_value=fake_exec)
        with patch.object(svc, "_resolve_judge_model", return_value="gpt-4"):
            with self._trigger_context():
                with patch(
                    "src.services.execution.status.ExecutionStatusService.update_mlflow_evaluation_run_id",
                    AsyncMock(side_effect=Exception("persist fail")),
                ):
                    result = await svc.trigger_evaluation("job-5")
        assert isinstance(result, dict)

    @pytest.mark.asyncio
    async def test_trigger_evaluation_auth_not_required_for_non_databricks_model(self):
        """Cover the non-databricks branch in trigger_evaluation (no auth needed)."""
        svc = make_service()
        svc.repo.is_evaluation_enabled = AsyncMock(return_value=True)
        fake_exec = SimpleNamespace(
            inputs={"prompt": "hello"}, result=None, mlflow_trace_id=None
        )
        svc.execution_service.get_run_by_job_id = AsyncMock(return_value=fake_exec)

        # Non-databricks model - should skip auth
        with patch.object(svc, "_resolve_judge_model", return_value="gpt-4"):
            with (
                patch.object(
                    svc,
                    "configured_crew_traces_experiment",
                    AsyncMock(return_value="/Shared/kasal-test-traces"),
                ),
                patch(
                    "asyncio.to_thread",
                    AsyncMock(return_value={"experiment_id": "e-99", "run_id": None}),
                ),
            ):
                with patch(
                    "src.services.mlflow.evaluation_runner.MLflowEvaluationRunner"
                ) as runner_cls:
                    mock_runner = MagicMock()
                    mock_runner.create_run = MagicMock(
                        return_value={"experiment_id": "e-99", "run_id": None}
                    )
                    runner_cls.return_value = mock_runner
                    with patch(
                        "src.services.execution.status.ExecutionStatusService.update_mlflow_evaluation_run_id",
                        AsyncMock(return_value=True),
                    ):
                        result = await svc.trigger_evaluation("job-99")
        assert isinstance(result, dict)
