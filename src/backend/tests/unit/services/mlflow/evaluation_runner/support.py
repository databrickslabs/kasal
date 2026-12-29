"""Builders shared by the MLflowEvaluationRunner suites."""

from types import SimpleNamespace
from unittest.mock import MagicMock

from src.services.mlflow.evaluation_runner import MLflowEvaluationRunner
from src.services.prompt_optimization.builtin_judges.bridge import JudgeRoute


def make_exec_obj(**overrides):
    """Build a mock execution object with sensible defaults."""
    defaults = {
        "id": "exec-123",
        "group_id": "group-abc",
        "status": "completed",
        "mlflow_trace_id": None,
        "mlflow_experiment_name": "/Shared/kasal-crew-execution-traces",
    }
    defaults.update(overrides)
    return SimpleNamespace(**defaults)


def make_auth_ctx(**overrides):
    """Build a mock auth context with sensible defaults."""
    defaults = {
        "auth_method": "obo",
        "workspace_url": "https://example.databricks.com",
        "host": "https://example.databricks.com",
        "token": "dapi-test-token",
        "api_base": "https://example.databricks.com/serving-endpoints",
    }
    defaults.update(overrides)
    return SimpleNamespace(**defaults)


def main_loop_route():
    """The judge route a run hands its judges: calls go to the main loop."""
    return JudgeRoute(loop=MagicMock(name="main-loop"))


def make_runner(**overrides):
    """Build an MLflowEvaluationRunner with sensible defaults."""
    defaults = {
        "exec_obj": make_exec_obj(),
        "job_id": "job-456",
        "inputs_text": "What is the capital of France?",
        "prediction_text": "Paris is the capital of France.",
        "judge_model_route": "databricks/databricks-claude-sonnet-4",
        "judge_model_defaulted": False,
        "judge_model": "judge-key",
        "judge_route": main_loop_route(),
    }
    defaults.update(overrides)
    return MLflowEvaluationRunner(**defaults)


# ---------------------------------------------------------------------------
# Module-level patch path prefix
# ---------------------------------------------------------------------------
MOD = "src.services.mlflow.evaluation_runner"


def recording(seen, route):
    from contextlib import nullcontext

    seen.append(route)
    return nullcontext()


def make_minimal_runner(**overrides):
    """Build an MLflowEvaluationRunner without a judge model or judge route."""
    defaults = {
        "exec_obj": SimpleNamespace(
            id="exec-123", group_id="g1", status="completed", mlflow_trace_id=None
        ),
        "job_id": "job-456",
        "inputs_text": "What is AI?",
        "prediction_text": "AI is artificial intelligence.",
        "judge_model_route": "databricks/databricks-claude-sonnet-4",
        "judge_model_defaulted": False,
    }
    defaults.update(overrides)
    return MLflowEvaluationRunner(**defaults)


def make_minimal_auth_ctx(**overrides):
    """Build an auth context with no separate host field."""
    defaults = {
        "workspace_url": "https://example.databricks.com",
        "token": "dapi-test",
        "auth_method": "obo",
        "api_base": "https://example.databricks.com/serving-endpoints",
    }
    defaults.update(overrides)
    return SimpleNamespace(**defaults)
