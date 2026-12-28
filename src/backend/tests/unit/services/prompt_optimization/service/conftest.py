"""Fixtures for the PromptOptimizationService suites."""

from unittest.mock import AsyncMock

import pytest

from src.services.prompt_optimization import run_state as run_state_mod
from src.services.prompt_optimization.service import PromptOptimizationService

from .support import FakeJudgeStore, group, local_mlflow


@pytest.fixture(autouse=True)
def clear_runs():
    run_state_mod._RUNS.clear()
    yield
    run_state_mod._RUNS.clear()


@pytest.fixture(autouse=True)
def configured_judge(monkeypatch):
    """Every test runs against a PROPERLY CONFIGURED system.

    Starting an optimization now refuses when no judge is set, because a judge
    that defaults to the model under optimization grades its own work. The
    workspace judge comes from Configuration → MLflow (not GEPA_JUDGE_MODEL);
    tests that exercise judge resolution pass ``configured=`` directly.
    """
    from src.services.mlflow.service import MLflowService

    monkeypatch.setattr(
        MLflowService,
        "configured_judge_model",
        AsyncMock(return_value="independent-judge"),
    )
    monkeypatch.setattr(
        MLflowService,
        "advanced_settings",
        AsyncMock(
            return_value={"evaluation_max_rows": 200, "optimization_judge_samples": 3}
        ),
    )


@pytest.fixture()
def fake_mlflow(monkeypatch):
    import sys

    store = FakeJudgeStore()
    for name, module in store.modules.items():
        monkeypatch.setitem(sys.modules, name, module)
    monkeypatch.setattr(
        "src.services.prompt_optimization.judges.JudgeRegistry", store.registry_cls
    )
    # The local backend is probed before use; these tests own no server.
    monkeypatch.setattr(
        "src.services.mlflow.local.is_reachable", lambda uri, timeout=2.0: True
    )
    local_mlflow(monkeypatch, "http://127.0.0.1:5555")
    # The local server is a per-workspace setting; the API always passes the
    # caller's group, these tests mostly do not — supply one.
    from src.services.prompt_optimization import judges as judges_module
    from src.services.prompt_optimization.gepa import mlflow_session

    real_resolve = mlflow_session.resolve_mlflow_backend

    async def _with_group(session, group_context):
        return await real_resolve(session, group_context or group())

    monkeypatch.setattr(judges_module, "resolve_mlflow_backend", _with_group)
    real_registry = PromptOptimizationService._resolve_registry

    async def _registry_with_group(self, template_name, group_context):
        return await real_registry(self, template_name, group_context or group())

    monkeypatch.setattr(
        PromptOptimizationService, "_resolve_registry", _registry_with_group
    )
    # The experiment comes from Configuration → MLflow via MLflowService, which
    # these stubbed-mlflow tests do not load.
    monkeypatch.setattr(
        "src.services.prompt_optimization.gepa.mlflow_session.configured_experiment",
        AsyncMock(return_value="kasal"),
    )
    return store
