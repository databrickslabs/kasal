"""MLflowService.get_trace_deeplink: URL building from auth, job and experiment."""

from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest

from src.services.mlflow.service import MLflowService

from .support import make_service, patch_auth


class TestGetTraceDeeplink:
    @pytest.mark.asyncio
    async def test_returns_url_with_workspace(self):
        svc = make_service()
        svc.configured_crew_traces_experiment = AsyncMock(
            return_value="/Shared/kasal-team-traces-uc"
        )
        fake_auth = SimpleNamespace(
            token="tok",
            workspace_url="https://myws.databricks.com",
            auth_method="pat",
        )
        ctx, m = patch_auth(return_value=fake_auth)
        with ctx:
            with patch("asyncio.to_thread", return_value="exp-123"):
                result = await svc.get_trace_deeplink()
        assert result["workspace_url"] == "https://myws.databricks.com"

    @pytest.mark.asyncio
    async def test_without_an_auth_url_the_groups_configured_url_is_used(self):
        """The fallback used to read the configuration with no group (the legacy
        unscoped row); the teamspace's own URL is already known by then."""
        svc = make_service()
        ctx, m = patch_auth(return_value=None)
        with ctx:
            with patch(
                "src.services.databricks.workspace.service.DatabricksService"
            ) as ds_cls:
                result = await svc.get_trace_deeplink()
        ds_cls.assert_not_called()
        assert result["url"] == "https://test.databricks.com/ml/experiments"
        assert result["workspace_url"] == "https://test.databricks.com"

    @pytest.mark.asyncio
    async def test_with_job_id_retrieves_trace_id(self):
        svc = make_service()
        fake_auth = SimpleNamespace(
            token="tok",
            workspace_url="https://myws.databricks.com",
            auth_method="pat",
        )
        fake_exec = SimpleNamespace(mlflow_trace_id="my-trace-id")
        svc.execution_service.get_run_by_job_id = AsyncMock(return_value=fake_exec)
        svc.configured_crew_traces_experiment = AsyncMock(
            return_value="/Shared/kasal-team-traces-uc"
        )

        ctx, m = patch_auth(return_value=fake_auth)
        with ctx:
            with patch("asyncio.to_thread", return_value="exp-999"):
                result = await svc.get_trace_deeplink(job_id="job-1")
        assert result["trace_id"] == "my-trace-id"

    @pytest.mark.asyncio
    async def test_handles_auth_exception_gracefully(self):
        svc = make_service()
        ctx, m = patch_auth(side_effect=Exception("auth err"))
        with ctx:
            result = await svc.get_trace_deeplink()
        # No auth: no experiment id, but the configured workspace still links.
        assert result["url"] == "https://test.databricks.com/ml/experiments"
        assert result["experiment_id"] == ""

    @pytest.mark.asyncio
    async def test_url_with_experiment_and_workspace_id(self):
        svc = make_service()
        svc.configured_crew_traces_experiment = AsyncMock(
            return_value="/Shared/kasal-team-traces-uc"
        )
        fake_auth = SimpleNamespace(
            token="tok",
            workspace_url="https://abc123.cloud.databricks.com",
            auth_method="pat",
        )
        ctx, m = patch_auth(return_value=fake_auth)
        with ctx:
            with patch("asyncio.to_thread", return_value="exp-456"):
                result = await svc.get_trace_deeplink()
        # workspace_id extracted from URL
        assert result["url"] is not None


@pytest.mark.asyncio
async def test_get_trace_deeplink_with_auth_and_job_id_minimal():
    session = AsyncMock()
    svc = MLflowService(session, group_id="g1")
    svc.configured_crew_traces_experiment = AsyncMock(
        return_value="/Shared/kasal-team-traces-uc"
    )

    # Mock unified auth and experiment id resolution
    with (
        patch(
            "src.utils.databricks_auth.get_auth_context",
            new=AsyncMock(
                return_value=SimpleNamespace(
                    workspace_url="https://abc.cloud.databricks.com",
                    token="t",
                    auth_method="obo",
                )
            ),
        ),
        patch("asyncio.to_thread", new=AsyncMock(return_value="exp-1")),
    ):
        # Also mock execution repo to provide a trace id
        exec_obj = SimpleNamespace(mlflow_trace_id="trace-123")
        svc.execution_service.get_run_by_job_id = AsyncMock(return_value=exec_obj)

        out = await svc.get_trace_deeplink(job_id="job-xyz")
        assert isinstance(out, dict)
        assert out["workspace_url"].startswith("https://abc.cloud.databricks.com")
        assert out["experiment_id"] == "exp-1"
        assert out.get("trace_id") == "trace-123"
        assert out["url"].startswith("https://abc.cloud.databricks.com/ml/experiments/")


@pytest.mark.asyncio
async def test_get_trace_deeplink_builds_url(monkeypatch):
    import sys

    svc = MLflowService(session=SimpleNamespace(), group_id="g1")
    monkeypatch.setattr(
        svc,
        "_configured_workspace_url",
        AsyncMock(return_value="https://acme.databricks.com"),
    )

    # Unified auth returns None immediately (no network/config attempts)
    fake_auth_mod = SimpleNamespace()

    async def no_auth(**kwargs):
        return None

    fake_auth_mod.get_auth_context = no_auth
    monkeypatch.setitem(sys.modules, "src.utils.databricks_auth", fake_auth_mod)

    # no job id
    out = await svc.get_trace_deeplink()
    assert out["url"] == "https://acme.databricks.com/ml/experiments"

    # with job id and trace id
    svc.execution_service.get_run_by_job_id = AsyncMock(
        return_value=SimpleNamespace(mlflow_trace_id=123)
    )
    out2 = await svc.get_trace_deeplink(job_id="job-1")
    assert out2["url"] == (
        "https://acme.databricks.com/ml/experiments?selectedEvaluationId=123"
    )


@pytest.mark.asyncio
async def test_get_trace_deeplink_with_auth_and_experiment_id(monkeypatch):
    # Arrange auth so workspace_id can be derived and avoid real mlflow via to_thread stub
    import sys

    svc = MLflowService(session=SimpleNamespace(), group_id="g1")
    svc.configured_crew_traces_experiment = AsyncMock(
        return_value="/Shared/kasal-team-traces-uc"
    )

    fake_auth_mod = SimpleNamespace()

    async def yes_auth(**kwargs):
        return SimpleNamespace(
            workspace_url="https://acme.databricks.com", token="t", auth_method="pat"
        )

    fake_auth_mod.get_auth_context = yes_auth
    monkeypatch.setitem(sys.modules, "src.utils.databricks_auth", fake_auth_mod)

    # Stub asyncio.to_thread used to resolve experiment id
    async def fake_to_thread(func, *args, **kwargs):
        return "exp123"

    monkeypatch.setattr(
        __import__("asyncio"), "to_thread", fake_to_thread, raising=True
    )

    # Act
    out = await svc.get_trace_deeplink()

    # Assert
    assert out["workspace_id"] == "acme"
    assert "/ml/experiments/exp123/" in out["url"]
    assert "o=acme" in out["url"]
