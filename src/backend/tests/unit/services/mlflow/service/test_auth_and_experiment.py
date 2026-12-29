"""MLflowService: MLflow auth setup and experiment info."""

from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.services.mlflow.service import MLflowService

from .support import make_service


class TestSetupMlflowAuth:
    @pytest.mark.asyncio
    async def test_spn_auth_success(self):
        svc = make_service()
        with patch.dict(
            "os.environ",
            {
                "DATABRICKS_CLIENT_ID": "cid",
                "DATABRICKS_CLIENT_SECRET": "csec",
                "DATABRICKS_HOST": "https://example.databricks.com",
            },
        ):
            # WorkspaceClient is imported locally inside the method
            mock_w = MagicMock()

            def fake_authenticate():
                def _apply(req):
                    req.headers = {"Authorization": "Bearer tok123"}

                return _apply

            mock_w.config.authenticate = fake_authenticate

            fake_auth_ctx = SimpleNamespace(
                token="tok123",
                workspace_url="https://example.databricks.com",
                auth_method="service_principal",
            )

            with patch.dict(
                "sys.modules",
                {
                    "databricks.sdk": MagicMock(
                        WorkspaceClient=MagicMock(return_value=mock_w)
                    ),
                    "src.utils.databricks_auth": MagicMock(
                        AuthContext=MagicMock(return_value=fake_auth_ctx),
                        get_auth_context=AsyncMock(return_value=fake_auth_ctx),
                    ),
                },
            ):
                auth = await svc._setup_mlflow_auth()
                assert auth is not None

    @pytest.mark.asyncio
    async def test_spn_auth_falls_back_on_exception(self):
        svc = make_service()
        with patch.dict(
            "os.environ",
            {
                "DATABRICKS_CLIENT_ID": "cid",
                "DATABRICKS_CLIENT_SECRET": "csec",
                "DATABRICKS_HOST": "https://x.databricks.com",
            },
        ):
            fake_auth = SimpleNamespace(
                token="pat-tok",
                workspace_url="https://x.databricks.com",
                auth_method="pat",
            )
            with patch.dict(
                "sys.modules",
                {
                    "databricks.sdk": MagicMock(
                        WorkspaceClient=MagicMock(side_effect=Exception("spn fail"))
                    ),
                    "src.utils.databricks_auth": MagicMock(
                        AuthContext=MagicMock(),
                        get_auth_context=AsyncMock(return_value=fake_auth),
                    ),
                },
            ):
                auth = await svc._setup_mlflow_auth()
            assert auth is not None

    @pytest.mark.asyncio
    async def test_no_env_vars_uses_pat(self):
        svc = make_service()
        fake_auth = SimpleNamespace(
            token="my-pat",
            workspace_url="https://ws.databricks.com",
            auth_method="pat",
        )
        with patch.dict("os.environ", {}, clear=True):
            with patch.dict(
                "sys.modules",
                {
                    "src.utils.databricks_auth": MagicMock(
                        get_auth_context=AsyncMock(return_value=fake_auth),
                        AuthContext=MagicMock(),
                    )
                },
            ):
                auth = await svc._setup_mlflow_auth()
        assert auth is not None

    @pytest.mark.asyncio
    async def test_returns_none_when_no_auth(self):
        svc = make_service()
        with patch.dict("os.environ", {}, clear=True):
            with patch.dict(
                "sys.modules",
                {
                    "src.utils.databricks_auth": MagicMock(
                        get_auth_context=AsyncMock(return_value=None),
                        AuthContext=MagicMock(),
                    )
                },
            ):
                auth = await svc._setup_mlflow_auth()
        assert auth is None

    @pytest.mark.asyncio
    async def test_returns_none_when_auth_missing_workspace_url(self):
        svc = make_service()
        fake_auth = SimpleNamespace(token="tok", workspace_url=None, auth_method="pat")
        with patch.dict("os.environ", {}, clear=True):
            with patch.dict(
                "sys.modules",
                {
                    "src.utils.databricks_auth": MagicMock(
                        get_auth_context=AsyncMock(return_value=fake_auth),
                        AuthContext=MagicMock(),
                    )
                },
            ):
                auth = await svc._setup_mlflow_auth()
        assert auth is None

    @pytest.mark.asyncio
    async def test_exception_returns_none(self):
        svc = make_service()
        with patch.dict("os.environ", {}, clear=True):
            with patch.dict(
                "sys.modules",
                {
                    "src.utils.databricks_auth": MagicMock(
                        get_auth_context=AsyncMock(side_effect=Exception("bad")),
                        AuthContext=MagicMock(),
                    )
                },
            ):
                auth = await svc._setup_mlflow_auth()
        assert auth is None


class TestGetExperimentInfo:
    @pytest.mark.asyncio
    async def test_raises_when_no_auth(self):
        svc = make_service()
        with patch.object(svc, "_setup_mlflow_auth", return_value=None):
            with pytest.raises(
                RuntimeError, match="Failed to configure MLflow authentication"
            ):
                await svc.get_experiment_info()

    @pytest.mark.asyncio
    async def test_returns_experiment_info(self):
        svc = make_service()
        fake_auth = SimpleNamespace(
            token="tok",
            workspace_url="https://ws.databricks.com",
            auth_method="pat",
        )
        # get_experiment_info now resolves the experiment via the single
        # authority (the -uc name) and reads UC config; stub both.
        svc.configured_crew_traces_experiment = AsyncMock(
            return_value="/Shared/kasal-team-traces-uc"
        )
        with patch.object(svc, "_setup_mlflow_auth", return_value=fake_auth):
            with patch.object(
                svc, "_get_uc_trace_config", AsyncMock(return_value=(None, None, None))
            ):
                with patch("asyncio.to_thread") as att:
                    att.return_value = {
                        "experiment_id": "123",
                        "experiment_name": "/Shared/kasal-team-traces-uc",
                    }
                    result = await svc.get_experiment_info()
        assert result["experiment_id"] == "123"

    @pytest.mark.asyncio
    async def test_raises_when_experiment_id_empty(self):
        svc = make_service()
        fake_auth = SimpleNamespace(
            token="tok", workspace_url="https://ws.databricks.com", auth_method="pat"
        )
        svc.configured_crew_traces_experiment = AsyncMock(
            return_value="/Shared/kasal-team-traces-uc"
        )
        with patch.object(svc, "_setup_mlflow_auth", return_value=fake_auth):
            with patch.object(
                svc, "_get_uc_trace_config", AsyncMock(return_value=(None, None, None))
            ):
                with patch(
                    "asyncio.to_thread",
                    return_value={"experiment_id": "", "experiment_name": "/test"},
                ):
                    with pytest.raises(
                        RuntimeError, match="Failed to resolve MLflow experiment ID"
                    ):
                        await svc.get_experiment_info()

    @pytest.mark.asyncio
    async def test_reraises_exception(self):
        svc = make_service()
        fake_auth = SimpleNamespace(
            token="tok", workspace_url="https://ws.databricks.com", auth_method="pat"
        )
        svc.configured_crew_traces_experiment = AsyncMock(
            return_value="/Shared/kasal-team-traces-uc"
        )
        with patch.object(svc, "_setup_mlflow_auth", return_value=fake_auth):
            with patch.object(
                svc, "_get_uc_trace_config", AsyncMock(return_value=(None, None, None))
            ):
                with patch("asyncio.to_thread", side_effect=Exception("thread error")):
                    with pytest.raises(Exception, match="thread error"):
                        await svc.get_experiment_info()


@pytest.mark.asyncio
async def test_get_experiment_info_auth_failed_raises_runtimeerror():
    session = AsyncMock()
    svc = MLflowService(session, group_id="g1")
    with patch.object(
        MLflowService, "_setup_mlflow_auth", new=AsyncMock(return_value=None)
    ):
        with pytest.raises(RuntimeError):
            await svc.get_experiment_info()


@pytest.mark.asyncio
async def test_setup_auth_paths(monkeypatch):
    """Test _setup_mlflow_auth returns None when no auth, and auth when available."""
    svc = MLflowService(session=SimpleNamespace(), group_id="g1")

    import sys

    # Ensure SPN env vars are not set so we fall through to PAT
    monkeypatch.delenv("DATABRICKS_CLIENT_ID", raising=False)
    monkeypatch.delenv("DATABRICKS_CLIENT_SECRET", raising=False)

    # _setup_mlflow_auth -> None when no auth
    fake_mod = SimpleNamespace()

    async def no_auth(**kwargs):
        return None

    fake_mod.get_auth_context = no_auth
    monkeypatch.setitem(sys.modules, "src.utils.databricks_auth", fake_mod)
    assert await svc._setup_mlflow_auth() is None

    # returns auth when available (always passes user_token=None)
    async def yes_auth(**kwargs):
        assert kwargs.get("user_token") is None, "Should always pass user_token=None"
        return SimpleNamespace(workspace_url="https://ws", token="t", auth_method="pat")

    fake_mod.get_auth_context = yes_auth
    monkeypatch.setitem(sys.modules, "src.utils.databricks_auth", fake_mod)
    auth = await svc._setup_mlflow_auth()
    assert auth.workspace_url == "https://ws"
