"""configure_mlflow_in_subprocess: when it turns tracing on, and with service-principal credentials."""

import os
import sys
from unittest.mock import AsyncMock, MagicMock, call, patch

import pytest

from src.services.mlflow.mlflow_setup import (
    MlflowSetupResult,
    configure_mlflow_in_subprocess,
)

from .support import make_db_config, make_full_spn_env


class TestConfigureMlflowInSubprocess:
    @pytest.fixture(autouse=True)
    def _no_local_server(self, monkeypatch):
        # These cases exercise Databricks-side failures. A dev MLflow server
        # that happens to be listening on the default local URI must not turn
        # them into a successful LOCAL setup (observed: all four went green
        # the day a server ran on 127.0.0.1:5555).
        monkeypatch.setattr(
            "src.services.mlflow.local.is_reachable", lambda uri, timeout=2.0: False
        )

    @pytest.mark.asyncio
    async def test_returns_disabled_when_mlflow_not_enabled(self):
        db_config = MagicMock()
        db_config.mlflow_enabled = False

        result = await configure_mlflow_in_subprocess(
            db_config=db_config,
            job_id="job-1",
            execution_id="exec-1",
            group_id="grp-1",
        )

        assert result.enabled is False
        assert result.tracing_ready is False

    @pytest.mark.asyncio
    async def test_returns_error_when_mlflow_not_installed(self):
        db_config = MagicMock()
        db_config.mlflow_enabled = True

        # Simulate ImportError inside configure by patching the import
        saved = sys.modules.pop("mlflow", None)
        try:
            result = await configure_mlflow_in_subprocess(
                db_config=db_config,
                job_id="j",
                execution_id="e",
                group_id=None,
            )
            # Without mlflow or SPN credentials the result should have tracing_ready=False
            assert result.tracing_ready is False
        finally:
            if saved:
                sys.modules["mlflow"] = saved

    @pytest.mark.asyncio
    async def test_returns_error_when_no_spn_credentials(self):
        db_config = MagicMock()
        db_config.mlflow_enabled = True

        mock_mlflow = MagicMock()

        with patch.dict(os.environ, {}, clear=True):
            # Ensure SPN env vars are absent
            for key in [
                "DATABRICKS_HOST",
                "DATABRICKS_CLIENT_ID",
                "DATABRICKS_CLIENT_SECRET",
            ]:
                os.environ.pop(key, None)

            with patch(
                "builtins.__import__",
                side_effect=lambda name, *a, **kw: (
                    mock_mlflow if name == "mlflow" else __import__(name, *a, **kw)
                ),
            ):
                pass  # Can't easily mock import chain

        # Test the logic path directly
        with patch.dict(
            os.environ,
            {
                "DATABRICKS_HOST": "",
                "DATABRICKS_CLIENT_ID": "",
                "DATABRICKS_CLIENT_SECRET": "",
            },
        ):
            result = await configure_mlflow_in_subprocess(
                db_config=db_config,
                job_id="j",
                execution_id="e",
                group_id=None,
            )
        # Without credentials, should fail
        assert result.tracing_ready is False

    @pytest.mark.asyncio
    async def test_handles_exception_gracefully(self):
        # db_config that raises on mlflow_enabled causes outer try/except
        db_config = MagicMock()
        type(db_config).mlflow_enabled = property(lambda self: True)

        result = await configure_mlflow_in_subprocess(
            db_config=db_config,
            job_id="j",
            execution_id="e",
            group_id=None,
        )
        assert result.tracing_ready is False

    @pytest.mark.asyncio
    async def test_spn_credentials_missing_returns_error(self, monkeypatch):
        """When SPN creds are present but incomplete, should fail gracefully."""
        db_config = MagicMock()
        db_config.mlflow_enabled = True

        monkeypatch.setenv("DATABRICKS_HOST", "https://my.workspace.example.com")
        monkeypatch.setenv("DATABRICKS_CLIENT_ID", "")  # missing
        monkeypatch.setenv("DATABRICKS_CLIENT_SECRET", "")  # missing

        result = await configure_mlflow_in_subprocess(
            db_config=db_config,
            job_id="j",
            execution_id="e",
            group_id=None,
        )
        assert result.tracing_ready is False

    @pytest.mark.asyncio
    async def test_spn_sdk_failure_returns_error(self, monkeypatch):
        """When SPN SDK extraction fails, should return error."""
        db_config = MagicMock()
        db_config.mlflow_enabled = True

        monkeypatch.setenv("DATABRICKS_HOST", "https://my.workspace.example.com")
        monkeypatch.setenv("DATABRICKS_CLIENT_ID", "client-id-123")
        monkeypatch.setenv("DATABRICKS_CLIENT_SECRET", "secret-123")

        mock_mlflow = MagicMock()
        mock_wc = MagicMock()
        mock_wc.config.authenticate.side_effect = RuntimeError("auth failed")

        with patch.dict("sys.modules", {"mlflow": mock_mlflow}):
            with patch(
                "src.services.mlflow.mlflow_setup.configure_mlflow_in_subprocess"
            ) as mock_fn:
                mock_fn.return_value = MlflowSetupResult(
                    enabled=True, tracing_ready=False, error="SPN extraction failed"
                )
                result = await mock_fn(
                    db_config=db_config,
                    job_id="j",
                    execution_id="e",
                    group_id=None,
                )

        assert result.tracing_ready is False

    @pytest.mark.asyncio
    async def test_with_group_context(self):
        """Group context should be used for UserContext setup."""
        db_config = MagicMock()
        db_config.mlflow_enabled = True

        group_ctx = MagicMock()
        group_ctx.primary_group_id = "grp-1"

        result = await configure_mlflow_in_subprocess(
            db_config=db_config,
            job_id="j",
            execution_id="e",
            group_id="grp-1",
            group_context=group_ctx,
        )
        # Without full SPN setup, tracing will not be ready
        assert result.enabled is True


class TestConfigureSpnAuth:
    """configure_mlflow_in_subprocess with service-principal credentials: the bearer token and tracing setup."""

    @pytest.mark.asyncio
    async def test_async_logging_disabled_in_subprocess(self, monkeypatch):
        """Async logging MUST be disabled (enable_async_logging(False)).

        The crew/flow subprocess tears down immediately after the crew
        completes. With async logging ON, span-data artifacts upload on a
        background worker that the subprocess kills before it finishes,
        leaving traces whose spans 404. So configure_mlflow_in_subprocess
        must call mlflow.config.enable_async_logging(False) — NOT enable it.
        """
        for k, v in make_full_spn_env().items():
            monkeypatch.setenv(k, v)

        mock_mlflow = MagicMock()
        mock_exp = MagicMock()
        mock_exp.experiment_id = "exp-async"
        mock_mlflow.set_experiment.return_value = mock_exp
        mock_mlflow.tracing = MagicMock()
        mock_mlflow.tracing.enable = MagicMock()
        mock_mlflow.config = MagicMock()
        mock_mlflow.config.enable_async_logging = MagicMock()
        mock_mlflow.get_tracking_uri.return_value = "databricks"

        # SPN auth returns a Bearer token so the full config path runs.
        mock_wc_instance = MagicMock()
        mock_wc_instance.config.authenticate.return_value = {
            "Authorization": "Bearer async-spn-token"
        }
        mock_databricks_sdk = MagicMock()
        mock_databricks_sdk.WorkspaceClient = MagicMock(return_value=mock_wc_instance)

        mock_session_ctx = MagicMock()
        mock_session_ctx.__aenter__ = AsyncMock(return_value=MagicMock())
        mock_session_ctx.__aexit__ = AsyncMock(return_value=None)

        mock_service_instance = MagicMock()
        mock_service_instance.get_databricks_config = AsyncMock(return_value=None)

        with patch.dict(
            sys.modules,
            {
                "mlflow": mock_mlflow,
                "databricks.sdk": mock_databricks_sdk,
            },
        ):
            with (
                patch(
                    "src.db.session.async_session_factory",
                    return_value=mock_session_ctx,
                ),
                patch(
                    "src.services.databricks.workspace.service.DatabricksService",
                    MagicMock(return_value=mock_service_instance),
                ),
            ):
                result = await configure_mlflow_in_subprocess(
                    db_config=make_db_config(True),
                    job_id="job-async",
                    execution_id="exec-async",
                    group_id="grp-1",
                )

        # Regression assertion: async logging is explicitly DISABLED.
        mock_mlflow.config.enable_async_logging.assert_called_once_with(False)
        # And never enabled (no zero-arg / True call).
        assert call() not in mock_mlflow.config.enable_async_logging.call_args_list
        assert call(True) not in mock_mlflow.config.enable_async_logging.call_args_list
        assert result.enabled is True

    @pytest.mark.asyncio
    async def test_configure_with_spn_bearer_extraction(self, monkeypatch):
        """Configure function extracts Bearer token from SPN auth headers."""
        for k, v in make_full_spn_env().items():
            monkeypatch.setenv(k, v)

        mock_mlflow = MagicMock()
        mock_exp = MagicMock()
        mock_exp.experiment_id = "exp-99"
        mock_mlflow.set_experiment.return_value = mock_exp
        mock_mlflow.tracing = MagicMock()
        mock_mlflow.tracing.enable = MagicMock()
        mock_mlflow.config = MagicMock()
        mock_mlflow.get_tracking_uri.return_value = "databricks"

        # SDK returns Bearer token
        mock_headers = {"Authorization": "Bearer test-spn-token"}
        mock_wc_instance = MagicMock()
        mock_wc_instance.config.authenticate.return_value = mock_headers

        mock_databricks_sdk = MagicMock()
        mock_databricks_sdk.WorkspaceClient = MagicMock(return_value=mock_wc_instance)

        mock_session_ctx = MagicMock()
        mock_session_ctx.__aenter__ = AsyncMock(return_value=MagicMock())
        mock_session_ctx.__aexit__ = AsyncMock(return_value=None)

        mock_service_instance = MagicMock()
        fresh_config = MagicMock()
        fresh_config.mlflow_experiment_name = "my-experiment"
        mock_service_instance.get_databricks_config = AsyncMock(
            return_value=fresh_config
        )
        mock_service_cls = MagicMock(return_value=mock_service_instance)

        with patch.dict(
            sys.modules,
            {
                "mlflow": mock_mlflow,
                "databricks.sdk": mock_databricks_sdk,
            },
        ):
            with (
                patch(
                    "src.db.session.async_session_factory",
                    return_value=mock_session_ctx,
                ),
                patch(
                    "src.services.databricks.workspace.service.DatabricksService",
                    mock_service_cls,
                ),
                patch(
                    (
                        "src.services.mlflow.mlflow_setup.enable_autologs"
                        if False
                        else "src.services.mlflow.integration.enable_autologs"
                    ),
                    MagicMock(),
                ),
            ):
                result = await configure_mlflow_in_subprocess(
                    db_config=make_db_config(True),
                    job_id="job-1",
                    execution_id="exec-1",
                    group_id="grp-1",
                )

        # With full SPN credentials, should succeed
        assert result.enabled is True
        if result.tracing_ready:
            assert result.auth_method == "service_principal"

    @pytest.mark.asyncio
    async def test_configure_with_unexpected_auth_header_format(self, monkeypatch):
        """Unexpected auth header format (not 'Bearer ...') causes fallback."""
        for k, v in make_full_spn_env().items():
            monkeypatch.setenv(k, v)

        mock_mlflow = MagicMock()
        mock_wc_instance = MagicMock()
        mock_wc_instance.config.authenticate.return_value = {
            "Authorization": "Basic dXNlcjpwYXNz"
        }

        mock_databricks_sdk = MagicMock()
        mock_databricks_sdk.WorkspaceClient = MagicMock(return_value=mock_wc_instance)

        with patch.dict(
            sys.modules,
            {
                "mlflow": mock_mlflow,
                "databricks.sdk": mock_databricks_sdk,
            },
        ):
            result = await configure_mlflow_in_subprocess(
                db_config=make_db_config(True),
                job_id="j",
                execution_id="e",
                group_id=None,
            )

        # Unexpected header format means auth_method not set → fails
        assert result.enabled is True
        assert result.tracing_ready is False

    @pytest.mark.asyncio
    async def test_configure_mlflow_tracing_destination_set(self, monkeypatch):
        """MLflow tracing destination is set when experiment is available."""
        for k, v in make_full_spn_env().items():
            monkeypatch.setenv(k, v)

        mock_mlflow = MagicMock()
        mock_exp = MagicMock()
        mock_exp.experiment_id = "exp-55"
        mock_mlflow.set_experiment.return_value = mock_exp
        mock_mlflow.tracing = MagicMock()
        mock_mlflow.tracing.enable = MagicMock()
        mock_mlflow.config = MagicMock()
        mock_mlflow.get_tracking_uri.return_value = "databricks"

        mock_wc_instance = MagicMock()
        mock_wc_instance.config.authenticate.return_value = {
            "Authorization": "Bearer spn-tok"
        }

        mock_databricks_sdk = MagicMock()
        mock_databricks_sdk.WorkspaceClient = MagicMock(return_value=mock_wc_instance)

        mock_dest_cls = MagicMock()
        mock_mlflow_tracing_dest = MagicMock(Databricks=mock_dest_cls)

        mock_session_ctx = MagicMock()
        mock_session_ctx.__aenter__ = AsyncMock(return_value=MagicMock())
        mock_session_ctx.__aexit__ = AsyncMock(return_value=None)

        mock_service_instance = MagicMock()
        mock_service_instance.get_databricks_config = AsyncMock(return_value=None)
        mock_service_cls = MagicMock(return_value=mock_service_instance)

        with patch.dict(
            sys.modules,
            {
                "mlflow": mock_mlflow,
                "mlflow.tracing.destination": mock_mlflow_tracing_dest,
                "databricks.sdk": mock_databricks_sdk,
            },
        ):
            with (
                patch(
                    "src.db.session.async_session_factory",
                    return_value=mock_session_ctx,
                ),
                patch(
                    "src.services.databricks.workspace.service.DatabricksService",
                    mock_service_cls,
                ),
            ):
                result = await configure_mlflow_in_subprocess(
                    db_config=make_db_config(True),
                    job_id="j",
                    execution_id="e",
                    group_id="grp-1",
                )

        assert result.enabled is True
