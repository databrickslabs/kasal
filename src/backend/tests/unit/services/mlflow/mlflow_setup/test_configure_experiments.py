"""configure_mlflow_in_subprocess: UC trace storage and the experiment the run uses."""

import os
import sys
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.services.mlflow.mlflow_setup import configure_mlflow_in_subprocess

from .support import make_db_config, make_full_spn_env


class TestConfigureSpnExperiments:
    """configure_mlflow_in_subprocess with service-principal credentials: UC trace storage and the experiment it uses."""

    @pytest.mark.asyncio
    async def test_uc_trace_storage_enables_autolog_without_otlp_or_dest_override(
        self, monkeypatch
    ):
        """When UC trace storage is active (catalog/schema/warehouse set):
        - OTEL_TRACES_EXPORTER is forced to 'none' (no localhost OTLP sidecar);
        - native MLflow autolog IS enabled (spans flow through MLflow's tracer so
          DatabricksUCTableSpanExporter writes them to the UC Delta tables);
        - the Databricks(experiment_id) destination is NOT set (that would route
          to managed storage and skip UC auto-resolution)."""
        for k, v in make_full_spn_env().items():
            monkeypatch.setenv(k, v)
        # Baseline so monkeypatch restores it after the test (no leak).
        monkeypatch.setenv("OTEL_TRACES_EXPORTER", "otlp")
        monkeypatch.setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://localhost:4314")

        mock_mlflow = MagicMock()
        mock_exp = MagicMock()
        mock_exp.experiment_id = "exp-uc"
        mock_mlflow.set_experiment.return_value = mock_exp
        mock_mlflow.tracing = MagicMock()
        mock_mlflow.tracing.enable = MagicMock()
        mock_mlflow.config = MagicMock()
        mock_mlflow.get_tracking_uri.return_value = "databricks"

        mock_wc_instance = MagicMock()
        mock_wc_instance.config.authenticate.return_value = {
            "Authorization": "Bearer uc-spn-token"
        }
        mock_databricks_sdk = MagicMock()
        mock_databricks_sdk.WorkspaceClient = MagicMock(return_value=mock_wc_instance)

        mock_session_ctx = MagicMock()
        mock_session_ctx.__aenter__ = AsyncMock(return_value=MagicMock())
        mock_session_ctx.__aexit__ = AsyncMock(return_value=None)

        # Config with catalog/db_schema/warehouse_id -> UC trace location is built.
        uc_cfg = MagicMock()
        uc_cfg.mlflow_enabled = True
        uc_cfg.catalog = "example_catalog"
        uc_cfg.db_schema = "kasal"
        uc_cfg.warehouse_id = "wh-1"
        uc_cfg.mlflow_experiment_name = "kasal-crew-execution-traces"
        mock_service_instance = MagicMock()
        mock_service_instance.get_databricks_config = AsyncMock(return_value=uc_cfg)

        mock_enable_autologs = MagicMock()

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
                patch(
                    "src.services.mlflow.integration.enable_autologs",
                    mock_enable_autologs,
                ),
                # UC trace location active (real builder needs MLflow >=3.11's
                # UnityCatalog import, which the mocked mlflow breaks here).
                patch(
                    "src.services.mlflow.mlflow_setup._build_uc_trace_location",
                    return_value=MagicMock(),
                ),
            ):
                await configure_mlflow_in_subprocess(
                    db_config=uc_cfg,
                    job_id="job-uc",
                    execution_id="exec-uc",
                    group_id="grp-1",
                )

        # OTLP traces export disabled (no localhost sidecar) ...
        assert os.environ.get("OTEL_TRACES_EXPORTER") == "none"
        assert "OTEL_EXPORTER_OTLP_ENDPOINT" not in os.environ
        # ... native autolog IS enabled (spans -> MLflow tracer -> UC exporter) ...
        mock_enable_autologs.assert_called_once()
        # ... and the experiment-id destination is NOT pinned (would skip UC).
        mock_mlflow.tracing.set_destination.assert_not_called()

    @pytest.mark.asyncio
    async def test_uc_trace_storage_uses_dedicated_uc_experiment(self, monkeypatch):
        """UC trace storage must bind to a dedicated `-uc` experiment, never the
        base experiment the parent-process dispatcher writes managed traces to.

        Regression: a UC Trace Destination can only be linked to an experiment
        that has NEVER contained a trace. The dispatcher (parent process, no DB
        config -> managed traces) poisoned the shared experiment, so the crew's
        UC bind was permanently rejected and the `<prefix>_otel_*` Delta tables
        stayed empty. The crew must use an isolated experiment name."""
        for k, v in make_full_spn_env().items():
            monkeypatch.setenv(k, v)

        mock_mlflow = MagicMock()
        mock_exp = MagicMock()
        mock_exp.experiment_id = "exp-uc"
        mock_mlflow.set_experiment.return_value = mock_exp
        mock_mlflow.tracing = MagicMock()
        mock_mlflow.get_tracking_uri.return_value = "databricks"

        mock_wc_instance = MagicMock()
        mock_wc_instance.config.authenticate.return_value = {
            "Authorization": "Bearer uc-spn-token"
        }
        mock_databricks_sdk = MagicMock()
        mock_databricks_sdk.WorkspaceClient = MagicMock(return_value=mock_wc_instance)

        mock_session_ctx = MagicMock()
        mock_session_ctx.__aenter__ = AsyncMock(return_value=MagicMock())
        mock_session_ctx.__aexit__ = AsyncMock(return_value=None)

        uc_cfg = MagicMock()
        uc_cfg.mlflow_enabled = True
        uc_cfg.catalog = "example_catalog"
        uc_cfg.db_schema = "kasal"
        uc_cfg.warehouse_id = "wh-1"
        mock_service_instance = MagicMock()
        mock_service_instance.get_databricks_config = AsyncMock(return_value=uc_cfg)
        # Experiment name from mlflowconfig.experiment_name; the -uc suffix is
        # applied in the UC-storage branch, giving the dedicated experiment.
        mock_repo = MagicMock()
        mock_repo.get_experiment_name = AsyncMock(
            return_value="kasal-crew-execution-traces"
        )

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
                patch(
                    "src.repositories.mlflow_repository.MLflowRepository",
                    MagicMock(return_value=mock_repo),
                ),
                patch("src.services.mlflow.integration.enable_autologs", MagicMock()),
                patch(
                    "src.services.mlflow.mlflow_setup._build_uc_trace_location",
                    return_value=MagicMock(),
                ),
            ):
                await configure_mlflow_in_subprocess(
                    db_config=uc_cfg,
                    job_id="job-uc",
                    execution_id="exec-uc",
                    group_id="grp-1",
                )

        # The experiment bound for UC traces must be the dedicated `-uc` name,
        # isolated from the dispatcher's base `/Shared/kasal-crew-execution-traces`.
        bound_names = [
            (c.args[0] if c.args else c.kwargs.get("name"))
            for c in mock_mlflow.set_experiment.call_args_list
        ]
        assert "/Shared/kasal-crew-execution-traces-uc" in bound_names
        assert "/Shared/kasal-crew-execution-traces" not in bound_names

    @pytest.mark.asyncio
    async def test_configure_handles_experiment_set_failure(self, monkeypatch):
        """When set_experiment fails, falls back to /Shared/crew-traces."""
        for k, v in make_full_spn_env().items():
            monkeypatch.setenv(k, v)

        mock_mlflow = MagicMock()
        fallback_exp = MagicMock()
        fallback_exp.experiment_id = "exp-fallback"
        mock_mlflow.set_experiment.side_effect = [
            RuntimeError("primary experiment failed"),
            fallback_exp,
        ]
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
                    job_id="j",
                    execution_id="e",
                    group_id="grp-1",
                )

        assert result.enabled is True

    @pytest.mark.asyncio
    async def test_configure_both_experiment_sets_fail(self, monkeypatch):
        """When both set_experiment attempts fail, continues without experiment."""
        for k, v in make_full_spn_env().items():
            monkeypatch.setenv(k, v)

        mock_mlflow = MagicMock()
        mock_mlflow.set_experiment.side_effect = RuntimeError("all experiments fail")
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
                    job_id="j",
                    execution_id="e",
                    group_id="grp-1",
                )

        assert result.enabled is True

    @pytest.mark.asyncio
    async def test_configure_with_custom_experiment_name(self, monkeypatch):
        """Custom experiment name from config gets /Shared/ prefix."""
        for k, v in make_full_spn_env().items():
            monkeypatch.setenv(k, v)

        mock_mlflow = MagicMock()
        mock_exp = MagicMock()
        mock_exp.experiment_id = "exp-custom"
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

        mock_session_ctx = MagicMock()
        mock_session_ctx.__aenter__ = AsyncMock(return_value=MagicMock())
        mock_session_ctx.__aexit__ = AsyncMock(return_value=None)

        # The experiment name now comes from mlflowconfig.experiment_name via
        # MLflowRepository.get_experiment_name (+ /Shared/ prefix), NOT
        # cfg.mlflow_experiment_name. The -uc suffix is applied later in the
        # UC-storage branch.
        fresh_cfg = MagicMock()
        mock_service_instance = MagicMock()
        mock_service_instance.get_databricks_config = AsyncMock(return_value=fresh_cfg)
        mock_repo = MagicMock()
        mock_repo.get_experiment_name = AsyncMock(return_value="my-custom-exp")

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
                patch(
                    "src.repositories.mlflow_repository.MLflowRepository",
                    MagicMock(return_value=mock_repo),
                ),
            ):
                result = await configure_mlflow_in_subprocess(
                    db_config=make_db_config(True),
                    job_id="j",
                    execution_id="e",
                    group_id="grp-1",
                )

        assert result.enabled is True
        if result.tracing_ready:
            assert "/Shared/my-custom-exp" in result.experiment_name
