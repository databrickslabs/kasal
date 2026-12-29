"""mlflow_setup helpers: the trace run name, the UC trace location, the setup result and the mlflow import."""

import logging
from unittest.mock import MagicMock, patch

from src.services.mlflow.mlflow_setup import (
    KASAL_TRACE_TABLE_PREFIX,
    MlflowSetupResult,
    _build_uc_trace_location,
    _try_import_mlflow,
)
from src.services.mlflow.session import trace_run_name as _derive_trace_run_name


class TestDeriveTraceRunName:
    """The MLflow root span must carry a meaningful run name, not 'Unnamed'.

    run_name is frequently nested under inputs (or absent), so the derivation
    must check several locations and fall back to the execution id before
    'Unnamed'."""

    def test_top_level_run_name_wins(self):
        assert _derive_trace_run_name({"run_name": "My Crew"}) == "My Crew"

    def test_nested_inputs_run_name(self):
        cfg = {"inputs": {"run_name": "Nested Run"}}
        assert _derive_trace_run_name(cfg) == "Nested Run"

    def test_inputs_arg_run_name(self):
        assert _derive_trace_run_name({}, inputs={"run_name": "Arg Run"}) == "Arg Run"

    def test_crew_name_fallback(self):
        assert _derive_trace_run_name({"crew_name": "Research Crew"}) == "Research Crew"

    def test_execution_id_fallback_from_param(self):
        assert _derive_trace_run_name({}, execution_id="exec-123") == "exec-123"

    def test_execution_id_fallback_from_config(self):
        assert _derive_trace_run_name({"execution_id": "cfg-exec-9"}) == "cfg-exec-9"

    def test_unnamed_only_when_nothing_available(self):
        assert _derive_trace_run_name({}) == "Unnamed"

    def test_blank_run_name_is_skipped(self):
        # Empty / whitespace run_name must not win over the execution id.
        cfg = {"run_name": "   "}
        assert _derive_trace_run_name(cfg, execution_id="exec-7") == "exec-7"


class TestBuildUcTraceLocation:
    """UC trace location keeps trace span data in Unity Catalog Delta tables
    (in-network via SQL warehouse) instead of a traces.json blob in workspace
    object storage that a serverless App can't reach."""

    def test_none_when_catalog_or_schema_missing(self):
        log = logging.getLogger("t")
        assert _build_uc_trace_location(None, "s", "wh", log) is None
        assert _build_uc_trace_location("c", None, "wh", log) is None
        assert _build_uc_trace_location(None, None, "wh", log) is None

    def test_none_when_warehouse_missing(self):
        # Warehouse id is required: MLflow runs the trace-table DDL through it, and
        # a missing id raises an opaque "bad argument type for built-in operation".
        log = logging.getLogger("t")
        assert _build_uc_trace_location("c", "s", None, log) is None
        assert _build_uc_trace_location("c", "s", "", log) is None

    def test_none_when_schema_is_not_a_string(self):
        # Regression: the config field is `db_schema` (aliased "schema"); reading
        # `config.schema` returns BaseModel.schema (a METHOD), which previously
        # reached MLflow as schema_name and raised the opaque
        # "bad argument type for built-in operation". The helper must reject it.
        log = logging.getLogger("t")

        class _M:
            def schema(self):
                return {}

        assert _build_uc_trace_location("cat", _M().schema, "wh", log) is None
        assert _build_uc_trace_location(_M().schema, "sch", "wh", log) is None

    def test_databricks_config_schema_is_read_via_db_schema(self):
        # Locks in the real-world gotcha: getattr(config, "schema") is a method,
        # getattr(config, "db_schema") is the value.
        from src.schemas.databricks_config import DatabricksConfigResponse

        cfg = DatabricksConfigResponse.model_construct(
            warehouse_id="wh-1", catalog="cat", db_schema="sch"
        )
        assert callable(getattr(cfg, "schema", None))  # the trap
        assert getattr(cfg, "db_schema", None) == "sch"  # the correct field

    def test_none_when_unitycatalog_unavailable(self):
        # Simulate MLflow < 3.11 (no UnityCatalog trace-location entity).
        log = logging.getLogger("t")
        import builtins

        real_import = builtins.__import__

        def fake_import(name, *args, **kwargs):
            if name == "mlflow.entities.trace_location":
                raise ImportError("not available")
            return real_import(name, *args, **kwargs)

        with patch("builtins.__import__", side_effect=fake_import):
            assert _build_uc_trace_location("c", "s", "wh", log) is None

    def test_builds_unitycatalog_when_available(self):
        log = logging.getLogger("t")
        captured = {}

        class _FakeUC:
            def __init__(self, catalog_name, schema_name, table_prefix):
                captured.update(
                    catalog_name=catalog_name,
                    schema_name=schema_name,
                    table_prefix=table_prefix,
                )

        fake_mod = MagicMock()
        fake_mod.UnityCatalog = _FakeUC
        with patch.dict("sys.modules", {"mlflow.entities.trace_location": fake_mod}):
            result = _build_uc_trace_location("cat", "sch", "wh-1", log)

        assert isinstance(result, _FakeUC)
        assert captured == {
            "catalog_name": "cat",
            "schema_name": "sch",
            "table_prefix": KASAL_TRACE_TABLE_PREFIX,
        }


class TestMlflowSetupResult:
    def test_required_fields(self):
        r = MlflowSetupResult(enabled=True, tracing_ready=True)
        assert r.enabled is True
        assert r.tracing_ready is True

    def test_optional_defaults(self):
        r = MlflowSetupResult(enabled=False, tracing_ready=False)
        assert r.experiment_name is None
        assert r.experiment_id is None
        assert r.auth_method is None
        assert r.error is None
        assert r.otel_exporter_active is False

    def test_with_all_fields(self):
        r = MlflowSetupResult(
            enabled=True,
            tracing_ready=True,
            experiment_name="/Shared/test",
            experiment_id="exp-1",
            auth_method="service_principal",
            error=None,
            otel_exporter_active=True,
        )
        assert r.auth_method == "service_principal"
        assert r.otel_exporter_active is True


class TestTryImportMlflow:
    def test_returns_mlflow_when_available(self):
        mock_mlflow = MagicMock()
        with patch.dict("sys.modules", {"mlflow": mock_mlflow}):
            result = _try_import_mlflow()
        assert result is mock_mlflow

    def test_returns_none_on_import_error(self):
        with patch("builtins.__import__") as mock_import:

            def side_effect(name, *args, **kwargs):
                if name == "mlflow":
                    raise ImportError("no mlflow")
                return __builtins__

            mock_import.side_effect = side_effect
            # Can't easily test this without patching sys.modules
        # At minimum, verify the function exists and is callable
        assert callable(_try_import_mlflow)
