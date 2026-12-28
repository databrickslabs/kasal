"""The tracer pipeline both subprocess paths build for a run."""

import importlib
import inspect
import logging
from unittest.mock import MagicMock, patch

import pytest

from src.services.mlflow.mlflow_setup import MlflowSetupResult
from src.services.otel_tracing import run_pipeline
from src.services.otel_tracing.db_exporter import KasalDBSpanExporter


@pytest.fixture
def pieces():
    """The provider and exporters, as doubles; set_tracer_provider recorded."""
    provider = MagicMock()
    with (
        patch.object(
            run_pipeline, "create_kasal_tracer_provider", return_value=provider
        ) as factory,
        patch.object(run_pipeline, "KasalDBSpanExporter") as db,
        patch.object(run_pipeline, "KasalSSESpanProcessor") as sse,
        patch.object(run_pipeline, "KasalMLflowSpanExporter") as mlflow,
        patch.object(run_pipeline.trace, "set_tracer_provider") as set_global,
    ):
        yield {
            "provider": provider,
            "factory": factory,
            "db": db,
            "sse": sse,
            "mlflow": mlflow,
            "set_global": set_global,
        }


def _logger():
    return MagicMock(spec=logging.Logger)


def _ready(**overrides):
    return MlflowSetupResult(enabled=True, tracing_ready=True, **overrides)


class TestInstall:
    def test_builds_the_db_and_sse_processors_and_makes_it_global(self, pieces):
        provider = run_pipeline.install_run_tracer_provider(
            "exec-1", None, _logger(), "[T]", service_name="kasal-flow-engine"
        )
        assert provider is pieces["provider"]
        pieces["factory"].assert_called_once_with(
            job_id="exec-1", service_name="kasal-flow-engine"
        )
        assert provider.add_span_processor.call_count == 2
        pieces["db"].assert_called_once_with("exec-1", None)
        pieces["sse"].assert_called_once_with("exec-1")
        pieces["set_global"].assert_called_once_with(provider)

    def test_reports_how_many_processors_it_attached(self, pieces):
        logger = _logger()
        run_pipeline.install_run_tracer_provider(
            "exec-1", None, logger, "[T]", mlflow_result=_ready()
        )
        logger.info.assert_any_call(
            "%s OTel pipeline: provider has %d span processor(s) for %s",
            "[T]",
            3,
            "exec-1",
        )

    def test_a_missing_instrumentor_is_skipped(self, pieces):
        logger = _logger()
        with patch.dict("sys.modules", {"openinference.instrumentation.crewai": None}):
            run_pipeline.install_run_tracer_provider("exec-1", None, logger, "[T]")
        logger.info.assert_any_call(
            "%s OTel tracing enabled (no CrewAI instrumentor) for %s", "[T]", "exec-1"
        )

    def test_a_failure_while_building_is_raised(self, pieces):
        pieces["provider"].add_span_processor.side_effect = RuntimeError("bug")
        with pytest.raises(RuntimeError, match="bug"):
            run_pipeline.install_run_tracer_provider("exec-1", None, _logger(), "[T]")


class TestAttachMlflowExporter:
    def _attach(self, result):
        provider = MagicMock()
        with patch.object(run_pipeline, "KasalMLflowSpanExporter"):
            added = run_pipeline.attach_mlflow_exporter(
                provider, "exec-1", None, result, _logger(), "[T]"
            )
        return added, provider

    def test_added_when_tracing_is_ready(self):
        result = _ready()
        added, provider = self._attach(result)
        assert added is True
        assert result.otel_exporter_active is True
        provider.add_span_processor.assert_called_once()

    @pytest.mark.parametrize(
        "result",
        [
            None,
            MlflowSetupResult(enabled=True, tracing_ready=False),
            _ready(uc_trace_storage=True),
        ],
        ids=["no-mlflow", "not-ready", "uc-trace-storage"],
    )
    def test_not_added_otherwise(self, result):
        added, provider = self._attach(result)
        assert added is False
        provider.add_span_processor.assert_not_called()
        if result is not None:
            assert result.otel_exporter_active is False


class TestBatching:
    """PERF-014: one DB transaction per batch of spans, not one per span."""

    def test_the_db_exporter_goes_through_a_batch_processor(self):
        provider = MagicMock()
        with (
            patch.object(
                run_pipeline, "create_kasal_tracer_provider", return_value=provider
            ),
            patch.object(run_pipeline, "BatchSpanProcessor") as batch,
            patch.object(run_pipeline.trace, "set_tracer_provider"),
        ):
            run_pipeline.install_run_tracer_provider("exec-1", None, _logger(), "[T]")
        assert isinstance(batch.call_args.args[0], KasalDBSpanExporter)
        assert batch.call_args.kwargs == {"schedule_delay_millis": 1000}
        first = provider.add_span_processor.call_args_list[0].args[0]
        assert first is batch.return_value

    @pytest.mark.parametrize(
        "module_path",
        [
            "src.services.agent_builder.crew_child_run",
            "src.services.flow_builder.flow_child_run",
        ],
    )
    def test_both_executors_build_this_pipeline(self, module_path):
        """Each subprocess path's child run installs the shared pipeline."""
        module = importlib.import_module(module_path)
        assert "install_run_tracer_provider(" in inspect.getsource(module)
