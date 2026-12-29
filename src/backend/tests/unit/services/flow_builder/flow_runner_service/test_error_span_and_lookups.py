"""FlowRunnerService error spans and execution lookups through the execution service."""

import uuid
from datetime import datetime
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from .support import make_execution, make_service


class TestEmitErrorSpan:
    """Tests for _emit_error_span helper (lines 78-120)."""

    @pytest.mark.asyncio
    async def test_emit_error_span_success(self):
        svc = make_service()
        with (
            patch(
                "src.services.otel_tracing.otel_config.create_kasal_tracer_provider"
            ) as mock_prov,
            patch("src.services.otel_tracing.db_exporter.KasalDBSpanExporter"),
            patch("opentelemetry.sdk.trace.export.SimpleSpanProcessor"),
        ):
            mock_tracer = MagicMock()
            mock_span = MagicMock()
            mock_tracer.start_as_current_span.return_value.__enter__ = lambda s: (
                mock_span
            )
            mock_tracer.start_as_current_span.return_value.__exit__ = MagicMock(
                return_value=False
            )
            provider_instance = MagicMock()
            provider_instance.get_tracer.return_value = mock_tracer
            mock_prov.return_value = provider_instance
            # Should not raise
            await svc._emit_error_span("job-1", "some error", group_id="g1")

    @pytest.mark.asyncio
    async def test_emit_error_span_with_group_email(self):
        svc = make_service()
        with (
            patch(
                "src.services.otel_tracing.otel_config.create_kasal_tracer_provider"
            ) as mock_prov,
            patch("src.services.otel_tracing.db_exporter.KasalDBSpanExporter"),
            patch("opentelemetry.sdk.trace.export.SimpleSpanProcessor"),
        ):
            provider_instance = MagicMock()
            mock_prov.return_value = provider_instance
            await svc._emit_error_span(
                "job-2", "err", group_id="g1", group_email="u@example.com"
            )

    @pytest.mark.asyncio
    async def test_emit_error_span_exception_swallowed(self):
        svc = make_service()
        with patch(
            "src.services.otel_tracing.otel_config.create_kasal_tracer_provider",
            side_effect=RuntimeError("oops"),
        ):
            # Should not raise - exception is caught internally
            await svc._emit_error_span("job-3", "error msg")


class TestGetFlowExecution:
    """Tests for get_flow_execution (lines 1095-1152)."""

    @pytest.mark.asyncio
    async def test_execution_found(self):
        svc = make_service()
        ex = make_execution(5)
        ex.flow_id = uuid.uuid4()
        ex.job_id = "job-abc"
        ex.result = {"data": "ok"}
        ex.error = None
        ex.created_at = datetime.now()
        ex.updated_at = datetime.now()
        ex.completed_at = None

        svc.flow_execution_service.get_execution = AsyncMock(return_value=ex)
        svc.flow_execution_service.get_node_executions = AsyncMock(return_value=[])

        result = await svc.get_flow_execution(5)
        assert result["success"] is True
        assert result["execution"]["id"] == 5

    @pytest.mark.asyncio
    async def test_execution_not_found(self):
        svc = make_service()
        svc.flow_execution_service.get_execution = AsyncMock(return_value=None)
        result = await svc.get_flow_execution(999)
        assert result["success"] is False
        assert "999" in result["error"]

    @pytest.mark.asyncio
    async def test_execution_service_raises(self):
        svc = make_service()
        svc.flow_execution_service.get_execution = AsyncMock(
            side_effect=RuntimeError("db err")
        )
        result = await svc.get_flow_execution(1)
        assert result["success"] is False

    @pytest.mark.asyncio
    async def test_execution_with_nodes(self):
        svc = make_service()
        ex = make_execution(6)
        ex.flow_id = uuid.uuid4()
        ex.job_id = "j"
        ex.result = {}
        ex.error = None
        ex.created_at = datetime.now()
        ex.updated_at = datetime.now()
        ex.completed_at = None

        node = MagicMock()
        node.id = 10
        node.node_id = "n1"
        node.status = "completed"
        node.agent_id = None
        node.task_id = None
        node.result = {}
        node.error = None
        node.created_at = datetime.now()
        node.updated_at = datetime.now()
        node.completed_at = None

        svc.flow_execution_service.get_execution = AsyncMock(return_value=ex)
        svc.flow_execution_service.get_node_executions = AsyncMock(return_value=[node])

        result = await svc.get_flow_execution(6)
        assert result["success"] is True
        assert len(result["execution"]["nodes"]) == 1


class TestGetFlowExecutionsByFlow:
    """Tests for get_flow_executions_by_flow (lines 1154-1187)."""

    @pytest.mark.asyncio
    async def test_returns_executions(self):
        svc = make_service()
        fid = uuid.uuid4()
        ex = MagicMock()
        ex.id = 1
        ex.job_id = "j1"
        ex.status = "COMPLETED"
        ex.created_at = datetime.now()
        ex.completed_at = None

        svc.flow_execution_service.get_executions_by_flow = AsyncMock(return_value=[ex])
        result = await svc.get_flow_executions_by_flow(fid)
        assert result["success"] is True
        assert len(result["executions"]) == 1

    @pytest.mark.asyncio
    async def test_service_raises(self):
        svc = make_service()
        svc.flow_execution_service.get_executions_by_flow = AsyncMock(
            side_effect=RuntimeError("err")
        )
        result = await svc.get_flow_executions_by_flow(uuid.uuid4())
        assert result["success"] is False
