"""OTLP exporter choice for Databricks App Telemetry.

The HTTP OTLP log exporter has no ``insecure`` parameter (TLS follows the URL
scheme). Passing it raised TypeError inside ``enable_otel_app_telemetry``, whose
broad except logged "Failed to configure" — so with
``OTEL_EXPORTER_OTLP_PROTOCOL=http/protobuf`` telemetry never started. The
existing HTTP test patched the exporter with a bare MagicMock, which accepts any
keyword, so it could not see this; these tests use the real signature.
"""

import logging
import os
import tempfile
from unittest.mock import MagicMock, patch

import pytest
from opentelemetry.exporter.otlp.proto.http._log_exporter import (
    OTLPLogExporter as HTTPLogExporter,
)

from src.core.logger import LoggerManager
from src.core.otel_log_export import _otlp_insecure, otlp_log_exporter


@pytest.fixture
def fresh_manager():
    LoggerManager._instance = None
    LoggerManager._initialized = False
    yield
    LoggerManager._instance = None
    LoggerManager._initialized = False


@patch.dict(
    os.environ,
    {
        "OTEL_EXPORTER_OTLP_ENDPOINT": "http://localhost:4318",
        "OTEL_EXPORTER_OTLP_PROTOCOL": "http/protobuf",
    },
)
def test_http_protocol_activates_telemetry(fresh_manager):
    """An autospec'd exporter rejects unknown keywords exactly like the real one."""
    mock_handler = MagicMock(spec=logging.Handler)
    mock_handler.level = logging.INFO
    with tempfile.TemporaryDirectory() as temp_dir:
        with (
            patch("opentelemetry.sdk._logs.LoggerProvider") as provider_cls,
            patch("opentelemetry.sdk._logs.LoggingHandler", return_value=mock_handler),
            patch("opentelemetry.sdk._logs.export.BatchLogRecordProcessor"),
            patch(
                "opentelemetry.exporter.otlp.proto.http._log_exporter.OTLPLogExporter",
                autospec=True,
            ) as exporter_cls,
        ):
            manager = LoggerManager.get_instance(temp_dir)
            manager.enable_otel_app_telemetry(enabled=True)

            assert manager._otel_logger_provider is provider_cls.return_value
            assert manager._otel_handler is mock_handler
            exporter_cls.assert_called_once_with(endpoint="http://localhost:4318")
            manager._otel_logger_provider = None
            manager._otel_handler = None
            logging.getLogger().removeHandler(mock_handler)


def test_http_exporter_builds_with_the_real_class():
    exporter = otlp_log_exporter("http/protobuf")("http://localhost:4318/v1/logs")
    assert isinstance(exporter, HTTPLogExporter)


def test_grpc_exporter_gets_the_insecure_flag():
    with patch(
        "opentelemetry.exporter.otlp.proto.grpc._log_exporter.OTLPLogExporter"
    ) as grpc_cls:
        otlp_log_exporter("grpc")("https://collector.example.com:4317")
    grpc_cls.assert_called_once_with(
        endpoint="https://collector.example.com:4317", insecure=False
    )


@pytest.mark.parametrize(
    ("endpoint", "insecure"),
    [
        ("http://localhost:4317", True),
        ("https://localhost:4317", True),
        ("https://127.0.0.1:4317", True),
        ("http://collector.example.com:4317", True),
        ("https://collector.example.com:4317", False),
        ("", False),
    ],
)
def test_insecure_follows_host_and_scheme(endpoint, insecure):
    assert _otlp_insecure(endpoint) is insecure
