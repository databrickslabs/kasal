"""The exported app's OTel log export (``agent_server/otel.py``).

With ``OTEL_EXPORTER_OTLP_PROTOCOL=http/protobuf`` the template passed
``insecure=`` to the HTTP exporter, which has no such parameter. The TypeError
landed in the broad ``except`` and was printed as "setup failed", so the app
never exported a log. Only the gRPC exporter takes ``insecure``.
"""

import importlib.util
import logging
from pathlib import Path
from unittest.mock import patch

import pytest

_TEMPLATE = (
    Path(__file__).resolve().parents[4]
    / "src/services/export/templates/databricks_app/agent_server/otel.py"
)
_HTTP = "opentelemetry.exporter.otlp.proto.http._log_exporter.OTLPLogExporter"
_GRPC = "opentelemetry.exporter.otlp.proto.grpc._log_exporter.OTLPLogExporter"
_BATCH = "opentelemetry.sdk._logs.export.BatchLogRecordProcessor"


def _load_template():
    spec = importlib.util.spec_from_file_location("exported_app_otel", _TEMPLATE)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture
def root_handlers():
    """The handlers the call adds to the root logger, removed afterwards."""
    root = logging.getLogger()
    before = list(root.handlers)
    added: list[logging.Handler] = []
    yield added
    for handler in root.handlers[:]:
        if handler not in before:
            root.removeHandler(handler)


def _run(monkeypatch, protocol: str, endpoint: str, added: list) -> None:
    monkeypatch.setenv("OTEL_EXPORTER_OTLP_ENDPOINT", endpoint)
    monkeypatch.setenv("OTEL_EXPORTER_OTLP_PROTOCOL", protocol)
    monkeypatch.delenv("OTEL_EXPORTER_OTLP_LOGS_ENDPOINT", raising=False)
    before = list(logging.getLogger().handlers)
    _load_template().setup_otel_logging()
    added.extend(h for h in logging.getLogger().handlers if h not in before)


def test_http_protocol_starts_the_export(monkeypatch, root_handlers, capsys):
    with patch(_HTTP, autospec=True) as http, patch(_BATCH, autospec=True):
        _run(monkeypatch, "http/protobuf", "https://example.com/v1/logs", root_handlers)

    http.assert_called_once_with(endpoint="https://example.com/v1/logs")
    assert len(root_handlers) == 1
    assert "setup failed" not in capsys.readouterr().out


@pytest.mark.parametrize(
    ("endpoint", "insecure"),
    [
        ("http://localhost:4317", True),
        ("http://127.0.0.1:4317", True),
        ("http://example.com:4317", True),
        ("https://example.com:4317", False),
    ],
)
def test_grpc_protocol_sets_insecure_from_the_endpoint(
    monkeypatch, root_handlers, endpoint, insecure
):
    with patch(_GRPC, autospec=True) as grpc, patch(_BATCH, autospec=True):
        _run(monkeypatch, "grpc", endpoint, root_handlers)

    grpc.assert_called_once_with(endpoint=endpoint, insecure=insecure)
    assert len(root_handlers) == 1
