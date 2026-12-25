"""OpenTelemetry log export: the record filter and the OTLP exporter choice.

Kept apart from ``core.logger`` so the logger module holds configuration (which
environment variables turn export on, where it attaches) and this one the
OTel-specific pieces that need none of it. Nothing here imports OpenTelemetry
at module level: the SDK and the exporters load only when export is enabled.
"""

from __future__ import annotations

import logging
from collections.abc import Callable
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from opentelemetry.sdk._logs.export import LogRecordExporter

# Standard Python LogRecord attributes that may legitimately be None
# (e.g. exc_info, exc_text, stack_info) and should never be stripped.
_STANDARD_LOG_RECORD_ATTRS = frozenset(
    {
        "args",
        "created",
        "exc_info",
        "exc_text",
        "filename",
        "funcName",
        "levelname",
        "levelno",
        "lineno",
        "message",
        "module",
        "msg",
        "msecs",
        "name",
        "pathname",
        "process",
        "processName",
        "relativeCreated",
        "stack_info",
        "thread",
        "threadName",
        "taskName",
    }
)


class _NoneAttributeFilter(logging.Filter):
    """Strips None-valued non-standard attributes from log records.

    The OTel OTLP exporter cannot encode ``None`` values in log record
    attributes — it raises ``Invalid type <class 'NoneType'>``.
    Third-party libraries (notably MLflow) add extra attributes such as
    ``experiment_id=None`` to their Python log records.  This filter
    removes those before the OTel LoggingHandler extracts them.
    """

    def filter(self, record: logging.LogRecord) -> bool:
        for key in list(record.__dict__):
            if (
                record.__dict__[key] is None
                and not key.startswith("_")
                and key not in _STANDARD_LOG_RECORD_ATTRS
            ):
                del record.__dict__[key]
        return True


def _otlp_insecure(endpoint: str) -> bool:
    """Whether a gRPC exporter for ``endpoint`` should skip TLS.

    - Localhost endpoints (Databricks Apps sidecar, local collectors)
      never need TLS — the sidecar runs in the same pod.
    - Remote endpoints respect the URL scheme (http:// = insecure).
    """
    is_localhost = bool(
        endpoint and ("localhost" in endpoint or "127.0.0.1" in endpoint)
    )
    is_http_scheme = bool(endpoint and endpoint.startswith("http://"))
    return is_localhost or is_http_scheme


def otlp_log_exporter(protocol: str) -> Callable[[str], LogRecordExporter]:
    """Import the OTLP log exporter for ``protocol``; build one per endpoint.

    Only the gRPC exporter takes ``insecure``: TLS is a channel option there.
    The HTTP exporter has no such parameter — its TLS follows the URL scheme —
    and passing it raised TypeError, so HTTP telemetry never started.
    """
    if protocol == "grpc":
        from opentelemetry.exporter.otlp.proto.grpc._log_exporter import (
            OTLPLogExporter,
        )

        return lambda endpoint: OTLPLogExporter(
            endpoint=endpoint, insecure=_otlp_insecure(endpoint)
        )

    from opentelemetry.exporter.otlp.proto.http._log_exporter import (
        OTLPLogExporter as HTTPLogExporter,
    )

    return lambda endpoint: HTTPLogExporter(endpoint=endpoint)
