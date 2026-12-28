"""_NoneAttributeFilter: None-valued extras are dropped before the OTel handler sees them."""

import logging
import os
import tempfile
from unittest.mock import MagicMock, patch

from src.core.logger import LoggerManager


class TestNoneAttributeFilter:
    """Test the _NoneAttributeFilter that sanitizes log records for OTel export.

    The OTLP exporter crashes on None-valued attributes with:
        Invalid type <class 'NoneType'> of value None
    This filter strips those before the OTel LoggingHandler processes them.
    """

    def test_strips_none_valued_extra_attributes(self):
        """Should remove non-standard attributes with None values."""
        from src.core.logger import _NoneAttributeFilter

        filt = _NoneAttributeFilter()
        record = logging.LogRecord(
            name="test",
            level=logging.INFO,
            pathname="",
            lineno=0,
            msg="test message",
            args=None,
            exc_info=None,
        )
        # Simulate MLflow adding experiment_id=None
        record.experiment_id = None
        record.run_id = None

        result = filt.filter(record)

        assert result is True
        assert not hasattr(record, "experiment_id")
        assert not hasattr(record, "run_id")

    def test_preserves_non_none_extra_attributes(self):
        """Should keep extra attributes that have non-None values."""
        from src.core.logger import _NoneAttributeFilter

        filt = _NoneAttributeFilter()
        record = logging.LogRecord(
            name="test",
            level=logging.INFO,
            pathname="",
            lineno=0,
            msg="test message",
            args=None,
            exc_info=None,
        )
        record.experiment_id = "abc123"
        record.custom_field = 42

        result = filt.filter(record)

        assert result is True
        assert record.experiment_id == "abc123"
        assert record.custom_field == 42

    def test_preserves_standard_none_attributes(self):
        """Should NOT strip standard LogRecord attrs even when None (e.g. exc_info)."""
        from src.core.logger import _NoneAttributeFilter

        filt = _NoneAttributeFilter()
        record = logging.LogRecord(
            name="test",
            level=logging.INFO,
            pathname="",
            lineno=0,
            msg="test message",
            args=None,
            exc_info=None,
        )

        result = filt.filter(record)

        assert result is True
        # Standard attrs like exc_info and args should remain even though they are None
        assert hasattr(record, "exc_info")
        assert hasattr(record, "args")

    def test_mixed_none_and_non_none_extras(self):
        """Should strip only the None-valued extras, leaving others intact."""
        from src.core.logger import _NoneAttributeFilter

        filt = _NoneAttributeFilter()
        record = logging.LogRecord(
            name="test",
            level=logging.INFO,
            pathname="",
            lineno=0,
            msg="test message",
            args=None,
            exc_info=None,
        )
        record.experiment_id = None  # Should be stripped
        record.run_name = "my_run"  # Should be kept
        record.trace_id = None  # Should be stripped

        filt.filter(record)

        assert not hasattr(record, "experiment_id")
        assert record.run_name == "my_run"
        assert not hasattr(record, "trace_id")

    def test_no_extras_passes_through(self):
        """Records without extra attributes should pass through unmodified."""
        from src.core.logger import _NoneAttributeFilter

        filt = _NoneAttributeFilter()
        record = logging.LogRecord(
            name="test",
            level=logging.INFO,
            pathname="",
            lineno=0,
            msg="test message",
            args=None,
            exc_info=None,
        )
        set(record.__dict__.keys())

        filt.filter(record)

        # Standard None attrs (args, exc_info) should still be present
        assert hasattr(record, "args")
        assert hasattr(record, "exc_info")

    @patch.dict(
        os.environ,
        {
            "OTEL_EXPORTER_OTLP_ENDPOINT": "http://localhost:4314",
            "OTEL_EXPORTER_OTLP_PROTOCOL": "grpc",
        },
    )
    def test_filter_attached_to_otel_handler(self):
        """The _NoneAttributeFilter should be attached to the OTel handler."""
        LoggerManager._instance = None
        LoggerManager._initialized = False
        with tempfile.TemporaryDirectory() as temp_dir:
            mock_handler = MagicMock(spec=logging.Handler)
            mock_handler.level = logging.INFO

            with (
                patch(
                    "opentelemetry.sdk._logs.LoggerProvider",
                ),
                patch(
                    "opentelemetry.sdk._logs.LoggingHandler",
                    return_value=mock_handler,
                ),
                patch(
                    "opentelemetry.exporter.otlp.proto.grpc._log_exporter.OTLPLogExporter",
                ),
                patch(
                    "opentelemetry.sdk._logs.export.BatchLogRecordProcessor",
                ),
            ):
                manager = LoggerManager.get_instance(temp_dir)
                manager.enable_otel_app_telemetry(enabled=True)

                mock_handler.addFilter.assert_called_once()
                filter_arg = mock_handler.addFilter.call_args[0][0]
                from src.core.logger import _NoneAttributeFilter

                assert isinstance(filter_arg, _NoneAttributeFilter)
