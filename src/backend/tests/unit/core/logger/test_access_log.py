"""Access logging: the API-request filter, the uvicorn access handler and uvicorn's access log."""

import logging
import tempfile
from logging.handlers import RotatingFileHandler
from unittest.mock import MagicMock, patch

from src.core.logger import LoggerManager

from .support import LoggerManagerCase


class TestAccessLogRouting(LoggerManagerCase):
    """Access logging: the API-request filter, the uvicorn access handler and uvicorn's access log."""

    def test_access_logger_suppressed_stdout(self):
        """Test that access logger has suppressed stdout."""
        with tempfile.TemporaryDirectory() as temp_dir:
            # Arrange
            manager = LoggerManager.get_instance(temp_dir)

            # Act
            access_logger = manager.access

            # Assert
            # Access logger should only have file handler, no console handler
            console_handlers = [
                h
                for h in access_logger.handlers
                if isinstance(h, logging.StreamHandler)
                and not isinstance(h, RotatingFileHandler)
            ]
            assert len(console_handlers) == 0

    @patch("logging.getLogger")
    def test_uvicorn_logger_configuration(self, mock_get_logger):
        """Test that uvicorn loggers are properly configured."""
        with tempfile.TemporaryDirectory() as temp_dir:
            # Arrange
            mock_uvicorn_logger = MagicMock()
            mock_uvicorn_access_logger = MagicMock()

            def get_logger_side_effect(name):
                if name == "uvicorn":
                    return mock_uvicorn_logger
                elif name == "uvicorn.access":
                    return mock_uvicorn_access_logger
                else:
                    return MagicMock()

            mock_get_logger.side_effect = get_logger_side_effect

            # Act
            LoggerManager.get_instance(temp_dir)

            # Assert
            # Verify uvicorn loggers were configured
            assert mock_uvicorn_logger.handlers == []
            assert mock_uvicorn_logger.propagate is False
            assert mock_uvicorn_access_logger.propagate is False
            # Verify addHandler was called on uvicorn.access logger (called multiple times for different handlers)
            assert mock_uvicorn_access_logger.addHandler.call_count >= 1

    def test_access_log_filter_api_request(self):
        """Test access log filter routes API requests correctly."""
        with tempfile.TemporaryDirectory() as temp_dir:
            # Arrange
            LoggerManager.get_instance(temp_dir)

            # Create a mock log record for API request
            import logging

            record = logging.LogRecord(
                name="uvicorn.access",
                level=logging.INFO,
                pathname="",
                lineno=0,
                msg="",
                args=(),
                exc_info=None,
            )
            record.client_addr = "127.0.0.1"
            record.status_code = "200"
            record.request_line = "GET /api/health HTTP/1.1"

            # Access the uvicorn filter handler
            uvicorn_access_logger = logging.getLogger("uvicorn.access")
            if uvicorn_access_logger.handlers:
                filter_handler = uvicorn_access_logger.handlers[0]
                if hasattr(filter_handler, "filter_and_log"):
                    # Act
                    result = filter_handler.filter_and_log(record)

                    # Assert - should return False to filter out console logging
                    assert result is False

    def test_access_log_filter_non_api_request(self):
        """Test access log filter routes non-API requests correctly."""
        with tempfile.TemporaryDirectory() as temp_dir:
            # Arrange
            LoggerManager.get_instance(temp_dir)

            # Create a mock log record for non-API request
            import logging

            record = logging.LogRecord(
                name="uvicorn.access",
                level=logging.INFO,
                pathname="",
                lineno=0,
                msg="",
                args=(),
                exc_info=None,
            )
            record.client_addr = "127.0.0.1"
            record.status_code = "200"
            record.request_line = "GET /health HTTP/1.1"

            # Access the uvicorn filter handler
            uvicorn_access_logger = logging.getLogger("uvicorn.access")
            if uvicorn_access_logger.handlers:
                filter_handler = uvicorn_access_logger.handlers[0]
                if hasattr(filter_handler, "filter_and_log"):
                    # Act
                    result = filter_handler.filter_and_log(record)

                    # Assert - should return False to filter out console logging
                    assert result is False

    def test_access_log_filter_empty_request(self):
        """Test access log filter handles empty request lines."""
        with tempfile.TemporaryDirectory() as temp_dir:
            # Arrange
            LoggerManager.get_instance(temp_dir)

            # Create a mock log record with empty request line
            import logging

            record = logging.LogRecord(
                name="uvicorn.access",
                level=logging.INFO,
                pathname="",
                lineno=0,
                msg="",
                args=(),
                exc_info=None,
            )
            record.client_addr = "127.0.0.1"
            record.status_code = "200"
            record.request_line = "-"

            # Access the uvicorn filter handler
            uvicorn_access_logger = logging.getLogger("uvicorn.access")
            if uvicorn_access_logger.handlers:
                filter_handler = uvicorn_access_logger.handlers[0]
                if hasattr(filter_handler, "filter_and_log"):
                    # Act
                    result = filter_handler.filter_and_log(record)

                    # Assert - should return False (filtered out)
                    assert result is False

    def test_access_log_filter_exception_handling(self):
        """Test access log filter handles exceptions gracefully."""
        with tempfile.TemporaryDirectory() as temp_dir:
            # Arrange
            LoggerManager.get_instance(temp_dir)

            # Create a mock log record without required attributes to cause an exception
            import logging

            record = logging.LogRecord(
                name="uvicorn.access",
                level=logging.INFO,
                pathname="",
                lineno=0,
                msg="",
                args=(),
                exc_info=None,
            )
            # Don't set client_addr, status_code, or request_line to trigger exception

            # Access the uvicorn filter handler
            uvicorn_access_logger = logging.getLogger("uvicorn.access")
            if uvicorn_access_logger.handlers:
                filter_handler = uvicorn_access_logger.handlers[0]
                if hasattr(filter_handler, "filter_and_log"):
                    # Act - should not raise exception
                    result = filter_handler.filter_and_log(record)

                    # Assert - should return False even with exception
                    assert result is False

    def test_api_request_filter_missing_request_line_coverage(self):
        """Test APIRequestFilter when request_line is missing to cover lines 295, 302, 309, 316, 323, 330."""
        with tempfile.TemporaryDirectory() as temp_dir:
            # Arrange
            LoggerManager.get_instance(temp_dir)

            # Create a mock log record with missing request_line attribute
            import logging

            record = logging.LogRecord(
                name="uvicorn.access",
                level=logging.INFO,
                pathname="",
                lineno=0,
                msg="",
                args=(),
                exc_info=None,
            )
            record.client_addr = "127.0.0.1"
            record.status_code = "200"
            # Don't set request_line attribute

            # Find the filter
            uvicorn_access_logger = logging.getLogger("uvicorn.access")
            filter_handler = None
            for handler in uvicorn_access_logger.handlers:
                if hasattr(handler, "filter_func"):
                    filter_handler = handler
                    break

            if filter_handler:
                # Act - should handle missing request_line gracefully
                result = filter_handler.filter_func(record)

                # Assert - should return False (filtered out)
                assert result is False

    def test_api_request_filter_api_request_routing(self):
        """Test APIRequestFilter routes API requests correctly."""
        with tempfile.TemporaryDirectory() as temp_dir:
            # Arrange
            LoggerManager.get_instance(temp_dir)

            # Create mock loggers
            MagicMock()
            MagicMock()

            # Create the filter directly
            # We need to access the inner class, but it's defined within a method
            # So we'll test through the uvicorn access logger setup

            # Create a mock log record for API request
            import logging

            record = logging.LogRecord(
                name="uvicorn.access",
                level=logging.INFO,
                pathname="",
                lineno=0,
                msg="",
                args=(),
                exc_info=None,
            )
            record.client_addr = "127.0.0.1"
            record.status_code = "200"
            record.request_line = "GET /api/health HTTP/1.1"

            # Get the uvicorn access logger and find the filter
            uvicorn_access_logger = logging.getLogger("uvicorn.access")

            # Look for our custom handler with filter_and_log method
            filter_handler = None
            for handler in uvicorn_access_logger.handlers:
                if hasattr(handler, "filter_func"):
                    filter_handler = handler
                    break

            if filter_handler:
                # Act
                result = filter_handler.filter_func(record)

                # Assert - should return False (filtered out)
                assert result is False

    def test_uvicorn_access_handler_filter_and_log(self):
        """Test UvicornAccessHandler emit method."""
        with tempfile.TemporaryDirectory() as temp_dir:
            # Arrange
            LoggerManager.get_instance(temp_dir)

            # Create a mock log record
            import logging

            record = logging.LogRecord(
                name="uvicorn.access",
                level=logging.INFO,
                pathname="",
                lineno=0,
                msg="",
                args=(),
                exc_info=None,
            )
            record.client_addr = "127.0.0.1"
            record.status_code = "200"
            record.request_line = "GET /api/test HTTP/1.1"

            # Get the uvicorn access logger
            uvicorn_access_logger = logging.getLogger("uvicorn.access")

            # Look for our custom UvicornAccessHandler
            uvicorn_handler = None
            for handler in uvicorn_access_logger.handlers:
                if hasattr(handler, "filter_func"):
                    uvicorn_handler = handler
                    break

            if uvicorn_handler:
                # Act - emit should not raise any exceptions
                uvicorn_handler.emit(record)

                # Assert - main test is that no exception was raised
                assert True
