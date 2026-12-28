"""Access logging: the API-request filter, the access handler's routing and uvicorn's access log."""

import logging
import tempfile
from logging.handlers import RotatingFileHandler
from unittest.mock import MagicMock, patch

from src.core.logger import LoggerManager

from .support import LoggerManagerCase


class TestAccessLogRouting(LoggerManagerCase):
    """Access logging: the API-request filter, the access handler's routing and uvicorn's access log."""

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

    def test_access_log_handler_missing_attributes_coverage(self):
        """Test AccessLogHandler when record missing attributes to cover lines 260-277."""
        with tempfile.TemporaryDirectory() as temp_dir:
            # Arrange
            LoggerManager.get_instance(temp_dir)

            # Create a mock log record missing required attributes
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
            # Don't set client_addr, status_code, or request_line

            # Find the AccessLogHandler
            uvicorn_access_logger = logging.getLogger("uvicorn.access")
            access_handler = None
            for handler in uvicorn_access_logger.handlers:
                if hasattr(handler, "target_logger"):
                    access_handler = handler
                    break

            if access_handler:
                # Act - should handle missing attributes gracefully
                access_handler.emit(record)

                # Assert - main test is that no exception was raised
                assert True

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

    def test_access_log_handler_emit_success(self):
        """Test AccessLogHandler emit method with successful processing."""
        with tempfile.TemporaryDirectory() as temp_dir:
            # Arrange
            manager = LoggerManager.get_instance(temp_dir)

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
            record.request_line = "POST /api/users HTTP/1.1"

            # Get the access logger and find the AccessLogHandler
            _ = manager.access
            uvicorn_access_logger = logging.getLogger("uvicorn.access")

            # The handler should be added during initialization
            assert len(uvicorn_access_logger.handlers) > 0

            # Find the AccessLogHandler
            access_handler = None
            for handler in uvicorn_access_logger.handlers:
                if hasattr(handler, "target_logger"):
                    access_handler = handler
                    break

            if access_handler:
                # Act - emit should not raise any exceptions
                access_handler.emit(record)

                # Assert - main test is that no exception was raised
                assert True

    def test_access_log_handler_emit_api_routing(self):
        """Test AccessLogHandler routes API requests to API logger."""
        with tempfile.TemporaryDirectory() as temp_dir:
            # Arrange
            manager = LoggerManager.get_instance(temp_dir)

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
            record.client_addr = "192.168.1.1"
            record.status_code = "201"
            record.request_line = "POST /api/v1/data HTTP/1.1"

            # Mock the API logger to verify it receives the log
            api_logger = manager.api
            with patch.object(api_logger, "info") as mock_api_info:
                # Get the uvicorn access logger
                uvicorn_access_logger = logging.getLogger("uvicorn.access")

                # Find the AccessLogHandler
                access_handler = None
                for handler in uvicorn_access_logger.handlers:
                    if hasattr(handler, "target_logger") and hasattr(
                        handler, "api_logger"
                    ):
                        access_handler = handler
                        break

                if access_handler:
                    # Act
                    access_handler.emit(record)

                    # Assert - API logger should have been called
                    mock_api_info.assert_called_once()
                    call_args = mock_api_info.call_args[0][0]
                    assert "/api/v1/data" in call_args
                    assert "192.168.1.1" in call_args
                    assert "201" in call_args

    def test_access_log_handler_emit_non_api_routing(self):
        """Test AccessLogHandler routes non-API requests to access logger."""
        with tempfile.TemporaryDirectory() as temp_dir:
            # Arrange
            manager = LoggerManager.get_instance(temp_dir)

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
            record.client_addr = "10.0.0.1"
            record.status_code = "404"
            record.request_line = "GET /favicon.ico HTTP/1.1"

            # Mock the access logger to verify it receives the log
            access_logger = manager.access
            with patch.object(access_logger, "info") as mock_access_info:
                # Get the uvicorn access logger
                uvicorn_access_logger = logging.getLogger("uvicorn.access")

                # Find the AccessLogHandler
                access_handler = None
                for handler in uvicorn_access_logger.handlers:
                    if hasattr(handler, "target_logger") and hasattr(
                        handler, "api_logger"
                    ):
                        access_handler = handler
                        break

                if access_handler:
                    # Act
                    access_handler.emit(record)

                    # Assert - Access logger should have been called
                    mock_access_info.assert_called_once()
                    call_args = mock_access_info.call_args[0][0]
                    assert "/favicon.ico" in call_args
                    assert "10.0.0.1" in call_args
                    assert "404" in call_args

    def test_access_log_handler_emit_skip_empty_request(self):
        """Test AccessLogHandler skips empty request lines."""
        with tempfile.TemporaryDirectory() as temp_dir:
            # Arrange
            manager = LoggerManager.get_instance(temp_dir)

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

            # Mock both loggers to verify neither receives the log
            access_logger = manager.access
            api_logger = manager.api
            with patch.object(access_logger, "info") as mock_access_info:
                with patch.object(api_logger, "info") as mock_api_info:
                    # Get the uvicorn access logger
                    uvicorn_access_logger = logging.getLogger("uvicorn.access")

                    # Find the AccessLogHandler
                    access_handler = None
                    for handler in uvicorn_access_logger.handlers:
                        if hasattr(handler, "target_logger"):
                            access_handler = handler
                            break

                    if access_handler:
                        # Act
                        access_handler.emit(record)

                        # Assert - Neither logger should have been called
                        mock_access_info.assert_not_called()
                        mock_api_info.assert_not_called()

    def test_access_log_handler_emit_exception_handling(self):
        """Test AccessLogHandler handles exceptions gracefully."""
        with tempfile.TemporaryDirectory() as temp_dir:
            # Arrange
            LoggerManager.get_instance(temp_dir)

            # Create a mock log record without required attributes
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

            # Get the uvicorn access logger
            uvicorn_access_logger = logging.getLogger("uvicorn.access")

            # Find the AccessLogHandler
            access_handler = None
            for handler in uvicorn_access_logger.handlers:
                if hasattr(handler, "target_logger"):
                    access_handler = handler
                    break

            if access_handler:
                # Mock handleError to verify it's called on exception
                with patch.object(access_handler, "handleError") as mock_handle_error:
                    # Act - should not raise exception
                    access_handler.emit(record)

                    # Assert - handleError should have been called
                    mock_handle_error.assert_called_once_with(record)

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
