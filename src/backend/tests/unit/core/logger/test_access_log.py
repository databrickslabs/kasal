"""Access logging: the API-request filter, the uvicorn access handler and uvicorn's access log."""

import logging
import tempfile
from logging.handlers import RotatingFileHandler
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

from src.core.logger import LoggerManager
from src.core.uvicorn_access_log import APIRequestFilter, configure_uvicorn_logging

from .support import LoggerManagerCase

#: The exact call uvicorn 0.40 makes for every response
#: (``protocols/http/h11_impl.py`` and ``httptools_impl.py``).
UVICORN_ACCESS_FORMAT = '%s - "%s %s HTTP/%s" %d'


@pytest.fixture
def uvicorn_access_logger():
    """``uvicorn.access`` at INFO, as uvicorn's LOGGING_CONFIG leaves it.

    Restores the logger afterwards, since configuring routing replaces its
    handlers process-wide.
    """
    logger = logging.getLogger("uvicorn.access")
    saved = (logger.level, list(logger.handlers), logger.propagate)
    logger.setLevel(logging.INFO)
    yield logger
    logger.setLevel(saved[0])
    logger.handlers = saved[1]
    logger.propagate = saved[2]


def log_like_uvicorn(path: str, status: int = 200) -> None:
    """Emit one access record on ``uvicorn.access`` the way uvicorn 0.40 does."""
    logging.getLogger("uvicorn.access").info(
        UVICORN_ACCESS_FORMAT, "127.0.0.1:52000", "GET", path, "1.1", status
    )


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

    @pytest.mark.parametrize(
        ("path", "routed_to"),
        [
            ("/api/health", "api"),
            ("/api/v1/executions?limit=5", "api"),
            ("/", "access"),
        ],
    )
    @pytest.mark.usefixtures("uvicorn_access_logger")
    def test_a_uvicorn_request_line_reaches_its_log(self, path, routed_to):
        """The request line uvicorn logs is written to the API or the access log."""
        api_logger, access_logger = MagicMock(), MagicMock()
        configure_uvicorn_logging(api_logger, access_logger)

        log_like_uvicorn(path)

        line = f'127.0.0.1:52000 - "GET {path} HTTP/1.1" 200'
        routed, other = (
            (api_logger, access_logger)
            if routed_to == "api"
            else (access_logger, api_logger)
        )
        routed.info.assert_called_once_with(line)
        other.info.assert_not_called()

    def test_a_record_that_is_not_a_request_line_is_dropped(self):
        """Anything else on uvicorn.access goes nowhere, as before."""
        api_logger, access_logger = MagicMock(), MagicMock()
        record = logging.LogRecord(
            "uvicorn.access", logging.INFO, "", 0, "not a request", (), None
        )

        result = APIRequestFilter(api_logger, access_logger).filter_and_log(record)

        assert result is False
        api_logger.info.assert_not_called()
        access_logger.info.assert_not_called()

    @pytest.mark.usefixtures("uvicorn_access_logger")
    def test_request_lines_are_written_to_the_log_files(self):
        """End to end: uvicorn's call lands in api.log and access.log, not stdout."""
        with tempfile.TemporaryDirectory() as temp_dir:
            manager = LoggerManager.get_instance(temp_dir)

            log_like_uvicorn("/api/flows")
            log_like_uvicorn("/assets/index.js", 304)
            for handler in manager.api.handlers + manager.access.handlers:
                handler.flush()

            api_log = (Path(temp_dir) / "api.log").read_text()
            access_log = (Path(temp_dir) / "access.log").read_text()
            assert '"GET /api/flows HTTP/1.1" 200' in api_log
            assert '"GET /assets/index.js HTTP/1.1" 304' in access_log
            assert "/assets/index.js" not in api_log
