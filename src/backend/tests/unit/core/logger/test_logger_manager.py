"""LoggerManager: the singleton, initialization, directories, handlers and formatters."""

import logging
import os
import tempfile
from logging.handlers import RotatingFileHandler
from pathlib import Path
from unittest.mock import patch

import pytest

from src.core.logger import LoggerManager
from src.utils.paths import BACKEND_ROOT

from .support import LoggerManagerCase


class TestLoggerManagerSetup(LoggerManagerCase):
    """LoggerManager: the singleton, initialization, directories, handlers and formatters."""

    def test_singleton_pattern(self):
        """Test that LoggerManager follows singleton pattern."""
        # Act
        manager1 = LoggerManager()
        manager2 = LoggerManager()

        # Assert
        assert manager1 is manager2
        assert LoggerManager._instance is not None

    def test_get_instance_without_log_dir(self):
        """Test get_instance without providing log directory."""
        # Act
        manager = LoggerManager.get_instance()

        # Assert
        assert isinstance(manager, LoggerManager)
        assert manager is LoggerManager._instance

    def test_get_instance_with_log_dir(self):
        """Test get_instance with log directory initialization."""
        with tempfile.TemporaryDirectory() as temp_dir:
            # Act
            manager = LoggerManager.get_instance(temp_dir)

            # Assert
            assert isinstance(manager, LoggerManager)
            assert manager._log_dir == Path(temp_dir)

    def test_initialization_state(self):
        """Test that initialization state is properly managed."""
        # Act
        manager = LoggerManager()

        # Assert - should be initialized but loggers not created yet
        assert manager._initialized is True
        assert manager._crew_logger is None
        assert manager._system_logger is None
        assert manager._llm_logger is None
        assert manager._scheduler_logger is None
        assert manager._api_logger is None
        assert manager._access_logger is None
        assert manager._guardrails_logger is None

    def test_initialize_with_custom_log_dir(self):
        """Test initialization with custom log directory."""
        with tempfile.TemporaryDirectory() as temp_dir:
            # Arrange
            manager = LoggerManager()

            # Act
            manager.initialize(temp_dir)

            # Assert
            assert manager._log_dir == Path(temp_dir)
            assert manager._log_dir.exists()
            assert manager._crew_logger is not None
            assert manager._system_logger is not None

    @patch.dict(os.environ, {"LOG_DIR": "/custom/log/path"})
    def test_initialize_with_env_log_dir(self):
        """Test initialization using LOG_DIR environment variable."""
        with patch("pathlib.Path.mkdir") as mock_mkdir:
            with patch("src.core.logger.RotatingFileHandler") as mock_handler:
                mock_handler.return_value.level = logging.INFO
                # Arrange
                manager = LoggerManager()

                # Act
                manager.initialize()

                # Assert
                assert manager._log_dir == Path("/custom/log/path")
                mock_mkdir.assert_called_once_with(parents=True, exist_ok=True)

    @patch.dict(os.environ, {}, clear=True)
    def test_initialize_default_log_dir(self):
        """Test initialization with default log directory."""
        with patch("pathlib.Path.mkdir") as mock_mkdir:
            with patch("src.core.logger.RotatingFileHandler") as mock_handler:
                mock_handler.return_value.level = logging.INFO
                # Arrange
                # Reset singleton to avoid prior env-initialized state
                LoggerManager._instance = None
                LoggerManager._initialized = False
                manager = LoggerManager()

                # Act
                manager.initialize()

                # Assert
                # Should default to backend/logs
                expected_path = BACKEND_ROOT / "logs"
                assert manager._log_dir.resolve() == expected_path.resolve()
                mock_mkdir.assert_called_once_with(parents=True, exist_ok=True)

    def test_logger_properties_auto_initialize(self):
        """Test that logger properties auto-initialize when accessed."""
        with tempfile.TemporaryDirectory():
            # Arrange
            manager = LoggerManager()

            with patch.object(manager, "initialize") as mock_init:
                # Act
                _ = manager.crew

                # Assert
                mock_init.assert_called_once()

    def test_all_logger_properties(self):
        """Test that all logger properties return valid loggers."""
        with tempfile.TemporaryDirectory() as temp_dir:
            # Arrange
            manager = LoggerManager.get_instance(temp_dir)

            # Act & Assert
            assert isinstance(manager.crew, logging.Logger)
            assert isinstance(manager.system, logging.Logger)
            assert isinstance(manager.llm, logging.Logger)
            assert isinstance(manager.scheduler, logging.Logger)
            assert isinstance(manager.api, logging.Logger)
            assert isinstance(manager.access, logging.Logger)
            assert isinstance(manager.guardrails, logging.Logger)

    def test_logger_names_and_levels(self):
        """Test that loggers have correct names and levels."""
        with tempfile.TemporaryDirectory() as temp_dir:
            # Arrange
            manager = LoggerManager.get_instance(temp_dir)

            # Act & Assert
            assert manager.crew.name == "crew"
            assert manager.crew.level == logging.INFO
            assert manager.system.name == "system"
            assert manager.system.level == logging.INFO
            assert manager.llm.name == "llm"
            assert manager.llm.level == logging.INFO

    def test_logger_handlers_creation(self):
        """Test that loggers have proper handlers."""
        with tempfile.TemporaryDirectory() as temp_dir:
            # Arrange
            manager = LoggerManager.get_instance(temp_dir)

            # Act
            crew_logger = manager.crew

            # Assert
            assert len(crew_logger.handlers) >= 1  # At least file handler
            # Check for file handler
            file_handlers = [
                h for h in crew_logger.handlers if isinstance(h, RotatingFileHandler)
            ]
            assert len(file_handlers) == 1
            assert file_handlers[0].baseFilename.endswith("crew.log")

    def test_log_directory_creation(self):
        """Test that log directory is created if it doesn't exist."""
        with tempfile.TemporaryDirectory() as temp_dir:
            # Arrange
            log_dir = Path(temp_dir) / "new_logs"
            assert not log_dir.exists()

            # Act
            LoggerManager.get_instance(str(log_dir))

            # Assert
            assert log_dir.exists()
            assert log_dir.is_dir()

    def test_rotating_file_handler_configuration(self):
        """Test that rotating file handlers are properly configured."""
        with tempfile.TemporaryDirectory() as temp_dir:
            # Arrange
            manager = LoggerManager.get_instance(temp_dir)

            # Act
            crew_logger = manager.crew

            # Assert
            file_handlers = [
                h for h in crew_logger.handlers if isinstance(h, RotatingFileHandler)
            ]
            assert len(file_handlers) == 1

            handler = file_handlers[0]
            assert handler.maxBytes == 10 * 1024 * 1024  # 10MB
            assert handler.backupCount == 5

    def test_logger_formatters(self):
        """Test that loggers have proper formatters."""
        with tempfile.TemporaryDirectory() as temp_dir:
            # Arrange
            manager = LoggerManager.get_instance(temp_dir)

            # Act
            crew_logger = manager.crew

            # Assert
            for handler in crew_logger.handlers:
                assert handler.formatter is not None
                # Check that formatter includes domain prefix
                format_string = handler.formatter._fmt
                assert "[CREW]" in format_string

    def test_multiple_initialization_calls(self):
        """Test that multiple initialization calls don't cause issues."""
        with tempfile.TemporaryDirectory() as temp_dir:
            # Arrange
            manager = LoggerManager.get_instance(temp_dir)

            # Act - initialize multiple times
            manager.initialize(temp_dir)
            manager.initialize(temp_dir)

            # Assert - should still work normally
            assert isinstance(manager.crew, logging.Logger)
            assert isinstance(manager.system, logging.Logger)

    @patch("src.core.logger.logging.getLogger")
    def test_error_handling_in_initialization(self, mock_get_logger):
        """Test error handling during logger initialization."""
        # Arrange
        mock_get_logger.side_effect = Exception("Logger creation failed")

        # Act & Assert
        with pytest.raises(Exception, match="Logger creation failed"):
            with tempfile.TemporaryDirectory() as temp_dir:
                LoggerManager.get_instance(temp_dir)

    def test_log_directory_auto_creation(self):
        """Test that log directory structure is created automatically."""
        with tempfile.TemporaryDirectory() as temp_dir:
            # Arrange - create nested path that doesn't exist
            nested_log_dir = Path(temp_dir) / "deep" / "nested" / "logs"

            # Act
            LoggerManager.get_instance(str(nested_log_dir))

            # Assert
            assert nested_log_dir.exists()
            assert nested_log_dir.is_dir()

    def test_logger_propagation_disabled(self):
        """Test that logger propagation is properly disabled."""
        with tempfile.TemporaryDirectory() as temp_dir:
            # Arrange
            manager = LoggerManager.get_instance(temp_dir)

            # Act & Assert - check that specific loggers have propagation disabled
            assert manager.scheduler.propagate is False
            assert manager.access.propagate is False

            # Check uvicorn loggers if they exist
            uvicorn_logger = logging.getLogger("uvicorn")
            uvicorn_access_logger = logging.getLogger("uvicorn.access")

            assert uvicorn_logger.propagate is False
            assert uvicorn_access_logger.propagate is False

    def test_logger_initialization_reinitialization_coverage(self):
        """Test logger initialization when already initialized to cover some missing lines."""
        with tempfile.TemporaryDirectory() as temp_dir:
            # Arrange
            manager = LoggerManager.get_instance(temp_dir)

            # Initialize once
            manager.initialize(temp_dir)

            # Try to initialize again - should handle gracefully
            manager.initialize(temp_dir)

            # Assert logger is still working
            assert manager.crew is not None

    def test_get_logger_attribute_error_coverage(self):
        """Test get_logger when attribute doesn't exist to cover line 139."""
        with tempfile.TemporaryDirectory() as temp_dir:
            # Arrange
            manager = LoggerManager.get_instance(temp_dir)

            # Try to access a non-existent logger attribute
            with pytest.raises(AttributeError):
                # This should trigger line 139 - AttributeError for non-existent logger
                _ = manager.nonexistent_logger

    def test_initialize_already_initialized_no_changes(self):
        """Test that calling initialize when already initialized doesn't change state."""
        with tempfile.TemporaryDirectory() as temp_dir:
            # Arrange
            manager = LoggerManager.get_instance(temp_dir)

            # Get initial state
            initial_crew_logger = manager.crew
            initial_system_logger = manager.system
            initial_log_dir = manager._log_dir

            # Act - initialize again
            manager.initialize(temp_dir)

            # Assert - state should be the same
            assert manager.crew is initial_crew_logger
            assert manager.system is initial_system_logger
            assert manager._log_dir == initial_log_dir
