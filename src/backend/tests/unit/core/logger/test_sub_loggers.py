"""Domain sub-loggers, the memory handlers, and which loggers skip the console."""

import logging
import tempfile
from logging.handlers import RotatingFileHandler

from src.core.logger import LoggerManager

from .support import LoggerManagerCase


class TestSubLoggersAndMemoryHandlers(LoggerManagerCase):
    """Domain sub-loggers, the memory handlers, and which loggers skip the console."""

    def test_scheduler_logger_no_console_handler(self):
        """Test that scheduler logger doesn't have console handler."""
        with tempfile.TemporaryDirectory() as temp_dir:
            # Arrange
            manager = LoggerManager.get_instance(temp_dir)

            # Act
            scheduler_logger = manager.scheduler

            # Assert
            # Scheduler should only have file handler, no console handler
            console_handlers = [
                h
                for h in scheduler_logger.handlers
                if isinstance(h, logging.StreamHandler)
                and not isinstance(h, RotatingFileHandler)
            ]
            assert len(console_handlers) == 0

    def test_memory_handler_configuration(self):
        """Test that LLM logger has MemoryHandler configured."""
        with tempfile.TemporaryDirectory() as temp_dir:
            # Arrange
            manager = LoggerManager.get_instance(temp_dir)

            # Act
            llm_logger = manager.llm

            # Assert
            # Check that LiteLLM logger has memory handler
            litellm_logger = logging.getLogger("LiteLLM")
            memory_handlers = [
                h
                for h in litellm_logger.handlers
                if isinstance(h, logging.handlers.MemoryHandler)
            ]
            assert len(memory_handlers) >= 1

            # Check memory handler configuration
            memory_handler = memory_handlers[0]
            assert memory_handler.capacity == 1024 * 1024
            assert memory_handler.target == llm_logger

    def test_scheduler_sub_loggers_configuration(self):
        """Test that scheduler sub-loggers are configured correctly."""
        with tempfile.TemporaryDirectory() as temp_dir:
            # Arrange
            manager = LoggerManager.get_instance(temp_dir)

            # Act
            _ = manager.scheduler

            # Assert
            # Check that scheduler sub-loggers are configured
            scheduler_sub_loggers = [
                "backendcrew.scheduler",
                "apscheduler.scheduler",
                "apscheduler.executors",
                "apscheduler.jobstores",
            ]

            for logger_name in scheduler_sub_loggers:
                sub_logger = logging.getLogger(logger_name)
                assert sub_logger.propagate is False
                assert sub_logger.level == logging.INFO
                # Should have at least one handler (file handler)
                assert len(sub_logger.handlers) >= 1

    def test_api_sub_loggers_configuration(self):
        """Test that API sub-loggers are configured correctly."""
        with tempfile.TemporaryDirectory() as temp_dir:
            # Arrange
            manager = LoggerManager.get_instance(temp_dir)

            # Act
            _ = manager.api

            # Assert
            # Check that API sub-loggers are configured
            api_sub_loggers = [
                "backendcrew.api.runs",
                "backendcrew.api.jobs",
                "backendcrew.api.tools",
                "backendcrew.api.keys",
                "backendcrew.api.uc_tools",
            ]

            for logger_name in api_sub_loggers:
                sub_logger = logging.getLogger(logger_name)
                assert sub_logger.propagate is False
                assert sub_logger.level == logging.INFO
                # Should have at least one handler (file handler)
                assert len(sub_logger.handlers) >= 1

    def test_llm_config_logger_memory_handler(self):
        """Test that LLM config logger has MemoryHandler configured."""
        with tempfile.TemporaryDirectory() as temp_dir:
            # Arrange
            manager = LoggerManager.get_instance(temp_dir)

            # Act
            llm_logger = manager.llm

            # Assert
            # Check that LLM config logger has memory handler
            llm_config_logger = logging.getLogger("backendcrew.llm_config")
            memory_handlers = [
                h
                for h in llm_config_logger.handlers
                if isinstance(h, logging.handlers.MemoryHandler)
            ]
            assert len(memory_handlers) >= 1

            # Check memory handler configuration
            memory_handler = memory_handlers[0]
            assert memory_handler.capacity == 1024 * 1024
            assert memory_handler.target == llm_logger
