"""The fresh-singleton base shared by the LoggerManager suites."""

from src.core.logger import LoggerManager


class LoggerManagerCase:
    """Each LoggerManager test starts from a fresh singleton (not collected)."""

    def setup_method(self):
        """Set up test environment before each test."""
        # Reset the singleton instance
        LoggerManager._instance = None
        LoggerManager._initialized = False
