"""
Unit tests for src/services/execution/subprocess_bootstrap.py
"""

import importlib
import io
import logging
import os
import pkgutil
import sys
from unittest.mock import MagicMock, patch

import pytest

from src.services.execution.subprocess_bootstrap import (
    RUN_LOGGERS,
    configure_subprocess_logging,
    prepare_child_environment,
    restore_stdout_stderr,
    run_log_level,
    suppress_stdout_stderr,
)
from src.services.settings.auth_store import ServiceAuthStore


class TestSuppressRestoreStdout:
    """Tests for suppress_stdout_stderr and restore_stdout_stderr."""

    def test_suppress_stdout_stderr(self):
        orig_stdout, orig_stderr = sys.stdout, sys.stderr
        original_stdout, original_stderr, captured = suppress_stdout_stderr()
        assert sys.stdout is captured
        assert sys.stderr is captured
        # Restore before assertions
        restore_stdout_stderr(original_stdout, original_stderr)
        assert sys.stdout is orig_stdout
        assert sys.stderr is orig_stderr

    def test_restore_stdout_stderr(self):
        orig_stdout = sys.stdout
        orig_stderr = sys.stderr
        fake_out = io.StringIO()
        fake_err = io.StringIO()
        sys.stdout = fake_out
        sys.stderr = fake_err
        restore_stdout_stderr(orig_stdout, orig_stderr)
        assert sys.stdout is orig_stdout
        assert sys.stderr is orig_stderr


# ---------------------------------------------------------------------------
# ExecutionLogsDatabaseHandler
# ---------------------------------------------------------------------------


class TestConfigureSubprocessLogging:
    """Tests for configure_subprocess_logging."""

    @patch("src.core.logger.LoggerManager")
    @patch("src.core.logger.get_logger")
    def test_crew_process_type(self, mock_get_logger, mock_lm_class):
        mock_logger_manager = MagicMock()
        mock_lm_class.get_instance.return_value = mock_logger_manager
        mock_exec_logger = MagicMock()
        mock_exec_logger.handlers = []
        mock_logger_manager.crew = mock_exec_logger
        mock_logger_manager.flow = MagicMock()

        mock_module_logger = MagicMock()
        mock_module_logger.handlers = []
        mock_get_logger.return_value = mock_module_logger

        with patch("logging.FileHandler") as mock_fh:
            mock_fh.return_value = MagicMock()
            result = configure_subprocess_logging("exec-sub-crew", "crew")
        assert result == mock_exec_logger

    @patch("src.core.logger.LoggerManager")
    @patch("src.core.logger.get_logger")
    def test_flow_process_type(self, mock_get_logger, mock_lm_class):
        mock_logger_manager = MagicMock()
        mock_lm_class.get_instance.return_value = mock_logger_manager
        mock_exec_logger = MagicMock()
        mock_exec_logger.handlers = []
        mock_logger_manager.flow = mock_exec_logger
        mock_logger_manager.crew = MagicMock()

        mock_module_logger = MagicMock()
        mock_module_logger.handlers = []
        mock_get_logger.return_value = mock_module_logger

        with patch("logging.FileHandler") as mock_fh:
            mock_fh.return_value = MagicMock()
            result = configure_subprocess_logging("exec-sub-flow", "flow")
        assert result == mock_exec_logger

    @patch("src.core.logger.LoggerManager")
    @patch("src.core.logger.get_logger")
    def test_debug_level_via_env(self, mock_get_logger, mock_lm_class):
        mock_logger_manager = MagicMock()
        mock_lm_class.get_instance.return_value = mock_logger_manager
        mock_exec_logger = MagicMock()
        mock_exec_logger.handlers = []
        mock_logger_manager.crew = mock_exec_logger
        mock_logger_manager.flow = MagicMock()

        mock_module_logger = MagicMock()
        mock_module_logger.handlers = []
        mock_get_logger.return_value = mock_module_logger

        with patch.dict(os.environ, {"KASAL_LOG_CREW": "DEBUG"}):
            with patch("logging.FileHandler") as mock_fh:
                mock_fh.return_value = MagicMock()
                configure_subprocess_logging("exec-debug", "crew")

    @patch("src.core.logger.LoggerManager")
    @patch("src.core.logger.get_logger")
    def test_log_level_warning_via_env(self, mock_get_logger, mock_lm_class):
        mock_logger_manager = MagicMock()
        mock_lm_class.get_instance.return_value = mock_logger_manager
        mock_exec_logger = MagicMock()
        mock_exec_logger.handlers = []
        mock_logger_manager.crew = mock_exec_logger
        mock_logger_manager.flow = MagicMock()

        mock_module_logger = MagicMock()
        mock_module_logger.handlers = []
        mock_get_logger.return_value = mock_module_logger

        with patch.dict(os.environ, {"KASAL_LOG_CREW": "WARNING"}):
            with patch("logging.FileHandler") as mock_fh:
                mock_fh.return_value = MagicMock()
                configure_subprocess_logging("exec-warn", "crew")

    @patch("src.core.logger.LoggerManager")
    @patch("src.core.logger.get_logger")
    def test_log_level_error_via_env(self, mock_get_logger, mock_lm_class):
        mock_logger_manager = MagicMock()
        mock_lm_class.get_instance.return_value = mock_logger_manager
        mock_exec_logger = MagicMock()
        mock_exec_logger.handlers = []
        mock_logger_manager.crew = mock_exec_logger
        mock_logger_manager.flow = MagicMock()

        mock_module_logger = MagicMock()
        mock_module_logger.handlers = []
        mock_get_logger.return_value = mock_module_logger

        with patch.dict(os.environ, {"KASAL_LOG_CREW": "ERROR"}):
            with patch("logging.FileHandler") as mock_fh:
                mock_fh.return_value = MagicMock()
                configure_subprocess_logging("exec-error", "crew")

    @patch("src.core.logger.LoggerManager")
    @patch("src.core.logger.get_logger")
    def test_log_level_off_via_env(self, mock_get_logger, mock_lm_class):
        mock_logger_manager = MagicMock()
        mock_lm_class.get_instance.return_value = mock_logger_manager
        mock_exec_logger = MagicMock()
        mock_exec_logger.handlers = []
        mock_logger_manager.crew = mock_exec_logger
        mock_logger_manager.flow = MagicMock()

        mock_module_logger = MagicMock()
        mock_module_logger.handlers = []
        mock_get_logger.return_value = mock_module_logger

        with patch.dict(os.environ, {"KASAL_LOG_CREW": "OFF"}):
            with patch("logging.FileHandler") as mock_fh:
                mock_fh.return_value = MagicMock()
                configure_subprocess_logging("exec-off", "crew")

    @patch("src.core.logger.LoggerManager")
    @patch("src.core.logger.get_logger")
    def test_debug_via_kasal_debug_traces(self, mock_get_logger, mock_lm_class):
        mock_logger_manager = MagicMock()
        mock_lm_class.get_instance.return_value = mock_logger_manager
        mock_exec_logger = MagicMock()
        mock_exec_logger.handlers = []
        mock_logger_manager.crew = mock_exec_logger
        mock_logger_manager.flow = MagicMock()

        mock_module_logger = MagicMock()
        mock_module_logger.handlers = []
        mock_get_logger.return_value = mock_module_logger

        with patch.dict(os.environ, {"KASAL_LOG_CREW": "DEBUG"}):
            with patch("logging.FileHandler") as mock_fh:
                mock_fh.return_value = MagicMock()
                configure_subprocess_logging("exec-debug-traces", "crew")

    @patch("src.core.logger.LoggerManager")
    @patch("src.core.logger.get_logger")
    def test_global_log_level_info(self, mock_get_logger, mock_lm_class):
        mock_logger_manager = MagicMock()
        mock_lm_class.get_instance.return_value = mock_logger_manager
        mock_exec_logger = MagicMock()
        mock_exec_logger.handlers = []
        mock_logger_manager.crew = mock_exec_logger
        mock_logger_manager.flow = MagicMock()

        mock_module_logger = MagicMock()
        mock_module_logger.handlers = []
        mock_get_logger.return_value = mock_module_logger

        with patch.dict(os.environ, {"KASAL_LOG_LEVEL": "INFO"}, clear=False):
            os.environ.pop("KASAL_LOG_CREW", None)
            os.environ.pop("KASAL_DEBUG_ALL", None)
            with patch("logging.FileHandler") as mock_fh:
                mock_fh.return_value = MagicMock()
                configure_subprocess_logging("exec-global-info", "crew")

    @patch("src.core.logger.LoggerManager")
    @patch("src.core.logger.get_logger")
    def test_existing_file_handler_gets_formatter_update(
        self, mock_get_logger, mock_lm_class
    ):
        mock_logger_manager = MagicMock()
        mock_lm_class.get_instance.return_value = mock_logger_manager
        mock_exec_logger = MagicMock()
        existing_fh = MagicMock(spec=logging.FileHandler)
        mock_exec_logger.handlers = [existing_fh]
        mock_logger_manager.crew = mock_exec_logger
        mock_logger_manager.flow = MagicMock()

        mock_module_logger = MagicMock()
        mock_module_logger.handlers = []
        mock_get_logger.return_value = mock_module_logger

        configure_subprocess_logging("exec-existing-fh", "crew")
        existing_fh.setFormatter.assert_called_once()

    @patch("src.core.logger.LoggerManager")
    @patch("src.core.logger.get_logger")
    def test_log_dir_from_environment(self, mock_get_logger, mock_lm_class):
        mock_logger_manager = MagicMock()
        mock_lm_class.get_instance.return_value = mock_logger_manager
        mock_exec_logger = MagicMock()
        mock_exec_logger.handlers = []
        mock_logger_manager.crew = mock_exec_logger
        mock_logger_manager.flow = MagicMock()

        mock_module_logger = MagicMock()
        mock_module_logger.handlers = []
        mock_get_logger.return_value = mock_module_logger

        with patch.dict(os.environ, {"LOG_DIR": "/tmp/test_logs"}):
            with patch("logging.FileHandler") as mock_fh:
                mock_fh.return_value = MagicMock()
                configure_subprocess_logging("exec-env-logdir", "crew")


class TestRunLogLevel:
    """The first of KASAL_LOG_<TYPE>, KASAL_DEBUG_ALL, KASAL_LOG_LEVEL wins."""

    @pytest.mark.parametrize(
        "env, expected",
        [
            ({}, logging.INFO),
            ({"KASAL_LOG_CREW": "warning"}, logging.WARNING),
            ({"KASAL_LOG_CREW": "OFF"}, logging.CRITICAL + 1),
            ({"KASAL_LOG_CREW": "ERROR", "KASAL_DEBUG_ALL": "true"}, logging.ERROR),
            ({"KASAL_DEBUG_ALL": "yes", "KASAL_LOG_LEVEL": "ERROR"}, logging.DEBUG),
            ({"KASAL_LOG_LEVEL": "critical"}, logging.CRITICAL),
            ({"KASAL_LOG_CREW": "verbose", "KASAL_LOG_LEVEL": "ERROR"}, logging.ERROR),
            ({"KASAL_LOG_FLOW": "DEBUG"}, logging.INFO),
        ],
    )
    def test_crew(self, monkeypatch, env, expected):
        for name in (
            "KASAL_LOG_CREW",
            "KASAL_LOG_FLOW",
            "KASAL_DEBUG_ALL",
            "KASAL_LOG_LEVEL",
        ):
            monkeypatch.delenv(name, raising=False)
        for name, value in env.items():
            monkeypatch.setenv(name, value)
        assert run_log_level("crew") == expected


class TestPackageLoggersAreRouted:
    """Whole service packages log to the run's file, and to the console in Apps."""

    PACKAGES = (
        "src.services.agent_builder",
        "src.services.execution",
        "src.services.otel_tracing",
    )

    def test_each_package_gets_the_file_and_the_apps_console(
        self, monkeypatch, tmp_path
    ):
        monkeypatch.setenv("DATABRICKS_APP_NAME", "kasal-test")
        monkeypatch.setenv("LOG_DIR", str(tmp_path))
        for name in ("CREWAI_VERBOSE", "PYTHONUNBUFFERED", "KASAL_LOG_CREW"):
            monkeypatch.delenv(name, raising=False)
        names = (*self.PACKAGES, "", "kasal-test-crew")
        saved = {
            name: (logging.getLogger(name).handlers[:], logging.getLogger(name).level)
            for name in names
        }
        exec_logger = logging.getLogger("kasal-test-crew")
        manager = MagicMock(crew=exec_logger)
        try:
            with (
                patch("src.core.logger.LoggerManager") as manager_class,
                patch("src.core.logger.get_logger", side_effect=logging.getLogger),
            ):
                manager_class.get_instance.return_value = manager
                configure_subprocess_logging("exec-routing", "crew")
            for name in self.PACKAGES:
                package_logger = logging.getLogger(name)
                kinds = sorted(type(h).__name__ for h in package_logger.handlers)
                assert kinds == ["FileHandler", "StreamHandler"], name
                assert package_logger.propagate is False
                assert package_logger.level == logging.INFO
        finally:
            for handler in exec_logger.handlers:
                handler.close()
            for name, (handlers, level) in saved.items():
                logging.getLogger(name).handlers = handlers
                logging.getLogger(name).setLevel(level)
            for name in self.PACKAGES:
                logging.getLogger(name).propagate = True


class TestToolHelperLoggersAreRouted:
    """The helper packages of the tool factory and the Jobs tool log to the run's
    file, like the modules they were split from.

    ``tool_factory_utils`` is a sibling of ``tool_factory``, not a child of its
    logger: without its own entry the Genie, Jobs and AgentBricks builders'
    "Creating ... with config" lines never reached crew.log.
    """

    @pytest.mark.parametrize(
        "package_name",
        [
            "src.services.tools.tool_factory_utils",
            "src.services.tools.databricks_jobs_utils",
        ],
    )
    def test_every_helper_module_logs_under_a_run_logger(self, package_name):
        package = importlib.import_module(package_name)
        modules = [
            importlib.import_module(f"{package_name}.{info.name}")
            for info in pkgutil.iter_modules(package.__path__)
        ]
        loggers = {m.__name__: m.logger.name for m in modules if hasattr(m, "logger")}
        assert loggers, package_name
        unrouted = {
            module: name
            for module, name in loggers.items()
            if not any(name == run or name.startswith(f"{run}.") for run in RUN_LOGGERS)
        }
        assert not unrouted


class TestPrepareChildEnvironment:
    """The first thing a spawned crew/flow interpreter does."""

    def test_in_process_callers_keep_their_environment(self, monkeypatch):
        """Unit tests call the child entry points in-process: never scrub then."""
        from src.services.execution.subprocess_bootstrap import (
            prepare_child_environment,
        )

        monkeypatch.setenv("SOME_TEST_ONLY_VAR", "kept")
        with (
            patch.dict(os.environ),  # restores what the child entry sets
            patch("multiprocessing.parent_process", return_value=None),
        ):
            prepare_child_environment("exec-1", "crew")
            assert os.environ["SOME_TEST_ONLY_VAR"] == "kept"
            assert os.environ["KASAL_EXECUTION_ID"] == "exec-1"
            from src.core.process_role import in_flow_subprocess, in_run_subprocess

            assert in_run_subprocess() and not in_flow_subprocess()
            assert "CREW_SUBPROCESS_MODE" not in os.environ

    def test_a_spawned_child_applies_the_allow_list(self, monkeypatch):
        from src.services.execution.subprocess_bootstrap import (
            prepare_child_environment,
        )

        monkeypatch.setenv("SERPER_API_KEY", "leak")
        monkeypatch.setenv("KASAL_LOG_LEVEL", "INFO")
        with (
            patch.dict(os.environ),
            patch("multiprocessing.parent_process", return_value=MagicMock()),
            patch(
                "src.utils.databricks_app.restrict_environment_to_child_allow_list"
            ) as restrict,
        ):
            prepare_child_environment("exec-2", "flow")
            from src.core.process_role import in_flow_subprocess

            assert in_flow_subprocess()
            assert os.environ["CREWAI_DEBUG_TRACING"] == "true"
        restrict.assert_called_once_with()


def test_a_child_registers_the_auth_store_before_anything_else(no_auth_store):
    """A spawned crew/flow child must have an auth store, or every auth read raises."""
    from src.utils import auth_store as port

    with (
        patch.dict(os.environ, {}, clear=False),
        patch("src.core.process_role.mark_run_subprocess"),
    ):
        prepare_child_environment("exec-register", "crew")

    assert isinstance(port.auth_store(), ServiceAuthStore)
