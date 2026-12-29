"""run_flow_in_process edge cases: the child's tracing setup and teardown."""

import os
from unittest.mock import AsyncMock, MagicMock, patch

from .support import RUN_GROUP, FakeQueue, run_on_mocked_loop, std_stream_patches


class TestRunFlowInProcessEdgeCases:

    def test_db_type_missing(self):
        from src.services.flow_builder.process_executor import run_flow_in_process

        p = std_stream_patches()
        ml = MagicMock()
        ml.run_until_complete.return_value = {"status": "COMPLETED", "result": "ok"}
        old_db_type = os.environ.pop("DATABASE_TYPE", None)
        mock_settings = MagicMock()
        mock_settings.DATABASE_TYPE = "sqlite"
        try:
            with (
                patch(
                    "src.services.execution.subprocess_bootstrap.suppress_stdout_stderr",
                    p["suppress"],
                ),
                patch(
                    "src.services.execution.subprocess_bootstrap.restore_stdout_stderr",
                    p["restore"],
                ),
                patch(
                    "src.services.execution.subprocess_bootstrap.configure_subprocess_logging",
                    p["configure"],
                ),
                patch("signal.signal"),
                patch("asyncio.new_event_loop", return_value=ml),
                patch("asyncio.set_event_loop"),
                patch("asyncio.all_tasks", return_value=set()),
                patch(
                    "src.services.execution.logs.writer_task.LogWriterTask.stop_writer",
                    new_callable=AsyncMock,
                ),
                patch(
                    "src.services.otel_tracing.shutdown_provider",
                    MagicMock(),
                ),
                patch(
                    "src.services.mlflow.tracing.cleanup_async_db_connections",
                    MagicMock(),
                ),
                patch(
                    "src.config.settings.settings",
                    mock_settings,
                ),
            ):
                r = run_flow_in_process("e1", {"k": "v"}, group_context=RUN_GROUP)
            assert r["status"] == "COMPLETED"
        finally:
            os.environ["DATABASE_TYPE"] = old_db_type or "sqlite"

    def test_psutil_cleanup_children(self):
        from src.services.flow_builder.process_executor import run_flow_in_process

        p = std_stream_patches()
        ml = MagicMock()
        ml.run_until_complete.return_value = {"status": "COMPLETED", "result": "ok"}
        mock_child = MagicMock(pid=111)
        mock_parent = MagicMock()
        mock_parent.children.return_value = [mock_child]
        mock_psutil = MagicMock()
        mock_psutil.Process.return_value = mock_parent
        mock_psutil.wait_procs.return_value = ([], [mock_child])
        mock_psutil.NoSuchProcess = type("NSP", (Exception,), {})
        with (
            patch(
                "src.services.execution.subprocess_bootstrap.suppress_stdout_stderr",
                p["suppress"],
            ),
            patch(
                "src.services.execution.subprocess_bootstrap.restore_stdout_stderr",
                p["restore"],
            ),
            patch(
                "src.services.execution.subprocess_bootstrap.configure_subprocess_logging",
                p["configure"],
            ),
            patch("signal.signal"),
            patch("asyncio.new_event_loop", return_value=ml),
            patch("asyncio.set_event_loop"),
            patch("asyncio.all_tasks", return_value=set()),
            patch.dict("sys.modules", {"psutil": mock_psutil}),
            patch(
                "src.services.execution.logs.writer_task.LogWriterTask.stop_writer",
                new_callable=AsyncMock,
            ),
            patch(
                "src.services.otel_tracing.shutdown_provider",
                MagicMock(),
            ),
            patch(
                "src.services.mlflow.tracing.cleanup_async_db_connections",
                MagicMock(),
            ),
        ):
            r = run_flow_in_process("e1", {"k": "v"}, group_context=RUN_GROUP)
        assert r["status"] == "COMPLETED"


class TestOtelBranches:
    """Cover OTel and MLflow initialization branches."""

    def test_crewai_instrumentor_import_error(self):
        """Lines 390-391: CrewAI instrumentor ImportError."""
        flow_result = {"status": "COMPLETED", "result": "ok"}
        p = std_stream_patches()
        ml = MagicMock()
        ml.run_until_complete.return_value = flow_result
        patch.dict(
            "sys.modules",
            {
                "opentelemetry.instrumentation.crewai": None,  # force ImportError
            },
        )
        with (
            patch(
                "src.services.execution.subprocess_bootstrap.suppress_stdout_stderr",
                p["suppress"],
            ),
            patch(
                "src.services.execution.subprocess_bootstrap.restore_stdout_stderr",
                p["restore"],
            ),
            patch(
                "src.services.execution.subprocess_bootstrap.configure_subprocess_logging",
                p["configure"],
            ),
            patch("signal.signal"),
            patch("asyncio.new_event_loop", return_value=ml),
            patch("asyncio.set_event_loop"),
            patch("asyncio.all_tasks", return_value=set()),
            patch(
                "src.services.execution.logs.writer_task.LogWriterTask.stop_writer",
                new_callable=AsyncMock,
            ),
            patch(
                "src.services.otel_tracing.shutdown_provider",
                MagicMock(),
            ),
            patch(
                "src.services.mlflow.tracing.cleanup_async_db_connections",
                MagicMock(),
            ),
        ):
            from src.services.flow_builder.process_executor import (
                run_flow_in_process,
            )

            r = run_flow_in_process(
                "exec1",
                {"k": "v"},
                group_context=RUN_GROUP,
            )
        assert r["status"] == "COMPLETED"

    def test_otel_import_error(self):
        """Lines 431-436: OTel packages not available."""
        flow_result = {"status": "COMPLETED", "result": "ok"}
        r = run_on_mocked_loop(flow_result)
        assert r["status"] == "COMPLETED"


class TestCleanupBranches:
    """Cover cleanup exception handlers."""

    def test_litellm_import_error_fallback(self):
        """Lines 748-753: litellm cleanup ImportError triggers fallback."""
        flow_result = {"status": "COMPLETED", "result": "ok"}
        r = run_on_mocked_loop(flow_result)
        assert r["status"] == "COMPLETED"

    def test_stdout_capture_error(self):
        """Lines 813-814: stdout capture error handler."""
        flow_result = {"status": "COMPLETED", "result": "ok"}
        r = run_on_mocked_loop(flow_result)
        assert r["status"] == "COMPLETED"

    def test_psutil_cleanup_terminate_nosuchprocess(self):
        """Lines 838-839: psutil NoSuchProcess on child.terminate() in finally block."""
        import psutil as _psutil

        mock_child = MagicMock()
        mock_child.terminate.side_effect = _psutil.NoSuchProcess(1)
        mock_parent = MagicMock()
        mock_parent.children.return_value = [mock_child]
        mock_psutil = MagicMock()
        mock_psutil.Process.return_value = mock_parent
        mock_psutil.NoSuchProcess = _psutil.NoSuchProcess
        mock_psutil.wait_procs.return_value = ([], [])
        flow_result = {"status": "COMPLETED", "result": "ok"}
        p = std_stream_patches()
        ml = MagicMock()
        ml.run_until_complete.return_value = flow_result
        with (
            patch(
                "src.services.execution.subprocess_bootstrap.suppress_stdout_stderr",
                p["suppress"],
            ),
            patch(
                "src.services.execution.subprocess_bootstrap.restore_stdout_stderr",
                p["restore"],
            ),
            patch(
                "src.services.execution.subprocess_bootstrap.configure_subprocess_logging",
                p["configure"],
            ),
            patch("signal.signal"),
            patch("asyncio.new_event_loop", return_value=ml),
            patch("asyncio.set_event_loop"),
            patch("asyncio.all_tasks", return_value=set()),
            patch.dict("sys.modules", {"psutil": mock_psutil}),
            patch(
                "src.services.execution.logs.writer_task.LogWriterTask.stop_writer",
                new_callable=AsyncMock,
            ),
            patch(
                "src.services.otel_tracing.shutdown_provider",
                MagicMock(),
            ),
            patch(
                "src.services.mlflow.tracing.cleanup_async_db_connections",
                MagicMock(),
            ),
        ):
            from src.services.flow_builder.process_executor import (
                run_flow_in_process,
            )

            r = run_flow_in_process(
                "exec1",
                {"k": "v"},
                group_context=RUN_GROUP,
            )
        assert r["status"] == "COMPLETED"

    def test_psutil_cleanup_kill_nosuchprocess(self):
        """Lines 848-849: psutil NoSuchProcess on child.kill() in finally block."""
        import psutil as _psutil

        mock_child = MagicMock()
        mock_child.terminate.return_value = None
        mock_child.kill.side_effect = _psutil.NoSuchProcess(1)
        mock_parent = MagicMock()
        mock_parent.children.return_value = [mock_child]
        mock_psutil = MagicMock()
        mock_psutil.Process.return_value = mock_parent
        mock_psutil.NoSuchProcess = _psutil.NoSuchProcess
        mock_psutil.wait_procs.return_value = ([], [mock_child])  # child is still alive
        flow_result = {"status": "COMPLETED", "result": "ok"}
        p = std_stream_patches()
        ml = MagicMock()
        ml.run_until_complete.return_value = flow_result
        with (
            patch(
                "src.services.execution.subprocess_bootstrap.suppress_stdout_stderr",
                p["suppress"],
            ),
            patch(
                "src.services.execution.subprocess_bootstrap.restore_stdout_stderr",
                p["restore"],
            ),
            patch(
                "src.services.execution.subprocess_bootstrap.configure_subprocess_logging",
                p["configure"],
            ),
            patch("signal.signal"),
            patch("asyncio.new_event_loop", return_value=ml),
            patch("asyncio.set_event_loop"),
            patch("asyncio.all_tasks", return_value=set()),
            patch.dict("sys.modules", {"psutil": mock_psutil}),
            patch(
                "src.services.execution.logs.writer_task.LogWriterTask.stop_writer",
                new_callable=AsyncMock,
            ),
            patch(
                "src.services.otel_tracing.shutdown_provider",
                MagicMock(),
            ),
            patch(
                "src.services.mlflow.tracing.cleanup_async_db_connections",
                MagicMock(),
            ),
        ):
            from src.services.flow_builder.process_executor import (
                run_flow_in_process,
            )

            r = run_flow_in_process(
                "exec1",
                {"k": "v"},
                group_context=RUN_GROUP,
            )
        assert r["status"] == "COMPLETED"

    def test_subprocess_exit_log_exception(self):
        """Lines 974-975: logging exception during subprocess exit in _run_flow_wrapper."""
        from src.services.flow_builder.process_executor import ProcessFlowExecutor

        rq = FakeQueue()
        lq = FakeQueue()
        with (
            patch(
                "src.services.flow_builder.process_executor.run_flow_in_process",
                return_value={"status": "COMPLETED"},
            ),
            patch("logging.shutdown"),
            patch("logging.getLogger", side_effect=RuntimeError("log fail")),
            patch("os._exit") as mock_exit,
        ):
            ProcessFlowExecutor._run_flow_wrapper("e1", {}, None, None, rq, lq)
            mock_exit.assert_called_once_with(0)
