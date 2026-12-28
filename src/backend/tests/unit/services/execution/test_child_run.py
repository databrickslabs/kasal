"""The steps both run subprocesses share (services/execution/child_run.py)."""

import io
import logging
import os
import signal
import sys
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.services.execution import child_run


class _NoSuchProcess(Exception):
    pass


class _AccessDenied(Exception):
    pass


class _PsutilError(Exception):
    pass


def _psutil(children, alive=None, listing_error=None):
    """A stand-in psutil: the real one would signal the test runner's children."""
    fake = MagicMock()
    fake.NoSuchProcess = _NoSuchProcess
    fake.AccessDenied = _AccessDenied
    fake.Error = _PsutilError
    parent = MagicMock()
    if listing_error is not None:
        parent.children.side_effect = listing_error
    else:
        parent.children.return_value = children
    fake.Process.return_value = parent
    fake.wait_procs.return_value = ([], list(children if alive is None else alive))
    return fake


class TestReadRunPayload:
    def test_a_dict_is_the_payload(self):
        assert child_run.read_run_payload({"a": 1}, name="crew_config") == {"a": 1}

    def test_json_text_is_parsed(self):
        assert child_run.read_run_payload('{"a": 1}', name="flow_config") == {"a": 1}

    @pytest.mark.parametrize(
        "payload, message",
        [
            (None, "crew_config is None"),
            ("{not json", "Failed to parse crew_config JSON"),
            ("[1, 2]", "crew_config must be a dict, got <class 'list'>"),
            (42, "crew_config must be a dict, got <class 'int'>"),
        ],
    )
    def test_anything_else_is_refused(self, payload, message):
        with pytest.raises(child_run.InvalidRunPayload, match=message):
            child_run.read_run_payload(payload, name="crew_config")


class TestFailedRun:
    def test_shape(self):
        assert child_run.failed_run("e1", "boom") == {
            "status": "FAILED",
            "execution_id": "e1",
            "error": "boom",
            "process_id": os.getpid(),
        }

    def test_with_the_traceback_of_the_error_being_handled(self):
        try:
            raise ValueError("inner")
        except ValueError:
            result = child_run.failed_run("e1", "inner", with_traceback=True)
        assert "ValueError: inner" in result["traceback"]


class TestEngineEnvironment:
    def test_engine_telemetry_off_and_otel_on(self):
        with patch.dict(os.environ, {"OTEL_SDK_DISABLED": "true"}):
            child_run.configure_engine_environment()
            assert os.environ["OTEL_SDK_DISABLED"] == "false"
            assert os.environ["CREWAI_TRACING_ENABLED"] == "false"
            assert os.environ["CREWAI_DISABLE_TELEMETRY"] == "true"


class TestStopChildProcesses:
    def test_terminates_then_kills_what_outlives_the_grace(self):
        stubborn, polite = MagicMock(), MagicMock()
        fake = _psutil([stubborn, polite], alive=[stubborn])
        with patch.dict(sys.modules, {"psutil": fake}):
            assert child_run.stop_child_processes(2.0) == 2
        stubborn.terminate.assert_called_once()
        polite.terminate.assert_called_once()
        fake.wait_procs.assert_called_once_with([stubborn, polite], timeout=2.0)
        stubborn.kill.assert_called_once()
        polite.kill.assert_not_called()

    @pytest.mark.parametrize("error", [_NoSuchProcess, _AccessDenied])
    def test_a_child_already_gone_or_out_of_reach_is_skipped(self, error):
        gone, other = MagicMock(), MagicMock()
        gone.terminate.side_effect = error("gone")
        gone.kill.side_effect = error("gone")
        with patch.dict(sys.modules, {"psutil": _psutil([gone, other])}):
            assert child_run.stop_child_processes(1.0) == 2
        other.kill.assert_called_once()

    def test_no_children_means_no_wait(self):
        fake = _psutil([])
        with patch.dict(sys.modules, {"psutil": fake}):
            assert child_run.stop_child_processes(1.0) == 0
        fake.wait_procs.assert_not_called()

    def test_an_unreadable_process_table_stops_nothing(self):
        fake = _psutil([], listing_error=_PsutilError("denied"))
        with patch.dict(sys.modules, {"psutil": fake}):
            assert child_run.stop_child_processes(1.0) == 0


class TestStopSignals:
    def test_sigterm_and_sigint_stop_the_children_and_exit(self):
        installed = {}
        with patch("signal.signal", side_effect=installed.__setitem__):
            child_run.install_stop_signal_handlers()
        assert set(installed) == {signal.SIGTERM, signal.SIGINT}

        child = MagicMock()
        with patch.dict(sys.modules, {"psutil": _psutil([child], alive=[])}):
            with pytest.raises(SystemExit) as exited:
                installed[signal.SIGTERM](signal.SIGTERM, None)
        assert exited.value.code == 1
        child.terminate.assert_called_once()


class TestStartLogWriter:
    async def test_started(self):
        log = MagicMock()
        with patch(
            "src.services.execution.logs.writer_task.LogWriterTask"
            ".ensure_writer_started",
            new=AsyncMock(),
        ):
            await child_run.start_log_writer("e1", log, "[T]")
        log.info.assert_called_once()

    async def test_a_writer_asyncio_refuses_costs_the_logs_not_the_run(self):
        log = MagicMock()
        with patch(
            "src.services.execution.logs.writer_task.LogWriterTask"
            ".ensure_writer_started",
            new=AsyncMock(side_effect=RuntimeError("no running loop")),
        ):
            await child_run.start_log_writer("e1", log, "[T]")
        log.error.assert_called_once()

    async def test_anything_else_is_not_swallowed(self):
        with patch(
            "src.services.execution.logs.writer_task.LogWriterTask"
            ".ensure_writer_started",
            new=AsyncMock(side_effect=ImportError("writer module gone")),
        ):
            with pytest.raises(ImportError):
                await child_run.start_log_writer("e1", MagicMock(), "[T]")


class TestAnnounceEarly:
    _ANNOUNCEMENT = {"status": "COMPLETED", "message": "done", "result": "answer"}

    async def test_writes_the_announcement(self):
        update = AsyncMock(return_value=True)
        log = MagicMock()
        with patch(
            "src.services.execution.status.ExecutionStatusService.update_status",
            new=update,
        ):
            await child_run.announce_early("e1", self._ANNOUNCEMENT, log, "[T]")
        update.assert_awaited_once_with(job_id="e1", **self._ANNOUNCEMENT)
        log.warning.assert_not_called()

    async def test_a_failed_write_is_reported_and_the_run_goes_on(self):
        """The status service reports a failed write by returning False."""
        log = MagicMock()
        with patch(
            "src.services.execution.status.ExecutionStatusService.update_status",
            new=AsyncMock(return_value=False),
        ):
            await child_run.announce_early("e1", self._ANNOUNCEMENT, log, "[T]")
        assert "the parent still finalises" in log.warning.call_args.args[0]


class TestDrainRunMemory:
    async def test_the_run_memory_is_maintained_with_the_registered_ones(self):
        memory = object()
        register = MagicMock()
        maintain = MagicMock(return_value={"deleted": 2})
        log = MagicMock()
        with (
            patch(
                "src.services.memory.maintenance.passes.register_memory_for_maintenance",
                register,
            ),
            patch(
                "src.services.memory.maintenance.passes.run_registered_memory_maintenance",
                maintain,
            ),
            patch(
                "src.services.memory.run.persist.flush_memory_writes",
                MagicMock(return_value=1),
            ),
        ):
            await child_run.drain_run_memory(log, "[T]", memory)
        register.assert_called_once_with(memory)
        maintain.assert_called_once_with()
        log.warning.assert_called_once()  # one write still pending
        log.info.assert_called_once()  # two duplicates removed


class TestCollectMcpWarnings:
    def test_returned_and_logged(self):
        log = MagicMock()
        with patch(
            "src.services.tools.mcp_integration.MCPIntegration.get_warnings",
            return_value=["server down"],
        ):
            assert child_run.collect_mcp_warnings(log, "[T]") == ["server down"]
        log.warning.assert_called_once()


class TestCloseChildProcess:
    def test_relays_restores_disposes_and_stops(self):
        captured = io.StringIO("first line\n\n  second line  \n")
        out, err = MagicMock(), MagicMock()
        log = MagicMock(spec=logging.Logger)
        restore, cleanup = MagicMock(), MagicMock()
        with (
            patch(
                "src.services.execution.subprocess_bootstrap.restore_stdout_stderr",
                restore,
            ),
            patch("src.services.mlflow.tracing.cleanup_async_db_connections", cleanup),
            patch.dict(sys.modules, {"psutil": _psutil([])}),
        ):
            child_run.close_child_process(captured, out, err, log)
        relayed = [c.args[1] for c in log.info.call_args_list]
        assert relayed == ["first line", "second line"]
        restore.assert_called_once_with(out, err)
        cleanup.assert_called_once_with()
