"""Stopping a flow's process tree, draining its log queue, and the executor's metrics."""

import os
from io import StringIO
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from .support import make_group_context


class TestTerminateExecution:
    @pytest.mark.asyncio
    async def test_graceful(self):
        from src.services.flow_builder.process_executor import ProcessFlowExecutor

        e = ProcessFlowExecutor()
        p = MagicMock(pid=1)
        # logged alive; alive; gone after the graceful join; still gone
        p.is_alive.side_effect = [True, True, False, False]
        e._running_processes["e1"] = p
        assert await e.terminate_execution("e1", graceful=True) is True
        p.terminate.assert_called_once()

    @pytest.mark.asyncio
    async def test_force_kill(self):
        from src.services.flow_builder.process_executor import ProcessFlowExecutor

        e = ProcessFlowExecutor()
        p = MagicMock(pid=2)
        # logged alive; alive; ignores SIGTERM; gone after SIGKILL
        p.is_alive.side_effect = [True, True, True, False]
        e._running_processes["e1"] = p
        assert await e.terminate_execution("e1", graceful=True) is True
        p.kill.assert_called_once()

    @pytest.mark.asyncio
    async def test_dead(self):
        from src.services.flow_builder.process_executor import ProcessFlowExecutor

        e = ProcessFlowExecutor()
        p = MagicMock(pid=3)
        p.is_alive.return_value = False
        e._running_processes["e1"] = p
        assert await e.terminate_execution("e1") is True

    @pytest.mark.asyncio
    async def test_not_tracked(self):
        from src.services.flow_builder.process_executor import ProcessFlowExecutor

        e = ProcessFlowExecutor()
        with patch(
            "src.services.flow_builder.process_executor.terminate_owned_processes",
            return_value=0,
        ) as owned:
            assert await e.terminate_execution("x") is False
        owned.assert_called_once_with("x", graceful=False)

    @pytest.mark.asyncio
    async def test_tracked_kill_error_falls_back_to_owned_processes(self):
        """A failure stopping the tracked handle falls back to this server's
        own subprocesses carrying the exact execution id."""
        from src.services.flow_builder.process_executor import ProcessFlowExecutor

        e = ProcessFlowExecutor()
        p = MagicMock(pid=4)
        p.is_alive.side_effect = [True, RuntimeError("err")]
        e._running_processes["e1"] = p
        with patch(
            "src.services.flow_builder.process_executor.terminate_owned_processes",
            return_value=1,
        ) as owned:
            r = await e.terminate_execution("e1")
        assert r is True
        owned.assert_called_once_with("e1", graceful=False)

    @pytest.mark.asyncio
    async def test_non_graceful(self):
        """Non-graceful: skips SIGTERM and sends SIGKILL straight away."""
        from src.services.flow_builder.process_executor import ProcessFlowExecutor

        e = ProcessFlowExecutor()
        p = MagicMock(pid=5)
        # logged alive; alive -> SIGKILL; gone when re-checked
        p.is_alive.side_effect = [True, True, False]
        e._running_processes["e1"] = p
        assert await e.terminate_execution("e1", graceful=False) is True
        p.kill.assert_called_once()

    @pytest.mark.asyncio
    async def test_metrics(self):
        from src.services.flow_builder.process_executor import ProcessFlowExecutor

        e = ProcessFlowExecutor()
        p = MagicMock(pid=6)
        p.is_alive.return_value = False
        e._running_processes["e1"] = p
        await e.terminate_execution("e1")
        assert e.get_metrics()["terminated_executions"] == 1

    @pytest.mark.asyncio
    async def test_cleanup(self):
        from src.services.flow_builder.process_executor import ProcessFlowExecutor

        e = ProcessFlowExecutor()
        p = MagicMock(pid=7)
        p.is_alive.return_value = False
        e._running_processes["e1"] = p
        await e.terminate_execution("e1")
        assert "e1" not in e._running_processes

    @pytest.mark.asyncio
    async def test_tracked_kill_error_and_nothing_owned(self):
        """Stopping the tracked handle fails and nothing of ours matches."""
        from src.services.flow_builder.process_executor import ProcessFlowExecutor

        e = ProcessFlowExecutor()
        p = MagicMock(pid=8)
        # First call at 1182 (logging) -> True, second call at 1184 raises
        p.is_alive.side_effect = [True, RuntimeError("err")]
        e._running_processes["e1"] = p
        with patch(
            "src.services.flow_builder.process_executor.terminate_owned_processes",
            return_value=0,
        ):
            assert await e.terminate_execution("e1") is False
        assert "e1" not in e._running_processes


class TestProcessLogQueue:
    @pytest.mark.asyncio
    async def test_not_found(self):
        from src.services.flow_builder.process_executor import ProcessFlowExecutor

        with (
            patch.dict(os.environ, {"LOG_DIR": "/tmp/nope"}),
            patch("os.path.exists", return_value=False),
        ):
            await ProcessFlowExecutor()._process_log_queue(None, "e1", None)

    @pytest.mark.asyncio
    async def test_writes_db(self):
        from src.services.flow_builder.process_executor import ProcessFlowExecutor

        eid = "exec_log_12345678"
        content = "2024 " + eid[:8] + " log\nno\n"
        mock_session = AsyncMock()
        mock_repo = MagicMock()
        mock_repo.create_log = AsyncMock(return_value=MagicMock(id=1))

        async def _fake_smart_session():
            yield mock_session

        with (
            patch.dict(os.environ, {"LOG_DIR": "/tmp/l"}),
            patch("os.path.exists", return_value=True),
            patch("os.path.join", return_value="/tmp/l/flow.log"),
            patch("builtins.open", MagicMock(return_value=StringIO(content))),
            patch(
                "src.db.database_router.get_smart_db_session",
                _fake_smart_session,
            ),
            patch(
                "src.services.execution.logs.writer.ExecutionLogsRepository",
                return_value=mock_repo,
            ),
        ):
            await ProcessFlowExecutor()._process_log_queue(
                None, eid, make_group_context()
            )
        mock_repo.create_log.assert_awaited()
        mock_session.commit.assert_awaited()

    @pytest.mark.asyncio
    async def test_exc(self):
        from src.services.flow_builder.process_executor import ProcessFlowExecutor

        with (
            patch.dict(os.environ, {"LOG_DIR": "/tmp/x"}),
            patch("os.path.exists", side_effect=RuntimeError("e")),
        ):
            await ProcessFlowExecutor()._process_log_queue(None, "e1", None)

    @pytest.mark.asyncio
    async def test_no_match(self):
        from src.services.flow_builder.process_executor import ProcessFlowExecutor

        mock_session = AsyncMock()
        mock_repo = MagicMock()
        mock_repo.create_log = AsyncMock(return_value=MagicMock(id=1))

        async def _fake_smart_session():
            yield mock_session

        with (
            patch.dict(os.environ, {"LOG_DIR": "/tmp/l"}),
            patch("os.path.exists", return_value=True),
            patch("os.path.join", return_value="/tmp/l/flow.log"),
            patch("builtins.open", MagicMock(return_value=StringIO("other\n"))),
            patch(
                "src.db.database_router.get_smart_db_session",
                _fake_smart_session,
            ),
            patch(
                "src.services.execution.logs.writer.ExecutionLogsRepository",
                return_value=mock_repo,
            ),
        ):
            await ProcessFlowExecutor()._process_log_queue(
                None, "no_match_12345678", None
            )

    @pytest.mark.asyncio
    async def test_no_log_dir(self):
        from src.services.flow_builder.process_executor import ProcessFlowExecutor

        env = {k: v for k, v in os.environ.items() if k != "LOG_DIR"}
        with (
            patch.dict(os.environ, env, clear=True),
            patch("os.path.exists", return_value=False),
        ):
            await ProcessFlowExecutor()._process_log_queue(None, "e1", None)


class TestGetMetrics:
    def test_copy(self):
        from src.services.flow_builder.process_executor import ProcessFlowExecutor

        e = ProcessFlowExecutor()
        assert e.get_metrics() is not e.get_metrics()

    def test_zero(self):
        from src.services.flow_builder.process_executor import ProcessFlowExecutor

        for v in ProcessFlowExecutor().get_metrics().values():
            assert v == 0


class TestGlobalInstance:
    def test_exists(self):
        from src.services.flow_builder.process_executor import process_flow_executor

        assert process_flow_executor is not None
        assert process_flow_executor._running_processes == {}
