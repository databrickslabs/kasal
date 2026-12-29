"""The parent side: run_flow and run_flow_isolated spawning, waiting and cleanup."""

import os
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from .support import FakeContext, FakeProcess, FakeQueue, make_group_context


class TestRunFlowWrapper:
    def test_ok(self):
        from src.services.flow_builder.process_executor import ProcessFlowExecutor

        rq = FakeQueue()
        with (
            patch(
                "src.services.flow_builder.process_executor.run_flow_in_process",
                return_value={"status": "COMPLETED"},
            ),
            patch("os._exit"),
        ):
            ProcessFlowExecutor._run_flow_wrapper("e1", {}, None, None, rq, FakeQueue())
        assert rq.get()["status"] == "COMPLETED"

    def test_exc(self):
        from src.services.flow_builder.process_executor import ProcessFlowExecutor

        rq = FakeQueue()
        with (
            patch(
                "src.services.flow_builder.process_executor.run_flow_in_process",
                side_effect=RuntimeError("crash"),
            ),
            patch("os._exit"),
        ):
            ProcessFlowExecutor._run_flow_wrapper("e1", {}, None, None, rq, FakeQueue())
        assert rq.get()["status"] == "FAILED"


class TestRunFlowWrapperFinally:
    def test_wrapper_finally_exit(self):
        from src.services.flow_builder.process_executor import ProcessFlowExecutor

        rq = FakeQueue()
        exit_called = []
        with (
            patch(
                "src.services.flow_builder.process_executor.run_flow_in_process",
                return_value={"status": "COMPLETED"},
            ),
            patch("os._exit", side_effect=lambda code: exit_called.append(code)),
        ):
            ProcessFlowExecutor._run_flow_wrapper("e1", {}, None, None, rq, FakeQueue())
        assert 0 in exit_called

    def test_wrapper_log_after_shutdown(self):
        from src.services.flow_builder.process_executor import ProcessFlowExecutor

        rq = FakeQueue()
        with (
            patch(
                "src.services.flow_builder.process_executor.run_flow_in_process",
                return_value={"status": "COMPLETED"},
            ),
            patch("os._exit"),
        ):
            ProcessFlowExecutor._run_flow_wrapper("e1", {}, None, None, rq, FakeQueue())


class TestRunFlowIsolated:
    def _mk(self):
        from src.services.flow_builder.process_executor import ProcessFlowExecutor

        proc = FakeProcess(pid=555)
        ctx = FakeContext(proc)
        with patch(
            "src.services.flow_builder.process_executor.mp.get_context",
            return_value=ctx,
        ):
            e = ProcessFlowExecutor()
        e._ctx = ctx
        return e

    @pytest.mark.asyncio
    async def test_completed(self):
        e = self._mk()
        with (
            patch(
                "src.services.flow_builder.process_executor.collect_result",
                new=AsyncMock(return_value=[{"status": "COMPLETED"}]),
            ),
            patch.object(e, "_process_log_queue", new_callable=AsyncMock),
        ):
            r = await e.run_flow_isolated("e1", {"n": []}, make_group_context())
        assert (
            r["status"] == "COMPLETED" and e.get_metrics()["completed_executions"] == 1
        )

    @pytest.mark.asyncio
    async def test_failed(self):
        e = self._mk()
        with (
            patch(
                "src.services.flow_builder.process_executor.collect_result",
                new=AsyncMock(return_value=[{"status": "FAILED", "error": "x"}]),
            ),
            patch.object(e, "_process_log_queue", new_callable=AsyncMock),
        ):
            r = await e.run_flow_isolated("e1", {"n": []}, make_group_context())
        assert r["status"] == "FAILED" and e.get_metrics()["failed_executions"] == 1

    @pytest.mark.asyncio
    async def test_exc(self):
        e = self._mk()
        with patch(
            "src.services.flow_builder.process_executor.collect_result",
            new=AsyncMock(side_effect=RuntimeError("err")),
        ):
            r = await e.run_flow_isolated("e1", {"n": []}, make_group_context())
        assert r["status"] == "FAILED" and "err" in r["error"]

    @pytest.mark.asyncio
    async def test_no_result_reports_exit_code(self):
        """A child that exits without a result is FAILED with its exit code."""
        e = self._mk()
        with (
            patch(
                "src.services.flow_builder.process_executor.collect_result",
                new=AsyncMock(return_value=[]),
            ),
            patch.object(e, "_process_log_queue", new_callable=AsyncMock),
        ):
            r = await e.run_flow_isolated("e1", {"n": []}, make_group_context())
        assert r["status"] == "FAILED" and r["exit_code"] == 0

    @pytest.mark.asyncio
    async def test_group_ctx(self):
        e = self._mk()
        fc = {"n": []}
        with (
            patch(
                "src.services.flow_builder.process_executor.collect_result",
                new=AsyncMock(return_value=[{"status": "COMPLETED"}]),
            ),
            patch.object(e, "_process_log_queue", new_callable=AsyncMock),
        ):
            await e.run_flow_isolated("e1", fc, make_group_context("g1", "t1"))
        assert (
            fc["group_id"] == "g1"
            and fc["user_token"] == "t1"
            and fc["execution_id"] == "e1"
        )

    @pytest.mark.asyncio
    async def test_no_gc(self):
        e = self._mk()
        fc = {"n": []}
        with (
            patch(
                "src.services.flow_builder.process_executor.collect_result",
                new=AsyncMock(return_value=[{"status": "COMPLETED"}]),
            ),
            patch.object(e, "_process_log_queue", new_callable=AsyncMock),
        ):
            r = await e.run_flow_isolated("e1", fc, None)
        # Refused before admission: nothing stamped, nothing spawned.
        assert r["status"] == "FAILED" and "no teamspace" in r["error"]
        assert "execution_id" not in fc and "group_id" not in fc

    @pytest.mark.asyncio
    async def test_env_restored(self):
        e = self._mk()
        old = os.environ.get("KASAL_EXECUTION_ID")
        with (
            patch(
                "src.services.flow_builder.process_executor.collect_result",
                new=AsyncMock(return_value=[{"status": "COMPLETED"}]),
            ),
            patch.object(e, "_process_log_queue", new_callable=AsyncMock),
        ):
            await e.run_flow_isolated("e1", {"n": []}, make_group_context())
        assert os.environ.get("KASAL_EXECUTION_ID") == old

    @pytest.mark.asyncio
    async def test_gc_no_primary(self):
        e = self._mk()
        gc = MagicMock(spec=[])
        fc = {"n": []}
        with (
            patch(
                "src.services.flow_builder.process_executor.collect_result",
                new=AsyncMock(return_value=[{"status": "COMPLETED"}]),
            ),
            patch.object(e, "_process_log_queue", new_callable=AsyncMock),
        ):
            await e.run_flow_isolated("e1", fc, gc)
        assert "group_id" not in fc

    @pytest.mark.asyncio
    async def test_cleanup(self):
        e = self._mk()
        with (
            patch(
                "src.services.flow_builder.process_executor.collect_result",
                new=AsyncMock(return_value=[{"status": "COMPLETED"}]),
            ),
            patch.object(e, "_process_log_queue", new_callable=AsyncMock),
        ):
            await e.run_flow_isolated("e1", {"n": []}, make_group_context())
        assert "e1" not in e._running_processes


class TestRunFlowIsolatedEdge:
    def _mk(self):
        from src.services.flow_builder.process_executor import ProcessFlowExecutor

        proc = FakeProcess(pid=555)
        ctx = FakeContext(proc)
        with patch(
            "src.services.flow_builder.process_executor.mp.get_context",
            return_value=ctx,
        ):
            e = ProcessFlowExecutor()
        e._ctx = ctx
        return e

    @pytest.mark.asyncio
    async def test_timeout_error(self):
        """A child still alive at the deadline is stopped and reported timed out."""
        e = self._mk()
        e._ctx._process._alive = True  # never exits on its own
        with (
            patch.object(e, "_process_log_queue", new_callable=AsyncMock),
            patch.object(e, "terminate_execution", new_callable=AsyncMock) as terminate,
        ):
            r = await e.run_flow_isolated(
                "e1", {"n": []}, make_group_context(), timeout=0.05
            )
        assert r["status"] == "FAILED" and "timed out" in r.get("error", "").lower()
        terminate.assert_awaited_once_with("e1")

    @pytest.mark.asyncio
    async def test_env_restored_when_old_exists(self):
        e = self._mk()
        os.environ["KASAL_EXECUTION_ID"] = "old_value"
        try:
            with (
                patch(
                    "src.services.flow_builder.process_executor.collect_result",
                    new=AsyncMock(return_value=[{"status": "COMPLETED"}]),
                ),
                patch.object(e, "_process_log_queue", new_callable=AsyncMock),
            ):
                await e.run_flow_isolated("e1", {"n": []}, make_group_context())
            assert os.environ.get("KASAL_EXECUTION_ID") == "old_value"
        finally:
            os.environ.pop("KASAL_EXECUTION_ID", None)
