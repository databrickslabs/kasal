"""The trace writer's release is bounded: a run's terminal status is written
right after it, and one chat run stayed RUNNING forever after answering."""

import asyncio
import time
from unittest.mock import patch

import pytest

from src.services.chat import run_trace_writer
from src.services.chat.run_trace_writer import RunTraceWriter


class _HangingCtx:
    async def __aexit__(self, *_):
        await asyncio.sleep(30)


class _Ctx:
    def __init__(self):
        self.exited = False

    async def __aexit__(self, *_):
        self.exited = True


class TestBoundedClose:
    @pytest.mark.asyncio
    async def test_close_gives_up_on_a_session_exit_that_never_returns(self, caplog):
        writer = RunTraceWriter()
        writer._ctx, writer._session = _HangingCtx(), object()
        started = time.monotonic()
        with patch.object(run_trace_writer, "CLOSE_SECONDS", 0.05):
            await writer.close()
        assert time.monotonic() - started < 2
        assert writer._ctx is None and writer._session is None
        assert "trace session close timed out" in caplog.text

    @pytest.mark.asyncio
    async def test_close_without_a_timeout_awaits_the_exit(self):
        writer = RunTraceWriter()
        ctx = _Ctx()
        writer._ctx, writer._session = ctx, object()
        await writer.close()
        assert ctx.exited and writer._ctx is None

    @pytest.mark.asyncio
    async def test_close_is_idempotent(self):
        writer = RunTraceWriter()
        await writer.close()
        await writer.close()


class TestFlushPendingPersists:
    @pytest.mark.asyncio
    async def test_a_caller_bound_cuts_off_a_persist_that_never_finishes(self):
        """The flush is bounded by the caller: a stuck persist is cut at the deadline."""
        import concurrent.futures

        stuck: concurrent.futures.Future = concurrent.futures.Future()
        with pytest.raises(TimeoutError):
            async with asyncio.timeout(0.05):
                await run_trace_writer.await_pending_persists([stuck], "exec-1")

    @pytest.mark.asyncio
    async def test_flush_returns_once_every_persist_has_finished(self):
        import concurrent.futures

        done: concurrent.futures.Future = concurrent.futures.Future()
        done.set_result(None)
        await asyncio.wait_for(
            run_trace_writer.await_pending_persists([done], "exec-2"), 1
        )
