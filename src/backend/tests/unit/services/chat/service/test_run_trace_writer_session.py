"""_RunTraceWriter: one isolated session per run, reopened when poisoned, always released."""

from unittest.mock import patch

import pytest

from src.services.chat.service import _RunTraceWriter

from .light_agent_support import capture_trace_service, fake_isolated_session


@pytest.mark.asyncio
async def test_trace_writer_reuses_one_session_for_the_whole_run():
    """Regression: a fresh isolated connection used to be opened for EVERY
    tool/LLM event (~10-20 TCP+TLS+auth handshakes per chat answer on
    Lakebase). All of a run's persists must share ONE session."""
    opens: list = []
    captured: list = []

    with (
        patch("src.db.session.get_isolated_db_session", fake_isolated_session(opens)),
        patch(
            "src.services.trace.ExecutionTraceService", capture_trace_service(captured)
        ),
    ):
        writer = _RunTraceWriter()
        await writer.persist({"job_id": "j1", "event_type": "tool_usage"})
        await writer.persist({"job_id": "j1", "event_type": "llm_call"})
        await writer.persist({"job_id": "j1", "event_type": "response_run"})
        await writer.close()

    assert len(opens) == 1  # one connection for the run
    assert len({s for (s, _, _) in captured}) == 1  # all writes on that session
    assert opens[0].commit.await_count == 3  # each event still committed


@pytest.mark.asyncio
async def test_trace_writer_verifies_parent_once_and_carries_run_id():
    """The ExecutionHistory existence SELECT runs only for the first event;
    later events skip it and inherit the resolved run_id."""
    opens: list = []
    captured: list = []

    with (
        patch("src.db.session.get_isolated_db_session", fake_isolated_session(opens)),
        patch(
            "src.services.trace.ExecutionTraceService", capture_trace_service(captured)
        ),
    ):
        writer = _RunTraceWriter()
        await writer.persist({"job_id": "j1", "event_type": "tool_usage"})
        await writer.persist({"job_id": "j1", "event_type": "llm_call"})
        await writer.close()

    verify_flags = [v for (_, v, _) in captured]
    assert verify_flags == [True, False]
    assert captured[1][2].get("run_id") == 42  # carried from the first write


@pytest.mark.asyncio
async def test_trace_writer_drops_poisoned_session_and_reopens():
    """A failed write rolls back, drops the session, and the next persist
    reopens a fresh connection and re-verifies the parent row."""
    opens: list = []
    captured: list = []

    with (
        patch("src.db.session.get_isolated_db_session", fake_isolated_session(opens)),
        patch(
            "src.services.trace.ExecutionTraceService",
            capture_trace_service(captured, fail_first=True),
        ),
    ):
        writer = _RunTraceWriter()
        # Must not raise — a lost trace never fails the run.
        await writer.persist({"job_id": "j1", "event_type": "tool_usage"})
        await writer.persist({"job_id": "j1", "event_type": "llm_call"})
        await writer.close()

    assert len(opens) == 2  # poisoned session was replaced
    opens[0].rollback.assert_awaited()  # first write rolled back
    assert [v for (_, v, _) in captured] == [True]  # re-verified after reopen


@pytest.mark.asyncio
async def test_trace_writer_close_is_idempotent():
    opens: list = []
    with patch("src.db.session.get_isolated_db_session", fake_isolated_session(opens)):
        writer = _RunTraceWriter()
        await writer.close()
        await writer.close()  # no session ever opened; must not raise
    assert opens == []


class TestRunTraceWriterRelease:
    """The light-agent run keeps its trace events on one private Lakebase session
    (``_RunTraceWriter``). That session MUST be released on every exit — including
    cancellation — or its connection is orphaned and GC-reaped as a
    "non-checked-in connection". These guard the release contract.
    """

    def test_close_is_idempotent_when_never_opened(self):
        import asyncio

        from src.services.chat.service import _RunTraceWriter

        writer = _RunTraceWriter()
        # Never opened a session: close() is a no-op and must not raise.
        asyncio.run(writer.close())

    def test_close_exits_ctx_once_then_noops(self):
        import asyncio

        from src.services.chat.service import _RunTraceWriter

        exits = []

        class _FakeCtx:
            async def __aexit__(self, *exc):
                exits.append(True)
                return False

        writer = _RunTraceWriter()
        writer._ctx = _FakeCtx()
        writer._session = object()

        async def _run():
            await writer.close()
            await writer.close()  # second call is a no-op (ctx already dropped)

        asyncio.run(_run())
        assert exits == [True]

    def test_run_releases_trace_writer_in_a_finally(self):
        """A cancelled run (CancelledError is BaseException, so `except Exception`
        never runs on it) must still release the session — hence a `finally`."""
        import inspect

        from src.services.chat.service import LightAgentService

        source = inspect.getsource(LightAgentService.run_light_agent_execution)
        assert "finally:" in source
        # The LAST finally in the method is the run's outermost teardown; the
        # trace writer must be closed there, not only on the success/except paths.
        tail = source[source.rindex("finally:") :]
        assert (
            "_trace_writer.close()" in tail
        ), "run_light_agent_execution must release the trace writer in its finally"
