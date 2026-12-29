"""Process, queue and context fakes plus run helpers shared by the flow executor suites."""

import sys
from io import StringIO
from unittest.mock import AsyncMock, MagicMock, patch

from src.utils.user_context import GroupContext

#: The run's teamspace: the child refuses a run handed none.
RUN_GROUP = GroupContext(group_ids=["group-1"])


class FakeProcess:
    def __init__(self, exitcode=0, alive=False, pid=99999):
        self.pid = pid
        self.exitcode = exitcode
        self._alive = alive

    def start(self):
        pass

    def join(self, timeout=None):
        pass

    def is_alive(self):
        return self._alive

    def terminate(self):
        self._alive = False

    def kill(self):
        self._alive = False


class FakeQueue:
    def __init__(self, items=None):
        self._items = list(items or [])

    def empty(self):
        return len(self._items) == 0

    def get(self, timeout=None):
        if self._items:
            return self._items.pop(0)
        raise Exception("Empty")

    def get_nowait(self):
        return self.get()

    def put(self, item):
        self._items.append(item)


class FakeContext:
    def __init__(self, process=None):
        self._process = process or FakeProcess()

    def Queue(self):
        return FakeQueue([])

    def Process(self, target=None, args=None, daemon=None, **kw):
        return self._process


def make_group_context(group_id="tg", token="tt"):
    """A group context mock for one primary group."""
    c = MagicMock()
    c.primary_group_id = group_id
    c.group_ids = [group_id]
    c.access_token = token
    c.group_email = "t@e.com"
    return c


def std_stream_patches():
    """Stand-ins for the child's stdout/stderr capture and logging setup."""
    return {
        "suppress": MagicMock(return_value=(sys.stdout, sys.stderr, StringIO())),
        "restore": MagicMock(),
        "configure": MagicMock(return_value=MagicMock()),
    }


def run_on_mocked_loop(flow_result, flow_config=None, group_context=RUN_GROUP):
    """run_flow_in_process with a mocked event loop that returns ``flow_result``."""
    from src.services.flow_builder.process_executor import run_flow_in_process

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
        return run_flow_in_process(
            "exec1",
            flow_config or {"k": "v"},
            group_context=group_context,
        )
