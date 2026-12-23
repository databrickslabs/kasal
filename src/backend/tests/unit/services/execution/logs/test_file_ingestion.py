"""Post-run ingestion of a process's file logs (``logs.file_ingestion``).

The log file is shared by every run and rotates at 10 MB, so it is scanned in a
worker thread (not on the event loop), and the matching rows are written with
one flush at the commit rather than one round trip per line.
"""

import logging
import threading
from pathlib import Path
from types import SimpleNamespace

import pytest

from src.services.execution.logs import file_ingestion

_RUN = "abcd1234-0000-0000-0000-000000000000"


class _FakeSession:
    def __init__(self) -> None:
        self.commits = 0

    async def commit(self) -> None:
        self.commits += 1


class _FakeLogsService:
    calls: list = []

    def __init__(self, session) -> None:
        self.session = session

    async def write_log(self, **kwargs):
        _FakeLogsService.calls.append(kwargs)


@pytest.fixture
def fake_db(monkeypatch):
    session = _FakeSession()

    async def _sessions():
        yield session

    _FakeLogsService.calls = []
    monkeypatch.setattr(
        "src.db.database_router.get_smart_db_session", lambda: _sessions()
    )
    monkeypatch.setattr(
        "src.services.execution.logs.writer.ExecutionLogsService", _FakeLogsService
    )
    monkeypatch.delenv("LOG_DIR", raising=False)
    return session


async def _ingest(log_dir: Path) -> None:
    await file_ingestion.ingest_execution_log(
        _RUN,
        filename="crew.log",
        default_log_dir=log_dir,
        group_context=SimpleNamespace(primary_group_id="g1", group_email="g@x"),
        logger=logging.getLogger("test-ingestion"),
        executor_name="test",
    )


@pytest.mark.asyncio
async def test_only_this_runs_lines_are_written_with_one_flush(tmp_path, fake_db):
    (tmp_path / "crew.log").write_text(
        f"[{_RUN[:8]}] first\nother run line\n[{_RUN[:8]}] second\n"
    )
    await _ingest(tmp_path)

    contents = [c["content"] for c in _FakeLogsService.calls]
    assert contents[0].startswith("[EXECUTION_START]")
    assert contents[1:] == [f"[{_RUN[:8]}] first", f"[{_RUN[:8]}] second"]
    assert all(c["flush"] is False for c in _FakeLogsService.calls)
    assert all(c["group_id"] == "g1" for c in _FakeLogsService.calls)
    assert fake_db.commits == 1


@pytest.mark.asyncio
async def test_the_file_is_scanned_off_the_event_loop(tmp_path, fake_db, monkeypatch):
    (tmp_path / "crew.log").write_text(f"[{_RUN[:8]}] line\n")
    seen = []
    real = file_ingestion._matching_lines

    def _spy(*args):
        seen.append(threading.current_thread() is threading.main_thread())
        return real(*args)

    monkeypatch.setattr(file_ingestion, "_matching_lines", _spy)
    await _ingest(tmp_path)
    assert seen == [False]


@pytest.mark.asyncio
async def test_a_missing_file_writes_nothing(tmp_path, fake_db):
    await _ingest(tmp_path)
    assert _FakeLogsService.calls == []
    assert fake_db.commits == 0
