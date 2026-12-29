"""Builders and patch targets shared by the execution-log writer suites."""

from datetime import datetime
from types import SimpleNamespace
from unittest.mock import patch

from src.utils.user_context import GroupContext


async def stop_with(seconds: float) -> bool:
    """Run stop_logs_writer with its bounded wait set to ``seconds``."""
    from src.services.execution.logs import writer as mod

    with patch.object(mod, "LOGS_WRITER_STOP_SECONDS", seconds):
        return await mod.stop_logs_writer()


def make_log(content: str = "log content", ts: datetime = None):
    """Build a lightweight mock ExecutionLog row."""
    ts = ts or datetime(2024, 1, 15, 10, 30, 0)
    return SimpleNamespace(content=content, timestamp=ts)


def make_group_context(
    group_ids=None,
    primary_group_id="group-abc",
    group_email="user@example.com",
):
    """Build a GroupContext dataclass with sensible defaults."""
    return GroupContext(
        group_ids=group_ids or [primary_group_id],
        group_email=group_email,
        email_domain="example.com",
    )


# Patch target for the local import of ExecutionHistoryRepository
HIST_REPO_PATCH = (
    "src.repositories.execution_history_repository.ExecutionHistoryRepository"
)


# Patch target for get_smart_db_session used by logs_writer_loop
SESSION_FACTORY_PATCH = "src.db.database_router.get_smart_db_session"


# Patch target for asyncio.sleep inside the service module
SLEEP_PATCH = "src.services.execution.logs.writer.asyncio.sleep"


def make_session_factory_mock(mock_session):
    """Create an async generator mock that yields mock_session (matches get_smart_db_session)."""

    async def _fake_smart_session():
        yield mock_session

    return _fake_smart_session
