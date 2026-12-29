"""Group contexts, stand-in rows and a service with a mocked repository for the ChatHistoryService suites."""

from datetime import datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from src.utils.user_context import GroupContext


def make_group_context(
    group_ids=None,
    group_email="user@example.com",
    primary_group_id="grp-1",
):
    """Create a GroupContext dataclass with sensible defaults for testing."""
    ctx = GroupContext(
        group_ids=group_ids or ["grp-1"],
        group_email=group_email,
    )
    return ctx


def make_chat_history_row(
    id="msg-1",
    session_id="sess-1",
    user_id="user-1",
    message_type="user",
    content="hello",
    intent=None,
    confidence=None,
    generation_result=None,
    timestamp=None,
    group_id="grp-1",
    group_email="user@example.com",
):
    """Return a SimpleNamespace that looks like a ChatHistory ORM row.

    The ChatHistoryResponse schema has ``model_config = ConfigDict(from_attributes=True)``
    so it will call ``getattr`` on this namespace to validate.
    """
    return SimpleNamespace(
        id=id,
        session_id=session_id,
        user_id=user_id,
        message_type=message_type,
        content=content,
        intent=intent,
        confidence=confidence,
        generation_result=generation_result,
        timestamp=timestamp or datetime(2025, 1, 1, 12, 0, 0),
        group_id=group_id,
        group_email=group_email,
    )


def build_service(service_cls):
    """Build ``service_cls`` (the ChatHistoryService under test) over a mocked
    session, with its history and named-session repositories mocked; return
    ``(service, history_repository)``."""
    session = AsyncMock()
    with patch("src.services.chat.history.ChatHistoryRepository") as RepoClass:
        repo_mock = AsyncMock()
        RepoClass.return_value = repo_mock
        service = service_cls(session)
    # service.repository is now the AsyncMock returned by RepoClass()
    # Replace the named-session repository too (delete/save touch it)
    service.session_repository = AsyncMock()
    service.session_repository.delete_by_id_and_group = AsyncMock(return_value=False)
    return service, service.repository
