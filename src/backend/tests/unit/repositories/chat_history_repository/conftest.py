"""Session, repository and sample-message fixtures for the ChatHistoryRepository tests."""

from datetime import datetime
from unittest.mock import AsyncMock

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from src.models.chat_history import ChatHistory
from src.repositories.chat_history_repository import ChatHistoryRepository


@pytest.fixture
def mock_session():
    """Mock async database session."""
    session = AsyncMock(spec=AsyncSession)
    session.execute = AsyncMock()
    session.commit = AsyncMock()
    session.rollback = AsyncMock()
    session.flush = AsyncMock()
    session.delete = AsyncMock()
    return session


@pytest.fixture
def chat_history_repository(mock_session):
    """Create repository with mocked session."""
    return ChatHistoryRepository(session=mock_session)


@pytest.fixture
def sample_chat_messages():
    """Sample chat history messages."""
    base_time = datetime.utcnow()
    return [
        ChatHistory(
            id="msg-1",
            session_id="session-123",
            user_id="user1@company.com",
            message_type="user",
            content="First message",
            timestamp=base_time,
            group_id="group-111",
            group_email="group1@company.com",
        ),
        ChatHistory(
            id="msg-2",
            session_id="session-123",
            user_id="user1@company.com",
            message_type="assistant",
            content="Assistant response",
            timestamp=base_time,
            group_id="group-111",
            group_email="group1@company.com",
        ),
        ChatHistory(
            id="msg-3",
            session_id="session-456",
            user_id="user2@company.com",
            message_type="user",
            content="Different session message",
            timestamp=base_time,
            group_id="group-222",
            group_email="group2@company.com",
        ),
    ]
