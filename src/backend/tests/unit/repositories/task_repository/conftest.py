"""Session, repository and sample-task fixtures for the TaskRepository tests."""

from unittest.mock import AsyncMock, MagicMock

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from src.repositories.task_repository import TaskRepository

from .support import MockTask


@pytest.fixture
def mock_async_session():
    """Create a mock async database session."""
    session = AsyncMock(spec=AsyncSession)
    session.execute = AsyncMock()
    session.add = MagicMock()
    session.flush = AsyncMock()
    session.rollback = AsyncMock()
    session.delete = AsyncMock()
    return session


@pytest.fixture
def task_repository(mock_async_session):
    """Create a task repository with async session."""
    return TaskRepository(session=mock_async_session)


@pytest.fixture
def sample_tasks():
    """Create sample tasks for testing."""
    return [
        MockTask(id="task-1", name="Task 1", agent_id="agent-1"),
        MockTask(id="task-2", name="Task 2", agent_id="agent-2"),
        MockTask(id="task-3", name="Task 3", agent_id="agent-1"),
    ]


@pytest.fixture
def sample_task_data():
    """Create sample task data for creation."""
    return {
        "name": "new_task",
        "description": "A new test task",
        "agent_id": "agent-123",
        "config": {
            "output_pydantic": "UserModel",
            "output_json": "output.json",
            "callback": "my_callback",
        },
    }
