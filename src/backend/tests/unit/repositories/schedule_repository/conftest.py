"""Session, repository and sample-schedule fixtures for the ScheduleRepository tests."""

from unittest.mock import AsyncMock

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from src.repositories.schedule_repository import ScheduleRepository

from .support import MockSchedule


@pytest.fixture
def mock_async_session():
    """Create a mock async database session."""
    session = AsyncMock(spec=AsyncSession)
    session.execute = AsyncMock()
    session.add = AsyncMock()
    session.delete = AsyncMock()
    session.commit = AsyncMock()
    session.refresh = AsyncMock()
    session.rollback = AsyncMock()
    return session


@pytest.fixture
def schedule_repository(mock_async_session):
    """Create a schedule repository with async session."""
    return ScheduleRepository(session=mock_async_session)


@pytest.fixture
def sample_schedules():
    """Create sample schedules for testing."""
    return [
        MockSchedule(
            id=1,
            name="Daily Schedule",
            cron_expression="0 9 * * *",
            is_active=True,
            group_id="group-1",
        ),
        MockSchedule(
            id=2,
            name="Weekly Schedule",
            cron_expression="0 9 * * 1",
            is_active=True,
            group_id="group-1",
        ),
        MockSchedule(
            id=3,
            name="Monthly Schedule",
            cron_expression="0 9 1 * *",
            is_active=False,
            group_id="group-2",
        ),
        MockSchedule(
            id=4,
            name="Hourly Schedule",
            cron_expression="0 * * * *",
            is_active=True,
            group_id="group-1",
        ),
    ]


@pytest.fixture
def sample_schedule_data():
    """Create sample schedule data for creation."""
    return {
        "name": "New Schedule",
        "description": "A new test schedule",
        "cron_expression": "0 12 * * *",
        "is_active": True,
        "group_id": "group-123",
        "crew_id": "crew-123",
    }
