"""An ExecutionTraceService wired to mocked repositories."""

from unittest.mock import AsyncMock, patch

import pytest


@pytest.fixture
def mock_session():
    session = AsyncMock()
    session.execute = AsyncMock()
    session.commit = AsyncMock()
    session.rollback = AsyncMock()
    return session


@pytest.fixture
def mock_trace_repo():
    return AsyncMock()


@pytest.fixture
def mock_history_repo():
    return AsyncMock()


@pytest.fixture
def service(mock_session, mock_trace_repo, mock_history_repo):
    """
    Build an ExecutionTraceService with mocked repositories injected
    by patching the constructors so that __init__ uses our mocks.
    """
    with (
        patch(
            "src.services.trace.service.ExecutionTraceRepository",
            return_value=mock_trace_repo,
        ),
        # Runs are read through ExecutionService now, not ExecutionHistoryRepository.
        patch(
            "src.services.execution.run_records.RunRecordService",
            return_value=mock_history_repo,
        ),
    ):
        from src.services.trace.service import ExecutionTraceService

        svc = ExecutionTraceService(mock_session)
    return svc
