"""FlowRunnerService, execution and session doubles shared by the FlowRunnerService dispatch tests."""

from unittest.mock import MagicMock, patch

from sqlalchemy.ext.asyncio import AsyncSession

from src.services.flow_builder.flow_runner_service import FlowRunnerService


def make_service(db=None):
    """Return a FlowRunnerService with all heavy deps patched out."""
    db = db or MagicMock(spec=AsyncSession)
    with patch("src.services.flow_builder.flow_runner_service.FlowExecutionService"):
        with patch("src.services.flow_builder.flow_runner_service.FlowRepository"):
            return FlowRunnerService(db)


def make_execution(exec_id=1, flow_id=None):
    ex = MagicMock()
    ex.id = exec_id
    ex.flow_id = flow_id
    ex.status = "PENDING"
    return ex


def make_safe_session_patch(mock_session=None):
    """Create a proper async context manager for patching _safe_session staticmethod."""
    from contextlib import asynccontextmanager

    if mock_session is None:
        mock_session = MagicMock(spec=AsyncSession)

    @staticmethod
    @asynccontextmanager
    async def _safe_ctx():
        yield mock_session

    return _safe_ctx


def make_smart_session_patch(mock_session=None):
    """Create a proper async context manager for patching _smart_db_session."""
    from contextlib import asynccontextmanager

    if mock_session is None:
        mock_session = MagicMock(spec=AsyncSession)

    @asynccontextmanager
    async def _smart_ctx():
        yield mock_session

    return _smart_ctx
