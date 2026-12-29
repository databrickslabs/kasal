"""Builders shared by the MLflowService suites."""

from unittest.mock import AsyncMock, patch

from sqlalchemy.ext.asyncio import AsyncSession

from src.services.mlflow.service import MLflowService


def async_value(value):
    async def _coro():
        return value

    return _coro()


def make_service(group_id="g1"):
    session = AsyncMock(spec=AsyncSession)
    with (
        patch("src.services.mlflow.service.MLflowRepository"),
        patch("src.services.mlflow.service.RunRecordService"),
        patch("src.services.mlflow.service.ModelConfigService"),
    ):
        svc = MLflowService(session=session, group_id=group_id)
    svc.repo = AsyncMock()
    # No judge configured unless a test says so (a bare AsyncMock is truthy).
    svc.repo.get_evaluation_judge_model = AsyncMock(return_value=None)
    svc.execution_service = AsyncMock()
    svc.model_config_service = AsyncMock()
    return svc


def patch_auth(return_value=None, side_effect=None):
    """Patch get_auth_context in src.utils.databricks_auth (local import in mlflow_service)."""
    m = AsyncMock(return_value=return_value, side_effect=side_effect)
    return patch("src.utils.databricks_auth.get_auth_context", m), m
