"""Builders for the ExecutionService suites: a service with mocked collaborators, configs and repository patches."""

from unittest.mock import AsyncMock, MagicMock, Mock, patch

from src.schemas.execution import CrewConfig
from src.services.execution.service import ExecutionService
from src.utils.user_context import GroupContext


def make_group_context(**kw):
    defaults = dict(group_ids=["g1"], group_email="u@e.com", email_domain="e.com")
    defaults.update(kw)
    return GroupContext(**defaults)


def make_service(session=None):
    with (
        patch("src.services.execution.service.ExecutionNameService"),
        patch("src.services.execution.service.KasalExecutionService"),
    ):
        svc = ExecutionService(session=session)
        svc.execution_name_service = AsyncMock()
        svc.kasal_execution_service = AsyncMock()
    return svc


def make_crew_config(**kw):
    defaults = dict(
        agents_yaml={"a1": {"role": "researcher"}},
        tasks_yaml={"t1": {"description": "do stuff"}},
        inputs={"query": "hello"},
        planning=False,
        reasoning=False,
        model="gpt-4o-mini",
        execution_type="crew",
        schema_detection_enabled=False,
    )
    defaults.update(kw)
    cfg = MagicMock(spec=CrewConfig)
    for k, v in defaults.items():
        setattr(cfg, k, v)
    cfg.model_dump = Mock(return_value=defaults)
    cfg.flow_id = None
    cfg.nodes = None
    cfg.edges = None
    cfg.flow_config = None
    return cfg


def mock_exec_history_repo(repo_instance):
    """Patch the ExecutionHistoryRepository the status reads build."""
    return patch(
        "src.repositories.execution_history_repository.ExecutionHistoryRepository",
        MagicMock(return_value=repo_instance),
    )


LISTING_HISTORY = "src.services.execution.listing.ExecutionHistoryRepository"


def mock_execution_repo(repo_instance):
    """Patch the ExecutionRepository the run list builds."""
    return patch(
        "src.repositories.execution_repository.ExecutionRepository",
        MagicMock(return_value=repo_instance),
    )
