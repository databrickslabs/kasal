"""DatabricksService builders with a mocked repository, and config inputs, for the workspace-service suites."""

from unittest.mock import AsyncMock, MagicMock, patch

from src.services.databricks.workspace.service import DatabricksService


def make_service(group_id=None):
    """Return a DatabricksService with mocked repository."""
    with patch(
        "src.services.databricks.workspace.service.DatabricksConfigRepository"
    ) as MockRepo:
        MockRepo.return_value = AsyncMock()
        service = DatabricksService(session=MagicMock(), group_id=group_id)
        service.repository = AsyncMock()
    return service


def make_service_and_config():
    """Return a (service, mock_config) tuple ready for check_databricks_connection tests."""
    service = make_service()

    mock_config = MagicMock()
    mock_config.is_enabled = True
    mock_config.workspace_url = "https://example.com"
    mock_config.warehouse_id = "wh1"
    mock_config.catalog = "main"
    mock_config.schema = "default"
    service.repository.get_active_config = AsyncMock(return_value=mock_config)

    return service, mock_config


def make_full_config_mock():
    """Return a MagicMock that has all the attributes used by DatabricksConfigResponse."""
    cfg = MagicMock()
    cfg.workspace_url = "https://example.com"
    cfg.warehouse_id = "wh1"
    cfg.catalog = "main"
    cfg.schema = "default"
    cfg.is_enabled = True
    cfg.is_active = True
    cfg.mlflow_enabled = True
    cfg.mlflow_experiment_name = "test-experiment"
    cfg.evaluation_enabled = True
    cfg.evaluation_judge_model = "judge-model"
    cfg.volume_enabled = True
    cfg.volume_path = "/volumes/test"
    cfg.volume_file_format = "parquet"
    cfg.volume_create_date_dirs = False
    cfg.knowledge_volume_enabled = True
    cfg.knowledge_volume_path = "/volumes/knowledge"
    cfg.knowledge_chunk_size = 500
    cfg.knowledge_chunk_overlap = 100
    return cfg


def make_config_input(enabled=True):
    """Create a DatabricksConfigCreate-like mock with all required attributes."""
    config_in = MagicMock(spec=[])
    config_in.workspace_url = "https://example.com"
    config_in.warehouse_id = "wh1"
    config_in.catalog = "main"
    config_in.db_schema = "default"
    config_in.enabled = enabled
    config_in.mlflow_enabled = True
    config_in.mlflow_experiment_name = "test-experiment"
    config_in.evaluation_enabled = False
    config_in.evaluation_judge_model = None
    config_in.volume_enabled = False
    config_in.volume_path = None
    config_in.volume_file_format = "json"
    config_in.volume_create_date_dirs = True
    config_in.knowledge_volume_enabled = False
    config_in.knowledge_volume_path = None
    config_in.knowledge_chunk_size = 1000
    config_in.knowledge_chunk_overlap = 200
    return config_in
