"""A LakebaseService with every external collaborator mocked, optionally without a session (instance and connection suites)."""

from unittest.mock import AsyncMock, MagicMock, patch


def make_service(with_session=True, user_token="tok", user_email="user@example.com"):
    """Build a LakebaseService with all external deps mocked."""
    mock_session = AsyncMock() if with_session else None

    with (
        patch(
            "src.services.databricks.lakebase.service.LakebaseConnectionService"
        ) as mock_conn_svc,
        patch(
            "src.services.databricks.lakebase.service.LakebaseSchemaService"
        ) as mock_schema_svc,
        patch(
            "src.services.databricks.lakebase.service.LakebasePermissionService"
        ) as mock_perm_svc,
        patch(
            "src.services.databricks.lakebase.service.DatabaseConfigRepository"
        ) as mock_repo,
    ):

        mock_conn_svc.return_value = AsyncMock()
        mock_schema_svc.return_value = MagicMock()
        mock_perm_svc.return_value = MagicMock()
        mock_repo.return_value = AsyncMock()

        from src.services.databricks.lakebase.service import LakebaseService

        svc = LakebaseService(
            session=mock_session, user_token=user_token, user_email=user_email
        )
        svc.connection_service = AsyncMock()
        svc.schema_service = MagicMock()
        svc.permission_service = MagicMock()
        if with_session:
            svc.config_repository = AsyncMock()
        return svc
