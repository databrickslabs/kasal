"""A LakebaseService whose connection, schema, permission and config collaborators are mocks, plus its session (migration suites)."""

from unittest.mock import AsyncMock, MagicMock, patch


def make_service(user_token="tok", user_email="user@example.com"):
    mock_session = AsyncMock()

    with (
        patch("src.services.databricks.lakebase.service.LakebaseConnectionService"),
        patch("src.services.databricks.lakebase.service.LakebaseSchemaService"),
        patch("src.services.databricks.lakebase.service.LakebasePermissionService"),
        patch("src.services.databricks.lakebase.service.DatabaseConfigRepository"),
    ):

        from src.services.databricks.lakebase.service import LakebaseService

        svc = LakebaseService(
            session=mock_session, user_token=user_token, user_email=user_email
        )
        svc.connection_service = AsyncMock()
        svc.schema_service = MagicMock()
        svc.schema_service.create_schema_async = AsyncMock()
        svc.schema_service.set_search_path_async = AsyncMock()
        svc.schema_service.create_tables_async = AsyncMock()
        svc.permission_service = MagicMock()
        svc.config_repository = AsyncMock()
        return svc, mock_session
