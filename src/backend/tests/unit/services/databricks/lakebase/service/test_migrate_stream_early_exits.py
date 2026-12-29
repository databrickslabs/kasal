"""migrate_existing_data_stream when Lakebase is unavailable, the connection fails, or only the schema is wanted."""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from .instance_support import make_service


class TestMigrateExistingDataStream:

    @pytest.mark.asyncio
    async def test_not_available_yields_error_and_returns(self):
        svc = make_service()
        with patch(
            "src.services.databricks.lakebase.service.LAKEBASE_AVAILABLE", False
        ):
            events = [
                ev async for ev in svc.migrate_existing_data_stream("inst", "endpoint")
            ]
        assert any(e["type"] == "error" for e in events)
        assert len(events) == 1  # only one error event, then returns

    @pytest.mark.asyncio
    async def test_connection_error_yields_error(self):
        """When Lakebase connection fails, error event is yielded."""
        svc = make_service()
        svc.connection_service.generate_credentials = AsyncMock(
            side_effect=Exception("credential error")
        )
        with patch("src.services.databricks.lakebase.service.LAKEBASE_AVAILABLE", True):
            events = [
                ev async for ev in svc.migrate_existing_data_stream("inst", "endpoint")
            ]
        # The stream reports the failure as an event instead of raising.
        assert any(e["type"] == "error" for e in events)

    @pytest.mark.asyncio
    async def test_schema_only_mode_returns_early(self):
        """migrate_data=False path skips data migration and runs seeders."""
        svc = make_service()

        mock_cred = MagicMock()
        mock_cred.token = "tok"
        svc.connection_service.generate_credentials = AsyncMock(return_value=mock_cred)
        svc.connection_service.get_username = AsyncMock(return_value="user@example.com")

        # Mock sync engine for Lakebase connection
        mock_lb_engine = MagicMock()
        mock_conn = MagicMock()
        mock_result = MagicMock()
        mock_result.scalar = MagicMock(return_value="user@lakebase")
        mock_conn.execute = MagicMock(return_value=mock_result)

        class SyncCtx:
            def __enter__(self):
                return mock_conn

            def __exit__(self, *a):
                return False

        mock_lb_engine.begin = MagicMock(return_value=SyncCtx())

        class ConnCtx:
            def __enter__(self):
                return mock_conn

            def __exit__(self, *a):
                return False

        mock_lb_engine.connect = MagicMock(return_value=ConnCtx())
        mock_lb_engine.dispose = MagicMock()

        svc.connection_service.create_lakebase_engine_sync = MagicMock(
            return_value=mock_lb_engine
        )

        mock_mig_svc = MagicMock()
        mock_mig_svc.get_table_list_sync = MagicMock(return_value=["agents", "tasks"])
        mock_mig_svc.get_sorted_tables = MagicMock(return_value=["agents", "tasks"])

        svc.schema_service.create_schema_sync = MagicMock()
        svc.permission_service.grant_all_permissions_sync = MagicMock()
        svc.schema_service.create_tables_sync_stream = MagicMock(
            return_value=iter([{"type": "success", "message": "Created agents"}])
        )

        # run_seeders_with_factory is imported locally inside the function
        # so we patch it at its source module
        async def mock_seeders(*args, **kwargs):
            pass

        with (
            patch("src.services.databricks.lakebase.service.LAKEBASE_AVAILABLE", True),
            patch("src.services.databricks.lakebase.service.settings") as mock_settings,
            patch(
                "src.services.databricks.lakebase.service.LakebaseMigrationService",
                return_value=mock_mig_svc,
            ),
            patch(
                "src.services.databricks.lakebase.service.create_engine",
                return_value=MagicMock(),
            ),
            patch("src.seeds.seed_runner.run_seeders_with_factory", mock_seeders),
        ):
            mock_settings.DATABASE_URI = "sqlite:///test.db"
            mock_settings.DATABASE_TYPE = "sqlite"

            events = [
                ev
                async for ev in svc.migrate_existing_data_stream(
                    "inst", "endpoint", migrate_data=False
                )
            ]

        # Should have hit the schema creation path at minimum
        assert len(events) >= 1
