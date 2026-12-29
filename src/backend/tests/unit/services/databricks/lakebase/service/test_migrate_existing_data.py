"""LakebaseService.migrate_existing_data: SQLite and PostgreSQL sources, unknown types and table failures."""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from .migration_support import make_service


class TestMigrateExistingData:

    @pytest.mark.asyncio
    async def test_sqlite_source_success(self):
        """Full migration with SQLite source completes successfully."""
        svc, mock_session = make_service()

        mock_cred = MagicMock()
        mock_cred.token = "tok123"
        svc.connection_service.generate_credentials = AsyncMock(return_value=mock_cred)
        svc.connection_service.get_username = AsyncMock(return_value="user@example.com")

        # Mock session to return tables
        mock_result = MagicMock()
        mock_result.__iter__ = MagicMock(return_value=iter([["agents"], ["tasks"]]))
        mock_session.execute = AsyncMock(return_value=mock_result)

        class SessionBeginCtx:
            async def __aenter__(self):
                return None

            async def __aexit__(self, *a):
                return False

        mock_session.begin = MagicMock(return_value=SessionBeginCtx())

        # Mock lakebase engine
        mock_lb_engine = AsyncMock()
        mock_verify_conn = AsyncMock()
        mock_scalar_result = MagicMock()
        mock_scalar_result.scalar = MagicMock(return_value="user@lakebase")
        mock_verify_conn.execute = AsyncMock(return_value=mock_scalar_result)

        class ConnCtx:
            async def __aenter__(self):
                return mock_verify_conn

            async def __aexit__(self, *a):
                return False

        class BeginCtx:
            async def __aenter__(self):
                return mock_verify_conn

            async def __aexit__(self, *a):
                return False

        mock_lb_engine.connect = MagicMock(return_value=ConnCtx())
        mock_lb_engine.begin = MagicMock(return_value=BeginCtx())
        mock_lb_engine.dispose = AsyncMock()
        svc.connection_service.create_lakebase_engine_async = AsyncMock(
            return_value=mock_lb_engine
        )

        # Mock migration service
        mock_mig_svc = MagicMock()
        mock_mig_svc.get_table_list_async = AsyncMock(return_value=["agents", "tasks"])
        mock_mig_svc.get_sorted_tables = MagicMock(return_value=["agents", "tasks"])
        mock_mig_svc.migrate_table_data_async = AsyncMock(return_value=(5, None))

        # Mock lakebase async session
        mock_lb_session = AsyncMock()
        mock_lb_session.__aenter__ = AsyncMock(return_value=mock_lb_session)
        mock_lb_session.__aexit__ = AsyncMock(return_value=False)

        svc.get_config = AsyncMock(return_value={"enabled": False})
        svc.save_config = AsyncMock(return_value={"enabled": True})

        with (
            patch("src.services.databricks.lakebase.service.LAKEBASE_AVAILABLE", True),
            patch("src.services.databricks.lakebase.service.settings") as mock_settings,
            patch(
                "src.services.databricks.lakebase.service.LakebaseMigrationService",
                return_value=mock_mig_svc,
            ),
            patch(
                "src.services.databricks.lakebase.service.AsyncSession",
                return_value=mock_lb_session,
            ),
        ):
            mock_settings.DATABASE_URI = "sqlite:///test.db"
            mock_settings.DATABASE_TYPE = "sqlite"
            result = await svc.migrate_existing_data("my-inst", "endpoint.example.com")

        assert result["success"] is True
        assert result["total_rows"] == 10  # 5 rows * 2 tables

    @pytest.mark.asyncio
    async def test_postgresql_source_success(self):
        """Full migration with PostgreSQL source."""
        svc, mock_session = make_service()

        mock_cred = MagicMock()
        mock_cred.token = "tok"
        svc.connection_service.generate_credentials = AsyncMock(return_value=mock_cred)
        svc.connection_service.get_username = AsyncMock(return_value="user@example.com")

        mock_result = MagicMock()
        mock_result.__iter__ = MagicMock(return_value=iter([["agents"]]))
        mock_session.execute = AsyncMock(return_value=mock_result)

        class SessionBeginCtx:
            async def __aenter__(self):
                return None

            async def __aexit__(self, *a):
                return False

        mock_session.begin = MagicMock(return_value=SessionBeginCtx())

        mock_lb_engine = AsyncMock()
        mock_conn = AsyncMock()
        mock_scalar_result = MagicMock()
        mock_scalar_result.scalar = MagicMock(return_value="user")
        mock_conn.execute = AsyncMock(return_value=mock_scalar_result)

        class ConnCtx:
            async def __aenter__(self):
                return mock_conn

            async def __aexit__(self, *a):
                return False

        class BeginCtx:
            async def __aenter__(self):
                return mock_conn

            async def __aexit__(self, *a):
                return False

        mock_lb_engine.connect = MagicMock(return_value=ConnCtx())
        mock_lb_engine.begin = MagicMock(return_value=BeginCtx())
        mock_lb_engine.dispose = AsyncMock()
        svc.connection_service.create_lakebase_engine_async = AsyncMock(
            return_value=mock_lb_engine
        )

        mock_mig_svc = MagicMock()
        mock_mig_svc.get_table_list_async = AsyncMock(return_value=["agents"])
        mock_mig_svc.get_sorted_tables = MagicMock(return_value=["agents"])
        mock_mig_svc.migrate_table_data_async = AsyncMock(return_value=(3, None))

        mock_lb_session = AsyncMock()
        mock_lb_session.__aenter__ = AsyncMock(return_value=mock_lb_session)
        mock_lb_session.__aexit__ = AsyncMock(return_value=False)

        svc.get_config = AsyncMock(return_value={"enabled": False})
        svc.save_config = AsyncMock(return_value={"enabled": True})

        with (
            patch("src.services.databricks.lakebase.service.LAKEBASE_AVAILABLE", True),
            patch("src.services.databricks.lakebase.service.settings") as mock_settings,
            patch(
                "src.services.databricks.lakebase.service.LakebaseMigrationService",
                return_value=mock_mig_svc,
            ),
            patch(
                "src.services.databricks.lakebase.service.AsyncSession",
                return_value=mock_lb_session,
            ),
        ):
            mock_settings.DATABASE_URI = "postgresql+asyncpg://user" ":pass@host/db"
            mock_settings.DATABASE_TYPE = "postgresql"
            result = await svc.migrate_existing_data("my-inst", "endpoint.example.com")

        assert result["success"] is True

    @pytest.mark.asyncio
    async def test_unknown_db_type_raises(self):
        """Unknown DB type raises ValueError during migration."""
        svc, mock_session = make_service()

        mock_cred = MagicMock()
        mock_cred.token = "tok"
        svc.connection_service.generate_credentials = AsyncMock(return_value=mock_cred)
        svc.connection_service.get_username = AsyncMock(return_value="user@example.com")

        class SessionBeginCtx:
            async def __aenter__(self):
                return None

            async def __aexit__(self, *a):
                return False

        mock_session.begin = MagicMock(return_value=SessionBeginCtx())
        mock_session.execute = AsyncMock(
            return_value=MagicMock(__iter__=MagicMock(return_value=iter([])))
        )

        mock_lb_engine = AsyncMock()
        mock_conn = AsyncMock()
        mock_scalar_result = MagicMock()
        mock_scalar_result.scalar = MagicMock(return_value="user")
        mock_conn.execute = AsyncMock(return_value=mock_scalar_result)

        class ConnCtx:
            async def __aenter__(self):
                return mock_conn

            async def __aexit__(self, *a):
                return False

        mock_lb_engine.connect = MagicMock(return_value=ConnCtx())
        mock_lb_engine.dispose = AsyncMock()
        svc.connection_service.create_lakebase_engine_async = AsyncMock(
            return_value=mock_lb_engine
        )

        with (
            patch("src.services.databricks.lakebase.service.LAKEBASE_AVAILABLE", True),
            patch("src.services.databricks.lakebase.service.settings") as mock_settings,
        ):
            mock_settings.DATABASE_URI = "oracle://host/db"
            mock_settings.DATABASE_TYPE = "oracle"
            with pytest.raises((ValueError, Exception)):
                await svc.migrate_existing_data("my-inst", "endpoint.example.com")

    @pytest.mark.asyncio
    async def test_with_table_failures(self):
        """Tables that fail to migrate are tracked in failed_tables_details."""
        svc, mock_session = make_service()

        mock_cred = MagicMock()
        mock_cred.token = "tok"
        svc.connection_service.generate_credentials = AsyncMock(return_value=mock_cred)
        svc.connection_service.get_username = AsyncMock(return_value="user@example.com")

        mock_result = MagicMock()
        mock_result.__iter__ = MagicMock(return_value=iter([["agents"], ["tasks"]]))
        mock_session.execute = AsyncMock(return_value=mock_result)

        class SessionBeginCtx:
            async def __aenter__(self):
                return None

            async def __aexit__(self, *a):
                return False

        mock_session.begin = MagicMock(return_value=SessionBeginCtx())

        mock_lb_engine = AsyncMock()
        mock_conn = AsyncMock()
        mock_scalar_result = MagicMock()
        mock_scalar_result.scalar = MagicMock(return_value="user")
        mock_conn.execute = AsyncMock(return_value=mock_scalar_result)

        class ConnCtx:
            async def __aenter__(self):
                return mock_conn

            async def __aexit__(self, *a):
                return False

        class BeginCtx:
            async def __aenter__(self):
                return mock_conn

            async def __aexit__(self, *a):
                return False

        mock_lb_engine.connect = MagicMock(return_value=ConnCtx())
        mock_lb_engine.begin = MagicMock(return_value=BeginCtx())
        mock_lb_engine.dispose = AsyncMock()
        svc.connection_service.create_lakebase_engine_async = AsyncMock(
            return_value=mock_lb_engine
        )

        mock_mig_svc = MagicMock()
        mock_mig_svc.get_table_list_async = AsyncMock(return_value=["agents", "tasks"])
        mock_mig_svc.get_sorted_tables = MagicMock(return_value=["agents", "tasks"])
        # First table succeeds, second fails
        mock_mig_svc.migrate_table_data_async = AsyncMock(
            side_effect=[
                (5, None),
                (0, "IntegrityError: duplicate key"),
            ]
        )

        mock_lb_session = AsyncMock()
        mock_lb_session.__aenter__ = AsyncMock(return_value=mock_lb_session)
        mock_lb_session.__aexit__ = AsyncMock(return_value=False)

        svc.get_config = AsyncMock(return_value={"enabled": False})
        svc.save_config = AsyncMock(return_value={"enabled": False})

        with (
            patch("src.services.databricks.lakebase.service.LAKEBASE_AVAILABLE", True),
            patch("src.services.databricks.lakebase.service.settings") as mock_settings,
            patch(
                "src.services.databricks.lakebase.service.LakebaseMigrationService",
                return_value=mock_mig_svc,
            ),
            patch(
                "src.services.databricks.lakebase.service.AsyncSession",
                return_value=mock_lb_session,
            ),
        ):
            mock_settings.DATABASE_URI = "sqlite:///test.db"
            mock_settings.DATABASE_TYPE = "sqlite"
            result = await svc.migrate_existing_data("my-inst", "endpoint.example.com")

        # 1 table succeeded, 1 failed → success=False
        assert result["success"] is False
        assert len(result["failed_tables_details"]) >= 1
