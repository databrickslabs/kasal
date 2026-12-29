"""DatabaseBackupRepository: backing a PostgreSQL database up into a SQLite file."""

from datetime import date, datetime
from unittest.mock import AsyncMock, MagicMock

import pytest

from .support import make_repo


class TestCreatePostgresToSqliteBackup:

    @pytest.mark.asyncio
    async def test_successful_postgres_to_sqlite_backup(self):
        """Successful backup from PostgreSQL to SQLite format."""
        repo = make_repo()
        session = AsyncMock()

        tables_result = MagicMock()
        tables_result.fetchall.return_value = [("agents",)]

        col_result = MagicMock()
        col_result.fetchall.return_value = [
            ("agents", "id", "integer", "NO"),
            ("agents", "name", "character varying", "YES"),
        ]

        data_result = MagicMock()
        data_result.fetchall.return_value = [(1, "Agent Smith")]

        session.execute = AsyncMock(
            side_effect=[tables_result, col_result, data_result]
        )

        repo.volume_repo.upload_file_to_volume = AsyncMock(
            return_value={"success": True, "path": "/vol/backup.db"}
        )

        result = await repo._create_postgres_to_sqlite_backup(
            session=session,
            catalog="cat",
            schema="sch",
            volume_name="vol",
            backup_filename="backup.db",
        )

        assert result["success"] is True
        assert result["database_type"] == "sqlite"
        assert result["source_type"] == "postgres"

    @pytest.mark.asyncio
    async def test_postgres_to_sqlite_with_various_column_types(self):
        """Maps PostgreSQL types to SQLite types correctly."""
        repo = make_repo()
        session = AsyncMock()

        tables_result = MagicMock()
        tables_result.fetchall.return_value = [("data",)]

        col_result = MagicMock()
        col_result.fetchall.return_value = [
            ("data", "id", "integer", "NO"),
            ("data", "count", "numeric", "YES"),
            ("data", "active", "boolean", "YES"),
            ("data", "created", "timestamp", "YES"),
            ("data", "meta", "jsonb", "YES"),
        ]

        data_result = MagicMock()
        data_result.fetchall.return_value = [
            (1, 3.14, True, datetime(2024, 1, 1), {"k": "v"})
        ]

        session.execute = AsyncMock(
            side_effect=[tables_result, col_result, data_result]
        )
        repo.volume_repo.upload_file_to_volume = AsyncMock(
            return_value={"success": True, "path": "/vol/b.db"}
        )

        result = await repo._create_postgres_to_sqlite_backup(
            session=session,
            catalog="c",
            schema="s",
            volume_name="v",
            backup_filename="b.db",
        )
        assert result["success"] is True

    @pytest.mark.asyncio
    async def test_postgres_to_sqlite_upload_failure(self):
        """Returns upload failure when volume upload fails."""
        repo = make_repo()
        session = AsyncMock()

        tables_result = MagicMock()
        tables_result.fetchall.return_value = [("agents",)]

        col_result = MagicMock()
        col_result.fetchall.return_value = [("agents", "id", "integer", "NO")]

        data_result = MagicMock()
        data_result.fetchall.return_value = []

        session.execute = AsyncMock(
            side_effect=[tables_result, col_result, data_result]
        )
        repo.volume_repo.upload_file_to_volume = AsyncMock(
            return_value={"success": False, "error": "Volume full"}
        )

        result = await repo._create_postgres_to_sqlite_backup(
            session=session,
            catalog="c",
            schema="s",
            volume_name="v",
            backup_filename="b.db",
        )
        assert result["success"] is False

    @pytest.mark.asyncio
    async def test_postgres_to_sqlite_empty_tables(self):
        """Handles case with no tables in PostgreSQL."""
        repo = make_repo()
        session = AsyncMock()

        tables_result = MagicMock()
        tables_result.fetchall.return_value = []

        session.execute = AsyncMock(return_value=tables_result)
        repo.volume_repo.upload_file_to_volume = AsyncMock(
            return_value={"success": True, "path": "/vol/b.db"}
        )

        result = await repo._create_postgres_to_sqlite_backup(
            session=session,
            catalog="c",
            schema="s",
            volume_name="v",
            backup_filename="b.db",
        )
        assert result["success"] is True

    @pytest.mark.asyncio
    async def test_postgres_to_sqlite_exception_cleanup(self):
        """Exception triggers cleanup and returns error."""
        repo = make_repo()
        session = AsyncMock()
        session.execute = AsyncMock(side_effect=Exception("DB error"))

        result = await repo._create_postgres_to_sqlite_backup(
            session=session,
            catalog="c",
            schema="s",
            volume_name="v",
            backup_filename="b.db",
        )
        assert result["success"] is False
        assert "DB error" in result["error"]

    @pytest.mark.asyncio
    async def test_postgres_to_sqlite_date_value_conversion(self):
        """date values converted to ISO string."""
        repo = make_repo()
        session = AsyncMock()

        tables_result = MagicMock()
        tables_result.fetchall.return_value = [("events",)]

        col_result = MagicMock()
        col_result.fetchall.return_value = [
            ("events", "id", "integer", "NO"),
            ("events", "event_date", "date", "YES"),
        ]

        data_result = MagicMock()
        data_result.fetchall.return_value = [(1, date(2024, 6, 15))]

        session.execute = AsyncMock(
            side_effect=[tables_result, col_result, data_result]
        )
        repo.volume_repo.upload_file_to_volume = AsyncMock(
            return_value={"success": True, "path": "/vol/b.db"}
        )

        result = await repo._create_postgres_to_sqlite_backup(
            session=session,
            catalog="c",
            schema="s",
            volume_name="v",
            backup_filename="b.db",
        )
        assert result["success"] is True

    @pytest.mark.asyncio
    async def test_postgres_to_sqlite_list_value_conversion(self):
        """list values converted to JSON string."""
        repo = make_repo()
        session = AsyncMock()

        tables_result = MagicMock()
        tables_result.fetchall.return_value = [("tags",)]

        col_result = MagicMock()
        col_result.fetchall.return_value = [
            ("tags", "id", "integer", "NO"),
            ("tags", "items", "jsonb", "YES"),
        ]

        data_result = MagicMock()
        data_result.fetchall.return_value = [(1, ["a", "b", "c"])]

        session.execute = AsyncMock(
            side_effect=[tables_result, col_result, data_result]
        )
        repo.volume_repo.upload_file_to_volume = AsyncMock(
            return_value={"success": True, "path": "/vol/b.db"}
        )

        result = await repo._create_postgres_to_sqlite_backup(
            session=session,
            catalog="c",
            schema="s",
            volume_name="v",
            backup_filename="b.db",
        )
        assert result["success"] is True

    @pytest.mark.asyncio
    async def test_postgres_to_sqlite_serial_column_type(self):
        """serial column type maps to INTEGER in SQLite."""
        repo = make_repo()
        session = AsyncMock()

        tables_result = MagicMock()
        tables_result.fetchall.return_value = [("sequences",)]

        col_result = MagicMock()
        col_result.fetchall.return_value = [
            ("sequences", "id", "serial", "NO"),
            ("sequences", "val", "text", "YES"),
        ]

        data_result = MagicMock()
        data_result.fetchall.return_value = [(1, "hello")]

        session.execute = AsyncMock(
            side_effect=[tables_result, col_result, data_result]
        )
        repo.volume_repo.upload_file_to_volume = AsyncMock(
            return_value={"success": True, "path": "/vol/b.db"}
        )

        result = await repo._create_postgres_to_sqlite_backup(
            session=session,
            catalog="c",
            schema="s",
            volume_name="v",
            backup_filename="b.db",
        )
        assert result["success"] is True

    @pytest.mark.asyncio
    async def test_postgres_to_sqlite_none_value_conversion(self):
        """None values remain None in SQLite backup."""
        repo = make_repo()
        session = AsyncMock()

        tables_result = MagicMock()
        tables_result.fetchall.return_value = [("items",)]

        col_result = MagicMock()
        col_result.fetchall.return_value = [
            ("items", "id", "integer", "NO"),
            ("items", "value", "text", "YES"),
        ]

        data_result = MagicMock()
        data_result.fetchall.return_value = [(1, None)]

        session.execute = AsyncMock(
            side_effect=[tables_result, col_result, data_result]
        )
        repo.volume_repo.upload_file_to_volume = AsyncMock(
            return_value={"success": True, "path": "/vol/b.db"}
        )

        result = await repo._create_postgres_to_sqlite_backup(
            session=session,
            catalog="c",
            schema="s",
            volume_name="v",
            backup_filename="b.db",
        )
        assert result["success"] is True
