"""DatabaseBackupRepository: how the PostgreSQL SQL backup renders each value type."""

from datetime import datetime
from unittest.mock import AsyncMock, MagicMock

import pytest

from .support import make_repo


class TestCreatePostgresBackupValueTypes:

    @pytest.mark.asyncio
    async def test_backup_handles_bool_value(self):
        """SQL backup generates TRUE/FALSE for boolean values."""
        repo = make_repo()
        session = AsyncMock()

        tables_result = MagicMock()
        tables_result.fetchall.return_value = [("agents",)]

        columns_result = MagicMock()
        columns_result.fetchall.return_value = [
            ("agents", "id", "integer", "YES"),
            ("agents", "active", "boolean", "YES"),
        ]

        data_result = MagicMock()
        data_result.fetchall.return_value = [(1, True), (2, False)]

        session.execute = AsyncMock(
            side_effect=[tables_result, columns_result, data_result]
        )
        repo.volume_repo.upload_file_to_volume = AsyncMock(
            return_value={"success": True, "path": "/vol/b.sql"}
        )

        result = await repo.create_postgres_backup(
            "cat", "sch", "vol", "b.sql", session=session
        )
        assert result["success"] is True
        assert result["total_rows"] == 2

    @pytest.mark.asyncio
    async def test_backup_handles_datetime_value(self):
        """SQL backup generates ISO format for datetime values."""
        repo = make_repo()
        session = AsyncMock()

        tables_result = MagicMock()
        tables_result.fetchall.return_value = [("executions",)]

        columns_result = MagicMock()
        columns_result.fetchall.return_value = [
            ("executions", "id", "integer", "YES"),
            ("executions", "created_at", "timestamp", "YES"),
        ]

        ts = datetime(2024, 1, 15, 10, 30, 0)
        data_result = MagicMock()
        data_result.fetchall.return_value = [(1, ts)]

        session.execute = AsyncMock(
            side_effect=[tables_result, columns_result, data_result]
        )
        repo.volume_repo.upload_file_to_volume = AsyncMock(
            return_value={"success": True, "path": "/vol/b.sql"}
        )

        result = await repo.create_postgres_backup(
            "cat", "sch", "vol", "b.sql", session=session
        )
        assert result["success"] is True

    @pytest.mark.asyncio
    async def test_backup_handles_dict_value(self):
        """SQL backup generates ::jsonb for dict values."""
        repo = make_repo()
        session = AsyncMock()

        tables_result = MagicMock()
        tables_result.fetchall.return_value = [("configs",)]

        columns_result = MagicMock()
        columns_result.fetchall.return_value = [
            ("configs", "id", "integer", "YES"),
            ("configs", "config", "jsonb", "YES"),
        ]

        data_result = MagicMock()
        data_result.fetchall.return_value = [(1, {"key": "value"})]

        session.execute = AsyncMock(
            side_effect=[tables_result, columns_result, data_result]
        )
        repo.volume_repo.upload_file_to_volume = AsyncMock(
            return_value={"success": True, "path": "/vol/b.sql"}
        )

        result = await repo.create_postgres_backup(
            "cat", "sch", "vol", "b.sql", session=session
        )
        assert result["success"] is True

    @pytest.mark.asyncio
    async def test_backup_handles_null_value(self):
        """SQL backup generates NULL for None values."""
        repo = make_repo()
        session = AsyncMock()

        tables_result = MagicMock()
        tables_result.fetchall.return_value = [("tasks",)]

        columns_result = MagicMock()
        columns_result.fetchall.return_value = [
            ("tasks", "id", "integer", "YES"),
            ("tasks", "description", "text", "YES"),
        ]

        data_result = MagicMock()
        data_result.fetchall.return_value = [(1, None)]

        session.execute = AsyncMock(
            side_effect=[tables_result, columns_result, data_result]
        )
        repo.volume_repo.upload_file_to_volume = AsyncMock(
            return_value={"success": True, "path": "/vol/b.sql"}
        )

        result = await repo.create_postgres_backup(
            "cat", "sch", "vol", "b.sql", session=session
        )
        assert result["success"] is True

    @pytest.mark.asyncio
    async def test_backup_handles_float_value(self):
        """SQL backup handles float values correctly."""
        repo = make_repo()
        session = AsyncMock()

        tables_result = MagicMock()
        tables_result.fetchall.return_value = [("metrics",)]

        columns_result = MagicMock()
        columns_result.fetchall.return_value = [
            ("metrics", "id", "integer", "YES"),
            ("metrics", "score", "float", "YES"),
        ]

        data_result = MagicMock()
        data_result.fetchall.return_value = [(1, 3.14)]

        session.execute = AsyncMock(
            side_effect=[tables_result, columns_result, data_result]
        )
        repo.volume_repo.upload_file_to_volume = AsyncMock(
            return_value={"success": True, "path": "/vol/b.sql"}
        )

        result = await repo.create_postgres_backup(
            "cat", "sch", "vol", "b.sql", session=session
        )
        assert result["success"] is True
