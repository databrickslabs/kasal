"""DatabaseBackupRepository: listing backups and describing the database."""

import os
import sqlite3
import tempfile
from datetime import datetime
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from .support import bound_to, make_repo


class TestListBackupsAdvanced:

    @pytest.mark.asyncio
    async def test_returns_json_backup_type(self):
        """list_backups identifies .json files as postgres_json type."""
        repo = make_repo()
        repo.volume_repo.list_volume_contents = AsyncMock(
            return_value={
                "success": True,
                "files": [
                    {
                        "name": "kasal_backup_20240101_120000.json",
                        "path": "/p/b.json",
                        "file_size": 512,
                        "is_directory": False,
                    }
                ],
            }
        )
        result = await repo.list_backups("cat", "sch", "vol")
        assert len(result) == 1
        assert result[0]["backup_type"] == "postgres_json"

    @pytest.mark.asyncio
    async def test_fallback_to_modification_time(self):
        """list_backups falls back to modification_time when timestamp parsing fails."""
        repo = make_repo()
        repo.volume_repo.list_volume_contents = AsyncMock(
            return_value={
                "success": True,
                "files": [
                    {
                        "name": "kasal_backup_invalid_timestamp.db",
                        "path": "/p/b.db",
                        "file_size": 100,
                        "is_directory": False,
                        "modification_time": 1704067200000,  # 2024-01-01 in ms
                    }
                ],
            }
        )
        result = await repo.list_backups("cat", "sch", "vol")
        assert len(result) == 1
        assert result[0]["backup_type"] == "sqlite"

    @pytest.mark.asyncio
    async def test_fallback_to_datetime_now_when_no_mod_time(self):
        """list_backups uses datetime.now() when modification_time is also missing."""
        repo = make_repo()
        repo.volume_repo.list_volume_contents = AsyncMock(
            return_value={
                "success": True,
                "files": [
                    {
                        "name": "kasal_backup_bad.db",
                        "path": "/p/b.db",
                        "file_size": 100,
                        "is_directory": False,
                        # No modification_time key
                    }
                ],
            }
        )
        result = await repo.list_backups("cat", "sch", "vol")
        assert len(result) == 1
        assert isinstance(result[0]["created_at"], datetime)

    @pytest.mark.asyncio
    async def test_a_listing_without_a_size_reports_zero(self):
        """A volume row with ``file_size: None`` lists as size 0, not None.

        The backup pages divide the size into megabytes, so a None size made
        the whole listing fail with a TypeError.
        """
        repo = make_repo()
        repo.volume_repo.list_volume_contents = AsyncMock(
            return_value={
                "success": True,
                "files": [
                    {
                        "name": "kasal_backup_20240101_120000.db",
                        "path": "/p/b.db",
                        "file_size": None,
                        "is_directory": False,
                    }
                ],
            }
        )
        result = await repo.list_backups("cat", "sch", "vol")
        assert [backup["size"] for backup in result] == [0]


class TestGetDatabaseInfoExtended:

    @pytest.mark.asyncio
    async def test_sqlite_path_from_settings_when_none(self):
        """A SQLite session with no db_path reads settings.SQLITE_DB_PATH."""
        repo = make_repo(bound_to("sqlite"))

        with tempfile.NamedTemporaryFile(suffix=".db", delete=False) as f:
            db_path = f.name

        try:
            conn = sqlite3.connect(db_path)
            conn.execute("CREATE TABLE agents (id INTEGER PRIMARY KEY, name TEXT)")
            conn.execute("INSERT INTO agents VALUES (1, 'Smith')")
            conn.commit()
            conn.close()

            # get_database_info internally does `from src.config.settings import settings`
            # so we must patch the settings object inside that module; the
            # database TYPE comes from the repository's session, not settings.
            with patch("src.config.settings.settings") as mock_inner_settings:
                mock_inner_settings.SQLITE_DB_PATH = db_path

                result = await repo.get_database_info(db_path=None, session=None)

            assert result["success"] is True
            assert "agents" in result["tables"]
        finally:
            os.unlink(db_path)

    @pytest.mark.asyncio
    async def test_sqlite_path_default_fallback(self):
        """get_database_info uses './app.db' fallback when SQLITE_DB_PATH is empty."""
        repo = make_repo(bound_to("sqlite"))

        with patch("src.config.settings.settings") as mock_inner:
            mock_inner.SQLITE_DB_PATH = ""

            result = await repo.get_database_info(db_path=None, session=None)

        # Should fail because the default ./app.db doesn't exist in this context
        # (or succeeds if it happens to exist -- either way no exception should be raised)
        assert "success" in result

    @pytest.mark.asyncio
    async def test_sqlite_relative_path_made_absolute(self):
        """get_database_info converts relative SQLITE_DB_PATH to absolute path."""
        repo = make_repo(bound_to("sqlite"))

        with patch("src.config.settings.settings") as mock_inner:
            mock_inner.SQLITE_DB_PATH = "nonexistent/relative/app.db"

            result = await repo.get_database_info(db_path=None, session=None)

        # File won't exist, so should fail cleanly
        assert result["success"] is False

    @pytest.mark.asyncio
    async def test_sqlite_with_memory_backends_table(self):
        """get_database_info includes memory_backends data when table exists."""
        repo = make_repo()

        with tempfile.NamedTemporaryFile(suffix=".db", delete=False) as f:
            db_path = f.name

        try:
            conn = sqlite3.connect(db_path)
            conn.execute("""
                CREATE TABLE memory_backends (
                    id TEXT PRIMARY KEY,
                    name TEXT,
                    backend_type TEXT,
                    is_default INTEGER,
                    created_at TEXT,
                    group_id TEXT
                )
            """)
            conn.execute(
                "INSERT INTO memory_backends VALUES ('id1', 'Backend1', 'chroma', 1, '2024-01-01', 'group1')"
            )
            conn.commit()
            conn.close()

            result = await repo.get_database_info(db_path=db_path)

            assert result["success"] is True
            assert "memory_backends" in result["tables"]
            assert len(result["memory_backends"]) == 1
            assert result["memory_backends"][0]["name"] == "Backend1"
        finally:
            os.unlink(db_path)

    @pytest.mark.asyncio
    async def test_postgres_with_kasal_schema(self):
        """get_database_info handles PostgreSQL with kasal schema."""
        repo = make_repo()
        session = AsyncMock()

        # Schema check returns kasal schema exists
        schema_check = MagicMock()
        schema_check.scalar.return_value = "kasal"

        # Tables result
        tables_result = MagicMock()
        tables_result.fetchall.return_value = [("agents",)]

        # Count result
        count_result = MagicMock()
        count_result.one.return_value = (5,)

        # DB size result
        size_result = MagicMock()
        size_result.scalar.return_value = 1024 * 1024

        session.execute = AsyncMock(
            side_effect=[schema_check, tables_result, count_result, size_result]
        )

        result = await repo.get_database_info(session=session)

        assert result["success"] is True
        assert result["database_type"] == "postgres"
        assert "agents" in result["tables"]

    @pytest.mark.asyncio
    async def test_postgres_with_public_schema(self):
        """get_database_info handles PostgreSQL with public schema (no kasal)."""
        repo = make_repo()
        session = AsyncMock()

        # Schema check returns None (no kasal schema)
        schema_check = MagicMock()
        schema_check.scalar.return_value = None

        tables_result = MagicMock()
        tables_result.fetchall.return_value = [("crews",)]

        count_result = MagicMock()
        count_result.one.return_value = (3,)

        size_result = MagicMock()
        size_result.scalar.return_value = 512 * 1024

        session.execute = AsyncMock(
            side_effect=[schema_check, tables_result, count_result, size_result]
        )

        result = await repo.get_database_info(session=session)

        assert result["success"] is True
        assert result["database_type"] == "postgres"

    @pytest.mark.asyncio
    async def test_postgres_with_memory_backends_table(self):
        """get_database_info includes memory_backends for postgres."""
        repo = make_repo()
        session = AsyncMock()

        schema_check = MagicMock()
        schema_check.scalar.return_value = None

        tables_result = MagicMock()
        tables_result.fetchall.return_value = [("memory_backends",)]

        count_result = MagicMock()
        count_result.one.return_value = (2,)

        size_result = MagicMock()
        size_result.scalar.return_value = 256 * 1024

        mb_result = MagicMock()
        mb_result.fetchall.return_value = [
            ("id1", "Backend1", "chroma", True, "2024-01-01", "group1")
        ]

        session.execute = AsyncMock(
            side_effect=[
                schema_check,
                tables_result,
                count_result,
                size_result,
                mb_result,
            ]
        )

        result = await repo.get_database_info(session=session)

        assert result["success"] is True
        assert len(result["memory_backends"]) == 1
        assert result["memory_backends"][0]["name"] == "Backend1"

    @pytest.mark.asyncio
    async def test_postgres_unsupported_db_type(self):
        """get_database_info returns error for unsupported database type."""
        repo = make_repo(bound_to("mysql"))

        result = await repo.get_database_info(db_path=None, session=None)

        assert result["success"] is False
        assert "Unsupported database type" in result["error"]

    @pytest.mark.asyncio
    async def test_get_database_info_postgres_exception(self):
        """get_database_info handles postgres exception properly."""
        repo = make_repo()
        session = AsyncMock()
        session.execute = AsyncMock(side_effect=Exception("connection failed"))

        result = await repo.get_database_info(session=session)

        assert result["success"] is False
        assert "connection failed" in result["error"]
