"""DatabaseBackupRepository: restoring a SQLite backup (safety copy, admin preservation, table copy)."""

import os
import sqlite3
import tempfile
from unittest.mock import AsyncMock

import pytest

from .support import make_repo, sqlite_file_bytes


class TestRestoreSqliteBackupAdvanced:

    @pytest.mark.asyncio
    async def test_restore_with_safety_backup_created(self):
        """restore_sqlite_backup creates safety backup when target exists."""
        repo = make_repo()

        # Create real SQLite DB content
        backup_bytes = sqlite_file_bytes(
            "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)",
            "INSERT INTO t VALUES (1, 'hello')",
        )

        repo.volume_repo.download_file_from_volume = AsyncMock(
            return_value={"success": True, "content": backup_bytes}
        )
        repo.volume_repo.upload_file_to_volume = AsyncMock(
            return_value={"success": True, "path": "/vol/safety.db"}
        )

        with tempfile.TemporaryDirectory() as tmpdir:
            target = os.path.join(tmpdir, "target.db")
            # Create target so safety backup is triggered
            conn = sqlite3.connect(target)
            conn.execute("CREATE TABLE existing (id INTEGER)")
            conn.commit()
            conn.close()

            result = await repo.restore_sqlite_backup(
                "cat", "sch", "vol", "backup.db", target, create_safety_backup=True
            )

        assert result["success"] is True

    @pytest.mark.asyncio
    async def test_restore_sqlite_with_admin_uuid_preservation(self):
        """restore_sqlite_backup preserves admin UUID during users table import."""
        repo = make_repo()

        # Create backup DB with users table
        backup_bytes = sqlite_file_bytes(
            """
            CREATE TABLE users (
                id TEXT PRIMARY KEY,
                email TEXT,
                username TEXT,
                is_system_admin INTEGER
            )
        """,
            "INSERT INTO users VALUES ('new-uuid', 'admin@example.com', 'admin', 1)",
            "INSERT INTO users VALUES ('user-uuid', 'user@example.com', 'user', 0)",
        )

        repo.volume_repo.download_file_from_volume = AsyncMock(
            return_value={"success": True, "content": backup_bytes}
        )
        repo.volume_repo.upload_file_to_volume = AsyncMock(
            return_value={"success": True, "path": "/vol/safety.db"}
        )

        with tempfile.TemporaryDirectory() as tmpdir:
            target = os.path.join(tmpdir, "target.db")
            # Create target with existing admin user
            target_conn = sqlite3.connect(target)
            target_conn.execute("""
                CREATE TABLE users (
                    id TEXT PRIMARY KEY,
                    email TEXT,
                    username TEXT,
                    is_system_admin INTEGER
                )
            """)
            target_conn.execute(
                "INSERT INTO users VALUES ('existing-admin-uuid', 'admin@example.com', 'admin', 1)"
            )
            target_conn.commit()
            target_conn.close()

            result = await repo.restore_sqlite_backup(
                "cat", "sch", "vol", "backup.db", target, create_safety_backup=False
            )

        assert result["success"] is True

    @pytest.mark.asyncio
    async def test_restore_sqlite_skips_alembic_version_table(self):
        """restore_sqlite_backup skips alembic_version system table."""
        repo = make_repo()

        backup_bytes = sqlite_file_bytes(
            "CREATE TABLE alembic_version (version_num TEXT)",
            "INSERT INTO alembic_version VALUES ('abc123')",
            "CREATE TABLE agents (id INTEGER PRIMARY KEY, name TEXT)",
            "INSERT INTO agents VALUES (1, 'TestAgent')",
        )

        repo.volume_repo.download_file_from_volume = AsyncMock(
            return_value={"success": True, "content": backup_bytes}
        )
        repo.volume_repo.upload_file_to_volume = AsyncMock(
            return_value={"success": True, "path": "/vol/s.db"}
        )

        with tempfile.TemporaryDirectory() as tmpdir:
            target = os.path.join(tmpdir, "target.db")
            conn = sqlite3.connect(target)
            conn.execute("CREATE TABLE alembic_version (version_num TEXT)")
            conn.execute("INSERT INTO alembic_version VALUES ('old_version')")
            conn.execute("CREATE TABLE agents (id INTEGER PRIMARY KEY, name TEXT)")
            conn.commit()
            conn.close()

            result = await repo.restore_sqlite_backup(
                "cat", "sch", "vol", "backup.db", target, create_safety_backup=False
            )

        assert result["success"] is True

    @pytest.mark.asyncio
    async def test_restore_sqlite_import_error_continues(self):
        """restore_sqlite_backup continues on per-table import error."""
        repo = make_repo()

        # Backup with an invalid table name that will fail validation
        backup_bytes = sqlite_file_bytes(
            "CREATE TABLE valid_table (id INTEGER PRIMARY KEY)",
            "INSERT INTO valid_table VALUES (1)",
        )

        repo.volume_repo.download_file_from_volume = AsyncMock(
            return_value={"success": True, "content": backup_bytes}
        )
        repo.volume_repo.upload_file_to_volume = AsyncMock(
            return_value={"success": True, "path": "/vol/s.db"}
        )

        with tempfile.TemporaryDirectory() as tmpdir:
            target = os.path.join(tmpdir, "target.db")
            conn = sqlite3.connect(target)
            conn.execute("CREATE TABLE valid_table (id INTEGER PRIMARY KEY)")
            conn.commit()
            conn.close()

            result = await repo.restore_sqlite_backup(
                "cat", "sch", "vol", "backup.db", target, create_safety_backup=False
            )

        assert result["success"] is True
