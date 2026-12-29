"""DatabaseBackupRepository: restoring a PostgreSQL backup from SQL and JSON files."""

import json
from unittest.mock import AsyncMock, MagicMock

import pytest

from .support import make_repo


class TestRestorePostgresBackup:

    @pytest.mark.asyncio
    async def test_restore_postgres_sql_format(self):
        """restore_postgres_backup restores from .sql format."""
        repo = make_repo()

        sql_content = (
            "-- Backup created by Kasal\n"
            "INSERT INTO agents (id, name) VALUES (1, 'TestAgent');\n"
            "INSERT INTO tasks (id, desc) VALUES (1, 'Task 1');\n"
        )

        repo.volume_repo.download_file_from_volume = AsyncMock(
            return_value={"success": True, "content": sql_content.encode("utf-8")}
        )

        session = AsyncMock()
        session.execute = AsyncMock(return_value=MagicMock())
        session.commit = AsyncMock()

        result = await repo.restore_postgres_backup(
            "cat", "sch", "vol", "backup.sql", session=session
        )

        assert result["success"] is True
        assert result["database_type"] == "postgres"

    @pytest.mark.asyncio
    async def test_restore_postgres_sql_skips_empty_lines_and_comments(self):
        """restore_postgres_backup skips blank lines and SQL comments."""
        repo = make_repo()

        sql_content = (
            "-- Header comment\n"
            "\n"
            "-- Another comment\n"
            "INSERT INTO agents (id) VALUES (1);\n"
            "\n"
            "-- Tail comment\n"
        )

        repo.volume_repo.download_file_from_volume = AsyncMock(
            return_value={"success": True, "content": sql_content.encode("utf-8")}
        )

        session = AsyncMock()
        session.execute = AsyncMock(return_value=MagicMock())
        session.commit = AsyncMock()

        result = await repo.restore_postgres_backup(
            "cat", "sch", "vol", "backup.sql", session=session
        )

        assert result["success"] is True

    @pytest.mark.asyncio
    async def test_restore_postgres_sql_statement_error_rolls_back(self):
        """A failed statement rolls the restore back and says so.

        It used to log and carry on, reporting success — but PostgreSQL aborts
        the transaction at the first failure, so nothing after it was restored.
        """
        repo = make_repo()

        sql_content = (
            "INSERT INTO agents (id) VALUES (1);\n"
            "INSERT INTO invalid_table (x) VALUES (1);\n"
        )

        repo.volume_repo.download_file_from_volume = AsyncMock(
            return_value={"success": True, "content": sql_content.encode("utf-8")}
        )

        session = AsyncMock()
        session.execute = AsyncMock(
            side_effect=[MagicMock(), Exception("table not found")]
        )
        session.commit = AsyncMock()
        session.rollback = AsyncMock()

        result = await repo.restore_postgres_backup(
            "cat", "sch", "vol", "backup.sql", session=session
        )

        assert result["success"] is False
        assert "statement 2" in result["error"]
        session.rollback.assert_awaited_once()
        session.commit.assert_not_called()

    @pytest.mark.asyncio
    async def test_restore_postgres_json_format(self):
        """restore_postgres_backup restores from .json format."""
        repo = make_repo()

        backup_data = {
            "database_type": "postgres",
            "tables": {
                "agents": [
                    {"id": 1, "name": "Agent1"},
                    {"id": 2, "name": "Agent2"},
                ]
            },
        }

        repo.volume_repo.download_file_from_volume = AsyncMock(
            return_value={
                "success": True,
                "content": json.dumps(backup_data).encode("utf-8"),
            }
        )

        session = AsyncMock()
        session.execute = AsyncMock(return_value=MagicMock())
        session.commit = AsyncMock()

        result = await repo.restore_postgres_backup(
            "cat", "sch", "vol", "backup.json", session=session
        )

        assert result["success"] is True
        assert result["database_type"] == "postgres"

    @pytest.mark.asyncio
    async def test_restore_postgres_json_wrong_database_type(self):
        """restore_postgres_backup returns error for non-postgres JSON backup."""
        repo = make_repo()

        backup_data = {"database_type": "sqlite", "tables": {}}

        repo.volume_repo.download_file_from_volume = AsyncMock(
            return_value={
                "success": True,
                "content": json.dumps(backup_data).encode("utf-8"),
            }
        )

        session = AsyncMock()

        result = await repo.restore_postgres_backup(
            "cat", "sch", "vol", "backup.json", session=session
        )

        assert result["success"] is False
        assert "not a PostgreSQL backup" in result["error"]

    @pytest.mark.asyncio
    async def test_restore_postgres_download_failure(self):
        """restore_postgres_backup returns error when download fails."""
        repo = make_repo()

        repo.volume_repo.download_file_from_volume = AsyncMock(
            return_value={"success": False, "error": "Volume not found"}
        )

        session = AsyncMock()
        result = await repo.restore_postgres_backup(
            "cat", "sch", "vol", "backup.sql", session=session
        )

        assert result["success"] is False

    @pytest.mark.asyncio
    async def test_restore_postgres_exception_returns_error(self):
        """restore_postgres_backup handles unexpected exceptions."""
        repo = make_repo()

        repo.volume_repo.download_file_from_volume = AsyncMock(
            side_effect=Exception("Network timeout")
        )

        session = AsyncMock()
        session.rollback = AsyncMock()

        result = await repo.restore_postgres_backup(
            "cat", "sch", "vol", "backup.sql", session=session
        )

        assert result["success"] is False
        assert "Network timeout" in result["error"]

    @pytest.mark.asyncio
    async def test_restore_postgres_uses_stored_session(self):
        """restore_postgres_backup uses stored session when none provided."""
        stored_session = AsyncMock()
        repo = make_repo(session=stored_session)

        sql_content = "INSERT INTO agents (id) VALUES (1);\n"

        repo.volume_repo.download_file_from_volume = AsyncMock(
            return_value={"success": True, "content": sql_content.encode("utf-8")}
        )
        stored_session.execute = AsyncMock(return_value=MagicMock())
        stored_session.commit = AsyncMock()

        result = await repo.restore_postgres_backup("cat", "sch", "vol", "backup.sql")

        assert result["success"] is True


@pytest.mark.asyncio
async def test_restore_postgres_json_sends_a_table_in_one_executemany():
    """All rows of one table go in ONE executemany, not one round trip per row."""
    repo = make_repo()
    backup_data = {
        "database_type": "postgres",
        "tables": {
            "agents": [
                {"id": 1, "name": "Agent1"},
                {"id": 2, "name": "Agent2"},
                {"id": 3, "name": "Agent3"},
            ]
        },
    }
    repo.volume_repo.download_file_from_volume = AsyncMock(
        return_value={
            "success": True,
            "content": json.dumps(backup_data).encode("utf-8"),
        }
    )
    session = AsyncMock()
    session.execute = AsyncMock(return_value=MagicMock())
    session.commit = AsyncMock()

    result = await repo.restore_postgres_backup(
        "cat", "sch", "vol", "backup.json", session=session
    )

    assert result["success"] is True
    # One TRUNCATE, then one INSERT carrying all three rows.
    assert session.execute.await_count == 2
    insert_params = session.execute.await_args_list[1].args[1]
    assert insert_params == [
        {"id": 1, "name": "Agent1"},
        {"id": 2, "name": "Agent2"},
        {"id": 3, "name": "Agent3"},
    ]
