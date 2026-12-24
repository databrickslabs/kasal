"""The PostgreSQL dump reads the catalogue once for every table."""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.repositories.database_backup_repository import DatabaseBackupRepository


def make_repo(session=None, user_token=None):
    if session is None:
        session = AsyncMock()
    with patch(
        "src.repositories.database_backup_repository.DatabricksVolumeRepository"
    ) as mock_vr:
        mock_vr.return_value = MagicMock()
        repo = DatabaseBackupRepository(session, user_token)
    repo.volume_repo = MagicMock()
    repo.session = session
    return repo


class TestPublicColumnsReadOnce:
    """The dump reads every table's columns in ONE catalogue query, not one per table."""

    @pytest.mark.asyncio
    async def test_dump_reads_the_catalogue_once_for_all_tables(self):
        repo = make_repo()
        session = AsyncMock()

        tables_result = MagicMock()
        tables_result.fetchall.return_value = [("crews",), ("agents",)]
        columns_result = MagicMock()
        columns_result.fetchall.return_value = [
            ("crews", "id", "integer", "NO"),
            ("agents", "id", "integer", "NO"),
            ("agents", "name", "character varying", "YES"),
        ]
        no_rows = MagicMock()
        no_rows.fetchall.return_value = []
        session.execute = AsyncMock(
            side_effect=[tables_result, columns_result, no_rows, no_rows]
        )
        repo.volume_repo.upload_file_to_volume = AsyncMock(
            return_value={"success": True, "path": "/vol/b.sql"}
        )

        result = await repo.create_postgres_backup(
            "cat", "sch", "vol", "b.sql", session=session
        )

        assert result["success"] is True
        statements = [str(c.args[0]) for c in session.execute.await_args_list]
        catalogue_reads = [s for s in statements if "information_schema.columns" in s]
        assert len(catalogue_reads) == 1
        # tables, the one catalogue read, then one data read per table.
        assert session.execute.await_count == 4
