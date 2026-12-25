"""``get_database_info`` reads a SQLite file off the event loop.

The SQLite reader opens the file with ``sqlite3`` and runs one COUNT per table:
blocking I/O. Run on the loop, it stalls every request the server is handling
for as long as the file takes to scan.
"""

import os
import tempfile
import threading
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.repositories.database_backup_repository import DatabaseBackupRepository


def _repo() -> DatabaseBackupRepository:
    with patch(
        "src.repositories.database_backup_repository.DatabricksVolumeRepository",
        return_value=MagicMock(),
    ):
        return DatabaseBackupRepository(AsyncMock(), None)


@pytest.mark.asyncio
async def test_the_sqlite_info_is_read_in_a_worker_thread():
    threads = []

    def fake_info(path):
        threads.append(threading.current_thread())
        return {"success": True, "tables": {}}

    with tempfile.NamedTemporaryFile(suffix=".db", delete=False) as f:
        db_path = f.name
    try:
        with patch(
            "src.repositories.database_backup_repository.sqlite_database_info",
            side_effect=fake_info,
        ):
            result = await _repo().get_database_info(db_path=db_path)
    finally:
        os.unlink(db_path)

    assert result == {"success": True, "tables": {}}
    assert threads and threads[0] is not threading.main_thread()
