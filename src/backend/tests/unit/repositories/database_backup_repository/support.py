"""Repository builders for the DatabaseBackupRepository backup and restore tests."""

import os
import sqlite3
import tempfile
from unittest.mock import AsyncMock, MagicMock, patch

from src.repositories.database_backup_repository import DatabaseBackupRepository


def bound_to(dialect):
    """A session whose bind reports ``dialect`` (the database type's source)."""
    session = MagicMock()
    session.get_bind.return_value.dialect.name = dialect
    return session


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


def sqlite_file_bytes(*statements):
    """The bytes of a fresh SQLite database file after running ``statements``."""
    with tempfile.NamedTemporaryFile(suffix=".db", delete=False) as f:
        path = f.name
    conn = sqlite3.connect(path)
    for statement in statements:
        conn.execute(statement)
    conn.commit()
    conn.close()

    with open(path, "rb") as f:
        content = f.read()
    os.unlink(path)
    return content
