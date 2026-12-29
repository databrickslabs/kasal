"""Concerns behind ``DatabaseBackupRepository``.

The class stays in ``src.repositories.database_backup_repository``, the path that
callers and tests import and patch. These modules hold the work it delegates:
the SQL dump, the SQLite export, the SQLite and PostgreSQL restores, and the
database info readers. ``stored_backups`` holds the methods it inherits for the
backup files already in a volume. None of them opens or commits a session.
"""
