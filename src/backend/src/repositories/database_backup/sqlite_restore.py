"""SQLite backup -> live SQLite database, table by table.

The live database is updated in place (rows replaced table by table), never
swapped for the backup file, so open connections keep working. The users table
keeps the current system admin's UUID, so a restore cannot lock the admin out.
"""

import sqlite3
from typing import Dict, List, Mapping, Optional, Sequence

from src.core.logger import LoggerManager
from src.repositories.database_backup.common import sqlite_column_names, sqlite_insert
from src.utils.sql_compose import SQL, Identifier
from src.utils.sql_identifiers import validate_identifier

logger = LoggerManager.get_instance().system

#: Tables never copied from a backup (the migration version of the source).
SKIP_TABLES = frozenset({"alembic_version"})


def validate_sqlite_file(path: str) -> None:
    """Raise ``sqlite3.Error`` unless ``path`` opens as a SQLite database."""
    conn = sqlite3.connect(path)
    try:
        cursor = conn.cursor()
        cursor.execute("SELECT name FROM sqlite_master WHERE type='table' LIMIT 1")
        cursor.fetchone()
    finally:
        conn.close()


def read_system_admin(target_path: str) -> Optional[Dict[str, object]]:
    """The current system admin's ``id``/``email``/``username``, or None.

    Raises ``sqlite3.Error`` when the database cannot be read.
    """
    conn = sqlite3.connect(target_path)
    try:
        cursor = conn.cursor()
        cursor.execute("""
            SELECT id, email, username, is_system_admin
            FROM users
            WHERE is_system_admin = 1
            LIMIT 1
        """)
        result = cursor.fetchone()
    finally:
        conn.close()

    if not result:
        return None
    admin_info: Dict[str, object] = {
        "id": result[0],
        "email": result[1],
        "username": result[2],
        "is_system_admin": result[3],
    }
    logger.info(
        "[IMPORT] Found current admin: %s with UUID: %s",
        admin_info["email"],
        admin_info["id"],
    )
    return admin_info


def _rows_keeping_admin_uuid(
    rows: Sequence[Sequence[object]],
    column_names: List[str],
    admin_info: Mapping[str, object],
) -> List[List[object]]:
    """``rows`` with the current admin's UUID (and system-admin flag) swapped in."""
    admin_email = admin_info["email"]
    admin_uuid = admin_info["id"]
    email_idx = column_names.index("email")
    prepared_rows: List[List[object]] = []

    for row in rows:
        row_list = list(row)
        # If this is the admin user, replace their UUID
        if row_list[email_idx] == admin_email:
            id_idx = column_names.index("id")
            old_uuid = row_list[id_idx]
            row_list[id_idx] = admin_uuid

            # Ensure is_system_admin is set to 1
            if "is_system_admin" in column_names:
                row_list[column_names.index("is_system_admin")] = 1

            logger.info(
                "[IMPORT]   Preserving admin UUID: %s -> %s for %s",
                old_uuid,
                admin_uuid,
                admin_email,
            )
        prepared_rows.append(row_list)
    return prepared_rows


def copy_backup_table(
    backup_cursor: sqlite3.Cursor,
    target_cursor: sqlite3.Cursor,
    table_name: str,
    current_admin_info: Optional[Mapping[str, object]],
) -> None:
    """Replace ``table_name`` in the target with the backup's rows.

    Raises on failure; the caller logs it and goes on with the next table.
    """
    # Validate table name from backup file (untrusted source),
    # then quote it: a table name cannot be a bound parameter.
    validate_identifier(table_name, "table name")
    table_sql = Identifier(table_name, quote=True)

    # Get column names from backup table
    backup_cursor.execute(
        SQL("PRAGMA table_info({t})").format(t=table_sql).render("sqlite")
    )
    column_names = sqlite_column_names(backup_cursor.fetchall())

    # Clear existing data in target table
    target_cursor.execute(SQL("DELETE FROM {t}").format(t=table_sql).render("sqlite"))
    logger.info("[IMPORT]   Cleared %s table", table_name)

    # Get all data from backup table
    backup_cursor.execute(SQL("SELECT * FROM {t}").format(t=table_sql).render("sqlite"))
    rows = backup_cursor.fetchall()

    if not rows:
        logger.info("[IMPORT]   Table %s is empty", table_name)
        return

    insert_sql = sqlite_insert(table_name, column_names)
    if table_name == "users" and current_admin_info:
        logger.info("[IMPORT]   Processing users table with admin UUID preservation")
        rows_to_insert: Sequence[Sequence[object]] = _rows_keeping_admin_uuid(
            rows, column_names, current_admin_info
        )
    else:
        rows_to_insert = rows
    target_cursor.executemany(insert_sql, rows_to_insert)
    logger.info("[IMPORT]   Imported %d rows into %s", len(rows), table_name)


def backup_table_names(backup_cursor: sqlite3.Cursor) -> List[str]:
    """User tables in the backup file, in the order SQLite lists them."""
    backup_cursor.execute(
        "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'"
    )
    return [row[0] for row in backup_cursor.fetchall()]
