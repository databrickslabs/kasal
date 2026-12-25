"""The pure rules behind database export/import and the database-info report."""

import pytest

from src.services.databricks.lakebase.backup_files import (
    VolumeLocation,
    backup_type,
    is_unsafe_backup_filename,
    postgres_backup_file,
    restore_mismatch,
    sqlite_backup_filename,
)
from src.services.databricks.lakebase.database_info import (
    LakebaseStatus,
    info_summary,
    lakebase_is_enabled,
    lakebase_status,
)


@pytest.mark.parametrize(
    ("filename", "kind"),
    [
        ("kasal_backup_1.db", "sqlite"),
        ("kasal_backup_1.json", "postgres_json"),
        ("kasal_backup_1.sql", "postgres_sql"),
        ("kasal_backup_1.tar", "unknown"),
    ],
)
def test_backup_type_follows_the_suffix(filename, kind):
    assert backup_type(filename) == kind


@pytest.mark.parametrize(
    ("db_type", "kind", "error"),
    [
        ("sqlite", "sqlite", None),
        (
            "sqlite",
            "postgres_sql",
            "Cannot restore postgres_sql backup to SQLite database",
        ),
        ("postgres", "postgres_json", None),
        ("postgres", "postgres_sql", None),
        ("postgres", "sqlite", "Cannot restore sqlite backup to PostgreSQL database"),
        ("postgres", "unknown", "Cannot restore unknown backup to PostgreSQL database"),
        # No rule for the type: the caller reports it as unsupported instead.
        ("mysql", "sqlite", None),
    ],
)
def test_restore_mismatch(db_type, kind, error):
    assert restore_mismatch(db_type, kind) == error


@pytest.mark.parametrize("name", ["../x.db", "a/b.db", "a\\b.db", "..db"])
def test_a_path_is_not_a_backup_filename(name):
    assert is_unsafe_backup_filename(name)


def test_a_bare_filename_is_safe():
    assert not is_unsafe_backup_filename("kasal_backup_20250101_000000.db")


def test_backup_file_names():
    assert sqlite_backup_filename("T") == "kasal_backup_T.db"
    assert postgres_backup_file("sqlite", "T") == ("kasal_backup_T.db", "sqlite")
    assert postgres_backup_file("native", "T") == ("kasal_backup_T.sql", "sql")


def test_volume_location_paths():
    location = VolumeLocation("c", "s", "v")
    assert location.dotted == "c.s.v"
    assert location.files_path == "/Volumes/c/s/v"
    assert (
        location.browse_url("https://example.com")
        == "https://example.com/explore/data/volumes/c/s/v"
    )


@pytest.mark.parametrize(
    ("config", "enabled"),
    [
        ({"enabled": True, "endpoint": "e", "migration_completed": True}, True),
        ({"enabled": True, "endpoint": "e", "database_type": "lakebase"}, True),
        ({"enabled": True, "endpoint": "e", "instance_status": "READY"}, True),
        # Configured but never migrated: the app still runs on the other DB.
        ({"enabled": True, "endpoint": "e"}, False),
        ({"enabled": True, "migration_completed": True}, False),
        ({"enabled": False, "endpoint": "e", "migration_completed": True}, False),
    ],
)
def test_lakebase_counts_as_enabled_only_once_migrated(config, enabled):
    assert lakebase_is_enabled(config) is enabled


def test_lakebase_status_of_an_empty_config_is_disabled():
    assert lakebase_status({}) == LakebaseStatus()


def test_lakebase_status_carries_instance_and_endpoint():
    status = lakebase_status(
        {
            "enabled": True,
            "endpoint": "ep",
            "instance_status": "READY",
            "instance_name": "inst",
        }
    )
    assert status == LakebaseStatus(enabled=True, instance="inst", endpoint="ep")


def test_info_summary_defaults_missing_fields():
    assert info_summary("postgres", {}) == {
        "success": True,
        "database_type": "postgres",
        "tables": {},
        "total_tables": 0,
        "memory_backends": [],
    }
