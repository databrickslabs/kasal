"""``check_lakebase_tables`` answers its table checks from the one listing.

It used to ask ``pg_tables`` again for ``alembic_version`` and once more for
each of nine Kasal tables. The listing it starts with already names every public
table, so the only further queries are the per-table row counts.
"""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest


def _make_service():
    with (
        patch("src.services.databricks.lakebase.service.LakebaseConnectionService"),
        patch("src.services.databricks.lakebase.service.LakebaseSchemaService"),
        patch("src.services.databricks.lakebase.service.LakebaseMigrationService"),
        patch("src.services.databricks.lakebase.service.LakebasePermissionService"),
        patch("src.services.databricks.lakebase.service.DatabaseConfigRepository"),
    ):
        from src.services.databricks.lakebase.service import LakebaseService

        return LakebaseService(session=MagicMock(), user_email="user@example.com")


def _result(rows=None, scalar=None):
    result = MagicMock()
    result.fetchall = MagicMock(return_value=rows or [])
    result.scalar = MagicMock(return_value=scalar)
    return result


class _Begin:
    def __init__(self, conn):
        self.conn = conn

    async def __aenter__(self):
        return self.conn

    async def __aexit__(self, *args):
        return False


@pytest.mark.asyncio
async def test_the_checks_come_from_the_listing_not_extra_queries():
    listing = [
        ("public", "agents"),
        ("public", "alembic_version"),
        ("other", "users"),
    ]
    conn = AsyncMock()
    conn.execute = AsyncMock(
        side_effect=[_result(rows=listing)] + [_result(scalar=3)] * len(listing)
    )
    svc = _make_service()
    svc.get_config = AsyncMock(return_value={"instance_name": "inst"})
    svc.get_instance = AsyncMock(
        return_value={"state": "READY", "read_write_dns": "lb.example.com"}
    )
    svc.connection_service.get_username = AsyncMock(return_value="user@example.com")
    svc.connection_service.generate_credentials = AsyncMock(
        return_value=MagicMock(token="tok")
    )
    engine = MagicMock(begin=MagicMock(return_value=_Begin(conn)), dispose=AsyncMock())
    svc.connection_service.create_lakebase_engine_async = AsyncMock(return_value=engine)

    with patch("src.services.databricks.lakebase.service.LAKEBASE_AVAILABLE", True):
        result = await svc.check_lakebase_tables()

    assert result["success"] is True
    assert result["has_alembic_version"] is True
    # Only public tables count: "users" lives in another schema.
    assert result["kasal_tables_found"] == ["agents"]
    assert "users" in result["kasal_tables_missing"]
    # One listing, then one row count per table; nothing else.
    assert conn.execute.await_count == 1 + len(listing)
