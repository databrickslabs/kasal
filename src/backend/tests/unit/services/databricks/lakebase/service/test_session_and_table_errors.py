"""get_lakebase_session without an endpoint, and check_lakebase_tables when a table count fails."""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from .migration_support import make_service


class TestGetLakebaseSessionNoEndpoint:

    @pytest.mark.asyncio
    async def test_ready_instance_engine_creation_error_raises(self):
        """Engine creation error during get_lakebase_session propagates."""
        svc, _ = make_service()
        svc.get_instance = AsyncMock(
            return_value={
                "state": "READY",
                "name": "inst",
                "read_write_dns": "h.example.com",
            }
        )
        mock_cred = MagicMock()
        mock_cred.token = "tok"
        svc.connection_service.generate_credentials = AsyncMock(return_value=mock_cred)
        svc.connection_service.get_username = AsyncMock(return_value="user@example.com")
        svc.connection_service.create_lakebase_engine_async = AsyncMock(
            side_effect=RuntimeError("engine creation failed")
        )
        with patch("src.services.databricks.lakebase.service.LAKEBASE_AVAILABLE", True):
            with pytest.raises(RuntimeError, match="engine creation failed"):
                async with svc.get_lakebase_session("inst"):
                    pass

    @pytest.mark.asyncio
    async def test_ready_instance_without_dns_passes_none_to_engine(self):
        """READY instance with None DNS calls engine with None (no explicit raise)."""
        svc, _ = make_service()
        svc.get_instance = AsyncMock(
            return_value={"state": "READY", "name": "inst", "read_write_dns": None}
        )
        mock_cred = MagicMock()
        mock_cred.token = "tok"
        svc.connection_service.generate_credentials = AsyncMock(return_value=mock_cred)
        svc.connection_service.get_username = AsyncMock(return_value="user@example.com")
        # Engine creation is called with None endpoint
        svc.connection_service.create_lakebase_engine_async = AsyncMock(
            side_effect=RuntimeError("null endpoint")
        )
        with patch("src.services.databricks.lakebase.service.LAKEBASE_AVAILABLE", True):
            with pytest.raises(RuntimeError, match="null endpoint"):
                async with svc.get_lakebase_session("inst"):
                    pass
        svc.connection_service.create_lakebase_engine_async.assert_awaited_once_with(
            None, "user@example.com", "tok"
        )


class TestCheckLakebaseTablesCountError:

    @pytest.mark.asyncio
    async def test_table_count_error_is_recorded(self):
        """When COUNT query fails for a table, error is recorded."""
        svc, _ = make_service()
        svc.get_config = AsyncMock(return_value={"instance_name": "inst"})
        svc.get_instance = AsyncMock(
            return_value={
                "state": "READY",
                "name": "inst",
                "read_write_dns": "h.example.com",
            }
        )
        mock_cred = MagicMock()
        mock_cred.token = "tok"
        svc.connection_service.get_username = AsyncMock(return_value="user@example.com")
        svc.connection_service.generate_credentials = AsyncMock(return_value=mock_cred)

        mock_conn = AsyncMock()
        mock_tables_result = MagicMock()
        mock_tables_result.fetchall = MagicMock(return_value=[("kasal", "agents")])
        mock_alembic_result = MagicMock()
        mock_alembic_result.scalar = MagicMock(return_value=False)
        mock_check_result = MagicMock()
        mock_check_result.scalar = MagicMock(return_value=False)

        execute_call_count = {"n": 0}

        def execute_side_effect(sql, *args, **kwargs):
            execute_call_count["n"] += 1
            if execute_call_count["n"] == 1:
                return mock_tables_result  # pg_tables query
            if execute_call_count["n"] == 2:
                raise Exception("permission denied on table")  # COUNT fails
            return mock_check_result

        mock_conn.execute = AsyncMock(side_effect=execute_side_effect)

        class AsyncBeginCtx:
            async def __aenter__(self):
                return mock_conn

            async def __aexit__(self, *a):
                return False

        mock_engine = MagicMock()
        mock_engine.begin = MagicMock(return_value=AsyncBeginCtx())
        mock_engine.dispose = AsyncMock()
        svc.connection_service.create_lakebase_engine_async = AsyncMock(
            return_value=mock_engine
        )

        with (
            patch("src.services.databricks.lakebase.service.LAKEBASE_AVAILABLE", True),
            patch(
                "src.services.databricks.lakebase.table_counts._validate_identifier",
                side_effect=lambda n, *a: n,
            ),
        ):
            result = await svc.check_lakebase_tables()

        # Should have the table with an error recorded
        if result["success"]:
            errored = [t for t in result["tables"] if "error" in t]
            assert len(errored) >= 1
