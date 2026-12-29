"""LakebaseService.get_lakebase_session and check_lakebase_tables."""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from .instance_support import make_service


class TestGetLakebaseSession:

    @pytest.mark.asyncio
    async def test_not_available_raises(self):
        svc = make_service()
        with patch(
            "src.services.databricks.lakebase.service.LAKEBASE_AVAILABLE", False
        ):
            with pytest.raises(NotImplementedError):
                async with svc.get_lakebase_session("inst"):
                    pass

    @pytest.mark.asyncio
    async def test_instance_not_ready_raises(self):
        svc = make_service()
        svc.get_instance = AsyncMock(return_value={"state": "CREATING", "name": "inst"})
        with patch("src.services.databricks.lakebase.service.LAKEBASE_AVAILABLE", True):
            with pytest.raises(ValueError, match="not ready"):
                async with svc.get_lakebase_session("inst"):
                    pass

    @pytest.mark.asyncio
    async def test_instance_not_found_raises(self):
        svc = make_service()
        svc.get_instance = AsyncMock(
            return_value={"state": "NOT_FOUND", "name": "inst"}
        )
        with patch("src.services.databricks.lakebase.service.LAKEBASE_AVAILABLE", True):
            with pytest.raises(ValueError):
                async with svc.get_lakebase_session("inst"):
                    pass

    @pytest.mark.asyncio
    async def test_ready_instance_creates_session(self):
        """READY instance creates engine and session."""
        svc = make_service()
        svc.get_instance = AsyncMock(
            return_value={
                "state": "READY",
                "name": "inst",
                "read_write_dns": "host.example.com",
            }
        )

        mock_cred = MagicMock()
        mock_cred.token = "tok123"
        svc.connection_service.generate_credentials = AsyncMock(return_value=mock_cred)
        svc.connection_service.get_username = AsyncMock(return_value="user@example.com")

        mock_engine = AsyncMock()
        mock_engine.dispose = AsyncMock()
        svc.connection_service.create_lakebase_engine_async = AsyncMock(
            return_value=mock_engine
        )

        mock_session = AsyncMock()
        mock_session.__aenter__ = AsyncMock(return_value=mock_session)
        mock_session.__aexit__ = AsyncMock(return_value=False)

        with (
            patch("src.services.databricks.lakebase.service.LAKEBASE_AVAILABLE", True),
            patch(
                "src.services.databricks.lakebase.service.AsyncSession",
                return_value=mock_session,
            ),
        ):
            async with svc.get_lakebase_session("inst") as session:
                assert session is mock_session

    @pytest.mark.asyncio
    async def test_available_state_also_accepted(self):
        """AVAILABLE state (autoscaling) is also accepted as ready."""
        svc = make_service()
        svc.get_instance = AsyncMock(
            return_value={
                "state": "AVAILABLE",
                "name": "inst",
                "read_write_dns": "host.example.com",
            }
        )

        mock_cred = MagicMock()
        mock_cred.token = "tok123"
        svc.connection_service.generate_credentials = AsyncMock(return_value=mock_cred)
        svc.connection_service.get_username = AsyncMock(return_value="user@example.com")

        mock_engine = AsyncMock()
        mock_engine.dispose = AsyncMock()
        svc.connection_service.create_lakebase_engine_async = AsyncMock(
            return_value=mock_engine
        )

        mock_session = AsyncMock()
        mock_session.__aenter__ = AsyncMock(return_value=mock_session)
        mock_session.__aexit__ = AsyncMock(return_value=False)

        with (
            patch("src.services.databricks.lakebase.service.LAKEBASE_AVAILABLE", True),
            patch(
                "src.services.databricks.lakebase.service.AsyncSession",
                return_value=mock_session,
            ),
        ):
            async with svc.get_lakebase_session("inst") as session:
                assert session is mock_session


class TestCheckLakebaseTables:

    @pytest.mark.asyncio
    async def test_not_available_returns_failure(self):
        svc = make_service()
        with patch(
            "src.services.databricks.lakebase.service.LAKEBASE_AVAILABLE", False
        ):
            result = await svc.check_lakebase_tables()
        assert result["success"] is False

    @pytest.mark.asyncio
    async def test_instance_not_found_returns_failure(self):
        svc = make_service()
        svc.get_config = AsyncMock(return_value={"instance_name": "inst"})
        svc.get_instance = AsyncMock(return_value={"state": "NOT_FOUND"})
        with patch("src.services.databricks.lakebase.service.LAKEBASE_AVAILABLE", True):
            result = await svc.check_lakebase_tables()
        assert result["success"] is False
        assert "not found" in result["error"].lower()

    @pytest.mark.asyncio
    async def test_no_endpoint_returns_failure(self):
        svc = make_service()
        svc.get_config = AsyncMock(return_value={"instance_name": "inst"})
        svc.get_instance = AsyncMock(
            return_value={"state": "READY", "name": "inst", "read_write_dns": None}
        )
        with patch("src.services.databricks.lakebase.service.LAKEBASE_AVAILABLE", True):
            result = await svc.check_lakebase_tables()
        assert result["success"] is False
        assert "endpoint" in result["error"].lower()

    @pytest.mark.asyncio
    async def test_successful_table_check(self):
        """Happy path: connects, queries tables, returns success."""
        svc = make_service()
        svc.get_config = AsyncMock(return_value={"instance_name": "inst"})
        svc.get_instance = AsyncMock(
            return_value={
                "state": "READY",
                "name": "inst",
                "read_write_dns": "host.example.com",
            }
        )

        mock_cred = MagicMock()
        mock_cred.token = "tok"
        svc.connection_service.get_username = AsyncMock(return_value="user@example.com")
        svc.connection_service.generate_credentials = AsyncMock(return_value=mock_cred)

        # Build a mock engine with a connection that returns table rows
        mock_conn = AsyncMock()
        mock_tables_result = MagicMock()
        mock_tables_result.fetchall = MagicMock(
            return_value=[("kasal", "agents"), ("public", "alembic_version")]
        )
        mock_count_result = MagicMock()
        mock_count_result.scalar = MagicMock(return_value=5)
        mock_alembic_result = MagicMock()
        mock_alembic_result.scalar = MagicMock(return_value=True)
        mock_check_result = MagicMock()
        mock_check_result.scalar = MagicMock(return_value=False)

        execute_results = [
            mock_tables_result,  # pg_tables query
            mock_count_result,  # COUNT for agents
            mock_count_result,  # COUNT for alembic_version
            mock_alembic_result,  # EXISTS alembic
            mock_check_result,  # kasal table checks (multiple)
            mock_check_result,
            mock_check_result,
            mock_check_result,
            mock_check_result,
            mock_check_result,
            mock_check_result,
            mock_check_result,
            mock_check_result,
        ]
        mock_conn.execute = AsyncMock(
            side_effect=execute_results + [mock_check_result] * 20
        )

        class AsyncBeginCtx:
            async def __aenter__(self):
                return mock_conn

            async def __aexit__(self, *args):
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
        assert result["success"] is True

    @pytest.mark.asyncio
    async def test_exception_returns_failure_dict(self):
        """Exception in check returns success=False with error message."""
        svc = make_service()
        svc.get_config = AsyncMock(side_effect=RuntimeError("db down"))
        with patch("src.services.databricks.lakebase.service.LAKEBASE_AVAILABLE", True):
            result = await svc.check_lakebase_tables()
        assert result["success"] is False
        assert "db down" in result["error"]
