"""FlowRunnerService's held database session: yield, errors and closed-connection soft completion."""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from src.services.flow_builder.flow_runner_service import FlowRunnerService


def _closed_conn_session_gen():
    """Async generator mimicking get_smart_db_session: yields a session, then
    raises a 'connection is closed' error on commit-time cleanup."""

    async def _gen():
        yield MagicMock(name="held_session")
        raise RuntimeError(
            "cannot call Transaction.commit(): the underlying connection is closed"
        )

    return _gen()


class TestSmartDbSession:
    """Tests for _smart_db_session async context manager wrapper."""

    @pytest.mark.asyncio
    async def test_smart_db_session_yields_session(self):
        """Test that _smart_db_session yields a session and cleans up."""
        mock_session = MagicMock(spec=AsyncSession)

        async def fake_get_smart():
            yield mock_session

        with patch(
            "src.services.flow_builder.flow_runner_service.get_smart_db_session",
            fake_get_smart,
        ):
            from src.services.flow_builder.flow_runner_service import _smart_db_session

            async with _smart_db_session() as session:
                assert session is mock_session

    @pytest.mark.asyncio
    async def test_smart_db_session_propagates_exception(self):
        """Test that exceptions inside _smart_db_session propagate correctly."""
        mock_session = MagicMock(spec=AsyncSession)

        async def fake_get_smart():
            yield mock_session

        with patch(
            "src.services.flow_builder.flow_runner_service.get_smart_db_session",
            fake_get_smart,
        ):
            from src.services.flow_builder.flow_runner_service import _smart_db_session

            with pytest.raises(ValueError, match="test error"):
                async with _smart_db_session():
                    raise ValueError("test error")

    @pytest.mark.asyncio
    async def test_safe_session_uses_smart_db(self):
        """Test that _safe_session delegates to _smart_db_session."""
        mock_session = MagicMock(spec=AsyncSession)

        async def fake_get_smart():
            yield mock_session

        with patch(
            "src.services.flow_builder.flow_runner_service.get_smart_db_session",
            fake_get_smart,
        ):
            with patch(
                "src.services.flow_builder.flow_runner_service.FlowExecutionService"
            ):
                with patch(
                    "src.services.flow_builder.flow_runner_service.FlowRepository"
                ):
                    service = FlowRunnerService(MagicMock())
                    async with service._safe_session() as session:
                        assert session is mock_session


@pytest.mark.asyncio
async def test_smart_db_session_soft_completes_on_closed_connection():
    from src.services.flow_builder import flow_runner_service as frs

    with (
        patch.object(frs, "get_smart_db_session", side_effect=_closed_conn_session_gen),
        patch(
            "src.db.lakebase_session._is_disposed_connection_error", return_value=True
        ),
        patch("src.db.lakebase_session._is_crew_thread", return_value=False),
        patch(
            "src.db.lakebase_session.dispose_lakebase_factory", new=AsyncMock()
        ) as disp,
    ):
        # Body succeeds; the exit-commit hits the closed connection → soft-complete
        # (no raise) because soft_complete_on_closed=True.
        async with frs._smart_db_session(soft_complete_on_closed=True) as session:
            assert session is not None
        disp.assert_awaited_once()  # dead factory disposed so next acquire reconnects


@pytest.mark.asyncio
async def test_smart_db_session_propagates_closed_connection_without_soft_flag():
    from src.services.flow_builder import flow_runner_service as frs

    with (
        patch.object(frs, "get_smart_db_session", side_effect=_closed_conn_session_gen),
        patch(
            "src.db.lakebase_session._is_disposed_connection_error", return_value=True
        ),
    ):
        # Default (soft_complete_on_closed=False) keeps strict semantics: the
        # closed-connection commit error propagates.
        with pytest.raises(RuntimeError, match="connection is closed"):
            async with frs._smart_db_session() as session:
                assert session is not None
