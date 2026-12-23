"""A connection the server closed is logged as a warning, not an ERROR.

Marketplace test 2026-12-21: after a Power BI flow COMPLETED, its process logged
"Error in Lakebase session: … cannot call Transaction.commit(): the underlying
connection is closed". The flow runner already treats that case as handled
(``_smart_db_session(soft_complete_on_closed=True)``): the run completes and the
dead factory is disposed. The session wrapper still reported it as an ERROR on
the way through. The exception itself must still propagate unchanged.
"""

import asyncio
from unittest.mock import AsyncMock, MagicMock, patch

import pytest


def _factory_with(mock_session):
    from src.db.lakebase_session import LakebaseSessionFactory

    factory = LakebaseSessionFactory("test-instance")
    factory._engine = MagicMock()
    factory._session_factory = MagicMock(return_value=mock_session)
    factory._engine_loop_id = id(asyncio.get_running_loop())
    factory._is_token_stale = MagicMock(return_value=False)
    return factory


@pytest.mark.asyncio
async def test_closed_connection_is_a_warning_and_still_raises():
    mock_session = AsyncMock()
    factory = _factory_with(mock_session)
    error = RuntimeError(
        "cannot call Transaction.commit(): the underlying connection is closed"
    )

    with patch("src.db.lakebase_session.logger") as mock_logger:
        with pytest.raises(RuntimeError, match="connection is closed"):
            async with factory.get_session() as _:
                raise error

    mock_logger.error.assert_not_called()
    assert any(
        "Error in Lakebase session" in str(c.args[0])
        for c in mock_logger.warning.call_args_list
    )
    mock_session.close.assert_awaited_once()


@pytest.mark.asyncio
async def test_other_session_errors_stay_errors():
    mock_session = AsyncMock()
    factory = _factory_with(mock_session)

    with patch("src.db.lakebase_session.logger") as mock_logger:
        with pytest.raises(RuntimeError, match="deadlock detected"):
            async with factory.get_session() as _:
                raise RuntimeError("deadlock detected")

    assert any(
        "Error in Lakebase session" in str(c.args[0])
        for c in mock_logger.error.call_args_list
    )
