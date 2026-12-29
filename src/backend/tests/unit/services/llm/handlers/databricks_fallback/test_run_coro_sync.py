"""The sync-to-async bridge the Databricks fallback uses."""

from unittest.mock import AsyncMock, patch

from src.services.llm.handlers.databricks_fallback import _run_coro_sync


class TestRunCoroSyncReleasesLakebase:
    """_run_coro_sync bridges sync->async via asyncio.run (a throwaway loop). A
    coroutine that opened a thread-local Lakebase engine (e.g. get_auth_context's
    credential read) must have it disposed BEFORE that loop closes, or the pooled
    asyncpg connection is orphaned on a dead loop → 'Event loop is closed' → GC
    'non-checked-in connection'."""

    def test_disposes_thread_local_lakebase_and_returns_result(self):
        disposed = AsyncMock()

        async def _coro():
            return "value"

        with patch(
            "src.db.lakebase_session.dispose_thread_local_lakebase_factory", disposed
        ):
            result = _run_coro_sync(_coro())

        assert result == "value"
        disposed.assert_awaited_once()
