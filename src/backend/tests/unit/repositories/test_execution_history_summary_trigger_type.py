"""The status summary query must read ``trigger_type``.

Marketplace test 2026-12-21: finished runs reported ``trigger_type: null``.
"""

from unittest.mock import AsyncMock, MagicMock

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from src.repositories.execution_history_repository import ExecutionHistoryRepository


class TestStatusSummaryReadsTriggerType:
    @pytest.mark.asyncio
    async def test_summary_selects_trigger_type(self):
        session = MagicMock(spec=AsyncSession)
        result = MagicMock()
        result.first.return_value = MagicMock(trigger_type="scheduled")
        session.execute = AsyncMock(return_value=result)

        await ExecutionHistoryRepository(session).get_execution_summary_by_job_id(
            "job-1", group_ids=["g"]
        )

        stmt = session.execute.call_args[0][0]
        selected = str(stmt).upper().split(" FROM ", 1)[0]
        assert "TRIGGER_TYPE" in selected
