"""Deleting one run needs the caller's teamspaces.

The run lookup treats an empty teamspace list as "no filter", so a delete
handed no teamspaces used to find, and delete, any tenant's run by its id. With
no teamspaces no run is visible: the delete answers "not found" and never
reaches the repository.
"""

from unittest.mock import AsyncMock

import pytest

from .support import make_run, make_service


@pytest.mark.asyncio
@pytest.mark.parametrize("group_ids", [None, []], ids=["none", "empty"])
async def test_delete_execution_without_teamspaces_deletes_nothing(group_ids):
    svc = make_service()
    svc.history_repo.get_execution_by_id = AsyncMock(return_value=make_run(id=7))
    svc.history_repo.delete_execution = AsyncMock()

    result = await svc.delete_execution(7, group_ids=group_ids)

    assert result is None
    svc.history_repo.get_execution_by_id.assert_not_awaited()
    svc.history_repo.delete_execution.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("group_ids", [None, []], ids=["none", "empty"])
async def test_delete_by_job_id_without_teamspaces_deletes_nothing(group_ids):
    svc = make_service()
    svc.history_repo.get_execution_by_job_id = AsyncMock(
        return_value=make_run(job_id="job-1")
    )
    svc.history_repo.delete_execution_by_job_id = AsyncMock()

    result = await svc.delete_execution_by_job_id("job-1", group_ids=group_ids)

    assert result is None
    svc.history_repo.get_execution_by_job_id.assert_not_awaited()
    svc.history_repo.delete_execution_by_job_id.assert_not_awaited()
