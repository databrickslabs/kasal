"""Who may delete a workspace's memory. Any member could, operators included."""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.api.memory_backend.records_router import delete_memory_records
from src.core.exceptions import BadRequestError, ForbiddenError
from src.models.user import User
from src.utils.user_context import GroupContext

DELETE = "src.api.memory_backend.records_router._delete_default_records"


def _context(role, group_ids=("team",), personal="user_me"):
    return GroupContext(
        group_ids=list(group_ids),
        group_email="me@example.com",
        user_role=role,
        current_user=User(id="u", personal_group_id=personal, is_system_admin=False),
    )


async def _delete(context):
    service = AsyncMock(get_active_config=AsyncMock(return_value=None))
    with patch(DELETE, return_value=3) as delete:
        try:
            result = await delete_memory_records(
                group_context=context,
                service=service,
                request=MagicMock(headers={}),
                scope=None,
            )
        except Exception:
            delete.assert_not_called()
            raise
    return result


@pytest.mark.asyncio
@pytest.mark.parametrize("role", ["operator", "editor"])
async def test_only_an_admin_may(role):
    with pytest.raises(ForbiddenError):
        await _delete(_context(role))


@pytest.mark.asyncio
async def test_an_admin_deletes_the_selected_workspace():
    assert await _delete(_context("admin")) == {"backend": "default", "deleted": 3}


@pytest.mark.asyncio
async def test_anyone_may_in_their_own_personal_workspace():
    result = await _delete(_context("editor", group_ids=["user_me"]))
    assert result["deleted"] == 3


@pytest.mark.asyncio
async def test_no_single_workspace_selected_is_refused():
    with pytest.raises(BadRequestError):
        await _delete(_context("admin", group_ids=["team", "other"]))
