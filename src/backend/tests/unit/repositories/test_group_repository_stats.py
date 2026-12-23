"""The group stats the repository returns must satisfy ``GroupStatsResponse``.

Marketplace test 2026-12-21: once ``GET /groups/stats`` was reachable (it had
answered 404, see the route-order fix), it failed with 422, because the schema
required ``auto_created_groups``, ``manual_groups`` and ``active_users`` and the
repository never computed them. The UI reads ``groups_by_status``, which the
schema lacked.
"""

from unittest.mock import AsyncMock, MagicMock

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from src.repositories.group_repository import GroupRepository
from src.schemas.group import GroupStatsResponse


def _scalar(value):
    result = MagicMock()
    result.scalar.return_value = value
    return result


@pytest.mark.asyncio
async def test_stats_fill_every_field_of_the_response():
    session = MagicMock(spec=AsyncSession)
    status_rows = MagicMock()
    status_rows.__iter__.return_value = iter([("ACTIVE", 3), ("SUSPENDED", 1)])
    # total, active, auto-created, total users, active users, by status
    session.execute = AsyncMock(
        side_effect=[
            _scalar(4),
            _scalar(3),
            _scalar(1),
            _scalar(9),
            _scalar(7),
            status_rows,
        ]
    )

    stats = await GroupRepository(session).get_stats()
    response = GroupStatsResponse(**stats)

    assert response.total_groups == 4
    assert response.active_groups == 3
    assert response.auto_created_groups == 1
    assert response.manual_groups == 3
    assert response.total_users == 9
    assert response.active_users == 7
    assert response.groups_by_status == {"ACTIVE": 3, "SUSPENDED": 1}


@pytest.mark.asyncio
async def test_active_counts_ignore_the_status_case():
    """``GroupStatus`` stores "active" while the column default is "ACTIVE";
    the live check showed ``active_groups: 0`` next to ``{"active": 1}``."""
    session = MagicMock(spec=AsyncSession)
    status_rows = MagicMock()
    status_rows.__iter__.return_value = iter([("active", 1)])
    session.execute = AsyncMock(
        side_effect=[
            _scalar(1),
            _scalar(1),
            _scalar(0),
            _scalar(0),
            _scalar(0),
            status_rows,
        ]
    )

    await GroupRepository(session).get_stats()

    active_groups_sql = str(session.execute.call_args_list[1][0][0]).lower()
    active_users_sql = str(session.execute.call_args_list[4][0][0]).lower()
    assert "lower(groups.status)" in active_groups_sql
    assert "lower(group_users.status)" in active_users_sql
