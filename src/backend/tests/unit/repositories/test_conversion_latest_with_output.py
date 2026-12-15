"""
Unit tests for ConversionHistoryRepository.find_newest_with_output.

The finder returns the newest row of a run whose output_data carries a
non-empty value under one of the requested keys, reading rows in pages so
that only the rows it passes over are loaded with their output.
"""

from datetime import datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from src.repositories.conversion_repository import (
    _OUTPUT_SCAN_PAGE_SIZE,
    ConversionHistoryRepository,
)

BASE_TIME = datetime(2026, 12, 15, 6, 0, 0)


def _row(row_id: int, output_data, target_format: str = "uc_metrics"):
    """A history row, newest id first in the test data (higher id = newer)."""
    return SimpleNamespace(
        id=row_id,
        execution_id="run-1",
        group_id="group-1",
        target_format=target_format,
        created_at=BASE_TIME + timedelta(minutes=row_id),
        output_data=output_data,
    )


def _page(rows):
    result = MagicMock()
    result.scalars.return_value.all.return_value = list(rows)
    return result


def _newest_first(ids_and_outputs):
    """Rows in the order the database returns them: newest first."""
    rows = [_row(i, out) for i, out in ids_and_outputs]
    rows.sort(key=lambda r: r.created_at, reverse=True)
    return rows


@pytest.fixture
def session():
    return AsyncMock(spec=AsyncSession)


@pytest.fixture
def repo(session):
    return ConversionHistoryRepository(session=session)


@pytest.mark.asyncio
async def test_without_has_output_returns_newest_row(repo, session):
    rows = _newest_first([(1, {}), (2, {"yaml": {"a": "x"}})])
    session.execute.return_value = _page(rows)

    found = await repo.find_newest_with_output("run-1", group_id="group-1")

    assert found.id == 2
    assert session.execute.await_count == 1


@pytest.mark.asyncio
async def test_returns_first_row_whose_output_key_is_non_empty(repo, session):
    rows = _newest_first(
        [
            (3, {"yaml": {}}),  # empty mapping does not qualify
            (2, {"sql": {"x": "y"}}),  # other key does not qualify
            (1, {"yaml": {"mv": "version: 1.1"}}),
        ]
    )
    session.execute.return_value = _page(rows)

    found = await repo.find_newest_with_output(
        "run-1", group_id="group-1", has_output=["yaml"]
    )

    assert found.id == 1
    assert session.execute.await_count == 1


@pytest.mark.asyncio
async def test_any_of_several_keys_qualifies(repo, session):
    rows = _newest_first(
        [
            (2, {"measures_json": None, "mquery_json": None}),
            (1, {"proposed_config": {"tables": []}}),
        ]
    )
    session.execute.return_value = _page(rows)

    found = await repo.find_newest_with_output(
        "run-1", group_id="group-1", has_output=["proposed_config", "measures_json"]
    )

    assert found.id == 1


@pytest.mark.asyncio
async def test_non_dict_output_data_never_qualifies(repo, session):
    rows = _newest_first([(2, None), (1, "not-a-dict")])
    session.execute.return_value = _page(rows)

    found = await repo.find_newest_with_output(
        "run-1", group_id="group-1", has_output=["yaml"]
    )

    assert found is None


@pytest.mark.asyncio
async def test_pages_until_a_match_is_found(repo, session):
    first_page = _newest_first([(i, {}) for i in range(_OUTPUT_SCAN_PAGE_SIZE, 0, -1)])
    second_page = _newest_first([(0, {"yaml": {"a": "x"}})])
    session.execute.side_effect = [_page(first_page), _page(second_page)]

    found = await repo.find_newest_with_output(
        "run-1", group_id="group-1", has_output=["yaml"]
    )

    assert found.id == 0
    assert session.execute.await_count == 2


@pytest.mark.asyncio
async def test_returns_none_after_scanning_every_page(repo, session):
    full_page = _newest_first([(i, {}) for i in range(_OUTPUT_SCAN_PAGE_SIZE)])
    short_page = _newest_first([(-1, {})])
    session.execute.side_effect = [
        _page(full_page),
        _page(full_page),
        _page(short_page),
    ]

    found = await repo.find_newest_with_output(
        "run-1", group_id="group-1", has_output=["yaml"]
    )

    assert found is None
    assert session.execute.await_count == 3


@pytest.mark.asyncio
async def test_empty_run_returns_none_after_one_query(repo, session):
    session.execute.return_value = _page([])

    found = await repo.find_newest_with_output("run-x", group_id="group-1")

    assert found is None
    assert session.execute.await_count == 1


@pytest.mark.asyncio
async def test_query_is_tenant_scoped_and_filters_target_format(repo, session):
    session.execute.return_value = _page([])

    await repo.find_newest_with_output(
        "run-1", group_id="group-42", target_format="pipeline_config"
    )

    statement = session.execute.call_args[0][0]
    sql = str(statement.compile(compile_kwargs={"literal_binds": True}))
    assert "group_id = 'group-42'" in sql
    assert "target_format = 'pipeline_config'" in sql
    assert "execution_id = 'run-1'" in sql
    assert "ORDER BY" in sql and "DESC" in sql
