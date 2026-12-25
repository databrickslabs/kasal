"""Similarity ranking skips a recipe whose embedding has another dimension.

The SQLite path pairs the query vector with the stored one using
``zip(..., strict=True)``. The explicit length check before it is what makes
that safe: a row embedded by a different model is skipped, never raised on.
"""

from types import SimpleNamespace

import pytest

from src.repositories.workflow_recipe_repository import WorkflowRecipeRepository


class _Scalars:
    def __init__(self, rows):
        self._rows = rows

    def all(self):
        return self._rows


class _Result:
    def __init__(self, rows):
        self._rows = rows

    def scalars(self):
        return _Scalars(self._rows)


class _Session:
    def __init__(self, rows):
        self._rows = rows

    async def execute(self, _query):
        return _Result(self._rows)


@pytest.mark.asyncio
async def test_dimension_mismatch_is_skipped_not_raised():
    matching = SimpleNamespace(name="same-model", embedding=[1.0, 0.0, 0.0])
    other_model = SimpleNamespace(name="other-model", embedding=[1.0, 0.0])
    repo = WorkflowRecipeRepository(_Session([other_model, matching]))

    result = await repo._find_similar_sqlite([1.0, 0.0, 0.0], ["g1"], limit=5)

    assert [row.name for row, _score in result] == ["same-model"]
    assert result[0][1] == pytest.approx(1.0)
