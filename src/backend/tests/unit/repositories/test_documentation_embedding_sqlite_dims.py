"""The SQLite similarity search skips a chunk embedded with another dimension.

``zip`` used to pair the query vector with the stored one and stop at the
shorter, so a chunk embedded by a different model was scored on a prefix of its
vector and could outrank the chunks that really match.
"""

from types import SimpleNamespace

import pytest

from src.repositories.documentation_embedding_repository import (
    DocumentationEmbeddingRepository,
)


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
async def test_a_chunk_with_another_dimension_is_not_ranked():
    # The 2-dim chunk matches the first two query components exactly, so a
    # truncating comparison scored it 1.0, above the real 3-dim match.
    other_model = SimpleNamespace(name="other-model", embedding=[1.0, 1.0])
    matching = SimpleNamespace(name="same-model", embedding=[1.0, 1.0, 0.2])
    repo = DocumentationEmbeddingRepository(_Session([other_model, matching]))

    rows = await repo._search_similar_sqlite([1.0, 1.0, 1.0], limit=5)

    assert [row.name for row in rows] == ["same-model"]


@pytest.mark.asyncio
async def test_stored_json_embeddings_of_the_same_dimension_are_ranked():
    near = SimpleNamespace(name="near", embedding="[1.0, 0.0]")
    far = SimpleNamespace(name="far", embedding="[1.0, 1.0]")
    repo = DocumentationEmbeddingRepository(_Session([far, near]))

    rows = await repo._search_similar_sqlite([1.0, 0.0], limit=5)

    assert [row.name for row in rows] == ["near", "far"]
