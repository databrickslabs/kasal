"""DocumentationEmbeddingRepository: similarity search, source/title search, recent rows and file paths."""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest


class TestDocumentationEmbeddingRepositorySearchSimilar:
    """Test search similar functionality."""

    @pytest.mark.asyncio
    async def test_search_similar_success(
        self, repository_with_async_session, sample_embeddings
    ):
        """Test search similar embeddings successfully."""
        query_embedding = [0.1, 0.2, 0.3]
        similar_embeddings = sample_embeddings[:2]  # Return first 2 as most similar

        # Mock database type detection (async)
        with patch.object(
            repository_with_async_session,
            "_get_database_type",
            AsyncMock(return_value="postgresql"),
        ):
            # Mock the postgres search method (async)
            with patch.object(
                repository_with_async_session,
                "_search_similar_postgres",
                AsyncMock(return_value=similar_embeddings),
            ):
                result = await repository_with_async_session.search_similar(
                    query_embedding, limit=2
                )

                assert len(result) == 2
                assert result == similar_embeddings

    @pytest.mark.asyncio
    async def test_search_similar_default_limit(
        self, repository_with_async_session, sample_embeddings
    ):
        """Test search similar with default limit."""
        query_embedding = [0.1, 0.2, 0.3]

        # Mock database type detection (async)
        with patch.object(
            repository_with_async_session,
            "_get_database_type",
            AsyncMock(return_value="postgresql"),
        ):
            # Mock the postgres search method (async)
            with patch.object(
                repository_with_async_session,
                "_search_similar_postgres",
                AsyncMock(return_value=sample_embeddings),
            ):
                result = await repository_with_async_session.search_similar(
                    query_embedding
                )

                assert result == sample_embeddings

    @pytest.mark.asyncio
    async def test_search_similar_forwards_scope_postgres(
        self, repository_with_async_session
    ):
        """group_id + file_paths are passed through to the postgres impl."""
        query_embedding = [0.1, 0.2, 0.3]
        pg = AsyncMock(return_value=[])
        with patch.object(
            repository_with_async_session,
            "_get_database_type",
            AsyncMock(return_value="postgresql"),
        ):
            with patch.object(
                repository_with_async_session, "_search_similar_postgres", pg
            ):
                await repository_with_async_session.search_similar(
                    query_embedding,
                    limit=4,
                    group_id="grp-1",
                    file_paths=["/Volumes/a/b.txt"],
                )
        pg.assert_awaited_once_with(query_embedding, 4, "grp-1", ["/Volumes/a/b.txt"])

    @pytest.mark.asyncio
    async def test_search_similar_forwards_scope_sqlite(
        self, repository_with_async_session
    ):
        """group_id + file_paths are passed through to the sqlite impl."""
        query_embedding = [0.1, 0.2, 0.3]
        sq = AsyncMock(return_value=[])
        with patch.object(
            repository_with_async_session,
            "_get_database_type",
            AsyncMock(return_value="sqlite"),
        ):
            with patch.object(
                repository_with_async_session, "_search_similar_sqlite", sq
            ):
                await repository_with_async_session.search_similar(
                    query_embedding, limit=2, group_id="grp-2"
                )
        sq.assert_awaited_once_with(query_embedding, 2, "grp-2", None)

    @pytest.mark.asyncio
    async def test_search_similar_empty_results(self, repository_with_async_session):
        """Test search similar when no similar embeddings found."""
        query_embedding = [0.1, 0.2, 0.3]

        # Mock database type detection (async)
        with patch.object(
            repository_with_async_session,
            "_get_database_type",
            AsyncMock(return_value="postgresql"),
        ):
            # Mock the postgres search method (async)
            with patch.object(
                repository_with_async_session,
                "_search_similar_postgres",
                AsyncMock(return_value=[]),
            ):
                result = await repository_with_async_session.search_similar(
                    query_embedding
                )

                assert result == []


class TestDocumentationEmbeddingRepositoryListGroupFilePaths:
    """list_group_file_paths resolves a requested basename to the stored full
    path(s) before a scoped similarity search."""

    @pytest.mark.asyncio
    async def test_returns_distinct_paths_dropping_nulls(
        self, repository_with_async_session
    ):
        """Returns the distinct stored file_path values for the group; NULL
        paths (legacy/built-in rows) are dropped."""
        mock_result = MagicMock()
        mock_result.all = MagicMock(
            return_value=[
                ("uploads/g/e1/a.pdf",),
                ("uploads/g/e2/b.pdf",),
                (None,),
            ]
        )
        repository_with_async_session.db.execute.return_value = mock_result

        paths = await repository_with_async_session.list_group_file_paths("g")

        assert paths == ["uploads/g/e1/a.pdf", "uploads/g/e2/b.pdf"]
        # the query is scoped to the group
        repository_with_async_session.db.execute.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_returns_empty_when_no_rows(self, repository_with_async_session):
        mock_result = MagicMock()
        mock_result.all = MagicMock(return_value=[])
        repository_with_async_session.db.execute.return_value = mock_result

        assert await repository_with_async_session.list_group_file_paths("g") == []

    @pytest.mark.asyncio
    async def test_sync_session_fallback(self, repository_with_sync_session):
        """The sync (non-AsyncSession) fallback queries via db.query and drops
        NULL paths, mirroring the async branch."""
        chain = (
            repository_with_sync_session.db.query.return_value.filter.return_value.distinct.return_value
        )
        chain.all.return_value = [("uploads/g/e/a.pdf",), (None,)]

        paths = await repository_with_sync_session.list_group_file_paths("g")

        assert paths == ["uploads/g/e/a.pdf"]


class TestDocumentationEmbeddingRepositorySearchBySource:
    """Test search by source functionality."""

    @pytest.mark.asyncio
    async def test_search_by_source_success(
        self, repository_with_async_session, sample_embeddings
    ):
        """Test search by source successfully."""
        filtered_embeddings = [sample_embeddings[1]]  # api.md
        mock_result = MagicMock()
        mock_scalars = MagicMock()
        mock_scalars.all = MagicMock(return_value=filtered_embeddings)
        mock_result.scalars = MagicMock(return_value=mock_scalars)
        repository_with_async_session.db.execute.return_value = mock_result

        result = await repository_with_async_session.search_by_source("api")

        assert len(result) == 1
        assert result == filtered_embeddings
        repository_with_async_session.db.execute.assert_called_once()

    @pytest.mark.asyncio
    async def test_search_by_source_with_pagination(
        self, repository_with_async_session, sample_embeddings
    ):
        """Test search by source with pagination."""
        mock_result = MagicMock()
        mock_scalars = MagicMock()
        mock_scalars.all = MagicMock(return_value=sample_embeddings[1:3])
        mock_result.scalars = MagicMock(return_value=mock_scalars)
        repository_with_async_session.db.execute.return_value = mock_result

        result = await repository_with_async_session.search_by_source(
            "md", skip=1, limit=2
        )

        assert len(result) == 2

    @pytest.mark.asyncio
    async def test_search_by_source_no_results(self, repository_with_async_session):
        """Test search by source when no matches found."""
        mock_result = MagicMock()
        mock_scalars = MagicMock()
        mock_scalars.all = MagicMock(return_value=[])
        mock_result.scalars = MagicMock(return_value=mock_scalars)
        repository_with_async_session.db.execute.return_value = mock_result

        result = await repository_with_async_session.search_by_source("nonexistent")

        assert result == []


class TestDocumentationEmbeddingRepositorySearchByTitle:
    """Test search by title functionality."""

    @pytest.mark.asyncio
    async def test_search_by_title_success(
        self, repository_with_async_session, sample_embeddings
    ):
        """Test search by title successfully."""
        filtered_embeddings = [sample_embeddings[1]]  # API Reference
        mock_result = MagicMock()
        mock_scalars = MagicMock()
        mock_scalars.all = MagicMock(return_value=filtered_embeddings)
        mock_result.scalars = MagicMock(return_value=mock_scalars)
        repository_with_async_session.db.execute.return_value = mock_result

        result = await repository_with_async_session.search_by_title("API")

        assert len(result) == 1
        assert result == filtered_embeddings
        repository_with_async_session.db.execute.assert_called_once()

    @pytest.mark.asyncio
    async def test_search_by_title_with_pagination(
        self, repository_with_async_session, sample_embeddings
    ):
        """Test search by title with pagination."""
        mock_result = MagicMock()
        mock_scalars = MagicMock()
        mock_scalars.all = MagicMock(return_value=sample_embeddings[0:2])
        mock_result.scalars = MagicMock(return_value=mock_scalars)
        repository_with_async_session.db.execute.return_value = mock_result

        result = await repository_with_async_session.search_by_title(
            "Reference", skip=0, limit=2
        )

        assert len(result) == 2

    @pytest.mark.asyncio
    async def test_search_by_title_no_results(self, repository_with_async_session):
        """Test search by title when no matches found."""
        mock_result = MagicMock()
        mock_scalars = MagicMock()
        mock_scalars.all = MagicMock(return_value=[])
        mock_result.scalars = MagicMock(return_value=mock_scalars)
        repository_with_async_session.db.execute.return_value = mock_result

        result = await repository_with_async_session.search_by_title("nonexistent")

        assert result == []


class TestDocumentationEmbeddingRepositoryGetRecent:
    """Test get recent functionality."""

    @pytest.mark.asyncio
    async def test_get_recent_success(
        self, repository_with_async_session, sample_embeddings
    ):
        """Test get recent embeddings successfully."""
        recent_embeddings = sample_embeddings[:3]  # Most recent 3
        mock_result = MagicMock()
        mock_scalars = MagicMock()
        mock_scalars.all = MagicMock(return_value=recent_embeddings)
        mock_result.scalars = MagicMock(return_value=mock_scalars)
        repository_with_async_session.db.execute.return_value = mock_result

        result = await repository_with_async_session.get_recent(limit=3)

        assert len(result) == 3
        assert result == recent_embeddings
        repository_with_async_session.db.execute.assert_called_once()

    @pytest.mark.asyncio
    async def test_get_recent_default_limit(
        self, repository_with_async_session, sample_embeddings
    ):
        """Test get recent with default limit."""
        mock_result = MagicMock()
        mock_scalars = MagicMock()
        mock_scalars.all = MagicMock(return_value=sample_embeddings)
        mock_result.scalars = MagicMock(return_value=mock_scalars)
        repository_with_async_session.db.execute.return_value = mock_result

        result = await repository_with_async_session.get_recent()

        assert result == sample_embeddings

    @pytest.mark.asyncio
    async def test_get_recent_empty(self, repository_with_async_session):
        """Test get recent when no embeddings exist."""
        mock_result = MagicMock()
        mock_scalars = MagicMock()
        mock_scalars.all = MagicMock(return_value=[])
        mock_result.scalars = MagicMock(return_value=mock_scalars)
        repository_with_async_session.db.execute.return_value = mock_result

        result = await repository_with_async_session.get_recent()

        assert result == []
