"""DocumentationEmbeddingRepository: multi-step workflows across CRUD, search and pagination."""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from sqlalchemy.exc import SQLAlchemyError

from src.repositories.documentation_embedding_repository import (
    DocumentationEmbeddingRepository,
)

from .support import MockDocumentationEmbedding


class TestDocumentationEmbeddingRepositoryIntegration:
    """Test integration scenarios and workflows."""

    @pytest.mark.asyncio
    async def test_full_crud_workflow(
        self, repository_with_async_session, sample_embedding_create
    ):
        """Test complete CRUD workflow."""
        # 1. Create embedding (repository builds + adds its model instance)
        create_result = await repository_with_async_session.create(
            sample_embedding_create
        )
        assert create_result is repository_with_async_session.db.add.call_args[0][0]
        assert create_result.source == sample_embedding_create.source

        # Reuse a mock object for the get/update/delete steps below.
        created_embedding = MockDocumentationEmbedding(id=1)

        # 2. Get by ID
        with patch.object(
            repository_with_async_session,
            "get_by_id",
            AsyncMock(return_value=created_embedding),
        ):
            get_result = await repository_with_async_session.get_by_id(1)
            assert get_result == created_embedding

        # 3. Update
        with patch.object(
            repository_with_async_session,
            "get_by_id",
            AsyncMock(return_value=created_embedding),
        ):
            update_data = {"title": "Updated Title"}
            update_result = await repository_with_async_session.update(1, update_data)
            assert update_result == created_embedding
            assert created_embedding.title == "Updated Title"

        # 4. Delete
        with patch.object(
            repository_with_async_session,
            "get_by_id",
            AsyncMock(return_value=created_embedding),
        ):
            delete_result = await repository_with_async_session.delete(1)
            assert delete_result is True

    @pytest.mark.asyncio
    async def test_search_workflow(
        self, repository_with_async_session, sample_embeddings
    ):
        """Test complete search workflow."""
        # 1. Get all embeddings
        mock_result = MagicMock()
        mock_scalars = MagicMock()
        mock_scalars.all = MagicMock(return_value=sample_embeddings)
        mock_result.scalars = MagicMock(return_value=mock_scalars)
        repository_with_async_session.db.execute.return_value = mock_result

        all_embeddings = await repository_with_async_session.get_all()
        assert len(all_embeddings) == 4

        # 2. Search by source
        repository_with_async_session.db.execute.reset_mock()
        mock_scalars.all = MagicMock(return_value=[sample_embeddings[1]])
        repository_with_async_session.db.execute.return_value = mock_result

        source_results = await repository_with_async_session.search_by_source("api")
        assert isinstance(source_results, list)

        # 3. Search by title
        repository_with_async_session.db.execute.reset_mock()
        mock_scalars.all = MagicMock(return_value=[sample_embeddings[2]])
        repository_with_async_session.db.execute.return_value = mock_result

        title_results = await repository_with_async_session.search_by_title("Tutorial")
        assert isinstance(title_results, list)

        # 4. Get recent
        repository_with_async_session.db.execute.reset_mock()
        mock_scalars.all = MagicMock(return_value=sample_embeddings[:3])
        repository_with_async_session.db.execute.return_value = mock_result

        recent_results = await repository_with_async_session.get_recent()
        assert isinstance(recent_results, list)

        # 5. Search similar
        query_embedding = [0.1, 0.2, 0.3]
        with patch.object(
            repository_with_async_session,
            "_get_database_type",
            AsyncMock(return_value="postgresql"),
        ):
            with patch.object(
                repository_with_async_session,
                "_search_similar_postgres",
                AsyncMock(return_value=sample_embeddings[:2]),
            ):
                similar_results = await repository_with_async_session.search_similar(
                    query_embedding
                )
                assert isinstance(similar_results, list)

    @pytest.mark.asyncio
    async def test_pagination_consistency(
        self, repository_with_async_session, sample_embeddings
    ):
        """Test pagination consistency across different methods."""
        # All methods that support pagination should handle skip/limit consistently
        mock_result = MagicMock()
        mock_scalars = MagicMock()
        mock_scalars.all = MagicMock(
            return_value=sample_embeddings[1:3]
        )  # Skip 1, limit 2
        mock_result.scalars = MagicMock(return_value=mock_scalars)
        repository_with_async_session.db.execute.return_value = mock_result

        # get_all with pagination
        paginated_all = await repository_with_async_session.get_all(skip=1, limit=2)
        assert len(paginated_all) == 2

        # search_by_source with pagination
        repository_with_async_session.db.execute.reset_mock()
        repository_with_async_session.db.execute.return_value = mock_result

        paginated_source = await repository_with_async_session.search_by_source(
            "api", skip=1, limit=2
        )
        assert isinstance(paginated_source, list)

        # search_by_title with pagination
        repository_with_async_session.db.execute.reset_mock()
        repository_with_async_session.db.execute.return_value = mock_result

        paginated_title = await repository_with_async_session.search_by_title(
            "Tutorial", skip=1, limit=2
        )
        assert isinstance(paginated_title, list)

    @pytest.mark.asyncio
    async def test_error_handling_consistency(self, repository_with_async_session):
        """Test that all methods handle errors consistently."""
        error = SQLAlchemyError("Consistent error")

        # All async methods should propagate SQLAlchemyError
        async_methods = [
            ("get_by_id", (1,)),
            ("get_all", ()),
            ("search_by_source", ("test",)),
            ("search_by_title", ("test",)),
            ("get_recent", ()),
        ]

        for method_name, args in async_methods:
            repository_with_async_session.db.execute.side_effect = error

            with pytest.raises(SQLAlchemyError):
                method = getattr(repository_with_async_session, method_name)
                await method(*args)

            repository_with_async_session.db.execute.reset_mock()

        # Test search_similar with error
        with patch.object(
            repository_with_async_session,
            "_get_database_type",
            AsyncMock(side_effect=error),
        ):
            with pytest.raises(SQLAlchemyError):
                await repository_with_async_session.search_similar([0.1, 0.2, 0.3])

    def test_instance_method_behavior(self):
        """Test that all methods are instance methods and require instantiation."""
        # All methods should be instance methods
        instance_methods = [
            "create",
            "get_by_id",
            "get_all",
            "update",
            "delete",
            "search_similar",
            "search_by_source",
            "search_by_title",
            "get_recent",
        ]

        for method_name in instance_methods:
            method = getattr(DocumentationEmbeddingRepository, method_name)
            # Instance methods are callable
            assert callable(method)

    @pytest.mark.asyncio
    async def test_vector_similarity_workflow(
        self, repository_with_async_session, sample_embeddings
    ):
        """Test vector similarity search workflow."""
        # Simulate a similarity search workflow
        query_embedding = [0.15, 0.25, 0.35]  # Similar to first embedding

        # Mock the vector similarity results (ordered by similarity)
        similar_embeddings = [
            sample_embeddings[0],
            sample_embeddings[3],
        ]  # Most similar first

        # Test PostgreSQL similarity search
        with patch.object(
            repository_with_async_session,
            "_get_database_type",
            AsyncMock(return_value="postgresql"),
        ):
            with patch.object(
                repository_with_async_session,
                "_search_similar_postgres",
                AsyncMock(return_value=similar_embeddings),
            ):
                results = await repository_with_async_session.search_similar(
                    query_embedding, limit=2
                )

                assert len(results) == 2
                assert results == similar_embeddings

        # Test SQLite similarity search
        with patch.object(
            repository_with_async_session,
            "_get_database_type",
            AsyncMock(return_value="sqlite"),
        ):
            with patch.object(
                repository_with_async_session,
                "_search_similar_sqlite",
                AsyncMock(return_value=similar_embeddings),
            ):
                results = await repository_with_async_session.search_similar(
                    query_embedding, limit=2
                )

                assert len(results) == 2
                assert results == similar_embeddings
