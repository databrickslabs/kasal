"""DocumentationEmbeddingRepository: create, get, list, update and delete."""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from sqlalchemy.exc import SQLAlchemyError


class TestDocumentationEmbeddingRepositoryCreate:
    """Test create functionality."""

    @pytest.mark.asyncio
    async def test_create_success(
        self, repository_with_async_session, sample_embedding_create
    ):
        """Test create documentation embedding successfully."""
        # The repository builds an instance of its (parametrized) model and adds
        # it to the session; assert on the object passed to db.add.
        result = await repository_with_async_session.create(sample_embedding_create)

        repository_with_async_session.db.add.assert_called_once()
        added = repository_with_async_session.db.add.call_args[0][0]
        assert result is added
        assert added.source == sample_embedding_create.source
        assert added.title == sample_embedding_create.title
        assert added.content == sample_embedding_create.content
        assert added.embedding == sample_embedding_create.embedding
        assert added.doc_metadata == sample_embedding_create.doc_metadata
        repository_with_async_session.db.flush.assert_called_once()

    @pytest.mark.asyncio
    async def test_create_database_error(
        self, repository_with_async_session, sample_embedding_create
    ):
        """Test create handles database errors."""
        repository_with_async_session.db.flush.side_effect = SQLAlchemyError(
            "Flush failed"
        )

        with patch(
            "src.repositories.documentation_embedding_repository.DocumentationEmbedding"
        ):
            with pytest.raises(SQLAlchemyError):
                await repository_with_async_session.create(sample_embedding_create)


class TestDocumentationEmbeddingRepositoryGetById:
    """Test get by ID functionality."""

    @pytest.mark.asyncio
    async def test_get_by_id_found(
        self, repository_with_async_session, sample_embeddings
    ):
        """Test get by ID when embedding is found."""
        target_embedding = sample_embeddings[0]
        mock_result = MagicMock()
        # Make scalar_one_or_none a method that returns the target embedding
        mock_result.scalar_one_or_none = MagicMock(return_value=target_embedding)
        repository_with_async_session.db.execute.return_value = mock_result

        result = await repository_with_async_session.get_by_id(1)

        # The execute method returns a coroutine, need to check the mock was called properly
        assert repository_with_async_session.db.execute.called
        # Result should be the target embedding from scalar_one_or_none
        assert result == target_embedding
        repository_with_async_session.db.execute.assert_called_once()

    @pytest.mark.asyncio
    async def test_get_by_id_not_found(self, repository_with_async_session):
        """Test get by ID when embedding is not found."""
        mock_result = MagicMock()
        # Make scalar_one_or_none a method that returns None
        mock_result.scalar_one_or_none = MagicMock(return_value=None)
        repository_with_async_session.db.execute.return_value = mock_result

        result = await repository_with_async_session.get_by_id(999)

        # The execute method returns a coroutine, need to check the mock was called properly
        assert repository_with_async_session.db.execute.called
        # Result should be None from scalar_one_or_none
        assert result is None
        repository_with_async_session.db.execute.assert_called_once()

    @pytest.mark.asyncio
    async def test_get_by_id_database_error(self, repository_with_async_session):
        """Test get by ID handles database errors."""
        repository_with_async_session.db.execute.side_effect = SQLAlchemyError(
            "Database error"
        )

        with pytest.raises(SQLAlchemyError):
            await repository_with_async_session.get_by_id(1)


class TestDocumentationEmbeddingRepositoryGetAll:
    """Test get all functionality."""

    @pytest.mark.asyncio
    async def test_get_all_default_params(
        self, repository_with_async_session, sample_embeddings
    ):
        """Test get all with default parameters."""
        mock_result = MagicMock()
        mock_scalars = MagicMock()
        mock_scalars.all = MagicMock(return_value=sample_embeddings)
        mock_result.scalars = MagicMock(return_value=mock_scalars)
        repository_with_async_session.db.execute.return_value = mock_result

        result = await repository_with_async_session.get_all()

        # Check the mock was called and result is correct
        assert repository_with_async_session.db.execute.called
        assert len(result) == 4
        assert result == sample_embeddings
        repository_with_async_session.db.execute.assert_called_once()

    @pytest.mark.asyncio
    async def test_get_all_with_pagination(
        self, repository_with_async_session, sample_embeddings
    ):
        """Test get all with custom pagination."""
        paginated_embeddings = sample_embeddings[1:3]  # Skip 1, limit 2
        mock_result = MagicMock()
        mock_scalars = MagicMock()
        mock_scalars.all = MagicMock(return_value=paginated_embeddings)
        mock_result.scalars = MagicMock(return_value=mock_scalars)
        repository_with_async_session.db.execute.return_value = mock_result

        result = await repository_with_async_session.get_all(skip=1, limit=2)

        # Check the mock was called and result is correct
        assert repository_with_async_session.db.execute.called
        assert len(result) == 2
        assert result == paginated_embeddings

    @pytest.mark.asyncio
    async def test_get_all_empty(self, repository_with_async_session):
        """Test get all when no embeddings exist."""
        mock_result = MagicMock()
        mock_scalars = MagicMock()
        mock_scalars.all = MagicMock(return_value=[])
        mock_result.scalars = MagicMock(return_value=mock_scalars)
        repository_with_async_session.db.execute.return_value = mock_result

        result = await repository_with_async_session.get_all()

        # Check the mock was called and result is empty
        assert repository_with_async_session.db.execute.called
        assert result == []


class TestDocumentationEmbeddingRepositoryUpdate:
    """Test update functionality."""

    @pytest.mark.asyncio
    async def test_update_success(
        self, repository_with_async_session, sample_embeddings
    ):
        """Test update embedding successfully."""
        target_embedding = sample_embeddings[0]

        # Mock get_by_id to return the target embedding (async)
        with patch.object(
            repository_with_async_session,
            "get_by_id",
            AsyncMock(return_value=target_embedding),
        ):
            update_data = {"title": "Updated Title", "content": "Updated content"}

            result = await repository_with_async_session.update(1, update_data)

            assert result == target_embedding
            assert target_embedding.title == "Updated Title"
            assert target_embedding.content == "Updated content"
            repository_with_async_session.db.flush.assert_called_once()

    @pytest.mark.asyncio
    async def test_update_not_found(self, repository_with_async_session):
        """Test update when embedding is not found."""
        # Mock get_by_id to return None (async)
        with patch.object(
            repository_with_async_session, "get_by_id", AsyncMock(return_value=None)
        ):
            update_data = {"title": "Updated Title"}

            result = await repository_with_async_session.update(999, update_data)

            assert result is None
            repository_with_async_session.db.flush.assert_not_called()

    @pytest.mark.asyncio
    async def test_update_partial_data(
        self, repository_with_async_session, sample_embeddings
    ):
        """Test update with partial data."""
        target_embedding = sample_embeddings[0]
        original_content = target_embedding.content

        # Mock get_by_id to return the target embedding (async)
        with patch.object(
            repository_with_async_session,
            "get_by_id",
            AsyncMock(return_value=target_embedding),
        ):
            update_data = {"title": "Only Title Updated"}

            result = await repository_with_async_session.update(1, update_data)

            assert result == target_embedding
            assert target_embedding.title == "Only Title Updated"
            assert target_embedding.content == original_content  # Unchanged

    @pytest.mark.asyncio
    async def test_update_database_error(
        self, repository_with_async_session, sample_embeddings
    ):
        """Test update handles database errors."""
        target_embedding = sample_embeddings[0]

        # Mock get_by_id to return the target embedding (async)
        with patch.object(
            repository_with_async_session,
            "get_by_id",
            AsyncMock(return_value=target_embedding),
        ):
            repository_with_async_session.db.flush.side_effect = SQLAlchemyError(
                "Flush failed"
            )

            update_data = {"title": "Updated Title"}

            with pytest.raises(SQLAlchemyError):
                await repository_with_async_session.update(1, update_data)


class TestDocumentationEmbeddingRepositoryDelete:
    """Test delete functionality."""

    @pytest.mark.asyncio
    async def test_delete_success(
        self, repository_with_async_session, sample_embeddings
    ):
        """Test delete embedding successfully."""
        target_embedding = sample_embeddings[0]

        # Mock get_by_id to return the target embedding (async)
        with patch.object(
            repository_with_async_session,
            "get_by_id",
            AsyncMock(return_value=target_embedding),
        ):
            result = await repository_with_async_session.delete(1)

            assert result is True
            repository_with_async_session.db.delete.assert_called_once_with(
                target_embedding
            )

    @pytest.mark.asyncio
    async def test_delete_not_found(self, repository_with_async_session):
        """Test delete when embedding is not found."""
        # Mock get_by_id to return None (async)
        with patch.object(
            repository_with_async_session, "get_by_id", AsyncMock(return_value=None)
        ):
            result = await repository_with_async_session.delete(999)

            assert result is False
            repository_with_async_session.db.delete.assert_not_called()

    @pytest.mark.asyncio
    async def test_delete_database_error(
        self, repository_with_async_session, sample_embeddings
    ):
        """Test delete handles database errors."""
        target_embedding = sample_embeddings[0]

        # Mock get_by_id to return the target embedding (async)
        with patch.object(
            repository_with_async_session,
            "get_by_id",
            AsyncMock(return_value=target_embedding),
        ):
            repository_with_async_session.db.delete.side_effect = SQLAlchemyError(
                "Delete failed"
            )

            with pytest.raises(SQLAlchemyError):
                await repository_with_async_session.delete(1)
