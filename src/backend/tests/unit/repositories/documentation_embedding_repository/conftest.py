"""Session, repository and sample-embedding fixtures for the DocumentationEmbeddingRepository tests."""

from unittest.mock import AsyncMock, MagicMock

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from src.repositories.documentation_embedding_repository import (
    DocumentationEmbeddingRepository,
)

from .support import MockDocumentationEmbedding, MockDocumentationEmbeddingCreate


@pytest.fixture
def mock_async_session():
    """Create a mock async database session."""
    session = MagicMock(spec=AsyncSession)
    session.add = MagicMock()
    session.commit = AsyncMock()
    session.flush = AsyncMock()
    session.refresh = AsyncMock()
    session.rollback = AsyncMock()
    session.delete = AsyncMock()
    # Create an AsyncMock for execute that can be configured with return_value
    session.execute = AsyncMock()
    session.get_bind = AsyncMock()
    return session


@pytest.fixture
def mock_sync_session():
    """Create a mock sync database session."""
    session = MagicMock()
    session.query = MagicMock()
    session.add = MagicMock()
    session.commit = MagicMock()
    session.flush = MagicMock()
    session.refresh = MagicMock()
    session.rollback = MagicMock()
    session.delete = MagicMock()
    session.execute = AsyncMock()
    return session


@pytest.fixture
def sample_embeddings():
    """Create sample documentation embeddings for testing."""
    return [
        MockDocumentationEmbedding(
            id=1,
            source="intro.md",
            title="Introduction",
            content="Getting started guide",
            embedding=[0.1, 0.2, 0.3],
        ),
        MockDocumentationEmbedding(
            id=2,
            source="api.md",
            title="API Reference",
            content="API documentation",
            embedding=[0.4, 0.5, 0.6],
        ),
        MockDocumentationEmbedding(
            id=3,
            source="tutorial.md",
            title="Tutorial",
            content="Step by step tutorial",
            embedding=[0.7, 0.8, 0.9],
        ),
        MockDocumentationEmbedding(
            id=4,
            source="faq.md",
            title="FAQ",
            content="Frequently asked questions",
            embedding=[0.2, 0.4, 0.6],
        ),
    ]


@pytest.fixture
def sample_embedding_create():
    """Create sample embedding create schema for testing."""
    return MockDocumentationEmbeddingCreate(
        source="new_doc.md",
        title="New Document",
        content="This is a new document",
        embedding=[0.1, 0.2, 0.3, 0.4, 0.5],
        doc_metadata={"author": "test", "version": "1.0"},
    )


@pytest.fixture
def repository_with_async_session(mock_async_session):
    """Create repository instance with async session."""
    return DocumentationEmbeddingRepository(mock_async_session)


@pytest.fixture
def repository_with_sync_session(mock_sync_session):
    """Create repository instance with sync session."""
    return DocumentationEmbeddingRepository(mock_sync_session)
