"""Embedding model stand-ins for the DocumentationEmbeddingRepository tests."""

from datetime import datetime


# Mock documentation embedding model
class MockDocumentationEmbedding:
    def __init__(
        self,
        id=1,
        source="test_source.md",
        title="Test Document",
        content="Test content",
        embedding=None,
        doc_metadata=None,
        created_at=None,
        **kwargs,
    ):
        self.id = id
        self.source = source
        self.title = title
        self.content = content
        self.embedding = embedding or [0.1, 0.2, 0.3, 0.4, 0.5]
        self.doc_metadata = doc_metadata or {}
        self.created_at = created_at or datetime.now()
        for key, value in kwargs.items():
            setattr(self, key, value)


# Mock documentation embedding create schema
class MockDocumentationEmbeddingCreate:
    def __init__(
        self,
        source="test_source.md",
        title="Test Document",
        content="Test content",
        embedding=None,
        doc_metadata=None,
    ):
        self.source = source
        self.title = title
        self.content = content
        self.embedding = embedding or [0.1, 0.2, 0.3, 0.4, 0.5]
        self.doc_metadata = doc_metadata or {}
