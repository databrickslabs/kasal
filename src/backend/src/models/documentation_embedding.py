from datetime import datetime
from typing import Any, Optional

from sqlalchemy import JSON, DateTime, Integer, String, Text
from sqlalchemy.orm import Mapped, mapped_column
from sqlalchemy.sql import func

from src.core.vector_type import Vector
from src.models.base import Base


class DocumentationEmbedding(Base):
    """Model representing documentation embeddings for CrewAI docs."""

    __tablename__ = "documentation_embeddings"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, index=True)
    source: Mapped[str] = mapped_column(String, index=True, nullable=False)
    title: Mapped[str] = mapped_column(String, index=True, nullable=False)
    content: Mapped[str] = mapped_column(Text, nullable=False)
    embedding: Mapped[Any] = mapped_column(Vector(1024), nullable=False)
    doc_metadata: Mapped[Any] = mapped_column(JSON, nullable=True)
    # Multi-tenant knowledge scoping: uploaded knowledge files live in this same
    # pgvector table (Lakebase). Built-in CrewAI docs leave these NULL.
    group_id: Mapped[Optional[str]] = mapped_column(
        String(100), index=True, nullable=True
    )  # workspace isolation
    file_path: Mapped[Optional[str]] = mapped_column(
        String, index=True, nullable=True
    )  # source knowledge file
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=True
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
        nullable=True,
    )

    def __repr__(self) -> str:
        return f"DocumentationEmbedding(id={self.id}, source={self.source}, title={self.title})"


class KnowledgeEmbedding(Base):
    """Embeddings for user-uploaded knowledge files (RAG).

    Same column layout as DocumentationEmbedding but a separate table so uploaded
    knowledge is created and owned by the app principal on Lakebase — the legacy
    documentation_embeddings table is owned by another role and can't be altered.
    group_id (workspace isolation) and file_path (the crew's knowledge source)
    are always populated here.
    """

    __tablename__ = "knowledge_embeddings"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, index=True)
    source: Mapped[str] = mapped_column(String, index=True, nullable=False)
    title: Mapped[str] = mapped_column(String, index=True, nullable=False)
    content: Mapped[str] = mapped_column(Text, nullable=False)
    embedding: Mapped[Any] = mapped_column(Vector(1024), nullable=False)
    doc_metadata: Mapped[Any] = mapped_column(JSON, nullable=True)
    group_id: Mapped[Optional[str]] = mapped_column(
        String(100), index=True, nullable=True
    )  # workspace isolation
    file_path: Mapped[Optional[str]] = mapped_column(
        String, index=True, nullable=True
    )  # source knowledge file
    # Uploader email — per-user isolation of uploaded knowledge within a group
    # (NULL on legacy rows, treated as group-shared).
    created_by: Mapped[Optional[str]] = mapped_column(
        String(255), index=True, nullable=True
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=True
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
        nullable=True,
    )

    def __repr__(self) -> str:
        return f"KnowledgeEmbedding(id={self.id}, group_id={self.group_id}, file_path={self.file_path})"
