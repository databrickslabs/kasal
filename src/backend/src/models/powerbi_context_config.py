from datetime import datetime, timezone
from typing import Any, Optional

from sqlalchemy import JSON, DateTime, Integer, String, Text
from sqlalchemy.orm import Mapped, mapped_column
from sqlalchemy.schema import Index, UniqueConstraint

from src.models.base import Base


class PowerBIBusinessMapping(Base):
    """
    Business terminology mappings for Power BI semantic models.
    Maps natural language terms to DAX expressions for context-aware query generation.
    Example: "Complete CGR" -> "[tbl_initial_sizing_tracking][description] = 'Complete CGR'"
    """

    __tablename__ = "powerbi_business_mappings"

    id: Mapped[int] = mapped_column(Integer, primary_key=True)

    # Multi-tenant isolation
    group_id: Mapped[str] = mapped_column(String(255), nullable=False, index=True)

    # Power BI resource identification
    semantic_model_id: Mapped[str] = mapped_column(String(255), nullable=False)

    # Business mapping
    natural_term: Mapped[str] = mapped_column(String(500), nullable=False)
    dax_expression: Mapped[str] = mapped_column(Text, nullable=False)
    description: Mapped[Optional[str]] = mapped_column(Text, nullable=True)

    # Timestamps
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        default=lambda: datetime.now(timezone.utc),
        nullable=True,
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        default=lambda: datetime.now(timezone.utc),
        onupdate=lambda: datetime.now(timezone.utc),
        nullable=True,
    )

    # Unique constraint: one mapping per term per model per group
    __table_args__ = (
        UniqueConstraint(
            "group_id",
            "semantic_model_id",
            "natural_term",
            name="uq_business_mapping_term",
        ),
        Index("idx_business_mappings_group_model", "group_id", "semantic_model_id"),
    )


class PowerBIFieldSynonym(Base):
    """
    Field synonyms for Power BI semantic models.
    Maps alternative field names to canonical field names for flexible querying.
    Example: field_name="num_customers", synonyms=["number of customers", "customer count"]
    """

    __tablename__ = "powerbi_field_synonyms"

    id: Mapped[int] = mapped_column(Integer, primary_key=True)

    # Multi-tenant isolation
    group_id: Mapped[str] = mapped_column(String(255), nullable=False, index=True)

    # Power BI resource identification
    semantic_model_id: Mapped[str] = mapped_column(String(255), nullable=False)

    # Field synonym mapping
    field_name: Mapped[str] = mapped_column(String(255), nullable=False)
    synonyms: Mapped[Any] = mapped_column(
        JSON, nullable=False
    )  # List of alternative names

    # Timestamps
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        default=lambda: datetime.now(timezone.utc),
        nullable=True,
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        default=lambda: datetime.now(timezone.utc),
        onupdate=lambda: datetime.now(timezone.utc),
        nullable=True,
    )

    # Unique constraint: one synonym set per field per model per group
    __table_args__ = (
        UniqueConstraint(
            "group_id", "semantic_model_id", "field_name", name="uq_field_synonym"
        ),
        Index("idx_field_synonyms_group_model", "group_id", "semantic_model_id"),
    )
