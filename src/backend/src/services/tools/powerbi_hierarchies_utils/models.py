"""The shapes the hierarchies tool passes between its steps."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Required, TypedDict


class HierarchyLevel(TypedDict):
    """One level of a hierarchy, top level first (``ordinal`` 0)."""

    name: str
    ordinal: int
    column: str  # "" when the TMDL names no column
    description: str | None


class Hierarchy(TypedDict):
    """A user-defined hierarchy of one table, read from its TMDL."""

    id: str
    name: str
    table: str
    is_hidden: bool
    description: str | None
    levels: list[HierarchyLevel]
    columns_ordered: list[str]


class FetchError(TypedDict, total=False):
    """Why the Fabric API gave no definition: ``_error`` is the kind (``not_fabric_workspace``,
    ``unauthorized``, ``forbidden``, ``timeout`` or ``api_error``)."""

    _error: Required[str]
    _message: str
    _status: int


class DimensionSql(TypedDict):
    """The Unity Catalog SQL for the hierarchies (``dimension_sql``)."""

    dimension_views: list[str]
    metadata_table_ddl: str
    metadata_insert_sql: str


@dataclass(frozen=True)
class HierarchyRequest:
    """What one run extracts: the model, where its views go, and which hierarchies count."""

    workspace_id: str
    dataset_id: str
    target_catalog: str
    target_schema: str
    skip_system_tables: bool
    include_hidden: bool


class DefinitionPart(TypedDict, total=False):
    """One file of a getDefinition answer (``definition.parts``): its path in the model's
    folder and its content, base64 (``payloadType`` InlineBase64)."""

    path: str
    payload: str
    payloadType: str
