"""The part of ``LakebaseService`` that its flow modules read and write.

``EnableFlow``, ``InstanceOps`` and ``StreamMigrationFlow`` take the service as an
argument and work through it. They used to import ``LakebaseService`` for the
annotation while ``service`` imports them, so each annotation closed a loop. This
protocol is the contract they use; ``LakebaseService`` satisfies it structurally.
This module imports no service code.
"""

from __future__ import annotations

from typing import AsyncGenerator, Dict, Optional, Protocol

from databricks.sdk import WorkspaceClient
from sqlalchemy.engine import Engine

from src.services.databricks.lakebase.connection import LakebaseConnectionService
from src.services.databricks.lakebase.migration import LakebaseMigrationService
from src.services.databricks.lakebase.migration_stream_state import Event, StreamState
from src.services.databricks.lakebase.migration_stream_waves import CompletedTable
from src.services.databricks.lakebase.permission import LakebasePermissionService
from src.services.databricks.lakebase.schema import LakebaseSchemaService


class LakebaseServicePort(Protocol):
    """Collaborators and steps of ``LakebaseService``, as its flow modules use them."""

    connection_service: LakebaseConnectionService
    schema_service: LakebaseSchemaService
    permission_service: LakebasePermissionService
    migration_service: Optional[LakebaseMigrationService]

    async def get_config(self) -> Dict[str, object]: ...

    async def save_config(self, config: Dict[str, object]) -> Dict[str, object]: ...

    async def get_instance(self, instance_name: str) -> Optional[Dict[str, object]]: ...

    async def get_workspace_client(self) -> WorkspaceClient: ...

    async def _get_autoscaling_project(
        self, w: WorkspaceClient, instance_name: str
    ) -> Optional[Dict[str, object]]: ...

    def _reconcile_columns_stream(
        self, st: StreamState
    ) -> AsyncGenerator[Event, None]: ...

    def _seed_stream(self, st: StreamState) -> AsyncGenerator[Event, None]: ...

    def _record_completed_table(
        self, st: StreamState, item: CompletedTable
    ) -> AsyncGenerator[Event, None]: ...

    def _reset_sequences_stream(
        self, st: StreamState, lakebase_engine: Engine
    ) -> AsyncGenerator[Event, None]: ...
