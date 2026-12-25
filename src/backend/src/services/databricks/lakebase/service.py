"""
Lakebase Service for managing Databricks Lakebase instances and configuration.
"""

import asyncio
import logging
import os
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import datetime
from typing import (
    Any,
    AsyncGenerator,
    AsyncIterator,
    Dict,
    List,
    Mapping,
    Optional,
    Tuple,
    TypeVar,
    cast,
)

from databricks.sdk import WorkspaceClient
from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

from src.config.settings import settings
from src.core.logger import LoggerManager
from src.db.installation_schema import (
    lakebase_endpoint_engine as _make_async_lakebase_engine,
)
from src.models.database_config import LakebaseConfig
from src.repositories.database_config_repository import (
    DatabaseConfigRepository,
)
from src.services.base import BaseService
from src.services.databricks.lakebase.connection import (
    LakebaseConnectionService,
)
from src.services.databricks.lakebase.enable_flow import EnableFlow
from src.services.databricks.lakebase.installation_guard import (
    MIGRATION_REFUSED,
    refuse_when_installation_managed,
)
from src.services.databricks.lakebase.instance_ops import InstanceOps, InstancePorts
from src.services.databricks.lakebase.migration import (
    LakebaseMigrationService,
)
from src.services.databricks.lakebase.migration_report import (
    CopyOutcome,
    log_migration_result,
)
from src.services.databricks.lakebase.migration_stream_flow import (
    StreamMigrationFlow,
    StreamPorts,
    _relay,
    reconcile_columns_once,
    reset_sequences_once,
    seed_on_new_instance,
    sequence_result_events,
)
from src.services.databricks.lakebase.migration_stream_state import (
    Event,
    StreamState,
    failed_table_entry,
)
from src.services.databricks.lakebase.migration_stream_waves import (
    CompletedTable,
    completed_table_events,
    raised_table_events,
)
from src.services.databricks.lakebase.permission import (
    LakebasePermissionService,
)
from src.services.databricks.lakebase.schema import LakebaseSchemaService
from src.services.databricks.lakebase.schema_health import heal_schema
from src.utils.databricks_app import database_schema

# Try to import DatabaseInstance, but make it optional
try:
    from databricks.sdk.service.database import (
        DatabaseInstance,
        DatabaseInstanceRole,
        DatabaseInstanceRoleAttributes,
        DatabaseInstanceRoleIdentityType,
        DatabaseInstanceRoleMembershipRole,
    )

    LAKEBASE_AVAILABLE = True
except ImportError:
    print(
        "Warning: DatabaseInstance not available in databricks-sdk. Lakebase features will be disabled."
    )
    DatabaseInstance = None  # type: ignore[misc,assignment]  # optional SDK feature
    DatabaseInstanceRole = None  # type: ignore[misc,assignment]  # optional SDK feature
    DatabaseInstanceRoleAttributes = None  # type: ignore[misc,assignment]  # optional SDK feature
    DatabaseInstanceRoleMembershipRole = None  # type: ignore[misc,assignment]  # optional SDK feature
    DatabaseInstanceRoleIdentityType = None  # type: ignore[misc,assignment]  # optional SDK feature
    LAKEBASE_AVAILABLE = False

# Migration timeout constants

T = TypeVar("T")

logger_manager = LoggerManager.get_instance()
logger = logging.getLogger(__name__)


def _stream_ports() -> StreamPorts:
    """Resolve the stream flow's collaborators now, so test patches on this module apply."""
    return StreamPorts(
        create_engine=create_engine,
        make_lakebase_engine=_make_async_lakebase_engine,
        migration_service_cls=LakebaseMigrationService,
        settings=settings,
    )


@dataclass(frozen=True)
class _ListRequest:
    """What one instance-listing call needs: the client, its headers and the filter."""

    client: WorkspaceClient
    headers: Dict[str, str]
    search: Optional[str]


def _as_mapping(value: object) -> Mapping[str, object]:
    """``value`` if it is a mapping, else an empty mapping (SDK payloads are loosely typed)."""
    return value if isinstance(value, Mapping) else {}


def _as_dicts(value: object) -> List[Mapping[str, object]]:
    """The mapping entries of a list payload; anything else yields no entries."""
    if not isinstance(value, list):
        return []
    return [entry for entry in value if isinstance(entry, Mapping)]


def _text(value: object) -> str:
    return value if isinstance(value, str) else ""


def _autoscaling_capacity(proj: Mapping[str, object]) -> Optional[str]:
    """``CU_min-max`` from a project's default endpoint settings, if both limits are set."""
    status = _as_mapping(proj.get("status"))
    des = _as_mapping(status.get("default_endpoint_settings"))
    min_cu = des.get("autoscaling_limit_min_cu")
    max_cu = des.get("autoscaling_limit_max_cu")
    if isinstance(min_cu, (int, float, str)) and isinstance(max_cu, (int, float, str)):
        return f"CU_{int(min_cu)}-{int(max_cu)}"
    return None


_Item = TypeVar("_Item")


def _paginate(
    items: List[_Item], page: int, page_size: int
) -> Tuple[List[_Item], int, int, int]:
    """One page of ``items``: ``(page_items, total, total_pages, clamped_page)``."""
    total = len(items)
    total_pages = max(1, (total + page_size - 1) // page_size)
    page = max(1, min(page, total_pages))
    start = (page - 1) * page_size
    return items[start : start + page_size], total, total_pages, page


class LakebaseService(BaseService):
    """Service for managing Databricks Lakebase instances."""

    def __init__(
        self,
        session: Optional[AsyncSession] = None,
        user_token: Optional[str] = None,
        user_email: Optional[str] = None,
    ):
        """
        Initialize Lakebase service.

        Args:
            session: Database session (optional for migration operations that create their own engines)
            user_token: Optional user token for Databricks authentication
            user_email: Optional user email for Lakebase authentication
        """
        if session:
            super().__init__(session)
            self.session = session
            self.config_repository: Optional[DatabaseConfigRepository] = (
                DatabaseConfigRepository(LakebaseConfig, session)
            )
        else:
            # For operations that don't need database session (like migration with own engines)
            # Session-less mode only runs engine-based migration paths.
            self.session = cast(AsyncSession, None)  # no session in this mode
            self.config_repository = None
        self.user_token = user_token
        self.user_email = user_email

        # Initialize specialized services
        self.connection_service = LakebaseConnectionService(user_token, user_email)
        self.schema_service = LakebaseSchemaService()
        self.permission_service = LakebasePermissionService()
        # Created when needed with engines
        self.migration_service: Optional[LakebaseMigrationService] = None

    async def get_workspace_client(self) -> WorkspaceClient:
        """
        Get or create Databricks workspace client for Lakebase.

        Delegates to LakebaseConnectionService for authentication handling.

        Returns:
            WorkspaceClient configured with appropriate credentials
        """
        return await self.connection_service.get_workspace_client()

    async def list_instances(
        self,
        search: Optional[str] = None,
        page: int = 1,
        page_size: int = 30,
    ) -> Dict[str, Any]:
        """
        List Lakebase instances with server-side pagination and search.

        Fetches one page at a time from both the provisioned (DatabaseAPI)
        and autoscaling (PostgresAPI) backends using REST-level pagination.

        Args:
            search: Optional name filter (case-insensitive substring match)
            page: 1-indexed page number
            page_size: Items per page (max 100)

        Returns:
            Dict with items, total, page, page_size, total_pages, next_page_token
        """
        if not LAKEBASE_AVAILABLE:
            logger.warning("Lakebase features not available, cannot list instances")
            return {
                "items": [],
                "total": 0,
                "page": 1,
                "page_size": page_size,
                "total_pages": 0,
            }

        page_size = min(page_size, 100)

        try:
            w = await self.get_workspace_client()

            # Build org-id header
            headers: Dict[str, str] = {"Accept": "application/json"}
            if w.config.workspace_id:
                headers["X-Databricks-Org-Id"] = str(w.config.workspace_id)
            request = _ListRequest(client=w, headers=headers, search=search)

            # --- 1. Provisioned instances (one page from REST API) ---
            items: List[Dict[str, object]] = []
            self._list_provisioned_items(request, items)
            provisioned_names = {i["name"] for i in items}

            # --- 2. Autoscaling projects (paginated REST API) ---
            # Collect enough projects to fill the requested page.
            self._list_autoscaling_items(
                request, items, provisioned_names, page * page_size
            )

            page_items, total, total_pages, page = _paginate(items, page, page_size)
            self._resolve_autoscaling_dns(request, page_items)

            return {
                "items": page_items,
                "total": total,
                "page": page,
                "page_size": page_size,
                "total_pages": total_pages,
                "has_more": page < total_pages,
            }
        except Exception as e:
            logger.error(f"Error listing Lakebase instances: {e}")
            raise

    def _list_provisioned_items(
        self, request: "_ListRequest", items: List[Dict[str, object]]
    ) -> None:
        """Append the provisioned instances matching the search to ``items``."""
        try:
            resp = _as_mapping(
                request.client.api_client.do(
                    "GET",
                    "/api/2.0/database/instances",
                    query={"page_size": 100},
                    headers=request.headers,
                )
            )
            for inst_data in _as_dicts(resp.get("database_instances")):
                name = _text(inst_data.get("name"))
                if request.search and request.search.lower() not in name.lower():
                    continue
                items.append(
                    {
                        "name": name,
                        "state": inst_data.get("state"),
                        "capacity": inst_data.get("capacity"),
                        "read_write_dns": inst_data.get("read_write_dns"),
                        "node_count": inst_data.get("node_count"),
                        "type": "provisioned",
                    }
                )
        except Exception as e:
            logger.warning(f"Error listing provisioned instances: {e}")

    def _list_autoscaling_items(
        self,
        request: "_ListRequest",
        items: List[Dict[str, object]],
        provisioned_names: set,
        needed: int,
    ) -> None:
        """Append autoscaling projects, page by page, until ``needed`` items are seen.

        The REST API max page_size is 100 and doesn't support search, so pages
        are fetched until there are enough matching results.
        """
        try:
            pg_token: Optional[str] = None
            while True:
                query: Dict[str, object] = {"page_size": 100}
                if pg_token:
                    query["page_token"] = pg_token

                resp = _as_mapping(
                    request.client.api_client.do(
                        "GET",
                        "/api/2.0/postgres/projects",
                        query=query,
                        headers=request.headers,
                    )
                )

                for proj in _as_dicts(resp.get("projects")):
                    proj_name = _text(proj.get("name")).removeprefix("projects/")
                    if proj_name in provisioned_names:
                        continue
                    if (
                        request.search
                        and request.search.lower() not in proj_name.lower()
                    ):
                        continue
                    items.append(
                        {
                            "name": proj_name,
                            "state": "AVAILABLE",
                            "capacity": _autoscaling_capacity(proj),
                            "read_write_dns": None,
                            "node_count": None,
                            "type": "autoscaling",
                        }
                    )

                pg_token = _text(resp.get("next_page_token")) or None
                # Stop if no more pages or we have enough items
                if not pg_token or len(items) >= needed:
                    break
        except Exception as e:
            logger.warning(f"Error listing autoscaling projects: {e}")

    def _resolve_autoscaling_dns(
        self, request: "_ListRequest", page_items: List[Dict[str, object]]
    ) -> None:
        """Look up the read-write host of each autoscaling item on this page, lazily."""
        for item in page_items:
            if item["type"] == "autoscaling" and not item.get("read_write_dns"):
                try:
                    ep_resp = _as_mapping(
                        request.client.api_client.do(
                            "GET",
                            f"/api/2.0/postgres/projects/{item['name']}/branches/production/endpoints",
                            query={"page_size": 1},
                            headers=request.headers,
                        )
                    )
                    for ep in _as_dicts(ep_resp.get("endpoints")):
                        hosts = _as_mapping(_as_mapping(ep.get("status")).get("hosts"))
                        host = hosts.get("host")
                        if host:
                            item["read_write_dns"] = host
                            break
                except Exception as exc:
                    logger.debug("Lakebase endpoint lookup skipped: %s", exc)

    def _config_repo(self) -> DatabaseConfigRepository:
        if self.config_repository is None:
            raise RuntimeError("LakebaseService was created without a session")
        return self.config_repository

    async def get_config(self) -> Dict[str, Any]:
        from .configuration import get_config

        return await get_config(self._config_repo())

    async def save_config(self, config: Dict[str, Any]) -> Dict[str, Any]:
        """
        Save or delete Lakebase configuration based on enabled state.

        Args:
            config: Configuration dictionary

        Returns:
            Saved configuration or empty dict if deleted
        """
        refuse_when_installation_managed()
        try:
            # If Lakebase is being disabled, delete the configuration
            if not config.get("enabled", False):
                logger.info("Lakebase disabled - deleting configuration from database")
                await self._config_repo().delete_by_key("lakebase")

                # Deleting the row only switches ROUTED sessions — they re-read
                # is_lakebase_enabled() per call. The globally hot-swapped
                # async_session_factory keeps handing out Lakebase sessions until
                # it is reverted, which is why disabling used to require a restart
                # before auth and background reads came back to the local DB.
                from src.db.database_router import deactivate_lakebase_in_process

                await deactivate_lakebase_in_process()

                logger.info(
                    "Lakebase configuration deleted. System will use PostgreSQL/SQLite."
                )

                # Return a minimal config showing it's disabled
                return {
                    "enabled": False,
                    "instance_name": config.get("instance_name"),
                    "instance_status": "NOT_CREATED",
                    "message": "Lakebase disabled - using PostgreSQL/SQLite",
                }

            # Otherwise, save the configuration
            # Add timestamp if not present
            if "updated_at" not in config:
                config["updated_at"] = datetime.utcnow().isoformat()

            # Save to database using repository
            await self._config_repo().upsert("lakebase", config)

            logger.info(
                f"Lakebase configuration saved: enabled={config.get('enabled')}"
            )
            return config
        except Exception as e:
            logger.error(f"Error saving Lakebase config: {e}")
            await self.session.rollback()
            raise

    def _instance_ops(self) -> InstanceOps:
        """Build the instance ops with the patchable names read from this module now."""
        return InstanceOps(
            self,
            InstancePorts(
                lakebase_available=LAKEBASE_AVAILABLE,
                databricks_client_id=os.environ.get("DATABRICKS_CLIENT_ID", ""),
                database_instance_cls=DatabaseInstance,
                async_session_cls=AsyncSession,
            ),
        )

    def _enable_flow(self) -> EnableFlow:
        return EnableFlow(self)

    async def create_instance(
        self,
        instance_name: str,
        capacity: str = "CU_1",
        retention_days: int = 14,
        node_count: int = 1,
    ) -> Dict[str, Any]:
        """Create a new Lakebase instance."""
        return await self._instance_ops().create_instance(
            instance_name, capacity, retention_days, node_count
        )

    async def _get_autoscaling_project(
        self, w: WorkspaceClient, instance_name: str
    ) -> Optional[Dict[str, Any]]:
        """Look up an autoscaling project by name via PostgresAPI."""
        return await self._instance_ops()._get_autoscaling_project(w, instance_name)

    async def get_instance(self, instance_name: str) -> Optional[Dict[str, Any]]:
        """Get Lakebase instance details (provisioned or autoscaling)."""
        return await self._instance_ops().get_instance(instance_name)

    async def start_instance(self, instance_name: str) -> Dict[str, Any]:
        """Start a stopped Lakebase instance."""
        return await self._instance_ops().start_instance(instance_name)

    async def check_lakebase_tables(self) -> Dict[str, Any]:
        """Check what tables exist in Lakebase database."""
        ops = self._instance_ops()
        try:
            return await ops.check_lakebase_tables()
        except Exception as e:
            logger.error(f"Error checking Lakebase tables: {e}")
            return {"success": False, "error": str(e)}

    async def test_connection(self, instance_name: str) -> Dict[str, Any]:
        """Test connection to Lakebase instance and check migration status."""
        ops = self._instance_ops()
        try:
            return await ops.test_connection(instance_name)
        except Exception as e:
            logger.error(f"Connection test failed: {e}")
            error_msg = str(e)

            # Detect missing postgres scope — the SPN needs a Database resource added to the App
            if "required scopes: postgres" in error_msg.lower():
                return {
                    "success": False,
                    "error": error_msg,
                    "error_code": "MISSING_DATABASE_RESOURCE",
                    "client_id": ops.client_id(),
                }

            return {
                "success": False,
                "error": error_msg,
            }

    async def get_workspace_info(self) -> Dict[str, Any]:
        """Get Databricks workspace URL and organization ID for Lakebase links."""
        return await self._instance_ops().get_workspace_info()

    async def migrate_existing_data(
        self, instance_name: str, endpoint: str, recreate_schema: bool = False
    ) -> Dict[str, Any]:
        """
        Migrate data from existing database (SQLite/PostgreSQL) to Lakebase.

        Args:
            instance_name: Lakebase instance name
            endpoint: Lakebase endpoint
            recreate_schema: If True, drop and recreate kasal schema before migration

        Returns:
            Migration result
        """
        refuse_when_installation_managed(MIGRATION_REFUSED)
        try:
            # Check if Lakebase is available
            if not LAKEBASE_AVAILABLE:
                logger.warning(
                    "Lakebase features are not available. Skipping migration."
                )
                return {
                    "success": False,
                    "error": "Lakebase features not available in current environment",
                }

            logger.info("=" * 80)
            logger.info("🚀 LAKEBASE MIGRATION STARTED")
            logger.info(f"Instance: {instance_name}")
            logger.info(f"Endpoint: {endpoint}")
            logger.info("=" * 80)

            # Generate credentials using connection service
            cred = await self.connection_service.generate_credentials(instance_name)

            # Use SPN client_id as PG username (deterministic, no guessing)
            user_email = await self.connection_service.get_username()
            logger.info(f"🔐 Using PG username: {user_email}")

            source_uri = str(settings.DATABASE_URI)
            source_db_type = self._source_database_type(source_uri)
            logger.info(f"📦 Source Database: {source_db_type}")
            logger.info(f"📦 Source URI: {source_uri}")
            logger.info(f"🎯 Target Database: Lakebase ({endpoint})")
            logger.info("-" * 60)

            tables = await self._list_source_tables(source_db_type)
            logger.info(
                f"📊 Found {len(tables)} tables to migrate from {source_db_type}"
            )
            logger.info(
                f"📋 Tables: {', '.join(tables[:10])}{'...' if len(tables) > 10 else ''}"
            )

            lakebase_engine = await self._prepare_lakebase_target(
                endpoint, user_email, cred.token, recreate_schema
            )

            logger.info("-" * 60)
            logger.info("📤 Starting data migration...")

            # Initialize migration service with engines
            self.migration_service = LakebaseMigrationService(
                source_engine=self.session.get_bind(),
                lakebase_engine=lakebase_engine,
                source_session=self.session,
            )

            outcome = await self._copy_tables_async(lakebase_engine, source_db_type)

            # Determine if migration was successful
            failed_tables = len(tables) - len(outcome.migrated_tables)
            migration_success = failed_tables == 0

            await self._record_migration_config(
                migration_success, outcome, failed_tables
            )
            log_migration_result(instance_name, len(tables), outcome, migration_success)

            return {
                "success": migration_success,
                "migrated_tables": outcome.migrated_tables,
                "total_tables": len(outcome.migrated_tables),
                "total_rows": outcome.total_rows,
                "failed_tables": failed_tables,
                "failed_tables_details": outcome.failed_tables,
                "timestamp": datetime.utcnow().isoformat(),
            }

        except Exception as e:
            logger.error(f"Error migrating data to Lakebase: {e}")
            raise

    @staticmethod
    def _source_database_type(source_uri: str) -> str:
        """``sqlite`` or ``postgresql`` from the source URI, else the DATABASE_TYPE setting."""
        if "sqlite" in source_uri.lower():
            return "sqlite"
        if "postgresql" in source_uri.lower() or "postgres" in source_uri.lower():
            return "postgresql"
        # Fallback to DATABASE_TYPE setting
        return settings.DATABASE_TYPE

    async def _list_source_tables(self, source_db_type: str) -> List[str]:
        """Every table to migrate from the source database."""
        async with self.session.begin():
            if source_db_type == "sqlite":
                result = await self.session.execute(
                    text(
                        "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' AND name NOT LIKE 'alembic_%';"
                    )
                )
                return [row[0] for row in result]
            if source_db_type == "postgresql":
                # For PostgreSQL source, check this installation's schema and public
                result = await self.session.execute(text("""
                            SELECT tablename FROM pg_tables
                            WHERE schemaname IN (:schema, 'public')
                            AND tablename NOT LIKE 'alembic_%'
                        """).bindparams(schema=database_schema()))
                return [row[0] for row in result]
            logger.error(f"Unknown source database type: {source_db_type}")
            raise ValueError(f"Unsupported source database type: {source_db_type}")

    async def _prepare_lakebase_target(
        self,
        endpoint: str,
        user_email: str,
        token: str,
        recreate_schema: bool,
    ) -> AsyncEngine:
        """Connect to Lakebase, create the schema and tables, then reconcile columns."""
        # Create async engine with deterministic SPN auth
        lakebase_engine = await self.connection_service.create_lakebase_engine_async(
            endpoint, user_email, token
        )

        # Verify connection
        async with lakebase_engine.connect() as verify_conn:
            result = await verify_conn.execute(text("SELECT current_user"))
            connected_user = result.scalar()
            logger.info(f"Connected to Lakebase as: {connected_user}")

        # Create schema using schema service
        await self.schema_service.create_schema_async(
            lakebase_engine, user_email, recreate_schema
        )

        # Create tables using schema service
        async with lakebase_engine.begin() as conn:
            await self.schema_service.set_search_path_async(conn)

        await self.schema_service.create_tables_async(lakebase_engine)

        # Reconcile COLUMNS too. create_tables_async is CREATE TABLE IF NOT
        # EXISTS, so an already-present table keeps its existing column list
        # and a column added to a model since provisioning never lands. Same
        # reason the streaming path below does this; best-effort either way.
        try:
            async with lakebase_engine.begin() as heal_conn:
                await heal_schema(heal_conn, record=False)
        except Exception as heal_error:
            logger.warning(f"Column reconcile skipped: {heal_error}")
        return lakebase_engine

    async def _copy_tables_async(
        self, lakebase_engine: AsyncEngine, source_db_type: str
    ) -> CopyOutcome:
        """Copy every table in dependency order; dispose the Lakebase engine afterwards."""
        migration_service = self.migration_service
        if migration_service is None:
            raise RuntimeError("Lakebase migration service is not initialised")
        # Get sorted table list
        tables_async = await migration_service.get_table_list_async(
            self.session, source_db_type == "sqlite"
        )
        sorted_tables = migration_service.get_sorted_tables(tables_async)

        # Migrate data table by table
        migrated_tables: List[Dict[str, object]] = []
        failed_tables_list: List[Dict[str, str]] = []
        total_rows = 0
        start_time = datetime.utcnow()

        for idx, table_name in enumerate(sorted_tables, 1):
            logger.info(f"[{idx}/{len(sorted_tables)}] Migrating table: {table_name}")

            # Create Lakebase session for this table
            async with AsyncSession(lakebase_engine) as lakebase_session:
                row_count, error = await migration_service.migrate_table_data_async(
                    table_name, self.session, lakebase_session
                )

                if error:
                    failed_tables_list.append(failed_table_entry(table_name, error))
                else:
                    migrated_tables.append({"table": table_name, "rows": row_count})
                    total_rows += row_count

        # Close Lakebase engine
        await lakebase_engine.dispose()

        # Calculate migration duration
        duration = (datetime.utcnow() - start_time).total_seconds()
        return CopyOutcome(
            migrated_tables=migrated_tables,
            failed_tables=failed_tables_list,
            total_rows=total_rows,
            duration=duration,
        )

    async def _record_migration_config(
        self, migration_success: bool, outcome: CopyOutcome, failed_tables: int
    ) -> None:
        """Mark the migration in the Lakebase config; enable Lakebase when it succeeded."""
        config = await self.get_config()
        config["migration_completed"] = migration_success
        config["migration_date"] = datetime.utcnow().isoformat()
        config["migrated_tables"] = len(outcome.migrated_tables)
        config["migrated_rows"] = outcome.total_rows
        config["failed_tables"] = failed_tables

        # If migration was successful, automatically enable Lakebase
        if migration_success:
            config["enabled"] = True
            logger.info("✅ Migration successful - Lakebase automatically enabled")

        await self.save_config(config)

    async def migrate_existing_data_stream(
        self,
        instance_name: str,
        endpoint: str,
        recreate_schema: bool = False,
        migrate_data: bool = True,
    ) -> AsyncIterator[Dict[str, Any]]:
        """
        Migrate data from existing database to Lakebase with streaming progress updates.

        This is a generator function that yields progress events as the migration proceeds.

        Args:
            instance_name: Name of the Lakebase instance
            endpoint: Lakebase endpoint URL
            recreate_schema: Whether to drop and recreate the schema
            migrate_data: Whether to migrate data (False = schema only)

        Yields:
            Dict with event type and progress information

        Raises:
            BadRequestError: the installation binds the database (never drops it)
        """
        refuse_when_installation_managed(MIGRATION_REFUSED)
        try:
            # Check if Lakebase is available
            if not LAKEBASE_AVAILABLE:
                yield {
                    "type": "error",
                    "message": "Lakebase features not available in current environment",
                }
                return

            yield {"type": "info", "message": "=" * 80}
            yield {"type": "info", "message": "🚀 LAKEBASE MIGRATION STARTED"}
            yield {"type": "info", "message": f"Instance: {instance_name}"}
            yield {"type": "info", "message": f"Endpoint: {endpoint}"}
            yield {"type": "info", "message": "=" * 80}

            st = StreamState(
                instance_name=instance_name,
                endpoint=endpoint,
                recreate_schema=recreate_schema,
                migrate_data=migrate_data,
            )
            flow = StreamMigrationFlow(self, _stream_ports())
            async for event in _relay(flow.run(st)):
                yield event

        except (asyncio.CancelledError, GeneratorExit):
            logger.warning("Migration stream cancelled (client disconnected)")
            return
        except Exception as e:
            logger.error(f"Error migrating data to Lakebase: {e}")
            import traceback

            logger.error(f"Traceback: {traceback.format_exc()}")
            try:
                yield {
                    "type": "error",
                    "message": f"Error migrating data to Lakebase: {e}",
                }
                yield {
                    "type": "error",
                    "message": f"Traceback: {traceback.format_exc()}",
                }
            except (GeneratorExit, asyncio.CancelledError):
                return

    async def _reconcile_columns_stream(
        self, st: StreamState
    ) -> AsyncGenerator[Event, None]:
        """Best-effort column reconcile. Broad catch: engine construction raises non-SQLAlchemy errors too."""
        yield {
            "type": "progress",
            "message": "🔧 Adding any missing columns...",
            "step": "reconcile_columns",
        }
        try:
            await reconcile_columns_once(_make_async_lakebase_engine, st)
        except Exception as heal_error:
            logger.warning("Column reconcile skipped: %s", heal_error)
            yield {
                "type": "warning",
                "message": f"⚠️ Could not reconcile columns (non-critical): {heal_error}",
            }
            return
        yield {"type": "success", "message": "✅ Columns up to date"}

    async def _seed_stream(self, st: StreamState) -> AsyncGenerator[Event, None]:
        """Seed the new instance. Broad catch: the seeders are arbitrary application code."""
        yield {
            "type": "progress",
            "message": "🌱 Running database seeders on new instance...",
            "step": "seed",
        }
        try:
            await seed_on_new_instance(_make_async_lakebase_engine, st)
        except Exception as seed_error:
            logger.error(f"Error running seeders on Lakebase: {seed_error}")
            import traceback as tb

            logger.error(tb.format_exc())
            yield {
                "type": "warning",
                "message": f"⚠️ Seeders encountered errors (non-critical): {seed_error}",
            }
            return
        yield {
            "type": "success",
            "message": "✅ Database seeders completed successfully",
        }

    async def _reset_sequences_stream(
        self, st: StreamState, lakebase_engine: Engine
    ) -> AsyncGenerator[Event, None]:
        """Reset sequences. Only RuntimeError (executor layer): reset_sequences_sync catches its own errors."""
        yield {
            "type": "progress",
            "message": "🔄 Resetting database sequences...",
        }
        migration_service = self.migration_service
        if migration_service is None:
            raise RuntimeError("Lakebase migration service is not initialised")
        try:
            seq_results = await reset_sequences_once(
                migration_service, st, lakebase_engine
            )
        except RuntimeError as e:
            logger.exception("Error resetting sequences: %s", e)
            yield {
                "type": "warning",
                "message": f"⚠️ Sequence reset encountered an error: {e}",
            }
            return
        for event in sequence_result_events(seq_results):
            yield event

    async def _record_completed_table(
        self, st: StreamState, item: CompletedTable
    ) -> AsyncGenerator[Event, None]:
        """Record one finished table. Broad catch: its exception can be any type; the wave continues."""
        try:
            row_count, error = item.future.result()
            for event in completed_table_events(st, item, row_count, error):
                yield event
        except Exception as e:
            for event in raised_table_events(st, item, e):
                yield event

    @asynccontextmanager
    async def get_lakebase_session(
        self, instance_name: str
    ) -> AsyncIterator[AsyncSession]:
        """
        Get an async session for Lakebase instance.

        Args:
            instance_name: Name of the Lakebase instance

        Yields:
            AsyncSession for Lakebase
        """
        try:
            # Check if Lakebase is available
            if not LAKEBASE_AVAILABLE:
                raise NotImplementedError(
                    "Lakebase features are not available in the current environment"
                )

            # Get instance details
            instance = await self.get_instance(instance_name)
            ready_states = {"READY", "AVAILABLE", "RUNNING"}
            raw_state = instance.get("state") if instance else None
            instance_state = str(raw_state).upper() if raw_state else ""
            if not instance or instance_state not in ready_states:
                raise ValueError(
                    f"Lakebase instance {instance_name} is not ready (state: {raw_state})"
                )

            # Generate temporary token (handles both provisioned and autoscaling)
            cred = await self.connection_service.generate_credentials(instance_name)

            # Use SPN client_id as PG username (deterministic)
            endpoint = instance["read_write_dns"]
            username = await self.connection_service.get_username()
            logger.info(f"Using PG username for Lakebase session: {username}")

            # Create engine using connection service
            engine = await self.connection_service.create_lakebase_engine_async(
                endpoint, username, cred.token
            )
            async with AsyncSession(engine) as session:
                yield session

            # Cleanup
            await engine.dispose()

        except Exception as e:
            logger.error(f"Error creating Lakebase session: {e}")
            raise

    async def enable_lakebase(
        self, instance_name: str, endpoint: str, expand_schema: bool = False
    ) -> Dict[str, Any]:
        """Enable Lakebase without performing data migration."""
        return await self._enable_flow().enable_lakebase(
            instance_name, endpoint, expand_schema
        )
