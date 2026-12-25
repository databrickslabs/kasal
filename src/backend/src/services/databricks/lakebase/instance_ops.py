"""Instance lifecycle and connection checks for Lakebase.

``InstanceOps`` holds the bodies behind ``LakebaseService.create_instance``,
``get_instance``, ``start_instance``, ``check_lakebase_tables``,
``test_connection`` and ``get_workspace_info``. The service keeps those names
as facades. Module-level names that tests replace on the service module
(``LAKEBASE_AVAILABLE``, the SDK ``DatabaseInstance`` and ``AsyncSession``)
arrive through ``InstancePorts``, which the service builds at call time.
"""

import asyncio
import logging
from dataclasses import dataclass
from datetime import datetime
from typing import TYPE_CHECKING, Callable, Dict, Optional

from databricks.sdk import WorkspaceClient
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from src.db.lakebase_instance import lakebase_instance_from_config
from src.services.databricks.lakebase.service_port import LakebaseServicePort
from src.services.databricks.lakebase.table_counts import count_table_rows
from src.utils.databricks_app import database_schema

if TYPE_CHECKING:
    from databricks.sdk.service.database import DatabaseInstance


logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class InstancePorts:
    """Collaborators the instance ops need from the service module, resolved per call."""

    lakebase_available: bool
    databricks_client_id: str
    database_instance_cls: Callable[..., "DatabaseInstance"]
    async_session_cls: Callable[..., AsyncSession]


class InstanceOps:
    """Instance lifecycle and connection checks; reads the service through ``self._svc``."""

    def __init__(self, svc: LakebaseServicePort, ports: InstancePorts) -> None:
        self._svc = svc
        self._ports = ports

    async def create_instance(
        self,
        instance_name: str,
        capacity: str = "CU_1",
        retention_days: int = 14,
        node_count: int = 1,
    ) -> Dict[str, object]:
        """
        Create a new Lakebase instance.

        Args:
            instance_name: Name for the instance
            capacity: Compute capacity (CU_1, CU_2, CU_4)
            retention_days: Backup retention period
            node_count: Number of nodes for HA

        Returns:
            Instance details
        """
        try:
            # Check if Lakebase is available
            if not self._ports.lakebase_available:
                logger.error(
                    "Lakebase features are not available. DatabaseInstance module not found."
                )
                raise NotImplementedError(
                    "Lakebase features are not available in the current environment"
                )

            logger.info("Creating Lakebase instance: %s", instance_name)

            # Check if instance already exists
            existing = await self._svc.get_instance(instance_name)
            if existing and existing.get("state") != "NOT_FOUND":
                logger.info("Instance %s already exists", instance_name)
                return existing

            # Create new instance using service principal
            w = await self._svc.get_workspace_client()
            w.database.create_database_instance(
                self._ports.database_instance_cls(
                    name=instance_name,
                    capacity=capacity,
                    retention_window_in_days=retention_days,
                    node_count=node_count if node_count > 1 else None,
                )
            )

            # Wait for instance to be ready (async polling)
            max_wait_seconds = 300  # 5 minutes
            poll_interval = 10  # Check every 10 seconds
            elapsed = 0

            while elapsed < max_wait_seconds:
                # Re-get workspace client for each check
                w = await self._svc.get_workspace_client()
                status = w.database.get_database_instance(name=instance_name)
                if status.state == "READY":
                    logger.info("Lakebase instance %s is ready", instance_name)
                    break

                logger.info("Waiting for instance to be ready... (%ss)", elapsed)
                await asyncio.sleep(poll_interval)
                elapsed += poll_interval

            # Get final instance details
            w = await self._svc.get_workspace_client()
            final_instance = w.database.get_database_instance(name=instance_name)

            result: Dict[str, object] = {
                "name": final_instance.name,
                "state": final_instance.state,
                "capacity": final_instance.capacity,
                "read_write_dns": final_instance.read_write_dns,
                "created_at": datetime.utcnow().isoformat(),
                "node_count": node_count,
            }

            # Save configuration using repository
            config = await self._svc.get_config()
            config.update(
                {
                    "enabled": True,
                    "instance_name": instance_name,
                    "capacity": capacity,
                    "retention_days": retention_days,
                    "node_count": node_count,
                    "instance_status": "READY",
                    "endpoint": final_instance.read_write_dns,
                    "created_at": result["created_at"],
                }
            )
            await self._svc.save_config(config)

            # Don't auto-migrate here — the migration dialog (streaming endpoint)
            # handles this separately, giving the user control over the strategy
            # and showing real-time progress.

            return result

        except Exception as e:
            error_str = str(e)
            if "workspace limit" in error_str.lower() or "quota" in error_str.lower():
                logger.warning("Quota limit reached: %s", e)
                raise ValueError(
                    "Failed to create database instance because you have hit the workspace limit. Contact Databricks for quota increase."
                ) from e
            logger.exception("Error creating Lakebase instance: %s", e)
            raise

    async def _get_autoscaling_project(
        self, w: WorkspaceClient, instance_name: str
    ) -> Optional[Dict[str, object]]:
        """Look up an autoscaling project by name via PostgresAPI.

        Returns a dict compatible with the provisioned instance format,
        or None if not found.
        """
        try:
            project = w.postgres.get_project(name=f"projects/{instance_name}")
            dns = None
            capacity = None

            if hasattr(project, "status") and project.status:
                s = project.status
                des = getattr(s, "default_endpoint_settings", None)
                if des:
                    min_cu = getattr(des, "autoscaling_limit_min_cu", None)
                    max_cu = getattr(des, "autoscaling_limit_max_cu", None)
                    if min_cu is not None and max_cu is not None:
                        capacity = f"CU_{int(min_cu)}-{int(max_cu)}"

            # Get endpoint DNS from the production branch
            # DatabricksError subclasses OSError (databricks/sdk/errors/base.py),
            # so OSError covers both SDK failures and socket-level failures.
            try:
                found_dns = self._production_dns(w, instance_name)
            except OSError as dns_err:
                logger.debug("Lakebase endpoint lookup skipped: %s", dns_err)
            else:
                if found_dns is not None:
                    dns = found_dns

            return {
                "name": instance_name,
                "state": "AVAILABLE",
                "capacity": capacity,
                "read_write_dns": dns,
                "created_at": None,
                "node_count": None,
                "type": "autoscaling",
            }
        except Exception as e:
            error_str = str(e).lower()
            if "not_found" in error_str or "does not exist" in error_str:
                return None
            raise

    def client_id(self) -> str:
        """The Databricks client id of this app's service principal (``""`` if unset)."""
        return self._ports.databricks_client_id

    def _production_dns(self, w: WorkspaceClient, instance_name: str) -> Optional[str]:
        """The read-write host of the production branch's first endpoint, if any."""
        endpoints = list(
            w.postgres.list_endpoints(
                parent=f"projects/{instance_name}/branches/production"
            )
        )
        for ep in endpoints:
            if hasattr(ep, "status") and ep.status:
                hosts = getattr(ep.status, "hosts", None)
                if hosts and hasattr(hosts, "host") and hosts.host:
                    return str(hosts.host)
        return None

    def _provisioned_instance(
        self, w: WorkspaceClient, instance_name: str
    ) -> Dict[str, object]:
        """The provisioned instance's details; raises if it is not found (caller falls back)."""
        instance = w.database.get_database_instance(name=instance_name)
        return {
            "name": instance.name,
            "state": instance.state,
            "capacity": instance.capacity,
            "read_write_dns": instance.read_write_dns,
            "created_at": (
                instance.created_at if hasattr(instance, "created_at") else None
            ),
            "node_count": (
                instance.node_count if hasattr(instance, "node_count") else 1
            ),
            "type": "provisioned",
        }

    async def get_instance(self, instance_name: str) -> Optional[Dict[str, object]]:
        """
        Get Lakebase instance details (provisioned or autoscaling).

        Tries the provisioned DatabaseAPI first, then falls back to the
        autoscaling PostgresAPI.

        Args:
            instance_name: Name of the instance

        Returns:
            Instance details or None if not found
        """
        try:
            if not self._ports.lakebase_available:
                logger.info(
                    "Lakebase features not available, returning NOT_FOUND state"
                )
                return {
                    "state": "NOT_FOUND",
                    "name": instance_name,
                    "message": "Lakebase not available",
                }

            w = await self._svc.get_workspace_client()

            # Try provisioned instance first
            # NotFound (a DatabricksError, hence an OSError) falls through to autoscaling.
            try:
                provisioned = self._provisioned_instance(w, instance_name)
            except OSError as lookup_err:
                logger.debug("Lakebase endpoint lookup skipped: %s", lookup_err)
            else:
                return provisioned

            # Try autoscaling project
            project_info = await self._svc._get_autoscaling_project(w, instance_name)
            if project_info:
                return project_info

            return {"state": "NOT_FOUND", "name": instance_name}
        except Exception as e:
            logger.exception("Error getting Lakebase instance: %s", e)
            raise

    async def start_instance(self, instance_name: str) -> Dict[str, object]:
        """
        Start a stopped Lakebase instance.

        Args:
            instance_name: Name of the instance to start

        Returns:
            Instance status after start attempt
        """
        try:
            # Check if Lakebase is available
            if not self._ports.lakebase_available:
                logger.error("Lakebase features are not available")
                raise NotImplementedError(
                    "Lakebase features are not available in the current environment"
                )

            logger.info("Starting Lakebase instance %s", instance_name)

            # Get workspace client and start the instance
            w = await self._svc.get_workspace_client()
            w.database.update_database_instance(
                name=instance_name,
                database_instance=self._ports.database_instance_cls(
                    name=instance_name, stopped=False
                ),
                update_mask="stopped",
            )

            # Wait for instance to be ready
            max_wait_seconds = 120  # 2 minutes
            poll_interval = 10
            elapsed = 0

            while elapsed < max_wait_seconds:
                instance = await self._svc.get_instance(instance_name)
                if instance and instance.get("state") == "READY":
                    logger.info("Lakebase instance %s is now ready", instance_name)

                    # Update configuration
                    config = await self._svc.get_config()
                    config["instance_status"] = "READY"
                    await self._svc.save_config(config)

                    return instance

                logger.info("Waiting for instance to start... (%ss)", elapsed)
                await asyncio.sleep(poll_interval)
                elapsed += poll_interval

            return {"state": "STARTING", "message": "Instance is still starting"}

        except Exception as e:
            logger.exception("Error starting Lakebase instance: %s", e)
            raise

    async def check_lakebase_tables(self) -> Dict[str, object]:
        """
        Check what tables exist in Lakebase database.

        Returns:
            List of tables and their row counts
        """
        # Check if Lakebase is available
        if not self._ports.lakebase_available:
            logger.warning("Lakebase features not available")
            return {
                "success": False,
                "error": "Lakebase features not available in current environment",
            }

        config = await self._svc.get_config()
        instance_name = lakebase_instance_from_config(config)
        logger.info("Checking tables in Lakebase instance %s", instance_name)

        # Get instance details
        instance = await self._svc.get_instance(instance_name)
        if not instance or instance.get("state") == "NOT_FOUND":
            return {"success": False, "error": "Instance not found"}

        raw_endpoint = instance.get("read_write_dns")
        if not raw_endpoint:
            return {"success": False, "error": "Instance has no endpoint"}
        endpoint = str(raw_endpoint)

        # Use SPN client_id as PG username (deterministic)
        username = await self._svc.connection_service.get_username()
        cred = await self._svc.connection_service.generate_credentials(instance_name)

        # Create engine using connection service
        engine = await self._svc.connection_service.create_lakebase_engine_async(
            endpoint, username, cred.token
        )

        tables_info = []

        try:
            async with engine.begin() as conn:
                # Query to get all tables in public schema
                result = await conn.execute(text("""
                    SELECT
                        schemaname,
                        tablename
                    FROM pg_tables
                    WHERE schemaname NOT IN ('pg_catalog', 'information_schema')
                    ORDER BY schemaname, tablename;
                """))

                tables = result.fetchall()

                # Get row count for each table
                tables_info.extend(await count_table_rows(conn, tables))

                # The alembic and Kasal-table checks read the listing above:
                # it already names every public table.
                public_tables = {
                    table for schema, table in tables if schema == "public"
                }
                has_alembic = "alembic_version" in public_tables
                kasal_tables = [
                    "users",
                    "groups",
                    "agents",
                    "tasks",
                    "crews",
                    "workflows",
                    "executions",
                    "llm_logs",
                    "configurations",
                ]

                existing_kasal_tables = [
                    name for name in kasal_tables if name in public_tables
                ]

        finally:
            await engine.dispose()

        return {
            "success": True,
            "instance_name": instance_name,
            "endpoint": endpoint,
            "total_tables": len(tables_info),
            "tables": tables_info,
            "has_alembic_version": has_alembic,
            "kasal_tables_found": existing_kasal_tables,
            "kasal_tables_missing": [
                t for t in kasal_tables if t not in existing_kasal_tables
            ],
            "summary": {
                "total_schemas": len(set(t["schema"] for t in tables_info)),
                "public_schema_tables": len(
                    [t for t in tables_info if t["schema"] == "public"]
                ),
                "total_rows": sum(
                    t.get("row_count", 0)
                    for t in tables_info
                    if t.get("row_count", 0) > 0
                ),
            },
        }

    async def test_connection(self, instance_name: str) -> Dict[str, object]:
        """
        Test connection to Lakebase instance and check migration status.

        This method connects directly without requiring Lakebase to be
        already enabled in config, so it works during initial setup.

        Args:
            instance_name: Name of the instance

        Returns:
            Connection test result with migration status
        """
        if not self._ports.lakebase_available:
            raise NotImplementedError(
                "Lakebase features are not available in the current environment"
            )

        # Get instance details (handles both provisioned and autoscaling)
        instance_info = await self._svc.get_instance(instance_name)
        raw_state: object = instance_info.get("state") if instance_info else None
        state = str(getattr(raw_state, "value", raw_state) or "").upper()
        ready_states = {"READY", "AVAILABLE", "RUNNING"}
        if not instance_info or state not in ready_states:
            raise ValueError(
                f"Lakebase instance {instance_name} is in state '{state}'. "
                f"Expected one of: {', '.join(sorted(ready_states))}"
            )

        raw_endpoint = instance_info.get("read_write_dns")
        if not raw_endpoint:
            raise ValueError(f"Lakebase instance {instance_name} has no endpoint")
        endpoint = str(raw_endpoint)

        # Generate temporary token (handles both provisioned and autoscaling)
        cred = await self._svc.connection_service.generate_credentials(instance_name)

        username = await self._svc.connection_service.get_username()
        engine = await self._svc.connection_service.create_lakebase_engine_async(
            endpoint, username, cred.token
        )

        async with self._ports.async_session_cls(engine) as session:
            # Test query
            result = await session.execute(text("SELECT version()"))
            version = result.scalar()

            # Tables in this installation's schema if it exists, else in public
            schema = database_schema()
            schema_result = await session.execute(
                text(
                    "SELECT schema_name FROM information_schema.schemata WHERE schema_name = :s"
                ),
                {"s": schema},
            )
            has_kasal_schema = schema_result.scalar() is not None
            table_result = await session.execute(
                text(
                    "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = :s"
                ),
                {"s": schema if has_kasal_schema else "public"},
            )
            table_count = table_result.scalar()

            # Determine migration status based on schema and table presence
            migration_needed = not has_kasal_schema or table_count == 0
            migration_status = "pending" if migration_needed else "completed"

            return {
                "success": True,
                "version": version,
                "table_count": table_count,
                "instance_name": instance_name,
                "has_kasal_schema": has_kasal_schema,
                "migration_needed": migration_needed,
                "migration_status": migration_status,
            }

    async def get_workspace_info(self) -> Dict[str, object]:
        """
        Get Databricks workspace URL and organization ID for Lakebase links.

        Returns:
            Dictionary with workspace_url and organization_id

        Raises:
            HTTPException: If Lakebase is not enabled
        """
        from src.core.exceptions import BadRequestError

        # Check if Lakebase is enabled
        config = await self._svc.get_config()
        if not config.get("enabled", False):
            raise BadRequestError(
                detail="Lakebase is not enabled. Please configure and enable Lakebase first."
            )

        # Get workspace client
        w = await self._svc.get_workspace_client()

        # Get workspace ID (organization ID)
        workspace_id = w.get_workspace_id()

        # Get workspace URL from config
        workspace_url = w.config.host

        # Clean up the URL
        if workspace_url and workspace_url.endswith("/"):
            workspace_url = workspace_url[:-1]

        return {
            "success": True,
            "workspace_url": workspace_url,
            "organization_id": str(workspace_id),
        }
