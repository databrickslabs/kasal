"""Enable Lakebase for a workspace and reconcile its schema.

``EnableFlow`` holds the body behind ``LakebaseService.enable_lakebase``. The
service keeps the public method as a facade. Service collaborators are read
through ``self._svc`` so test patches on the service instance still apply.
"""

import logging
from typing import TYPE_CHECKING, Dict, Optional

from src.services.databricks.lakebase.schema_health import heal_schema

if TYPE_CHECKING:
    from src.services.databricks.lakebase.service import LakebaseService

logger = logging.getLogger(__name__)


class EnableFlow:
    """Enable Lakebase: connect, then reconcile the schema non-destructively."""

    def __init__(self, svc: "LakebaseService") -> None:
        self._svc = svc

    async def enable_lakebase(
        self, instance_name: str, endpoint: str, expand_schema: bool = False
    ) -> Dict[str, object]:
        # Get current config
        """
        Enable Lakebase without performing data migration.
        This sets the 'enabled' flag in configuration and connects to Lakebase.

        Args:
            instance_name: Name of the Lakebase instance
            endpoint: Lakebase connection endpoint
            expand_schema: When True, additionally run a NON-DESTRUCTIVE schema
                reconcile on the target — create any missing tables/columns
                (e.g. powerbi_extraction added since the instance was
                provisioned) WITHOUT dropping anything. When False (default),
                connect to the existing schema exactly as-is and create nothing.

        Returns:
            Success status + config (plus schema_reconcile when expand_schema)
        """
        config = await self._svc.get_config()

        # PREFLIGHT GATE: only connect if diagnostics pass. Databricks Apps do not
        # restart, so a schema the app SP cannot manage (e.g. tables orphaned by an
        # app delete+recreate) would 500 every request with no way to self-heal.
        # Refuse to flip the 'enabled' flag in that case and return the remediation,
        # so the app keeps running on its current database instead of breaking.
        # (auto_fixable = owned tables missing columns still reports 'healthy'; the
        # self-heal below adds those columns on connect.)
        from src.services.databricks.lakebase.preflight import preflight_via_service

        preflight = await preflight_via_service(self._svc, instance_name)
        if preflight.get("status") != "healthy":
            return {
                "success": False,
                "message": (
                    "Lakebase not connected: preflight diagnostics did not pass. "
                    "Fix the reported issue, then connect again."
                ),
                "preflight": preflight,
                "config": config,  # unchanged — 'enabled' NOT flipped
            }

        # Update config with instance details
        config["instance_name"] = instance_name
        config["endpoint"] = endpoint
        config["enabled"] = True
        config["migration_completed"] = True  # Mark as ready even without migration

        # Save updated config
        await self._svc.save_config(config)

        result: Dict[str, object] = {
            "success": True,
            "message": "Lakebase enabled successfully. Next request will use Lakebase.",
            "config": config,
            "preflight": preflight,
        }

        if not expand_schema:
            # Plain connect: do NOT create tables, but DO reconcile COLUMNS now.
            result["schema_reconcile"] = await self._reconcile_columns_on_connect(
                instance_name, endpoint
            )
            return result

        reconcile_status = await self._expand_schema_on_enable(instance_name, endpoint)

        # The message must match what actually happened. It previously claimed
        # "schema expanded" unconditionally, including when the reconcile was
        # partial or skipped entirely — so the UI showed success while a table or
        # column was missing, and the gap only surfaced later as a 500 on whatever
        # first needed it.
        if reconcile_status == "reconciled":
            result["message"] = (
                "Lakebase enabled and existing schema expanded (missing "
                "tables/columns created). Next request will use Lakebase."
            )
        else:
            result["message"] = (
                "Lakebase enabled, but the schema could not be fully reconciled "
                f"({reconcile_status}). Some tables or columns may be missing — see "
                "the app logs. Features that use them will fail until resolved."
            )
        result["schema_reconcile"] = reconcile_status
        return result

    async def _reconcile_columns_on_connect(
        self, instance_name: str, endpoint: str
    ) -> str:
        # Databricks Apps never restart, so the startup self-heal never runs
        # for a runtime connect — a column added since the instance was
        # provisioned (e.g. executionhistory.harness) would otherwise stay
        # missing until a redeploy and 500 every request. run_schema_self_heal
        # is idempotent and non-destructive (ADD COLUMN IF NOT EXISTS) and only
        # succeeds on tables the app SP owns; on a not-yet-owned schema it is a
        # safe no-op (the preflight surfaces the ownership fix). Best-effort.
        try:
            cred = await self._svc.connection_service.generate_credentials(
                instance_name
            )
            pg_user = await self._svc.connection_service.get_username()
            lakebase_engine = (
                await self._svc.connection_service.create_lakebase_engine_async(
                    endpoint, pg_user, cred.token
                )
            )
            try:
                async with lakebase_engine.begin() as conn:
                    await self._svc.schema_service.set_search_path_async(conn)
                    gaps = await heal_schema(conn)
                logger.info(
                    "Lakebase columns reconciled on connect (%d gap(s))", len(gaps)
                )
                return "partial" if gaps else "reconciled"
            finally:
                await lakebase_engine.dispose()
        except Exception as heal_err:  # noqa: BLE001 — never block enable
            logger.warning(
                "Lakebase column reconcile on connect skipped (non-fatal): %s", heal_err
            )
            return "skipped"

    async def _expand_schema_on_enable(self, instance_name: str, endpoint: str) -> str:
        # Reconcile the schema NON-DESTRUCTIVELY so an EXISTING Kasal
        # Lakebase gains any tables/columns added since it was provisioned.
        # recreate=False → CREATE SCHEMA IF NOT EXISTS (never DROP); and
        # create_tables_async uses CREATE TABLE IF NOT EXISTS (checkfirst) — a
        # fully-provisioned instance is a cheap no-op and existing data is safe.
        # Best-effort: a reconcile failure must not block enabling Lakebase.
        try:
            cred = await self._svc.connection_service.generate_credentials(
                instance_name
            )
            pg_user = await self._svc.connection_service.get_username()
            lakebase_engine = (
                await self._svc.connection_service.create_lakebase_engine_async(
                    endpoint, pg_user, cred.token
                )
            )
            try:
                await self._svc.schema_service.create_schema_async(
                    lakebase_engine, pg_user, recreate=False
                )
                async with lakebase_engine.begin() as conn:
                    await self._svc.schema_service.set_search_path_async(conn)

                # TABLES and COLUMNS are reconciled INDEPENDENTLY. Table creation
                # can fail for reasons that say nothing about the columns — e.g.
                # `type "vector" does not exist` on an instance without pgvector —
                # and when these shared one try block, that single error skipped
                # the column pass entirely. The live app then 500'd on
                # `agents.thinking_budget_tokens` and `executionhistory.*`, which
                # the column pass would have added.
                table_error: Optional[Exception] = None
                try:
                    await self._svc.schema_service.create_tables_async(lakebase_engine)
                except Exception as exc:  # noqa: BLE001 — columns still worth doing
                    table_error = exc
                    logger.warning(
                        "Lakebase table creation incomplete, continuing to the column reconcile: %s",
                        exc,
                    )

                # create_tables_async is CREATE TABLE IF NOT EXISTS: an existing
                # table keeps its column list, so a column added to a model later
                # never lands here (modelconfig.thinking_budget_tokens was missing on
                # a live Lakebase and 500'd every model-catalogue read while this
                # path said "schema expanded"). The self-heal reconciles COLUMNS.
                async with lakebase_engine.begin() as conn:
                    gaps = await heal_schema(conn)

                if table_error is None and not gaps:
                    logger.info(
                        "Lakebase schema expanded on enable (missing tables AND "
                        "columns created non-destructively)"
                    )
                    return "reconciled"
                logger.warning(
                    "Lakebase schema partly reconciled: table error %s, "
                    "%d self-heal gap(s)",
                    table_error,
                    len(gaps),
                )
                return "partial"
            finally:
                await lakebase_engine.dispose()
        except Exception as reconcile_err:  # noqa: BLE001 — never block enable
            logger.warning(
                "Lakebase schema expand on enable skipped (non-fatal): %s",
                reconcile_err,
            )
            return "skipped"
