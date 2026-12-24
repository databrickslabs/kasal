"""Data self-heal steps: one-off row fixes that must survive redeploys.

These rewrite ROWS, not schema — renames that outlived the code that produced
them, and a seed that shipped with the wrong flag. Each is idempotent and
scoped tightly enough to run on every startup. None catches its own error: the
runner's SAVEPOINT must see it to roll the step back (``self_heal/report.py``).
"""

import logging
import re

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection

from src.db.self_heal.dialect import _conn_is_sqlite
from src.utils.sql_compose import SQL, Dialect, Identifier, Literal
from src.utils.sql_identifiers import validate_identifier

logger = logging.getLogger(__name__)


async def _disable_bi_specialist_crew_memory(conn: AsyncConnection) -> None:
    """Idempotently disable crew/agent memory for the pre-seeded 'bi-specialist'
    workspace. These are deterministic ETL crews (PBI config extraction → UCMV
    generation → validation → deploy) that pass all data via the flow handoff and
    tool configs, NOT via cross-run semantic recall. With memory on, CrewAI
    auto-saves each task's output (incl. the ~174K-char pipeline-config JSON) and
    recalls it workspace-wide into every later agent prompt — overflowing the
    model's context window (200K), which forces a fallback to a larger model and
    stalls the HITL approval gate. The seed now ships memory=False, but the seeder
    is insert-only (it skips a group that already exists), so DBs seeded before
    this change keep memory on. This self-heals them. Safe to run every startup —
    it only flips rows that are still True, scoped to the bi-specialist group."""
    is_sqlite = _conn_is_sqlite(conn)
    for table in ("crews", "agents"):
        # The table name is used bare (it cannot be a bound parameter); the
        # values are bound, so SQLAlchemy renders the booleans per dialect.
        name = Identifier(validate_identifier(table, "table name"), quote=False)
        if is_sqlite:
            table_info_sql = SQL("PRAGMA table_info({t})").format(t=name)
            res = await conn.exec_driver_sql(table_info_sql.render("sqlite"))
            cols = {row[1] for row in res.fetchall()}
            if "memory" not in cols or "group_id" not in cols:
                continue  # table/columns not present yet (fresh DB handled by seed)
        update_sql = SQL(
            "UPDATE {t} SET memory = :off WHERE group_id = :group AND memory = :on"
        ).format(t=name)
        dialect: Dialect = "sqlite" if is_sqlite else "postgresql"
        await conn.execute(
            text(update_sql.render(dialect)),
            {"off": False, "group": "bi-specialist", "on": True},
        )
    logger.info("Ensured bi-specialist crews/agents have memory disabled")


async def _heal_personal_group_names(conn: AsyncConnection) -> None:
    """One-time data heal for the workspace→teamspace rename: auto-created
    personal groups persisted the old display name ("Personal Workspace - …")
    in groups.name, which surfaces in the admin group list. The personal tenant
    is now the "Personal Space" (it is not a teamspace), so rewrite the prefix
    in place. Idempotent (the WHERE prefix no longer matches after the first
    run) and DML-only, so it also runs on deployments where DDL is unavailable."""
    res = await conn.exec_driver_sql(
        "UPDATE \"groups\" SET name = REPLACE(name, 'Personal Workspace', 'Personal Space') "
        "WHERE name LIKE 'Personal Workspace%'"
    )
    renamed = getattr(res, "rowcount", 0) or 0
    if renamed > 0:
        logger.info(f"Renamed {renamed} personal group(s) to 'Personal Space'")


#: The engineconfig keys that existed before the crewai→kasal rename. The heal
#: below is scoped to these, and must stay scoped: `crewai` is a REAL engine
#: name again, so an unscoped rewrite would silently un-select it on every boot.
_LEGACY_ENGINE_CONFIG_KEYS = (
    "flow_enabled",
    "otel_app_telemetry_enabled",
    "otel_app_telemetry_log_level",
)
#: The engineconfig rename, with the legacy keys written in as literals: they
#: are module constants, so the text is the same one the heal always ran.
_ENGINE_CONFIG_HEAL_SQL = SQL(
    "UPDATE engineconfig SET engine_name = 'kasal' "
    "WHERE engine_name = 'crewai' AND config_key IN ({keys})"
).format(
    keys=SQL(", ").join(Literal(key) for key in _LEGACY_ENGINE_CONFIG_KEYS),
)


async def _heal_engine_config_names(conn: AsyncConnection) -> None:
    """One-time data heal for the crewai→kasal engine rename: engine_configs
    rows persisted engine_name='crewai' (the legacy name of what is now the
    kasal engine). Rewrite in place so lookups keyed on 'kasal' find them.
    Idempotent (the WHERE no longer matches after the first run) and DML-only,
    so it also runs on deployments where DDL is unavailable.

    SCOPED to the keys that predate the rename. CrewAI is a selectable engine
    again, so `engine_name = 'crewai'` is once more a legitimate value; an
    unscoped UPDATE here would rewrite a live CrewAI configuration to `kasal`
    at every startup, and the symptom — "the engine keeps switching back" —
    would point nowhere near this function."""
    res = await conn.exec_driver_sql(_ENGINE_CONFIG_HEAL_SQL.render("postgresql"))
    renamed = getattr(res, "rowcount", 0) or 0
    if renamed > 0:
        logger.info(f"Renamed {renamed} engineconfig row(s) from 'crewai' to 'kasal'")


#: Genie One's Beta and GA paths. Literal copies of GENIE_ONE_BETA_PATH and
#: GENIE_ONE_PATH in services/mcp/mcp_client/databricks_presets (src.db may not
#: import services); a unit test keeps the two pairs equal.
_GENIE_ONE_BETA_PATH = "/api/2.0/mcp/genie"
_GENIE_ONE_GA_PATH = "/ai-gateway/mcp-services/system.ai.genie_one_mcp"
#: Exactly ``<scheme>://<host>/api/2.0/mcp/genie`` with an optional trailing
#: slash: never a per-space ``/genie/{id}`` row, a query string, or a path with
#: anything in front of ``/api``.
_GENIE_ONE_BETA_URL = re.compile(r"^(https?://[^/?#\s]+)/api/2\.0/mcp/genie/?$")
_DATABRICKS_MCP_AUTH_TYPES = ("databricks_obo", "databricks_spn")


async def _migrate_genie_one_mcp_urls(conn: AsyncConnection) -> None:
    """Re-point Genie One registrations from the Beta endpoint to the GA one.

    Databricks retires the Beta workspace-wide Genie MCP on 2026-10-31. Rows
    registered from the catalog before the move point at ``{host}/api/2.0/mcp/genie``;
    this rewrites them to ``{host}/ai-gateway/mcp-services/system.ai.genie_one_mcp``
    on the same host, in every tenant, with no admin action. It also sets a
    Databricks ``auth_type``: the runtime treats any ``/api/2.0/mcp/`` URL as
    Databricks-hosted, but sends Databricks credentials to an AI Gateway URL only
    when ``auth_type`` is ``databricks_obo`` or ``databricks_spn``. A row that
    already has one keeps it; anything else becomes ``databricks_obo``, what the
    catalog registers. Name and scope are untouched.

    Idempotent: a migrated row no longer matches. DML only. A failure raises
    into the step's SAVEPOINT, so no row is left half-moved.
    """
    rows = (
        await conn.execute(
            text(
                "SELECT id, server_url, auth_type FROM mcp_servers "
                "WHERE server_url LIKE :bare OR server_url LIKE :slash"
            ),
            {
                "bare": f"%{_GENIE_ONE_BETA_PATH}",
                "slash": f"%{_GENIE_ONE_BETA_PATH}/",
            },
        )
    ).fetchall()
    moves = []
    for row_id, server_url, auth_type in rows:
        match = _GENIE_ONE_BETA_URL.match(server_url or "")
        if not match:
            continue
        if auth_type not in _DATABRICKS_MCP_AUTH_TYPES:
            auth_type = "databricks_obo"
        moves.append(
            {
                "url": match.group(1) + _GENIE_ONE_GA_PATH,
                "auth": auth_type,
                "id": row_id,
            }
        )
    migrated = len(moves)
    if moves:
        await conn.execute(
            text(
                "UPDATE mcp_servers SET server_url = :url, auth_type = :auth "
                "WHERE id = :id"
            ),
            moves,
        )
        logger.info(
            "Moved %s Genie One MCP registration(s) to the GA endpoint", migrated
        )


async def _assign_personal_workspace_ids(conn: AsyncConnection) -> None:
    """Preserve unambiguous IDs; stop granting ambiguous historical scopes.

    No application data is moved or deleted. A legacy scope derived by multiple
    existing accounts is left for explicit administrator reconciliation, while
    affected accounts receive empty personal workspaces. Repeated runs preserve
    those allocations. SQLAlchemy binds work on SQLite and asyncpg alike.
    """

    from collections import Counter
    from uuid import uuid4

    from sqlalchemy import text

    from src.utils.user_context import GroupContext, clear_membership_cache

    rows = (
        await conn.execute(
            text(
                "SELECT id, email, personal_group_id FROM users ORDER BY created_at, id"
            )
        )
    ).fetchall()
    legacy_by_user = {
        row[0]: GroupContext.generate_individual_group_id(row[1]) for row in rows
    }
    # Opaque allocations have never used the email-derived scope. A new
    # account with a colliding email must not evict an established owner.
    counts = Counter(
        legacy_by_user[user_id]
        for user_id, email, stored in rows
        if not stored
        or stored == legacy_by_user[user_id]
        or stored.startswith(legacy_by_user[user_id] + "_")
    )
    ambiguous = {gid for gid, count in counts.items() if count > 1}
    taken = {row[2] for row in rows if row[2]}
    assignments: list[dict[str, str]] = []
    cleared: list[str] = []
    for user_id, email, stored in rows:
        legacy = legacy_by_user[user_id]
        if stored and stored not in ambiguous:
            continue
        if not stored and legacy not in ambiguous and legacy not in taken:
            chosen = legacy
        else:
            chosen = f"user_{uuid4().hex}"
            while chosen in taken:
                chosen = f"user_{uuid4().hex}"
        assignments.append({"chosen": chosen, "user_id": user_id})
        taken.add(chosen)
        cleared.append(email)
    if assignments:
        await conn.execute(
            text("UPDATE users SET personal_group_id = :chosen WHERE id = :user_id"),
            assignments,
        )
    for email in cleared:
        clear_membership_cache(email)
    for legacy in sorted(ambiguous):
        logger.warning(
            "Ambiguous personal workspace %s is no longer assigned to a user. "
            "Historical data is retained and requires administrator ownership review.",
            legacy,
        )
