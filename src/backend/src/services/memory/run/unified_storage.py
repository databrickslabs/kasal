"""Which ``StorageBackend`` a run's memory reads and writes, and at what scope.

``CrewMemoryService.create_unified_storage`` hands the teamspace's backend row
here: the nested Databricks/Lakebase settings are parsed, the tenant group is
resolved, and the READ scope is decided from the chat "Workspace memory"
switch, before ``MemoryBackendFactory`` builds the backend. ``None`` means the
DEFAULT configuration applies and the caller builds the local SQLite store.
"""

from dataclasses import dataclass
from typing import Dict, Mapping, Optional

from src.core.logger import LoggerManager
from src.schemas.memory_backend import MemoryBackendConfig
from src.services.memory.storage.factory import MemoryBackendFactory

logger = LoggerManager.get_instance().crew


@dataclass(frozen=True)
class _ReadScope:
    """Who a run's memory belongs to and how wide its recall reaches."""

    group_id: str
    job_id: Optional[str]
    workspace_wide: bool
    session_scope_id: Optional[str]


def _optional_str(value: object) -> Optional[str]:
    """``value`` as a string, keeping ``None`` as ``None``."""
    return None if value is None else str(value)


def _parse_backend_settings(memory_backend_config: Dict[str, object]) -> None:
    """Turn the row's nested Databricks/Lakebase dicts into their settings models."""
    databricks = memory_backend_config.get("databricks_config")
    if isinstance(databricks, dict):
        from src.schemas.memory_backend import DatabricksMemoryConfig

        memory_backend_config["databricks_config"] = DatabricksMemoryConfig(
            **databricks
        )

    lakebase = memory_backend_config.get("lakebase_config")
    if isinstance(lakebase, dict):
        from src.schemas.memory_backend import LakebaseMemoryConfig

        memory_backend_config["lakebase_config"] = LakebaseMemoryConfig(**lakebase)


def _read_scope(run_config: Mapping[str, object], crew_id: str) -> _ReadScope:
    """The tenant group, the run's job id and the READ scope for this run."""
    job_id = _optional_str(run_config.get("execution_id") or run_config.get("job_id"))
    if job_id:
        logger.info(
            "Using job_id=%s as session_id for short-term-scoped queries",
            job_id,
        )

    group_id = str(run_config.get("group_id") or "")
    if not group_id and crew_id and "_crew_" in crew_id:
        group_id = crew_id.split("_crew_")[0]

    # READ scope, driven by the chat "Workspace memory" switch:
    #
    #   ON  (the default, and what every non-chat execution gets)
    #       → filter on group_id. Recall spans the workspace.
    #   OFF → filter on group_id + session_id. Recall is confined to the
    #       current conversation.
    #
    # This used to be hardcoded to workspace-wide, so the switch changed the
    # log line and nothing else. crew_id is NEVER a read-scoping key either
    # way — it is a hash of crew STRUCTURE that changes with every chat
    # prompt, so scoping reads by it walls each run off from its own history.
    workspace_scope = run_config.get("memory_workspace_scope")
    workspace_wide = True if workspace_scope is None else bool(workspace_scope)
    # The chat session id is the session partition key, because it is stable
    # across the turns of one conversation; job_id (per run) is the fallback
    # for non-chat executions, which run workspace-wide anyway.
    session_scope_id = _optional_str(run_config.get("session_id"))
    logger.info(
        "Memory read scope: %s (group=%s, session=%s, crew_id=%s)",
        "workspace" if workspace_wide else "session",
        group_id,
        session_scope_id or job_id,
        crew_id,
    )
    return _ReadScope(group_id, job_id, workspace_wide, session_scope_id)


async def build_unified_storage(
    run_config: Mapping[str, object],
    user_token: Optional[str],
    memory_backend_config: Dict[str, object],
    crew_id: str,
    embedder: object,
) -> Optional[object]:
    """Build the unified ``StorageBackend`` for this crew.

    Args:
        run_config: The run's configuration (group, execution and session ids,
            the "Workspace memory" switch).
        user_token: The user's token, for backends that act on their behalf.
        memory_backend_config: Memory backend configuration (dict from DB).
            Its nested Databricks/Lakebase dicts are parsed in place.
        crew_id: Deterministic crew identifier (already group-scoped).
        embedder: Embedder callable or provider config dict.

    Returns:
        A ``StorageBackend`` instance, or ``None`` when the DEFAULT
        configuration applies — the caller then builds the local SQLite
        store (see ``_build_local_storage``).
    """
    _parse_backend_settings(memory_backend_config)
    memory_config = MemoryBackendConfig(**memory_backend_config)

    logger.info(
        "Creating unified memory storage for crew %s (backend=%s)",
        crew_id,
        memory_config.backend_type,
    )
    scope = _read_scope(run_config, crew_id)
    storage: Optional[object] = await MemoryBackendFactory.create_unified_storage(
        config=memory_config,
        crew_id=crew_id,
        group_id=scope.group_id,
        embedder=embedder,
        user_token=user_token,
        job_id=scope.job_id,
        workspace_wide=scope.workspace_wide,
        session_scope_id=scope.session_scope_id,
    )
    return storage
