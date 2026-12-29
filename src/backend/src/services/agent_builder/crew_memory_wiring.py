"""Wire a crew's memory: backend config, storage directory and unified Memory.

Steps 5-8 of ``CrewPreparation._create_crew``, plus the summary it logs once the
crew kwargs are final. The backend config comes from the database through
``CrewMemoryService``; a crew whose memory is on but has no stored config gets
the default (local SQLite) backend.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Mapping, Optional

from src.core.logger import LoggerManager
from src.schemas.memory_backend import MemoryBackendConfig
from src.services.execution.config.crew_config_builder import CrewConfigBuilder
from src.services.memory.run.crew_memory import CrewMemoryService

logger = LoggerManager.get_instance().crew

_RULE = "=" * 80
# Backends that embed with the crew's custom embedder rather than its own.
_CUSTOM_EMBEDDER_BACKENDS = ("databricks", "lakebase")


@dataclass
class MemoryWiring:
    """The crew kwargs after memory wiring, and what the later steps need."""

    crew_kwargs: dict[str, object]
    backend_config: Optional[dict[str, object]]
    disable_memory: bool


async def _fetch_backend_config(
    memory_service: CrewMemoryService, memory_setting: object
) -> Optional[dict[str, object]]:
    """The stored backend config, or the default one when memory is on."""
    backend_config: Optional[dict[str, object]] = None
    if memory_setting:
        logger.info(
            "Memory is enabled - fetching memory backend config from database..."
        )
        backend_config = await memory_service.fetch_memory_backend_config()
        if backend_config:
            logger.info(
                "Successfully fetched memory backend config: %s",
                backend_config.get("backend_type"),
            )
        else:
            logger.warning("fetch_memory_backend_config returned None")
    else:
        logger.info(
            "Skipping memory backend fetch: memory_enabled=%s, "
            "should_disable_memory=%s",
            memory_setting,
            not memory_setting,
        )
    if not backend_config and memory_setting:
        backend_config = {"backend_type": "default"}
        logger.info("Created default memory backend configuration (local SQLite store)")
    return backend_config


async def _configure_unified_memory(
    crew_kwargs: dict[str, object],
    memory_service: CrewMemoryService,
    backend_config: dict[str, object],
    crew_id: str,
    custom_embedder: object,
) -> dict[str, object]:
    """Build the unified storage and bind the crew's ``Memory`` to it."""
    backend_type = backend_config.get("backend_type")
    embedder_for_backend = (
        custom_embedder
        if backend_type in _CUSTOM_EMBEDDER_BACKENDS
        else crew_kwargs.get("embedder")
    )
    logger.info(
        "Creating unified storage (backend=%s, custom_embedder=%s)",
        backend_type,
        embedder_for_backend is not None,
    )
    unified_storage = await memory_service.create_unified_storage(
        backend_config, crew_id, embedder_for_backend
    )
    logger.info(
        "Unified storage: %s",
        type(unified_storage).__name__ if unified_storage else "crewai-default",
    )
    memory_config = MemoryBackendConfig.model_validate(backend_config)
    # Resolve the optional memory-analysis LLM override into a fully configured
    # instance (provider prefix + creds) so the engine's Memory doesn't fall back
    # to an unconfigured OpenAI LLM and 401.
    memory_llm_override = await memory_service.resolve_memory_llm_override(
        memory_config
    )
    return memory_service.configure_crew_memory_components(
        crew_kwargs,
        memory_config,
        unified_storage,
        crew_id,
        custom_embedder,
        memory_llm_override=memory_llm_override,
    )


async def wire_crew_memory(
    crew_kwargs: dict[str, object],
    memory_service: CrewMemoryService,
    config_builder: CrewConfigBuilder,
    custom_embedder: object,
) -> MemoryWiring:
    """Fetch the memory backend, set up storage and configure unified memory.

    Memory is enabled by default: a crew kwargs without ``memory`` counts as on.
    A stored config that is inactive or of type ``disabled`` turns memory off.
    """
    memory_setting = crew_kwargs.get("memory", True)
    disable_memory = not memory_setting
    logger.info(_RULE)
    logger.info("MEMORY BACKEND CONFIGURATION FLOW")
    logger.info(_RULE)
    logger.info("crew_kwargs['memory'] = %s", crew_kwargs.get("memory"))
    logger.info("memory_enabled = %s", memory_setting)
    logger.info("should_disable_memory = %s", disable_memory)

    backend_config = await _fetch_backend_config(memory_service, memory_setting)
    crew_id = memory_service.generate_crew_id()
    memory_service.setup_storage_directory(crew_id, backend_config)

    if config_builder.check_memory_disabled_by_backend_config(backend_config):
        crew_kwargs["memory"] = False
        disable_memory = True
        logger.info(
            "Found 'Disabled Configuration' - ignoring database config and using "
            "default memory"
        )

    memory_enabled = crew_kwargs.get("memory", True) and not disable_memory
    logger.info(
        "Step 8 - Configure unified memory: memory_enabled=%s, "
        "memory_backend_config=%s",
        memory_enabled,
        backend_config is not None,
    )
    if memory_enabled and backend_config:
        crew_kwargs = await _configure_unified_memory(
            crew_kwargs, memory_service, backend_config, crew_id, custom_embedder
        )
    return MemoryWiring(crew_kwargs, backend_config, disable_memory)


def _memory_index(db_config: object) -> object:
    """The Databricks memory index of a ``databricks_config``, dict or model."""
    if isinstance(db_config, dict):
        return db_config.get("memory_index")
    return getattr(db_config, "memory_index", None)


def log_memory_summary(
    crew_kwargs: Mapping[str, object],
    backend_config: Optional[Mapping[str, object]],
) -> None:
    """Log the backend and the unified Memory the crew will be built with."""
    logger.info(_RULE)
    logger.info("MEMORY BACKEND SUMMARY (FINAL)")
    logger.info(_RULE)
    actual_backend = (
        backend_config.get("backend_type", "unknown")
        if backend_config
        else "default (local SQLite)"
    )
    logger.info("Backend Type: %s", actual_backend)
    resolved_memory = crew_kwargs.get("memory")
    logger.info(
        "Unified Memory: %s",
        (
            type(resolved_memory).__name__
            if resolved_memory not in (True, False, None)
            else resolved_memory
        ),
    )
    if backend_config and backend_config.get("backend_type") == "databricks":
        db_config = backend_config.get("databricks_config")
        if db_config:
            memory_index = _memory_index(db_config)
            logger.info("Databricks unified memory index: %s", memory_index or "N/A")
    logger.info(_RULE)
