"""Resolve a stored JSON-Schema name to a Pydantic model class.

Schemas are the catalog domain's data, so the lookup goes through
``SchemaService``; the conversion itself lives in ``schema_converter``. Kept out
of the execution kernel and the agent_builder path package so the kernel can
resolve ``output_pydantic`` without importing either.
"""

from typing import Optional, Type

from pydantic import BaseModel

from src.core.exceptions import NotFoundError
from src.core.logger import LoggerManager
from src.services.catalog.schema_converter import build_model_from_schema

logger = LoggerManager.get_instance().crew


async def get_pydantic_class_from_name(schema_name: str) -> Optional[Type[BaseModel]]:
    """
    Get a Pydantic model class by its name from the schema database.

    The JSON-Schema→Pydantic conversion itself lives in ``schema_converter`` and
    is shared with inline (non-DB) schemas — a deep-research task mints its
    envelope per run and has no row to look up.

    Args:
        schema_name: Name of the schema to retrieve

    Returns:
        Pydantic model class if found, else None
    """
    logger.info("Looking up schema '%s' in the database", schema_name)

    try:
        # Schemas are the catalog domain's data, so go through its SERVICE rather
        # than building SchemaRepository here — agent_builder does not own that
        # repository (see tests/unit/architecture/test_service_repository_ownership.py).
        from src.db.session import routed_scoped_session
        from src.services.catalog.schemas import SchemaService

        try:
            async with routed_scoped_session() as session:
                schema = await SchemaService(session).get_schema_by_name(schema_name)
        except NotFoundError:
            logger.warning("Schema '%s' not found in database", schema_name)
            return None

        schema_def = schema.schema_definition
        if not schema_def or not isinstance(schema_def, dict):
            logger.error(
                "Invalid schema definition for '%s': %s", schema_name, schema_def
            )
            return None

        return build_model_from_schema(schema_name, schema_def)

    except (
        Exception
    ) as e:  # noqa: BLE001 — a schema lookup failure must not fail the crew build; the task runs without a model
        logger.exception(
            "Error getting Pydantic model class for '%s': %s", schema_name, e
        )
        return None
    finally:
        pass
