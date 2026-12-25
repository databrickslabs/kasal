"""Await and verify installation defaults before accepting the first request."""

from typing import List, Optional

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from src.core.logger import get_logger
from src.db.session import async_session_factory
from src.models.model_config import ModelConfig
from src.models.template import PromptTemplate
from src.models.tool import Tool
from src.seeds.errors import SeedingError
from src.seeds.seed_runner import run_all_seeders

logger = get_logger(__name__)


async def seed_installed_database() -> None:
    """Use the already-activated Lakebase factory, including in imported seeders.

    Blocks startup (raises) when an ESSENTIAL seeder failed or its table is
    still empty: a fresh install has nothing to fall back on. A failure in any
    other seeder (demo crews, skills, schemas...) is logged as an error and the
    app starts anyway, without that content.
    """
    logger.info("Seeding the installed Lakebase database before accepting requests")
    failure: Optional[SeedingError] = None
    try:
        await run_all_seeders()
    except SeedingError as e:
        failure = e
    if failure is not None:
        essential = failure.essential_failures()
        if essential:
            raise RuntimeError(
                "Lakebase initialization incomplete: essential seeder(s) "
                f"{', '.join(essential)} failed. {failure}"
            ) from failure
        # The runner already logged each failure with its traceback.
        logger.error(
            "Non-essential seeding failed on the installed database (%s); "
            "starting without that content",
            failure,
        )
    # Verify usable defaults from a fresh session so an uncommitted/failed seed
    # cannot report readiness.
    async with async_session_factory() as session:
        missing = await _tables_without_defaults(session)
    if missing:
        raise RuntimeError(
            f"Lakebase initialization incomplete: {', '.join(missing)} "
            f"{'has' if len(missing) == 1 else 'have'} no seeded defaults. "
            "Check the preceding seeder errors."
        )
    logger.info("Lakebase installation defaults verified")


_ESSENTIAL_DEFAULTS = (ModelConfig, PromptTemplate, Tool)


async def _tables_without_defaults(session: AsyncSession) -> List[str]:
    """The essential tables that hold no row yet, asked in ONE query."""
    result = await session.execute(
        select(
            *(
                select(model.id).exists().label(model.__tablename__)
                for model in _ESSENTIAL_DEFAULTS
            )
        )
    )
    return [
        model.__tablename__
        for model, present in zip(_ESSENTIAL_DEFAULTS, result.one(), strict=True)
        if not present
    ]
