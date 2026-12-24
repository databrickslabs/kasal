"""The schema self-heal as the services see it: run it, and read what it left.

The heal itself lives in ``src/db/self_heal/``, below the models, so it takes the
table metadata as an argument. :func:`heal_schema` supplies the models'
``Base.metadata``, so service callers never handle it.

The report is kept where the heal runs (``src/db/self_heal/report.py``); routers
may not import ``src.db`` (import-linter), so the health router reads it here.
Step names only, never error text: the endpoint needs no identity, and the
causes (table and role names) belong in the startup log.
"""

from typing import Union

from sqlalchemy.ext.asyncio import AsyncConnection

from src.db.self_heal.report import HealGap, schema_heal_summary
from src.models.all_models import Base


async def heal_schema(
    conn: AsyncConnection, *, record: bool = True
) -> tuple[HealGap, ...]:
    """Run the idempotent schema repair over every model table on ``conn``."""
    from src.db.session import run_schema_self_heal  # the heal's public path

    return await run_schema_self_heal(conn, metadata=Base.metadata, record=record)


def schema_heal_status() -> dict[str, Union[str, list[str]]]:
    """``status`` ("ok", "incomplete" or "not_run"), ``failed_steps``, ``databases``."""
    return schema_heal_summary()
