"""Create the target schema of a metric-view run, once per run.

A leaf module: the deployer and the source-layer deploy both create the schema before their views.
"""

from __future__ import annotations

import logging

from src.services.tools.metric_view_deployer_utils.sql_helpers import (
    SqlRunner,
    sql_name,
)

logger = logging.getLogger(__name__)


def ensure_target_schema(runner: SqlRunner, cat: str, sch: str) -> None:
    """Create the target schema once per run (failure is logged, not fatal)."""
    result = runner(f"CREATE SCHEMA IF NOT EXISTS {sql_name(cat)}.{sql_name(sch)}")
    if not result.get("success"):
        logger.warning("[MVDeployer] Could not ensure schema: %s", result.get("error"))
    else:
        logger.info("[MVDeployer] Schema %s.%s ensured", cat, sch)
