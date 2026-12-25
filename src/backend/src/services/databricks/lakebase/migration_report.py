"""Outcome record and log report for the non-streaming Lakebase migration.

Logging only, and no patched service-module names, so it can live apart from
``service.py`` without changing what a test sees on the service.
"""

import logging
from dataclasses import dataclass
from typing import Dict, List

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class CopyOutcome:
    """What copying every table produced."""

    migrated_tables: List[Dict[str, object]]
    failed_tables: List[Dict[str, str]]
    total_rows: int
    duration: float


def log_migration_result(
    instance_name: str,
    total_tables: int,
    outcome: CopyOutcome,
    migration_success: bool,
) -> None:
    """Log the closing banner: success or the list of failed tables, then the summary."""
    failed_count = total_tables - len(outcome.migrated_tables)
    logger.info("=" * 80)
    if migration_success:
        logger.info("🎉 LAKEBASE MIGRATION COMPLETED SUCCESSFULLY!")
        logger.info(
            "🔄 Lakebase has been automatically enabled - all future database operations will use Lakebase"
        )
    else:
        logger.warning(
            "⚠️  LAKEBASE MIGRATION COMPLETED WITH ERRORS! %d table(s) failed.",
            failed_count,
        )
        logger.warning("")
        logger.warning("Failed tables:")
        for failed in outcome.failed_tables:
            logger.warning(
                "  • %s: %s - %s",
                failed["table"],
                failed["error_type"],
                failed["error"],
            )
        logger.warning("⚠️  Lakebase was NOT enabled due to migration errors")
    logger.info("📊 Summary:")
    logger.info(
        "  • Tables migrated: %d/%d", len(outcome.migrated_tables), total_tables
    )
    logger.info("  • Total rows: %s", format(outcome.total_rows, ","))
    logger.info("  • Duration: %.2f seconds", outcome.duration)
    logger.info("  • Instance: %s", instance_name)
    logger.info("  • Status: READY")
    logger.info("=" * 80)
