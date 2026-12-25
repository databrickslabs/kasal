"""What the extraction steps of a config-gen run say and read (API 1-4)."""

import logging
from dataclasses import dataclass

from src.services.tools.pipeline_config_generator_utils.run_state import ConfigGenRun

logger = logging.getLogger("src.services.tools.pipeline_config_generator_tool")


@dataclass(frozen=True)
class XmlaStep:
    """One XMLA fetch (``_fetch_with_sp_fallback``): how it is logged, and the input it
    reads (``noun``, the key of ``ConfigGenRun.failed``)."""

    tag: str
    label: str
    start: str
    noun: str


RELATIONSHIPS = XmlaStep(
    tag="API 1",
    label="API 1 (Relationships)",
    start="API 1: INFO.VIEW.RELATIONSHIPS()",
    noun="relationships",
)
MEASURES = XmlaStep(
    tag="API 2",
    label="API 2 (Measures)",
    start="API 2: $SYSTEM.MDSCHEMA_MEASURES",
    noun="measures",
)

NO_REPORT_WARNING = (
    "No report_id supplied and none auto-discovered for this "
    "dataset — measure DAX may be degraded (report visual "
    "bindings carry full measure expressions). Supply a "
    "report_id for best quality."
)


def missing_report_warning(report_id: str) -> str:
    """API 4 answered nothing for ``report_id``."""
    return (
        f"API 4 (Report Definition) returned nothing for report {report_id}: "
        "measure and dimension metadata from the report's visuals, the "
        "visual usage and the report scope are missing."
    )


def measures_from_admin_tables(admin_tables: dict) -> list[dict]:
    """The measures the admin scan lists per table (when API 1+2 gave none)."""
    return [
        {
            "measure_name": m.get("name", ""),
            "table_name": tbl_name,
            "expression": m.get("expression", ""),
            "description": m.get("description", ""),
        }
        for tbl_name, tbl_info in admin_tables.items()
        for m in tbl_info.get("measures", [])
    ]


def resolve_report_id(run: ConfigGenRun) -> None:
    """The report of API 4: the one supplied, else the one bound to the dataset (the visual
    bindings carry the full measure DAX, so running without one is a warning)."""
    run.report_id = run.inputs.report_id
    if run.report_id:
        return
    discovered = run.gen.discover_report_id(
        run.token,
        run.workspace_id,
        run.dataset_id,
        scan_result=run.scan_result,
    )
    if discovered:
        run.report_id = discovered
        logger.info(
            "[PipelineConfigGen] Auto-discovered report_id=%s bound to dataset %s",
            discovered,
            run.dataset_id,
        )
    else:
        logger.warning("[PipelineConfigGen] %s", NO_REPORT_WARNING)
        run.warnings.append(NO_REPORT_WARNING)


def fetch_report_definition(run: ConfigGenRun, report_id: str) -> None:
    """API 4: the report definition (PBIR visual bindings) onto ``run.report_def``."""
    logger.info("[PipelineConfigGen] API 4: Report Definition...")
    run.report_def = run.gen.extract_report_definition(
        run.token,
        run.workspace_id,
        report_id,
        tenant_id=run.inputs.tenant_id,
        client_id=run.inputs.client_id,
        client_secret=run.inputs.client_secret,
    )
    if run.report_def is None:
        run.warnings.append(missing_report_warning(report_id))
