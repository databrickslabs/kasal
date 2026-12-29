"""Unity Catalog trace storage: the dedicated ``-uc`` experiment and its location.

MLflow (>= 3.11) can store trace spans in UC Delta tables, written in-network
through a SQL warehouse, instead of uploading a traces.json blob to workspace
object storage that a serverless Databricks App often cannot reach. Both the
crew/flow subprocess (``mlflow_setup``) and the parent-process services
(``mlflow_parent_setup``, ``experiment_setup``) resolve the location here, so
all of their traces land in the same tables and the same experiment. The
subprocess also takes from here what UC mode asks of the process (no OTLP
export, the ``-uc`` experiment) and the experiments a run falls back to.
"""

from __future__ import annotations

import hashlib
import logging
import os
from typing import TYPE_CHECKING, List, Optional

from src.utils.databricks_app import DatabricksAppInstallation, is_databricks_app

if TYPE_CHECKING:
    from mlflow.entities.trace_location import UnityCatalog

# Default prefix for the four UC OTel trace tables (<prefix>_otel_spans, etc.).
KASAL_TRACE_TABLE_PREFIX = "kasal"

# Suffix for the dedicated UC-only experiment. UC trace storage requires an
# experiment that has NEVER contained a managed (non-UC) trace, so UC traces use
# a separate experiment name that managed writers never touch. Both the crew
# subprocess and the parent-process services (dispatcher + generation) derive the
# UC experiment via this suffix so all their traces land together.
KASAL_UC_EXPERIMENT_SUFFIX = "-uc"


def uc_experiment_name(base: str) -> str:
    """Return the dedicated UC experiment name for a configured base name.

    Idempotent: an already-suffixed name is returned unchanged so repeated
    derivation (parent + subprocess) cannot produce ``...-uc-uc``.
    """
    if base.endswith(KASAL_UC_EXPERIMENT_SUFFIX):
        return base
    return f"{base}{KASAL_UC_EXPERIMENT_SUFFIX}"


def _build_uc_trace_location(
    catalog: Optional[str],
    schema: Optional[str],
    warehouse_id: Optional[str],
    log: logging.Logger,
    *,
    experiment_name: Optional[str] = None,
) -> Optional[UnityCatalog]:
    """Build a UnityCatalog trace location so MLflow stores trace spans in UC
    Delta tables (in-network, via the SQL warehouse) instead of uploading a
    traces.json blob to workspace object storage — which a serverless Databricks
    App often cannot reach (``Connection refused`` to ``*.storage.cloud.databricks.com``).

    Requires MLflow >= 3.11 and a configured catalog + schema + SQL warehouse id.
    Returns ``None`` when any of those is missing (in which case the caller falls
    back to the legacy experiment artifact storage). The warehouse id is REQUIRED:
    MLflow runs the trace-table DDL through it, and passing a missing id into the
    backend raises an opaque "bad argument type for built-in operation" instead of
    a clear error.
    """
    hosted = is_databricks_app()
    if hosted and not (catalog and schema and warehouse_id and experiment_name):
        raise ValueError(
            "Databricks Apps tracing requires its installed warehouse, UC namespace and scoped experiment"
        )
    if not (catalog and schema):
        return None
    # Guard against non-string values (e.g. a Pydantic BaseModel.schema *method*
    # leaking through when the field is read by its alias instead of `db_schema`).
    # Passing a non-str into MLflow surfaces only as "bad argument type for built-in
    # operation"; fail clearly here instead.
    if not (isinstance(catalog, str) and isinstance(schema, str)):
        if hosted:
            raise ValueError("Installed UC catalog and schema must be strings")
        log.warning(
            "[MLflow] UC trace storage skipped: catalog/schema must be strings, got "
            "catalog=%s, schema=%s",
            type(catalog).__name__,
            type(schema).__name__,
        )
        return None
    if not warehouse_id:
        log.warning(
            "[MLflow] UC trace storage skipped: no SQL warehouse id configured "
            "(set warehouse_id in the Databricks config) — falling back to artifact storage"
        )
        return None
    try:
        from mlflow.entities.trace_location import UnityCatalog
    except Exception:
        if hosted:
            raise
        log.info(
            "[MLflow] UnityCatalog trace location unavailable (needs MLflow >= 3.11) "
            "— falling back to experiment artifact storage"
        )
        return None
    return UnityCatalog(
        catalog_name=catalog,
        schema_name=schema,
        table_prefix=_table_prefix(hosted, experiment_name),
    )


def _table_prefix(hosted: bool, experiment_name: Optional[str]) -> str:
    """The trace tables' prefix: per experiment for an Apps installation."""
    if (
        hosted
        and DatabricksAppInstallation.from_env().output_volume
        and experiment_name
    ):
        return "kasal_" + hashlib.sha256(experiment_name.encode()).hexdigest()[:24]
    return KASAL_TRACE_TABLE_PREFIX


def route_to_uc_experiment(experiment_name: str, log: logging.Logger) -> str:
    """UC trace storage is active: stop the OTLP export, use the -uc experiment.

    When UC trace storage is active, spans are written to the
    `<prefix>_otel_*` Delta tables by MLflow's DatabricksUCTableSpanExporter
    via `MlflowClient.log_spans()` — a direct trace-server/SQL-warehouse
    write, NOT the Databricks Apps localhost OTLP sidecar. So we still
    neutralize the OTel-SDK default OTLP traces export (we never want the
    localhost sidecar path -> the platform `otel_*` tables); MLflow's UC
    processor is installed independently of OTEL_TRACES_EXPORTER, so this
    does not suppress the UC write. The UC exporter is fed by native
    autolog flowing through MLflow's own tracer; the imperative
    KasalMLflowSpanExporter writes to the managed artifact store
    (unreachable blob) and CANNOT populate UC, so it is NOT added to the
    OTel pipeline in this mode (see process_*_executor.py).
    """
    os.environ["OTEL_TRACES_EXPORTER"] = "none"
    for otlp_key in (
        "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT",
        "OTEL_EXPORTER_OTLP_ENDPOINT",
    ):
        os.environ.pop(otlp_key, None)
    log.info(
        "[SUBPROCESS] UC trace storage selected; OTLP traces export "
        "disabled (no localhost sidecar)"
    )
    # UC trace storage requires an experiment that has NEVER contained a
    # managed (non-UC) trace: MLflow permanently rejects binding a UC
    # Trace Destination to an experiment that "already contains traces"
    # (BAD_REQUEST). The dispatcher runs in the PARENT process where the
    # DB config is unavailable, so its trace_location is None and it
    # writes a *managed* trace to the base experiment first — poisoning
    # it for UC forever. Route UC crew traces to a dedicated, UC-only
    # experiment that no managed writer (dispatcher / legacy fallback)
    # ever touches, so the destination always binds and the
    # `<prefix>_otel_*` Delta tables actually receive spans.
    experiment_name = uc_experiment_name(experiment_name)
    log.info(
        "[SUBPROCESS] UC trace storage uses dedicated experiment: %s", experiment_name
    )
    return experiment_name


def candidate_experiment_names(
    experiment_name: str, uc_trace_active: bool
) -> List[str]:
    """The experiments to try, in order, for this run's traces.

    For UC trace storage we self-heal: if the dedicated UC experiment somehow
    got poisoned by a managed trace, fall forward to suffixed siblings rather
    than silently dropping back to a managed experiment (the old
    `/Shared/crew-traces` fallback produced searchable-but-not-UC traces and
    hid this bug). Legacy mode keeps the original managed fallback.
    """
    if is_databricks_app():
        # Never fall back to a shared experiment or an untracked sibling.
        return [experiment_name]
    if uc_trace_active:
        return [
            experiment_name,
            f"{experiment_name}-2",
            f"{experiment_name}-3",
        ]
    return [experiment_name, "/Shared/crew-traces"]
