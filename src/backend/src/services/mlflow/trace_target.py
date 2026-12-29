"""Where a crew or flow subprocess sends its traces: the experiment and its UC store.

Step 5 of ``configure_mlflow_in_subprocess``: name the experiment (per teamspace,
or the one Configuration → MLflow names), pick up the workspace's Unity Catalog
catalog/schema/warehouse for Delta-table trace storage, and bind the experiment.
Inside Databricks Apps the run also binds its private trace destination.

The failure handling for these steps lives in ``mlflow_setup``; the helpers here
only do the work.
"""

from __future__ import annotations

import logging
import os
from dataclasses import dataclass
from typing import TYPE_CHECKING, Optional, Protocol

from sqlalchemy.exc import SQLAlchemyError

from src.services.mlflow.trace_storage import log_trace_storage, select_experiment
from src.services.mlflow.uc_trace_location import _build_uc_trace_location
from src.utils.databricks_app import DatabricksAppInstallation, is_databricks_app

if TYPE_CHECKING:
    from mlflow.entities.trace_location import UnityCatalog
    from sqlalchemy.ext.asyncio import AsyncSession


@dataclass
class TraceTarget:
    """The experiment traces go to, and the UC namespace that may store them.

    Filled in place by :func:`resolve_trace_target`, so a read that fails
    halfway keeps what it had already resolved.
    """

    experiment_name: str
    uc_catalog: Optional[str] = None
    uc_schema: Optional[str] = None
    warehouse_id: Optional[str] = None


class BoundExperiment(Protocol):
    """The MLflow experiment a run's traces were bound to."""

    @property
    def experiment_id(self) -> str: ...


async def teamspace_name(
    session: AsyncSession, group_id: Optional[str]
) -> Optional[str]:
    """The group's display name, which the default experiment is named after.

    Resolved on the session that already read the enable flag, so the local
    branch costs no extra round trip on the spawn→kickoff critical path. A
    failed read falls back to the id: a name must never fail a run.
    """
    if not group_id:
        return None
    try:
        from src.services.groups.groups import GroupService

        # Groups are GroupService's domain.
        name = await GroupService(session).get_group_name(group_id)
        # Fall back to the id when no row names the group — see the matching
        # comment in MLflowService._teamspace_name.
        return name or group_id
    except SQLAlchemyError:
        return group_id


async def resolve_trace_target(
    target: TraceTarget,
    group_id: Optional[str],
    teamspace: Optional[str],
    alog: logging.Logger,
) -> None:
    """Fill ``target`` with the experiment name and UC catalog/schema/warehouse.

    Per-teamspace by default, matching the local backend. One global
    experiment collecting every teamspace's traces makes the one you want
    unfindable on a shared workspace, which is the whole reason the local
    backend names them this way — the two backends should not disagree
    about what an experiment is called.

    NOTE this supersedes rather than renames: runs already traced to
    /Shared/kasal-crew-execution-traces stay there, and new ones land in
    the per-teamspace experiment. Nothing is lost, but history splits.
    Configure the experiment name (Configuration -> MLflow) to keep
    everything in one place.
    """
    from src.db.session import routed_scoped_session
    from src.services.databricks.workspace.service import DatabricksService

    # Not DatabricksConfigProvider here: this block ALSO reads
    # MLflowRepository off the same session, and both must see the same
    # transaction. The provider is for the standalone config read.
    async with routed_scoped_session() as session:
        databricks_service = DatabricksService(
            session=session,
            group_id=group_id,
        )
        # Resolve the experiment name from mlflowconfig.experiment_name
        # (the field Configuration.tsx saves) via the SAME primitives
        # MLflowService.configured_crew_traces_experiment uses — read
        # directly here rather than importing MLflowService, which pulls a
        # heavy `import mlflow` into this subprocess path (tests mock
        # sys.modules['mlflow'], which then breaks the import). Reading the
        # legacy databricksconfig.mlflow_experiment_name here is what
        # produced a SECOND experiment (kasal-crew-execution-traces-uc)
        # disagreeing with the configured per-teamspace name.
        from src.repositories.mlflow_repository import MLflowRepository
        from src.services.mlflow import local as _local_ns

        configured = await MLflowRepository(session).get_experiment_name(
            group_id=group_id
        )
        if teamspace is None:
            teamspace = await teamspace_name(session, group_id)
        target.experiment_name = "/Shared/" + _local_ns.local_experiment_name(
            configured, teamspace
        )
        alog.info(
            "[SUBPROCESS] Using MLflow experiment from config: %s",
            target.experiment_name,
        )
        if is_databricks_app():
            installation = DatabricksAppInstallation.from_env()
            if installation.output_volume:
                target.experiment_name = installation.experiment_name(group_id or "")
        fresh_config = await databricks_service.get_databricks_config()
        if fresh_config:
            # Reuse the workspace's configured catalog/schema/warehouse for
            # in-network UC trace storage (MLflow >= 3.11).
            # NOTE: the schema field is `db_schema` (Pydantic aliases it to
            # "schema"); `getattr(config, "schema")` returns BaseModel.schema
            # (a method), which MLflow then rejects with the opaque
            # "bad argument type for built-in operation".
            target.uc_catalog = getattr(fresh_config, "catalog", None)
            target.uc_schema = getattr(fresh_config, "db_schema", None)
            target.warehouse_id = getattr(fresh_config, "warehouse_id", None)


def uc_trace_location_for(
    target: TraceTarget, alog: logging.Logger
) -> Optional["UnityCatalog"]:
    """The UC trace location for this run, or None for the managed store."""
    # UC trace storage needs the SQL warehouse id in the environment BEFORE
    # set_experiment creates/binds the trace tables.
    if target.warehouse_id:
        os.environ["MLFLOW_TRACING_SQL_WAREHOUSE_ID"] = str(target.warehouse_id)

    alog.info(
        "[SUBPROCESS] MLflow trace storage config — catalog=%r, schema=%r, "
        "warehouse_id=%r",
        target.uc_catalog,
        target.uc_schema,
        target.warehouse_id,
    )
    if is_databricks_app():
        return _build_uc_trace_location(
            target.uc_catalog,
            target.uc_schema,
            target.warehouse_id,
            alog,
            experiment_name=target.experiment_name,
        )
    return _build_uc_trace_location(
        target.uc_catalog, target.uc_schema, target.warehouse_id, alog
    )


def set_experiment(
    name: str, trace_location: Optional["UnityCatalog"], alog: logging.Logger
) -> BoundExperiment:
    """Bind ``name``. Keep an existing UC destination; defaults only provision new ones."""
    import mlflow

    if trace_location is not None:
        exp: BoundExperiment = select_experiment(mlflow, name, trace_location)
        log_trace_storage(alog, "SUBPROCESS", exp)
        return exp
    return mlflow.set_experiment(name)


def bind_app_destination(
    experiment: Optional[BoundExperiment],
    trace_location: Optional["UnityCatalog"],
) -> None:
    """Bind an app run's private trace destination, or refuse to trace."""
    if experiment is None or trace_location is None:
        raise RuntimeError("Could not provision the private MLflow trace destination")
    from src.services.mlflow.trace_context import bind_destination

    bind_destination(getattr(experiment, "trace_location", None) or trace_location)
