"""What the metric-view deployer hands its collaborators: its run options and its SQL session.

A leaf module. The deployer (``metric_view_deployer_tool``) builds the options and opens the session,
and the source-layer deploy (``ucmv_recon_source_layer``) reads both, so neither has to import the
deployer class to use the contract.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Optional, Protocol, runtime_checkable

from src.services.tools.metric_view_deployer_utils.sql_helpers import SqlRunner


@dataclass(frozen=True)
class _RunOptions:
    catalog: str
    schema: str
    host_override: Optional[str]
    warehouse_id: str
    preserve_grants: bool
    group_by: Optional[str]
    timing: bool
    slow_s: float
    external_dimensions: str = "keep"

    def deploy_base(self) -> dict[str, object]:
        """The namespace and session settings a source-layer deploy runs under."""
        return {
            "catalog": self.catalog,
            "schema_name": self.schema,
            "databricks_host": self.host_override or "",
            "warehouse_id": self.warehouse_id,
        }


@runtime_checkable
class LayerDeployer(Protocol):
    """A deployer that can open its SQL session for a run."""

    def _open_session(
        self, opts: _RunOptions
    ) -> tuple[Optional[SqlRunner], Optional[str]]: ...
