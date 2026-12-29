"""What MLflow setup in a crew or flow subprocess produced.

A module of its own so the run-trace wrapper and the setup steps can both name
it without importing each other.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Optional


@dataclass
class MlflowSetupResult:
    """Result of MLflow subprocess configuration."""

    enabled: bool  # MLflow was enabled in workspace config
    tracing_ready: bool  # Tracing fully initialized
    experiment_name: Optional[str] = None
    experiment_id: Optional[str] = None
    auth_method: Optional[str] = None  # "pat", "spn", "default"
    error: Optional[str] = None
    session_id: Optional[str] = None
    otel_exporter_active: bool = False  # OTel MLflow exporter handles trace creation
    uc_trace_storage: bool = (
        False  # UC Delta-table trace storage active (native autolog path)
    )


def not_ready(error: str) -> MlflowSetupResult:
    """MLflow is enabled but tracing could not be set up, for ``error``."""
    return MlflowSetupResult(enabled=True, tracing_ready=False, error=error)
