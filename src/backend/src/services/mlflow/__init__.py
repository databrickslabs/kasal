"""
MLflow: experiments, traces, and evaluation.

- ``service``           — the MLflow experiment/run API surface the app calls
  (its settings payload in ``settings_view``, evaluation start in
  ``evaluation_trigger``)
- ``tracing``           — root traces, trace-id lookup, async flush/cleanup
- ``integration``       — autolog wiring and trace-id write-back for a run
- ``evaluation_runner`` — scoring runs against an MLflow experiment
- ``mlflow_setup``      — tracing setup inside the crew/flow subprocess, with
  ``uc_trace_location`` for Unity Catalog trace storage

The OTel side of the seam lives in ``services/otel_tracing``: ``mlflow_exporter``
(with ``mlflow_span_pairing``) is a span EXPORTER that happens to target MLflow,
so it sits with the rest of the OTel pipeline.
"""

from src.services.mlflow.service import MLflowService

__all__ = ["MLflowService"]
