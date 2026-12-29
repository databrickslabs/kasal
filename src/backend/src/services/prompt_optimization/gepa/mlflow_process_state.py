"""MLflow process state a crew optimization run changes, and puts back.

GEPA runs inside the app process, so anything it flips on the ``mlflow`` module
is flipped for every other request too. The crew runner turns autologging off
and short-circuits trace reads for the duration of ``optimize_prompts``; these
are the helpers that do it and undo it.
"""

from contextlib import contextmanager
from typing import Dict, Iterable, Iterator


def _disable_autologging(
    flavors: Iterable[str], integrations: Dict[str, Dict[str, object]]
) -> Dict[str, object]:
    """Turn every autolog flavor off; return each one's previous ``disable`` flag."""
    saved_autolog_flags: Dict[str, object] = {}
    for _flavor in flavors:
        cfg = integrations.setdefault(_flavor, {})
        saved_autolog_flags[_flavor] = cfg.get("disable")
        cfg["disable"] = True
    return saved_autolog_flags


def _restore_autologging(
    integrations: Dict[str, Dict[str, object]], saved_autolog_flags: Dict[str, object]
) -> None:
    """Put back the ``disable`` flags ``_disable_autologging`` saved."""
    for _flavor, old_flag in saved_autolog_flags.items():
        if old_flag is None:
            integrations.get(_flavor, {}).pop("disable", None)
        else:
            integrations[_flavor]["disable"] = old_flag


@contextmanager
def _suppressed_trace_reads() -> Iterator[None]:
    """Make ``mlflow.get_trace`` return None for the duration.

    optimize_prompts re-enables tracing per eval and calls
    mlflow.get_trace(request_id, silent=True) to read each trace back.
    On a Databricks App that read blocks/retries against trace storage
    the app often can't reach, and MLflow runs the evals in its OWN
    ThreadPoolExecutor with future.result() and NO timeout — so a single
    blocked get_trace hangs the whole optimize call and the run sits at
    'running' forever (observed: 1/N executions, then stuck). OUR scorers
    (output_format/output_correct) take only inputs/outputs, never the
    trace, so short-circuit get_trace to return None immediately for the
    duration. Restored after. silent=True already means callers tolerate
    a missing trace, so this only removes a blocking round trip.

    The caller also scopes the SP bearer to the whole call (``pat_auth_env``):
    MLflow fires get_trace() per eval INSIDE optimize_prompts, which resolves a
    SQL warehouse via a bare WorkspaceClient(). On Databricks Apps the injected
    DATABRICKS_AUTH_TYPE=oauth-m2m makes that client fail ("cannot configure
    default credentials ... auth_type=oauth-m2m") and stops the run
    mid-optimization. The scope is context-local, reaches MLflow's worker
    pools, is never written to os.environ, and is a no-op without SP creds.
    """
    import mlflow

    original = getattr(mlflow, "get_trace", None)
    if original is None:
        yield
        return

    def _noop_get_trace(*_a: object, **_k: object) -> None:
        return None

    mlflow.get_trace = _noop_get_trace
    try:
        yield
    finally:
        mlflow.get_trace = original
