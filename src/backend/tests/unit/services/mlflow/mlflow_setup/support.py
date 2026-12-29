"""Builders shared by the mlflow_setup suites."""

import os
import sys
from unittest.mock import AsyncMock, MagicMock, patch

from src.services.mlflow.mlflow_setup import configure_mlflow_in_subprocess


def make_db_config(enabled=True):
    """Build a mock Databricks config with mlflow_enabled."""
    cfg = MagicMock()
    cfg.mlflow_enabled = enabled
    return cfg


def make_full_spn_env():
    """Return env dict with SPN credentials set."""
    return {
        "DATABRICKS_HOST": "https://my.workspace.example.com",
        "DATABRICKS_CLIENT_ID": "client-123",
        "DATABRICKS_CLIENT_SECRET": "secret-456",
    }


def install_mlflow():
    """The mlflow stub configure_mlflow_in_subprocess runs against."""
    mlflow = MagicMock()
    experiment = MagicMock()
    experiment.experiment_id = "exp-trace"
    mlflow.set_experiment.return_value = experiment
    mlflow.tracing.is_enabled = MagicMock(return_value=True)
    mlflow.get_tracking_uri.return_value = "databricks"
    return mlflow


async def install_tracked_completion(original):
    """Install the REAL tracked_completion over ``original``.

    configure_mlflow_in_subprocess wraps litellm.completion (step 10) around
    whatever it finds there, so ``original`` is patched in first. Returns the
    wrapper, the setup result and the logger the wrapper writes to.
    """
    import litellm

    workspace = MagicMock()
    workspace.config.authenticate.return_value = {"Authorization": "Bearer spn-tok"}
    session = MagicMock()
    session.__aenter__ = AsyncMock(return_value=MagicMock())
    session.__aexit__ = AsyncMock(return_value=None)
    service = MagicMock()
    service.get_databricks_config = AsyncMock(return_value=None)
    log = MagicMock()
    with (
        patch.dict(os.environ, make_full_spn_env()),
        patch.dict(
            sys.modules,
            {
                "mlflow": install_mlflow(),
                "databricks.sdk": MagicMock(
                    WorkspaceClient=MagicMock(return_value=workspace)
                ),
            },
        ),
        patch("src.db.session.async_session_factory", return_value=session),
        patch(
            "src.services.databricks.workspace.service.DatabricksService",
            MagicMock(return_value=service),
        ),
        patch.object(litellm, "completion", original),
    ):
        result = await configure_mlflow_in_subprocess(
            db_config=make_db_config(True),
            job_id="j",
            execution_id="e",
            group_id="grp-1",
            async_logger=log,
        )
        tracked = litellm.completion
    assert tracked is not original, "step 10 did not wrap litellm.completion"
    return tracked, result, log


def span_mlflow(trace_id=None, span_error=None):
    """The mlflow the wrapper imports at call time; start_span may raise."""
    mlflow = MagicMock()
    span = MagicMock()
    span.__enter__ = MagicMock(return_value=span)
    span.__exit__ = MagicMock(return_value=False)
    mlflow.start_span.return_value = span
    if span_error is not None:
        mlflow.start_span.side_effect = span_error
    mlflow.tracing.get_last_active_trace_id = MagicMock(return_value=trace_id)
    return mlflow


def llm_response(content, reasoning=None):
    message = MagicMock()
    message.content = content
    message.reasoning_content = reasoning
    choice = MagicMock()
    choice.message = message
    response = MagicMock()
    response.choices = [choice]
    return response


def logged(log, level):
    """Every message logged at ``level``, rendered as logging would render it."""
    return " ".join(
        str(c.args[0]) % c.args[1:] if len(c.args) > 1 else str(c.args[0])
        for c in getattr(log, level).call_args_list
    )
