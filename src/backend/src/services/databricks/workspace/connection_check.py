"""The pure parts of ``DatabricksService.check_databricks_connection``.

The connection check answers with a status dictionary (``status``, ``message``,
``connected``). These helpers decide that answer from what is already known: the
group's stored configuration, the workspace URL, the credential's own workspace and
the test call's response. The service does the I/O (configuration read, credentials,
the HTTP call) in between.
"""

from typing import Dict, Optional

import httpx

from src.core.exceptions import ForbiddenError
from src.models.databricks_config import DatabricksConfig
from src.services.databricks.workspace.host_guard import (
    assert_host_is_configured_workspace,
)

# Check required fields for Databricks integration
# workspace_url can fall back to DATABRICKS_HOST environment variable
_REQUIRED_FIELDS = ("warehouse_id", "catalog", "schema")

# A test call's failing status codes that have their own message.
_STATUS_MESSAGES = {
    401: "Authentication failed - invalid credentials",
    403: "Access forbidden - check permissions",
}


def not_connected(message: str, status: str = "error") -> Dict[str, object]:
    """The answer of a check that did not connect."""
    return {"status": status, "message": message, "connected": False}


def config_problem(config: DatabricksConfig) -> Optional[Dict[str, object]]:
    """Why the stored configuration cannot be tested, or None when it can."""
    if not config.is_enabled:
        return not_connected("Databricks integration is disabled", status="disabled")

    missing_fields = [
        field for field in _REQUIRED_FIELDS if not getattr(config, field, None)
    ]
    if missing_fields:
        return not_connected(f"Missing required fields: {', '.join(missing_fields)}")
    return None


def https_base_url(workspace_url: str) -> str:
    """The workspace URL with an ``https://`` scheme and no trailing slash."""
    if not workspace_url.startswith("https://"):
        workspace_url = f"https://{workspace_url}"
    if workspace_url.endswith("/"):
        workspace_url = workspace_url[:-1]
    return workspace_url


def foreign_host_problem(
    workspace_url: str, credential_workspace_url: str
) -> Optional[Dict[str, object]]:
    """The answer when the configured workspace is not the credential's own.

    The credential is only valid on (and only ever sent to) the auth context's
    workspace (audit N1).
    """
    try:
        assert_host_is_configured_workspace(
            workspace_url,
            (credential_workspace_url,),
            subject="Configured workspace URL",
        )
    except ForbiddenError as e:
        return not_connected(e.detail)
    return None


def response_status(
    response: httpx.Response, workspace_url: str, config: DatabricksConfig
) -> Dict[str, object]:
    """The answer for the test call's response (listing the SQL warehouses)."""
    if response.status_code == 200:
        return {
            "status": "success",
            "message": "Successfully connected to Databricks",
            "connected": True,
            "config": {
                "workspace_url": workspace_url,
                "warehouse_id": config.warehouse_id,
                "catalog": config.catalog,
                "schema": config.schema,
            },
        }
    message = _STATUS_MESSAGES.get(response.status_code)
    if message is None:
        message = (
            f"Connection failed with status {response.status_code}: {response.text}"
        )
    return not_connected(message)
