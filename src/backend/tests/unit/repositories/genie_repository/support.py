"""Auth and HTTP-response builders shared by the GenieRepository suites."""

from unittest.mock import Mock

# Patch the imported authentication dependency at its lookup site.
# re-import from this module, so patching it here affects all call sites.
AUTH_PATCH = "src.repositories.genie_repository.get_auth_context"


def make_auth_mock():
    """Helper to create a standard mock auth context."""
    from src.utils.databricks_auth import AuthContext

    mock_auth_ctx = Mock(spec=AuthContext)
    mock_auth_ctx.token = "test-token"
    mock_auth_ctx.workspace_url = "https://test-workspace.cloud.databricks.com"
    mock_auth_ctx.get_headers.return_value = {"Authorization": "Bearer test-token"}
    return mock_auth_ctx


def make_http_response(status_code=200, json_data=None, text=""):
    """Helper to create a mock HTTP response."""
    mock_resp = Mock()
    mock_resp.status_code = status_code
    mock_resp.json.return_value = json_data if json_data is not None else {}
    mock_resp.text = text
    mock_resp.raise_for_status = Mock()
    return mock_resp
