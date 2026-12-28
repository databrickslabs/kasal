"""Every Jobs tool test calls the credentialed workspace; the host check has its own suite."""

from unittest.mock import AsyncMock, patch

import pytest


@pytest.fixture(autouse=True)
def _host_is_the_credentialed_workspace():
    """The HTTP-path tests; the host check has its own (databricks_tool_utils)."""
    with patch(
        "src.services.tools.databricks_jobs_tool.assert_tool_host",
        AsyncMock(side_effect=lambda host: host),
    ):
        yield
