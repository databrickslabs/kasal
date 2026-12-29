"""Sample generator payloads and the mocked auth/requests runner for GenieSpaceGeneratorTool tests."""

import json
from unittest.mock import MagicMock, patch

SAMPLE_UCMV_OUTPUT = json.dumps(
    {
        "yaml": {
            "fact_sales": "name: fact_sales_uc_metric_view\nsource: main.metrics.fact_sales\n"
            "measures:\n  - name: total\n    expr: SUM(source.amount)\n",
            "fact_orders": "name: fact_orders_uc_metric_view\nsource: main.metrics.fact_orders\n"
            "measures:\n  - name: total\n    expr: SUM(source.amount)\n",
        },
        "sql": {
            "fact_sales": "CREATE METRIC VIEW main.metrics.fact_sales_uc_metric_view ...",
            "fact_orders": "CREATE METRIC VIEW main.metrics.fact_orders_uc_metric_view ...",
        },
        "stats": {
            "fact_sales": {"total": 3, "translated": 3},
            "fact_orders": {"total": 2, "translated": 2},
        },
    }
)


SAMPLE_JOIN_SPECS = json.dumps(
    [
        {
            "left_table": "main.metrics.fact_sales_uc_metric_view",
            "right_table": "main.raw.dim_customer",
            "join_condition": "fact_sales_uc_metric_view.customer_id = dim_customer.customer_id",
        }
    ]
)


SAMPLE_SQL_EXPRESSIONS = json.dumps(
    [
        {"display_name": "Revenue", "sql": "SUM(net_revenue)"},
    ]
)


SAMPLE_SQL_MEASURES = json.dumps(
    [
        {
            "display_name": "Gross Margin",
            "sql": "SUM(gross_profit) / SUM(revenue)",
            "instruction": "Express as ratio 0-1",
        },
    ]
)


SAMPLE_SQL_FILTERS = json.dumps(
    [
        {"display_name": "EMEA Only", "sql": "region = 'EMEA'"},
    ]
)


SAMPLE_EXAMPLE_SQLS = json.dumps(
    [
        {
            "question": "What was total revenue last month?",
            "sql": "SELECT SUM(net_revenue) FROM ...",
        },
    ]
)


def mock_auth(workspace_url="https://my-workspace.cloud.databricks.com"):
    """Build a mock AuthContext."""
    auth = MagicMock()
    auth.workspace_url = workspace_url
    auth.get_headers.return_value = {
        "Authorization": "Bearer dapi-test-token",
        "Content-Type": "application/json",
    }
    return auth


def make_requests_mock(list_spaces=None, post_status=201, patch_status=200):
    """Build a mock requests module."""
    mock_requests = MagicMock()

    list_resp = MagicMock()
    list_resp.status_code = 200
    list_resp.json.return_value = {"spaces": list_spaces or []}
    mock_requests.get.return_value = list_resp

    post_resp = MagicMock()
    post_resp.status_code = post_status
    post_resp.json.return_value = {
        "space_id": "new-space-001",
        "display_name": "Test Space",
    }
    mock_requests.post.return_value = post_resp

    patch_resp = MagicMock()
    patch_resp.status_code = patch_status
    patch_resp.json.return_value = {
        "space_id": "existing-space-001",
        "display_name": "Test Space",
    }
    mock_requests.patch.return_value = patch_resp

    return mock_requests


def run_tool(tool, mock_requests=None, auth=None, **kwargs):
    """Helper: run tool with mocked _authenticate and optionally mocked requests."""
    if auth is None:
        auth = mock_auth()
    if mock_requests is None:
        mock_requests = make_requests_mock()

    with (
        patch.object(tool, "_authenticate", return_value=auth),
        patch.dict("sys.modules", {"requests": mock_requests}),
    ):
        return tool._run(**kwargs)
