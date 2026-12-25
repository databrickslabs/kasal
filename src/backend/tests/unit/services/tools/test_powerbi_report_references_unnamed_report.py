"""A report the Power BI API lists with ``"name": null`` still gets a matrix.

``report.get("name", "Unknown")`` only falls back when the key is MISSING; a
listed null name came through as None, and the multi-report matrix then raised
TypeError joining its header.
"""

import asyncio
import base64
import json
from unittest.mock import AsyncMock, patch

from src.services.tools.powerbi_report_references_tool import (
    PowerBIReportReferencesTool,
)

WS_ID = "ws-aaaaaa-1111-2222-3333-bbbbbbbbbbbb"
DATASET_ID = "ds-aaaaaa-1111-2222-3333-bbbbbbbbbbbb"


def _parts():
    payload = base64.b64encode(json.dumps({"name": "Report"}).encode()).decode()
    return [{"path": "definition/report.json", "payload": payload}]


def _extract(tool, reports):
    with (
        patch(
            "src.services.tools.powerbi_auth_utils.get_fabric_access_token_from_config",
            new_callable=AsyncMock,
            return_value="ey.fake.access.token",
        ),
        patch.object(
            tool,
            "_list_workspace_reports",
            new_callable=AsyncMock,
            return_value=reports,
        ),
        patch.object(
            tool,
            "_fetch_report_definition",
            new_callable=AsyncMock,
            return_value=_parts(),
        ),
    ):
        return asyncio.run(
            tool._extract_report_references(
                workspace_id=WS_ID,
                dataset_id=DATASET_ID,
                report_id=None,
                auth_config={"access_token": "ey.fake.access.token"},
                output_format="matrix",
                include_visual_details=True,
                group_by="page",
            )
        )


def test_a_null_report_name_is_shown_by_its_id():
    reports = [
        {"id": "rpt-unnamed", "name": None, "datasetId": DATASET_ID},
        {"id": "rpt-sales", "name": "Sales", "datasetId": DATASET_ID},
    ]

    result = _extract(PowerBIReportReferencesTool(), reports)

    assert "| Measure | rpt-unnamed | Sales |" in result


def test_two_unnamed_reports_stay_two_columns():
    reports = [
        {"id": "rpt-a", "name": None, "datasetId": DATASET_ID},
        {"id": "rpt-b", "name": "", "datasetId": DATASET_ID},
    ]

    result = _extract(PowerBIReportReferencesTool(), reports)

    assert "| Measure | rpt-a | rpt-b |" in result
