"""Report references: page URLs, and a requested report over dataset discovery."""

import asyncio
from unittest.mock import AsyncMock, patch

from src.services.tools.powerbi_report_references_tool import (
    PowerBIReportReferencesTool,
)
from src.services.tools.powerbi_report_references_utils.pages import build_page_url


def test_build_page_url_adds_the_report_section_prefix_once():
    assert build_page_url("W", "R", "abc123").endswith("/reports/R/ReportSectionabc123")
    # a classic page name already carries it
    url = build_page_url("W", "R", "ReportSection3b68")
    assert url.endswith("/reports/R/ReportSection3b68")
    assert "ReportSectionReportSection" not in url


class TestARequestedReportIsAnalysedOnItsOwn:
    """A report_id the agent asks for is analysed even when a dataset is configured.

    It used to be ignored: with a dataset configured the tool always analysed
    every report on the dataset.
    """

    def test_report_id_wins_over_dataset_discovery(self):
        tool = PowerBIReportReferencesTool()
        listed = AsyncMock(return_value=[{"id": "other", "datasetId": "D"}])
        fetched = AsyncMock(return_value=[])
        with (
            patch(
                "src.services.tools.powerbi_auth_utils.get_fabric_access_token_from_config",
                AsyncMock(return_value="tok"),
            ),
            patch.object(tool, "_list_workspace_reports", listed),
            patch.object(tool, "_fetch_report_definition", fetched),
        ):
            asyncio.run(
                tool._extract_report_references(
                    workspace_id="W",
                    dataset_id="D",
                    report_id="R",
                    auth_config={},
                    output_format="markdown",
                    include_visual_details=True,
                    group_by="page",
                )
            )
        listed.assert_not_called()
        assert fetched.call_args.args[1] == "R"
