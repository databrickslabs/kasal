"""Tests for powerbi_report_references_utils.cross_reference: which pages use each measure and table."""

from src.services.tools.powerbi_report_references_utils.cross_reference import (
    build_cross_reference,
)


class TestBuildCrossReference:

    def test_empty_inputs_returns_dict(self):
        result = build_cross_reference([], [])
        assert isinstance(result, dict)

    def test_cross_reference_with_measures(self):
        pages = [{"id": "p1", "displayName": "Overview"}]
        refs = [
            {
                "visual_id": "v1",
                "page_id": "p1",
                "visual_type": "card",
                "visual_name": "Revenue Card",
                "measures": ["Total Revenue"],
                "tables": ["Sales"],
                "columns": [],
            }
        ]
        result = build_cross_reference(pages, refs)
        assert isinstance(result, dict)

    def test_cross_reference_multiple_pages(self):
        pages = [
            {"id": "p1", "displayName": "Page 1"},
            {"id": "p2", "displayName": "Page 2"},
        ]
        refs = [
            {
                "visual_id": "v1",
                "page_id": "p1",
                "measures": ["M1"],
                "tables": [],
                "columns": [],
                "visual_type": "card",
                "visual_name": "V1",
            },
            {
                "visual_id": "v2",
                "page_id": "p2",
                "measures": ["M1", "M2"],
                "tables": ["T1"],
                "columns": [],
                "visual_type": "bar",
                "visual_name": "V2",
            },
        ]
        result = build_cross_reference(pages, refs)
        assert isinstance(result, dict)
