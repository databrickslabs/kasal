"""Regression: an unreadable visual branch must not skip the report.json branch.

A part whose path names a visual AND ends in report.json/definition.json is read
by both branches. When the visual branch fails, the report branch must still run.
"""

from src.services.powerbi.visual_synonyms import _synonyms_from_part


def test_failed_visual_branch_still_reads_report_fallback():
    payload = {
        # Makes the visual extractor raise TypeError (selects is not iterable).
        "singleVisual": {"dataTransforms": {"selects": None}},
        "sections": [
            {
                "visualContainers": [
                    {
                        "config": {
                            "singleVisual": {
                                "dataTransforms": {
                                    "selects": [
                                        {
                                            "displayName": "Total Sales",
                                            "queryName": "Sales.Amount",
                                        }
                                    ]
                                }
                            }
                        }
                    }
                ]
            }
        ],
    }
    synonym_map: dict[str, dict] = {}

    _synonyms_from_part(
        {"path": "definition/visual/definition.json", "payload": payload},
        synonym_map,
    )

    assert synonym_map["Sales.Amount"]["display_name"] == "Total Sales"
