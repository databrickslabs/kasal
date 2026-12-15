"""The dashboard rebuild coverage section of the migration report."""

from src.services.tools.metric_view_utils.report_emitter import (
    dashboard_coverage_lines,
    emit_migration_report,
)

DASHBOARD = {
    "visual_coverage": {
        "total": 3,
        "by_status": {"approximated": 1, "mapped": 1, "unmapped": 1},
        "migrated_pct": 66.7,
    },
    "page_coverage": [
        {
            "page": "Sales",
            "visuals": 2,
            "by_status": {"mapped": 1, "approximated": 1},
            "migrated_pct": 100.0,
            "features": [
                {"feature": "bookmark", "name": "West", "status": "page_copy"}
            ],
            "screenshot": {"status": "compared", "reason": "", "differences": 1},
        },
        {
            "page": "Detail",
            "visuals": 1,
            "by_status": {"unmapped": 1},
            "migrated_pct": 0.0,
            "features": [],
            "screenshot": {
                "status": "not_compared",
                "reason": "Export To File: HTTP 403",
                "differences": 0,
            },
        },
    ],
    "visual_outcomes": [
        {
            "visual_id": "v1",
            "page": "Sales",
            "visual_type": "barChart",
            "status": "mapped",
            "widget": "bar",
            "note": "",
        },
        {
            "visual_id": "v2",
            "page": "Sales",
            "visual_type": "donutChart",
            "status": "approximated",
            "widget": "pie",
            "note": "donut shown as pie",
        },
        {
            "visual_id": "v3",
            "page": "Detail",
            "visual_type": "map",
            "status": "unmapped",
            "widget": "",
            "note": "no metric view | matched",
        },
    ],
    "feature_outcomes": [
        {
            "feature": "bookmark",
            "name": "West",
            "page": "Sales",
            "status": "page_copy",
            "target": "West",
            "note": "copy of 'Sales'",
        }
    ],
    "screenshot_comparison": {
        "pages": [
            {
                "page": "Sales",
                "status": "compared",
                "differences": [
                    {"kind": "wrong_values", "visual": "Revenue", "detail": "12 vs 13"}
                ],
            }
        ]
    },
}


def test_the_section_lists_every_page_visual_feature_and_difference():
    text = "\n".join(dashboard_coverage_lines(DASHBOARD))

    assert text.startswith("## Dashboard Rebuild Coverage")
    assert "3 visual(s), 66.7% rebuilt (1 approximated, 1 mapped, 1 unmapped)" in text
    assert (
        "| Sales | 2 | 100.0% | 1 approximated, 1 mapped | bookmark 'West': page_copy | 1 difference(s) |"
        in text
    )
    assert (
        "| Detail | 1 | 0.0% | 1 unmapped | - | not compared: Export To File: HTTP 403 |"
        in text
    )
    assert (
        "| Sales | v2 | donutChart | approximated | pie | donut shown as pie |" in text
    )
    assert (
        "| Detail | v3 | map | unmapped | - | no metric view \\| matched |" in text
    )  # cell text escaped
    assert "| bookmark | West | Sales | page_copy | West | copy of 'Sales' |" in text
    assert "| Sales | wrong_values | Revenue | 12 vs 13 |" in text


def test_optional_parts_are_left_out_when_absent():
    text = "\n".join(
        dashboard_coverage_lines({"visual_outcomes": DASHBOARD["visual_outcomes"]})
    )
    assert "### Per visual" in text
    for heading in (
        "### Per page",
        "### Bookmarks and drill-through",
        "### Screenshot differences",
    ):
        assert heading not in text
    assert dashboard_coverage_lines(None) == [] and dashboard_coverage_lines({}) == []


def test_the_migration_report_carries_the_section_only_when_given_a_dashboard():
    without = emit_migration_report({}, {})
    with_dashboard = emit_migration_report({}, {}, dashboard=DASHBOARD)

    assert "## Dashboard Rebuild Coverage" not in without
    assert with_dashboard.index("## Dashboard Rebuild Coverage") < with_dashboard.index(
        "## Recommendations"
    )
