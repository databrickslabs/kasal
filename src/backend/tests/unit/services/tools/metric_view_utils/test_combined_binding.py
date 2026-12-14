"""The Power BI fact a combined view is compared on: its first fact, for both combined-view
features (the cross-table union and the multi-fact views). Made-up fact names."""

from src.services.tools.metric_view_utils.reconciliation.combined_binding import (
    pbi_fact_by_view,
)


def test_a_multi_fact_view_binds_to_its_first_fact():
    limitations = {
        "multi_fact_views": {
            "views": {
                "multi_fact_fact_a_fact_b": {"facts": ["Fact_A", "Fact_B"]},
                "multi_fact_fact_c_fact_d": {"facts": []},
            }
        }
    }

    assert pbi_fact_by_view(limitations) == {"multi_fact_fact_a_fact_b": "Fact_A"}


def test_a_cross_table_combined_view_still_binds_to_its_first_fact():
    limitations = {"combined_views": {"cross_x_y": ["Fact_X", "Fact_Y"]}}

    assert pbi_fact_by_view(limitations) == {"cross_x_y": "Fact_X"}


def test_the_cross_table_binding_wins_over_a_multi_fact_one_for_the_same_view():
    limitations = {
        "combined_views": {"shared": ["Fact_X"]},
        "multi_fact_views": {"views": {"shared": {"facts": ["Fact_Y"]}}},
    }

    assert pbi_fact_by_view(limitations) == {"shared": "Fact_X"}


def test_no_limitations_bind_nothing():
    assert pbi_fact_by_view({}) == {}
    assert pbi_fact_by_view(None) == {}
