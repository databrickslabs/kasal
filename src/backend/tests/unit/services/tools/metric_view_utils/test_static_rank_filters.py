"""Rank conditions put into aggregate SQL (``static_rank_filters.py``)."""

from src.services.tools.metric_view_utils.static_rank_filters import (
    filter_aggregates,
    foreign_aliases,
    rename_source,
)

COND = "source.product_net_sales_rank <= 3"


def test_plain_aggregate_gets_a_filter():
    assert filter_aggregates("SUM(source.Amount)", COND) == (
        f"SUM(source.Amount) FILTER (WHERE {COND})"
    )


def test_existing_filter_keeps_its_predicate():
    out = filter_aggregates("SUM(CASE WHEN source.Status = 'Sold' THEN source.Amount END) FILTER (WHERE source.Unit > 0)", COND)
    assert out.endswith(f"FILTER (WHERE source.Unit > 0 AND ({COND}))")


def test_ratio_is_limited_on_both_sides():
    out = filter_aggregates("SUM(source.a) / NULLIF(SUM(source.b), 0)", COND)
    assert out == (
        f"SUM(source.a) FILTER (WHERE {COND}) / NULLIF(SUM(source.b) FILTER (WHERE {COND}), 0)"
    )


def test_count_distinct_is_an_aggregate():
    assert filter_aggregates("COUNT(DISTINCT source.id)", COND) == f"COUNT(DISTINCT source.id) FILTER (WHERE {COND})"


def test_no_aggregate_no_form():
    assert filter_aggregates("source.Amount * 2", COND) is None


def test_measure_reference_and_window_have_no_form():
    assert filter_aggregates("MEASURE(net_sales) / 2", COND) is None
    assert filter_aggregates("SUM(source.x) OVER (ORDER BY 1)", COND) is None


def test_parentheses_inside_text_literals_are_ignored():
    out = filter_aggregates("SUM(CASE WHEN source.Status = ')' THEN source.Amount END)", COND)
    assert out.endswith(f"END) FILTER (WHERE {COND})")


def test_rename_and_foreign_aliases():
    assert rename_source("SUM(CASE WHEN source.S = 'x' THEN source.A END)", "_rk_a") == (
        "SUM(CASE WHEN _rk_a.S = 'x' THEN _rk_a.A END)"
    )
    assert foreign_aliases("SUM(source.A) + product.Price") == {"product"}
    assert foreign_aliases("SUM(CASE WHEN source.S = 'p.q' THEN source.A END) * 1.5") == set()
