"""The static-rank pass (``static_ranks.py``) on small synthetic views: accepted forms, refusals, the option."""

import pytest

from src.services.tools.metric_view_utils.data_classes import (
    MetricViewSpec,
    TranslationResult,
)
from src.services.tools.metric_view_utils.static_ranks import (
    CATEGORY,
    RANK_TEXT,
    add_static_ranks,
)

JOIN = {
    "name": "product",
    "source": "main.s.product",
    "on": "source.ProductID = product.ProductID",
}
SALES_SQL = "SUM(CASE WHEN source.Status = 'Sold' THEN source.Amount END)"


def measure(
    name, original, sql="", dax="", skip="", category="single_table", window=None
):
    return TranslationResult(
        measure_name=name,
        original_name=original,
        sql_expr=sql or None,
        is_translatable=bool(sql),
        skip_reason=skip,
        dax_expression=dax,
        confidence="high",
        category=category,
        window_spec=window,
    )


def view(
    *,
    measures,
    untranslatable,
    joins=(JOIN,),
    fact_columns=("ID", "ProductID", "Status", "Amount"),
    source_sql="",
    source_filter="",
):
    return MetricViewSpec(
        fact_table_key="Sales",
        source_table="main.s.sales",
        view_name="mv_sales",
        comment="",
        joins=list(joins),
        dimensions=[],
        measures=list(measures),
        untranslatable=list(untranslatable),
        source_sql=source_sql,
        source_filter=source_filter,
        fact_columns=list(fact_columns),
    )


def base_view(**kw):
    net = measure(
        "net_sales",
        "Net Sales",
        sql=SALES_SQL,
        dax='CALCULATE(SUM(Sales[Amount]),Sales[Status]="Sold")',
    )
    top = measure(
        "product_top_n",
        "Product Top N",
        dax="RANKX(ALL('Product'[Product]),[Net Sales],,DESC)",
        skip="No matching pattern",
    )
    top3 = measure(
        "product_sales_top_3",
        "Product Sales Top 3",
        dax="IF([Product Top N]<4,[Net Sales],0)",
        skip="depends on [Product Top N]",
    )
    return view(measures=[net], untranslatable=[top, top3], **kw)


ON = {"static_ranks": True}


def test_option_off_changes_nothing():
    spec = base_view()
    before = [m.original_name for m in spec.untranslatable]
    assert add_static_ranks({"Sales": spec}, {}, {}) == []
    assert [m.original_name for m in spec.untranslatable] == before
    assert spec.source_sql == ""


def test_option_on_builds_rank_measure_dependent_and_source():
    spec = base_view()
    limitations: dict = {}
    changed = add_static_ranks({"Sales": spec}, ON, limitations)
    assert changed == ["Sales"]
    names = {m.original_name: m for m in spec.measures}
    rank = names["Product Top N"]
    assert rank.sql_expr == "MIN(source.product_net_sales_rank)"
    assert rank.category == CATEGORY and rank.is_translatable
    assert rank.stated_difference.startswith(RANK_TEXT)
    assert "group by product" in rank.stated_difference
    dep = names["Product Sales Top 3"]
    # The DAX is IF(rank < 4, [Net Sales], 0): a member outside the rank gets 0, where a filtered
    # aggregate over no rows is NULL (found by comparing a deployed view with reference SQL).
    assert dep.sql_expr == (
        f"COALESCE({SALES_SQL} FILTER (WHERE source.product_net_sales_rank < 4), 0)"
    )
    assert dep.stated_difference.startswith(RANK_TEXT)
    dims = {d["name"]: d for d in spec.dimensions}
    assert dims["product_net_sales_rank"]["expr"] == "source.product_net_sales_rank"
    assert dims["product"]["expr"] == "product.Product"
    assert spec.static_rank_source is True and spec.source_filter == ""
    assert spec.source_sql.startswith(
        "SELECT _rk_src.*, _rk_r0.product_net_sales_rank AS product_net_sales_rank"
    )
    assert "FROM (\nSELECT * FROM main.s.sales\n) _rk_src" in spec.source_sql
    assert (
        "LEFT JOIN main.s.product _rk_j0 ON _rk_src.ProductID = _rk_j0.ProductID"
        in spec.source_sql
    )
    report = limitations["static_ranks"][0]
    assert report["attribute"] == "product_net_sales_rank"
    assert report["measures"] == ["Product Top N", "Product Sales Top 3"]


def test_view_filter_is_folded_into_the_source():
    spec = base_view(source_filter="Status <> 'Void'")
    add_static_ranks({"Sales": spec}, ON, {})
    assert "WHERE Status <> 'Void'" in spec.source_sql
    assert spec.source_filter == ""


def test_fact_column_member_has_no_join():
    rank = measure(
        "store_top_n",
        "Store Top N",
        dax="RANKX(ALL('Sales'[Status]),[Net Sales],,DESC)",
        skip="No matching pattern",
    )
    spec = base_view(joins=())
    spec.untranslatable.append(rank)
    add_static_ranks({"Sales": spec}, ON, {})
    assert "LEFT JOIN" not in spec.source_sql.split("FROM (")[0]
    assert "_rk_src.Status = _rk_r0._rk_member" in spec.source_sql


def test_switch_rank_states_the_other_levels():
    dax = (
        "SWITCH( TRUE(), ISINSCOPE('Product'[Product]), RANKX(ALL('Product'[Product]),[Net Sales],,DESC), "
        "RANKX(ALL('Product'[Product]),[Net Sales],,DESC) )"
    )
    spec = base_view()
    spec.untranslatable[0] = measure(
        "product_top_n", "Product Top N", dax=dax, skip="No matching pattern"
    )
    add_static_ranks({"Sales": spec}, ON, {})
    rank = next(m for m in spec.measures if m.original_name == "Product Top N")
    assert "other visual levels" in rank.stated_difference


@pytest.mark.parametrize(
    "dax, reason_fragment",
    [
        ("RANKX(ALLSELECTED('Product'[Product]),[Net Sales])", "ALLSELECTED"),
        ("RANKX(ALL('Store'[Store]),[Net Sales],,DESC)", "does not join"),
        (
            "RANKX(ALL('Product'[Product]),[Missing],,DESC)",
            "not a measure of this view",
        ),
        ("RANKX(ALL('Product'[Product]),[Net Sales]+1)", "expression, not a measure"),
    ],
)
def test_refused_rank_keeps_a_named_gap(dax, reason_fragment):
    spec = base_view()
    spec.untranslatable[0] = measure(
        "product_top_n", "Product Top N", dax=dax, skip="No matching pattern"
    )
    add_static_ranks({"Sales": spec}, ON, {})
    rank = next(m for m in spec.untranslatable if m.original_name == "Product Top N")
    assert reason_fragment in rank.skip_reason
    assert not spec.source_sql


def test_ranked_measure_that_reads_a_dimension_column_is_refused():
    other = measure(
        "net_sales", "Net Sales", sql="SUM(product.Price)", dax="SUM(Product[Price])"
    )
    spec = view(
        measures=[other],
        untranslatable=[
            measure(
                "product_top_n",
                "Product Top N",
                dax="RANKX(ALL('Product'[Product]),[Net Sales],,DESC)",
                skip="x",
            )
        ],
    )
    add_static_ranks({"Sales": spec}, ON, {})
    rank = spec.untranslatable[0]
    assert "dimension table" in rank.skip_reason


def test_reader_of_another_dimension_is_refused():
    spec = base_view()
    spec.untranslatable.append(
        measure(
            "store_sales_top_3",
            "Store Sales Top 3",
            dax="SUMX(FILTER(VALUES('Store'[Store]), [Product Top N] <= 3), [Net Sales])",
            skip="x",
        )
    )
    add_static_ranks({"Sales": spec}, ON, {})
    reader = next(
        m for m in spec.untranslatable if m.original_name == "Store Sales Top 3"
    )
    assert "not the ranked product" in reader.skip_reason


def test_reader_of_a_window_or_non_aggregate_is_refused():
    spec = base_view()
    spec.measures.append(
        measure("ratio", "Ratio", sql="MEASURE(net_sales) / 2", dax="[Net Sales]/2")
    )
    spec.untranslatable.append(
        measure(
            "ratio_top", "Ratio Top", dax="IF([Product Top N]<4,[Ratio],0)", skip="x"
        )
    )
    add_static_ranks({"Sales": spec}, ON, {})
    reader = next(m for m in spec.untranslatable if m.original_name == "Ratio Top")
    assert "rank filter has no form" in reader.skip_reason


def test_reader_of_untranslated_measure_names_the_measure_it_reads():
    spec = base_view()
    spec.untranslatable.append(
        measure(
            "x_top",
            "X Top",
            dax="IF([Product Top N]<4,[Missing Measure],0)",
            skip="depends on",
        )
    )
    add_static_ranks({"Sales": spec}, ON, {})
    x = next(m for m in spec.untranslatable if m.original_name == "X Top")
    assert (
        x.skip_reason == "reads [Missing Measure], which is not translated in this view"
    )


def test_invalid_option_is_refused():
    with pytest.raises(ValueError):
        add_static_ranks({"Sales": base_view()}, {"static_ranks": "maybe"}, {})


def test_a_measure_that_reads_no_static_rank_keeps_its_own_reason():
    spec = base_view()
    spec.untranslatable.append(
        measure(
            "wif_profit",
            "WIF Profit",
            dax="IF([WIF Same]=0,0,[Net Sales])",
            skip="depends on [WIF Same], which is not translated",
        )
    )
    add_static_ranks({"Sales": spec}, ON, {})
    profit = next(m for m in spec.untranslatable if m.original_name == "WIF Profit")
    assert profit.skip_reason == "depends on [WIF Same], which is not translated"


def test_a_member_column_that_is_not_a_plain_name_is_refused_not_written_as_sql():
    """The rank SQL names the member column bare, so a DAX column such as
    ``[Product FROM x WHERE 1=1 --]`` must not reach the deployed view."""
    dax = "RANKX(ALL('Product'[Product FROM x WHERE 1=1 --]),[Net Sales],,DESC)"
    spec = base_view()
    spec.untranslatable[0] = measure(
        "product_top_n", "Product Top N", dax=dax, skip="No matching pattern"
    )
    add_static_ranks({"Sales": spec}, ON, {})
    rank = next(m for m in spec.untranslatable if m.original_name == "Product Top N")
    assert "not a plain column name" in rank.skip_reason
    assert "WHERE 1=1" not in (spec.source_sql or "")
