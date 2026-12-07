"""``CALCULATE([measure], <filter on the fact's own columns>)`` as a filtered aggregate."""

from __future__ import annotations

import pytest

from src.services.tools.metric_view_utils.data_classes import TranslationResult
from src.services.tools.metric_view_utils.dax_translator import DaxTranslator
from src.services.tools.metric_view_utils.filtered_measure_refs import (
    filtered_reference_sql,
    plain_aggregate,
    resolve_filtered_references,
)
from src.services.tools.metric_view_utils.mquery_parser import MQueryParser
from src.services.tools.metric_view_utils.pipeline import MetricViewPipeline

_AGGREGATES = {"Sales Amount": "SUM(source.sales_amount)", "Lines": "COUNT(*)"}
_GROUP_BY = ["channel", "order_date", "region"]


def _sql(dax: str, aggregates=_AGGREGATES, table: str = "Sales") -> str | None:
    translator = DaxTranslator({"model_tables": ["Sales", "Product"]})
    return filtered_reference_sql(
        dax, table, aggregates, _GROUP_BY, translator._dax_condition_to_sql
    )


@pytest.mark.parametrize(
    ("dax", "sql"),
    [
        (
            'CALCULATE([Sales Amount], Sales[channel] = "Online")',
            "SUM(source.sales_amount) FILTER (WHERE source.channel = 'Online')",
        ),
        (
            'CALCULATE([Sales Amount], Sales[channel] IN {"Store", "Outlet"})',
            "SUM(source.sales_amount) FILTER (WHERE source.channel IN ('Store', 'Outlet'))",
        ),
        (
            'CALCULATE([Lines], Sales[channel] <> "Outlet", Sales[region] = "EU")',
            "COUNT(*) FILTER (WHERE source.channel <> 'Outlet' AND source.region = 'EU')",
        ),
        (
            'CALCULATE ( [Sales Amount] , Sales[channel] = "O\'Neil" )',
            "SUM(source.sales_amount) FILTER (WHERE source.channel = 'O''Neil')",
        ),
    ],
)
def test_a_literal_filter_on_a_group_by_column_is_translated(dax, sql):
    assert _sql(dax) == sql


@pytest.mark.parametrize(
    "dax",
    [
        # removes filter context: an aggregate with a filter cannot
        "CALCULATE([Sales Amount], ALL(Sales[channel]))",
        'CALCULATE([Sales Amount], ALL(Sales), Sales[channel] = "Online")',
        "CALCULATE([Sales Amount], REMOVEFILTERS(Product))",
        # time intelligence
        "CALCULATE([Sales Amount], PREVIOUSMONTH(Calendar[date]))",
        # a column of a dimension, not of the fact
        'CALCULATE([Sales Amount], Product[category] = "Bikes")',
        # a column the Power Query aggregates: the view reads the ungrouped source
        "CALCULATE([Sales Amount], Sales[quantity] >= 10)",
        # no table: the column's table is not known
        'CALCULATE([Sales Amount], [channel] = "Online")',
        # not one CALCULATE of one measure
        'CALCULATE([Sales Amount], Sales[channel] = "Online") + 1',
        'CALCULATE([Sales Amount], Sales[channel] = "Online") - CALCULATE([Lines], Sales[region] = "EU")',
        'CALCULATE(SUM(Sales[sales_amount]), Sales[channel] = "Online")',
        "CALCULATE([Sales Amount])",
        # a measure this view does not hold as a plain aggregate
        'CALCULATE([Margin], Sales[channel] = "Online")',
        # a value that is not a literal
        "CALCULATE([Sales Amount], Sales[channel] = SELECTEDVALUE(Pick[channel]))",
        'CALCULATE([Sales Amount], FILTER(Sales, Sales[channel] = "Online"))',
    ],
)
def test_anything_else_is_left_alone(dax):
    assert _sql(dax) is None


@pytest.mark.parametrize(
    ("sql", "plain"),
    [
        ("SUM(source.x)", True),
        ("COUNT(DISTINCT source.customer_id)", True),
        ("COUNT(*)", True),
        ("AVG(source.price)", True),
        ("SUM(source.x) FILTER (WHERE source.c = 'a')", False),
        ("SUM(source.x) / NULLIF(SUM(source.y), 0)", False),
        ("SUM(source.x * source.y)", False),
        ("MEASURE(x)", False),
        ("SUM(dim.x)", False),
        (None, False),
    ],
)
def test_only_one_aggregate_of_a_fact_column_is_a_plain_aggregate(sql, plain):
    assert (plain_aggregate(sql) is not None) is plain


def _open(name: str, dax: str, category: str = "unassigned") -> TranslationResult:
    return TranslationResult(
        measure_name=name,
        original_name=name,
        sql_expr=None,
        is_translatable=False,
        skip_reason="Cannot resolve [Sales Amount]",
        dax_expression=dax,
        confidence="none",
        category=category,
    )


def test_resolved_measures_are_marked_translated_and_the_rest_untouched():
    translator = DaxTranslator({})
    online = _open("online", 'CALCULATE([Sales Amount], Sales[channel] = "Online")')
    all_channels = _open("all", "CALCULATE([Sales Amount], ALL(Sales[channel]))")
    cross = _open(
        "cross", 'CALCULATE([Sales Amount], Sales[channel] = "Online")', "cross_table"
    )
    found = resolve_filtered_references(
        [online, all_channels, cross],
        "Sales",
        _AGGREGATES,
        _GROUP_BY,
        translator._dax_condition_to_sql,
    )
    assert found == [online]
    assert online.is_translatable and online.skip_reason == ""
    assert online.category == "single_table"
    assert not all_channels.is_translatable and all_channels.sql_expr is None
    assert not cross.is_translatable


def _pipeline_measures(measures: list[dict], llm_config: dict | None = None):
    mquery = [
        {
            "table_name": "Sales",
            "transpiled_sql": (
                "SELECT channel, SUM(quantity) AS quantity, SUM(sales_amount) AS "
                "sales_amount FROM cat.sch.sales GROUP BY channel"
            ),
            "validation_passed": "Yes",
        }
    ]
    pipeline = MetricViewPipeline(
        mapping=measures,
        mquery_tables=MQueryParser().parse_json(mquery),
        config={},
        llm_config=llm_config,
    )
    spec = pipeline.run()["Sales"]
    return pipeline, spec


def _row(name: str, dax: str) -> dict:
    return {
        "measure_name": name,
        "original_name": name,
        "dax_expression": dax,
        "proposed_allocation": "Sales",
    }


def test_the_pipeline_emits_it_and_the_ratio_that_reads_it():
    # [Sales Amount] has the name of the fact's column sum: the reference still resolves.
    pipeline, spec = _pipeline_measures(
        [
            _row("Sales Amount", "SUM(Sales[sales_amount])"),
            _row(
                "Online Sales", 'CALCULATE([Sales Amount], Sales[channel] = "Online")'
            ),
            _row("Online Sales %", "DIVIDE([Online Sales], [Sales Amount])"),
        ]
    )
    by_name = {m.original_name: m.sql_expr for m in spec.measures}
    assert by_name["Online Sales"] == (
        "SUM(source.sales_amount) FILTER (WHERE source.channel = 'Online')"
    )
    assert by_name["Online Sales %"] == (
        "MEASURE(online_sales) / NULLIF(MEASURE(sales_amount), 0)"
    )
    written = pipeline.emit_all_yaml()["Sales"]
    assert "name: online_sales\n" in written and "name: online_sales_pct" in written
    assert "CALCULATE" not in written


def test_the_rule_runs_before_the_llm_so_the_llm_is_not_asked():
    from unittest.mock import patch

    from src.services.tools.metric_view_utils import dax_llm_fallback

    async def never(*args, **kwargs):  # pragma: no cover - must not run
        raise AssertionError("the LLM was asked")

    with patch.object(dax_llm_fallback, "_call_llm", never):
        _, spec = _pipeline_measures(
            [
                _row("Sales Amount", "SUM(Sales[sales_amount])"),
                _row(
                    "Online Sales",
                    'CALCULATE([Sales Amount], Sales[channel] = "Online")',
                ),
            ],
            llm_config={"use_llm_fallback": True},
        )
    assert "Online Sales" in {m.original_name for m in spec.measures}
